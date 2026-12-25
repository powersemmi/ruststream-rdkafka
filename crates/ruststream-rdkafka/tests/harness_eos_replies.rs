//! Publishes into an exactly-once pipeline under `TestApp`: a batch's replies join the window by
//! the batch's position, and a delivery the pipeline does not commit is refused.

#![cfg(feature = "testing")]

use std::convert::Infallible;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use ruststream::nonzero;
use ruststream::runtime::{AppInfo, Ctx, HandlerOutcome, Out, RustStream, SubscriberSettings as _};
use ruststream::subscriber;
use ruststream::testing::TestApp;
use ruststream::{OutSlot, Outgoing, Publisher};
use ruststream_rdkafka::context::keys::Position;
use ruststream_rdkafka::context::{KafkaBatchContext, KafkaContext};
use ruststream_rdkafka::{
    Commit, EosOptions, EosPublishSteps as _, EosReplies, KafkaBroker, KafkaEosPublish,
    KafkaPublish, KafkaTopic, KafkaTopics,
};
use serde::{Deserialize, Serialize};
use tokio::time::Instant;

fn broker() -> KafkaBroker {
    KafkaBroker::new(["kafka:9092"]).default_group("svc")
}

#[derive(Debug, Serialize, Deserialize, Outgoing)]
struct Order {
    id: u64,
}

#[derive(Debug, Serialize, Deserialize, Outgoing)]
#[outgoing(name = "billed")]
struct Billed {
    id: u64,
    pad: String,
}

/// How often the batch handler was called.
type Tries = Arc<AtomicUsize>;

#[subscriber(
    KafkaTopics::new(["batch-left", "batch-right"])
        .commit(Commit::Transactional("billing-1".to_owned())),
    reply
)]
async fn bill_batch(
    orders: &[Order],
    ctx: &mut Context<'_, KafkaBatchContext, Tries>,
) -> Vec<Billed> {
    let first_try = ctx.state().fetch_add(1, Ordering::SeqCst) == 0;
    let mut replies: Vec<Billed> = orders
        .iter()
        .map(|order| Billed {
            id: order.id,
            pad: String::new(),
        })
        .collect();
    // Larger than the producer accepts, so the publish fails and the window aborts.
    if first_try && let Some(last) = replies.last_mut() {
        last.pad = "x".repeat(2_000_000);
    }
    replies
}

#[tokio::test(start_paused = true)]
async fn a_batch_reply_commits_with_its_batch_and_comes_back_after_an_abort() {
    let tries = Tries::default();
    let state = tries.clone();
    let app = RustStream::new(AppInfo::new("svc", "0.1.0"))
        .on_startup(move |()| async move { Ok::<_, Infallible>(state) })
        .with_broker(broker(), |b| {
            b.include(bill_batch.batch(nonzero!(16)))
                .out_reply(KafkaEosPublish::new("billing-1"))
                .batch_transform(EosReplies)
                .out_retry(KafkaPublish::default())
                .to("billing.deferred")
                .build()
        });
    let tb = TestApp::start(app).await.expect("start");
    let kafka = tb.broker::<KafkaBroker>();

    let (left, right) = tokio::join!(
        kafka.message(&Order { id: 1 }).to("batch-left").publish(),
        kafka.message(&Order { id: 2 }).to("batch-right").publish(),
    );
    left.expect("publish");
    right.expect("publish");

    let mut billed: Vec<u64> = kafka
        .published::<Billed>("billed")
        .decoded()
        .into_iter()
        .map(|billed| billed.id)
        .collect();
    billed.sort_unstable();
    assert_eq!(billed, [1, 2], "every input has its result once");
    assert_eq!(tries.load(Ordering::SeqCst), 2, "the batch came back");
    tb.shutdown().await.expect("shutdown");
}

#[derive(OutSlot)]
#[publishes(Order)]
struct Results;

#[derive(OutSlot)]
#[publishes(Order)]
struct Audit;

#[subscriber(KafkaTopic::new("foreign-in").commit(Commit::Transactional("other-1".to_owned())))]
async fn publish_foreign(
    order: &Order,
    Ctx(position): Ctx<Position>,
    Out(results): Out<impl Publisher<Options = EosOptions>, Results>,
) -> HandlerOutcome {
    let sent = results
        .message(order)
        .to("foreign-out")
        .source(position)
        .publish()
        .await;
    match sent {
        Ok(()) => HandlerOutcome::ack(),
        Err(err) => {
            let err = err.to_string();
            for part in [
                "foreign-in[0] offset 0",
                "pipeline enrich-1",
                "commits by other-1",
            ] {
                assert!(err.contains(part), "{err}");
            }
            HandlerOutcome::drop()
        }
    }
}

#[subscriber(KafkaTopic::new("neighbour-in").commit(Commit::Transactional("enrich-1".to_owned())))]
async fn publish_beside(
    order: &Order,
    Ctx(position): Ctx<Position>,
    Out(results): Out<impl Publisher<Options = EosOptions>, Results>,
) -> HandlerOutcome {
    let sent = results
        .message(order)
        .to("neighbour-out")
        .source(position)
        .publish()
        .await;
    if sent.is_err() {
        return HandlerOutcome::retry();
    }
    HandlerOutcome::ack()
}

/// Retries every refusal, as the guides tell a handler to, up to a limit no run should reach.
#[subscriber(KafkaTopic::new("foreign-in").commit(Commit::Transactional("other-1".to_owned())))]
async fn publish_foreign_retrying(
    order: &Order,
    ctx: &mut Context<'_, KafkaContext, Tries>,
    Out(results): Out<impl Publisher<Options = EosOptions>, Results>,
) -> HandlerOutcome {
    let calls = ctx.state().fetch_add(1, Ordering::SeqCst) + 1;
    let sent = results
        .message(order)
        .to("foreign-out")
        .source(ctx.context(Position))
        .publish()
        .await;
    if sent.is_err() && calls < 3 {
        return HandlerOutcome::retry();
    }
    HandlerOutcome::drop()
}

/// The next try would be refused the same way, so a held delivery is not delivered again.
#[tokio::test(start_paused = true)]
async fn a_retried_refusal_is_not_delivered_again() {
    let tries = Tries::default();
    let state = tries.clone();
    let app = RustStream::new(AppInfo::new("svc", "0.1.0"))
        .on_startup(move |()| async move { Ok::<_, Infallible>(state) })
        .with_broker(broker(), |b| {
            b.include(publish_foreign_retrying)
                .out(Results, KafkaEosPublish::new("enrich-1"))
                .build()
        });
    let tb = TestApp::start(app).await.expect("start");
    let kafka = tb.broker::<KafkaBroker>();
    kafka
        .message(&Order { id: 1 })
        .to("foreign-in")
        .publish()
        .await
        .expect("publish");

    assert_eq!(tries.load(Ordering::SeqCst), 1);
    kafka.published::<Order>("foreign-out").assert_not_called();
    tb.shutdown().await.expect("shutdown");
}

/// A window never waits for a delivery it cannot commit, so its neighbours commit on time.
#[tokio::test(start_paused = true)]
async fn a_delivery_of_another_pipeline_is_refused_at_its_first_record() {
    let app = RustStream::new(AppInfo::new("svc", "0.1.0")).with_broker(broker(), |b| {
        b.include(publish_beside)
            .out(Results, KafkaEosPublish::new("enrich-1"))
            .build()
            .include(publish_foreign)
            .out(Results, KafkaEosPublish::new("enrich-1"))
            .build()
    });
    let tb = TestApp::start(app).await.expect("start");
    let kafka = tb.broker::<KafkaBroker>();

    let started = Instant::now();
    let (beside, foreign) = tokio::join!(
        kafka.message(&Order { id: 1 }).to("neighbour-in").publish(),
        kafka.message(&Order { id: 2 }).to("foreign-in").publish(),
    );
    beside.expect("publish");
    foreign.expect("publish");

    assert!(
        started.elapsed() < Duration::from_secs(1),
        "nothing waited for the transaction's time: {:?}",
        started.elapsed()
    );
    kafka
        .subscriber("foreign-in")
        .assert_called_once()
        .settled(HandlerOutcome::drop());
    kafka.published::<Order>("foreign-out").assert_not_called();
    kafka.subscriber("neighbour-in").assert_called_once();
    kafka
        .published::<Order>("neighbour-out")
        .assert_called_once();
    tb.shutdown().await.expect("shutdown");
}

#[subscriber(KafkaTopic::new("audited-in").commit(Commit::Transactional("audited-1".to_owned())))]
async fn publish_and_audit(
    order: &Order,
    ctx: &mut Context<'_, KafkaContext>,
    Out(results): Out<impl Publisher<Options = EosOptions>, Results>,
    Out(audit): Out<impl Publisher, Audit>,
) -> HandlerOutcome {
    if audit.message(order).to("audit").publish().await.is_err() {
        return HandlerOutcome::retry();
    }
    let sent = results
        .message(order)
        .to("audited-out")
        .source(ctx.context(Position))
        .publish()
        .await;
    if sent.is_err() {
        return HandlerOutcome::retry();
    }
    HandlerOutcome::ack()
}

#[tokio::test(start_paused = true)]
async fn a_handler_publishes_through_its_pipeline_and_outside_it() {
    let app = RustStream::new(AppInfo::new("svc", "0.1.0")).with_broker(broker(), |b| {
        b.include(publish_and_audit)
            .out(Results, KafkaEosPublish::new("audited-1"))
            .out(Audit, KafkaPublish::default())
            .build()
    });
    let tb = TestApp::start(app).await.expect("start");
    let kafka = tb.broker::<KafkaBroker>();
    kafka
        .message(&Order { id: 1 })
        .to("audited-in")
        .publish()
        .await
        .expect("publish");

    kafka
        .subscriber("audited-in")
        .assert_called_once()
        .settled(HandlerOutcome::ack());
    kafka.published::<Order>("audit").assert_called_once();
    kafka.published::<Order>("audited-out").assert_called_once();
    tb.shutdown().await.expect("shutdown");
}
