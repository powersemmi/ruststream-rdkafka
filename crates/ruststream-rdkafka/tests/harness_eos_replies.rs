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
use ruststream::{OutSlot, Outgoing, Publisher, TransactionalPublisher};
use ruststream_rdkafka::context::keys::{BatchPosition, Position};
use ruststream_rdkafka::context::{KafkaBatchContext, KafkaContext};
use ruststream_rdkafka::{
    Commit, EosOptions, EosPublishSteps as _, EosReplies, KafkaBroker, KafkaEosPublish,
    KafkaPublish, KafkaTopic, KafkaTopics,
};
use serde::{Deserialize, Serialize};
use tokio::time::{Instant, sleep, timeout};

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
#[publishes(Billed)]
struct Totals;

/// One total for a whole batch, published through a slot under the batch's position.
#[subscriber(
    KafkaTopics::new(["tally-left", "tally-right"])
        .commit(Commit::Transactional("tally-1".to_owned()))
)]
async fn tally(
    orders: &[Order],
    ctx: &mut Context<'_, KafkaBatchContext, Tries>,
    Ctx(position): Ctx<BatchPosition>,
    Out(totals): Out<impl Publisher<Options = EosOptions>, Totals>,
) -> HandlerOutcome {
    let first_try = ctx.state().fetch_add(1, Ordering::SeqCst) == 0;
    let total = Billed {
        id: orders.iter().map(|order| order.id).sum(),
        // Larger than the producer accepts, so the publish fails and the window aborts.
        pad: "x".repeat(if first_try { 2_000_000 } else { 0 }),
    };
    let sent = totals.message(&total).source(position).publish().await;
    if sent.is_err() {
        return HandlerOutcome::retry();
    }
    HandlerOutcome::ack()
}

#[tokio::test(start_paused = true)]
async fn a_slot_publish_under_the_batch_position_commits_with_the_whole_batch() {
    let tries = Tries::default();
    let state = tries.clone();
    let app = RustStream::new(AppInfo::new("svc", "0.1.0"))
        .on_startup(move |()| async move { Ok::<_, Infallible>(state) })
        .with_broker(broker(), |b| {
            b.include(tally.batch(nonzero!(16)))
                .out(Totals, KafkaEosPublish::new("tally-1"))
                .out_retry(KafkaPublish::default())
                .to("tally.deferred")
                .build()
        });
    let tb = TestApp::start(app).await.expect("start");
    let kafka = tb.broker::<KafkaBroker>();

    let (left, right) = tokio::join!(
        kafka.message(&Order { id: 1 }).to("tally-left").publish(),
        kafka.message(&Order { id: 2 }).to("tally-right").publish(),
    );
    left.expect("publish");
    right.expect("publish");

    let totals: Vec<u64> = kafka
        .published::<Billed>("billed")
        .decoded()
        .into_iter()
        .map(|billed| billed.id)
        .collect();
    assert_eq!(totals, [3], "one total of the whole batch");
    kafka
        .subscriber("tally-left,tally-right")
        .assert_batch_sizes(&[2, 2]);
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

#[subscriber(
    KafkaTopic::new("orders-in").commit(Commit::Transactional("fenced-1".to_owned())),
    reply
)]
async fn bill(order: &Order) -> Billed {
    Billed {
        id: order.id,
        pad: String::new(),
    }
}

#[subscriber(
    KafkaTopic::new("orders-in").commit(Commit::Transactional("fenced-1".to_owned())),
    reply
)]
async fn bill_in_batches(orders: &[Order], _: Ctx<BatchPosition>) -> Vec<Billed> {
    orders
        .iter()
        .map(|order| Billed {
            id: order.id,
            pad: String::new(),
        })
        .collect()
}

#[derive(OutSlot)]
#[publishes(Order)]
struct Fencer;

/// Its publisher takes the pipeline's transactional id, so the pipeline's producer is dead.
#[subscriber("never-published")]
async fn fence(
    order: &Order,
    Out(fencer): Out<impl TransactionalPublisher, Fencer>,
) -> HandlerOutcome {
    let _ = fencer.message(order).to("never").publish().await;
    HandlerOutcome::ack()
}

async fn billed_after_two_orders<State: Send + Sync + 'static>(tb: &TestApp<State>) -> Vec<u64> {
    let kafka = tb.broker::<KafkaBroker>();
    for id in [1, 2] {
        kafka
            .message(&Order { id })
            .to("orders-in")
            .publish()
            .await
            .expect("publish");
        tb.advance(Duration::from_secs(2)).await.expect("advance");
    }
    let mut billed: Vec<u64> = kafka
        .published::<Billed>("billed")
        .decoded()
        .into_iter()
        .map(|billed| billed.id)
        .collect();
    billed.sort_unstable();
    billed
}

#[tokio::test(start_paused = true)]
async fn a_reply_whose_window_did_not_open_is_read_again() {
    let app = RustStream::new(AppInfo::new("svc", "0.1.0")).with_broker(broker(), |b| {
        b.include(bill)
            .out_reply(KafkaEosPublish::new("fenced-1"))
            .transform(EosReplies)
            .build()
            .include(fence)
            .out(Fencer, KafkaPublish::default().transactional_id("fenced-1"))
            .build()
    });
    let tb = TestApp::start(app).await.expect("start");

    let billed = billed_after_two_orders(&tb).await;
    assert_eq!(billed, [1, 2], "every input has its result once");
    tb.shutdown().await.expect("shutdown");
}

#[tokio::test(start_paused = true)]
async fn a_batch_reply_whose_window_did_not_open_is_read_again() {
    let app = RustStream::new(AppInfo::new("svc", "0.1.0")).with_broker(broker(), |b| {
        b.include(bill_in_batches.batch(nonzero!(16)))
            .out_reply(KafkaEosPublish::new("fenced-1"))
            .batch_transform(EosReplies)
            .build()
            .include(fence)
            .out(Fencer, KafkaPublish::default().transactional_id("fenced-1"))
            .build()
    });
    let tb = TestApp::start(app).await.expect("start");

    let billed = billed_after_two_orders(&tb).await;
    assert_eq!(billed, [1, 2], "every input has its result once");
    tb.shutdown().await.expect("shutdown");
}

#[derive(OutSlot)]
#[publishes(Order)]
struct Sent;

/// Holds the window it published into until it returns.
#[subscriber(KafkaTopic::new("slow-in").commit(Commit::Transactional("giving-up-1".to_owned())))]
async fn slow(
    order: &Order,
    Ctx(position): Ctx<Position>,
    Out(sent): Out<impl Publisher<Options = EosOptions>, Sent>,
) -> HandlerOutcome {
    let publish = sent
        .message(order)
        .to("slow-out")
        .source(position)
        .publish();
    publish.await.expect("publish into the window");
    sleep(Duration::from_secs(5)).await;
    HandlerOutcome::ack()
}

/// Gives up a publish that waits for the window, and is done with the record all the same.
#[subscriber(KafkaTopic::new("acking-in").commit(Commit::Transactional("giving-up-1".to_owned())))]
async fn give_up_and_ack(
    order: &Order,
    Ctx(position): Ctx<Position>,
    Out(sent): Out<impl Publisher<Options = EosOptions>, Sent>,
) -> HandlerOutcome {
    let publish = sent
        .message(order)
        .to("acking-out")
        .source(position)
        .publish();
    let _ = timeout(Duration::from_millis(500), publish).await;
    HandlerOutcome::ack()
}

/// Gives up the same way, and asks for the record again.
#[subscriber(KafkaTopic::new("retrying-in").commit(Commit::Transactional("giving-up-1".to_owned())))]
async fn give_up_and_retry(
    order: &Order,
    Ctx(position): Ctx<Position>,
    Out(sent): Out<impl Publisher<Options = EosOptions>, Sent>,
) -> HandlerOutcome {
    let publish = sent
        .message(order)
        .to("retrying-out")
        .source(position)
        .publish();
    match timeout(Duration::from_millis(500), publish).await {
        Ok(Ok(())) => HandlerOutcome::ack(),
        _ => HandlerOutcome::retry(),
    }
}

#[tokio::test(start_paused = true)]
async fn a_publish_the_handler_gave_up_comes_again_only_with_a_retry() {
    let app = RustStream::new(AppInfo::new("svc", "0.1.0")).with_broker(broker(), |b| {
        b.include(slow)
            .out(Sent, KafkaEosPublish::new("giving-up-1"))
            .build()
            .include(give_up_and_ack)
            .out(Sent, KafkaEosPublish::new("giving-up-1"))
            .build()
            .include(give_up_and_retry)
            .out(Sent, KafkaEosPublish::new("giving-up-1"))
            .build()
    });
    let tb = TestApp::start(app).await.expect("start");
    let kafka = tb.broker::<KafkaBroker>();

    // A publish returns once its handler is done, so the three are sent side by side: the window
    // is committing, and waits for the slow handler, when the others publish.
    let send = async |after: u64, id: u64, topic: &'static str| {
        sleep(Duration::from_millis(after)).await;
        kafka
            .message(&Order { id })
            .to(topic)
            .publish()
            .await
            .expect("publish");
    };
    tokio::join!(
        send(0, 1, "slow-in"),
        send(200, 2, "acking-in"),
        send(400, 3, "retrying-in"),
    );
    tb.advance(Duration::from_secs(10)).await.expect("advance");

    kafka.subscriber("acking-in").assert_called_once();
    kafka.published::<Order>("acking-out").assert_not_called();
    kafka
        .published::<Order>("retrying-out")
        .assert_called_once();
    tb.shutdown().await.expect("shutdown");
}
