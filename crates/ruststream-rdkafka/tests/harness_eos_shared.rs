//! One exactly-once pipeline id named in several places of one service, under `TestApp`: the
//! places share one pipeline, so one window holds everything published through the id.

#![cfg(feature = "testing")]

use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::future::join_all;
use ruststream::runtime::{AppInfo, Ctx, HandlerOutcome, Out, RustStream};
use ruststream::testing::TestApp;
use ruststream::{OutSlot, Outgoing, Publisher, subscriber};
use ruststream_rdkafka::context::keys::Position;
use ruststream_rdkafka::{
    Commit, EosOptions, EosPublishSteps as _, EosReplies, KafkaBroker, KafkaEosPublish, KafkaTopic,
};
use serde::{Deserialize, Serialize};
use tokio::time::sleep;

/// The broker every app here runs on, configured as a service configures it.
fn broker() -> KafkaBroker {
    KafkaBroker::new(["kafka:9092"]).default_group("svc")
}

/// The pipeline id every place here names.
const PIPELINE: &str = "shared-1";

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, Outgoing)]
struct Chunk {
    id: u64,
    /// How long the handling takes before it publishes.
    work_ms: u64,
    /// Whether the first try asks for another one after it published.
    retry: bool,
}

#[derive(Debug, Serialize, Deserialize, Outgoing)]
#[outgoing(name = "converted")]
struct Converted {
    id: u64,
}

#[derive(Debug, Serialize, Deserialize, Outgoing)]
#[outgoing(name = "receipts")]
struct Receipt {
    id: u64,
}

#[derive(OutSlot)]
#[publishes(Converted)]
struct Conversions;

/// The chunks already tried once.
#[derive(Clone, Default)]
struct Tried(Arc<Mutex<HashSet<u64>>>);

impl Tried {
    fn first(&self, id: u64) -> bool {
        let mut tried = self.0.lock().expect("tries mutex poisoned");
        tried.insert(id)
    }
}

/// Publishes the chunk's output, then asks for another try when the chunk says so.
async fn publish_one<P>(
    chunk: &Chunk,
    tried: &Tried,
    position: ruststream_rdkafka::RecordPosition,
    conversions: &P,
) -> Result<(), HandlerOutcome>
where
    P: Publisher<Options = EosOptions>,
{
    let first = tried.first(chunk.id);
    sleep(Duration::from_millis(chunk.work_ms)).await;
    let sent = ruststream::runtime::PublishExt::message(conversions, &Converted { id: chunk.id })
        .source(position)
        .publish()
        .await;
    if sent.is_err() || (first && chunk.retry) {
        return Err(HandlerOutcome::retry());
    }
    Ok(())
}

#[subscriber(KafkaTopic::new("left").commit(Commit::Transactional(PIPELINE.to_owned())))]
async fn left(
    chunk: &Chunk,
    ctx: &mut Context<'_, ruststream_rdkafka::context::KafkaContext, Tried>,
    Ctx(position): Ctx<Position>,
    Out(conversions): Out<impl Publisher<Options = EosOptions>, Conversions>,
) -> HandlerOutcome {
    publish_one(chunk, ctx.state(), position, conversions)
        .await
        .map_or_else(|outcome| outcome, |()| HandlerOutcome::ack())
}

#[subscriber(KafkaTopic::new("right").commit(Commit::Transactional(PIPELINE.to_owned())))]
async fn right(
    chunk: &Chunk,
    ctx: &mut Context<'_, ruststream_rdkafka::context::KafkaContext, Tried>,
    Ctx(position): Ctx<Position>,
    Out(conversions): Out<impl Publisher<Options = EosOptions>, Conversions>,
) -> HandlerOutcome {
    publish_one(chunk, ctx.state(), position, conversions)
        .await
        .map_or_else(|outcome| outcome, |()| HandlerOutcome::ack())
}

/// Runs both handlers over `lefts` and `rights`, and returns the ids committed to `converted`,
/// sorted.
// A test drives the app on its own task; the app's cold path carries no Send.
#[allow(clippy::future_not_send)]
async fn run_two_handlers(lefts: &[Chunk], rights: &[Chunk]) -> Vec<u64> {
    let app = RustStream::new(AppInfo::new("svc", "0.1.0"))
        .on_startup(|()| async { Ok::<_, std::convert::Infallible>(Tried::default()) })
        .with_broker(broker(), |b| {
            b.include(left)
                .out(Conversions, KafkaEosPublish::new(PIPELINE))
                .build()
                .include(right)
                .out(Conversions, KafkaEosPublish::new(PIPELINE))
                .build()
        });
    let tb = TestApp::start(app).await.expect("start");
    let kafka = tb.broker::<KafkaBroker>();
    // One record through the first handler ahead of the run, so both places have published.
    kafka
        .message(&chunk(0, 0, false))
        .to("left")
        .publish()
        .await
        .expect("warm up");
    let published = join_all(
        lefts
            .iter()
            .map(|chunk| kafka.message(chunk).to("left").publish())
            .chain(
                rights
                    .iter()
                    .map(|chunk| kafka.message(chunk).to("right").publish()),
            ),
    )
    .await;
    for outcome in published {
        outcome.expect("the publish drives the reaction to a standstill");
    }
    let mut ids: Vec<u64> = kafka
        .published::<Converted>("converted")
        .decoded()
        .into_iter()
        .map(|converted| converted.id)
        .collect();
    ids.sort_unstable();
    tb.shutdown().await.expect("shutdown");
    ids
}

const fn chunk(id: u64, work_ms: u64, retry: bool) -> Chunk {
    Chunk { id, work_ms, retry }
}

/// The handler named second aborts the window its earlier delivery settled in.
#[tokio::test(start_paused = true)]
async fn an_abort_by_one_handler_loses_nothing_of_the_others_window() {
    let ids = run_two_handlers(
        &[chunk(1, 0, false)],
        &[chunk(2, 50, false), chunk(3, 70, true)],
    )
    .await;
    assert_eq!(ids, [0, 1, 2, 3]);
}

/// The handler named first asks for another try after it published.
#[tokio::test(start_paused = true)]
async fn a_retry_in_the_first_handler_publishes_nothing_twice() {
    let ids = run_two_handlers(&[chunk(1, 10, true)], &[chunk(2, 0, false)]).await;
    assert_eq!(ids, [0, 1, 2]);
}

/// Publishes to the slot, then answers; the first try of a chunk that says so asks for another
/// after the slot publish, so the reply is not sent.
#[subscriber(KafkaTopic::new("orders").commit(Commit::Transactional(PIPELINE.to_owned())), reply)]
async fn convert_and_answer(
    chunk: &Chunk,
    ctx: &mut Context<'_, ruststream_rdkafka::context::KafkaContext, Tried>,
    Ctx(position): Ctx<Position>,
    Out(conversions): Out<impl Publisher<Options = EosOptions>, Conversions>,
) -> Result<Receipt, HandlerOutcome> {
    publish_one(chunk, ctx.state(), position, conversions).await?;
    Ok(Receipt { id: chunk.id })
}

#[tokio::test(start_paused = true)]
async fn a_slot_and_a_reply_of_one_handler_share_a_pipeline() {
    let app = RustStream::new(AppInfo::new("svc", "0.1.0"))
        .on_startup(|()| async { Ok::<_, std::convert::Infallible>(Tried::default()) })
        .with_broker(broker(), |b| {
            b.include(convert_and_answer)
                .out(Conversions, KafkaEosPublish::new(PIPELINE))
                .out_reply(KafkaEosPublish::new(PIPELINE))
                .transform(EosReplies)
                .build()
        });
    let tb = TestApp::start(app).await.expect("start");
    let kafka = tb.broker::<KafkaBroker>();
    for chunk in [chunk(0, 0, false), chunk(1, 0, true)] {
        kafka
            .message(&chunk)
            .to("orders")
            .publish()
            .await
            .expect("publish");
    }
    let converted = kafka.published::<Converted>("converted").decoded();
    assert_eq!(
        converted.iter().map(|c| c.id).collect::<Vec<_>>(),
        [0, 1],
        "the slot"
    );
    let receipts = kafka.published::<Receipt>("receipts").decoded();
    assert_eq!(
        receipts.iter().map(|r| r.id).collect::<Vec<_>>(),
        [0, 1],
        "the reply"
    );
    tb.shutdown().await.expect("shutdown");
}

/// Two places naming one id with different settings stop the start, which names the id and the
/// setting.
#[tokio::test(start_paused = true)]
async fn one_id_under_different_settings_is_refused_at_startup() {
    let second = [
        (
            KafkaEosPublish::new(PIPELINE).commit_interval(Duration::from_millis(5)),
            "commit_interval",
        ),
        (
            KafkaEosPublish::new(PIPELINE).transaction_timeout(Duration::from_secs(30)),
            "transaction_timeout",
        ),
        (
            KafkaEosPublish::new(PIPELINE).queue_timeout(Duration::from_secs(1)),
            "queue_timeout",
        ),
    ];
    for (policy, setting) in second {
        let app = RustStream::new(AppInfo::new("svc", "0.1.0"))
            .on_startup(|()| async { Ok::<_, std::convert::Infallible>(Tried::default()) })
            .with_broker(broker(), |b| {
                b.include(left)
                    .out(Conversions, KafkaEosPublish::new(PIPELINE))
                    .build()
                    .include(right)
                    .out(Conversions, policy)
                    .build()
            });
        let err = TestApp::start(app)
            .await
            .map(drop)
            .expect_err("two settings for one id");
        let err = format!("{err:?}");
        assert!(err.contains(PIPELINE) && err.contains(setting), "{err}");
    }
}

/// A window that stays open for as long as its transaction's work may take could never commit: its
/// records would be delivered again for ever, so the start is refused.
#[tokio::test(start_paused = true)]
async fn an_interval_as_long_as_the_transactions_work_is_refused_at_startup() {
    let started = |policy: KafkaEosPublish| async {
        let app = RustStream::new(AppInfo::new("svc", "0.1.0"))
            .on_startup(|()| async { Ok::<_, std::convert::Infallible>(Tried::default()) })
            .with_broker(broker(), |b| {
                b.include(left).out(Conversions, policy).build()
            });
        TestApp::start(app).await
    };
    let policy = KafkaEosPublish::new(PIPELINE).transaction_timeout(Duration::from_secs(10));

    let err = started(policy.clone().commit_interval(Duration::from_secs(9)))
        .await
        .map(drop)
        .expect_err("no window could commit");
    let err = format!("{err:?}");
    for named in [PIPELINE, "commit_interval", "transaction_timeout"] {
        assert!(err.contains(named), "{err}");
    }

    let tb = started(policy.commit_interval(Duration::from_secs(8)))
        .await
        .expect("a shorter interval starts");
    tb.shutdown().await.expect("shutdown");
}
