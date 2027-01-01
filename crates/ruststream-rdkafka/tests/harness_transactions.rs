//! Services under `TestApp` that publish inside Kafka transactions: the production app on
//! `KafkaBroker`, connected in process.

#![cfg(feature = "testing")]

use ruststream::FromFramework;
use std::collections::HashMap;
use std::convert::Infallible;
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::future::join_all;
use ruststream::nonzero;
use ruststream::runtime::{
    AppInfo, Ctx, DefaultSlot, HandlerOutcome, Out, RustStream, SubscriberSettings as _,
};
use ruststream::subscriber;
use ruststream::testing::TestApp;
use ruststream::{
    OutSlot, Outgoing, OutgoingMessage, Publisher, Seeker as _, TransactionalPublisher,
};
use ruststream_rdkafka::context::keys::{Partition, Position, SeekHandle};
use ruststream_rdkafka::context::{KafkaBatchContext, KafkaContext};
use ruststream_rdkafka::{
    Commit, EosOptions, EosPublishSteps as _, EosReplies, KafkaBroker, KafkaEosPublish,
    KafkaPublish, KafkaTopic, KafkaTopics, PartitionLanes, RecordPosition, RoundRobin,
};
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;
use tokio::time::{Instant, sleep, timeout};
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Metadata, Subscriber};

use crate::live_eos_replies::{
    Calls, INPUTS, Input as ReplyInput, Mount, Names, Output as ReplyOutput, Replies, Warnings,
    app as mounted_app, named_by_the_error, one_error,
};

/// The broker every app here runs on, configured as a service configures it.
fn broker() -> KafkaBroker {
    KafkaBroker::new(["kafka:9092"]).default_group("svc")
}

#[derive(Debug, Serialize, Deserialize, PartialEq, Outgoing)]
struct Order {
    id: u64,
}

#[derive(Debug, Serialize, Deserialize, Outgoing)]
struct PlanOrder {
    id: u64,
}

#[derive(Debug, Serialize, Deserialize, Outgoing)]
struct PlanItem {
    order_id: u64,
}

// ----------------------------------------------------------------------------- transactions

#[derive(Debug, Serialize, Deserialize, Outgoing)]
struct Fanout {
    id: u64,
    items: u64,
    /// Whether the handler commits its fan-out or aborts it, so one mount covers both paths.
    commit: bool,
}

#[derive(Debug, Serialize, Deserialize, PartialEq, Outgoing)]
#[outgoing(name = "shipments")]
struct Shipment {
    order_id: u64,
    item: u64,
}

#[derive(OutSlot)]
#[publishes(Shipment)]
struct Shipments;

#[subscriber("fanout-orders")]
async fn fan_out(
    order: &Fanout,
    Out(shipments): Out<impl TransactionalPublisher, Shipments>,
) -> HandlerOutcome {
    if shipments.begin_transaction().await.is_err() {
        return HandlerOutcome::retry();
    }
    for item in 0..order.items {
        let line = Shipment {
            order_id: order.id,
            item,
        };
        if shipments.message(&line).publish().await.is_err() {
            shipments.abort().await.ok();
            return HandlerOutcome::retry();
        }
    }
    let settled = if order.commit {
        shipments.commit().await
    } else {
        shipments.abort().await
    };
    if settled.is_err() {
        return HandlerOutcome::retry();
    }
    HandlerOutcome::ack()
}

/// The topic shows what a transaction committed; the slot records what the handler sent through
/// it, aborted or not.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_transactional_slot_publishes_only_what_it_commits() {
    let app = RustStream::new(AppInfo::new("svc", "0.1.0")).with_broker(broker(), |b| {
        b.include(fan_out)
            .out(
                Shipments,
                KafkaPublish::default().transactional_id("shipments-svc-1"),
            )
            .build()
    });
    let tb = TestApp::start(app).await.expect("start");

    tb.broker::<KafkaBroker>()
        .message(&Fanout {
            id: 1,
            items: 2,
            commit: false,
        })
        .to("fanout-orders")
        .publish()
        .await
        .expect("publish");
    tb.broker::<KafkaBroker>()
        .published::<Shipment>("shipments")
        .assert_not_called();
    tb.out::<Shipments>().assert_called(2);

    tb.broker::<KafkaBroker>()
        .message(&Fanout {
            id: 2,
            items: 2,
            commit: true,
        })
        .to("fanout-orders")
        .publish()
        .await
        .expect("publish");
    tb.broker::<KafkaBroker>()
        .published::<Shipment>("shipments")
        .assert_called(2)
        .with(&Shipment {
            order_id: 2,
            item: 1,
        });
    tb.broker::<KafkaBroker>()
        .subscriber("fanout-orders")
        .assert_called(2)
        .settled(HandlerOutcome::ack());
    tb.shutdown().await.expect("shutdown");
}

#[subscriber("lane-orders")]
async fn bill_lane(
    order: &PlanOrder,
    Ctx(partition): Ctx<Partition>,
    Out(lanes): Out<impl PartitionLanes>,
) -> HandlerOutcome {
    let Ok(publisher) = lanes.for_partition(partition).await else {
        return HandlerOutcome::retry();
    };
    if publisher.begin_transaction().await.is_err() {
        return HandlerOutcome::retry();
    }
    let payload = format!(r#"{{"order_id":{}}}"#, order.id);
    if publisher
        .send(
            OutgoingMessage::new("lane-items", payload.as_bytes()),
            None,
            FromFramework::__VALUE,
        )
        .await
        .is_err()
    {
        publisher.abort().await.ok();
        return HandlerOutcome::retry();
    }
    if publisher.commit().await.is_err() {
        return HandlerOutcome::retry();
    }
    HandlerOutcome::ack()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lane_publishes_through_its_partitions_transaction() {
    let app = RustStream::new(AppInfo::new("svc", "0.1.0")).with_broker(broker(), |b| {
        b.include(bill_lane)
            .out(
                DefaultSlot,
                KafkaPublish::default()
                    .transactional_id("lane-svc")
                    .per_partition(),
            )
            .build()
    });
    let tb = TestApp::start(app).await.expect("start");

    tb.broker::<KafkaBroker>()
        .message(&PlanOrder { id: 9 })
        .to("lane-orders")
        .publish()
        .await
        .expect("publish");

    tb.broker::<KafkaBroker>()
        .published::<PlanItem>("lane-items")
        .assert_called_once();
    tb.broker::<KafkaBroker>()
        .subscriber("lane-orders")
        .assert_called_once()
        .settled(HandlerOutcome::ack());
    tb.shutdown().await.expect("shutdown");
}

/// One record published in the transaction of its partition's lane.
async fn bill_in_lane(
    order: &PlanOrder,
    partition: i32,
    lanes: &impl PartitionLanes,
) -> HandlerOutcome {
    let Ok(publisher) = lanes.for_partition(partition).await else {
        return HandlerOutcome::retry();
    };
    if publisher.begin_transaction().await.is_err() {
        return HandlerOutcome::retry();
    }
    let payload = format!(r#"{{"order_id":{}}}"#, order.id);
    if publisher
        .send(
            OutgoingMessage::new("lane-items", payload.as_bytes()),
            None,
            FromFramework::__VALUE,
        )
        .await
        .is_err()
    {
        publisher.abort().await.ok();
        return HandlerOutcome::retry();
    }
    if publisher.commit().await.is_err() {
        return HandlerOutcome::retry();
    }
    HandlerOutcome::ack()
}

#[subscriber(KafkaTopic::new("shared-first").commit(Commit::Tracked))]
async fn bill_first(
    order: &PlanOrder,
    Ctx(partition): Ctx<Partition>,
    Out(lanes): Out<impl PartitionLanes>,
) -> HandlerOutcome {
    bill_in_lane(order, partition, lanes).await
}

#[subscriber(KafkaTopic::new("shared-second").commit(Commit::Tracked))]
async fn bill_second(
    order: &PlanOrder,
    Ctx(partition): Ctx<Partition>,
    Out(lanes): Out<impl PartitionLanes>,
) -> HandlerOutcome {
    bill_in_lane(order, partition, lanes).await
}

/// Two subscriptions that share one policy take the same lane id, so each fences the other once
/// and both go on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_subscriptions_sharing_a_per_partition_policy_both_go_on() {
    let lanes = KafkaPublish::default()
        .transactional_id("shared-lanes")
        .per_partition();
    let app = RustStream::new(AppInfo::new("svc", "0.1.0")).with_broker(broker(), |b| {
        b.include(bill_first)
            .out(DefaultSlot, lanes.clone())
            .build()
            .include(bill_second)
            .out(DefaultSlot, lanes)
            .build()
    });
    let tb = TestApp::start(app).await.expect("start");

    let topics = ["shared-first", "shared-second"].into_iter().cycle();
    for (id, topic) in (1..=6).zip(topics) {
        let order = PlanOrder { id };
        let published = tb
            .broker::<KafkaBroker>()
            .message(&order)
            .to(topic)
            .publish();
        // A lane that stays dead retries its record for ever.
        timeout(Duration::from_secs(10), published)
            .await
            .expect("the lane goes on")
            .expect("publish");
    }

    tb.broker::<KafkaBroker>()
        .published::<PlanItem>("lane-items")
        .assert_called(6);
    tb.shutdown().await.expect("shutdown");
}

#[derive(Debug, Serialize, Deserialize, PartialEq, Outgoing)]
struct Enriched {
    id: u64,
    enriched: bool,
}

#[subscriber(
    KafkaTopic::new("eos-in").commit(Commit::Transactional("enrich-1".to_owned())),
    reply("eos-out")
)]
async fn enrich(order: &Order) -> Enriched {
    Enriched {
        id: order.id,
        enriched: true,
    }
}

/// An exactly-once reply joins the pipeline's window and becomes visible when the window commits,
/// together with the consumed offset. The publish drives the reaction through that commit.
#[tokio::test(start_paused = true)]
async fn an_exactly_once_reply_lands_when_its_window_commits() {
    let window = Duration::from_millis(100);
    let app = RustStream::new(AppInfo::new("svc", "0.1.0")).with_broker(broker(), |b| {
        b.include(enrich)
            .out_reply(KafkaEosPublish::new("enrich-1").commit_interval(window))
            .transform(EosReplies)
    });
    let tb = TestApp::start(app).await.expect("start");

    tb.broker::<KafkaBroker>()
        .message(&Order { id: 1 })
        .to("eos-in")
        .publish()
        .await
        .expect("publish");
    tb.broker::<KafkaBroker>()
        .subscriber("eos-in")
        .assert_called_once()
        .settled(HandlerOutcome::ack());
    tb.broker::<KafkaBroker>()
        .published::<Enriched>("eos-out")
        .assert_called_once()
        .with(&Enriched {
            id: 1,
            enriched: true,
        });
}

/// A transactional producer is a client of its own, created when its slot is paired, and
/// librdkafka refuses to create it when the service turned idempotence off: the service does not
/// start, in process as on a cluster.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_transactional_producer_librdkafka_refuses_is_refused_at_startup() {
    let app = RustStream::new(AppInfo::new("svc", "0.1.0")).with_broker(
        broker().producer_config("enable.idempotence", "false"),
        |b| {
            b.include(fan_out)
                .out(
                    Shipments,
                    KafkaPublish::default().transactional_id("refused-svc-1"),
                )
                .build()
        },
    );
    let refused = TestApp::start(app)
        .await
        .expect_err("librdkafka refuses to create this producer, so the service must not start")
        .to_string();
    assert!(
        refused.contains("`transactional.id` requires `enable.idempotence=true`"),
        "{refused}"
    );
}

// ------------------------------------------------------------ retries in an exactly-once window

/// A unit of work that says how its own handling goes: how long a try takes, how much longer the
/// first one hangs, how many tries fail before publishing anything, how many fail after, and
/// whether the first one also publishes a record Kafka refuses.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Outgoing)]
struct Chunk {
    id: u64,
    work_ms: u64,
    hangs_ms: u64,
    fails_before_publish: u32,
    fails_after_publish: u32,
    refused_record: bool,
}

impl Chunk {
    fn new(id: u64) -> Self {
        Self {
            id,
            ..Self::default()
        }
    }
}

#[derive(Debug, Serialize, Deserialize, PartialEq, Outgoing)]
struct Converted {
    id: u64,
}

#[derive(OutSlot)]
#[publishes(Converted)]
struct Conversions;

/// How many times each chunk was tried, held in typed app state.
#[derive(Clone, Default)]
struct Tries(Arc<Mutex<HashMap<u64, u32>>>);

impl Tries {
    /// The number of tries this chunk had before the one starting now.
    fn next(&self, id: u64) -> u32 {
        let mut tries = self.0.lock().expect("tries mutex poisoned");
        let count = tries.entry(id).or_default();
        *count += 1;
        let earlier = *count - 1;
        drop(tries);
        earlier
    }
}

#[subscriber(
    KafkaTopics::new(["chunks", "other-chunks"])
        .commit(Commit::Transactional("converter-1".to_owned()))
)]
async fn convert(
    chunk: &Chunk,
    ctx: &mut Context<'_, KafkaContext, Tries>,
    Ctx(position): Ctx<Position>,
    Out(conversions): Out<impl Publisher<Options = EosOptions>, Conversions>,
) -> HandlerOutcome {
    let earlier = ctx.state().next(chunk.id);
    let hangs_ms = if earlier == 0 { chunk.hangs_ms } else { 0 };
    if chunk.work_ms + hangs_ms > 0 {
        sleep(Duration::from_millis(chunk.work_ms + hangs_ms)).await;
    }
    if earlier < chunk.fails_before_publish {
        return HandlerOutcome::retry();
    }
    let converted = Converted { id: chunk.id };
    let sent = conversions
        .message(&converted)
        .to("converted")
        .source(position.clone())
        .publish()
        .await;
    if sent.is_err() {
        return HandlerOutcome::retry();
    }
    if earlier == 0 && chunk.refused_record {
        // The handler overlooks the refusal and settles as if nothing happened.
        conversions
            .message(&converted)
            .to("not a topic")
            .source(position)
            .publish()
            .await
            .ok();
    }
    if earlier < chunk.fails_before_publish + chunk.fails_after_publish {
        return HandlerOutcome::retry();
    }
    HandlerOutcome::ack()
}

/// What a run of the converter over a set of chunks came to.
struct Run {
    /// The ids of the committed output, sorted.
    converted: Vec<u64>,
    /// How many times a handler was called.
    calls: usize,
    /// How long the whole run took on the test's clock.
    took: Duration,
}

/// Runs the converter over chunks published together, each to its topic, with a transaction
/// deadline far longer than any of these runs may take.
// A test drives the app on its own task; the app's cold path carries no Send.
#[allow(clippy::future_not_send)]
async fn convert_all(pool: Pool, chunks: Vec<(&str, Chunk)>) -> Run {
    let app = RustStream::new(AppInfo::new("svc", "0.1.0"))
        .on_startup(|()| async { Ok::<_, Infallible>(Tries::default()) })
        .with_broker(broker(), |b| {
            let mounted = match pool {
                Pool::Any(count) => convert.workers(count),
                Pool::ByPartition(count) => convert.workers_by_key(count),
            };
            b.include(mounted)
                .out(
                    Conversions,
                    KafkaEosPublish::new("converter-1").transaction_timeout(DEADLINE),
                )
                // A set of topics names where a deferred copy would go; these handlers defer none.
                .out_retry(KafkaPublish::default())
                .to("chunks.deferred")
                .build()
        });
    let tb = TestApp::start(app).await.expect("start");
    let started = Instant::now();
    let kafka = tb.broker::<KafkaBroker>();
    let published = join_all(
        chunks
            .iter()
            .map(|(topic, chunk)| kafka.message(chunk).to(*topic).publish()),
    )
    .await;
    for outcome in published {
        outcome.expect("the publish drives the reaction to a standstill");
    }
    let took = started.elapsed();
    let mut converted: Vec<u64> = kafka
        .published::<Converted>("converted")
        .decoded()
        .into_iter()
        .map(|converted| converted.id)
        .collect();
    converted.sort_unstable();
    let calls = kafka
        .subscriber("chunks,other-chunks")
        .received::<Chunk>()
        .len();
    tb.shutdown().await.expect("shutdown");
    Run {
        converted,
        calls,
        took,
    }
}

/// The transaction deadline of these runs, which nothing but a hung handler may wait out.
const DEADLINE: Duration = Duration::from_secs(50);

/// Well under the deadline, and well over a few commit intervals.
const PROMPT: Duration = Duration::from_secs(2);

/// How the subscription spreads its deliveries over workers.
#[derive(Debug, Clone, Copy)]
enum Pool {
    /// Any free worker takes the next delivery.
    Any(NonZeroUsize),
    /// A partition stays on one worker, in order.
    ByPartition(NonZeroUsize),
}

const ONE_WORKER: Pool = Pool::Any(nonzero!(1));
const FOUR_WORKERS: Pool = Pool::Any(nonzero!(4));

const EVERY_POOL: [Pool; 3] = [ONE_WORKER, FOUR_WORKERS, Pool::ByPartition(nonzero!(4))];

/// A delivery retried before it published anything comes back at once, with nothing else on the
/// topic to carry it.
#[tokio::test(start_paused = true)]
async fn a_retry_before_any_publish_comes_back_on_an_idle_topic() {
    let failing = Chunk {
        fails_before_publish: 2,
        ..Chunk::new(0)
    };
    let run = convert_all(ONE_WORKER, vec![("chunks", failing)]).await;
    assert_eq!(run.converted, [0]);
    assert_eq!(run.calls, 3, "two retries and the try that succeeded");
    assert!(run.took < PROMPT, "took {:?}", run.took);
}

/// Deliveries of the partition that publish while an earlier one is being retried do not carry
/// the committed position past it.
#[tokio::test(start_paused = true)]
async fn a_retry_before_any_publish_is_not_passed_by_its_partition() {
    for pool in EVERY_POOL {
        let failing = Chunk {
            fails_before_publish: 1,
            ..Chunk::new(0)
        };
        let mut chunks = vec![("chunks", failing)];
        chunks.extend((1..6).map(|id| ("chunks", Chunk::new(id))));
        let run = convert_all(pool, chunks).await;
        assert_eq!(run.converted, [0, 1, 2, 3, 4, 5], "{pool:?}");
        assert_eq!(run.calls, 7, "only the retried chunk runs twice, {pool:?}");
        assert!(run.took < PROMPT, "took {:?}, {pool:?}", run.took);
    }
}

/// Deliveries already queued on the lane ahead of the retried one publish once the commit
/// interval is over. The window waits for the retried delivery and takes them in meanwhile:
/// turned away until the next window, they would keep the retried one from its turn.
#[tokio::test(start_paused = true)]
async fn a_window_waiting_for_a_retry_keeps_its_lanes_moving() {
    for pool in EVERY_POOL {
        let working = |id, work_ms| Chunk {
            work_ms,
            ..Chunk::new(id)
        };
        let failing = Chunk {
            fails_before_publish: 1,
            ..working(0, 250)
        };
        let chunks = vec![
            ("chunks", failing),
            ("chunks", working(1, 0)),
            ("chunks", working(2, 150)),
            ("chunks", working(3, 150)),
        ];
        let run = convert_all(pool, chunks).await;
        assert_eq!(run.converted, [0, 1, 2, 3], "{pool:?}");
        assert_eq!(run.calls, 5, "only the retried chunk runs twice, {pool:?}");
        assert!(run.took < PROMPT, "took {:?}, {pool:?}", run.took);
    }
}

/// A window one of whose participants was retried aborts at once and replays: every output is
/// committed once, the ones of another partition in the same window among them.
#[tokio::test(start_paused = true)]
async fn a_retry_after_a_publish_aborts_the_window_at_once() {
    for pool in EVERY_POOL {
        let failing = Chunk {
            work_ms: 10,
            fails_after_publish: 1,
            ..Chunk::new(2)
        };
        let chunks = vec![
            ("other-chunks", Chunk::new(0)),
            ("chunks", Chunk::new(1)),
            ("chunks", failing),
            ("chunks", Chunk::new(3)),
        ];
        let run = convert_all(pool, chunks).await;
        assert_eq!(run.converted, [0, 1, 2, 3], "{pool:?}");
        assert!(run.took < PROMPT, "took {:?}, {pool:?}", run.took);
    }
}

/// A delivery still running when its window aborts is read again with the window, so what the
/// old run publishes afterwards is refused instead of being committed beside the new run's.
#[tokio::test(start_paused = true)]
async fn a_run_the_abort_left_behind_publishes_nothing() {
    let failing = Chunk {
        fails_after_publish: 1,
        ..Chunk::new(0)
    };
    let long = Chunk {
        work_ms: 400,
        ..Chunk::new(1)
    };
    let chunks = vec![("chunks", failing), ("chunks", long)];
    let run = convert_all(FOUR_WORKERS, chunks).await;
    assert_eq!(run.converted, [0, 1]);
    assert_eq!(run.calls, 4, "both chunks run again after the abort");
    assert!(run.took < PROMPT, "took {:?}", run.took);
}

/// A window whose participant hangs is aborted a tenth of the transaction's time before it ends:
/// the publisher lives, the window is read again and commits, and the hung run publishes nothing
/// when it wakes.
#[tokio::test(start_paused = true)]
async fn a_hung_delivery_holds_its_window_until_the_deadline() {
    let hung = Chunk {
        hangs_ms: 47_000,
        ..Chunk::new(0)
    };
    let chunks = vec![("chunks", hung), ("chunks", Chunk::new(1))];
    let run = convert_all(FOUR_WORKERS, chunks).await;
    assert_eq!(run.converted, [0, 1]);
    assert_eq!(run.calls, 4, "both chunks run again after the abort");
    let aborts_after = DEADLINE.saturating_sub(DEADLINE / 10);
    assert!(
        (aborts_after..DEADLINE).contains(&run.took),
        "took {:?}",
        run.took
    );
}

/// A publish that fails poisons the window whatever the handler answers: the window aborts at
/// once and is read again.
#[tokio::test(start_paused = true)]
async fn a_failed_publish_aborts_the_window_at_once() {
    let refused = Chunk {
        refused_record: true,
        ..Chunk::new(0)
    };
    let chunks = vec![("chunks", refused), ("chunks", Chunk::new(1))];
    let run = convert_all(ONE_WORKER, chunks).await;
    assert_eq!(run.converted, [0, 1]);
    assert!(run.calls > 2, "the window is read again");
    assert!(run.took < PROMPT, "took {:?}", run.took);
}

#[derive(OutSlot)]
#[publishes(Converted)]
struct Fanned;

#[subscriber(
    KafkaTopic::new("fan-in")
        .group("fan-fast")
        .commit(Commit::Transactional("fan".to_owned()))
)]
async fn fan_fast(
    order: &Order,
    Ctx(position): Ctx<Position>,
    Out(fanned): Out<impl Publisher<Options = EosOptions>, Fanned>,
) -> HandlerOutcome {
    let sent = fanned
        .message(&Converted { id: order.id })
        .to("fan-fast-out")
        .source(position)
        .publish()
        .await;
    if sent.is_err() {
        return HandlerOutcome::retry();
    }
    HandlerOutcome::ack()
}

/// Publishes, takes longer than a commit interval, and hands its first try back.
#[subscriber(
    KafkaTopic::new("fan-in")
        .group("fan-slow")
        .commit(Commit::Transactional("fan".to_owned()))
)]
async fn fan_slow(
    order: &Order,
    ctx: &mut Context<'_, KafkaContext, Tries>,
    Ctx(position): Ctx<Position>,
    Out(fanned): Out<impl Publisher<Options = EosOptions>, Fanned>,
) -> HandlerOutcome {
    let earlier = ctx.state().next(order.id);
    let sent = fanned
        .message(&Converted { id: order.id })
        .to("fan-slow-out")
        .source(position)
        .publish()
        .await;
    sleep(Duration::from_millis(500)).await;
    if sent.is_err() || earlier == 0 {
        return HandlerOutcome::retry();
    }
    HandlerOutcome::ack()
}

/// Two groups of one topic share a pipeline, and each commits its own output against its own
/// offset: the progress of one never lets a window commit the other's output.
#[tokio::test(start_paused = true)]
async fn each_group_of_a_shared_window_commits_its_output_once() {
    let app = RustStream::new(AppInfo::new("svc", "0.1.0"))
        .on_startup(|()| async { Ok::<_, Infallible>(Tries::default()) })
        .with_broker(broker(), |b| {
            b.include(fan_fast)
                .out(Fanned, KafkaEosPublish::new("fan"))
                .build()
                .include(fan_slow)
                .out(Fanned, KafkaEosPublish::new("fan"))
                .build()
        });
    let tb = TestApp::start(app).await.expect("start");
    let kafka = tb.broker::<KafkaBroker>();
    kafka
        .message(&Order { id: 1 })
        .to("fan-in")
        .publish()
        .await
        .expect("publish");
    for output in ["fan-fast-out", "fan-slow-out"] {
        kafka.published::<Converted>(output).assert_called_once();
    }
    tb.shutdown().await.expect("shutdown");
}

#[subscriber(KafkaTopic::new("unpaired-in").commit(Commit::Transactional("unpaired-1".to_owned())))]
async fn forget_the_source(
    order: &Order,
    Out(conversions): Out<impl Publisher<Options = EosOptions>, Conversions>,
) -> HandlerOutcome {
    let converted = Converted { id: order.id };
    match conversions
        .message(&converted)
        .to("converted")
        .publish()
        .await
    {
        Ok(()) => HandlerOutcome::ack(),
        Err(err) => {
            assert!(err.to_string().contains(".source(position)"), "{err}");
            HandlerOutcome::drop()
        }
    }
}

/// A record that names no source delivery has no offset to commit with, so it is refused rather
/// than published outside the window, and the error names the step that is missing.
#[tokio::test(start_paused = true)]
async fn a_record_without_a_source_is_refused() {
    let app = RustStream::new(AppInfo::new("svc", "0.1.0")).with_broker(broker(), |b| {
        b.include(forget_the_source)
            .out(Conversions, KafkaEosPublish::new("unpaired-1"))
            .build()
    });
    let tb = TestApp::start(app).await.expect("start");
    let kafka = tb.broker::<KafkaBroker>();
    kafka
        .message(&Order { id: 1 })
        .to("unpaired-in")
        .publish()
        .await
        .expect("publish");
    kafka
        .subscriber("unpaired-in")
        .assert_called_once()
        .settled(HandlerOutcome::drop());
    kafka
        .published::<Converted>("converted")
        .assert_not_called();
    tb.shutdown().await.expect("shutdown");
}

#[subscriber(KafkaTopic::new("placed-in").commit(Commit::Transactional("placed-1".to_owned())))]
async fn place(
    order: &Order,
    Ctx(position): Ctx<Position>,
    Out(conversions): Out<impl Publisher<Options = EosOptions>, Conversions>,
) -> HandlerOutcome {
    let converted = Converted { id: order.id };
    let sent = conversions
        .message(&converted)
        .to("converted")
        .source(position)
        .partition(0)
        .publish()
        .await;
    if sent.is_err() {
        return HandlerOutcome::retry();
    }
    HandlerOutcome::ack()
}

/// The slot records what the handler set on its publish, the pin and the source delivery alike.
#[tokio::test(start_paused = true)]
async fn an_exactly_once_slot_reports_its_source_and_partition() {
    let app = RustStream::new(AppInfo::new("svc", "0.1.0")).with_broker(broker(), |b| {
        b.include(place)
            .out(Conversions, KafkaEosPublish::new("placed-1"))
            .build()
    });
    let tb = TestApp::start(app).await.expect("start");
    tb.broker::<KafkaBroker>()
        .message(&Order { id: 1 })
        .to("placed-in")
        .publish()
        .await
        .expect("publish");
    let expected = EosOptions::default()
        .source(RecordPosition::new("placed-in", 0, 0))
        .partition(0);
    tb.out::<Conversions>()
        .assert_called_once()
        .with_options(&expected);
    tb.shutdown().await.expect("shutdown");
}

/// A cycle of partitions over an exactly-once reply writes beside the source, so the reply still
/// joins its window. The in-process topic has one partition, which the cycle names.
#[tokio::test(start_paused = true)]
async fn a_partition_cycle_keeps_an_exactly_once_reply_in_its_window() {
    let app = RustStream::new(AppInfo::new("svc", "0.1.0")).with_broker(broker(), |b| {
        b.include(enrich)
            .out_reply(KafkaEosPublish::new("enrich-1"))
            .transform(EosReplies)
            .transform(RoundRobin::partitions(1))
    });
    let tb = TestApp::start(app).await.expect("start");
    let kafka = tb.broker::<KafkaBroker>();
    kafka
        .message(&Order { id: 1 })
        .to("eos-in")
        .publish()
        .await
        .expect("publish");
    kafka
        .published::<Enriched>("eos-out")
        .assert_called_once()
        .with_options(
            &EosOptions::default()
                .source(RecordPosition::new("eos-in", 0, 0))
                .partition(0),
        );
    tb.shutdown().await.expect("shutdown");
}

/// Books the order, then goes back to it once: the record it published and the seek both start
/// from the one position the handler read.
#[subscriber(KafkaTopic::new("rewound-in").commit(Commit::Transactional("rewound-1".to_owned())))]
async fn book_and_rewind(
    order: &Order,
    ctx: &mut Context<'_, KafkaContext, Tries>,
    Ctx(position): Ctx<Position>,
    Ctx(seeker): Ctx<SeekHandle>,
    Out(conversions): Out<impl Publisher<Options = EosOptions>, Conversions>,
) -> HandlerOutcome {
    let first = ctx.state().next(order.id) == 0;
    let sent = conversions
        .message(&Converted { id: order.id })
        .to("converted")
        .source(position.clone())
        .publish()
        .await;
    if sent.is_err() || (first && seeker.seek(position.into()).await.is_err()) {
        return HandlerOutcome::retry();
    }
    HandlerOutcome::ack()
}

/// The seek brings the same record back and voids the window its first run published into, so the
/// output holds the second run's record alone.
#[tokio::test(start_paused = true)]
async fn one_position_pairs_a_publish_and_seeks_back_to_its_record() {
    let app = RustStream::new(AppInfo::new("svc", "0.1.0"))
        .on_startup(|()| async { Ok::<_, Infallible>(Tries::default()) })
        .with_broker(broker(), |b| {
            b.include(book_and_rewind)
                .out(Conversions, KafkaEosPublish::new("rewound-1"))
                .build()
        });
    let tb = TestApp::start(app).await.expect("start");
    let kafka = tb.broker::<KafkaBroker>();
    for id in 0..2 {
        kafka
            .message(&Order { id })
            .to("rewound-in")
            .publish()
            .await
            .expect("publish");
    }
    let seen: Vec<u64> = kafka
        .subscriber("rewound-in")
        .received::<Order>()
        .into_iter()
        .map(|order| order.id)
        .collect();
    assert_eq!(seen, [0, 0, 1, 1], "each record comes back once");
    let converted = kafka.published::<Converted>("converted").decoded();
    assert_eq!(converted, [Converted { id: 0 }, Converted { id: 1 }]);
    tb.shutdown().await.expect("shutdown");
}

// ----------------------------------------------------------------------------- batches

/// One record a batch handler folds into its combined result, naming its own place in the log.
#[derive(Debug, Clone, Serialize, Deserialize, Outgoing)]
struct Piece {
    topic: String,
    offset: i64,
    /// How long the first `slow_tries` tries of a batch holding it take.
    work_ms: u64,
    slow_tries: u32,
}

impl Piece {
    fn new(topic: &str, offset: i64) -> Self {
        Self {
            topic: topic.to_owned(),
            offset,
            work_ms: 0,
            slow_tries: 0,
        }
    }

    fn slow(mut self, work_ms: u64, tries: u32) -> Self {
        self.work_ms = work_ms;
        self.slow_tries = tries;
        self
    }

    fn name(&self) -> String {
        format!("{}@{}", self.topic, self.offset)
    }
}

/// The inputs one publish stands for.
#[derive(Debug, Serialize, Deserialize, PartialEq, Outgoing)]
struct Merged {
    inputs: Vec<String>,
}

#[derive(OutSlot)]
#[publishes(Merged)]
struct Merges;

#[derive(OutSlot)]
#[publishes(Piece)]
struct FollowUps;

/// What the first batch does beyond publishing its result.
#[derive(Debug, Clone, Copy, Default)]
enum FirstBatch {
    #[default]
    Acks,
    /// Stays running until the window it published into has aborted.
    WaitsForTheAbort,
    /// Sends a record to the other topic, outlives the commit interval, then settles.
    SendsAndStays { retry: bool },
    /// Publishes, outlives the abort of its window and the replay of its records, then publishes
    /// again.
    PublishesAgainAfterTheReplay,
    /// Publishes only after another batch's aborted window had its first record read again. That
    /// other batch is the next one, which publishes and asks to come back.
    PublishesAfterTheRewind,
}

/// What the batch handlers saw, and how they meet the delivery that aborts their window.
#[derive(Debug, Clone, Default)]
struct Meeting {
    first_batch: FirstBatch,
    batches: Arc<Mutex<Vec<Vec<String>>>>,
    published: Arc<Notify>,
    aborted: Arc<Notify>,
    /// The first batch is in the handler.
    started: Arc<Notify>,
    /// A later batch holding `left@0` has published.
    replayed: Arc<Notify>,
    poison_tries: Arc<Mutex<u32>>,
}

impl Meeting {
    fn first(first_batch: FirstBatch) -> Self {
        Self {
            first_batch,
            ..Self::default()
        }
    }

    /// Records a batch and answers how many came before it and how often its first input did.
    fn saw(&self, pieces: &[Piece]) -> (usize, usize) {
        let mut batches = self.batches.lock().expect("batches mutex poisoned");
        let name = pieces[0].name();
        let tries = batches.iter().filter(|batch| batch.contains(&name)).count();
        let earlier = batches.len();
        batches.push(pieces.iter().map(Piece::name).collect());
        drop(batches);
        (earlier, tries)
    }

    fn batches(&self) -> Vec<Vec<String>> {
        self.batches.lock().expect("batches mutex poisoned").clone()
    }
}

/// Publishes one result for the whole batch, on behalf of its first record.
#[subscriber(
    KafkaTopics::new(["left", "right"]).commit(Commit::Transactional("merger-1".to_owned()))
)]
async fn merge(
    pieces: &[Piece],
    ctx: &mut Context<'_, KafkaBatchContext, Meeting>,
    Out(merges): Out<impl Publisher<Options = EosOptions>, Merges>,
    Out(follow_ups): Out<impl Publisher, FollowUps>,
) -> HandlerOutcome {
    let (earlier, tries) = ctx.state().saw(pieces);
    let first = &pieces[0];
    if tries < first.slow_tries as usize {
        sleep(Duration::from_millis(first.work_ms)).await;
    }
    let first_batch = ctx.state().first_batch;
    if earlier == 0 && matches!(first_batch, FirstBatch::PublishesAfterTheRewind) {
        ctx.state().started.notify_one();
        ctx.state().replayed.notified().await;
    }
    let merged = Merged {
        inputs: pieces.iter().map(Piece::name).collect(),
    };
    let sent = merges
        .message(&merged)
        .to("merged")
        .source(ctx.context(Position))
        .publish()
        .await;
    if sent.is_err() {
        return HandlerOutcome::retry();
    }
    if earlier > 0 {
        if pieces.iter().any(|piece| piece.name() == "left@0") {
            ctx.state().replayed.notify_one();
        }
        return match first_batch {
            FirstBatch::PublishesAfterTheRewind if earlier == 1 => HandlerOutcome::retry(),
            _ => HandlerOutcome::ack(),
        };
    }
    ctx.state().published.notify_one();
    match first_batch {
        FirstBatch::Acks | FirstBatch::PublishesAfterTheRewind => {}
        FirstBatch::PublishesAgainAfterTheReplay => {
            ctx.state().aborted.notified().await;
            ctx.state().replayed.notified().await;
            let again = merges
                .message(&merged)
                .to("merged")
                .source(ctx.context(Position))
                .publish()
                .await;
            if again.is_err() {
                return HandlerOutcome::retry();
            }
        }
        FirstBatch::WaitsForTheAbort => ctx.state().aborted.notified().await,
        FirstBatch::SendsAndStays { retry } => {
            let other = Piece::new("right", 0).slow(200, 1);
            if follow_ups
                .message(&other)
                .to("right")
                .publish()
                .await
                .is_err()
            {
                return HandlerOutcome::retry();
            }
            sleep(Duration::from_millis(500)).await;
            if retry {
                return HandlerOutcome::retry();
            }
        }
    }
    HandlerOutcome::ack()
}

/// Another delivery of the pipeline, which publishes after the batch did and asks to come back.
#[subscriber(KafkaTopic::new("side").commit(Commit::Transactional("merger-1".to_owned())))]
async fn poison(
    order: &Order,
    ctx: &mut Context<'_, KafkaContext, Meeting>,
    Ctx(position): Ctx<Position>,
    Out(merges): Out<impl Publisher<Options = EosOptions>, Merges>,
) -> HandlerOutcome {
    let earlier = {
        let mut tries = ctx
            .state()
            .poison_tries
            .lock()
            .expect("tries mutex poisoned");
        *tries += 1;
        *tries - 1
    };
    if earlier == 0 {
        ctx.state().published.notified().await;
        // The test's clock moves only once every task is idle: the batch has settled by then.
        sleep(Duration::from_millis(10)).await;
    }
    let merged = Merged {
        inputs: vec![format!("side {}", order.id)],
    };
    let sent = merges
        .message(&merged)
        .to("side-out")
        .source(position)
        .publish()
        .await;
    if earlier == 0 || sent.is_err() {
        return HandlerOutcome::retry();
    }
    // A publish of the next try is admitted only once the aborted window is over.
    ctx.state().aborted.notify_one();
    HandlerOutcome::ack()
}

/// What a run of the merger came to.
struct Merger {
    /// Every input of the committed results, sorted.
    committed: Vec<String>,
    /// The inputs of every batch the handler was called with.
    batches: Vec<Vec<String>>,
}

#[allow(clippy::future_not_send)]
async fn run_merger(
    meeting: Meeting,
    batch: NonZeroUsize,
    workers: NonZeroUsize,
    pieces: Vec<Piece>,
    poisoned: bool,
) -> Merger {
    let state = meeting.clone();
    let app = RustStream::new(AppInfo::new("svc", "0.1.0"))
        .on_startup(move |()| async move { Ok::<_, Infallible>(state) })
        .with_broker(broker(), |b| {
            b.include(merge.batch(batch).workers(workers))
                .out(
                    Merges,
                    KafkaEosPublish::new("merger-1").transaction_timeout(DEADLINE),
                )
                .out(FollowUps, KafkaPublish::default())
                .out_retry(KafkaPublish::default())
                .to("merger.deferred")
                .build()
                .include(poison)
                .out(
                    Merges,
                    KafkaEosPublish::new("merger-1").transaction_timeout(DEADLINE),
                )
                .build()
        });
    let tb = TestApp::start(app).await.expect("start");
    let kafka = tb.broker::<KafkaBroker>();
    let inputs = join_all(
        pieces
            .iter()
            .map(|piece| kafka.message(piece).to(piece.topic.as_str()).publish()),
    );
    let side = async {
        if poisoned {
            kafka
                .message(&Order { id: 1 })
                .to("side")
                .publish()
                .await
                .expect("publish the poison");
        }
        if matches!(meeting.first_batch, FirstBatch::PublishesAfterTheRewind) {
            meeting.started.notified().await;
            kafka
                .message(&Piece::new("left", 1))
                .to("left")
                .publish()
                .await
                .expect("publish the late input");
        }
    };
    let (published, ()) = tokio::join!(inputs, side);
    for outcome in published {
        outcome.expect("the publish drives the reaction to a standstill");
    }
    let mut committed: Vec<String> = kafka
        .published::<Merged>("merged")
        .decoded()
        .into_iter()
        .flat_map(|merged| merged.inputs)
        .collect();
    committed.sort();
    tb.shutdown().await.expect("shutdown");
    Merger {
        committed,
        batches: meeting.batches(),
    }
}

/// A combined result of two partitions is aborted after its batch settled: both inputs come back.
#[tokio::test(start_paused = true)]
async fn an_aborted_window_delivers_the_whole_acked_batch_again() {
    let run = run_merger(
        Meeting::first(FirstBatch::Acks),
        nonzero!(8),
        nonzero!(1),
        vec![Piece::new("left", 0), Piece::new("right", 0)],
        true,
    )
    .await;
    assert_eq!(
        run.batches,
        [["left@0", "right@0"], ["left@0", "right@0"]],
        "the window aborted and the whole batch came again"
    );
    assert_eq!(run.committed, ["left@0", "right@0"]);
}

/// The window aborts while the batch is still running: its late ack settles nothing.
#[tokio::test(start_paused = true)]
async fn an_abort_under_a_running_batch_delivers_the_whole_batch_again() {
    let run = run_merger(
        Meeting::first(FirstBatch::WaitsForTheAbort),
        nonzero!(8),
        nonzero!(1),
        vec![Piece::new("left", 0), Piece::new("right", 0)],
        true,
    )
    .await;
    assert_eq!(
        run.batches,
        [["left@0", "right@0"], ["left@0", "right@0"]],
        "the window aborted and the whole batch came again"
    );
    assert_eq!(run.committed, ["left@0", "right@0"]);
}

/// A batch still running longer than the transaction may take, on partitions another batch has no
/// records of, is no part of that batch's window.
#[tokio::test(start_paused = true)]
async fn a_slow_batch_does_not_hold_up_a_batch_of_other_partitions() {
    let run = run_merger(
        Meeting::default(),
        nonzero!(1),
        nonzero!(2),
        vec![
            Piece::new("right", 0).slow(46_000, 1),
            Piece::new("left", 0).slow(10, 1),
        ],
        false,
    )
    .await;
    assert_eq!(run.committed, ["left@0", "right@0"]);
    assert_eq!(
        run.batches.len(),
        2,
        "neither came again: {:?}",
        run.batches
    );
}

/// The group's offset cannot pass an earlier batch of the same partition, so the window of the
/// later one waits for it, for as long as the transaction may take, then aborts and says why.
#[tokio::test(start_paused = true)]
async fn a_slow_earlier_batch_of_one_partition_stalls_the_later_ones_window() {
    let log = Log::default();
    // With a single dispatcher in the process, a callsite first met on another test's thread is
    // judged by that thread's default and switched off for good; a second one rules that out.
    let _second = tracing::Dispatch::new(log.clone());
    let _guard = tracing::subscriber::set_default(log.clone());
    let run = run_merger(
        Meeting::default(),
        nonzero!(1),
        nonzero!(2),
        vec![
            Piece::new("left", 0).slow(46_000, 2),
            Piece::new("left", 1).slow(10, 1),
        ],
        false,
    )
    .await;
    let stalls = log.lines("EOS window stalled");
    assert_eq!(run.committed, ["left@0", "left@1"]);
    assert!(
        !stalls.is_empty()
            && stalls.iter().all(|line| line
                .contains("the handler of subscription \"left,right\", consumer group \"svc\"")
                && line.contains("has not settled left[0] offset 0")),
        "{stalls:?}"
    );
}

/// A batch handed out after a publish is not part of that publish's window: its own publish waits
/// for the next one, and its offset goes out with its result.
#[tokio::test(start_paused = true)]
async fn a_batch_handed_out_after_a_publish_goes_into_the_next_window() {
    for retry in [false, true] {
        let run = run_merger(
            Meeting::first(FirstBatch::SendsAndStays { retry }),
            nonzero!(1),
            nonzero!(2),
            vec![Piece::new("left", 0)],
            false,
        )
        .await;
        assert_eq!(run.committed, ["left@0", "right@0"], "retry: {retry}");
        let later = run.batches.iter().filter(|batch| *batch == &["right@0"]);
        assert_eq!(later.count(), 1, "retry: {retry}, {:?}", run.batches);
    }
}

/// The slow run publishes after its records were read again and the replay published: it is
/// refused, so every input stands once.
#[tokio::test(start_paused = true)]
async fn a_batch_publishes_nothing_once_its_replay_was_collected() {
    let run = run_merger(
        Meeting::first(FirstBatch::PublishesAgainAfterTheReplay),
        nonzero!(8),
        nonzero!(2),
        vec![Piece::new("left", 0), Piece::new("right", 0)],
        true,
    )
    .await;
    assert_eq!(run.batches[0], ["left@0", "right@0"], "one batch of both");
    assert_eq!(run.committed, ["left@0", "right@0"]);
}

/// Another batch's aborted window takes the partition of a slow batch's first record back. The
/// slow batch is refused, and its record of the other partition comes back after its retry.
#[tokio::test(start_paused = true)]
async fn a_batch_whose_first_partition_was_read_again_hands_back_the_rest() {
    let run = run_merger(
        Meeting::first(FirstBatch::PublishesAfterTheRewind),
        nonzero!(2),
        nonzero!(2),
        vec![Piece::new("left", 0), Piece::new("right", 0)],
        false,
    )
    .await;
    assert_eq!(run.batches[0], ["left@0", "right@0"], "one batch of both");
    assert_eq!(run.committed, ["left@0", "left@1", "right@0"]);
    let right_again = run.batches[1..]
        .iter()
        .flatten()
        .filter(|name| *name == "right@0");
    assert_eq!(right_again.count(), 1, "{:?}", run.batches);
}

/// The first record of a batch does not decode: the result of the rest is committed once.
#[tokio::test(start_paused = true)]
async fn a_batch_whose_first_record_does_not_decode_publishes_the_rest_once() {
    let state = Meeting::default();
    let handled = state.clone();
    let app = RustStream::new(AppInfo::new("svc", "0.1.0"))
        .on_startup(move |()| async move { Ok::<_, Infallible>(state) })
        .with_broker(broker(), |b| {
            b.include(merge.batch(nonzero!(8)))
                .out(
                    Merges,
                    KafkaEosPublish::new("merger-1").transaction_timeout(DEADLINE),
                )
                .out(FollowUps, KafkaPublish::default())
                .out_retry(KafkaPublish::default())
                .to("merger.deferred")
                .build()
        });
    let tb = TestApp::start(app).await.expect("start");
    let kafka = tb.broker::<KafkaBroker>();
    let piece = Piece::new("left", 1);
    let (bad, good) = tokio::join!(
        kafka.message(&Order { id: 1 }).to("left").publish(),
        kafka.message(&piece).to("left").publish(),
    );
    bad.expect("publish the undecodable record");
    good.expect("publish the input");
    kafka
        .published::<Merged>("merged")
        .assert_called(1)
        .with(&Merged {
            inputs: vec!["left@1".to_owned()],
        });
    tb.shutdown().await.expect("shutdown");
    assert_eq!(handled.batches(), [["left@1"]]);
}

#[subscriber(
    KafkaTopic::new("unnamed").commit(Commit::Transactional("nobody".to_owned()))
)]
async fn book_unnamed(_order: &Order) -> HandlerOutcome {
    HandlerOutcome::ack()
}

#[subscriber(
    KafkaTopic::new("named").commit(Commit::Transactional("somebody".to_owned()))
)]
async fn book_named(
    _order: &Order,
    Out(_shipments): Out<impl Publisher, Shipments>,
) -> HandlerOutcome {
    HandlerOutcome::ack()
}

/// The line a subscription whose pipeline id no publisher holds is closed with.
const NO_PUBLISHER: &str = "no exactly-once publisher holds the pipeline id";

/// Offsets such a subscription settled are committed by nothing: it says so once, as it closes.
#[tokio::test(start_paused = true)]
async fn a_pipeline_id_no_publisher_names_is_warned_about_once() {
    let log = Log::default();
    let _second = tracing::Dispatch::new(log.clone());
    let _guard = tracing::subscriber::set_default(log.clone());
    let app = RustStream::new(AppInfo::new("svc", "0.1.0"))
        .with_broker(broker(), |b| b.include(book_unnamed));
    let tb = TestApp::start(app).await.expect("start");
    for id in [1, 2] {
        tb.broker::<KafkaBroker>()
            .message(&Order { id })
            .to("unnamed")
            .publish()
            .await
            .expect("publish");
    }
    assert_eq!(
        log.lines(NO_PUBLISHER),
        [""; 0],
        "certain only at the close"
    );
    tb.shutdown().await.expect("shutdown");
    let warnings = log.lines(NO_PUBLISHER);
    assert_eq!(warnings.len(), 1, "{warnings:?}");
    assert!(warnings[0].contains("\"nobody\""), "{warnings:?}");
}

/// A publisher that names the id takes the warning away, as does a subscription that settled
/// nothing.
#[tokio::test(start_paused = true)]
async fn a_named_pipeline_id_and_an_idle_subscription_are_not_warned_about() {
    let log = Log::default();
    let _second = tracing::Dispatch::new(log.clone());
    let _guard = tracing::subscriber::set_default(log.clone());
    let app = RustStream::new(AppInfo::new("svc", "0.1.0")).with_broker(broker(), |b| {
        b.include(book_named)
            .out(Shipments, KafkaEosPublish::new("somebody"))
            .build()
            .include(book_unnamed)
    });
    let tb = TestApp::start(app).await.expect("start");
    tb.broker::<KafkaBroker>()
        .message(&Order { id: 1 })
        .to("named")
        .publish()
        .await
        .expect("publish");
    tb.shutdown().await.expect("shutdown");
    assert_eq!(log.lines(NO_PUBLISHER), [""; 0]);
}

/// The messages logged on the thread that installed it.
#[derive(Debug, Clone, Default)]
struct Log(Arc<Mutex<Vec<String>>>);

impl Log {
    fn lines(&self, containing: &str) -> Vec<String> {
        let lines = self.0.lock().expect("log mutex poisoned");
        lines
            .iter()
            .filter(|line| line.contains(containing))
            .cloned()
            .collect()
    }
}

impl Subscriber for Log {
    fn enabled(&self, _: &Metadata<'_>) -> bool {
        true
    }

    fn new_span(&self, _: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }

    fn record(&self, _: &Id, _: &Record<'_>) {}

    fn record_follows_from(&self, _: &Id, _: &Id) {}

    fn event(&self, event: &Event<'_>) {
        struct Message(String);
        impl Visit for Message {
            fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
                if field.name() == "message" {
                    self.0 = format!("{value:?}");
                }
            }
        }
        let mut message = Message(String::new());
        event.record(&mut message);
        self.0.lock().expect("log mutex poisoned").push(message.0);
    }

    fn enter(&self, _: &Id) {}

    fn exit(&self, _: &Id) {}
}

// ----------------------------------------------------------------- replies, mount by mount

/// What a run of a mount left in process.
#[derive(Debug)]
struct Mounted {
    refused: Option<String>,
    /// Whether every publish came to rest within [`PROMPT`].
    settled: bool,
    total_calls: usize,
    calls: Vec<Vec<u64>>,
    results: Vec<u64>,
    warnings: Vec<(usize, String)>,
    names: Names,
}

// The future stays on the thread of the test that drives it.
#[allow(clippy::future_not_send)]
async fn mounted(mount: Mount) -> Mounted {
    let log = Warnings::default();
    let _guard = tracing::subscriber::set_default(log.clone());
    let names = Names::new();
    let calls = Calls::default();
    let neighbour = Some(names.pipeline.clone());
    let app = mounted_app(broker(), mount, &names, Arc::clone(&calls), neighbour);
    let mut run = Mounted {
        refused: None,
        settled: true,
        total_calls: 0,
        calls: Vec::new(),
        results: Vec::new(),
        warnings: Vec::new(),
        names: names.clone(),
    };
    match TestApp::start(app).await {
        Ok(tb) => {
            let kafka = tb.broker::<KafkaBroker>();
            let published = join_all(INPUTS.map(|id| {
                let kafka = &kafka;
                let input = names.input.clone();
                async move { kafka.message(&ReplyInput { id }).to(input).publish().await }
            }));
            run.settled = timeout(PROMPT, published).await.is_ok();
            if !run.settled {
                // Past the work time of a transaction, where a window that cannot commit gives
                // up, and before the cluster ends the transaction itself.
                tb.advance(Duration::from_secs(55)).await.expect("advance");
            }
            run.results = kafka
                .published::<ReplyOutput>(&names.output)
                .decoded()
                .into_iter()
                .flat_map(|reply| reply.ids)
                .collect();
            run.results.sort_unstable();
        }
        Err(refused) => run.refused = Some(refused.to_string()),
    }
    let calls = calls.lock().expect("calls mutex poisoned").clone();
    // A mount that never settles calls its handler without end: the first calls show it.
    run.total_calls = calls.len();
    run.calls = calls.into_iter().take(8).collect();
    run.warnings = log.counted();
    eprintln!("{mount:?}: {run:#?}");
    run
}

// The future stays on the thread of the test that drives it.
#[allow(clippy::future_not_send)]
async fn every_input_has_its_result(mount: Mount) {
    let run = mounted(mount).await;
    assert_eq!(run.results, INPUTS, "{run:#?}");
}

#[tokio::test(start_paused = true)]
async fn a_batch_reply_through_eos_replies_loses_no_input() {
    every_input_has_its_result(Mount::BatchEosReplies(Replies::PerInput)).await;
}

/// No result, and one error that says what to put right.
// The future stays on the thread of the test that drives it.
#[allow(clippy::future_not_send)]
async fn has_no_result_and_says_why(mount: Mount) -> Mounted {
    let run = mounted(mount).await;
    assert_eq!(run.results, [0; 0], "{run:#?}");
    let pieces = named_by_the_error(mount, &run.names);
    let pieces: Vec<&str> = pieces.iter().map(String::as_str).collect();
    assert!(one_error(&run.warnings, &pieces), "{pieces:?}: {run:#?}");
    run
}

/// Refused and held: each record is handled once, none is delivered again.
// The future stays on the thread of the test that drives it.
#[allow(clippy::future_not_send)]
async fn is_refused_and_held(mount: Mount) {
    let run = has_no_result_and_says_why(mount).await;
    assert!(run.settled, "{run:#?}");
    assert_eq!(run.total_calls, INPUTS.len(), "{run:#?}");
}

#[tokio::test(start_paused = true)]
async fn a_batch_reply_through_for_batch_names_no_source() {
    has_no_result_and_says_why(Mount::BatchForEach).await;
}

#[tokio::test(start_paused = true)]
async fn b_batch_reply_without_a_transform_has_no_result() {
    has_no_result_and_says_why(Mount::BatchBare).await;
}

#[tokio::test(start_paused = true)]
async fn c_single_reply_without_a_transform_has_no_result() {
    has_no_result_and_says_why(Mount::SingleBare).await;
}

#[tokio::test(start_paused = true)]
async fn d_a_subscription_without_transactional_commit_has_no_result() {
    has_no_result_and_says_why(Mount::NotTransactional).await;
}

#[tokio::test(start_paused = true)]
async fn d_a_batch_without_transactional_commit_has_no_result() {
    has_no_result_and_says_why(Mount::NotTransactionalBatch).await;
}

#[tokio::test(start_paused = true)]
async fn e_a_subscription_of_another_pipeline_is_refused_and_held() {
    is_refused_and_held(Mount::OtherPipeline).await;
}

#[tokio::test(start_paused = true)]
async fn h_a_retrying_slot_of_another_pipeline_is_refused_and_held() {
    is_refused_and_held(Mount::SlotRetries).await;
}

#[tokio::test(start_paused = true)]
async fn h2_an_acking_slot_of_another_pipeline_is_refused_and_held() {
    is_refused_and_held(Mount::SlotAcks).await;
}

/// Committed offsets are not visible in process: what shows here is that nothing is published and
/// the batch is settled once.
#[tokio::test(start_paused = true)]
async fn g_a_batch_that_publishes_nothing_is_handled_once() {
    let run = mounted(Mount::BatchEosReplies(Replies::Nothing)).await;
    assert_eq!(run.calls.concat().len(), INPUTS.len(), "{run:#?}");
    assert_eq!(run.results, [0; 0], "{run:#?}");
}

#[tokio::test(start_paused = true)]
async fn a_failed_publish_of_a_batch_reply_brings_the_batch_back() {
    let run = mounted(Mount::BatchNamed(Replies::TooLargeOnce)).await;
    assert_eq!(run.total_calls, 2, "the batch comes back: {run:#?}");
    assert_eq!(run.results, INPUTS, "{run:#?}");
}
