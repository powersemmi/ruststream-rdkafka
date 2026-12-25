//! Services under `TestApp` that publish inside Kafka transactions: the production app on
//! `KafkaBroker`, connected in process.

#![cfg(feature = "testing")]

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
use ruststream_rdkafka::context::KafkaContext;
use ruststream_rdkafka::context::keys::{Partition, Position, SeekHandle};
use ruststream_rdkafka::{
    Commit, EosOptions, EosPublishSteps as _, EosReplies, KafkaBroker, KafkaEosPublish,
    KafkaPublish, KafkaTopic, KafkaTopics, PartitionLanes, RecordPosition, RoundRobin,
};
use serde::{Deserialize, Serialize};
use tokio::time::{Instant, sleep, timeout};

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
        .publish(OutgoingMessage::new("lane-items", payload.as_bytes()), None)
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
        .publish(OutgoingMessage::new("lane-items", payload.as_bytes()), None)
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
