//! Per-partition transaction lanes against a real Kafka: each partition is isolated, and a dead
//! lane goes on under a derived id.
//!
//! A partition moves between two instances of one service and back, one lane stays broken while
//! another commits, and two subscriptions share one `per_partition()` policy across a restart. Every test is a no-op unless `KAFKA_TEST_URL` points at a cluster (see
//! `just test-brokers`).

#![cfg(feature = "testing")]

use std::fmt::{Debug, Display};
use std::process;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::consumer::{BaseConsumer, Consumer as _};
use rdkafka::error::RDKafkaErrorCode;
use rdkafka::{ClientConfig, Message as _};
use ruststream::testing::TestApp;
use ruststream::{OutgoingMessage, PublishMessageError};
use ruststream_rdkafka::PARTITION_KEY_HEADER;
use ruststream_rdkafka::prelude::*;
use serde::{Deserialize, Serialize};
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Metadata, Subscriber};

use crate::live;

const DEADLINE: Duration = Duration::from_secs(30);

/// Record keys librdkafka's partitioner puts on partitions 0 and 1 of two.
const KEYS: [&str; 2] = ["invoice-4", "invoice-1"];

/// The order whose handler leaves its lane's transaction open, so that lane stays broken.
const HELD_OPEN: u64 = 14;

/// The ids named by every replacement of a dead producer logged so far.
static REPLACED: OnceLock<Arc<Mutex<Vec<String>>>> = OnceLock::new();

/// Keeps the old id of each logged replacement; everything else is dropped.
struct Replacements(Arc<Mutex<Vec<String>>>);

#[derive(Default)]
struct OldId(Option<String>);

impl Visit for OldId {
    fn record_debug(&mut self, field: &Field, value: &dyn Debug) {
        if field.name() == "old_transactional_id" {
            self.0 = Some(format!("{value:?}"));
        }
    }
}

impl Subscriber for Replacements {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        metadata.target() == "ruststream_rdkafka"
    }

    fn new_span(&self, _: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }

    fn record(&self, _: &Id, _: &Record<'_>) {}

    fn record_follows_from(&self, _: &Id, _: &Id) {}

    fn event(&self, event: &Event<'_>) {
        let mut old = OldId::default();
        event.record(&mut old);
        if let Some(old) = old.0 {
            self.0.lock().expect("replacements").push(old);
        }
    }

    fn enter(&self, _: &Id) {}

    fn exit(&self, _: &Id) {}
}

/// The log of replacements, installed on first use. The producer is replaced on the blocking
/// pool, so the subscriber is the process's and not a thread's.
fn replacements() -> Arc<Mutex<Vec<String>>> {
    Arc::clone(REPLACED.get_or_init(|| {
        let seen = Arc::default();
        tracing::subscriber::set_global_default(Replacements(Arc::clone(&seen)))
            .expect("no other subscriber in this binary");
        seen
    }))
}

/// How many times a producer under an id starting with `base` was replaced.
fn replaced(base: &str) -> usize {
    replacements()
        .lock()
        .expect("replacements")
        .iter()
        .filter(|id| id.starts_with(base))
        .count()
}

#[derive(Debug, Serialize, Deserialize, Outgoing)]
struct Order {
    id: u64,
}

/// Prints what a step of a lane's transaction answered, for the run's log.
fn answer<T, E>(order: u64, partition: i32, step: &str, result: Result<T, E>) -> Result<T, E>
where
    E: Debug + Display,
{
    match &result {
        Ok(_) => eprintln!("order {order} p{partition} {step}: Ok"),
        Err(error) => eprintln!("order {order} p{partition} {step}: Err {error}: {error:?}"),
    }
    result
}

#[subscriber(KafkaTopic, workers(4, by_key))]
async fn bill(
    order: &Order,
    Ctx(partition): Ctx<Partition>,
    Out(lanes): Out<impl PartitionLanes>,
) -> HandlerOutcome {
    let id = order.id;
    let Ok(lane) = answer(id, partition, "lane", lanes.for_partition(partition).await) else {
        return HandlerOutcome::retry();
    };
    if answer(id, partition, "begin", lane.begin_transaction().await).is_err() {
        return HandlerOutcome::retry();
    }
    if id == HELD_OPEN {
        return HandlerOutcome::ack();
    }
    // The record goes to the output topic, which the test names after the input one.
    let output = format!("lanes-out-{}", process::id());
    let payload = id.to_string();
    let published = lane
        .publish(OutgoingMessage::new(&output, payload.as_bytes()), None)
        .await
        .map_err(PublishMessageError::into_error);
    if answer(id, partition, "publish", published).is_err() {
        let _ = answer(id, partition, "abort", lane.abort().await);
        return HandlerOutcome::retry();
    }
    if answer(id, partition, "commit", lane.commit().await).is_err() {
        return HandlerOutcome::retry();
    }
    HandlerOutcome::ack()
}

/// One instance of the service. The range assignor orders the members by client id, so the
/// instance whose id sorts first takes partition 0.
// The harness's app is not `Send`, and each test drives it from its own task.
#[allow(clippy::future_not_send)]
async fn instance(url: &str, input: &str, client_id: &str) -> TestApp<()> {
    let source = KafkaTopic::new(input).commit(Commit::Tracked);
    let run = process::id();
    let app = RustStream::new(AppInfo::new("billing", "0.1.0")).with_broker(
        KafkaBroker::new([url])
            .default_group(format!("{input}-group-{run}"))
            .config("client.id", client_id),
        |b| {
            let lanes = Publish::default()
                .transactional_id(format!("{input}-tx"))
                .per_partition();
            b.include(bill.map_source(move |_| source))
                .out(DefaultSlot, lanes)
                .build()
        },
    );
    TestApp::start_live_within(app, DEADLINE)
        .await
        .expect("start live")
}

async fn publish(tb: &TestApp<()>, input: &str, id: u64, partition: usize) -> Result<(), String> {
    let mut headers = HeaderMap::new();
    headers.insert(PARTITION_KEY_HEADER, KEYS[partition]);
    tb.broker::<KafkaBroker>()
        .message(&Order { id })
        .to(input)
        .with_headers(headers)
        .publish()
        .await
        .map_err(|error| error.to_string())
}

/// Which of `wanted` the output topic holds as committed, in order, read until all of them are
/// there or the deadline passes. The tests of this file share the topic.
fn committed(url: &str, wanted: &[u64]) -> Vec<u64> {
    let output = format!("lanes-out-{}", process::id());
    let consumer: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", url)
        .set("group.id", format!("{output}-reader-{:?}", Instant::now()))
        .set("isolation.level", "read_committed")
        .set("auto.offset.reset", "earliest")
        .create()
        .expect("consumer");
    consumer.subscribe(&[&output]).expect("subscribe");
    let mut ids = Vec::new();
    let until = Instant::now() + DEADLINE;
    while Instant::now() < until && !wanted.iter().all(|id| ids.contains(id)) {
        if let Some(Ok(record)) = consumer.poll(Duration::from_millis(100)) {
            let text = String::from_utf8_lossy(record.payload().unwrap_or_default());
            let id = text.parse().expect("an id");
            if wanted.contains(&id) && !ids.contains(&id) {
                ids.push(id);
            }
        }
    }
    ids.sort_unstable();
    ids
}

/// The partition goes to a second instance, which commits in it, and comes back.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lane_commits_again_after_its_partition_went_away_and_came_back() {
    let Some(url) = live::url("KAFKA_TEST_URL") else {
        return;
    };
    let input = format!("lanes-return-{}", process::id());
    let output = format!("lanes-out-{}", process::id());
    create_topic(&url, &input, 1).await;
    create_topic(&url, &output, 1).await;

    let stays = instance(&url, &input, "z-stays").await;
    publish(&stays, &input, 1, 0).await.expect("publish");

    eprintln!("--- the second instance takes partition 0");
    let visits = instance(&url, &input, "a-visits").await;
    publish(&visits, &input, 2, 0).await.expect("publish");
    visits
        .broker::<KafkaBroker>()
        .subscriber(&input)
        .assert_called_once();
    visits.shutdown().await.expect("shutdown");

    eprintln!("--- partition 0 is back");
    publish(&stays, &input, 3, 0).await.expect("publish");

    assert_eq!(committed(&url, &[1, 2, 3]), [1, 2, 3]);
    stays.shutdown().await.expect("shutdown");
}

/// The lane of partition 0 is left with a transaction open for good: its next record is retried
/// over and over, while partition 1 commits.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_broken_lane_does_not_stop_the_other_partition() {
    let Some(url) = live::url("KAFKA_TEST_URL") else {
        return;
    };
    let input = format!("lanes-isolated-{}", process::id());
    let output = format!("lanes-out-{}", process::id());
    create_topic(&url, &input, 2).await;
    create_topic(&url, &output, 1).await;

    let tb = instance(&url, &input, "only").await;
    publish(&tb, &input, 11, 0).await.expect("publish");
    publish(&tb, &input, 12, 1).await.expect("publish");
    publish(&tb, &input, HELD_OPEN, 0).await.expect("publish");
    publish(&tb, &input, 15, 1).await.expect("publish");
    // Never committed: a retried record of partition 0 may keep the harness from settling, so
    // only the output is asserted, over the whole deadline.
    let _ = publish(&tb, &input, 17, 0).await;
    let _ = publish(&tb, &input, 16, 1).await;

    assert_eq!(committed(&url, &[11, 12, 15, 16, 17]), [11, 12, 15, 16]);
    tb.shutdown().await.expect("shutdown");
}

/// One service whose two subscriptions share one `per_partition()` policy, so both take the lane
/// id of partition 0.
// The harness's app is not `Send`, and each test drives it from its own task.
#[allow(clippy::future_not_send)]
async fn two_subscriptions(url: &str, inputs: &[String; 2], id_base: &str) -> TestApp<()> {
    let run = process::id();
    let [first, second] = inputs.clone();
    let group = format!("{id_base}-group-{run}");
    let lanes = Publish::default().transactional_id(id_base).per_partition();
    let app = RustStream::new(AppInfo::new("billing", "0.1.0")).with_broker(
        KafkaBroker::new([url]).default_group(group),
        |b| {
            let first = KafkaTopic::new(first).commit(Commit::Tracked);
            let second = KafkaTopic::new(second).commit(Commit::Tracked);
            b.include(bill.map_source(move |_| first))
                .out(DefaultSlot, lanes.clone())
                .build()
                .include(bill.map_source(move |_| second))
                .out(DefaultSlot, lanes)
                .build()
        },
    );
    TestApp::start_live_within(app, DEADLINE)
        .await
        .expect("start live")
}

/// Both lanes of one id go on, before and after a restart of the service: each start costs one
/// replacement and no more.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_subscriptions_sharing_a_policy_go_on_through_a_restart() {
    let Some(url) = live::url("KAFKA_TEST_URL") else {
        return;
    };
    let run = process::id();
    let inputs = [
        format!("lanes-shared-a-{run}"),
        format!("lanes-shared-b-{run}"),
    ];
    let output = format!("lanes-out-{run}");
    let id_base = format!("lanes-shared-tx-{run}");
    for input in &inputs {
        create_topic(&url, input, 1).await;
    }
    create_topic(&url, &output, 1).await;
    replacements();

    for (start, orders) in [[21, 22, 23, 24, 25, 26], [31, 32, 33, 34, 35, 36]]
        .into_iter()
        .enumerate()
    {
        let tb = two_subscriptions(&url, &inputs, &id_base).await;
        for (index, id) in orders.into_iter().enumerate() {
            publish(&tb, &inputs[index % 2], id, 0)
                .await
                .expect("publish");
        }
        assert_eq!(committed(&url, &orders), orders, "start {start}");
        assert_eq!(replaced(&id_base), start + 1, "replacements, start {start}");
        tb.shutdown().await.expect("shutdown");
    }
}

async fn create_topic(url: &str, topic: &str, partitions: i32) {
    let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
        .set("bootstrap.servers", url)
        .create()
        .expect("admin client");
    let new_topic = NewTopic::new(topic, partitions, TopicReplication::Fixed(1));
    for result in admin
        .create_topics([&new_topic], &AdminOptions::new())
        .await
        .expect("create_topics call")
    {
        match result {
            Ok(_) | Err((_, RDKafkaErrorCode::TopicAlreadyExists)) => {}
            Err((name, code)) => panic!("creating topic {name} failed: {code}"),
        }
    }
}
