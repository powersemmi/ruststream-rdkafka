//! Where a subscription is moved to, against librdkafka's mock cluster: a position held for a
//! member that has no partition yet, and a seek the cluster takes for some partitions only.
//!
//! The scenarios about a held position run against a real Kafka too, from
//! `live_subscription_start`.

use ruststream::FromFramework;
use std::convert::Infallible;
use std::time::Duration;

use futures::StreamExt;
use rdkafka::consumer::{BaseConsumer, CommitMode, Consumer as _};
use rdkafka::mocking::MockCluster;
use rdkafka::producer::DefaultProducerContext;
use rdkafka::{ClientConfig, Offset, TopicPartitionList};
use ruststream::runtime::{App, AppInfo, HandlerOutcome, RustStream, SubscriberSettings as _};
use ruststream::{
    Broker, ConnectedBroker, OutgoingMessage, Publisher, Seekable as _, Seeker as _, Subscriber,
    subscriber,
};
use ruststream_rdkafka::{
    Commit, ConnectedKafkaBroker, KafkaBroker, KafkaPosition, KafkaPublish, KafkaTopic,
};
use tokio::sync::{mpsc, oneshot};
use tokio::time::timeout;

/// How many records the group has already read when the members join.
const READ: u32 = 3;

/// The bound on one rebalance and the delivery after it.
const WAIT: Duration = Duration::from_secs(30);

/// The members of one group. The range assignor orders them by client id, so of one partition
/// `HOLDER` gets it, and `WAITING`, the member under test, gets nothing while `HOLDER` lives.
const HOLDER: &str = "a-holder";
const WAITING: &str = "b-waiting";
const LATE: &str = "c-late";

fn broker(bootstrap: &str, client: &str) -> KafkaBroker {
    KafkaBroker::new([bootstrap.to_owned()])
        .config("client.id", client)
        // The shortest session a Kafka server takes: the mock cluster waits about this long
        // before it completes a rebalance.
        .config("session.timeout.ms", "6000")
        .config("heartbeat.interval.ms", "500")
        .assignment_timeout(WAIT)
}

async fn connected(bootstrap: &str, client: &str) -> ConnectedKafkaBroker {
    broker(bootstrap, client).connect().await.expect("connect")
}

fn group_of(topic: &str) -> String {
    format!("{topic}-group")
}

fn member_of(topic: &str) -> KafkaTopic {
    KafkaTopic::new(topic)
        .group(group_of(topic))
        .commit(Commit::Tracked)
}

/// Publishes `count` records, numbered from zero, to partition zero and so on in turn.
async fn publish(broker: &ConnectedKafkaBroker, topic: &str, count: u32) {
    let publisher = broker.publisher(KafkaPublish::default());
    for n in 0..count {
        publisher
            .send(
                OutgoingMessage::new(topic, n.to_string().as_bytes()),
                None,
                FromFramework::__VALUE,
            )
            .await
            .expect("publish");
    }
}

/// Commits `offset` of every partition for the topic's group, which has no member yet.
fn commit(bootstrap: &str, topic: &str, partitions: i32, offset: i64) {
    let consumer: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", bootstrap)
        .set("group.id", group_of(topic))
        .create()
        .expect("consumer");
    let mut list = TopicPartitionList::new();
    for partition in 0..partitions {
        list.add_partition_offset(topic, partition, Offset::Offset(offset))
            .expect("offset");
    }
    consumer
        .commit(&list, CommitMode::Sync)
        .expect("the group's offsets");
}

/// A `seek` before the first read, on a member that has no partition: the group rebalances and
/// hands it an empty assignment again, and the position still opens the partition that comes to
/// it later. `topic` exists with one partition and no records.
pub(crate) async fn a_seek_waits_for_a_partition(bootstrap: &str, topic: &str) {
    let holder = connected(bootstrap, HOLDER).await;
    let waiting = connected(bootstrap, WAITING).await;
    let late = connected(bootstrap, LATE).await;
    publish(&holder, topic, READ).await;
    commit(bootstrap, topic, 1, i64::from(READ));

    let holds = holder
        .subscribe_with(member_of(topic))
        .await
        .expect("the holder opens");
    let mut waits = waiting
        .subscribe_with(member_of(topic))
        .await
        .expect("a member with no partition opens");
    waits
        .seeker()
        .seek(KafkaPosition::earliest())
        .await
        .expect("a member with no partition takes a seek");
    let third = late
        .subscribe_with(member_of(topic))
        .await
        .expect("the third member opens");
    drop(third);
    drop(holds);

    {
        let mut stream = std::pin::pin!(waits.stream());
        let first = timeout(WAIT, stream.next())
            .await
            .expect("the partition comes to the member")
            .expect("the stream is open")
            .expect("the position is kept for the partition");
        assert_eq!(first.offset(), 0, "read from the position of the seek");
    }
    drop(waits);
    for broker in [holder, waiting, late] {
        broker.shutdown().await.expect("shutdown");
    }
}

#[subscriber(KafkaTopic)]
async fn record_first(
    n: &u32,
    ctx: &mut Context<'_, (), mpsc::UnboundedSender<u32>>,
) -> HandlerOutcome {
    // The test stops listening once it has the first record.
    let _ = ctx.state().send(*n);
    HandlerOutcome::ack()
}

/// The same for `start_at(..)` at the mount. `topic` exists with one partition and no records.
#[expect(
    clippy::future_not_send,
    reason = "the app's startup future is not `Send`, and a test drives it on its own thread"
)]
pub(crate) async fn start_at_waits_for_a_partition(bootstrap: &str, topic: &str) {
    let holder = connected(bootstrap, HOLDER).await;
    let late = connected(bootstrap, LATE).await;
    publish(&holder, topic, READ).await;
    commit(bootstrap, topic, 1, i64::from(READ));
    let holds = holder
        .subscribe_with(member_of(topic))
        .await
        .expect("the holder opens");

    let (seen, mut records) = mpsc::unbounded_channel();
    let (opened, opening) = oneshot::channel();
    let source = member_of(topic);
    let app = RustStream::new(AppInfo::new("start-at", "0.0.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(seen))
        .with_broker(broker(bootstrap, WAITING), |b| {
            b.include(
                record_first
                    .map_source(|_| source)
                    .start_at(KafkaPosition::earliest()),
            )
        })
        .after_startup(async move |_| {
            let _ = opened.send(());
            Ok::<_, Infallible>(())
        });
    let watch = async {
        opening.await.expect("the service starts");
        let third = late
            .subscribe_with(member_of(topic))
            .await
            .expect("the third member opens");
        drop(third);
        drop(holds);
        let first = timeout(WAIT, records.recv())
            .await
            .expect("the partition comes to the service and is read from the position");
        assert_eq!(first, Some(0), "read from the position of start_at");
    };
    App::run_until(app, watch).await.expect("run");

    for broker in [holder, late] {
        broker.shutdown().await.expect("shutdown");
    }
}

/// A mock cluster of one broker, holding `topic` with `partitions` partitions.
fn cluster(topic: &str, partitions: i32) -> MockCluster<'static, DefaultProducerContext> {
    let cluster = MockCluster::new(1).expect("mock cluster");
    cluster.create_topic(topic, partitions, 1).expect("topic");
    cluster
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_seek_survives_an_empty_assignment() {
    let cluster = cluster("waiting-seek", 1);
    a_seek_waits_for_a_partition(&cluster.bootstrap_servers(), "waiting-seek").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn start_at_survives_an_empty_assignment() {
    let cluster = cluster("waiting-start-at", 1);
    start_at_waits_for_a_partition(&cluster.bootstrap_servers(), "waiting-start-at").await;
}

/// One partition of two is stopped (its position is out of range and `auto.offset.reset` is
/// `error`), so a seek moves the other one only. The error names the one that stayed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_seek_names_the_partition_that_stayed() {
    const TOPIC: &str = "partly-moved";
    const OUT_OF_RANGE: i64 = 100_000;

    let cluster = cluster(TOPIC, 2);
    let bootstrap = cluster.bootstrap_servers();
    let broker = connected(&bootstrap, HOLDER).await;
    publish(&broker, TOPIC, 40).await;
    commit(&bootstrap, TOPIC, 2, 0);

    let mut subscriber = broker
        .subscribe_with(member_of(TOPIC).config("auto.offset.reset", "error"))
        .await
        .expect("subscribe");
    let seeker = subscriber.seeker();
    {
        let mut stream = std::pin::pin!(subscriber.stream());
        let held = timeout(WAIT, stream.next())
            .await
            .expect("a record")
            .expect("the stream is open")
            .expect("a record");
        let stopped = 1 - held.partition();
        seeker
            .seek(KafkaPosition::offset(stopped, OUT_OF_RANGE))
            .await
            .expect("an offset past the log is taken");
        while timeout(WAIT, stream.next())
            .await
            .expect("the partition stops")
            .expect("the stream is open")
            .is_ok()
        {}

        let refused = seeker
            .seek(KafkaPosition::earliest())
            .await
            .expect_err("a stopped partition does not move")
            .to_string();
        assert!(
            refused.contains(&format!("{TOPIC}[{stopped}]")),
            "{refused}",
        );
        assert!(
            !refused.contains(&format!("{TOPIC}[{}]", held.partition())),
            "{refused}",
        );
        assert!(refused.contains("may have moved already"), "{refused}");
    }
    drop(subscriber);
    broker.shutdown().await.expect("shutdown");
}
