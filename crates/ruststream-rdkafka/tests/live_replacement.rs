//! A transactional producer the cluster declared dead is followed by one under a derived id, and
//! the publisher and the exactly-once pipeline go on.
//!
//! ```text
//! just brokers-up
//! KAFKA_TEST_URL=127.0.0.1:9092 cargo test --test suite live_replacement:: -- --test-threads=1
//! ```
//!
//! The stand's coordinator looks for transactions past their time once a minute, so a test that
//! waits for it to abort one takes about that long.

use ruststream::FromFramework;
use std::convert::Infallible;
use std::future::pending;
use std::mem;
use std::num::NonZeroUsize;
use std::ops::Range;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use rdkafka::consumer::{BaseConsumer, Consumer as _};
use rdkafka::producer::{BaseProducer, BaseRecord, Producer as _};
use rdkafka::{ClientConfig, Message as _, Offset, TopicPartitionList};
use ruststream::TransactionalPublisher as _;
use ruststream::runtime::{
    App, AppInfo, Ctx, HandlerOutcome, Out, RustStream, SubscriberSettings as _,
};
use ruststream::{Broker as _, ConnectedBroker as _, OutgoingMessage, Publisher, subscriber};
use ruststream_rdkafka::context::KafkaContext;
use ruststream_rdkafka::context::keys::Position;
use ruststream_rdkafka::{
    Commit, ConnectedKafkaBroker, EosOptions, EosPublishSteps as _, KafkaBroker, KafkaEosPublish,
    KafkaPublish, KafkaTopic, KafkaTransactionalPublisher, StartOffset,
};
use tokio::runtime;
use tokio::sync::Notify;
use tokio::task;
use tokio::time::timeout;

use crate::live::{self, create_topic as create_topic_with};
use crate::live_eos_commit::{
    Chunk, Fault, Forwarded, Forwarding, Proxy, RECORDS, Script, committed_input, create_topic,
    forward, output_reader, seed, unique,
};
use crate::live_eos_retry::{assert_fully_committed, await_fully_committed};

/// The record written beside an open transaction: a `read_committed` reader gets to it only once
/// that transaction is aborted.
const MARKER: u64 = 999;
/// How long the coordinator may take: the transaction's time and one of its passes.
const ABORTS_WITHIN: Duration = Duration::from_secs(90);
/// How long the output is watched once every result came and the input is committed to its end,
/// for one that comes twice. A producer's replacement, a seek back and a window take well under
/// this; a double that came later would be missed.
const QUIET: Duration = Duration::from_secs(3);

/// The ids read from `reader` until `done` says they are all, or `limit` ends.
fn read_until(
    reader: &BaseConsumer,
    ids: &mut Vec<u64>,
    limit: Duration,
    done: impl Fn(&[u64]) -> bool,
) {
    let start = Instant::now();
    while !done(ids) && start.elapsed() < limit {
        match reader.poll(Duration::from_millis(200)) {
            Some(Ok(message)) => {
                let chunk: Chunk =
                    serde_json::from_slice(message.payload().unwrap_or_default()).expect("a chunk");
                ids.push(chunk.id);
            }
            Some(Err(err)) => panic!("read the output: {err}"),
            None => {}
        }
    }
}

async fn record(publisher: &KafkaTransactionalPublisher, topic: &str, id: u64) {
    let payload = serde_json::to_vec(&Chunk { id }).expect("encode");
    publisher
        .send(
            OutgoingMessage::new(topic, &payload),
            None,
            FromFramework::__VALUE,
        )
        .await
        .expect("publish");
}

async fn connect(url: &str) -> ConnectedKafkaBroker {
    KafkaBroker::new([url]).connect().await.expect("connect")
}

/// The ids a `read_committed` reader of the whole topic sees, once `count` of them came.
async fn read_all(url: &str, topic: &str, count: usize) -> Vec<u64> {
    let reader = output_reader(url, topic);
    task::spawn_blocking(move || {
        let mut ids = Vec::new();
        read_until(&reader, &mut ids, ABORTS_WITHIN, |ids| ids.len() >= count);
        ids
    })
    .await
    .expect("reader task")
}

/// A transaction the coordinator aborted for running out of time leaves a publisher that goes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_publisher_commits_again_after_its_transaction_timed_out() {
    let Some(url) = live::url("KAFKA_TEST_URL") else {
        return;
    };
    let topic = unique("replaced-timeout");
    create_topic(&url, &topic).await;
    let connected = connect(&url).await;
    let publisher = connected
        .transactional_publisher(
            KafkaPublish::default()
                .transactional_id(unique("replaced-timeout-id"))
                .transaction_timeout(Duration::from_secs(2)),
        )
        .await
        .expect("publisher");
    publisher.begin_transaction().await.expect("begin");
    record(&publisher, &topic, 1).await;
    seed(&url, &topic, MARKER..MARKER + 1);
    assert_eq!(read_all(&url, &topic, 1).await, [MARKER]);

    publisher
        .commit()
        .await
        .expect_err("the cluster aborted it");
    publisher.begin_transaction().await.expect("replaced");
    record(&publisher, &topic, 2).await;
    publisher.commit().await.expect("commit");
    assert_eq!(read_all(&url, &topic, 2).await, [MARKER, 2]);
    connected.shutdown().await.expect("shutdown");
}

/// A second instance with the same id fences the first, which goes on beside it: both commit.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fenced_instance_and_its_successor_both_commit() {
    let Some(url) = live::url("KAFKA_TEST_URL") else {
        return;
    };
    let topic = unique("replaced-fenced");
    create_topic(&url, &topic).await;
    let id = unique("replaced-fenced-id");
    let (first, second) = (connect(&url).await, connect(&url).await);
    let older = first
        .transactional_publisher(KafkaPublish::default().transactional_id(&*id))
        .await
        .expect("publisher");
    older.begin_transaction().await.expect("begin");
    record(&older, &topic, 1).await;
    let newer = second
        .transactional_publisher(KafkaPublish::default().transactional_id(&*id))
        .await
        .expect("publisher");

    older.commit().await.expect_err("fenced");
    older.begin_transaction().await.expect("replaced");
    record(&older, &topic, 2).await;
    older.commit().await.expect("the older instance commits");
    newer.begin_transaction().await.expect("begin");
    record(&newer, &topic, 3).await;
    newer.commit().await.expect("the newer instance commits");

    assert_eq!(read_all(&url, &topic, 2).await, [2, 3]);
    first.shutdown().await.expect("shutdown");
    second.shutdown().await.expect("shutdown");
}

/// Runs a pipeline over [`RECORDS`] inputs while `fault` holds an `EndTxn` back until the
/// coordinator has aborted its transaction, then lets it through.
// A test drives the app on its own task; the app's cold path carries no Send.
#[allow(clippy::future_not_send)]
async fn pipeline_outlasting_its_transaction(url: &str, fault: Fault, script: Script) {
    let (input, output) = (unique("replaced-in"), unique("replaced-out"));
    let (group, pipeline) = (unique("replaced-group"), unique("replaced-pipeline"));
    create_topic(url, &input).await;
    create_topic(url, &output).await;
    seed(url, &input, 0..RECORDS);

    let (proxy, address) = Proxy::start(url, fault, &pipeline);
    let source = KafkaTopic::new(&input)
        .group(&group)
        .start(StartOffset::Earliest)
        .commit(Commit::Transactional(pipeline.clone()));
    let state = Forwarding {
        output: output.clone(),
        script,
        delivered: Arc::new(Mutex::new(Vec::new())),
        seeker: Arc::new(Mutex::new(None)),
        refusals: Arc::new(Mutex::new(Vec::new())),
    };
    let app = RustStream::new(AppInfo::new("forwarder", "0.0.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(state))
        .with_broker(KafkaBroker::new([address]), |b| {
            b.include(
                forward
                    .map_source(|_| source)
                    .workers_by_key(NonZeroUsize::MIN),
            )
            .out(
                Forwarded,
                KafkaEosPublish::new(pipeline).transaction_timeout(Duration::from_secs(5)),
            )
            .build()
        });

    let reader = output_reader(url, &output);
    let mut ids = Vec::new();
    let (cluster, outputs) = (url.to_owned(), output.clone());
    let (members, consumed) = (group.clone(), input.clone());
    let rt = runtime::Handle::current();
    let watch = async {
        ids = task::spawn_blocking(move || {
            let mut ids = Vec::new();
            read_until(&reader, &mut ids, ABORTS_WITHIN, |_| {
                proxy.held.load(Ordering::SeqCst) > 0
            });
            // Written behind whatever the held transaction has in the output.
            seed(&cluster, &outputs, MARKER..MARKER + 1);
            read_until(&reader, &mut ids, ABORTS_WITHIN, |ids| {
                ids.contains(&MARKER)
            });
            assert!(
                ids.contains(&MARKER),
                "the coordinator aborted nothing: {ids:?}"
            );
            proxy.release();
            read_until(&reader, &mut ids, ABORTS_WITHIN, |ids| ids.len() > 3);
            rt.block_on(await_fully_committed(&cluster, &members, &consumed, 1));
            read_until(&reader, &mut ids, QUIET, |_| false);
            ids
        })
        .await
        .expect("reader task");
    };
    timeout(ABORTS_WITHIN * 3, App::run_until(app, watch))
        .await
        .expect("the service stops within the limit")
        .expect("run");

    ids.sort_unstable();
    assert_eq!(ids, [0, 1, 2, MARKER]);
    assert_eq!(
        committed_input(url, &group, &input),
        Offset::Offset(i64::try_from(RECORDS).expect("few"))
    );
}

/// The window is aborting, for a retried delivery, when the coordinator ends its transaction.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pipeline_goes_on_after_its_transaction_timed_out() {
    let Some(url) = live::url("KAFKA_TEST_URL") else {
        return;
    };
    pipeline_outlasting_its_transaction(&url, Fault::Gate { commit: false }, Script::RetryOnce)
        .await;
}

/// A commit not answered for longer than the transaction's time: once it is, the window is
/// delivered again, without a loss or a double.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pipeline_goes_on_after_a_commit_outlasted_its_transaction() {
    let Some(url) = live::url("KAFKA_TEST_URL") else {
        return;
    };
    pipeline_outlasting_its_transaction(&url, Fault::Gate { commit: true }, Script::Forward).await;
}

/// Three partitions worked at once over one pipeline.
const PARTITIONS: i32 = 3;

/// The handler of the pipeline with several workers, and what it waits for and tells.
#[derive(Clone)]
struct Concurrent {
    output: String,
    proxy: Arc<Proxy>,
    delivered: Arc<Mutex<Vec<u64>>>,
    /// Told once the third partition's publish returned.
    published: Arc<Notify>,
    /// Told once the second partition's publish was refused by the fenced producer.
    refused: Arc<Notify>,
}

/// On its first delivery the first partition publishes into a request the proxy holds, the third
/// publishes beside it, and the second then fences the producer and publishes.
#[subscriber(KafkaTopic)]
async fn break_one_partition(
    chunk: &Chunk,
    ctx: &mut Context<'_, KafkaContext, Concurrent>,
    Ctx(position): Ctx<Position>,
    Out(forwarded): Out<impl Publisher<Options = EosOptions>, Forwarded>,
) -> HandlerOutcome {
    let state = ctx.state().clone();
    let first = {
        let mut delivered = state.delivered.lock().expect("deliveries");
        let first = !delivered.contains(&chunk.id);
        delivered.push(chunk.id);
        first
    };
    let breaks = first && chunk.id == 1;
    if breaks {
        state.proxy.holding.notified().await;
        state.published.notified().await;
        let proxy = Arc::clone(&state.proxy);
        task::spawn_blocking(move || proxy.fence())
            .await
            .expect("fence");
    }
    let sent = forwarded
        .message(&Chunk { id: chunk.id })
        .to(state.output.as_str())
        .partition(i32::try_from(chunk.id).expect("few"))
        .source(position)
        .publish()
        .await;
    if first && chunk.id == 2 {
        state.published.notify_one();
    }
    if breaks {
        assert!(sent.is_err(), "the fenced producer publishes nothing");
        state.refused.notify_one();
    }
    match sent {
        Ok(()) => HandlerOutcome::ack(),
        Err(_) => HandlerOutcome::retry(),
    }
}

/// A `read_committed` reader of every partition of `topic`, outside any group's progress.
fn every_partition_reader(url: &str, topic: &str) -> BaseConsumer {
    let reader: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", url)
        .set("group.id", unique("replaced-reader"))
        .create()
        .expect("reader");
    let mut assignment = TopicPartitionList::new();
    for partition in 0..PARTITIONS {
        assignment
            .add_partition_offset(topic, partition, Offset::Beginning)
            .expect("assignment");
    }
    reader.assign(&assignment).expect("assign");
    reader
}

/// Writes one record to each partition of `input`, its partition's number as its id.
fn feed_keyed(url: &str, input: &str) {
    let seeder: BaseProducer = ClientConfig::new()
        .set("bootstrap.servers", url)
        .create()
        .expect("seeder");
    for id in 0..PARTITIONS {
        let payload = serde_json::to_vec(&Chunk {
            id: u64::try_from(id).expect("few"),
        })
        .expect("encode");
        seeder
            .send(
                BaseRecord::to(input)
                    .partition(id)
                    .key(&format!("key-{id}"))
                    .payload(&payload),
            )
            .map_err(|(err, _)| err)
            .expect("seed");
    }
    seeder.flush(Duration::from_secs(10)).expect("seeded");
}

/// One partition breaks the shared transaction while the others publish: the window ends whole,
/// the producer is replaced only after every publish of that window returned, and each record's
/// result is committed once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pipeline_with_workers_replaces_its_producer_after_the_broken_window() {
    let Some(url) = live::url("KAFKA_TEST_URL") else {
        return;
    };
    let (input, output) = (unique("shared-in"), unique("shared-out"));
    let (group, pipeline) = (unique("shared-group"), unique("shared-pipeline"));
    create_topic_with(&url, &input, PARTITIONS).await;
    create_topic_with(&url, &output, PARTITIONS).await;
    feed_keyed(&url, &input);

    let (proxy, address) = Proxy::start(
        &url,
        Fault::Delay {
            payload: "{\"id\":0}",
        },
        &pipeline,
    );
    let source = KafkaTopic::new(&input)
        .group(&group)
        .start(StartOffset::Earliest)
        .commit(Commit::Transactional(pipeline.clone()));
    let state = Concurrent {
        output: output.clone(),
        proxy: Arc::clone(&proxy),
        delivered: Arc::default(),
        published: Arc::default(),
        refused: Arc::default(),
    };
    let (refused, delivered) = (Arc::clone(&state.refused), Arc::clone(&state.delivered));
    let app = RustStream::new(AppInfo::new("forwarder", "0.0.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(state))
        .with_broker(KafkaBroker::new([address]), |b| {
            b.include(
                break_one_partition
                    .map_source(|_| source)
                    .workers_by_key(NonZeroUsize::new(16).expect("sixteen")),
            )
            .out(
                Forwarded,
                KafkaEosPublish::new(pipeline)
                    .commit_interval(Duration::from_secs(10))
                    .transaction_timeout(Duration::from_secs(30)),
            )
            .build()
        });

    let reader = every_partition_reader(&url, &output);
    let mut ids = Vec::new();
    let watch = async {
        timeout(ABORTS_WITHIN, refused.notified())
            .await
            .expect("the second partition broke the window");
        timeout(Duration::from_secs(3), proxy.replacing.notified())
            .await
            .expect_err("no replacement while a publish of the broken window is out");
        proxy.release();
        timeout(ABORTS_WITHIN, proxy.replacing.notified())
            .await
            .expect("the producer is replaced");
        let rt = runtime::Handle::current();
        let (cluster, members, consumed) = (url.clone(), group.clone(), input.clone());
        ids = task::spawn_blocking(move || {
            let mut ids = Vec::new();
            read_until(&reader, &mut ids, ABORTS_WITHIN, |ids| ids.len() >= 3);
            rt.block_on(await_fully_committed(
                &cluster, &members, &consumed, PARTITIONS,
            ));
            read_until(&reader, &mut ids, QUIET, |_| false);
            ids
        })
        .await
        .expect("reader task");
    };
    timeout(ABORTS_WITHIN * 3, App::run_until(app, watch))
        .await
        .expect("the service stops within the limit")
        .expect("run");

    ids.sort_unstable();
    assert_eq!(ids, [0, 1, 2], "every result is committed once");
    let delivered = delivered.lock().expect("deliveries").clone();
    for id in 0..3 {
        let times = delivered.iter().filter(|seen| **seen == id).count();
        assert!(times >= 2, "record {id} came again: {delivered:?}");
    }
    assert_fully_committed(&url, &group, &input, PARTITIONS);
}

/// Why the second instance fails to start.
#[derive(Debug, thiserror::Error)]
#[error("the second instance does not start")]
struct DoesNotStart;

/// Writes the records `ids` to `input`, spread over its partitions, so that an instance that joins
/// takes some of them.
fn feed_spread(url: &str, input: &str, ids: Range<u64>) {
    let seeder: BaseProducer = ClientConfig::new()
        .set("bootstrap.servers", url)
        .create()
        .expect("seeder");
    for id in ids {
        let payload = serde_json::to_vec(&Chunk { id }).expect("encode");
        let partition = i32::try_from(id).expect("few") % PARTITIONS;
        seeder
            .send(
                BaseRecord::<(), _>::to(input)
                    .partition(partition)
                    .payload(&payload),
            )
            .map_err(|(err, _)| err)
            .expect("seed");
    }
    seeder.flush(Duration::from_secs(10)).expect("seeded");
}

/// For each member of `group`, whether it is assigned any partition.
fn members_holding(url: &str, group: &str) -> Vec<bool> {
    let probe: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", url)
        .create()
        .expect("probe");
    let list = probe
        .fetch_group_list(Some(group), Duration::from_secs(10))
        .expect("group list");
    let found = list.groups().first().expect("the group is known");
    found
        .members()
        .iter()
        // A consumer protocol assignment is a version, the number of topics, then the topics.
        .map(|member| {
            member
                .assignment()
                .and_then(|bytes| bytes.get(2..6))
                .is_some_and(|topics| topics != [0; 4])
        })
        .collect()
}

/// A new instance takes the pipeline's id over when its subscription opens and then fails to
/// start: the running one goes on, and every input has its result once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pipeline_goes_on_after_a_new_instance_fails_to_start() {
    const TOTAL: u64 = 9;
    let Some(url) = live::url("KAFKA_TEST_URL") else {
        return;
    };
    let (input, output) = (unique("takeover-in"), unique("takeover-out"));
    let (group, pipeline) = (unique("takeover-group"), unique("takeover-pipeline"));
    create_topic_with(&url, &input, PARTITIONS).await;
    create_topic_with(&url, &output, PARTITIONS).await;
    let feed = |ids| feed_spread(&url, &input, ids);

    // The proxy faults nothing; it tells when the running instance replaces its producer.
    let (proxy, address) = Proxy::start(&url, Fault::Delay { payload: "nothing" }, &pipeline);
    let service = |address: String, state: Forwarding| {
        let source = KafkaTopic::new(&input)
            .group(&group)
            .start(StartOffset::Earliest)
            .commit(Commit::Transactional(pipeline.clone()));
        let pipeline = pipeline.clone();
        RustStream::new(AppInfo::new("forwarder", "0.0.0"))
            .on_startup(async move |()| Ok::<_, Infallible>(state))
            .with_broker(KafkaBroker::new([address]), |b| {
                b.include(
                    forward
                        .map_source(|_| source)
                        .workers_by_key(NonZeroUsize::MIN),
                )
                .out(Forwarded, KafkaEosPublish::new(pipeline))
                .build()
            })
    };
    let forwarding = || Forwarding {
        output: output.clone(),
        script: Script::Forward,
        delivered: Arc::default(),
        seeker: Arc::default(),
        refusals: Arc::default(),
    };

    feed(0..3);
    let reader = Arc::new(every_partition_reader(&url, &output));
    let read = |mut ids: Vec<u64>, count: usize, limit: Duration| {
        let reader = Arc::clone(&reader);
        async move {
            task::spawn_blocking(move || {
                read_until(&reader, &mut ids, limit, |ids| ids.len() >= count);
                ids
            })
            .await
            .expect("reader task")
        }
    };

    let mut ids = Vec::new();
    let watch = async {
        ids = read(Vec::new(), 3, ABORTS_WITHIN).await;
        assert_eq!(ids.len(), 3, "the running instance committed: {ids:?}");

        // The hook runs once the newcomer's subscription is open, which is after the group
        // assigned it: what each member holds then is read before the start fails.
        let held = Arc::new(Mutex::new(Vec::new()));
        let newcomer = service(url.clone(), forwarding()).after_startup({
            let (url, group, held) = (url.clone(), group.clone(), Arc::clone(&held));
            async move |_| {
                let members = task::spawn_blocking(move || members_holding(&url, &group))
                    .await
                    .expect("probe task");
                *held.lock().expect("held mutex") = members;
                Err::<(), _>(DoesNotStart)
            }
        });
        feed(3..6);
        let failed = timeout(ABORTS_WITHIN, App::run_until(newcomer, pending::<()>()))
            .await
            .expect("the new instance gives up");
        let failed = failed.expect_err("the new instance does not start");
        assert!(failed.to_string().contains("does not start"), "{failed}");
        assert_eq!(
            *held.lock().expect("held mutex"),
            [true, true],
            "both instances held partitions"
        );
        feed(6..9);

        let want = usize::try_from(TOTAL).expect("few");
        ids = read(mem::take(&mut ids), want, ABORTS_WITHIN).await;
        await_fully_committed(&url, &group, &input, PARTITIONS).await;
        // Anything after this is a double, which the comparison below reports.
        ids = read(mem::take(&mut ids), usize::MAX, QUIET).await;
    };
    timeout(
        ABORTS_WITHIN * 3,
        App::run_until(service(address, forwarding()), watch),
    )
    .await
    .expect("the service stops within the limit")
    .expect("run");

    timeout(Duration::ZERO, proxy.replacing.notified())
        .await
        .expect("the running instance replaced its producer");
    ids.sort_unstable();
    assert_eq!(ids, (0..TOTAL).collect::<Vec<_>>(), "every result once");
    assert_fully_committed(&url, &group, &input, PARTITIONS);
}
