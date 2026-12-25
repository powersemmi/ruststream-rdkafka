//! Retries inside an exactly-once pipeline, against a real cluster: a service whose handlers fail
//! before and after they publish still commits every output once, promptly, and never commits an
//! input position past a delivery it owes another try.
//!
//! ```text
//! just brokers-up
//! KAFKA_TEST_URL=127.0.0.1:9092 cargo test --test suite live_eos_retry:: -- --test-threads=1
//! ```

use std::collections::HashMap;
use std::convert::Infallible;
use std::num::NonZeroUsize;
use std::process;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::StreamExt;
use rdkafka::consumer::{BaseConsumer, Consumer as _};
use rdkafka::{ClientConfig, Offset, TopicPartitionList};
use ruststream::runtime::{
    App, AppInfo, Ctx, HandlerOutcome, Out, PublishExt as _, RustStream, SubscriberSettings as _,
};
use ruststream::{
    Broker, ConnectedBroker, IncomingMessage, OutSlot, Outgoing, PublishPolicy, Publisher, Settle,
    Subscriber, nonzero, subscriber,
};
use ruststream_rdkafka::context::KafkaContext;
use ruststream_rdkafka::context::keys::Position;
use ruststream_rdkafka::{
    Commit, EosOptions, EosPublishSteps as _, KafkaBroker, KafkaEosPublish, KafkaPublish,
    KafkaPublishSteps as _, KafkaTopic, StartOffset,
};
use serde::{Deserialize, Serialize};
use tokio::time::{sleep, timeout};

use crate::live::{self, create_topic};

/// How long a run may take, start of the group included. The transaction deadline is longer, so
/// a run that waits one out fails.
const PROMPT: Duration = Duration::from_secs(25);

/// How long a window waits for its participants.
const DEADLINE: Duration = Duration::from_secs(50);

/// How long the output is watched for a duplicate once it is complete.
const QUIET: Duration = Duration::from_secs(2);

/// Per-run unique names, so a rerun never meets another run's topics or transactions.
fn unique(base: &str) -> String {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    format!(
        "{base}-{}-{}",
        process::id(),
        COUNTER.fetch_add(1, Ordering::Relaxed)
    )
}

/// A unit of work that says how many of its tries fail before publishing, and how many after.
#[derive(Debug, Clone, Default, Serialize, Deserialize, Outgoing)]
struct Chunk {
    id: u64,
    work_ms: u64,
    fails_before_publish: u32,
    fails_after_publish: u32,
    /// How long the first try hangs after it published.
    hangs_ms: u64,
}

#[derive(Debug, Serialize, Deserialize, Outgoing)]
struct Converted {
    id: u64,
}

#[derive(OutSlot)]
#[publishes(Converted)]
struct Conversions;

/// What a run of the converter reads and writes.
#[derive(Clone)]
struct Converter {
    output: String,
    tries: Arc<Mutex<HashMap<u64, u32>>>,
}

impl Converter {
    /// The number of tries this chunk had before the one starting now.
    fn next(&self, id: u64) -> u32 {
        let mut tries = self.tries.lock().expect("tries mutex poisoned");
        let count = tries.entry(id).or_default();
        *count += 1;
        let earlier = *count - 1;
        drop(tries);
        earlier
    }
}

#[subscriber(KafkaTopic)]
async fn convert(
    chunk: &Chunk,
    ctx: &mut Context<'_, KafkaContext, Converter>,
    Ctx(position): Ctx<Position>,
    Out(conversions): Out<impl Publisher<Options = EosOptions>, Conversions>,
) -> HandlerOutcome {
    let earlier = ctx.state().next(chunk.id);
    if chunk.work_ms > 0 {
        sleep(Duration::from_millis(chunk.work_ms)).await;
    }
    if earlier < chunk.fails_before_publish {
        return HandlerOutcome::retry();
    }
    let sent = conversions
        .message(&Converted { id: chunk.id })
        .to(ctx.state().output.as_str())
        .source(position)
        .publish()
        .await;
    if sent.is_err() {
        return HandlerOutcome::retry();
    }
    if earlier < chunk.fails_before_publish + chunk.fails_after_publish {
        return HandlerOutcome::retry();
    }
    if earlier == 0 && chunk.hangs_ms > 0 {
        sleep(Duration::from_millis(chunk.hangs_ms)).await;
    }
    HandlerOutcome::ack()
}

/// Asserts that `group` committed every partition of `topic` to its end.
pub(crate) fn assert_fully_committed(url: &str, group: &str, topic: &str, partitions: i32) {
    let probe: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", url)
        .set("group.id", group)
        .create()
        .expect("probe consumer");
    let mut wanted = TopicPartitionList::new();
    for partition in 0..partitions {
        wanted.add_partition(topic, partition);
    }
    let committed = probe
        .committed_offsets(wanted, Duration::from_secs(10))
        .expect("committed offsets");
    for element in committed.elements() {
        let (_, end) = probe
            .fetch_watermarks(topic, element.partition(), Duration::from_secs(10))
            .expect("watermarks");
        assert_eq!(
            element.offset(),
            Offset::Offset(end),
            "partition {} is committed to its end",
            element.partition(),
        );
    }
}

/// Runs the converter over `chunks`, dealt out over `partitions`, until every one of them has a
/// committed output; then asserts that no output came twice and no input was left behind.
// A test drives the app on its own task; the app's cold path carries no Send.
#[allow(clippy::future_not_send)]
async fn convert_all(url: &str, workers: NonZeroUsize, partitions: i32, chunks: Vec<Chunk>) {
    convert_within(url, DEADLINE, workers, partitions, chunks).await;
}

/// [`convert_all`] under a transaction of `transaction_time`.
#[allow(clippy::future_not_send)]
async fn convert_within(
    url: &str,
    transaction_time: Duration,
    workers: NonZeroUsize,
    partitions: i32,
    chunks: Vec<Chunk>,
) {
    let (input, output) = (unique("retry-in"), unique("retry-out"));
    let (group, pipeline) = (unique("retry-group"), unique("retry-pipeline"));
    create_topic(url, &input, partitions).await;
    create_topic(url, &output, 1).await;

    let broker = KafkaBroker::new([url.to_owned()])
        .connect()
        .await
        .expect("connect");
    let seeder = KafkaPublish::default().pair(&broker).await.expect("pair");
    for (index, chunk) in chunks.iter().enumerate() {
        let partition = i32::try_from(index).expect("a small count") % partitions;
        seeder
            .message(chunk)
            .to(&input)
            .partition(partition)
            .publish()
            .await
            .map_err(|err| err.to_string())
            .expect("seed the input");
    }
    let mut reader = broker
        .subscribe_with(
            KafkaTopic::new(&output)
                .group(unique("retry-reader"))
                .start(StartOffset::Earliest)
                .commit(Commit::Tracked),
        )
        .await
        .expect("subscribe the output");

    let converter = Converter {
        output: output.clone(),
        tries: Arc::default(),
    };
    let source = KafkaTopic::new(&input)
        .group(&group)
        .start(StartOffset::Earliest)
        .commit(Commit::Transactional(pipeline.clone()));
    let app = RustStream::new(AppInfo::new("converter", "0.0.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(converter))
        .with_broker(KafkaBroker::new([url.to_owned()]), |b| {
            b.include(convert.map_source(|_| source).workers_by_key(workers))
                .out(
                    Conversions,
                    KafkaEosPublish::new(pipeline).transaction_timeout(transaction_time),
                )
                .build()
        });

    let mut ids: Vec<u64> = Vec::new();
    let total = chunks.len();
    let watch = async {
        let mut stream = Box::pin(reader.stream());
        let mut read = async || {
            let delivery = stream
                .next()
                .await
                .expect("the stream does not end")
                .expect("the output is readable");
            let Converted { id } =
                serde_json::from_slice(delivery.payload()).expect("an output decodes");
            delivery.ack().await.expect("ack the output");
            ids.push(id);
            ids.len()
        };
        timeout(PROMPT, async { while read().await < total {} })
            .await
            .expect("every chunk is converted before a transaction deadline could pass");
        // Anything after this is a duplicate, which the comparison below reports.
        let _ = timeout(QUIET, async {
            loop {
                read().await;
            }
        })
        .await;
    };
    App::run_until(app, watch).await.expect("run");

    ids.sort_unstable();
    let mut expected: Vec<u64> = chunks.iter().map(|chunk| chunk.id).collect();
    expected.sort_unstable();
    assert_eq!(ids, expected, "every output is committed exactly once");
    assert_fully_committed(url, &group, &input, partitions);
    drop(reader);
    broker.shutdown().await.expect("shutdown");
}

/// Nothing follows the retried record on its topic, so only the retry itself can bring it back:
/// handed back while it had published nothing, replayed with its window once it had.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lone_record_is_retried_until_it_commits() {
    let Some(url) = live::url("KAFKA_TEST_URL") else {
        return;
    };
    let chunk = Chunk {
        fails_before_publish: 2,
        fails_after_publish: 2,
        ..Chunk::default()
    };
    convert_all(&url, nonzero!(1), 1, vec![chunk]).await;
}

/// The first record fails with nothing published, and the ones behind it publish and settle in
/// the meantime: the position waits for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_retried_record_is_not_passed_by_the_ones_behind_it() {
    let Some(url) = live::url("KAFKA_TEST_URL") else {
        return;
    };
    let mut chunks = vec![Chunk {
        work_ms: 250,
        fails_before_publish: 1,
        ..Chunk::default()
    }];
    chunks.extend((1..8).map(|id| Chunk {
        id,
        work_ms: 60,
        ..Chunk::default()
    }));
    convert_all(&url, nonzero!(4), 1, chunks).await;
}

/// A handler that hangs past the work time of its transaction has the window aborted while the
/// coordinator still holds it: the same publisher commits the replay. The stand's coordinator
/// looks for expired transactions only now and then, so this run holds the service to the outcome,
/// not to the moment of the abort.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_hung_handler_leaves_a_publisher_that_commits() {
    let Some(url) = live::url("KAFKA_TEST_URL") else {
        return;
    };
    let chunks = vec![
        Chunk {
            hangs_ms: 8_000,
            ..Chunk::default()
        },
        Chunk {
            id: 1,
            ..Chunk::default()
        },
    ];
    convert_within(&url, Duration::from_secs(5), nonzero!(4), 1, chunks).await;
}

/// Partitions share one pipeline, and records of each fail on both sides of their publish while
/// the others are in flight.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn retries_under_load_commit_every_output_once() {
    let Some(url) = live::url("KAFKA_TEST_URL") else {
        return;
    };
    let chunks = (0..240)
        .map(|id| Chunk {
            id,
            work_ms: id % 7,
            fails_before_publish: u32::from(id % 11 == 3),
            fails_after_publish: u32::from(id % 17 == 5),
            ..Chunk::default()
        })
        .collect();
    convert_all(&url, nonzero!(4), 4, chunks).await;
}
