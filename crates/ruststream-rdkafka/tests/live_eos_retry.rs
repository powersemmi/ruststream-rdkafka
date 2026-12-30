//! Retries inside an exactly-once pipeline, against a real cluster: a service whose handlers fail
//! before and after they publish still commits every output once, promptly, and never commits an
//! input position past a delivery it owes another try. Under a cap the record itself comes back
//! with its attempt counted.
//!
//! ```text
//! just brokers-up
//! KAFKA_TEST_URL=127.0.0.1:9092 cargo test --test suite live_eos_retry:: -- --test-threads=1
//! ```

use std::collections::HashMap;
use std::convert::Infallible;
use std::future::ready;
use std::num::{NonZeroU32, NonZeroUsize};
use std::process;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::StreamExt;
use rdkafka::consumer::{BaseConsumer, Consumer as _};
use rdkafka::{ClientConfig, Offset, TopicPartitionList};
use ruststream::runtime::{
    App, AppInfo, Context, Ctx, Handle, HandlerOutcome, Out, PublishExt as _, RETRY_COUNT_HEADER,
    RustStream, SubscriberSettings as _, subscriber,
};
use ruststream::schemars::JsonSchema;
use ruststream::{
    Broker, ConnectedBroker, IncomingMessage, OutSlot, Outgoing, PublishPolicy, Publisher, Settle,
    Subscriber, nonzero, subscriber,
};
use ruststream_rdkafka::context::keys::Position;
use ruststream_rdkafka::context::{KafkaBatchContext, KafkaContext};
use ruststream_rdkafka::{
    Commit, ConnectedKafkaBroker, EosOptions, EosPublishSteps as _, EosReplies, KafkaBroker,
    KafkaEosPublish, KafkaPublish, KafkaPublishSteps as _, KafkaTopic, StartOffset,
};
use serde::{Deserialize, Serialize};
use tokio::task;
use tokio::time::{Instant, sleep, timeout};

use crate::live::{self, create_topic, create_topic_with};

mod letter;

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
#[derive(Debug, Clone, Default, Serialize, Deserialize, Outgoing, JsonSchema)]
#[schemars(crate = "ruststream::schemars")]
struct Chunk {
    id: u64,
    work_ms: u64,
    fails_before_publish: u32,
    fails_after_publish: u32,
    /// How long the first try hangs after it published.
    hangs_ms: u64,
    /// How many tries after the ones that fail before publishing ask to be retried a second
    /// later, with nothing published.
    delayed: u32,
    /// The output of this chunk is too large to publish, so its publish is refused every time.
    unpublishable: bool,
    /// Bytes added to the output, which the client accepts and a topic may not.
    bytes: usize,
}

#[derive(Debug, Serialize, Deserialize, Outgoing, JsonSchema)]
#[schemars(crate = "ruststream::schemars")]
struct Converted {
    id: u64,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pad: String,
}

impl Converted {
    fn of(chunk: &Chunk) -> Self {
        let pad = if chunk.unpublishable {
            // Past `message.max.bytes`, so the publish fails.
            "x".repeat(2_000_000)
        } else {
            "x".repeat(chunk.bytes)
        };
        Self { id: chunk.id, pad }
    }
}

#[derive(OutSlot)]
#[publishes(Converted)]
struct Conversions;

/// What a run of the converter reads and writes.
#[derive(Clone, Default)]
struct Converter {
    output: String,
    tries: Arc<Mutex<HashMap<u64, u32>>>,
    /// The retry count header each try saw.
    seen: Arc<Mutex<HashMap<u64, Vec<String>>>>,
    /// The records whose publish a topic refused as too large, one entry per refusal.
    too_large: Arc<Mutex<Vec<u64>>>,
    /// How many publishes the client purged.
    purged: Arc<AtomicU64>,
}

impl Converter {
    /// Notes the retry count header a try saw.
    fn note(&self, id: u64, header: &str) {
        let mut seen = self.seen.lock().expect("seen mutex poisoned");
        seen.entry(id).or_default().push(header.to_owned());
    }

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
        .message(&Converted::of(chunk))
        .to(ctx.state().output.as_str())
        .source(position)
        .publish()
        .await;
    if sent.is_err() {
        return if chunk.unpublishable {
            HandlerOutcome::drop()
        } else {
            HandlerOutcome::retry()
        };
    }
    if earlier < chunk.fails_before_publish + chunk.fails_after_publish {
        return HandlerOutcome::retry();
    }
    if earlier == 0 && chunk.hangs_ms > 0 {
        sleep(Duration::from_millis(chunk.hangs_ms)).await;
    }
    HandlerOutcome::ack()
}

/// Publishes, then answers `retry()` while the chunk says so, or asks to be retried later with
/// nothing published.
#[subscriber(KafkaTopic)]
async fn capped(
    chunk: &Chunk,
    ctx: &mut Context<'_, KafkaContext, Converter>,
    Ctx(position): Ctx<Position>,
    Out(conversions): Out<impl Publisher<Options = EosOptions>, Conversions>,
) -> HandlerOutcome {
    let header = ctx.headers().get_str(RETRY_COUNT_HEADER).unwrap_or("");
    ctx.state().note(chunk.id, header);
    let earlier = ctx.state().next(chunk.id);
    if chunk.work_ms > 0 {
        sleep(Duration::from_millis(chunk.work_ms)).await;
    }
    if earlier < chunk.fails_before_publish {
        return HandlerOutcome::retry();
    }
    if earlier < chunk.fails_before_publish + chunk.delayed {
        return HandlerOutcome::retry_after(Duration::from_secs(1));
    }
    let sent = conversions
        .message(&Converted::of(chunk))
        .to(ctx.state().output.as_str())
        .source(position)
        .publish()
        .await;
    if let Err(refused) = &sent
        && format!("{refused:?}").contains("MessageSizeTooLarge")
    {
        let mut large = ctx
            .state()
            .too_large
            .lock()
            .expect("refusals mutex poisoned");
        large.push(chunk.id);
    }
    if sent.is_err() || earlier < chunk.fails_before_publish + chunk.fails_after_publish {
        return HandlerOutcome::retry();
    }
    HandlerOutcome::ack()
}

/// Publishes one result per record, and retries the whole batch on the first try of its records.
#[subscriber(KafkaTopic)]
async fn capped_batch(
    chunks: &[Chunk],
    ctx: &mut Context<'_, KafkaBatchContext, Converter>,
    Out(conversions): Out<impl Publisher<Options = EosOptions>, Conversions>,
) -> HandlerOutcome {
    let position = ctx.context(Position);
    let mut first = false;
    for chunk in chunks {
        first |= ctx.state().next(chunk.id) == 0;
        let sent = conversions
            .message(&Converted::of(chunk))
            .to(ctx.state().output.as_str())
            .source(position.clone())
            .publish()
            .await;
        if sent.is_err() {
            return HandlerOutcome::retry();
        }
    }
    if first {
        return HandlerOutcome::retry();
    }
    HandlerOutcome::ack()
}

/// How [`convert_capped`] mounts the handler.
#[derive(Clone, Copy)]
enum Mounted {
    One,
    Batched,
    /// One record at a time, with the retry slot bound to the pipeline itself.
    CopiesThroughThePipeline,
}

/// What a capped run leaves behind: the headers each try saw, and how many records the input
/// topic holds, the seeds and every copy.
struct Capped {
    seen: HashMap<u64, Vec<String>>,
    input_records: i64,
}

/// Runs the capped handler, mounted as `mounted` says, over `chunks` seeded on one partition, under
/// `max_attempts(3)`, until each publishable one has a committed output; then asserts that no
/// output came twice and no input was left behind.
#[allow(clippy::future_not_send)]
async fn convert_capped(url: &str, mounted: Mounted, chunks: Vec<Chunk>) -> Capped {
    let (input, output) = (unique("cap-in"), unique("cap-out"));
    let (group, pipeline) = (unique("cap-group"), unique("cap-pipeline"));
    create_topic(url, &input, 1).await;
    create_topic(url, &output, 1).await;

    let broker = KafkaBroker::new([url.to_owned()])
        .connect()
        .await
        .expect("connect");
    let seeder = KafkaPublish::default().pair(&broker).await.expect("pair");
    for chunk in &chunks {
        seeder
            .message(chunk)
            .to(&input)
            .publish()
            .await
            .map_err(|err| err.to_string())
            .expect("seed the input");
    }
    let mut reader = broker
        .subscribe_with(
            KafkaTopic::new(&output)
                .group(unique("cap-reader"))
                .start(StartOffset::Earliest)
                .commit(Commit::Tracked),
        )
        .await
        .expect("subscribe the output");

    let converter = Converter {
        output: output.clone(),
        tries: Arc::default(),
        seen: Arc::default(),
        too_large: Arc::default(),
        purged: Arc::default(),
    };
    let seen = Arc::clone(&converter.seen);
    let source = KafkaTopic::new(&input)
        .group(&group)
        .start(StartOffset::Earliest)
        .commit(Commit::Transactional(pipeline.clone()));
    let app = RustStream::new(AppInfo::new("capped", "0.0.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(converter));
    let cluster = KafkaBroker::new([url.to_owned()]);
    let publish = KafkaEosPublish::new(pipeline).transaction_timeout(DEADLINE);
    let app = match mounted {
        Mounted::One => app.with_broker(cluster, |b| {
            b.include(capped.map_source(|_| source))
                .out(Conversions, publish)
                .max_attempts(nonzero!(3u32))
                .build()
        }),
        Mounted::Batched => app.with_broker(cluster, |b| {
            b.include(capped_batch.batch(nonzero!(8)).map_source(|_| source))
                .out(Conversions, publish)
                .max_attempts(nonzero!(3u32))
                .build()
        }),
        Mounted::CopiesThroughThePipeline => app.with_broker(cluster, |b| {
            b.include(capped.map_source(|_| source))
                .out(Conversions, publish.clone())
                .max_attempts(nonzero!(3u32))
                .out_retry(publish)
                .build()
        }),
    };

    let mut ids: Vec<u64> = Vec::new();
    let mut expected = publishable(&chunks);
    let watch = async {
        read_outputs(&mut reader, expected.len(), &mut ids).await;
        await_fully_committed(url, &group, &input, 1).await;
    };
    App::run_until(app, watch).await.expect("run");

    ids.sort_unstable();
    expected.sort_unstable();
    assert_eq!(ids, expected, "every output is committed exactly once");
    let input_records = end_of(url, &input);
    drop(reader);
    broker.shutdown().await.expect("shutdown");
    let seen = seen.lock().expect("seen mutex poisoned").clone();
    Capped {
        seen,
        input_records,
    }
}

/// The ids of the chunks whose output can be published.
fn publishable(chunks: &[Chunk]) -> Vec<u64> {
    chunks
        .iter()
        .filter(|chunk| !chunk.unpublishable)
        .map(|chunk| chunk.id)
        .collect()
}

/// Where the single partition of `topic` ends.
fn end_of(url: &str, topic: &str) -> i64 {
    let probe: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", url)
        .create()
        .expect("probe consumer");
    let (_, end) = probe
        .fetch_watermarks(topic, 0, Duration::from_secs(10))
        .expect("watermarks");
    end
}

/// Reads the ids of committed outputs until `total` of them came, then watches for more.
async fn read_outputs<S>(reader: &mut S, total: usize, ids: &mut Vec<u64>)
where
    S: Subscriber,
{
    let mut stream = Box::pin(reader.stream());
    let mut read = async || {
        let delivery = stream
            .next()
            .await
            .expect("the stream does not end")
            .expect("the output is readable");
        let Converted { id, .. } =
            serde_json::from_slice(delivery.payload()).expect("an output decodes");
        delivery.ack().await.expect("ack the output");
        ids.push(id);
        ids.len()
    };
    timeout(PROMPT, async { while read().await < total {} })
        .await
        .expect("every chunk is converted before a transaction deadline could pass");
    // Anything after this is a duplicate, which the comparison of the ids reports.
    let _ = timeout(QUIET, async {
        loop {
            read().await;
        }
    })
    .await;
}

/// The partitions of `topic` that `group` has not committed to their end: each with the committed
/// offset and the end.
fn uncommitted(url: &str, group: &str, topic: &str, partitions: i32) -> Vec<(i32, Offset, i64)> {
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
    let mut behind = Vec::new();
    for element in committed.elements() {
        let (_, end) = probe
            .fetch_watermarks(topic, element.partition(), Duration::from_secs(10))
            .expect("watermarks");
        if element.offset() != Offset::Offset(end) {
            behind.push((element.partition(), element.offset(), end));
        }
    }
    behind
}

/// Asserts that `group` committed every partition of `topic` to its end. For a run whose outputs
/// already vouch for the offsets: an output is committed together with the offset of its record.
/// Where nothing does, wait with [`await_fully_committed`] while the service runs.
pub(crate) fn assert_fully_committed(url: &str, group: &str, topic: &str, partitions: i32) {
    let behind = uncommitted(url, group, topic, partitions);
    assert!(
        behind.is_empty(),
        "partitions not committed to their end (partition, committed, end): {behind:?}"
    );
}

/// Waits until `group` has committed every partition of `topic` to its end. A record given up, or
/// one that published nothing, is committed some time after its handler is done with it, by a
/// window that runs when the service gets to it.
pub(crate) async fn await_fully_committed(url: &str, group: &str, topic: &str, partitions: i32) {
    let deadline = Instant::now() + PROMPT;
    loop {
        let (url, group, topic) = (url.to_owned(), group.to_owned(), topic.to_owned());
        // Off the runtime: a probe blocks, and the service may share this thread.
        let behind = task::spawn_blocking(move || uncommitted(&url, &group, &topic, partitions))
            .await
            .expect("probe task");
        if behind.is_empty() {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "partitions not committed to their end within {PROMPT:?} \
             (partition, committed, end): {behind:?}"
        );
        sleep(Duration::from_millis(50)).await;
    }
}

/// Runs the converter over `chunks`, dealt out over `partitions`, until every publishable one has
/// a committed output; then asserts that no output came twice and no input was left behind.
/// Returns how many times each chunk reached the handler.
// A test drives the app on its own task; the app's cold path carries no Send.
#[allow(clippy::future_not_send)]
async fn convert_all(
    url: &str,
    workers: NonZeroUsize,
    partitions: i32,
    chunks: Vec<Chunk>,
) -> HashMap<u64, u32> {
    convert_within(url, DEADLINE, workers, partitions, chunks).await
}

/// [`convert_all`] under a transaction of `transaction_time`.
#[allow(clippy::future_not_send)]
async fn convert_within(
    url: &str,
    transaction_time: Duration,
    workers: NonZeroUsize,
    partitions: i32,
    chunks: Vec<Chunk>,
) -> HashMap<u64, u32> {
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
        seen: Arc::default(),
        too_large: Arc::default(),
        purged: Arc::default(),
    };
    let tries = Arc::clone(&converter.tries);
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
    let mut expected = publishable(&chunks);
    let watch = async {
        read_outputs(&mut reader, expected.len(), &mut ids).await;
        await_fully_committed(url, &group, &input, partitions).await;
    };
    App::run_until(app, watch).await.expect("run");

    ids.sort_unstable();
    expected.sort_unstable();
    assert_eq!(ids, expected, "every output is committed exactly once");
    drop(reader);
    broker.shutdown().await.expect("shutdown");
    tries.lock().expect("tries mutex poisoned").clone()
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

/// Under a cap, a record that published and then asked to be retried comes back itself: one
/// output, and no copy on the input.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_capped_retry_after_a_publish_has_one_result() {
    let Some(url) = live::url("KAFKA_TEST_URL") else {
        return;
    };
    let chunk = Chunk {
        fails_after_publish: 1,
        ..Chunk::default()
    };
    let run = convert_capped(&url, Mounted::One, vec![chunk]).await;
    assert_eq!(run.seen[&0], ["", "1"]);
    assert_eq!(run.input_records, 1);
}

/// The copy a delayed retry publishes takes the count of the retries before it along.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_delayed_retry_after_a_retry_keeps_the_count() {
    let Some(url) = live::url("KAFKA_TEST_URL") else {
        return;
    };
    let chunk = Chunk {
        fails_before_publish: 1,
        delayed: 1,
        ..Chunk::default()
    };
    let run = convert_capped(&url, Mounted::One, vec![chunk]).await;
    assert_eq!(run.seen[&0], ["", "1", "2"]);
    assert_eq!(run.input_records, 2);
}

/// The copy of a delayed retry leaves with no window through the pipeline too: the record comes
/// back with its attempt counted.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_delayed_retry_through_the_pipeline_comes_back() {
    let Some(url) = live::url("KAFKA_TEST_URL") else {
        return;
    };
    let chunk = Chunk {
        delayed: 1,
        ..Chunk::default()
    };
    let run = convert_capped(&url, Mounted::CopiesThroughThePipeline, vec![chunk]).await;
    assert_eq!(run.seen[&0], ["", "1"]);
    assert_eq!(run.input_records, 2);
}

/// A batch retried whole under a cap is read again, not copied.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_retried_capped_batch_has_one_result_each() {
    let Some(url) = live::url("KAFKA_TEST_URL") else {
        return;
    };
    let chunks = (0..8)
        .map(|id| Chunk {
            id,
            ..Chunk::default()
        })
        .collect();
    let run = convert_capped(&url, Mounted::Batched, chunks).await;
    assert_eq!(run.input_records, 8);
}

/// A record dropped after its publish was refused does not come back with the replay of its
/// window: one call, no result, and the group's position passes it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dropped_record_whose_publish_was_refused_does_not_come_back() {
    let Some(url) = live::url("KAFKA_TEST_URL") else {
        return;
    };
    let chunks = vec![
        Chunk {
            id: 1,
            unpublishable: true,
            ..Chunk::default()
        },
        Chunk {
            id: 2,
            ..Chunk::default()
        },
    ];
    let tries = convert_all(&url, nonzero!(1), 1, chunks).await;
    assert_eq!(tries[&1], 1);
}

/// Several such records of one partition do not wake each other: the records around them have their
/// results, and the group's position passes the end.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dropped_records_whose_publishes_were_refused_do_not_come_back() {
    let Some(url) = live::url("KAFKA_TEST_URL") else {
        return;
    };
    let chunks = (1..=7)
        .map(|id| Chunk {
            id,
            unpublishable: id % 2 == 0,
            ..Chunk::default()
        })
        .collect();
    convert_all(&url, nonzero!(4), 1, chunks).await;
}

/// At the cap with no dead letter, a record whose publish is refused every time is given up: three
/// calls, no result, and the group's position passes it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_record_past_the_cap_with_no_dead_letter_is_given_up() {
    let Some(url) = live::url("KAFKA_TEST_URL") else {
        return;
    };
    let chunks = vec![
        Chunk {
            id: 1,
            unpublishable: true,
            ..Chunk::default()
        },
        Chunk {
            id: 2,
            ..Chunk::default()
        },
    ];
    let run = convert_capped(&url, Mounted::One, chunks).await;
    assert_eq!(run.seen[&1], ["", "1", "2"]);
    assert_eq!(run.input_records, 2);
}

/// A body whose reply to an unpublishable chunk the cluster never takes. The runtime acknowledges
/// the delivery after the refusal.
struct Answers(Converter);

impl Handle<Chunk, Converted> for Answers {
    fn handle(
        &self,
        chunk: &Chunk,
        _outs: &(),
        ctx: &mut Context<'_>,
    ) -> impl Future<Output = Result<Converted, HandlerOutcome>> {
        let header = ctx.headers().get_str(RETRY_COUNT_HEADER).unwrap_or("");
        self.0.note(chunk.id, header);
        ready(Ok(Converted::of(chunk)))
    }
}

/// A reply too large for the cluster is acknowledged, and still spends an attempt: under
/// `max_attempts(3)` its record runs three times and is given up, the record behind it has its one
/// result, and the group's position passes both.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reply_the_cluster_never_takes_is_given_up_at_the_cap() {
    reply_never_taken(false).await;
}

/// As above with a dead letter declared: the given-up record is in it, once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reply_the_cluster_never_takes_is_dead_lettered_at_the_cap() {
    reply_never_taken(true).await;
}

/// Seeds record 1, whose output is never taken, and record 2 behind it.
async fn seed_one_refused_one_good(broker: &ConnectedKafkaBroker, input: &str) {
    let seeder = KafkaPublish::default().pair(broker).await.expect("pair");
    for chunk in [
        Chunk {
            id: 1,
            unpublishable: true,
            ..Chunk::default()
        },
        Chunk {
            id: 2,
            ..Chunk::default()
        },
    ] {
        seeder
            .message(&chunk)
            .to(input)
            .with_headers(letter::keyed())
            .publish()
            .await
            .map_err(|err| err.to_string())
            .expect("seed the input");
    }
}

/// Runs [`Answers`] over a record whose reply is never taken and one behind it, under
/// `max_attempts(3)`, with a dead letter where `dead_letter` says so.
#[allow(clippy::future_not_send)]
async fn reply_never_taken(dead_letter: bool) {
    let Some(url) = live::url("KAFKA_TEST_URL") else {
        return;
    };
    let (input, output) = (unique("reply-in"), unique("reply-out"));
    let (group, pipeline) = (unique("reply-group"), unique("reply-pipeline"));
    create_topic(&url, &input, 1).await;
    create_topic(&url, &output, 1).await;
    let dead = dead_letter.then(|| unique("reply-dead"));
    if let Some(dead) = &dead {
        create_topic(&url, dead, 1).await;
    }

    let broker = KafkaBroker::new([url.clone()])
        .connect()
        .await
        .expect("connect");
    seed_one_refused_one_good(&broker, &input).await;
    let committed = async |topic: &str| {
        broker
            .subscribe_with(
                KafkaTopic::new(topic)
                    .group(unique("reply-reader"))
                    .start(StartOffset::Earliest)
                    .commit(Commit::Tracked),
            )
            .await
            .expect("subscribe")
    };
    let mut reader = committed(&output).await;
    let mut letters = match &dead {
        Some(dead) => Some(committed(dead).await),
        None => None,
    };

    let converter = Converter {
        output: output.clone(),
        tries: Arc::default(),
        seen: Arc::default(),
        too_large: Arc::default(),
        purged: Arc::default(),
    };
    let seen = Arc::clone(&converter.seen);
    let source = KafkaTopic::new(&input)
        .group(&group)
        .start(StartOffset::Earliest)
        .commit(Commit::Transactional(pipeline.clone()));
    let handler = subscriber(input.clone(), Answers(converter))
        .map_source(|_| source)
        .reply()
        .to(output.clone())
        .build();
    let publish = KafkaEosPublish::new(pipeline).transaction_timeout(DEADLINE);
    // A declared dead letter is part of the registration's type, so each case builds its own app.
    let app = RustStream::new(AppInfo::new("answered", "0.0.0"));
    let connection = KafkaBroker::new([url.clone()]);
    let app = match dead.clone() {
        Some(dead) => app.with_broker(connection, |b| {
            b.include(handler)
                .out_reply(publish)
                .transform(EosReplies)
                .max_attempts(nonzero!(3u32))
                .dead_letter(dead)
                .build()
        }),
        None => app.with_broker(connection, |b| {
            b.include(handler)
                .out_reply(publish)
                .transform(EosReplies)
                .max_attempts(nonzero!(3u32))
                .build()
        }),
    };

    let (mut ids, mut dead_ids) = (Vec::new(), Vec::new());
    let watch = async {
        read_outputs(&mut reader, 1, &mut ids).await;
        if let Some(letters) = &mut letters {
            read_outputs(letters, 1, &mut dead_ids).await;
        }
        await_fully_committed(&url, &group, &input, 1).await;
    };
    App::run_until(app, watch).await.expect("run");

    assert_eq!(ids, [2], "the neighbour has its one result");
    assert_eq!(
        seen.lock().expect("seen mutex poisoned")[&1],
        ["", "1", "2"]
    );
    if let Some(dead) = &dead {
        assert_eq!(dead_ids, [1], "the given-up record is in the dead letter");
        assert_eq!(end_of(&url, dead), 1, "and only once");
        letter::assert_letter_carries_its_record(&url, &input, 0, dead);
    }
    drop((reader, letters));
    broker.shutdown().await.expect("shutdown");
}

/// Runs the capped handler over `chunks` on one partition with `workers` and a dead letter, under
/// `max_attempts(cap)` where one is given, until one output and one dead letter are committed; then
/// asserts which record each is, and that no input was left behind.
#[allow(clippy::future_not_send)]
async fn convert_dead_lettered(
    url: &str,
    workers: NonZeroUsize,
    cap: Option<NonZeroU32>,
    chunks: [Chunk; 2],
    (result, letter): (u64, u64),
) {
    let (input, output, dead) = (unique("dl-in"), unique("dl-out"), unique("dl-dead"));
    let (group, pipeline) = (unique("dl-group"), unique("dl-pipeline"));
    for topic in [&input, &output, &dead] {
        create_topic(url, topic, 1).await;
    }

    let broker = KafkaBroker::new([url.to_owned()])
        .connect()
        .await
        .expect("connect");
    let seeder = KafkaPublish::default().pair(&broker).await.expect("pair");
    for chunk in &chunks {
        seeder
            .message(chunk)
            .to(&input)
            .with_headers(letter::keyed())
            .publish()
            .await
            .map_err(|err| err.to_string())
            .expect("seed the input");
    }
    let committed = async |topic: &str| {
        broker
            .subscribe_with(
                KafkaTopic::new(topic)
                    .group(unique("dl-reader"))
                    .start(StartOffset::Earliest)
                    .commit(Commit::Tracked),
            )
            .await
            .expect("subscribe")
    };
    let (mut results, mut letters) = (committed(&output).await, committed(&dead).await);

    let converter = Converter {
        output: output.clone(),
        tries: Arc::default(),
        seen: Arc::default(),
        too_large: Arc::default(),
        purged: Arc::default(),
    };
    let source = KafkaTopic::new(&input)
        .group(&group)
        .start(StartOffset::Earliest)
        .commit(Commit::Transactional(pipeline.clone()));
    let publish = KafkaEosPublish::new(pipeline).transaction_timeout(DEADLINE);
    let dead_letter = dead.clone();
    let app = RustStream::new(AppInfo::new("dead-lettered", "0.0.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(converter))
        .with_broker(KafkaBroker::new([url.to_owned()]), |b| {
            let mounted = b
                .include(capped.map_source(|_| source).workers(workers))
                .out(Conversions, publish)
                .dead_letter(dead_letter);
            match cap {
                Some(cap) => mounted.max_attempts(cap).build(),
                None => mounted.build(),
            }
        });

    let (mut ids, mut dead_ids) = (Vec::new(), Vec::new());
    let watch = async {
        read_outputs(&mut results, 1, &mut ids).await;
        read_outputs(&mut letters, 1, &mut dead_ids).await;
        await_fully_committed(url, &group, &input, 1).await;
    };
    App::run_until(app, watch).await.expect("run");

    assert_eq!(ids, [result], "the committed outputs");
    assert_eq!(dead_ids, [letter], "the dead letters");
    // The seeded ids start at one, the offsets at zero.
    letter::assert_letter_carries_its_record(
        url,
        &input,
        i64::try_from(letter).unwrap() - 1,
        &dead,
    );
    assert_eq!(end_of(url, &input), 2, "no copy on the input");
    drop((results, letters));
    broker.shutdown().await.expect("shutdown");
}

/// Record 2's publish is refused while record 1 is at work, so record 1's is then refused for the
/// aborted window: record 1 has its result and no dead letter, under a cap of one as without one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_neighbours_abort_sends_no_dead_letter() {
    let Some(url) = live::url("KAFKA_TEST_URL") else {
        return;
    };
    for cap in [Some(nonzero!(1u32)), None] {
        let chunks = [
            Chunk {
                id: 1,
                work_ms: 1_000,
                ..Chunk::default()
            },
            Chunk {
                id: 2,
                work_ms: 200,
                unpublishable: true,
                ..Chunk::default()
            },
        ];
        convert_dead_lettered(&url, nonzero!(4), cap, chunks, (1, 2)).await;
    }
}

/// A record whose own publish is refused every time leaves once, as a dead letter, and the group's
/// position passes it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_own_failure_at_the_cap_sends_one_dead_letter() {
    let Some(url) = live::url("KAFKA_TEST_URL") else {
        return;
    };
    for workers in [nonzero!(1), nonzero!(4)] {
        let chunks = [
            Chunk {
                id: 1,
                unpublishable: true,
                ..Chunk::default()
            },
            Chunk {
                id: 2,
                ..Chunk::default()
            },
        ];
        convert_dead_lettered(&url, workers, Some(nonzero!(3u32)), chunks, (2, 1)).await;
    }
}

/// The cluster refuses a producer's batch whole, so a record over the output topic's
/// `max.message.bytes` takes the eight small ones published with it along. They lose none of their
/// attempts: each has its result, and only the large one is given up.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_neighbour_in_a_refused_batch_loses_no_attempt() {
    let Some(url) = live::url("KAFKA_TEST_URL") else {
        return;
    };
    for dead_letter in [true, false] {
        refused_batch(&url, nonzero!(2u32), dead_letter).await;
    }
}

/// With one attempt the refusal in company is still nobody's: the good neighbours all get their
/// output, and the refused record is given up after it is refused again, alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_neighbour_in_a_refused_batch_is_not_given_up_at_a_cap_of_one() {
    let Some(url) = live::url("KAFKA_TEST_URL") else {
        return;
    };
    for dead_letter in [true, false] {
        refused_batch(&url, nonzero!(1u32), dead_letter).await;
    }
}

/// Nine records the topic takes one by one and refuses together: all of them get their output,
/// none is charged, even with one attempt, and the pipeline warns once.
#[tokio::test(flavor = "current_thread")]
async fn records_too_large_only_together_all_get_through() {
    let Some(url) = live::url("KAFKA_TEST_URL") else {
        return;
    };
    let (log, _guard) = letter::capture();
    let (input, output, dead) = (
        unique("together-in"),
        unique("together-out"),
        unique("together-dead"),
    );
    let (group, pipeline) = (unique("together-group"), unique("together-pipeline"));
    create_topic(&url, &input, 1).await;
    create_topic_with(&url, &output, 1, &[("max.message.bytes", "20000")]).await;
    create_topic(&url, &dead, 1).await;

    let broker = KafkaBroker::new([url.clone()])
        .connect()
        .await
        .expect("connect");
    let seeder = KafkaPublish::default().pair(&broker).await.expect("pair");
    for id in 1..=9 {
        let chunk = Chunk {
            id,
            work_ms: 300,
            bytes: 3_000,
            ..Chunk::default()
        };
        seeder
            .message(&chunk)
            .to(&input)
            .publish()
            .await
            .map_err(|err| err.to_string())
            .expect("seed the input");
    }
    let mut results = broker
        .subscribe_with(
            KafkaTopic::new(&output)
                .group(unique("together-reader"))
                .start(StartOffset::Earliest)
                .commit(Commit::Tracked),
        )
        .await
        .expect("subscribe the output");

    let converter = Converter {
        output: output.clone(),
        ..Converter::default()
    };
    let (seen, too_large) = (
        Arc::clone(&converter.seen),
        Arc::clone(&converter.too_large),
    );
    let source = KafkaTopic::new(&input)
        .group(&group)
        .start(StartOffset::Earliest)
        .commit(Commit::Transactional(pipeline.clone()));
    let publish = KafkaEosPublish::new(pipeline).transaction_timeout(DEADLINE);
    let dead_letter = dead.clone();
    let app = RustStream::new(AppInfo::new("too-large-together", "0.0.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(converter))
        .with_broker(
            KafkaBroker::new([url.clone()]).producer_config("linger.ms", "500"),
            |b| {
                b.include(capped.map_source(|_| source).workers(nonzero!(9)))
                    .out(Conversions, publish)
                    .dead_letter(dead_letter)
                    .max_attempts(nonzero!(1u32))
                    .build()
            },
        );

    let mut ids = Vec::new();
    let watch = async {
        read_outputs(&mut results, 9, &mut ids).await;
        await_fully_committed(&url, &group, &input, 1).await;
    };
    App::run_until(app, watch).await.expect("run");

    ids.sort_unstable();
    assert_eq!(ids, [1, 2, 3, 4, 5, 6, 7, 8, 9]);
    let refused = too_large.lock().expect("refusals mutex poisoned").len();
    assert!(refused > 1, "they were refused together: {refused}");
    let seen = seen.lock().expect("seen mutex poisoned").clone();
    for (id, headers) in seen {
        assert!(headers.iter().all(String::is_empty), "{id}: {headers:?}");
    }
    assert_eq!(end_of(&url, &dead), 0, "letters written");
    assert_eq!(log.refused_batches(), 1);
    drop(results);
    broker.shutdown().await.expect("shutdown");
}

/// Publishes each record to the partition of its own, too large the first time.
#[subscriber(KafkaTopic)]
async fn two_partitions(
    chunk: &Chunk,
    ctx: &mut Context<'_, KafkaContext, Converter>,
    Ctx(position): Ctx<Position>,
    Out(conversions): Out<impl Publisher<Options = EosOptions>, Conversions>,
) -> HandlerOutcome {
    let header = ctx.headers().get_str(RETRY_COUNT_HEADER).unwrap_or("");
    ctx.state().note(chunk.id, header);
    let output = Chunk {
        bytes: if ctx.state().next(chunk.id) == 0 {
            50_000
        } else {
            0
        },
        ..chunk.clone()
    };
    // Both publish within one linger.
    sleep(Duration::from_millis(300)).await;
    let sent = conversions
        .message(&Converted::of(&output))
        .to(ctx.state().output.as_str())
        .source(position)
        .partition(i32::from(chunk.id == 2))
        .publish()
        .await;
    if let Err(refused) = &sent {
        let refused = format!("{refused:?}");
        if refused.contains("PurgeQueue") {
            ctx.state().purged.fetch_add(1, Ordering::Relaxed);
        } else if refused.contains("MessageSizeTooLarge") {
            let mut large = ctx
                .state()
                .too_large
                .lock()
                .expect("refusals mutex poisoned");
            large.push(chunk.id);
        }
        return HandlerOutcome::retry();
    }
    HandlerOutcome::ack()
}

/// One refusal leaves a gap in each output partition of the batches it refused. The client purges
/// one publish for them, whose abort starts every partition anew, and no record pays for it.
///
/// Each partition has a produce request of its own, so the abort for the first refusal can purge
/// the other record while it is queued. That leaves one gap, and the run says nothing: another
/// one is made.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn refusals_over_two_partitions_purge_one_publish_after_them() {
    let Some(url) = live::url("KAFKA_TEST_URL") else {
        return;
    };
    for _ in 0..5 {
        let run = refuse_over_two_partitions(&url).await;
        let mut refused = run
            .too_large
            .lock()
            .expect("refusals mutex poisoned")
            .clone();
        refused.sort_unstable();
        if refused != [1, 2] {
            continue;
        }
        assert_eq!(run.purged.load(Ordering::Relaxed), 1, "one for both gaps");
        let seen = run.seen.lock().expect("seen mutex poisoned").clone();
        for (id, headers) in seen {
            assert!(headers.iter().all(String::is_empty), "{id}: {headers:?}");
        }
        return;
    }
    panic!("no run had both records refused before the abort");
}

/// Runs [`two_partitions`] over two records until both have their output, and answers what the
/// tries saw.
#[allow(clippy::future_not_send)]
async fn refuse_over_two_partitions(url: &str) -> Converter {
    let (input, output) = (unique("gap-in"), unique("gap-out"));
    let (group, pipeline) = (unique("gap-group"), unique("gap-pipeline"));
    create_topic(url, &input, 1).await;
    create_topic_with(url, &output, 2, &[("max.message.bytes", "20000")]).await;

    let broker = KafkaBroker::new([url.to_owned()])
        .connect()
        .await
        .expect("connect");
    let seeder = KafkaPublish::default().pair(&broker).await.expect("pair");
    for id in 1..=2 {
        let chunk = Chunk {
            id,
            ..Chunk::default()
        };
        seeder
            .message(&chunk)
            .to(&input)
            .publish()
            .await
            .map_err(|err| err.to_string())
            .expect("seed the input");
    }
    let mut results = broker
        .subscribe_with(
            KafkaTopic::new(&output)
                .group(unique("gap-reader"))
                .start(StartOffset::Earliest)
                .commit(Commit::Tracked),
        )
        .await
        .expect("subscribe the output");

    let converter = Converter {
        output: output.clone(),
        ..Converter::default()
    };
    let run = converter.clone();
    let source = KafkaTopic::new(&input)
        .group(&group)
        .start(StartOffset::Earliest)
        .commit(Commit::Transactional(pipeline.clone()));
    let publish = KafkaEosPublish::new(pipeline).transaction_timeout(DEADLINE);
    let app = RustStream::new(AppInfo::new("two-partitions", "0.0.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(converter))
        .with_broker(
            KafkaBroker::new([url.to_owned()]).producer_config("linger.ms", "100"),
            |b| {
                b.include(two_partitions.map_source(|_| source).workers(nonzero!(2)))
                    .out(Conversions, publish)
                    .build()
            },
        );

    let mut ids = Vec::new();
    let watch = async {
        read_outputs(&mut results, 2, &mut ids).await;
        await_fully_committed(url, &group, &input, 1).await;
    };
    App::run_until(app, watch).await.expect("run");

    drop(results);
    broker.shutdown().await.expect("shutdown");
    run
}

/// Runs the capped handler over one record whose output the topic refuses and eight it takes,
/// published together, under `max_attempts(cap)`.
#[allow(clippy::future_not_send)]
async fn refused_batch(url: &str, cap: NonZeroU32, dead_letter: bool) {
    let (input, output, dead) = (
        unique("batch-in"),
        unique("batch-out"),
        unique("batch-dead"),
    );
    let (group, pipeline) = (unique("batch-group"), unique("batch-pipeline"));
    create_topic(url, &input, 1).await;
    create_topic_with(url, &output, 1, &[("max.message.bytes", "20000")]).await;
    create_topic(url, &dead, 1).await;

    let broker = KafkaBroker::new([url.to_owned()])
        .connect()
        .await
        .expect("connect");
    let seeder = KafkaPublish::default().pair(&broker).await.expect("pair");
    for id in 1..=9 {
        let chunk = Chunk {
            id,
            // All nine publish within one linger.
            work_ms: 300,
            bytes: if id == 1 { 50_000 } else { 0 },
            ..Chunk::default()
        };
        seeder
            .message(&chunk)
            .to(&input)
            .with_headers(letter::keyed())
            .publish()
            .await
            .map_err(|err| err.to_string())
            .expect("seed the input");
    }
    let committed = async |topic: &str| {
        broker
            .subscribe_with(
                KafkaTopic::new(topic)
                    .group(unique("batch-reader"))
                    .start(StartOffset::Earliest)
                    .commit(Commit::Tracked),
            )
            .await
            .expect("subscribe")
    };
    let (mut results, mut letters) = (committed(&output).await, committed(&dead).await);

    let converter = Converter {
        output: output.clone(),
        tries: Arc::default(),
        seen: Arc::default(),
        too_large: Arc::default(),
        purged: Arc::default(),
    };
    let too_large = Arc::clone(&converter.too_large);
    let seen = Arc::clone(&converter.seen);
    let source = KafkaTopic::new(&input)
        .group(&group)
        .start(StartOffset::Earliest)
        .commit(Commit::Transactional(pipeline.clone()));
    let publish = KafkaEosPublish::new(pipeline).transaction_timeout(DEADLINE);
    let app = RustStream::new(AppInfo::new("refused-batch", "0.0.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(converter));
    let connection = KafkaBroker::new([url.to_owned()]).producer_config("linger.ms", "100");
    let handler = capped.map_source(|_| source).workers(nonzero!(9));
    let app = if dead_letter {
        let dead = dead.clone();
        app.with_broker(connection, |b| {
            b.include(handler)
                .out(Conversions, publish)
                .max_attempts(cap)
                .dead_letter(dead)
                .build()
        })
    } else {
        app.with_broker(connection, |b| {
            b.include(handler)
                .out(Conversions, publish)
                .max_attempts(cap)
                .build()
        })
    };

    let (mut ids, mut dead_ids) = (Vec::new(), Vec::new());
    let watch = async {
        read_outputs(&mut results, 8, &mut ids).await;
        if dead_letter {
            read_outputs(&mut letters, 1, &mut dead_ids).await;
        }
        await_fully_committed(url, &group, &input, 1).await;
    };
    App::run_until(app, watch).await.expect("run");

    assert_refusals(&too_large, &seen, cap, dead_letter);
    ids.sort_unstable();
    assert_eq!(ids, [2, 3, 4, 5, 6, 7, 8, 9], "dead letter {dead_letter}");
    let expected: &[u64] = if dead_letter { &[1] } else { &[] };
    assert_eq!(dead_ids, expected, "dead letter {dead_letter}");
    assert_eq!(
        end_of(url, &dead),
        i64::from(dead_letter),
        "letters written"
    );
    drop((results, letters));
    broker.shutdown().await.expect("shutdown");
}

/// No try of a publishable record saw a count: the refusals beside it were nobody's attempt.
fn assert_uncharged(seen: &Mutex<HashMap<u64, Vec<String>>>) {
    let seen = seen.lock().expect("seen mutex poisoned").clone();
    for id in 2..=9 {
        let headers = &seen[&id];
        assert!(headers.iter().all(String::is_empty), "{id}: {headers:?}");
    }
}

/// Once in company, which counts for none, and then each of the `cap` attempts alone. The handler
/// runs more often: a delivery handed out before the abort rewinds is superseded.
fn assert_refusals(
    too_large: &Mutex<Vec<u64>>,
    seen: &Mutex<HashMap<u64, Vec<String>>>,
    cap: NonZeroU32,
    dead_letter: bool,
) {
    assert_uncharged(seen);
    let large = too_large.lock().expect("refusals mutex poisoned");
    let refusals = large.iter().filter(|&&id| id == 1).count();
    drop(large);
    let expected = usize::try_from(cap.get()).expect("a small cap") + 1;
    assert_eq!(refusals, expected, "dead letter {dead_letter}");
}
