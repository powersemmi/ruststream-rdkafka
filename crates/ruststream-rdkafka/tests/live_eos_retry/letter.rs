//! A dead letter the cluster refuses, against a real cluster: it is reported once, the group's
//! position passes its record, and the worker it holds costs the consumer neither its place in the
//! group nor the records behind it, the letters of a whole batch included.

use std::fmt::{Debug, Write as _};

use rdkafka::message::{Headers as _, Message as _};
use rdkafka::producer::{FutureProducer, FutureRecord};
use ruststream::HeaderMap;
use ruststream_rdkafka::PARTITION_KEY_HEADER;
use tokio::sync::{Barrier, Notify};
use tokio::task;
use tokio::time::Instant;
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Dispatch, Event, Metadata, Subscriber as LogSubscriber};

use super::*;

/// The poll interval and the session timeout of the member whose worker is held.
const POLL: Duration = Duration::from_secs(6);

/// How long one try of the dead letter lasts before librdkafka gives it up: shorter than the poll
/// interval, as at the defaults, while three tries last longer than it. The worker waits for half
/// of the interval.
const TRY: Duration = Duration::from_secs(4);

/// What the crate logs from INFO up, each with the moment it was logged. The framework reports a
/// failed dead letter as well, quoting the error of the crate, and would be counted beside it.
#[derive(Clone, Default)]
pub(super) struct Log {
    lines: Arc<Mutex<Vec<(Instant, String)>>>,
    logged: Arc<Notify>,
}

impl Log {
    /// The lines of `level` about a dead letter. The windows the refused publishes abort are
    /// reported beside them.
    fn of(&self, level: &str) -> Vec<(Instant, String)> {
        let lines = self.lines.lock().expect("log mutex poisoned");
        lines
            .iter()
            .filter(|(_, line)| line.starts_with(level) && line.contains("dead letter"))
            .cloned()
            .collect()
    }

    /// How many warnings say a producer batch was refused.
    pub(super) fn refused_batches(&self) -> usize {
        let lines = self.lines.lock().expect("log mutex poisoned");
        lines
            .iter()
            .filter(|(_, line)| {
                line.starts_with("WARN") && line.contains("refused a producer batch")
            })
            .count()
    }

    /// Resolves once a line of `level` about a dead letter is logged.
    async fn a_line(&self, level: &str) {
        self.lines_of(level, 1).await;
    }

    /// Resolves once `count` lines of `level` about dead letters are logged.
    async fn lines_of(&self, level: &str, count: usize) {
        timeout(PROMPT, async {
            while self.of(level).len() < count {
                self.logged.notified().await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("no {level} about a dead letter"));
    }

    /// Resolves once the worker has said anything of a dead letter it could not send in time.
    async fn a_worker_done_waiting(&self) {
        timeout(PROMPT, async {
            while self.of("WARN").is_empty() && self.of("ERROR").is_empty() {
                self.logged.notified().await;
            }
        })
        .await
        .expect("the worker stops waiting for the dead letter");
    }

    /// Resolves once a dead letter is reported lost.
    async fn an_error(&self) {
        self.a_line("ERROR").await;
    }

    /// The warnings that a worker went on with a dead letter still at the client.
    fn followed(&self) -> Vec<(Instant, String)> {
        let mut warnings = self.of("WARN");
        warnings.retain(|(_, line)| line.contains("the client goes on with it"));
        warnings
    }
}

impl LogSubscriber for Log {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        metadata.target().starts_with("ruststream_rdkafka")
            && *metadata.level() <= tracing::Level::INFO
    }

    fn new_span(&self, _: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }

    fn record(&self, _: &Id, _: &Record<'_>) {}

    fn record_follows_from(&self, _: &Id, _: &Id) {}

    fn event(&self, event: &Event<'_>) {
        struct Line(String);
        impl Visit for Line {
            fn record_debug(&mut self, field: &Field, value: &dyn Debug) {
                write!(self.0, " {}={value:?}", field.name()).expect("write to a string");
            }
        }
        if !self.enabled(event.metadata()) {
            return;
        }
        let metadata = event.metadata();
        let mut line = Line(format!("{} {}", metadata.level(), metadata.target()));
        event.record(&mut line);
        let mut lines = self.lines.lock().expect("log mutex poisoned");
        lines.push((Instant::now(), line.0));
        drop(lines);
        self.logged.notify_one();
    }

    fn enter(&self, _: &Id) {}

    fn exit(&self, _: &Id) {}
}

/// Captures what this thread logs, which is all a current-thread runtime logs.
pub(super) fn capture() -> (Log, tracing::subscriber::DefaultGuard) {
    let log = Log::default();
    // A second dispatcher keeps the interest of the callsites from being cached per thread.
    let _second = Dispatch::new(log.clone());
    let guard = tracing::subscriber::set_default(log.clone());
    (log, guard)
}

/// The topics of one run.
struct Run {
    input: String,
    output: String,
    dead: String,
    group: String,
    pipeline: String,
}

impl Run {
    fn new() -> Self {
        Self {
            input: unique("lost-in"),
            output: unique("lost-out"),
            dead: unique("lost-dead"),
            group: unique("lost-group"),
            pipeline: unique("lost-pipeline"),
        }
    }

    fn converter(&self) -> Converter {
        Converter {
            output: self.output.clone(),
            tries: Arc::default(),
            seen: Arc::default(),
            too_large: Arc::default(),
            purged: Arc::default(),
        }
    }

    /// The capped converter of this run, on one worker, with a dead letter.
    fn service(&self, cluster: KafkaBroker, source: KafkaTopic, converter: Converter) -> impl App {
        let pipeline = self.pipeline.clone();
        let source = source
            .group(&self.group)
            .start(StartOffset::Earliest)
            .commit(Commit::Transactional(pipeline.clone()));
        let publish = KafkaEosPublish::new(pipeline).transaction_timeout(DEADLINE);
        let dead_letter = self.dead.clone();
        RustStream::new(AppInfo::new("lost-letter", "0.0.0"))
            .on_startup(async move |()| Ok::<_, Infallible>(converter))
            .with_broker(cluster, |b| {
                b.include(capped.map_source(|_| source))
                    .out(Conversions, publish)
                    .dead_letter(dead_letter)
                    .max_attempts(nonzero!(3u32))
                    .build()
            })
    }
}

fn chunk(id: u64, unpublishable: bool) -> Chunk {
    Chunk {
        id,
        unpublishable,
        ..Chunk::default()
    }
}

/// The dead-letter topic is not there, and the producer may not create it: the letter is refused
/// for good, so it has one try.
#[tokio::test(flavor = "current_thread")]
async fn a_letter_to_a_missing_topic_is_given_up_at_once() {
    let Some(url) = live::url("KAFKA_TEST_URL") else {
        return;
    };
    let (log, _guard) = capture();
    let run = Run::new();
    create_topic(&url, &run.input, 1).await;
    create_topic(&url, &run.output, 1).await;
    let broker = KafkaBroker::new([url.clone()])
        .connect()
        .await
        .expect("connect");
    let seeder = KafkaPublish::default().pair(&broker).await.expect("pair");
    let seed = async |chunk: Chunk| {
        seeder
            .message(&chunk)
            .to(&run.input)
            .publish()
            .await
            .map_err(|err| err.to_string())
            .expect("seed the input");
    };
    seed(chunk(1, true)).await;
    seed(chunk(2, false)).await;
    let mut results = broker
        .subscribe_with(
            KafkaTopic::new(&run.output)
                .group(unique("lost-reader"))
                .start(StartOffset::Earliest)
                .commit(Commit::Tracked),
        )
        .await
        .expect("subscribe the output");

    let cluster = KafkaBroker::new([url.clone()])
        .producer_config("allow.auto.create.topics", "false")
        // The first refusal of a topic the producer has not seen waits this long.
        .producer_config("topic.metadata.propagation.max.ms", "2000");
    let app = run.service(cluster, KafkaTopic::new(&run.input), run.converter());

    let mut ids = Vec::new();
    let watch = async {
        read_outputs(&mut results, 1, &mut ids).await;
        log.an_error().await;
        seed(chunk(3, false)).await;
        read_outputs(&mut results, 2, &mut ids).await;
    };
    App::run_until(app, watch).await.expect("run");

    assert_eq!(ids, [2, 3], "the committed outputs");
    assert_fully_committed(&url, &run.group, &run.input, 1);
    assert_eq!(end_of(&url, &run.input), 3, "no copy on the input");
    let errors = log.of("ERROR");
    assert_eq!(errors.len(), 1, "{errors:?}");
    let error = &errors[0].1;
    assert!(
        error.contains("its record is lost") && error.contains("tries=1"),
        "{error}"
    );
    assert!(error.contains(&run.dead), "{error}");
    drop(results);
    broker.shutdown().await.expect("shutdown");
}

/// The member ids of `group`.
async fn members(url: &str, group: &str) -> Vec<String> {
    let (url, group) = (url.to_owned(), group.to_owned());
    task::spawn_blocking(move || {
        let probe: BaseConsumer = ClientConfig::new()
            .set("bootstrap.servers", &url)
            .create()
            .expect("probe");
        let list = probe
            .fetch_group_list(Some(&group), Duration::from_secs(10))
            .expect("group list");
        list.groups().first().map_or_else(Vec::new, |found| {
            found
                .members()
                .iter()
                .map(|member| member.id().to_owned())
                .collect()
        })
    })
    .await
    .expect("probe task")
}

/// A producer that waits for the missing dead-letter topic to appear for longer than a try lasts,
/// so no try is answered while the worker can wait for it, and three of them would hold the
/// worker past the poll interval.
fn unanswering(url: &str) -> KafkaBroker {
    KafkaBroker::new([url.to_owned()])
        .producer_config("allow.auto.create.topics", "false")
        .producer_config("topic.metadata.propagation.max.ms", "60000")
        .producer_config("message.timeout.ms", TRY.as_millis().to_string())
}

/// The input of a member that is put out of its group when it goes unpolled for [`POLL`].
fn impatient(input: &str) -> KafkaTopic {
    let poll = POLL.as_millis().to_string();
    KafkaTopic::new(input)
        .config("max.poll.interval.ms", poll.clone())
        .config("session.timeout.ms", poll)
        .config("heartbeat.interval.ms", "500")
}

/// The one worker stops waiting for the letter at half of the poll interval, so its consumer keeps
/// its place in the group and goes on.
#[tokio::test(flavor = "current_thread")]
async fn a_worker_held_past_the_poll_interval_keeps_its_member() {
    let Some(url) = live::url("KAFKA_TEST_URL") else {
        return;
    };
    let (log, _guard) = capture();
    let run = Run::new();
    create_topic(&url, &run.input, 1).await;
    create_topic(&url, &run.output, 1).await;

    let broker = KafkaBroker::new([url.clone()])
        .connect()
        .await
        .expect("connect");
    let seeder = KafkaPublish::default().pair(&broker).await.expect("pair");
    let seed = async |chunk: Chunk| {
        seeder
            .message(&chunk)
            .to(&run.input)
            .publish()
            .await
            .map_err(|err| err.to_string())
            .expect("seed the input");
    };
    seed(chunk(1, false)).await;
    let mut results = broker
        .subscribe_with(
            KafkaTopic::new(&run.output)
                .group(unique("lost-reader"))
                .start(StartOffset::Earliest)
                .commit(Commit::Tracked),
        )
        .await
        .expect("subscribe the output");

    let converter = run.converter();
    let delivered = Arc::clone(&converter.seen);
    let app = run.service(unanswering(&url), impatient(&run.input), converter);

    let mut ids = Vec::new();
    let mut memberships = Vec::new();
    let mut refused_at = Instant::now();
    let watch = async {
        read_outputs(&mut results, 1, &mut ids).await;
        memberships.push(members(&url, &run.group).await);
        refused_at = Instant::now();
        seed(chunk(2, true)).await;
        log.a_line("WARN").await;
        memberships.push(members(&url, &run.group).await);
        seed(chunk(3, false)).await;
        read_outputs(&mut results, 2, &mut ids).await;
        memberships.push(members(&url, &run.group).await);
        // The try the worker left behind, given up by the client.
        log.an_error().await;
    };
    App::run_until(app, watch).await.expect("run");

    assert_eq!(memberships[0].len(), 1, "one member: {memberships:?}");
    assert!(
        memberships.iter().all(|members| *members == memberships[0]),
        "the member was put out of its group and joined again: {memberships:?}"
    );
    assert_eq!(ids, [1, 3], "the committed outputs");
    assert_fully_committed(&url, &run.group, &run.input, 1);
    assert_eq!(end_of(&url, &run.input), 3, "no copy on the input");
    // Its three attempts, and none after its dead letter is given up.
    let attempts = delivered.lock().expect("seen mutex poisoned")[&2].len();
    assert_eq!(attempts, 3, "the bad record is not delivered again");
    let (warnings, errors) = (log.of("WARN"), log.of("ERROR"));
    assert_eq!(
        (warnings.len(), errors.len()),
        (1, 1),
        "{warnings:?} {errors:?}"
    );
    assert_eq!(log.followed().len(), 1, "{warnings:?}");
    assert!(warnings[0].1.contains("tries=1"), "{warnings:?}");
    assert!(errors[0].1.contains("its record is lost"), "{errors:?}");
    let held = warnings[0].0 - refused_at;
    assert!(
        held >= POLL / 2 && held < POLL,
        "the worker was held for {held:?}"
    );
    drop(results);
    broker.shutdown().await.expect("shutdown");
}

/// What the batch handler of a run reads and writes.
#[derive(Clone)]
struct Refusing {
    output: String,
    /// The size of each batch the handler was given.
    batches: Arc<Mutex<Vec<usize>>>,
    entered: Arc<Notify>,
}

/// Retries a batch that holds an unpublishable record, which at a cap of one sends every record of
/// it to a dead letter of its own, and converts any other.
#[subscriber(KafkaTopic)]
async fn refuse_marked(
    chunks: &[Chunk],
    ctx: &mut Context<'_, KafkaBatchContext, Refusing>,
    Out(conversions): Out<impl Publisher<Options = EosOptions>, Conversions>,
) -> HandlerOutcome {
    let state = ctx.state();
    state
        .batches
        .lock()
        .expect("batch mutex poisoned")
        .push(chunks.len());
    state.entered.notify_one();
    if chunks.iter().any(|chunk| chunk.unpublishable) {
        return HandlerOutcome::retry();
    }
    let position = ctx.context(Position);
    for chunk in chunks {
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
    HandlerOutcome::ack()
}

/// The letters of one batch share the wait: three of them, each longer than it on its own, hold
/// the worker no longer than one.
#[tokio::test(flavor = "current_thread")]
async fn the_letters_of_a_batch_share_the_wait() {
    let Some(url) = live::url("KAFKA_TEST_URL") else {
        return;
    };
    let (log, _guard) = capture();
    let run = Run::new();
    create_topic(&url, &run.input, 1).await;
    create_topic(&url, &run.output, 1).await;

    let broker = KafkaBroker::new([url.clone()])
        .connect()
        .await
        .expect("connect");
    let seeder = KafkaPublish::default().pair(&broker).await.expect("pair");
    let seed = async |chunk: Chunk| {
        seeder
            .message(&chunk)
            .to(&run.input)
            .publish()
            .await
            .map_err(|err| err.to_string())
            .expect("seed the input");
    };
    // Seeded ahead of the service, so the three are one batch.
    for id in 1..=3 {
        seed(chunk(id, true)).await;
    }
    let mut results = broker
        .subscribe_with(
            KafkaTopic::new(&run.output)
                .group(unique("lost-reader"))
                .start(StartOffset::Earliest)
                .commit(Commit::Tracked),
        )
        .await
        .expect("subscribe the output");

    let state = Refusing {
        output: run.output.clone(),
        batches: Arc::default(),
        entered: Arc::default(),
    };
    let (batches, entered) = (Arc::clone(&state.batches), Arc::clone(&state.entered));
    let source = impatient(&run.input)
        .group(&run.group)
        .start(StartOffset::Earliest)
        .commit(Commit::Transactional(run.pipeline.clone()));
    let publish = KafkaEosPublish::new(run.pipeline.clone()).transaction_timeout(DEADLINE);
    let app = RustStream::new(AppInfo::new("lost-letters", "0.0.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(state))
        .with_broker(unanswering(&url), |b| {
            b.include(refuse_marked.batch(nonzero!(8)).map_source(|_| source))
                .out(Conversions, publish)
                .dead_letter(run.dead.clone())
                .max_attempts(nonzero!(1u32))
                .build()
        });

    let mut ids = Vec::new();
    let mut memberships = Vec::new();
    let watch = async {
        timeout(PROMPT, entered.notified())
            .await
            .expect("the batch is handled");
        memberships.push(members(&url, &run.group).await);
        log.a_line("WARN").await;
        seed(chunk(4, false)).await;
        read_outputs(&mut results, 1, &mut ids).await;
        memberships.push(members(&url, &run.group).await);
        log.lines_of("ERROR", 3).await;
    };
    App::run_until(app, watch).await.expect("run");

    let batches = batches.lock().expect("batch mutex poisoned").clone();
    assert_eq!(batches, [3, 1], "the batches handled");
    assert_eq!(memberships[0].len(), 1, "one member: {memberships:?}");
    assert_eq!(
        memberships[0], memberships[1],
        "the member was put out of its group"
    );
    assert_eq!(ids, [4], "the committed outputs");
    assert_fully_committed(&url, &run.group, &run.input, 1);
    assert_eq!(end_of(&url, &run.input), 4, "no copy on the input");
    let (warnings, errors) = (log.followed(), log.of("ERROR"));
    assert_eq!(
        (warnings.len(), errors.len()),
        (3, 3),
        "{warnings:?} {errors:?}"
    );
    for (_, error) in &errors {
        assert!(error.contains("its record is lost"), "{error}");
    }
    let apart = warnings[2].0 - warnings[0].0;
    assert!(apart < TRY / 4, "the later letters waited for {apart:?}");
    drop(results);
    broker.shutdown().await.expect("shutdown");
}

/// A producer whose try for the missing dead-letter topic outlives the test, so the letter is still
/// with the client whenever the worker has stopped waiting for it.
fn holding(url: &str) -> KafkaBroker {
    unanswering(url).producer_config("message.timeout.ms", "40000")
}

/// The dead-letter topic appears after the worker stopped waiting: the client delivers the letter,
/// and that is what is reported, with no loss.
#[tokio::test(flavor = "current_thread")]
async fn a_letter_that_arrives_after_the_bound_is_reported_as_arrived() {
    let Some(url) = live::url("KAFKA_TEST_URL") else {
        return;
    };
    let (log, _guard) = capture();
    let run = Run::new();
    create_topic(&url, &run.input, 1).await;
    create_topic(&url, &run.output, 1).await;
    let broker = KafkaBroker::new([url.clone()])
        .connect()
        .await
        .expect("connect");
    let seeder = KafkaPublish::default().pair(&broker).await.expect("pair");
    let app = run.service(holding(&url), impatient(&run.input), run.converter());

    let watch = async {
        seeder
            .message(&chunk(1, true))
            .to(&run.input)
            .publish()
            .await
            .map_err(|err| err.to_string())
            .expect("seed the input");
        log.a_worker_done_waiting().await;
        create_topic(&url, &run.dead, 1).await;
        log.a_line("INFO").await;
        await_fully_committed(&url, &run.group, &run.input, 1).await;
    };
    App::run_until(app, watch).await.expect("run");

    assert_eq!(end_of(&url, &run.dead), 1, "the letter");
    let (info, errors) = (log.of("INFO"), log.of("ERROR"));
    assert_eq!((info.len(), errors.len()), (1, 0), "{info:?} {errors:?}");
    let arrived = &info[0].1;
    assert!(
        arrived.contains("has arrived")
            && arrived.contains(&run.input)
            && arrived.contains(&run.dead),
        "{arrived}"
    );
    broker.shutdown().await.expect("shutdown");
}

/// A service that stops while the client still tries to send a letter says that the record did not
/// make it.
#[tokio::test(flavor = "current_thread")]
async fn a_shutdown_reports_a_letter_the_client_still_has() {
    let Some(url) = live::url("KAFKA_TEST_URL") else {
        return;
    };
    let (log, _guard) = capture();
    let run = Run::new();
    create_topic(&url, &run.input, 1).await;
    create_topic(&url, &run.output, 1).await;
    let broker = KafkaBroker::new([url.clone()])
        .connect()
        .await
        .expect("connect");
    let seeder = KafkaPublish::default().pair(&broker).await.expect("pair");
    let cluster = holding(&url).flush_timeout(Duration::from_secs(1));
    let app = run.service(cluster, impatient(&run.input), run.converter());

    let watch = async {
        seeder
            .message(&chunk(1, true))
            .to(&run.input)
            .publish()
            .await
            .map_err(|err| err.to_string())
            .expect("seed the input");
        log.a_worker_done_waiting().await;
    };
    // The flush cannot send the letter, which shutdown reports as it did before.
    let stopped = App::run_until(app, watch).await;
    eprintln!("stopped with {stopped:?}");

    let errors = log.of("ERROR");
    assert_eq!(errors.len(), 1, "{errors:?}");
    let error = &errors[0].1;
    assert!(
        error.contains("the service stopped before the cluster took")
            && error.contains(&run.input)
            && error.contains("offset=0")
            && error.contains(&run.dead),
        "{error}"
    );
    broker.shutdown().await.expect("shutdown");
}

/// The headers that give a seeded record a key.
pub(super) fn keyed() -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert(PARTITION_KEY_HEADER, "tenant-1");
    headers
}

/// A record as Kafka holds it: its key, its payload and its headers.
type Held = (
    Option<Vec<u8>>,
    Option<Vec<u8>>,
    Vec<(String, Option<Vec<u8>>)>,
);

/// The record at `offset` of the single partition of `topic`.
fn record_at(url: &str, topic: &str, offset: i64) -> Held {
    let probe: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", url)
        .set("group.id", unique("letter-probe"))
        .set("enable.auto.commit", "false")
        .create()
        .expect("probe consumer");
    let mut from = TopicPartitionList::new();
    from.add_partition_offset(topic, 0, Offset::Offset(offset))
        .expect("offset");
    probe.assign(&from).expect("assign");
    let record = probe
        .poll(PROMPT)
        .expect("the record is there")
        .expect("the record is readable");
    let headers = record.headers().map_or_else(Vec::new, |headers| {
        headers
            .iter()
            .map(|header| (header.key.to_owned(), header.value.map(<[u8]>::to_vec)))
            .collect()
    });
    (
        record.key().map(<[u8]>::to_vec),
        record.payload().map(<[u8]>::to_vec),
        headers,
    )
}

/// The one letter in `dead` has the key, the payload and the headers of the input record at
/// `offset`, and the retry count besides.
pub(super) fn assert_letter_carries_its_record(url: &str, input: &str, offset: i64, dead: &str) {
    let (key, payload, headers) = record_at(url, input, offset);
    let (letter_key, letter_payload, mut letter_headers) = record_at(url, dead, 0);
    assert!(key.is_some(), "the seeded record has a key");
    assert_eq!(letter_key, key, "the letter's key");
    assert_eq!(letter_payload, payload, "the letter's payload");
    let count = letter_headers
        .iter()
        .position(|(name, _)| name == RETRY_COUNT_HEADER);
    letter_headers.remove(count.expect("the letter says how often its record ran"));
    assert_eq!(letter_headers, headers, "the letter's headers");
}

/// Writes `chunks` to `topic` in order, each under its id as the key, except `keyless`. The record
/// of `large` carries 30 kB its handler does not read.
async fn seed_keyed(url: &str, topic: &str, chunks: &[Chunk], keyless: u64, large: u64) {
    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", url)
        .create()
        .expect("seeder");
    for chunk in chunks {
        let mut value = serde_json::to_value(chunk).expect("a chunk encodes");
        if chunk.id == large {
            value["pad"] = "x".repeat(30_000).into();
        }
        let payload = serde_json::to_vec(&value).expect("a chunk encodes");
        let key = chunk.id.to_string();
        let mut record = FutureRecord::<str, [u8]>::to(topic).payload(payload.as_slice());
        if chunk.id != keyless {
            record = record.key(key.as_str());
        }
        producer
            .send(record, Duration::from_secs(10))
            .await
            .expect("seed the input");
    }
}

/// The broker at `url`, its producer set up by `settings` on top of the defaults.
fn with_producer(url: &str, settings: &[(&str, &str)]) -> KafkaBroker {
    settings.iter().fold(
        KafkaBroker::new([url.to_owned()]),
        |broker, (key, value)| broker.producer_config(*key, *value),
    )
}

/// Nine workers give their records up at once, and the dead-letter topic refuses one letter of
/// the nine for what it is: the other eight arrive, and only its record is lost.
// The tests run on a current-thread runtime, so the future never crosses a thread.
#[allow(clippy::future_not_send)]
async fn give_up_nine(
    url: String,
    setting: (&str, &str),
    producer: &[(&str, &str)],
    keyless: u64,
    large: u64,
) {
    let (log, _guard) = capture();
    let run = Run::new();
    create_topic(&url, &run.input, 1).await;
    create_topic(&url, &run.output, 1).await;
    create_topic_with(&url, &run.dead, 1, &[setting]).await;
    let chunks: Vec<_> = (1..=9)
        .map(|id| Chunk {
            id,
            fails_before_publish: 1,
            ..Chunk::default()
        })
        .collect();
    seed_keyed(&url, &run.input, &chunks, keyless, large).await;

    let converter = run.converter();
    let source = KafkaTopic::new(&run.input)
        .group(&run.group)
        .start(StartOffset::Earliest)
        .commit(Commit::Transactional(run.pipeline.clone()));
    let publish = KafkaEosPublish::new(run.pipeline.clone()).transaction_timeout(DEADLINE);
    let app = RustStream::new(AppInfo::new("kept-neighbours", "0.0.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(converter))
        .with_broker(with_producer(&url, producer), |b| {
            b.include(capped.map_source(|_| source).workers(nonzero!(9)))
                .out(Conversions, publish)
                .dead_letter(run.dead.clone())
                .max_attempts(nonzero!(1u32))
                .build()
        });

    let watch = async {
        log.a_line("ERROR").await;
        await_fully_committed(&url, &run.group, &run.input, 1).await;
    };
    App::run_until(app, watch).await.expect("run");

    assert_eq!(end_of(&url, &run.dead), 8, "the letters that arrived");
    let errors = log.of("ERROR");
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert!(
        errors[0].1.contains("its record is lost") && errors[0].1.contains("tries=3"),
        "{errors:?}"
    );
}

/// A compacted topic refuses a record with no key.
#[tokio::test(flavor = "current_thread")]
async fn a_bad_letter_does_not_take_its_neighbours_with_it() {
    let Some(url) = live::url("KAFKA_TEST_URL") else {
        return;
    };
    give_up_nine(url, ("cleanup.policy", "compact"), &[], 5, 0).await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_large_letter_does_not_take_its_neighbours_with_it() {
    let Some(url) = live::url("KAFKA_TEST_URL") else {
        return;
    };
    give_up_nine(url, ("max.message.bytes", "20000"), &[], 0, 5).await;
}

/// An idempotent producer numbers its batches, and a refused one leaves a gap the next have to
/// get over.
#[tokio::test(flavor = "current_thread")]
async fn a_bad_letter_of_an_idempotent_producer_does_not_take_its_neighbours_with_it() {
    let Some(url) = live::url("KAFKA_TEST_URL") else {
        return;
    };
    let idempotent = [("enable.idempotence", "true")];
    give_up_nine(url, ("cleanup.policy", "compact"), &idempotent, 5, 0).await;
}

/// Gives a record up once `ctx` has as many workers holding one as it waits for, so that their
/// letters leave at once.
#[subscriber(KafkaTopic)]
async fn gives_up_together(
    _chunk: &Chunk,
    ctx: &mut Context<'_, KafkaContext, Arc<Barrier>>,
    Out(_conversions): Out<impl Publisher<Options = EosOptions>, Conversions>,
) -> HandlerOutcome {
    ctx.state().wait().await;
    HandlerOutcome::retry()
}

/// Two subscriptions send their letters to one dead-letter topic, and the topic refuses one of
/// the first: each letter of the second arrives beside it.
#[tokio::test(flavor = "current_thread")]
async fn a_bad_letter_of_another_subscription_takes_none_of_these_with_it() {
    let Some(url) = live::url("KAFKA_TEST_URL") else {
        return;
    };
    let (log, _guard) = capture();
    let bad = Run::new();
    let good = Run::new();
    for run in [&bad, &good] {
        create_topic(&url, &run.input, 1).await;
        create_topic(&url, &run.output, 1).await;
    }
    create_topic_with(&url, &bad.dead, 1, &[("cleanup.policy", "compact")]).await;
    let chunk = |id| Chunk {
        id,
        ..Chunk::default()
    };
    seed_keyed(&url, &bad.input, &[chunk(1)], 1, 0).await;
    let others: Vec<_> = (2..=9).map(chunk).collect();
    seed_keyed(&url, &good.input, &others, 0, 0).await;

    let source = |run: &Run| {
        KafkaTopic::new(&run.input)
            .group(&run.group)
            .start(StartOffset::Earliest)
            .commit(Commit::Transactional(run.pipeline.clone()))
    };
    let publish =
        |run: &Run| KafkaEosPublish::new(run.pipeline.clone()).transaction_timeout(DEADLINE);
    let together = Arc::new(Barrier::new(9));
    let (first, second) = (source(&bad), source(&good));
    let (first_publish, second_publish) = (publish(&bad), publish(&good));
    let app = RustStream::new(AppInfo::new("kept-neighbours", "0.0.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(together))
        .with_broker(KafkaBroker::new([url.clone()]), |b| {
            b.include(gives_up_together.map_source(|_| first))
                .out(Conversions, first_publish)
                .dead_letter(bad.dead.clone())
                .max_attempts(nonzero!(1u32))
                .include(
                    gives_up_together
                        .map_source(|_| second)
                        .workers(nonzero!(8)),
                )
                .out(Conversions, second_publish)
                .dead_letter(bad.dead.clone())
                .max_attempts(nonzero!(1u32))
                .build()
        });

    let watch = async {
        log.a_line("ERROR").await;
        await_fully_committed(&url, &bad.group, &bad.input, 1).await;
        await_fully_committed(&url, &good.group, &good.input, 1).await;
    };
    App::run_until(app, watch).await.expect("run");

    assert_eq!(end_of(&url, &bad.dead), 8, "the letters that arrived");
    let errors = log.of("ERROR");
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert!(
        errors[0].1.contains("its record is lost") && errors[0].1.contains(&bad.input),
        "{errors:?}"
    );
}
