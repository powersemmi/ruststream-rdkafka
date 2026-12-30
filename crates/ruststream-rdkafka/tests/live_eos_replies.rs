//! Replies into an exactly-once pipeline, mount by mount: every input has its result in the
//! committed output, or comes back, and no offset is committed past an input without a result.
//! The mounts are shared with the in-process tests in `harness_transactions`.
//!
//! Each mount runs, stops, and runs again alone under the same groups and ids. An input is lost
//! when its offset is committed, the restart does not deliver it, and it has no result.
//!
//! ```text
//! just brokers-up
//! KAFKA_TEST_URL=127.0.0.1:9092 cargo test --test suite live_eos_replies:: -- --test-threads=1
//! ```

use std::fmt::{Debug, Write as _};
use std::future::{Future, ready};
use std::process;
use std::sync::{Arc, LazyLock, Mutex, OnceLock};
use std::thread;
use std::time::Duration;

use futures::StreamExt;
use rdkafka::consumer::{BaseConsumer, Consumer as _};
use rdkafka::{ClientConfig, Offset, TopicPartitionList};
use ruststream::diagnostics::TracingLogger;
use ruststream::runtime::{
    App, AppInfo, BatchPublishTransform, Context, Ctx, Handle, HandlerOutcome, OutEntry,
    Outgoing as OutgoingReply, Outs, PublishContext, PublishExt as _, RustStream,
    SubscriberSettings as _, for_batch, subscriber,
};
use ruststream::schemars::JsonSchema;
use ruststream::{
    Broker, ConnectedBroker, IncomingMessage, OutSlot, Outgoing, PublishPolicy, Publisher, Settle,
    Subscriber, nonzero, subscriber,
};
use ruststream_rdkafka::context::keys::{BatchPosition, Position};
use ruststream_rdkafka::context::{KafkaBatchContext, KafkaContext};
use ruststream_rdkafka::{
    Commit, EosOptions, EosPublishSteps as _, EosReplies, KafkaBroker, KafkaEosPublish,
    KafkaPublish, KafkaPublishSteps as _, KafkaTopic, StartOffset,
};
use serde::{Deserialize, Serialize};
use tokio::sync::watch;
use tokio::task;
use tokio::time::{sleep, timeout};
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Level, Metadata, Subscriber as TracingSubscriber};

use crate::live::{self, create_topic};
use crate::live_eos_commit::unique;
use crate::live_eos_retry::await_fully_committed;

/// The inputs of every mount.
pub(crate) const INPUTS: [u64; 4] = [1, 2, 3, 4];

/// The input of the neighbour, a correctly mounted handler of the same pipeline.
const NEIGHBOUR: u64 = 100;

const PROMPT: Duration = Duration::from_secs(30);

/// How long a run is watched once what it is waited for has happened: its offsets are committed,
/// or the crate logged why they are not. Absence has no fact to wait for, so this is what a run is
/// given to show a second error, a redelivery or a late result of a neighbour; one that takes
/// longer than this would be missed.
const QUIET: Duration = Duration::from_secs(2);

/// How long a restart with nothing left to deliver is watched once its consumer has its
/// partitions. A redelivery follows them within a second (0.99 s at most in 24 restarts against
/// one broker, half of them beside a load); one that takes more than five times that would be
/// missed.
const RESUMED: Duration = Duration::from_secs(5);

/// Past the default transaction time, which ends a window that cannot commit.
const STALLED: Duration = Duration::from_secs(150);

const INTERVAL: Duration = Duration::from_millis(100);

#[derive(Debug, Serialize, Deserialize, Outgoing, JsonSchema)]
#[schemars(crate = "ruststream::schemars")]
pub(crate) struct Input {
    pub(crate) id: u64,
}

#[derive(Debug, Serialize, Deserialize, Outgoing, JsonSchema)]
#[schemars(crate = "ruststream::schemars")]
pub(crate) struct Output {
    pub(crate) ids: Vec<u64>,
    #[serde(default)]
    pad: String,
}

fn output(ids: Vec<u64>) -> Output {
    Output {
        ids,
        pad: String::new(),
    }
}

/// The ids of every call of the handler under test.
pub(crate) type Calls = Arc<Mutex<Vec<Vec<u64>>>>;

fn record(calls: &Calls, ids: Vec<u64>) -> usize {
    let mut calls = calls.lock().expect("calls mutex poisoned");
    calls.push(ids);
    calls.len()
}

/// What a batch body returns. The core takes one reply per element or one outcome per element.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Replies {
    PerInput,
    /// Outcomes alone, so the batch publishes nothing.
    Nothing,
    /// On the first try the last reply is larger than the producer accepts.
    TooLargeOnce,
}

impl Replies {
    fn to(self, ids: &[u64], call: usize) -> Result<Vec<Output>, Vec<HandlerOutcome>> {
        let mut replies: Vec<Output> = ids.iter().map(|&id| output(vec![id])).collect();
        match self {
            Self::PerInput => {}
            Self::Nothing => return Err(ids.iter().map(|_| HandlerOutcome::ack()).collect()),
            Self::TooLargeOnce => {
                if call == 1
                    && let Some(last) = replies.last_mut()
                {
                    last.pad = "x".repeat(2_000_000);
                }
            }
        }
        Ok(replies)
    }
}

/// A batch body that names no context.
struct Batched(Replies, Calls);

impl Handle<[Input], Vec<Output>> for Batched {
    fn handle(
        &self,
        inputs: &[Input],
        _outs: &(),
        _ctx: &mut Context<'_>,
    ) -> impl Future<Output = Result<Vec<Output>, Vec<HandlerOutcome>>> {
        let ids: Vec<u64> = inputs.iter().map(|input| input.id).collect();
        let call = record(&self.1, ids.clone());
        ready(self.0.to(&ids, call))
    }
}

/// A batch body that names the batch's context.
struct Positioned(Replies, Calls);

impl Handle<[Input], Vec<Output>, (), KafkaBatchContext> for Positioned {
    fn handle(
        &self,
        inputs: &[Input],
        _outs: &(),
        _ctx: &mut Context<'_, KafkaBatchContext>,
    ) -> impl Future<Output = Result<Vec<Output>, Vec<HandlerOutcome>>> {
        let ids: Vec<u64> = inputs.iter().map(|input| input.id).collect();
        let call = record(&self.1, ids.clone());
        ready(self.0.to(&ids, call))
    }
}

struct Single(Calls);

impl Handle<Input, Output> for Single {
    fn handle(
        &self,
        input: &Input,
        _outs: &(),
        _ctx: &mut Context<'_>,
    ) -> impl Future<Output = Result<Output, HandlerOutcome>> {
        record(&self.0, vec![input.id]);
        ready(Ok(output(vec![input.id])))
    }
}

#[derive(OutSlot)]
#[publishes(Output)]
struct Results;

/// A body that publishes its result through a slot, naming the delivery as its source.
struct Slotted {
    output: String,
    retries_on_failure: bool,
    calls: Calls,
}

impl<Entry> Handle<Input, (), Outs<(Entry,)>, KafkaContext> for Slotted
where
    Entry: OutEntry<Results, Wire: Publisher<Options = EosOptions>>,
{
    async fn handle(
        &self,
        input: &Input,
        outs: &Outs<(Entry,)>,
        ctx: &mut Context<'_, KafkaContext>,
    ) -> Result<(), HandlerOutcome> {
        record(&self.calls, vec![input.id]);
        let sent = outs
            .get(Results)
            .message(&output(vec![input.id]))
            .to(self.output.as_str())
            .source(ctx.context(Position))
            .publish()
            .await;
        if sent.is_err() && self.retries_on_failure {
            return Err(HandlerOutcome::retry());
        }
        Ok(())
    }
}

/// The transform a service can write today to name a batch's position on its replies.
struct NamePosition;

impl BatchPublishTransform<KafkaBatchContext, EosOptions> for NamePosition {
    fn apply(
        &self,
        _out: &mut OutgoingReply<'_>,
        options: &mut Option<EosOptions>,
        cx: &PublishContext<'_, KafkaBatchContext>,
    ) {
        *options = Some(
            options
                .take()
                .unwrap_or_default()
                .source(cx.context(Position)),
        );
    }
}

#[derive(Debug, Clone, Copy)]
pub(crate) enum Mount {
    /// a, g: a batch reply through `.batch_transform(EosReplies)`.
    BatchEosReplies(Replies),
    /// A batch reply through `for_batch(EosReplies)`, which names no source.
    BatchForEach,
    /// b: a batch reply with no transform.
    BatchBare,
    /// c: a single reply with no transform.
    SingleBare,
    /// d: a subscription that commits by itself.
    NotTransactional,
    /// d: the same, answering a batch.
    NotTransactionalBatch,
    /// e: a subscription of another pipeline id.
    OtherPipeline,
    /// A batch reply through a transform of the service's own.
    BatchNamed(Replies),
    /// h: a slot of another pipeline id than the subscription's; retries a failed publish.
    SlotRetries,
    /// h2: the same, acking whatever the publish said.
    SlotAcks,
}

impl Mount {
    /// Whether the results go into another pipeline than the one the subscription commits by.
    fn is_foreign(self) -> bool {
        matches!(
            self,
            Self::OtherPipeline | Self::SlotRetries | Self::SlotAcks
        )
    }
}

#[derive(Debug, Clone, Default)]
pub(crate) struct Names {
    pub(crate) input: String,
    pub(crate) output: String,
    pub(crate) group: String,
    pub(crate) pipeline: String,
    pub(crate) neighbour_input: String,
    pub(crate) neighbour_output: String,
}

impl Names {
    pub(crate) fn new() -> Self {
        Self {
            input: unique("replies-in"),
            output: unique("replies-out"),
            group: unique("replies-group"),
            pipeline: unique("replies-pipeline"),
            neighbour_input: unique("replies-neighbour-in"),
            neighbour_output: unique("replies-neighbour-out"),
        }
    }

    /// The other pipeline id, the subscription's in the mounts where the two differ.
    fn other_pipeline(&self) -> String {
        format!("{}-other", self.pipeline)
    }
}

/// The mount under test, alone or beside a neighbour of the pipeline `neighbour_of`, which opens
/// a window only when something is published to the neighbour's topic.
// One match arm per mount, read as the table of the mounts.
#[allow(clippy::too_many_lines)]
pub(crate) fn app(
    broker: KafkaBroker,
    mount: Mount,
    names: &Names,
    calls: Calls,
    neighbour_of: Option<String>,
) -> RustStream {
    let subscription = |topic: &str, group: String, commit: Commit| {
        KafkaTopic::new(topic)
            .group(group)
            .start(StartOffset::Earliest)
            .commit(commit)
    };
    let source = subscription(
        &names.input,
        names.group.clone(),
        match mount {
            Mount::NotTransactional | Mount::NotTransactionalBatch => Commit::Tracked,
            _ if mount.is_foreign() => Commit::Transactional(names.other_pipeline()),
            _ => Commit::Transactional(names.pipeline.clone()),
        },
    );
    let pipeline = |id: &str| KafkaEosPublish::new(id.to_owned()).commit_interval(INTERVAL);
    let policy = pipeline(&names.pipeline);
    let neighbour = neighbour_of.map(|id| {
        let beside = subscription(
            &names.neighbour_input,
            format!("{}-neighbour", names.group),
            Commit::Transactional(id.clone()),
        );
        let handler = subscriber(names.neighbour_input.clone(), Single(Calls::default()))
            .map_source(|_| beside)
            .reply()
            .to(names.neighbour_output.clone())
            .build();
        (handler, pipeline(&id))
    });
    let name = names.input.clone();
    let reply_to = names.output.clone();
    let app = RustStream::new(AppInfo::new("replies", "0.0.0")).logger(TracingLogger);
    macro_rules! mounted {
        ($def:expr, |$chain:ident| $steps:expr) => {
            match neighbour {
                Some((neighbour, beside)) => app.with_broker(broker, |b| {
                    let $chain = b
                        .include(neighbour)
                        .out_reply(beside)
                        .transform(EosReplies)
                        .build()
                        .include($def);
                    $steps.build()
                }),
                None => app.with_broker(broker, |b| {
                    let $chain = b.include($def);
                    $steps.build()
                }),
            }
        };
    }
    macro_rules! batch {
        ($handler:expr) => {
            subscriber(name, $handler)
                .map_source(|_| source)
                .reply()
                .to(reply_to)
                .batch(nonzero!(16))
                .build()
        };
    }
    macro_rules! single {
        () => {
            subscriber(name, Single(calls))
                .map_source(|_| source)
                .reply()
                .to(reply_to)
                .build()
        };
    }
    macro_rules! slot {
        ($retries_on_failure:expr) => {
            subscriber(
                name,
                Slotted {
                    output: reply_to,
                    retries_on_failure: $retries_on_failure,
                    calls,
                },
            )
            .map_source(|_| source)
            .build()
        };
    }
    match mount {
        Mount::BatchEosReplies(replies) => mounted!(batch!(Positioned(replies, calls)), |chain| {
            chain.out_reply(policy).batch_transform(EosReplies)
        }),
        Mount::NotTransactionalBatch => {
            mounted!(batch!(Positioned(Replies::PerInput, calls)), |chain| chain
                .out_reply(policy)
                .batch_transform(EosReplies))
        }
        Mount::BatchForEach => mounted!(batch!(Batched(Replies::PerInput, calls)), |chain| {
            chain
                .out_reply(policy)
                .batch_transform(for_batch(EosReplies))
        }),
        Mount::BatchBare => mounted!(batch!(Batched(Replies::PerInput, calls)), |chain| {
            chain.out_reply(policy)
        }),
        Mount::SingleBare => mounted!(single!(), |chain| chain.out_reply(policy)),
        Mount::NotTransactional | Mount::OtherPipeline => {
            mounted!(single!(), |chain| chain
                .out_reply(policy)
                .transform(EosReplies))
        }
        Mount::BatchNamed(replies) => mounted!(batch!(Positioned(replies, calls)), |chain| {
            chain.out_reply(policy).batch_transform(NamePosition)
        }),
        Mount::SlotRetries => mounted!(slot!(true), |chain| chain.out(Results, policy)),
        Mount::SlotAcks => mounted!(slot!(false), |chain| chain.out(Results, policy)),
    }
}

/// Every warning and error, with its fields.
#[derive(Debug, Clone, Default)]
pub(crate) struct Warnings(pub(crate) Arc<Mutex<Vec<String>>>);

impl TracingSubscriber for Warnings {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        let level = *metadata.level();
        level <= Level::WARN
            || metadata.target() == PULSE
            || (metadata.target() == CLIENT && level == Level::DEBUG)
            || (metadata.target() == PRODUCERS && level == Level::TRACE)
    }

    fn new_span(&self, _: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }

    fn record(&self, _: &Id, _: &Record<'_>) {}

    fn record_follows_from(&self, _: &Id, _: &Id) {}

    fn event(&self, event: &Event<'_>) {
        struct Fields(String);
        impl Visit for Fields {
            fn record_debug(&mut self, field: &Field, value: &dyn Debug) {
                let _ = write!(self.0, "{}={value:?} ", field.name());
            }
        }
        let mut fields = Fields(format!(
            "{} {} ",
            event.metadata().level(),
            event.metadata().target()
        ));
        event.record(&mut fields);
        if event.metadata().target() == CLIENT && *event.metadata().level() == Level::DEBUG {
            if CLIENT_MARKS.iter().any(|mark| fields.0.contains(mark)) {
                CLIENT_LINES.send_modify(|lines| lines.push(fields.0));
            }
            return;
        }
        if event.metadata().target() == PRODUCERS && *event.metadata().level() == Level::TRACE {
            if fields.0.contains("ThreadedProducer destroyed") {
                let thread = thread::current();
                let gone = format!("{PRODUCER_GONE} {}", thread.name().unwrap_or_default());
                CLIENT_LINES.send_modify(|lines| lines.push(gone));
            }
            return;
        }
        let lines = if *event.metadata().level() == Level::DEBUG {
            &SEEK_BACKS
        } else {
            &self.0
        };
        lines.lock().expect("log mutex poisoned").push(fields.0);
    }

    fn enter(&self, _: &Id) {}

    fn exit(&self, _: &Id) {}
}

/// The errors the crate logged, among `warnings`.
pub(crate) fn errors(warnings: &[(usize, String)]) -> Vec<&(usize, String)> {
    warnings
        .iter()
        .filter(|(_, line)| line.starts_with("ERROR ruststream_rdkafka "))
        .collect()
}

/// Whether the crate logged exactly one error, once, naming every one of `pieces`.
pub(crate) fn one_error(warnings: &[(usize, String)], pieces: &[&str]) -> bool {
    matches!(
        errors(warnings)[..],
        [(1, line)] if pieces.iter().all(|piece| line.contains(piece))
    )
}

/// What the one error of `mount` names.
pub(crate) fn named_by_the_error(mount: Mount, names: &Names) -> Vec<String> {
    let pipeline = names.pipeline.clone();
    // What a refused source-less record stops, and for whom.
    let stopped =
        "no exactly-once pipeline of this `KafkaBroker` commits without a publish".to_owned();
    match mount {
        Mount::BatchForEach => vec![
            stopped,
            pipeline,
            names.output.clone(),
            "`.batch_transform(EosReplies)`".to_owned(),
        ],
        Mount::BatchBare | Mount::SingleBare => vec![
            stopped,
            pipeline,
            names.output.clone(),
            "`.transform(EosReplies)`".to_owned(),
            "`.batch_transform(EosReplies)`".to_owned(),
        ],
        Mount::NotTransactional | Mount::NotTransactionalBatch => vec![
            stopped,
            format!("`.commit(Commit::Transactional(\"{pipeline}\".into()))`"),
        ],
        _ => vec![
            names.input.clone(),
            names.group.clone(),
            pipeline,
            names.other_pipeline(),
        ],
    }
}

impl Warnings {
    /// Forgets what came before.
    pub(crate) fn clear(&self) {
        self.0.lock().expect("log mutex poisoned").clear();
    }

    /// The warnings without repeats, each with how often it came.
    pub(crate) fn counted(&self) -> Vec<(usize, String)> {
        let mut counted: Vec<(usize, String)> = Vec::new();
        for line in self.0.lock().expect("log mutex poisoned").iter() {
            match counted.iter_mut().find(|(_, seen)| seen == line) {
                Some((times, _)) => *times += 1,
                None => counted.push((1, line.clone())),
            }
        }
        counted
    }
}

fn committed(url: &str, group: &str, topic: &str) -> Option<i64> {
    let probe: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", url)
        .set("group.id", group)
        .create()
        .expect("probe consumer");
    let mut wanted = TopicPartitionList::new();
    wanted.add_partition(topic, 0);
    let committed = probe
        .committed_offsets(wanted, Duration::from_secs(10))
        .expect("committed offsets");
    match committed.elements()[0].offset() {
        Offset::Offset(offset) => Some(offset),
        _ => None,
    }
}

/// Every committed result, once the services that write to `output` have stopped.
async fn read_results(url: &str, output: &str) -> Vec<u64> {
    let (url, output) = (url.to_owned(), output.to_owned());
    let payloads = task::spawn_blocking(move || live::read_committed_to_end(&url, &output))
        .await
        .expect("reader task");
    let mut ids: Vec<u64> = payloads
        .iter()
        .flat_map(|payload| {
            let reply: Output = serde_json::from_slice(payload).expect("an output decodes");
            reply.ids
        })
        .collect();
    ids.sort_unstable();
    ids
}

/// Which pipeline the neighbour of the first run belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Neighbour {
    None,
    /// The pipeline the mount under test publishes into.
    Publishing,
    /// The pipeline the subscription under test commits by, where that is another one.
    Subscribing,
}

/// What a run of a mount against the cluster left. Offsets are those of the input's group on its
/// one partition: the input holds four records, so 4 is past all of them.
#[derive(Debug, Default)]
struct Run {
    // Read by the printed record alone.
    #[allow(dead_code)]
    neighbour: Option<Neighbour>,
    refused: Option<String>,
    names: Names,
    calls: Vec<Vec<u64>>,
    /// Before anything but the mount under test opened a window.
    committed_before_neighbour: Option<i64>,
    /// After the neighbour published a result of its own.
    committed_after_neighbour: Option<i64>,
    neighbour_published: Option<bool>,
    /// Once the first run stopped: where the restart reads from.
    committed_at_stop: Option<i64>,
    calls_after_restart: Vec<Vec<u64>>,
    committed_at_end: Option<i64>,
    results: Vec<u64>,
    without_result: Vec<u64>,
    lost: Vec<u64>,
    warnings: Vec<(usize, String)>,
    warnings_after_restart: Vec<(usize, String)>,
}

/// The target of the poll a subscription makes while it serves handed-back deliveries.
const PULSE: &str = "ruststream_rdkafka::pulse";

/// The records such a poll took and sought back to, kept apart from the warnings and never
/// cleared: a test picks its own by the topic.
static SEEK_BACKS: Mutex<Vec<String>> = Mutex::new(Vec::new());

/// The target of librdkafka's own lines. A client writes debug lines only where its `debug`
/// property asks for them.
const CLIENT: &str = "librdkafka";

/// The debug lines of a client that are kept, all others are dropped.
const CLIENT_MARKS: [&str; 2] = ["Transactional API ", ": flushing"];

/// The target under which rdkafka says, on the thread that drops it, that a producer is gone.
const PRODUCERS: &str = "rdkafka::producer::base_producer";

/// What is kept of that line, ahead of the thread's name.
pub(crate) const PRODUCER_GONE: &str = "a producer is gone on";

static CLIENT_LINES: LazyLock<watch::Sender<Vec<String>>> =
    LazyLock::new(|| watch::Sender::new(Vec::new()));

/// What the clients that ask for debug lines say they do, and which threads drop a producer, as it
/// comes. Taken before such a client's broker is built: rdkafka reads the log level then.
pub(crate) fn client_lines() -> watch::Receiver<Vec<String>> {
    global_log();
    CLIENT_LINES.subscribe()
}

/// What [`SEEK_BACKS`] holds about `topic`, once [`global_log`] is installed.
// Its one reader rides the harness feature.
#[cfg(feature = "testing")]
pub(crate) fn seek_backs(topic: &str) -> Vec<String> {
    let lines = SEEK_BACKS.lock().expect("log mutex poisoned");
    lines
        .iter()
        .filter(|line| line.contains(topic))
        .cloned()
        .collect()
}

/// Every warning of the process, from its first use on. A process takes one global subscriber,
/// so every test that reads the log of other threads reads this one.
pub(crate) fn global_log() -> Warnings {
    static LOG: OnceLock<Warnings> = OnceLock::new();
    LOG.get_or_init(|| {
        let log = Warnings::default();
        tracing::subscriber::set_global_default(log.clone())
            .expect("no other global subscriber in this binary");
        log
    })
    .clone()
}

/// The global log, emptied for one run.
fn warnings() -> Warnings {
    let log = global_log();
    log.clear();
    log
}

fn delivered(calls: &Calls) -> usize {
    calls
        .lock()
        .expect("calls mutex poisoned")
        .iter()
        .map(Vec::len)
        .sum()
}

/// The first calls: a mount that never settles calls its handler without end.
fn first_calls(calls: &Calls) -> Vec<Vec<u64>> {
    let calls = calls.lock().expect("calls mutex poisoned");
    calls.iter().take(12).cloned().collect()
}

async fn deliveries(calls: &Calls, count: usize) {
    let arrived = async {
        while delivered(calls) < count {
            sleep(Duration::from_millis(50)).await;
        }
    };
    let _ = timeout(PROMPT, arrived).await;
}

/// Whether a member of `group` holds partitions.
fn holds_partitions(url: &str, group: &str) -> bool {
    let probe: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", url)
        .create()
        .expect("probe consumer");
    let list = probe
        .fetch_group_list(Some(group), Duration::from_secs(10))
        .expect("group list");
    list.groups().first().is_some_and(|found| {
        found.members().iter().any(|member| {
            // A consumer protocol assignment is a version, the number of topics, then the topics.
            member
                .assignment()
                .and_then(|bytes| bytes.get(2..6))
                .is_some_and(|topics| topics != [0; 4])
        })
    })
}

/// Waits until the consumer of `group` has its partitions: from then on it is given what the group
/// has not committed.
async fn assigned(url: &str, group: &str) {
    let arrived = async {
        loop {
            let (url, group) = (url.to_owned(), group.to_owned());
            // Off the runtime: a probe blocks, and the service shares this thread.
            if task::spawn_blocking(move || holds_partitions(&url, &group))
                .await
                .expect("probe task")
            {
                return;
            }
            sleep(Duration::from_millis(50)).await;
        }
    };
    timeout(PROMPT, arrived)
        .await
        .expect("the restarted consumer is given its partitions");
}

/// Waits for what a run of `mount` comes to once its inputs are delivered, then for [`QUIET`]: a
/// mount that commits its results commits the input to its end, one that is refused says why.
async fn comes_to_rest(mount: Mount, url: &str, names: &Names, log: &Warnings) {
    if matches!(mount, Mount::BatchEosReplies(_) | Mount::BatchNamed(_)) {
        await_fully_committed(url, &names.group, &names.input, 1).await;
    } else {
        let refused = async {
            while errors(&log.counted()).is_empty() {
                sleep(Duration::from_millis(50)).await;
            }
        };
        // The check of the one error reports a mount that never said.
        let _ = timeout(PROMPT, refused).await;
    }
    sleep(QUIET).await;
}

/// Which inputs have no result, and which of them are lost.
fn account(run: &mut Run, mount: Mount, first: &Calls, again: &Calls) {
    // A batch that publishes nothing owes no result: handing it to the handler settles it.
    let answered: Vec<u64> = match mount {
        Mount::BatchEosReplies(Replies::Nothing) => {
            first.lock().expect("calls mutex poisoned").concat()
        }
        _ => run.results.clone(),
    };
    let redelivered = again.lock().expect("calls mutex poisoned").concat();
    run.without_result = INPUTS
        .into_iter()
        .filter(|id| !answered.contains(id))
        .collect();
    let committed_up_to = run.committed_at_stop.unwrap_or(0);
    run.lost = run
        .without_result
        .iter()
        .copied()
        // Input `id` sits at offset `id - 1`.
        .filter(|&id| i64::try_from(id).expect("a small id") <= committed_up_to)
        .filter(|id| !redelivered.contains(id))
        .collect();
}

/// The mount's first run, a stop, and a second run of the mount under test alone.
// The future stays on the thread of the test that drives it, and the steps of a run read in order.
#[allow(clippy::future_not_send, clippy::too_many_lines)]
async fn run(mount: Mount, neighbour: Neighbour) -> Option<Run> {
    let url = live::url("KAFKA_TEST_URL")?;
    let names = Names::new();
    for topic in [
        &names.input,
        &names.output,
        &names.neighbour_input,
        &names.neighbour_output,
    ] {
        create_topic(&url, topic, 1).await;
    }
    let broker = KafkaBroker::new([url.clone()])
        .connect()
        .await
        .expect("connect");
    let seeder = KafkaPublish::default().pair(&broker).await.expect("pair");
    let seed = async |topic: &str, id: u64| {
        seeder
            .message(&Input { id })
            .to(topic)
            .partition(0)
            .publish()
            .await
            .map_err(|err| err.to_string())
            .expect("seed the input");
    };
    for id in INPUTS {
        seed(&names.input, id).await;
    }
    let reader = async |topic: &str| {
        broker
            .subscribe_with(
                KafkaTopic::new(topic)
                    .group(unique("replies-reader"))
                    .start(StartOffset::Earliest)
                    .commit(Commit::Tracked),
            )
            .await
            .expect("subscribe the output")
    };
    let mut beside = reader(&names.neighbour_output).await;
    let committed_input = || committed(&url, &names.group, &names.input);

    let log = warnings();
    let calls = Calls::default();
    let mut run = Run {
        neighbour: Some(neighbour),
        names: names.clone(),
        ..Run::default()
    };
    let first = app(
        KafkaBroker::new([url.clone()]),
        mount,
        &names,
        Arc::clone(&calls),
        match neighbour {
            Neighbour::None => None,
            Neighbour::Publishing => Some(names.pipeline.clone()),
            Neighbour::Subscribing => Some(names.other_pipeline()),
        },
    );
    let watch = async {
        deliveries(&calls, INPUTS.len()).await;
        comes_to_rest(mount, &url, &names, &log).await;
        run.committed_before_neighbour = committed_input();
        if neighbour != Neighbour::None {
            seed(&names.neighbour_input, NEIGHBOUR).await;
            let mut stream = Box::pin(beside.stream());
            // A window that waits for a delivery it never hears of holds the neighbour's result
            // until the transaction's time runs out.
            run.neighbour_published = Some(timeout(STALLED, stream.next()).await.is_ok());
            sleep(QUIET).await;
        }
        run.committed_after_neighbour = committed_input();
    };
    run.refused = App::run_until(first, watch)
        .await
        .err()
        .map(|err| format!("{err}: {err:?}"));
    run.calls = first_calls(&calls);
    run.committed_at_stop = committed_input();
    run.warnings = log.counted();

    log.0.lock().expect("log mutex poisoned").clear();
    let again = Calls::default();
    let second = app(
        KafkaBroker::new([url.clone()]),
        mount,
        &names,
        Arc::clone(&again),
        None,
    );
    let resumes_at = usize::try_from(run.committed_at_stop.unwrap_or(0)).expect("an offset");
    let watch_again = async {
        if resumes_at < INPUTS.len() {
            deliveries(&again, INPUTS.len() - resumes_at).await;
            comes_to_rest(mount, &url, &names, &log).await;
        } else {
            assigned(&url, &names.group).await;
            sleep(RESUMED).await;
        }
    };
    App::run_until(second, watch_again)
        .await
        .expect("the restart runs");
    run.calls_after_restart = first_calls(&again);
    run.committed_at_end = committed_input();
    run.warnings_after_restart = log.counted();

    run.results = read_results(&url, &names.output).await;
    account(&mut run, mount, &calls, &again);
    eprintln!("{mount:?}: {run:#?}");
    drop(beside);
    broker.shutdown().await.expect("shutdown");
    Some(run)
}

// The future stays on the thread of the test that drives it.
#[allow(clippy::future_not_send)]
async fn no_input_is_lost(mount: Mount, neighbour: Neighbour) {
    let Some(run) = run(mount, neighbour).await else {
        return;
    };
    assert_eq!(run.lost, [0; 0], "lost inputs: {run:#?}");
}

macro_rules! loses_no_input {
    ($($name:ident: $mount:expr, $neighbour:ident;)*) => {
        $(
            #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
            async fn $name() {
                no_input_is_lost($mount, Neighbour::$neighbour).await;
            }
        )*
    };
}

loses_no_input! {
    a_batch_reply_through_eos_replies_alone: Mount::BatchEosReplies(Replies::PerInput), None;
    a_batch_reply_through_eos_replies_beside: Mount::BatchEosReplies(Replies::PerInput), Publishing;
    g_a_batch_that_publishes_nothing_alone: Mount::BatchEosReplies(Replies::Nothing), None;
    g_a_batch_that_publishes_nothing_beside: Mount::BatchEosReplies(Replies::Nothing), Publishing;
}

/// A batch body that takes its batch's position by name, and asks for no context.
#[subscriber(KafkaTopic::new("replies-by-key"), reply("replies-by-key-out"))]
async fn answer_by_key(inputs: &[Input], _: Ctx<BatchPosition>) -> Vec<Output> {
    inputs.iter().map(|input| output(vec![input.id])).collect()
}

/// The results of a batch and its offsets commit together when the body names the key alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_batch_reply_of_a_body_that_takes_its_position_commits_the_batch() {
    let Some(url) = live::url("KAFKA_TEST_URL") else {
        return;
    };
    let names = Names::new();
    let output_topic = "replies-by-key-out";
    for topic in [names.input.as_str(), output_topic] {
        create_topic(&url, topic, 1).await;
    }
    // The output topic is one for every run, so this run's ids tell its results apart.
    let first = u64::from(process::id()) * 10;
    let ids = INPUTS.map(|id| first + id);
    let broker = KafkaBroker::new([url.clone()])
        .connect()
        .await
        .expect("connect");
    let seeder = KafkaPublish::default().pair(&broker).await.expect("pair");
    for id in ids {
        seeder
            .message(&Input { id })
            .to(names.input.as_str())
            .partition(0)
            .publish()
            .await
            .map_err(|err| err.to_string())
            .expect("seed the input");
    }
    let mut results = broker
        .subscribe_with(
            KafkaTopic::new(output_topic)
                .group(unique("replies-reader"))
                .start(StartOffset::Earliest)
                .commit(Commit::Tracked),
        )
        .await
        .expect("subscribe the output");
    let source = KafkaTopic::new(names.input.as_str())
        .group(names.group.as_str())
        .start(StartOffset::Earliest)
        .commit(Commit::Transactional(names.pipeline.clone()));
    let app = RustStream::new(AppInfo::new("replies", "0.0.0")).with_broker(
        KafkaBroker::new([url.clone()]),
        |b| {
            b.include(answer_by_key.map_source(|_| source).batch(nonzero!(16)))
                .out_reply(KafkaEosPublish::new(names.pipeline.clone()).commit_interval(INTERVAL))
                .batch_transform(EosReplies)
                .build()
        },
    );
    let mut answered = Vec::new();
    App::run_until(app, async {
        let mut stream = Box::pin(results.stream());
        while answered.len() < ids.len() {
            let message = timeout(PROMPT, stream.next())
                .await
                .expect("every input has a result")
                .expect("the output stays open")
                .expect("a result");
            let result: Output = serde_json::from_slice(message.payload()).expect("a result");
            answered.extend(result.ids.into_iter().filter(|id| ids.contains(id)));
            message.ack().await.expect("ack");
        }
    })
    .await
    .expect("the service runs");
    answered.sort_unstable();
    assert_eq!(answered, ids, "every input has its result once");
    assert_eq!(
        committed(&url, &names.group, &names.input),
        Some(4),
        "the batch's offsets are committed with its results"
    );
    drop(results);
    broker.shutdown().await.expect("shutdown");
}

/// A mount that names no source, or a subscription that does not commit transactionally: no
/// result, and one error that says what to put right. Beside a neighbour of the same pipeline the
/// input can be committed without its result, which the docs describe.
// The future stays on the thread of the test that drives it.
#[allow(clippy::future_not_send)]
async fn has_no_result_and_says_why(mount: Mount, neighbour: Neighbour) {
    let Some(run) = run(mount, neighbour).await else {
        return;
    };
    assert_eq!(run.results, [0; 0], "{run:#?}");
    let pieces = named_by_the_error(mount, &run.names);
    let pieces: Vec<&str> = pieces.iter().map(String::as_str).collect();
    assert!(one_error(&run.warnings, &pieces), "{pieces:?}: {run:#?}");
}

/// A delivery of a subscription of another pipeline: refused, held so that nothing is lost, and
/// one error that names the subscription and both ids.
// The future stays on the thread of the test that drives it.
#[allow(clippy::future_not_send)]
async fn is_refused_and_held(mount: Mount, neighbour: Neighbour) {
    let Some(run) = run(mount, neighbour).await else {
        return;
    };
    assert_eq!(run.results, [0; 0], "{run:#?}");
    assert_eq!(run.lost, [0; 0], "lost inputs: {run:#?}");
    let pieces = named_by_the_error(mount, &run.names);
    let pieces: Vec<&str> = pieces.iter().map(String::as_str).collect();
    assert!(one_error(&run.warnings, &pieces), "{pieces:?}: {run:#?}");
}

macro_rules! refused {
    ($check:ident: $($name:ident: $mount:expr, $neighbour:ident;)*) => {
        $(
            #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
            async fn $name() {
                $check($mount, Neighbour::$neighbour).await;
            }
        )*
    };
}

refused! {
    has_no_result_and_says_why:
    a_batch_reply_through_for_batch_alone: Mount::BatchForEach, None;
    a_batch_reply_through_for_batch_beside: Mount::BatchForEach, Publishing;
    b_batch_reply_without_a_transform_alone: Mount::BatchBare, None;
    b_batch_reply_without_a_transform_beside: Mount::BatchBare, Publishing;
    c_single_reply_without_a_transform_alone: Mount::SingleBare, None;
    c_single_reply_without_a_transform_beside: Mount::SingleBare, Publishing;
    d_a_subscription_without_transactional_commit_alone: Mount::NotTransactional, None;
    d_a_subscription_without_transactional_commit_beside: Mount::NotTransactional, Publishing;
    d_a_batch_without_transactional_commit_beside: Mount::NotTransactionalBatch, Publishing;
}

refused! {
    is_refused_and_held:
    e_another_pipeline_alone: Mount::OtherPipeline, None;
    e_another_pipeline_beside_the_publishing_one: Mount::OtherPipeline, Publishing;
    e_another_pipeline_beside_the_subscribing_one: Mount::OtherPipeline, Subscribing;
    h_a_retrying_slot_of_another_pipeline_alone: Mount::SlotRetries, None;
    h_a_retrying_slot_beside_the_publishing_pipeline: Mount::SlotRetries, Publishing;
    h_a_retrying_slot_beside_the_subscribing_pipeline: Mount::SlotRetries, Subscribing;
    h2_an_acking_slot_of_another_pipeline_alone: Mount::SlotAcks, None;
    h2_an_acking_slot_beside_the_publishing_pipeline: Mount::SlotAcks, Publishing;
    h2_an_acking_slot_beside_the_subscribing_pipeline: Mount::SlotAcks, Subscribing;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn g_a_batch_that_publishes_nothing_commits_its_offsets() {
    let Some(run) = run(Mount::BatchEosReplies(Replies::Nothing), Neighbour::None).await else {
        return;
    };
    assert_eq!(run.committed_before_neighbour, Some(4), "{run:#?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_publish_of_a_batch_reply_brings_the_batch_back() {
    let mount = Mount::BatchNamed(Replies::TooLargeOnce);
    let Some(run) = run(mount, Neighbour::Publishing).await else {
        return;
    };
    assert_eq!(run.results, INPUTS, "{run:#?}");
}

/// A slot of another pipeline holds its subscription: every record comes back to the service
/// mounted with the right id, and has its result once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn h_a_restart_with_the_right_id_brings_every_held_record_once() {
    let Some(url) = live::url("KAFKA_TEST_URL") else {
        return;
    };
    let names = Names::new();
    for topic in [&names.input, &names.output] {
        create_topic(&url, topic, 1).await;
    }
    let broker = KafkaBroker::new([url.clone()])
        .connect()
        .await
        .expect("connect");
    let seeder = KafkaPublish::default().pair(&broker).await.expect("pair");
    for id in INPUTS {
        seeder
            .message(&Input { id })
            .to(&names.input)
            .partition(0)
            .publish()
            .await
            .map_err(|err| err.to_string())
            .expect("seed the input");
    }
    let log = warnings();
    for mount in [Mount::SlotRetries, Mount::BatchNamed(Replies::PerInput)] {
        let calls = Calls::default();
        let service = app(
            KafkaBroker::new([url.clone()]),
            mount,
            &names,
            Arc::clone(&calls),
            None,
        );
        let watch = async {
            deliveries(&calls, INPUTS.len()).await;
            comes_to_rest(mount, &url, &names, &log).await;
        };
        App::run_until(service, watch)
            .await
            .expect("the service runs");
        assert_eq!(first_calls(&calls).concat(), INPUTS, "{mount:?}");
    }
    assert_eq!(committed(&url, &names.group, &names.input), Some(4));
    assert_eq!(read_results(&url, &names.output).await, INPUTS);
    broker.shutdown().await.expect("shutdown");
}
