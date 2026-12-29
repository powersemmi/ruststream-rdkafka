//! An exactly-once window whose commit is slow or refused, against a real cluster reached through
//! a proxy that holds or answers the coordinator's `EndTxn`: no output is doubled, and none is
//! missing once the window committed.
//!
//! ```text
//! just brokers-up
//! KAFKA_TEST_URL=127.0.0.1:9092 cargo test --test suite live_eos_commit:: -- --test-threads=1
//! ```

use std::convert::Infallible;
use std::io::{self, Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::num::NonZeroUsize;
use std::ops::Range;
use std::process;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::thread;
use std::time::{Duration, Instant};

use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::consumer::{BaseConsumer, Consumer as _};
use rdkafka::producer::{BaseProducer, BaseRecord, Producer as _};
use rdkafka::{ClientConfig, Message as _, Offset, TopicPartitionList};
use ruststream::runtime::{
    App, AppInfo, Ctx, HandlerOutcome, Out, RustStream, SubscriberSettings as _,
};
use ruststream::{OutSlot, Outgoing, Publisher, Seeker as _, subscriber};
use ruststream_rdkafka::context::KafkaContext;
use ruststream_rdkafka::context::keys::{Position, SeekHandle};
use ruststream_rdkafka::{
    Commit, EosOptions, EosPublishSteps as _, KafkaBroker, KafkaEosPublish, KafkaPosition,
    KafkaSeeker, KafkaTopic, StartOffset,
};
use serde::{Deserialize, Serialize};
use tokio::runtime::Handle;
use tokio::sync::Notify;
use tokio::task;
use tokio::time::timeout;

use crate::live;

pub(crate) const RECORDS: u64 = 3;
/// How long the output is watched once the fault is over and the input is committed to its end,
/// for a result that comes twice or a replay that is still owed. A producer's replacement, a seek
/// back and a window take well under this; a double that came later would be missed.
const QUIET: Duration = Duration::from_secs(3);
/// How long the unanswered question is watched.
const MUTED: Duration = Duration::from_secs(4);
/// How long a run may take at most.
pub(crate) const LIMIT: Duration = Duration::from_secs(45);

/// What the proxy does to an `EndTxn` that asks for a commit.
#[derive(Clone, Copy)]
pub(crate) enum Fault {
    /// Keeps the first one, and every commit after it, from the coordinator for this long.
    Hold(Duration),
    /// Answers the second one `TRANSACTION_ABORTABLE` itself, so the coordinator never sees it
    /// and the group already has offsets committed by the first.
    Refuse,
    /// Loses the first commit's answer and fences its producer before the client asks again, so
    /// the client learns nothing about it. `applied` says whether the coordinator got it first.
    Lose { applied: bool, commit: u64 },
    /// Loses an applied commit's answer the same way, and then answers no read of the group's
    /// offsets.
    LoseAndMute,
    /// Never answers a commit, for the process that sent it to be killed. `applied` says whether
    /// the coordinator got the first one.
    Abandon { applied: bool },
    /// Keeps every `EndTxn` of one kind, commits or aborts, from the coordinator until the test
    /// releases them.
    Gate { commit: bool },
    /// Keeps the produce requests carrying this payload from the leader until the test releases
    /// them, while every other request goes on.
    Delay { payload: &'static str },
    /// Keeps the initializations of the pipeline's replacement from the coordinator until the
    /// test releases them.
    GateReplacement,
}

/// A TCP proxy in front of the cluster: it advertises itself in place of the broker's port and
/// applies one [`Fault`].
pub(crate) struct Proxy {
    fault: Fault,
    release_at: Mutex<Option<Instant>>,
    pub(crate) commits: AtomicU64,
    backend: String,
    /// The transactional id a second producer takes over.
    pipeline: String,
    /// Keeps the group's offsets from being read once the producer is fenced.
    mute_offsets: AtomicBool,
    offset_requests: AtomicU64,
    /// The requests [`Fault::Gate`] holds, and whether it let go of them.
    pub(crate) held: AtomicU64,
    gate: (Mutex<bool>, Condvar),
    /// Told when [`Fault::Delay`] holds a request.
    pub(crate) holding: Notify,
    /// Told when the pipeline's replacement is initialized.
    pub(crate) replacing: Notify,
}

/// What becomes of one client request.
enum Verdict {
    Forward,
    Answer(Vec<u8>),
    Swallow,
    /// Sends it on once the test releases it, past the requests that follow.
    Later,
    /// Sends it on or not, then cuts the connection so its answer never arrives.
    Cut {
        forward: bool,
    },
}

impl Proxy {
    /// Starts the proxy and returns the address clients connect to.
    pub(crate) fn start(backend: &str, fault: Fault, pipeline: &str) -> (Arc<Self>, String) {
        let listener = TcpListener::bind("127.0.0.1:0").expect("proxy bind");
        let address = listener.local_addr().expect("proxy address");
        let (host, port) = backend.rsplit_once(':').expect("host:port");
        let port: u16 = port.parse().expect("port");
        let proxy = Arc::new(Self {
            fault,
            release_at: Mutex::new(None),
            commits: AtomicU64::new(0),
            backend: backend.to_owned(),
            pipeline: pipeline.to_owned(),
            mute_offsets: AtomicBool::new(false),
            offset_requests: AtomicU64::new(0),
            held: AtomicU64::new(0),
            gate: (Mutex::new(false), Condvar::new()),
            holding: Notify::new(),
            replacing: Notify::new(),
        });
        let (shared, backend) = (Arc::clone(&proxy), backend.to_owned());
        let advertised = |port: u16| [host.as_bytes(), &i32::from(port).to_be_bytes()].concat();
        let (from, to) = (advertised(port), advertised(address.port()));
        thread::spawn(move || {
            for client in listener.incoming().flatten() {
                let server = TcpStream::connect(&backend).expect("the cluster accepts");
                shared
                    .clone()
                    .serve(client, server, from.clone(), to.clone());
            }
        });
        (proxy, address.to_string())
    }

    fn serve(self: Arc<Self>, client: TcpStream, server: TcpStream, from: Vec<u8>, to: Vec<u8>) {
        let mut from_server = server.try_clone().expect("clone");
        let to_client = Arc::new(Mutex::new(client.try_clone().expect("clone")));
        let answers = Arc::clone(&to_client);
        let cut = Arc::new(AtomicBool::new(false));
        let silenced = Arc::clone(&cut);
        thread::spawn(move || {
            while let Ok(mut frame) = read_frame(&mut from_server) {
                if silenced.load(Ordering::SeqCst) {
                    continue;
                }
                for at in 0..frame.len().saturating_sub(from.len() - 1) {
                    if frame[at..].starts_with(&from) {
                        frame[at..at + to.len()].copy_from_slice(&to);
                    }
                }
                if write_frame(&answers, &frame).is_err() {
                    break;
                }
            }
            let _ = answers
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .shutdown(Shutdown::Both);
        });
        let mut from_client = client;
        let to_server = Arc::new(Mutex::new(server));
        thread::spawn(move || {
            while let Ok(frame) = read_frame(&mut from_client) {
                let (forward, last) = match self.intercept(&frame) {
                    Verdict::Forward => (true, false),
                    Verdict::Swallow => (false, false),
                    Verdict::Later => {
                        let (proxy, to_server) = (Arc::clone(&self), Arc::clone(&to_server));
                        let frame = frame.clone();
                        thread::spawn(move || {
                            proxy.hold();
                            let _ = write_frame(&to_server, &frame);
                        });
                        (false, false)
                    }
                    Verdict::Answer(answer) => {
                        if write_frame(&to_client, &answer).is_err() {
                            break;
                        }
                        (false, false)
                    }
                    Verdict::Cut { forward } => {
                        cut.store(true, Ordering::SeqCst);
                        (forward, true)
                    }
                };
                if forward && write_frame(&to_server, &frame).is_err() {
                    break;
                }
                if last {
                    // The coordinator takes its time to apply a commit it got.
                    thread::sleep(Duration::from_millis(500));
                    let _ = from_client.shutdown(Shutdown::Both);
                    break;
                }
            }
            let _ = to_server
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .shutdown(Shutdown::Both);
        });
    }

    /// Applies the fault to one request.
    fn intercept(&self, request: &[u8]) -> Verdict {
        const PRODUCE: i16 = 0;
        const INIT_PRODUCER_ID: i16 = 22;
        const END_TXN: i16 = 26;
        const OFFSET_FETCH: i16 = 9;
        let api = i16::from_be_bytes([request[0], request[1]]);
        let version = i16::from_be_bytes([request[2], request[3]]);
        // `committed` is the last field; flexible versions end with an empty tag buffer.
        if api == OFFSET_FETCH && self.mute_offsets.load(Ordering::SeqCst) {
            self.offset_requests.fetch_add(1, Ordering::SeqCst);
            return Verdict::Swallow;
        }
        let carries = |bytes: &[u8]| request.windows(bytes.len()).any(|at| at == bytes);
        if api == INIT_PRODUCER_ID && carries(format!("{}.r", self.pipeline).as_bytes()) {
            self.replacing.notify_one();
            if matches!(self.fault, Fault::GateReplacement) && !*self.gate.0.lock().expect("gate") {
                return Verdict::Later;
            }
        }
        if api == PRODUCE
            && let Fault::Delay { payload } = self.fault
            && !*self.gate.0.lock().expect("gate")
            && carries(payload.as_bytes())
        {
            return Verdict::Later;
        }
        let commit =
            api == END_TXN && request[request.len() - if version >= 3 { 2 } else { 1 }] != 0;
        if api == END_TXN
            && let Fault::Gate { commit: gated } = self.fault
            && gated == commit
        {
            self.hold();
            return Verdict::Forward;
        }
        if !commit {
            return Verdict::Forward;
        }
        let earlier = self.commits.fetch_add(1, Ordering::Relaxed);
        match self.fault {
            Fault::Hold(hold) => {
                let until = *self.released().get_or_insert_with(|| Instant::now() + hold);
                thread::sleep(until.saturating_duration_since(Instant::now()));
                Verdict::Forward
            }
            Fault::Refuse if earlier == 1 => {
                *self.released() = Some(Instant::now());
                let flexible = version >= 3;
                let mut answer = request[4..8].to_vec();
                if flexible {
                    answer.push(0);
                }
                answer.extend(0_i32.to_be_bytes());
                answer.extend(120_i16.to_be_bytes());
                if version >= 5 {
                    answer.extend((-1_i64).to_be_bytes());
                    answer.extend((-1_i16).to_be_bytes());
                }
                if flexible {
                    answer.push(0);
                }
                Verdict::Answer(answer)
            }
            Fault::Lose { applied, commit } if earlier == commit => {
                Verdict::Cut { forward: applied }
            }
            Fault::LoseAndMute | Fault::Abandon { applied: true } if earlier == 0 => {
                Verdict::Cut { forward: true }
            }
            Fault::Lose { commit, .. } if earlier == commit + 1 => {
                self.fence();
                *self.released() = Some(Instant::now());
                Verdict::Forward
            }
            Fault::LoseAndMute if earlier == 1 => {
                self.fence();
                self.mute_offsets
                    .store(matches!(self.fault, Fault::LoseAndMute), Ordering::SeqCst);
                *self.released() = Some(Instant::now());
                Verdict::Forward
            }
            Fault::Abandon { .. } => Verdict::Swallow,
            Fault::Delay { .. }
            | Fault::GateReplacement
            | Fault::Gate { .. }
            | Fault::Refuse
            | Fault::Lose { .. }
            | Fault::LoseAndMute => Verdict::Forward,
        }
    }

    /// Waits for [`Self::release`].
    fn hold(&self) {
        self.held.fetch_add(1, Ordering::SeqCst);
        self.holding.notify_one();
        let (open, opened) = &self.gate;
        drop(
            opened
                .wait_while(open.lock().expect("gate"), |open| !*open)
                .expect("gate"),
        );
    }

    /// Lets the gated requests through, and every later one.
    pub(crate) fn release(&self) {
        let (open, opened) = &self.gate;
        *open.lock().expect("gate") = true;
        opened.notify_all();
    }

    /// Takes the pipeline's transactional id over, as a second instance of the service would.
    pub(crate) fn fence(&self) {
        let successor: BaseProducer = ClientConfig::new()
            .set("bootstrap.servers", &self.backend)
            .set("transactional.id", &self.pipeline)
            .create()
            .expect("successor");
        successor
            .init_transactions(Duration::from_secs(20))
            .expect("the successor takes over");
    }

    /// When the fault lets go of the commit, once it has seen one.
    fn released(&self) -> MutexGuard<'_, Option<Instant>> {
        self.release_at.lock().expect("proxy state")
    }

    /// Whether the fault happened and is over.
    fn over(&self) -> bool {
        self.released().is_some_and(|at| at <= Instant::now())
    }
}

fn read_frame(from: &mut impl Read) -> io::Result<Vec<u8>> {
    let mut len = [0_u8; 4];
    from.read_exact(&mut len)?;
    let mut frame = vec![0_u8; u32::from_be_bytes(len) as usize];
    from.read_exact(&mut frame)?;
    Ok(frame)
}

fn write_frame(to: &Mutex<TcpStream>, frame: &[u8]) -> io::Result<()> {
    let len = u32::try_from(frame.len())
        .expect("frame length")
        .to_be_bytes();
    let mut to = to.lock().unwrap_or_else(PoisonError::into_inner);
    to.write_all(&len)?;
    to.write_all(frame)
}

pub(crate) fn unique(base: &str) -> String {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    format!(
        "{base}-{}-{}",
        process::id(),
        COUNTER.fetch_add(1, Ordering::Relaxed)
    )
}

#[derive(Debug, Serialize, Deserialize, Outgoing)]
pub(crate) struct Chunk {
    pub(crate) id: u64,
}

#[derive(OutSlot)]
#[publishes(Chunk)]
pub(crate) struct Forwarded;

/// What the handler does besides forwarding.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Script {
    Forward,
    /// Answers `retry()` to the first delivery of the second record, after publishing for it.
    RetryOnce,
    /// Seeks back to the first record while it handles the second one.
    SeekBack,
    /// Seeks back, and answers `retry()` to the replay of the second record.
    SeekBackThenRetry,
    /// The test seeks back once the only record's output is committed.
    ReplayCommitted,
}

/// The handler's state: where it forwards to, what it is to do, and the ids it was delivered.
#[derive(Clone)]
pub(crate) struct Forwarding {
    pub(crate) output: String,
    pub(crate) script: Script,
    pub(crate) delivered: Arc<Mutex<Vec<u64>>>,
    pub(crate) seeker: Arc<Mutex<Option<KafkaSeeker>>>,
    /// The errors the publishes were refused with.
    pub(crate) refusals: Arc<Mutex<Vec<String>>>,
}

impl Forwarding {
    /// Notes a delivery, answering how many times this record had come before.
    fn note(&self, id: u64) -> usize {
        let mut delivered = self.delivered.lock().expect("deliveries");
        let earlier = delivered.iter().filter(|seen| **seen == id).count();
        delivered.push(id);
        earlier
    }
}

#[subscriber(KafkaTopic)]
pub(crate) async fn forward(
    chunk: &Chunk,
    ctx: &mut Context<'_, KafkaContext, Forwarding>,
    Ctx(position): Ctx<Position>,
    Ctx(seeker): Ctx<SeekHandle>,
    Out(forwarded): Out<impl Publisher<Options = EosOptions>, Forwarded>,
) -> HandlerOutcome {
    let state = ctx.state().clone();
    let earlier = state.note(chunk.id);
    if state.script == Script::ReplayCommitted {
        *state.seeker.lock().expect("seeker") = Some(seeker.clone());
    }
    let sent = forwarded
        .message(&Chunk { id: chunk.id })
        .to(state.output.as_str())
        .source(position)
        .publish()
        .await;
    if let Err(err) = sent {
        let mut refusals = state.refusals.lock().expect("refusals");
        refusals.push(format!("{err:?}"));
        drop(refusals);
        return HandlerOutcome::retry();
    }
    if state.script == Script::RetryOnce {
        return if chunk.id == 1 && earlier == 0 {
            HandlerOutcome::retry()
        } else {
            HandlerOutcome::ack()
        };
    }
    if chunk.id == 1 && state.script != Script::Forward {
        if earlier == 0 && seeker.seek(KafkaPosition::offset(0, 0)).await.is_err() {
            return HandlerOutcome::retry();
        }
        if earlier == 1 && state.script == Script::SeekBackThenRetry {
            return HandlerOutcome::retry();
        }
    }
    HandlerOutcome::ack()
}

pub(crate) async fn create_topic(url: &str, topic: &str) {
    let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
        .set("bootstrap.servers", url)
        .create()
        .expect("admin client");
    admin
        .create_topics(
            [&NewTopic::new(topic, 1, TopicReplication::Fixed(1))],
            &AdminOptions::new(),
        )
        .await
        .expect("create_topics call")[0]
        .as_ref()
        .expect("the topic is created");
}

/// When a run is stopped.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Until {
    /// The fault is over, the input is committed to its end and no output has come for [`QUIET`].
    Quiet,
    /// The proxy holds a commit it will not let go of soon.
    CommitHeld,
    /// The group's offsets have gone unanswered for [`MUTED`].
    OffsetsMuted,
    /// The proxy holds a commit, and the handler has a second delivery to publish for.
    HandlerWaits,
}

/// What a run left behind: the ids a `read_committed` reader sees, and the input offset the
/// group committed.
struct Outcome {
    ids: Vec<u64>,
    committed: Offset,
    /// The ids the handler was delivered, in order.
    delivered: Vec<u64>,
    /// How long the service took to shut down.
    shutdown: Duration,
    /// Reads of the group's offsets the proxy swallowed during [`MUTED`].
    offset_requests: u64,
    /// The errors the handler's publishes were refused with.
    refusals: Vec<String>,
}

/// Writes the inputs `ids`, blocking until the cluster has them.
pub(crate) fn seed(url: &str, topic: &str, ids: Range<u64>) {
    let producer: BaseProducer = ClientConfig::new()
        .set("bootstrap.servers", url)
        .create()
        .expect("seeder");
    for id in ids {
        let payload = serde_json::to_vec(&Chunk { id }).expect("encode");
        producer
            .send(BaseRecord::<(), _>::to(topic).payload(&payload))
            .map_err(|(err, _)| err)
            .expect("seed the input");
    }
    producer
        .flush(Duration::from_secs(10))
        .expect("flush the input");
}

/// Reads the output until `until`, running `on_first` once the first record came. Returns the
/// ids read and the offset reads the proxy swallowed.
fn read_output(
    reader: &BaseConsumer,
    proxy: &Proxy,
    until: Until,
    delivered: &Mutex<Vec<u64>>,
    committed_to_end: impl Fn() -> bool,
    on_first: impl FnOnce(),
) -> (Vec<u64>, u64) {
    let mut on_first = Some(on_first);
    let mut ids = Vec::new();
    let mut muted_since = None;
    let mut at_rest = false;
    let start = Instant::now();
    let mut last = Instant::now();
    while start.elapsed() < LIMIT {
        if proxy.offset_requests.load(Ordering::SeqCst) > 0 {
            muted_since.get_or_insert_with(Instant::now);
        }
        // With the commit held no output shows; the next input comes once it is held.
        if until == Until::HandlerWaits
            && proxy.commits.load(Ordering::SeqCst) > 0
            && let Some(on_held) = on_first.take()
        {
            on_held();
        }
        if until == Until::Quiet && !at_rest && proxy.over() && committed_to_end() {
            at_rest = true;
            last = Instant::now();
        }
        let done = match until {
            Until::Quiet => at_rest && last.elapsed() > QUIET,
            Until::CommitHeld => proxy.commits.load(Ordering::SeqCst) > 0,
            Until::OffsetsMuted => muted_since.is_some_and(|at: Instant| at.elapsed() > MUTED),
            Until::HandlerWaits => delivered.lock().expect("deliveries").len() > 1,
        };
        if done {
            break;
        }
        if let Some(record) = reader.poll(Duration::from_millis(100)) {
            let record = record.expect("the output is readable");
            let chunk: Chunk = serde_json::from_slice(record.payload().expect("payload"))
                .expect("an output decodes");
            ids.push(chunk.id);
            if let Some(on_first) = on_first.take() {
                on_first();
            }
            last = Instant::now();
        } else if !proxy.over() {
            last = Instant::now();
        }
    }
    match until {
        Until::Quiet => assert!(proxy.over(), "the proxy saw no commit"),
        Until::CommitHeld => {
            assert!(
                proxy.commits.load(Ordering::SeqCst) > 0,
                "no commit was held"
            );
        }
        Until::OffsetsMuted => assert!(muted_since.is_some(), "no offsets were asked"),
        Until::HandlerWaits => assert!(
            delivered.lock().expect("deliveries").len() > 1,
            "the second input was not delivered"
        ),
    }
    (ids, proxy.offset_requests.load(Ordering::SeqCst))
}

/// The input offset `group` has committed.
pub(crate) fn committed_input(url: &str, group: &str, input: &str) -> Offset {
    let probe: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", url)
        .set("group.id", group)
        .create()
        .expect("probe consumer");
    let mut wanted = TopicPartitionList::new();
    wanted.add_partition(input, 0);
    probe
        .committed_offsets(wanted, Duration::from_secs(30))
        .expect("committed offsets")
        .elements()[0]
        .offset()
}

/// Whether `group` has committed `input` up to `end`.
fn committed_to_end(url: &str, group: &str, input: &str, end: u64) -> impl Fn() -> bool + use<> {
    let (url, group, input) = (url.to_owned(), group.to_owned(), input.to_owned());
    let end = Offset::Offset(i64::try_from(end).expect("few"));
    move || committed_input(&url, &group, &input) == end
}

/// A `read_committed` reader of the whole of `output`, outside any group's progress.
pub(crate) fn output_reader(url: &str, output: &str) -> BaseConsumer {
    let reader: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", url)
        .set("group.id", unique("commit-reader"))
        .create()
        .expect("reader");
    let mut assignment = TopicPartitionList::new();
    assignment
        .add_partition_offset(output, 0, Offset::Beginning)
        .expect("assignment");
    reader.assign(&assignment).expect("assign");
    reader
}

/// Runs the pipeline over [`RECORDS`] inputs while the proxy applies `fault` to a commit,
/// with transactions that live `transaction_time`.
// A test drives the app on its own task; the app's cold path carries no Send.
#[allow(clippy::future_not_send)]
async fn run(
    url: &str,
    fault: Fault,
    script: Script,
    until: Until,
    transaction_time: Duration,
) -> Outcome {
    let (input, output) = (unique("commit-in"), unique("commit-out"));
    let (group, pipeline) = (unique("commit-group"), unique("commit-pipeline"));
    create_topic(url, &input).await;
    create_topic(url, &output).await;
    // A refusal needs a commit before it, so its run holds the other inputs back. A seek back
    // needs that commit too: the seek is from the second record.
    let held_back = if until == Until::HandlerWaits {
        Some(1..2)
    } else {
        (matches!(fault, Fault::Refuse)
            || matches!(script, Script::SeekBack | Script::SeekBackThenRetry))
        .then_some(1..RECORDS)
    };
    // A shutdown run has one input: a second delivery would wait in its publish for the next
    // window, and the service's drain waits for that handler.
    let one = until != Until::Quiet || script == Script::ReplayCommitted;
    let inputs_at_once = if one { 1 } else { RECORDS };
    let first = held_back.as_ref().map_or(inputs_at_once, |rest| rest.start);
    seed(url, &input, 0..first);

    let (proxy, address) = Proxy::start(url, fault, &pipeline);
    let source = KafkaTopic::new(&input)
        .group(&group)
        .start(StartOffset::Earliest)
        .commit(Commit::Transactional(pipeline.clone()));
    let delivered = Arc::new(Mutex::new(Vec::new()));
    let seeker = Arc::new(Mutex::new(None::<KafkaSeeker>));
    let refusals = Arc::new(Mutex::new(Vec::new()));
    let state = Forwarding {
        output: output.clone(),
        script,
        delivered: Arc::clone(&delivered),
        seeker: Arc::clone(&seeker),
        refusals: Arc::clone(&refusals),
    };
    let broker = KafkaBroker::new([address]);
    let app = RustStream::new(AppInfo::new("forwarder", "0.0.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(state))
        .with_broker(broker, |b| {
            b.include(
                forward
                    .map_source(|_| source)
                    .workers_by_key(NonZeroUsize::MIN),
            )
            .out(
                Forwarded,
                KafkaEosPublish::new(pipeline).transaction_timeout(transaction_time),
            )
            .build()
        });

    let reader = output_reader(url, &output);
    let mut ids = Vec::new();
    let mut offset_requests = 0;
    let mut stopped = Instant::now();
    let (cluster, inputs) = (url.to_owned(), input.clone());
    let committed_to_end = committed_to_end(url, &group, &input, if one { 1 } else { RECORDS });
    let noted = Arc::clone(&delivered);
    let watch = async {
        let runtime = Handle::current();
        let on_first = move || {
            if let Some(rest) = held_back {
                seed(&cluster, &inputs, rest);
            }
            if script == Script::ReplayCommitted {
                let seeker = seeker
                    .lock()
                    .expect("seeker")
                    .clone()
                    .expect("a delivery came");
                runtime
                    .block_on(seeker.seek(KafkaPosition::offset(0, 0)))
                    .expect("seek back");
            }
        };
        (ids, offset_requests) = task::spawn_blocking(move || {
            read_output(&reader, &proxy, until, &noted, committed_to_end, on_first)
        })
        .await
        .expect("reader task");
        stopped = Instant::now();
    };
    timeout(LIMIT, App::run_until(app, watch))
        .await
        .expect("the service stops within the limit")
        .expect("run");
    let shutdown = stopped.elapsed();
    ids.sort_unstable();

    // A run stopped with its commit still open would wait out the transaction to read them.
    let committed = if until == Until::Quiet {
        committed_input(url, &group, &input)
    } else {
        Offset::Invalid
    };
    let delivered = delivered.lock().expect("deliveries").clone();
    let refusals = refusals.lock().expect("refusals").clone();
    Outcome {
        ids,
        committed,
        delivered,
        shutdown,
        offset_requests,
        refusals,
    }
}

/// A commit answered later than one call waits is committed, once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_slow_commit_is_waited_for() {
    let Some(url) = live::url("KAFKA_TEST_URL") else {
        return;
    };
    let outcome = run(
        &url,
        Fault::Hold(Duration::from_secs(5)),
        Script::Forward,
        Until::Quiet,
        Duration::from_secs(60),
    )
    .await;
    assert_eq!(outcome.ids, [0, 1, 2]);
    assert_eq!(outcome.committed, Offset::Offset(3));
}

/// A commit held past the transaction's own time is not redone beside itself. It needs a
/// coordinator that does not abort the timed out transaction first, which the stand's cleanup
/// interval sees to.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_commit_outlasting_its_transaction_doubles_nothing() {
    let Some(url) = live::url("KAFKA_TEST_URL") else {
        return;
    };
    let outcome = run(
        &url,
        Fault::Hold(Duration::from_secs(6)),
        Script::Forward,
        Until::Quiet,
        Duration::from_secs(3),
    )
    .await;
    assert_eq!(
        outcome.ids,
        [0, 1, 2],
        "nothing came out: the coordinator aborted first, so the cluster's \
         transaction.abort.timed.out.transaction.cleanup.interval.ms is below the hold"
    );
    assert_eq!(outcome.committed, Offset::Offset(3));
}

/// A refused commit is redone from the offsets the group has committed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_commit_is_redone_once() {
    let Some(url) = live::url("KAFKA_TEST_URL") else {
        return;
    };
    let outcome = run(
        &url,
        Fault::Refuse,
        Script::Forward,
        Until::Quiet,
        Duration::from_secs(60),
    )
    .await;
    assert_eq!(outcome.ids, [0, 1, 2]);
    assert_eq!(outcome.committed, Offset::Offset(3));
}

/// A window that aborts after a seek back replays from the sought record: the first record's
/// output is there twice, once from before the seek and once from the replay.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_aborted_window_after_a_seek_back_reads_from_the_sought_position() {
    let Some(url) = live::url("KAFKA_TEST_URL") else {
        return;
    };
    let outcome = run(
        &url,
        Fault::Hold(Duration::ZERO),
        Script::SeekBackThenRetry,
        Until::Quiet,
        Duration::from_secs(60),
    )
    .await;
    assert_eq!(outcome.ids, [0, 0, 1, 2]);
    assert_eq!(outcome.committed, Offset::Offset(3));
}

/// The same when the replayed window's commit is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_commit_after_a_seek_back_reads_from_the_sought_position() {
    let Some(url) = live::url("KAFKA_TEST_URL") else {
        return;
    };
    let outcome = run(
        &url,
        Fault::Refuse,
        Script::SeekBack,
        Until::Quiet,
        Duration::from_secs(60),
    )
    .await;
    assert_eq!(outcome.ids, [0, 0, 1, 2]);
    assert_eq!(outcome.committed, Offset::Offset(3));
}

/// A commit whose answer is lost to a fenced producer, though the cluster applied it: the window
/// counts as committed, so each result is there once and nothing is delivered again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lost_answer_of_an_applied_commit_delivers_nothing_again() {
    let Some(url) = live::url("KAFKA_TEST_URL") else {
        return;
    };
    let outcome = run(
        &url,
        Fault::Lose {
            applied: true,
            commit: 0,
        },
        Script::Forward,
        Until::Quiet,
        Duration::from_secs(60),
    )
    .await;
    assert!(!outcome.ids.is_empty(), "{:?}", outcome.delivered);
    assert_eq!(
        outcome.committed,
        Offset::Offset(i64::try_from(outcome.ids.len()).expect("few"))
    );
    for id in &outcome.ids {
        let times = outcome.delivered.iter().filter(|seen| *seen == id).count();
        assert_eq!(times, 1, "{:?}", outcome.delivered);
    }
}

/// The same with the commit never applied: the window is delivered again, and each result is
/// there once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lost_commit_is_delivered_again() {
    let Some(url) = live::url("KAFKA_TEST_URL") else {
        return;
    };
    let outcome = run(
        &url,
        Fault::Lose {
            applied: false,
            commit: 0,
        },
        Script::Forward,
        Until::Quiet,
        Duration::from_secs(60),
    )
    .await;
    // The dead producer is followed by one under a derived id, which takes the replay.
    assert_eq!(outcome.ids, [0, 1, 2]);
    assert_eq!(outcome.committed, Offset::Offset(3));
    let firsts = outcome.delivered.iter().filter(|seen| **seen == 0).count();
    assert_eq!(firsts, 2, "{:?}", outcome.delivered);
}

/// How long a service whose commit or whose question about it is unanswered may take to stop.
const STOPS_WITHIN: Duration = Duration::from_secs(5);

/// Shutdown does not wait for a commit that is not answered when no handler waits on the window.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_ends_an_unanswered_commit_with_no_handler_waiting() {
    let Some(url) = live::url("KAFKA_TEST_URL") else {
        return;
    };
    let outcome = run(
        &url,
        Fault::Hold(Duration::from_secs(40)),
        Script::Forward,
        Until::CommitHeld,
        Duration::from_secs(60),
    )
    .await;
    println!("shutdown took {:?}", outcome.shutdown);
    assert!(outcome.shutdown < STOPS_WITHIN, "{:?}", outcome.shutdown);
}

/// A handler waiting to publish behind an unanswered commit is refused after the transaction's
/// time, so the service stops.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_ends_a_publish_waiting_on_an_unanswered_commit() {
    let Some(url) = live::url("KAFKA_TEST_URL") else {
        return;
    };
    let transaction_time = Duration::from_secs(5);
    let outcome = run(
        &url,
        Fault::Hold(Duration::from_secs(3600)),
        Script::Forward,
        Until::HandlerWaits,
        transaction_time,
    )
    .await;
    println!("shutdown took {:?}", outcome.shutdown);
    assert!(
        outcome.shutdown < transaction_time + STOPS_WITHIN,
        "{:?}",
        outcome.shutdown
    );
    assert!(
        matches!(&outcome.refusals[..], [refused] if refused.contains("TransactionOutcomeUnknown")),
        "{:?}",
        outcome.refusals
    );
}

/// While the group's offsets cannot be read the window stays closed: nothing is delivered
/// again, they are asked for about once a second, and shutdown ends the wait.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unanswered_question_is_asked_at_a_pace_until_shutdown() {
    let Some(url) = live::url("KAFKA_TEST_URL") else {
        return;
    };
    let outcome = run(
        &url,
        Fault::LoseAndMute,
        Script::Forward,
        Until::OffsetsMuted,
        Duration::from_secs(60),
    )
    .await;
    println!(
        "{} requests, shutdown took {:?}",
        outcome.offset_requests, outcome.shutdown
    );
    let firsts = outcome.delivered.iter().filter(|seen| **seen == 0).count();
    assert_eq!(firsts, 1, "{:?}", outcome.delivered);
    assert!(
        (1..=12).contains(&outcome.offset_requests),
        "{} requests in {MUTED:?}",
        outcome.offset_requests
    );
    assert!(outcome.shutdown < STOPS_WITHIN, "{:?}", outcome.shutdown);
}

/// Replays a committed record and loses the replay's commit, so the group holds the offset that
/// commit sends whether or not it went through.
#[allow(clippy::future_not_send)] // as `run`
async fn lose_the_commit_of_a_replay(url: &str, applied: bool) -> Outcome {
    run(
        url,
        Fault::Lose { applied, commit: 1 },
        Script::ReplayCommitted,
        Until::Quiet,
        Duration::from_secs(60),
    )
    .await
}

/// The replay's commit went through: its output is there, and it is not delivered a third time.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_applied_replay_at_an_offset_already_committed_counts_as_committed() {
    let Some(url) = live::url("KAFKA_TEST_URL") else {
        return;
    };
    let outcome = lose_the_commit_of_a_replay(&url, true).await;
    assert_eq!(outcome.ids, [0, 0]);
    assert_eq!(outcome.delivered, [0, 0]);
    assert_eq!(outcome.committed, Offset::Offset(1));
}

/// The replay's commit did not: the record is delivered again, though the group's offset is the
/// one that commit sent.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lost_replay_at_an_offset_already_committed_is_delivered_again() {
    let Some(url) = live::url("KAFKA_TEST_URL") else {
        return;
    };
    let outcome = lose_the_commit_of_a_replay(&url, false).await;
    // The first output and the replayed one, which the replaced producer commits.
    assert_eq!(outcome.ids, [0, 0]);
    assert_eq!(outcome.delivered, [0, 0, 0]);
    assert_eq!(outcome.committed, Offset::Offset(1));
}
