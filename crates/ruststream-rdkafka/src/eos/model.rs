//! A model of an exactly-once service: one pipeline, a single and a batched subscription of two
//! partitions each, whose handlers the test plays, and a generator of the orders in which
//! publishes, commits, repositions, rebalances and failures meet. The runtime's part of a capped
//! `retry()` is played too: the record is requeued below the cap, and at it rejected and copied to
//! a dead letter. `KAFKA_EOS_MODEL_CASES` asks for a longer run.

use ruststream::FromFramework;
use std::{
    cell::Cell,
    collections::{BTreeMap, BTreeSet},
    env,
    future::poll_fn,
    mem,
    num::NonZeroU32,
    pin::pin,
    sync::{
        Arc, Mutex, MutexGuard,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
};

use futures::StreamExt as _;
use proptest::{
    collection::vec,
    prelude::*,
    test_runner::{Config, TestCaseError, TestRunner},
};
use ruststream::{
    BatchStream as _, BatchSubscriber as _, BuildBatchContext as _, IncomingMessage as _,
    OutgoingMessage, PublishPolicy as _, Publisher as _, RetryDeclaration, Seekable as _,
    Seeker as _, Settle as _, Str, Subscriber as _, SubscriptionSource as _,
    TransactionalPublisher as _, nonzero, runtime::RETRY_COUNT_HEADER, testing::InProcess as _,
};
use tokio::{
    runtime, spawn,
    sync::{mpsc, oneshot},
    task::JoinHandle,
    time::{Duration, sleep},
};

use super::{EosPipeline, KafkaEosPublish, Phase, PipelineInner};
use crate::{
    Commit, EosOptions, KafkaBroker, KafkaError, KafkaMessage, KafkaOptions, KafkaPosition,
    KafkaPublish, KafkaPublisher, KafkaSeeker, KafkaSubscriber, KafkaTopic, StartOffset,
    broker::ConnectedKafkaBroker, context::KafkaBatchContext, publisher::batches::OVERSIZED,
};

const PARTITIONS: i32 = 2;
const RECORDS: i64 = 3;
const TRANSACTION: Duration = Duration::from_secs(5);
/// The single subscription and the batched one: each reads the topic of its name in its own group.
const TOPICS: [&str; 2] = ["a", "b"];
const BATCHED: usize = 1;
/// The cap both subscriptions declare: `max_attempts(3)`.
const CAP: u64 = 3;
const MAX_ATTEMPTS: NonZeroU32 = nonzero!(3u32);
const DEAD: &str = "dead";

/// A commit whose answer the test keeps: it went through, or it is going to fail.
pub(super) struct Answer {
    given: oneshot::Receiver<()>,
    done: bool,
}

impl Answer {
    /// A commit that fails at once.
    pub(super) fn failed() -> Self {
        Self {
            given: oneshot::channel().1,
            done: false,
        }
    }

    /// A commit that goes through and is answered once the sender says so.
    pub(super) fn kept() -> (Self, oneshot::Sender<()>) {
        let (sender, given) = oneshot::channel();
        (Self { given, done: true }, sender)
    }
}

/// What [`super::commit_answered`] answers instead of asking, where an answer is kept.
pub(super) async fn kept_answer(inner: &PipelineInner) -> Option<Result<(), KafkaError>> {
    let kept = inner.answer.lock().expect("answer mutex poisoned").take()?;
    if kept.done {
        let answer = inner.publisher.commit().await;
        let _ = kept.given.await;
        return Some(answer);
    }
    let _ = kept.given.await;
    let _ = inner.publisher.abort().await;
    Some(Err(KafkaError::Publish("the commit failed".into())))
}

#[derive(Debug, Clone, Copy)]
enum Action {
    /// Publishes and acknowledges, which the core does whether the publish failed or not.
    Publish,
    /// Publishes and answers `retry()`. At the cap the dead letter may be `refused`.
    Retry { refused: bool },
    /// Publishes to a destination the cluster refuses, and answers `retry()`.
    FailRetry { refused: bool },
    /// Publishes a record the cluster takes no batch with, and answers `retry()`.
    Oversized,
    /// Publishes and answers `drop()`.
    Drop,
    /// Publishes to a destination the cluster refuses, and answers `drop()`.
    FailDrop,
    /// Settles without a publish: the handler gives the input up.
    Skip,
    /// Publishes to a destination the cluster refuses, and acknowledges.
    Fail,
    /// Publishes through a pipeline that does not commit the subscription, and acknowledges.
    Foreign,
    /// Publishes through both, as a handler with two outputs does.
    Both,
    /// Publishes, and takes this many milliseconds before it settles.
    Slow(u64),
    /// Takes this many milliseconds, publishes, and answers `retry()` where that was refused: a
    /// handler still at work when another record's failure aborts the window.
    Late(u64),
    /// Does what the record itself always does, whatever delivery it is (see [`liveness`]).
    Standing(liveness::Standing),
}

mod liveness;

#[derive(Debug, Clone, Copy)]
enum Event {
    Handle(usize, Action),
    /// The next commit is not answered until [`Event::Answer`].
    KeepAnswer {
        done: bool,
    },
    Answer,
    Seek {
        subscription: usize,
        partition: i32,
        offset: i64,
    },
    /// A second member joins the group and takes a partition over.
    Revoke(usize),
    GiveBack(usize),
    /// No transaction begins until [`Event::BeginWorks`].
    BeginFails,
    BeginWorks,
    /// The subscription closes, once its handler is done, and opens again.
    Reopen(usize),
    /// The clock moves, in milliseconds.
    Wait(u64),
}

fn event() -> impl Strategy<Value = Event> {
    let subscription = 0..TOPICS.len();
    let action = prop_oneof![
        8 => Just(Action::Publish),
        3 => prop::bool::weighted(0.15).prop_map(|refused| Action::Retry { refused }),
        2 => prop::bool::weighted(0.15).prop_map(|refused| Action::FailRetry { refused }),
        2 => Just(Action::Oversized),
        1 => Just(Action::Drop),
        1 => Just(Action::FailDrop),
        1 => Just(Action::Skip),
        1 => Just(Action::Fail),
        1 => Just(Action::Foreign),
        1 => Just(Action::Both),
        2 => prop_oneof![Just(150), Just(15_000)].prop_map(Action::Slow),
        2 => prop_oneof![Just(20), Just(150)].prop_map(Action::Late),
    ];
    prop_oneof![
        12 => (subscription.clone(), action)
            .prop_map(|(subscription, action)| Event::Handle(subscription, action)),
        3 => any::<bool>().prop_map(|done| Event::KeepAnswer { done }),
        3 => Just(Event::Answer),
        3 => (subscription.clone(), 0..PARTITIONS, 0..RECORDS).prop_map(
            |(subscription, partition, offset)| Event::Seek {
                subscription,
                partition,
                offset,
            }
        ),
        1 => subscription.clone().prop_map(Event::Revoke),
        1 => subscription.clone().prop_map(Event::GiveBack),
        1 => subscription.prop_map(Event::Reopen),
        1 => Just(Event::BeginFails),
        1 => Just(Event::BeginWorks),
        4 => prop_oneof![Just(20), Just(150), Just(15_000)].prop_map(Event::Wait),
    ]
}

/// An input record: its subscription, partition and offset.
type Input = (usize, i32, i64);

fn name((subscription, partition, offset): Input) -> String {
    format!("{}{partition}@{offset}", TOPICS[subscription])
}

fn parse(name: &str) -> Input {
    let (place, offset) = name.split_once('@').expect("an input's name");
    let (topic, partition) = place.split_at(1);
    (
        TOPICS
            .iter()
            .position(|known| *known == topic)
            .expect("a topic"),
        partition.parse().expect("a partition"),
        offset.parse().expect("an offset"),
    )
}

/// What the handlers did, and what happened to them.
#[derive(Default)]
struct Notes {
    /// The inputs a handler gave up or a seek passed: they need no result.
    excused: BTreeSet<Input>,
    /// The first input of a partition that a refusal of a foreign pipeline, or of a batch with
    /// a held record, named: the partition is held from it on until a restart.
    held: BTreeMap<(usize, i32), i64>,
    /// The first invariant a handler saw broken: a refusal as held that no entry of `held`
    /// accounts for, an attempt past the cap, or one other than the failures of its own and the
    /// handler's own `retry()` account for.
    broken: Option<String>,
    /// The attempt each input is handled at next, with the reading that says so: the
    /// subscription's tracker and its last seek or revoke of the partition. A count starts over
    /// with either, and with nothing else; a `retry()` below the cap raises it by one, unless the
    /// delivery's publish was refused only as superseded.
    attempts: BTreeMap<Input, ((u64, u64), u64)>,
    /// Inputs whose handler published and then answered `retry()` at the cap: they have their
    /// result and their dead letter.
    both: BTreeSet<Input>,
    /// Inputs whose dead letter has gone out: the reading it was in and the generation of the
    /// partition then. No replay after it hands the record to a handler.
    lettered: BTreeMap<Input, ((u64, u64), u64)>,
    /// Records given up after their own publish failed, by `drop()` or at the cap, each with
    /// the reading it was in: no handler runs them again in it.
    given_up: BTreeMap<Input, (u64, u64)>,
    /// What happened, for the failure report.
    log: Vec<String>,
}

type Shared = Arc<Mutex<Notes>>;

fn lock(notes: &Shared) -> MutexGuard<'_, Notes> {
    notes.lock().expect("notes mutex poisoned")
}

/// The pipeline the subscriptions commit by, and one that commits none of them.
#[derive(Clone)]
struct Pipelines {
    own: Arc<EosPipeline>,
    foreign: Arc<EosPipeline>,
    /// Publishes the dead letters, outside the transaction, as the runtime does.
    dead: KafkaPublisher,
}

/// The dispatch loop of one subscription, as the core runs it: it takes the next delivery only
/// once the handler has settled the last one. The test says when, and what the handler answers.
struct Worker {
    actions: mpsc::Sender<Action>,
    /// Set while the handler has a delivery.
    busy: Arc<AtomicBool>,
    /// Deliveries handled so far.
    handled: Arc<AtomicUsize>,
    task: JoinHandle<()>,
}

impl Worker {
    fn start(
        mut subscriber: KafkaSubscriber,
        at: usize,
        pipelines: Pipelines,
        notes: Shared,
    ) -> Self {
        let (actions, mut asked) = mpsc::channel(1);
        let busy = Arc::new(AtomicBool::new(false));
        let handled = Arc::new(AtomicUsize::new(0));
        let (has_one, count) = (Arc::clone(&busy), Arc::clone(&handled));
        let task = spawn(async move {
            macro_rules! handle_each {
                ($next:expr) => {
                    while let Some(action) = asked.recv().await {
                        let records = $next;
                        has_one.store(true, Ordering::SeqCst);
                        handle(&pipelines, at, records, action, &notes).await;
                        count.fetch_add(1, Ordering::SeqCst);
                        has_one.store(false, Ordering::SeqCst);
                    }
                };
            }
            if at == BATCHED {
                let mut batches = pin!(subscriber.batches(ruststream::nonzero!(2)));
                handle_each!({
                    let mut records = Vec::new();
                    poll_fn(|cx| batches.as_mut().poll_fill(cx, &mut records))
                        .await
                        .expect("open")
                        .expect("readable");
                    records
                });
            } else {
                let mut stream = pin!(subscriber.stream());
                handle_each!(vec![stream.next().await.expect("open").expect("readable")]);
            }
        });
        Self {
            actions,
            busy,
            handled,
            task,
        }
    }

    /// Asks for the next delivery, unless one is already asked for.
    fn ask(&self, action: Action) {
        let _ = self.actions.try_send(action);
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// The reading a record's count belongs to now.
fn reading(record: &KafkaMessage) -> (u64, u64) {
    let tracker = record.tracker();
    (
        tracker.id(),
        tracker.repositioned_at(record.topic(), record.partition()),
    )
}

/// Notes the attempt each record is handled at.
fn note_attempts(records: &[KafkaMessage], inputs: &[Input], notes: &Shared) {
    let mut notes = lock(notes);
    for (record, &input) in records.iter().zip(inputs) {
        let attempt = record.redelivery_count().expect("a transactional delivery");
        let reading = reading(record);
        if let Some(&(lettered_in, then)) = notes.lettered.get(&input)
            && lettered_in == reading
            && record.generations().0 > then
        {
            let seen = format!("{} runs again after its dead letter", name(input));
            notes.broken.get_or_insert(seen);
        }
        if notes.given_up.get(&input) == Some(&reading) {
            let seen = format!("{} runs again after it was given up", name(input));
            notes.broken.get_or_insert(seen);
        }
        let before = match notes.attempts.insert(input, (reading, attempt)) {
            Some((counted_in, before)) if counted_in == reading => before,
            _ => 1,
        };
        if attempt > CAP || attempt != before {
            let seen = format!("{} is at attempt {attempt} after {before}", name(input));
            notes.broken.get_or_insert(seen);
        }
    }
}

/// How the publishes of a delivery answered with `retry()` went.
#[derive(Clone, Copy)]
#[allow(clippy::struct_excessive_bools)] // independent facts about one delivery
struct Outcome {
    /// Every publish was accepted.
    published: bool,
    /// The `retry()` raises the count: a publish failed on its own, or none was refused.
    counts: bool,
    /// A publish of the delivery failed on its own.
    failed: bool,
    /// An `ack()` raises the count: a publish failed on its own.
    acked_counts: bool,
    /// The dead letter the subscription declares.
    dead_letter: Option<&'static str>,
}

/// What the runtime does with a capped `retry()`: below the cap the record is requeued, at it
/// the record is rejected and its copy goes to the dead letter.
async fn retry(
    pipelines: &Pipelines,
    record: KafkaMessage,
    input: Input,
    refused: bool,
    outcome: Outcome,
    notes: &Shared,
) {
    let Outcome {
        published,
        counts,
        failed,
        dead_letter,
        ..
    } = outcome;
    let attempt = record.redelivery_count().expect("a transactional delivery");
    if attempt < CAP {
        let now = reading(&record);
        if counts
            && let Some((counted_in, expected)) = lock(notes).attempts.get_mut(&input)
            && *counted_in == now
        {
            *expected = (attempt + 1).max(*expected);
        }
        record.nack(true).await.expect("requeue");
        return;
    }
    if failed {
        note_given_up(&record, input, notes);
    }
    let Some(dead) = dead_letter else {
        lock(notes).excused.insert(input);
        record.nack(false).await.expect("reject");
        return;
    };
    let mut headers = record.headers().clone();
    headers.insert(Str::from_static(RETRY_COUNT_HEADER), attempt.to_string());
    let reading = reading(&record);
    let generations = record.generations();
    record.nack(false).await.expect("reject");
    // The cluster takes no record this large, so the letter is refused.
    let payload = if refused {
        "x".repeat(2_000_000)
    } else {
        name(input)
    };
    let copy = OutgoingMessage::new(dead, payload.as_bytes()).with_headers(headers);
    let letters = || {
        let publisher = &pipelines.own.inner.publisher;
        let cluster = publisher.state().in_process().expect("in process");
        cluster.published(DEAD).len()
    };
    let before = letters();
    let sent = pipelines
        .dead
        .send(copy, None, FromFramework::__VALUE)
        .await;
    let left = letters() > before;
    let line = match &sent {
        Ok(()) if left => format!("{} dead letter: sent", name(input)),
        Ok(()) => format!("{} dead letter: not sent", name(input)),
        Err(refusal) => format!("{} dead letter: {}", name(input), refusal.error()),
    };
    // Where the record is left to its replay or to a new read position, it has to end there.
    let refused_as_moved = sent
        .as_ref()
        .is_err_and(|refusal| refusal.error().to_string().contains("was not sent"));
    let mut notes = lock(notes);
    // Answered with success and nothing sent: a second letter of a record, or one left to the
    // record's replay.
    let kept_back =
        refused_as_moved || (sent.is_ok() && !left && !notes.lettered.contains_key(&input));
    if !kept_back {
        // The record was being read again already and no publish of the delivery failed, so the
        // replay answers for it.
        if !failed && generations.1 > generations.0 {
            let seen = format!("{} is dead-lettered for a neighbour's abort", name(input));
            notes.broken.get_or_insert(seen);
        }
        notes.lettered.insert(input, (reading, generations.1));
        if published {
            notes.both.insert(input);
        }
        // A dead letter the cluster refuses is logged and lost.
        if sent.is_err() {
            notes.excused.insert(input);
        }
    }
    notes.log.push(line);
    drop(notes);
}

/// Acknowledges a delivery. After a publish of its own failed that is an attempt of the record,
/// and at the cap the record is given up: with a dead letter declared it has exactly one letter,
/// this acknowledgement's own unless another delivery of it has given it up or lettered it.
async fn acknowledge(
    pipelines: &Pipelines,
    record: KafkaMessage,
    input: Input,
    outcome: Outcome,
    notes: &Shared,
) {
    // The inputs whose record this acknowledgement gives up: its reading, and what it owes.
    let mut spent = None;
    if outcome.acked_counts {
        let attempt = record.redelivery_count().expect("a transactional delivery");
        let now = reading(&record);
        if attempt >= CAP {
            let (generation, current) = record.generations();
            if generation >= now.1 {
                let mut notes = lock(notes);
                let first = notes.given_up.get(&input) != Some(&now)
                    && notes.lettered.get(&input).is_none_or(|sent| sent.0 != now);
                let declared = record.tracker().is_dead_letter(DEAD);
                spent = Some((now, current, declared, first));
                notes.given_up.insert(input, now);
                if !declared {
                    notes.excused.insert(input);
                }
            }
        } else if let Some((counted_in, expected)) = lock(notes).attempts.get_mut(&input)
            && *counted_in == now
        {
            *expected = (attempt + 1).max(*expected);
        }
    }
    let letters = || {
        let publisher = &pipelines.own.inner.publisher;
        let cluster = publisher.state().in_process().expect("in process");
        cluster
            .published(DEAD)
            .iter()
            .filter(|sent| parse(&String::from_utf8_lossy(sent.payload())) == input)
            .count()
    };
    let before = letters();
    record.ack().await.expect("ack");
    let Some((reading, generation, declared, first)) = spent else {
        return;
    };
    let arrived = letters() - before;
    let owed = usize::from(declared && first);
    let mut notes = lock(notes);
    if arrived != owed {
        let seen = format!(
            "{} has {arrived} letters for its acknowledgement, {owed} owed",
            name(input)
        );
        notes.broken.get_or_insert(seen);
    }
    if arrived > 0 {
        notes.lettered.insert(input, (reading, generation));
        if outcome.published {
            notes.both.insert(input);
        }
        notes
            .log
            .push(format!("{} dead letter: sent at its ack", name(input)));
    }
    drop(notes);
}

/// Notes a record that `drop()` gives up: its own publish failed, and no seek or revoke has
/// gone by since it was read.
fn note_given_up(record: &KafkaMessage, input: Input, notes: &Shared) {
    let reading = reading(record);
    if record.generations().0 >= reading.1 {
        lock(notes).given_up.insert(input, reading);
    }
}

/// Notes what the publishes of a delivery asked of the partitions and of the results.
fn note_published(
    inputs: &[Input],
    payload: &str,
    action: Action,
    sent: &[Result<(), String>],
    notes: &Shared,
) {
    let mut notes = lock(notes);
    let foreign =
        matches!(action, Action::Foreign | Action::Both) && sent.last().is_some_and(Result::is_err);
    // A batch with a held record holds every partition it came from, and nothing else is
    // refused as held.
    let behind_held = sent
        .iter()
        .filter_map(|result| result.as_ref().err())
        .any(|refused| refused.contains("is held at offset"));
    let founded = inputs.iter().any(|&(at, partition, offset)| {
        let from = notes.held.get(&(at, partition));
        from.is_some_and(|from| offset >= *from)
    });
    if behind_held && !founded {
        let seen = format!("{payload} is refused as held, and nothing holds it");
        notes.broken.get_or_insert(seen);
    }
    if foreign || behind_held {
        for &(at, partition, offset) in inputs {
            let from = notes.held.entry((at, partition)).or_insert(offset);
            *from = offset.min(*from);
        }
    }
    if matches!(action, Action::Drop | Action::FailDrop) {
        notes.excused.extend(inputs.iter().copied());
    }
    if let Action::Standing(standing) = action {
        let dropped = inputs.iter().copied();
        notes
            .excused
            .extend(dropped.filter(|&input| standing.fate(input) == liveness::Fate::Drop));
    }
    notes.log.push(format!("{payload} {action:?}: {sent:?}"));
    drop(notes);
}

/// Whether the publishes `sent` of a delivery went, and what its `action` declares. A batch
/// refused with other records in it (`company`) is nobody's attempt.
fn judge(action: Action, sent: &[Result<(), String>], company: bool) -> Outcome {
    let published = sent.iter().all(Result::is_ok);
    // By the text, which the code must not do: a refusal as superseded, or because no
    // transaction took the publish.
    let refusals = sent.iter().filter_map(|result| result.as_ref().err());
    let superseded = |refused: &&String| {
        refused.contains("superseded by its replay")
            || refused.contains("has gone back")
            || refused.contains("PurgeQueue")
            || (company && refused.contains("MessageSizeTooLarge"))
    };
    let unopened = |refused: &&String| {
        refused.contains("a transaction is already open")
            || refused.contains("was sent but not answered")
    };
    let counts = refusals.clone().next().is_none()
        || refusals
            .clone()
            .any(|refused| !superseded(&refused) && !unopened(&refused));
    // Its own failure, which is what `drop()` gives the record up for.
    let failed = refusals
        .clone()
        .any(|refused| !superseded(&refused) && !refused.contains("is held at offset"));
    let acked_counts = refusals.clone().any(|refused| {
        !superseded(&refused)
            && !unopened(&refused)
            && !refused.contains("is held at offset")
            && !refused.contains("does not belong to the exactly-once pipeline")
    });
    Outcome {
        published,
        counts,
        failed,
        acked_counts,
        dead_letter: match action {
            Action::Standing(standing) => standing.dead_letter(),
            _ => Some(DEAD),
        },
    }
}

async fn handle(
    pipelines: &Pipelines,
    at: usize,
    records: Vec<KafkaMessage>,
    action: Action,
    notes: &Shared,
) {
    let inputs: Vec<Input> = records
        .iter()
        .map(|record| (at, record.partition(), record.offset()))
        .collect();
    note_attempts(&records, &inputs, notes);
    let payload = inputs
        .iter()
        .map(|input| name(*input))
        .collect::<Vec<_>>()
        .join(" ");
    let position = if at == BATCHED {
        KafkaBatchContext::build(&records[0]).position()
    } else {
        records[0].record_position()
    };
    let publish = async |pipeline: &EosPipeline, destination: &str| {
        let options = EosOptions::default().source(position.clone());
        pipeline
            .send(
                OutgoingMessage::new(destination, payload.as_bytes()),
                Some(&options),
                FromFramework::__VALUE,
            )
            .await
            .map(drop)
            .map_err(|err| err.to_string())
    };
    if let Action::Late(millis) = action {
        sleep(Duration::from_millis(millis)).await;
    }
    let sent = match action {
        Action::Skip => {
            lock(notes).excused.extend(inputs.iter().copied());
            vec![]
        }
        Action::Publish
        | Action::Retry { .. }
        | Action::Drop
        | Action::Slow(_)
        | Action::Late(_) => {
            vec![publish(&pipelines.own, "out").await]
        }
        Action::Oversized => vec![publish(&pipelines.own, OVERSIZED).await],
        Action::Fail | Action::FailRetry { .. } | Action::FailDrop => {
            vec![publish(&pipelines.own, "no such topic").await]
        }
        Action::Standing(standing) => {
            vec![publish(&pipelines.own, standing.destination(&inputs)).await]
        }
        Action::Foreign => vec![publish(&pipelines.foreign, "out").await],
        Action::Both => vec![
            publish(&pipelines.own, "out").await,
            publish(&pipelines.foreign, "out").await,
        ],
    };
    note_published(&inputs, &payload, action, &sent, notes);
    if let Action::Slow(millis) = action {
        sleep(Duration::from_millis(millis)).await;
    }
    let company = pipelines
        .own
        .inner
        .publisher
        .batches()
        .refused_in_company(&payload);
    let outcome = judge(action, &sent, company);
    for (record, input) in records.into_iter().zip(inputs) {
        match action {
            Action::Oversized => {
                retry(pipelines, record, input, false, outcome, notes).await;
            }
            Action::Retry { refused } | Action::FailRetry { refused } => {
                retry(pipelines, record, input, refused, outcome, notes).await;
            }
            Action::Late(_) if !outcome.published => {
                retry(pipelines, record, input, false, outcome, notes).await;
            }
            Action::Standing(standing) => {
                standing
                    .settle(pipelines, record, input, outcome, notes)
                    .await;
            }
            Action::Drop | Action::FailDrop => {
                if outcome.failed {
                    note_given_up(&record, input, notes);
                }
                record.nack(false).await.expect("reject");
            }
            _ => acknowledge(pipelines, record, input, outcome, notes).await,
        }
    }
}

/// One subscription as it runs.
struct Subscription {
    seeker: KafkaSeeker,
    worker: Worker,
    reopened: bool,
}

struct World {
    broker: ConnectedKafkaBroker,
    pipelines: Pipelines,
    subscriptions: Vec<Subscription>,
    /// The second members of the groups that lost a partition to one.
    intruders: [Option<KafkaSubscriber>; 2],
    kept: Option<oneshot::Sender<()>>,
    /// Set while the test holds the producer's transaction, so that none begins.
    taken: bool,
    /// The subscriptions declare a dead letter.
    letter: bool,
    /// Inputs a seek or a rebalance asked to read again: they may have more than one result.
    again: BTreeSet<Input>,
    notes: Shared,
}

async fn pair(broker: &ConnectedKafkaBroker, id: &str) -> Arc<EosPipeline> {
    let pipeline = KafkaEosPublish::new(id)
        .commit_interval(Duration::from_millis(100))
        .transaction_timeout(TRANSACTION)
        .pair(broker)
        .await
        .expect("pair");
    Arc::new(pipeline)
}

fn partitions() -> impl Iterator<Item = (usize, i32)> {
    (0..TOPICS.len()).flat_map(|at| (0..PARTITIONS).map(move |partition| (at, partition)))
}

impl World {
    async fn start() -> Self {
        Self::start_with(true).await
    }

    async fn start_with(letter: bool) -> Self {
        let broker = KafkaBroker::new(["localhost:9092"])
            .connect_in_process()
            .await
            .expect("connect in process");
        let cluster = broker.state().in_process().expect("in process");
        let producer = KafkaPublish::default()
            .pair(&broker)
            .await
            .expect("pair a producer");
        for (at, topic) in TOPICS.iter().enumerate() {
            cluster.create_partitioned(topic, PARTITIONS as usize);
            for partition in 0..PARTITIONS {
                for offset in 0..RECORDS {
                    let payload = name((at, partition, offset));
                    producer
                        .send(
                            OutgoingMessage::new(topic, payload.as_bytes()),
                            Some(&KafkaOptions::default().partition(partition)),
                            FromFramework::__VALUE,
                        )
                        .await
                        .expect("publish an input");
                }
            }
        }
        let own = pair(&broker, "model").await;
        own.inner.publisher.batches().turn_on();
        let pipelines = Pipelines {
            own,
            foreign: pair(&broker, "foreign").await,
            dead: producer,
        };
        let mut world = Self {
            broker,
            pipelines,
            subscriptions: Vec::new(),
            intruders: [None, None],
            kept: None,
            taken: false,
            letter,
            again: BTreeSet::new(),
            notes: Shared::default(),
        };
        world.open().await;
        world
    }

    async fn open(&mut self) {
        for at in 0..TOPICS.len() {
            let subscription = self.subscribe(at).await;
            self.subscriptions.push(subscription);
        }
    }

    async fn subscribe(&self, at: usize) -> Subscription {
        let subscriber = KafkaTopic::new(TOPICS[at])
            .group(TOPICS[at])
            .start(StartOffset::Earliest)
            .commit(Commit::Transactional("model".to_owned()))
            .declare_retry(&if self.letter {
                RetryDeclaration::new()
                    .with_max_attempts(MAX_ATTEMPTS)
                    .with_dead_letter(DEAD)
            } else {
                RetryDeclaration::new().with_max_attempts(MAX_ATTEMPTS)
            })
            .subscribe(&self.broker)
            .await
            .expect("subscribe");
        let seeker = subscriber.seeker();
        let worker = Worker::start(
            subscriber,
            at,
            self.pipelines.clone(),
            Arc::clone(&self.notes),
        );
        Subscription {
            seeker,
            worker,
            reopened: false,
        }
    }

    async fn reopen(&mut self, at: usize) {
        let worker = &mut self.subscriptions[at].worker;
        while worker.busy.load(Ordering::SeqCst) {
            sleep(Duration::from_millis(10)).await;
        }
        worker.task.abort();
        let _ = (&mut worker.task).await;
        // What the old subscription had not committed is read again, letters sent for it or not.
        self.read_again(at);
        // The hold goes with the subscription that took it.
        lock(&self.notes).held.retain(|held, _| held.0 != at);
        self.subscriptions[at] = self.subscribe(at).await;
        self.subscriptions[at].reopened = true;
    }

    async fn apply(&mut self, event: Event) {
        self.note(format!("-- {event:?}"));
        match event {
            Event::Handle(at, action) => self.subscriptions[at].worker.ask(action),
            Event::KeepAnswer { done } => {
                if self.kept.as_ref().is_none_or(oneshot::Sender::is_closed) {
                    let (answer, given) = oneshot::channel();
                    *self.answer_slot() = Some(Answer { given, done });
                    self.kept = Some(answer);
                }
            }
            Event::Answer => self.answer(),
            Event::Seek {
                subscription,
                partition,
                offset,
            } => {
                let to = KafkaPosition::topic_offset(TOPICS[subscription], partition, offset);
                // Before its first delivery a reopened subscription keeps a seek for its
                // assignment, and fails there where the partition went to another member.
                let one = &self.subscriptions[subscription];
                if one.reopened && one.worker.handled.load(Ordering::SeqCst) == 0 {
                    return;
                }
                // Refused where the partition is another member's now.
                if self.subscriptions[subscription]
                    .seeker
                    .seek(to)
                    .await
                    .is_ok()
                {
                    let input = |at| (subscription, partition, at);
                    lock(&self.notes).excused.extend((0..offset).map(input));
                    self.again.extend((offset..RECORDS).map(input));
                }
            }
            Event::Revoke(at) => {
                if self.intruders[at].is_none() {
                    self.read_again(at);
                    let intruder = KafkaTopic::new(TOPICS[at])
                        .group(TOPICS[at])
                        .start(StartOffset::Earliest)
                        .subscribe(&self.broker)
                        .await
                        .expect("join");
                    self.intruders[at] = Some(intruder);
                }
            }
            Event::GiveBack(at) => {
                if self.intruders[at].is_some() {
                    self.read_again(at);
                    self.intruders[at] = None;
                }
            }
            Event::BeginFails => {
                let phase = self
                    .pipelines
                    .own
                    .inner
                    .window
                    .lock()
                    .expect("window")
                    .phase;
                if !self.taken && phase == Phase::Idle {
                    self.taken = self.pipelines.own.inner.publisher.begin().await.is_ok();
                }
            }
            Event::BeginWorks => self.free_the_producer().await,
            Event::Reopen(at) => self.reopen(at).await,
            Event::Wait(millis) => sleep(Duration::from_millis(millis)).await,
        }
        sleep(Duration::from_millis(1)).await;
    }

    /// A rebalance or a restart reads the uncommitted records of the subscription again.
    fn read_again(&mut self, at: usize) {
        for partition in 0..PARTITIONS {
            let from = self.committed(at, partition);
            self.again
                .extend((from..RECORDS).map(|offset| (at, partition, offset)));
        }
    }

    async fn free_the_producer(&mut self) {
        if mem::take(&mut self.taken) {
            let _ = self.pipelines.own.inner.publisher.abort().await;
        }
    }

    fn answer_slot(&self) -> MutexGuard<'_, Option<Answer>> {
        self.pipelines
            .own
            .inner
            .answer
            .lock()
            .expect("answer mutex")
    }

    fn answer(&mut self) {
        if let Some(kept) = self.kept.take() {
            let _ = kept.send(());
        }
        *self.answer_slot() = None;
    }

    fn note(&self, line: String) {
        lock(&self.notes).log.push(line);
    }

    /// How many committed results each input has.
    fn results(&self) -> BTreeMap<Input, usize> {
        let cluster = self.broker.state().in_process().expect("in process");
        let mut results = BTreeMap::new();
        for record in cluster.published("out") {
            for name in String::from_utf8_lossy(record.payload()).split(' ') {
                *results.entry(parse(name)).or_insert(0) += 1;
            }
        }
        results
    }

    /// How many dead letters each input has.
    fn dead_letters(&self) -> BTreeMap<Input, usize> {
        let cluster = self.broker.state().in_process().expect("in process");
        let mut letters = BTreeMap::new();
        for record in cluster.published(DEAD) {
            let input = parse(&String::from_utf8_lossy(record.payload()));
            *letters.entry(input).or_insert(0) += 1;
        }
        letters
    }

    fn committed(&self, at: usize, partition: i32) -> i64 {
        let cluster = self.broker.state().in_process().expect("in process");
        cluster
            .committed(TOPICS[at], TOPICS[at], partition)
            .unwrap_or(0)
    }

    /// No committed offset stands past an input without a result or a dead letter, and no
    /// handler saw an invariant broken.
    fn check_offsets(&self) -> Result<(), String> {
        let results = self.results();
        let letters = self.dead_letters();
        let broken = lock(&self.notes).broken.clone();
        if let Some(broken) = broken {
            return Err(broken);
        }
        let notes = lock(&self.notes);
        for (at, partition) in partitions() {
            let committed = self.committed(at, partition);
            if let Some(lost) = (0..committed)
                .map(|offset| (at, partition, offset))
                .find(|input| {
                    !results.contains_key(input)
                        && !letters.contains_key(input)
                        && !notes.excused.contains(input)
                })
            {
                return Err(format!(
                    "{}{partition} is committed to {committed}, past {}, which has no result",
                    TOPICS[at],
                    name(lost),
                ));
            }
        }
        Ok(())
    }

    /// Handles everything properly and runs the clock until nothing moves.
    async fn drain(&self) -> Result<(), String> {
        let mut quiet = 0;
        for _ in 0..300 {
            let handled = |subscriptions: &[Subscription]| -> usize {
                let counts = subscriptions.iter().map(|one| &one.worker.handled);
                counts.map(|count| count.load(Ordering::SeqCst)).sum()
            };
            let before = handled(&self.subscriptions);
            for subscription in &self.subscriptions {
                subscription.worker.ask(Action::Publish);
            }
            sleep(Duration::from_millis(200)).await;
            self.check_offsets()?;
            let busy = self
                .subscriptions
                .iter()
                .any(|one| one.worker.busy.load(Ordering::SeqCst));
            quiet = if busy || before != handled(&self.subscriptions) {
                0
            } else {
                quiet + 1
            };
            // Longer than the pause after a failed begin, and once every offset is at the end
            // there is nothing left to wait for.
            let done = partitions().all(|(at, partition)| self.committed(at, partition) == RECORDS);
            if quiet == 15 || (done && quiet == 2) {
                break;
            }
        }
        Ok(())
    }

    /// Every offset reached the end, unless its partition is one of `held`.
    fn check_end(&self, held: &BTreeMap<(usize, i32), i64>) -> Result<(), String> {
        for (at, partition) in partitions() {
            let committed = self.committed(at, partition);
            if committed != RECORDS && !held.contains_key(&(at, partition)) {
                return Err(format!(
                    "{}{partition} stands at {committed} of {RECORDS} after the repair",
                    TOPICS[at],
                ));
            }
        }
        Ok(())
    }

    /// Every input has one result or one dead letter, or an excuse the notes name.
    fn check_results(&self, held: &BTreeMap<(usize, i32), i64>) -> Result<(), String> {
        let results = self.results();
        let letters = self.dead_letters();
        let notes = lock(&self.notes);
        for (at, partition) in partitions() {
            for offset in 0..RECORDS {
                let input = (at, partition, offset);
                let count = results.get(&input).copied().unwrap_or(0);
                let excused = notes.excused.contains(&input)
                    || held
                        .get(&(at, partition))
                        .is_some_and(|from| offset >= *from);
                let dead = letters.get(&input).copied().unwrap_or(0);
                if count == 0 && dead == 0 && !excused {
                    return Err(format!("{} has no result", name(input)));
                }
                if self.again.contains(&input) {
                    continue;
                }
                if count > 1 {
                    return Err(format!("{} has {count} results", name(input)));
                }
                if dead > 1 {
                    return Err(format!("{} has {dead} dead letters", name(input)));
                }
                if count > 0 && dead > 0 && !notes.both.contains(&input) {
                    return Err(format!("{} has a result and a dead letter", name(input)));
                }
            }
        }
        drop(notes);
        Ok(())
    }

    /// Everything is repaired and drained; where a partition is held, the service restarts.
    async fn repair(&mut self) -> Result<(), String> {
        self.note("-- repair".to_owned());
        self.answer();
        self.free_the_producer().await;
        self.intruders = [None, None];
        self.drain().await?;
        let held = lock(&self.notes).held.clone();
        self.check_end(&held)?;
        self.check_results(&held)?;
        if held.is_empty() {
            return Ok(());
        }
        self.note("-- restart".to_owned());
        for at in 0..TOPICS.len() {
            self.read_again(at);
        }
        self.subscriptions.clear();
        sleep(Duration::from_secs(30)).await;
        lock(&self.notes).held.clear();
        self.open().await;
        self.drain().await?;
        self.check_end(&BTreeMap::new())?;
        self.check_results(&BTreeMap::new())
    }
}

async fn run(events: &[Event]) -> Result<(), String> {
    let mut world = World::start().await;
    let mut outcome = Ok(());
    for event in events {
        world.apply(*event).await;
        outcome = world.check_offsets();
        if outcome.is_err() {
            break;
        }
    }
    if outcome.is_ok() {
        outcome = world.repair().await;
    }
    outcome.map_err(|failure| {
        let log = lock(&world.notes).log.join("\n");
        format!("{failure}\n{log}")
    })
}

/// A current-thread runtime whose clock the test moves.
fn on_a_paused_clock(events: &[Event]) -> Result<(), String> {
    let runtime = runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .expect("a runtime");
    runtime.block_on(run(events))
}

/// Replays `events`, an order that once lost an input or left a partition behind.
fn replay(events: &[Event]) {
    if let Err(failure) = on_a_paused_clock(events) {
        panic!("{failure}");
    }
}

/// Seeks `partition` of the subscription back to its beginning.
const fn seek_back(subscription: usize, partition: i32) -> Event {
    Event::Seek {
        subscription,
        partition,
        offset: 0,
    }
}

/// A handler that publishes and keeps answering `retry()` ends with one result and one dead
/// letter.
#[test]
fn a_record_retried_to_the_cap_has_one_dead_letter() {
    use Action::Retry;
    use Event::{Handle, Wait};
    let retry = Retry { refused: false };
    replay(&[
        Handle(0, retry),
        Wait(150),
        Handle(0, retry),
        Wait(150),
        Handle(0, retry),
        Wait(150),
    ]);
}

/// A publish that fails every time takes the record to its dead letter.
#[test]
fn a_record_whose_publish_keeps_failing_is_dead_lettered() {
    use Action::FailRetry;
    use Event::{Handle, Wait};
    let retry = FailRetry { refused: false };
    replay(&[
        Handle(1, retry),
        Wait(150),
        Handle(1, retry),
        Wait(150),
        Handle(1, retry),
        Wait(150),
        Handle(1, retry),
        Wait(150),
    ]);
}

/// A batch refused for one record gone back leaves the others to be read again.
#[test]
fn a_batch_refused_after_a_failed_begin_and_a_seek_leaves_no_part_behind() {
    use Action::Publish;
    use Event::{BeginFails, Handle};
    replay(&[BeginFails, Handle(1, Publish), seek_back(1, 0)]);
}

#[test]
fn a_batch_whose_publish_fails_behind_an_unanswered_commit_leaves_no_part_behind() {
    use Action::{Fail, Publish};
    use Event::{Handle, KeepAnswer, Wait};
    replay(&[
        KeepAnswer { done: false },
        Handle(1, Publish),
        Wait(150),
        seek_back(1, 0),
        Handle(1, Fail),
    ]);
}

/// The other subscription's failure aborts the window while the handler of the second record
/// is at work, so its publish is refused as superseded and its `retry()` counts nothing.
#[test]
fn a_record_at_work_through_a_neighbours_abort_keeps_its_attempt() {
    use Action::{Fail, Late, Publish};
    use Event::{Handle, Wait};
    replay(&[
        Handle(0, Publish),
        Handle(0, Publish),
        // Both partitions of the subscription are in the window now.
        Handle(0, Late(20)),
        Handle(1, Fail),
        Wait(150),
    ]);
}

/// No transaction takes the publish, so the `retry()` behind it is no attempt: the invariant on
/// attempts catches a count that rose.
#[test]
fn a_retry_after_a_failed_begin_raises_nobodys_count() {
    use Event::{BeginFails, BeginWorks, Handle};
    let retried = Handle(0, Action::Retry { refused: false });
    replay(&[
        BeginFails,
        retried,
        retried,
        BeginWorks,
        Handle(0, Action::Publish),
    ]);
}

/// The seek lands on the last record: no later delivery of the partition is left to have it
/// read again.
#[test]
fn a_record_lost_under_a_seek_behind_an_unanswered_commit_is_read_again() {
    use Action::Publish;
    use Event::{Handle, KeepAnswer, Wait};
    replay(&[
        KeepAnswer { done: true },
        Handle(0, Publish),
        Wait(150),
        Event::Seek {
            subscription: 0,
            partition: 1,
            offset: RECORDS - 1,
        },
        Handle(0, Publish),
        Wait(15_000),
    ]);
}

#[test]
fn a_publish_after_a_failed_begin_keeps_its_input() {
    use Action::Publish;
    use Event::{BeginFails, Handle};
    replay(&[BeginFails, Handle(0, Publish)]);
}

#[test]
fn a_hold_fails_the_window_that_could_never_commit() {
    use Action::{Both, Foreign, Publish};
    use Event::Handle;
    replay(&[
        Handle(0, Foreign),
        Handle(0, Both),
        Handle(1, Publish),
        Handle(1, Publish),
    ]);
}

#[test]
fn every_input_has_its_result_whatever_order_the_events_come_in() {
    let cases = env::var("KAFKA_EOS_MODEL_CASES")
        .ok()
        .and_then(|cases| cases.parse().ok())
        .unwrap_or(800);
    let mut runner = TestRunner::new(Config {
        cases,
        source_file: Some(file!()),
        ..Config::default()
    });
    let ran = Cell::new(0_u32);
    let outcome = runner.run(&vec(event(), 1..32), |events| {
        ran.set(ran.get() + 1);
        on_a_paused_clock(&events).map_err(TestCaseError::fail)
    });
    if let Err(failure) = outcome {
        panic!("after {} runs: {failure}", ran.get());
    }
}
