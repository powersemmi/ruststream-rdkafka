//! A model of an exactly-once service: one pipeline, a single and a batched subscription of two
//! partitions each, whose handlers the test plays, and a generator of the orders in which
//! publishes, commits, repositions, rebalances and failures meet. `KAFKA_EOS_MODEL_CASES` asks
//! for a longer run.

use std::{
    cell::Cell,
    collections::{BTreeMap, BTreeSet},
    env,
    future::poll_fn,
    mem,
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
    BatchStream as _, BatchSubscriber as _, BuildBatchContext as _, OutgoingMessage,
    PublishPolicy as _, Publisher as _, Seekable as _, Seeker as _, Settle as _, Subscriber as _,
    SubscriptionSource as _, TransactionalPublisher as _, testing::InProcess as _,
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
    KafkaPublish, KafkaSeeker, KafkaSubscriber, KafkaTopic, StartOffset,
    broker::ConnectedKafkaBroker, context::KafkaBatchContext,
};

const PARTITIONS: i32 = 2;
const RECORDS: i64 = 3;
const TRANSACTION: Duration = Duration::from_secs(5);
/// The single subscription and the batched one: each reads the topic of its name in its own group.
const TOPICS: [&str; 2] = ["a", "b"];
const BATCHED: usize = 1;

/// A commit whose answer the test keeps: it went through, or it is going to fail.
pub(super) struct Answer {
    given: oneshot::Receiver<()>,
    done: bool,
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
    /// Publishes and answers `retry()`.
    Retry,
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
}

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
        2 => Just(Action::Retry),
        1 => Just(Action::Skip),
        1 => Just(Action::Fail),
        1 => Just(Action::Foreign),
        1 => Just(Action::Both),
        2 => prop_oneof![Just(150), Just(15_000)].prop_map(Action::Slow),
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
    /// A refusal as held that no entry of `held` accounts for.
    unfounded: Option<String>,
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
            .publish(
                OutgoingMessage::new(destination, payload.as_bytes()),
                Some(&options),
            )
            .await
            .map(drop)
            .map_err(|err| err.to_string())
    };
    let sent = match action {
        Action::Skip => {
            lock(notes).excused.extend(inputs.iter().copied());
            vec![]
        }
        Action::Publish | Action::Retry | Action::Slow(_) => {
            vec![publish(&pipelines.own, "out").await]
        }
        Action::Fail => vec![publish(&pipelines.own, "no such topic").await],
        Action::Foreign => vec![publish(&pipelines.foreign, "out").await],
        Action::Both => vec![
            publish(&pipelines.own, "out").await,
            publish(&pipelines.foreign, "out").await,
        ],
    };
    {
        let mut notes = lock(notes);
        let foreign = matches!(action, Action::Foreign | Action::Both)
            && sent.last().is_some_and(Result::is_err);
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
            notes.unfounded = Some(format!(
                "{payload} is refused as held, and nothing holds it"
            ));
        }
        if foreign || behind_held {
            for &(at, partition, offset) in &inputs {
                let from = notes.held.entry((at, partition)).or_insert(offset);
                *from = offset.min(*from);
            }
        }
        notes.log.push(format!("{payload} {action:?}: {sent:?}"));
        drop(notes);
    }
    if let Action::Slow(millis) = action {
        sleep(Duration::from_millis(millis)).await;
    }
    for record in records {
        match action {
            Action::Retry => record.nack(true).await,
            _ => record.ack().await,
        }
        .expect("settle");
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
                        .publish(
                            OutgoingMessage::new(topic, payload.as_bytes()),
                            Some(&KafkaOptions::default().partition(partition)),
                        )
                        .await
                        .expect("publish an input");
                }
            }
        }
        let pipelines = Pipelines {
            own: pair(&broker, "model").await,
            foreign: pair(&broker, "foreign").await,
        };
        let mut world = Self {
            broker,
            pipelines,
            subscriptions: Vec::new(),
            intruders: [None, None],
            kept: None,
            taken: false,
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

    /// A rebalance reads the uncommitted records of the subscription again.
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

    fn committed(&self, at: usize, partition: i32) -> i64 {
        let cluster = self.broker.state().in_process().expect("in process");
        cluster
            .committed(TOPICS[at], TOPICS[at], partition)
            .unwrap_or(0)
    }

    /// No committed offset stands past an input without a result.
    fn check_offsets(&self) -> Result<(), String> {
        let results = self.results();
        let unfounded = lock(&self.notes).unfounded.clone();
        if let Some(refusal) = unfounded {
            return Err(refusal);
        }
        let notes = lock(&self.notes);
        for (at, partition) in partitions() {
            let committed = self.committed(at, partition);
            if let Some(lost) = (0..committed)
                .map(|offset| (at, partition, offset))
                .find(|input| !results.contains_key(input) && !notes.excused.contains(input))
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

    /// Every input has a result, and one only where nothing asked for it again.
    fn check_results(&self, held: &BTreeMap<(usize, i32), i64>) -> Result<(), String> {
        let results = self.results();
        let notes = lock(&self.notes);
        for (at, partition) in partitions() {
            for offset in 0..RECORDS {
                let input = (at, partition, offset);
                let count = results.get(&input).copied().unwrap_or(0);
                let excused = notes.excused.contains(&input)
                    || held
                        .get(&(at, partition))
                        .is_some_and(|from| offset >= *from);
                if count == 0 && !excused {
                    return Err(format!("{} has no result", name(input)));
                }
                if count > 1 && !self.again.contains(&input) {
                    return Err(format!("{} has {count} results", name(input)));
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
