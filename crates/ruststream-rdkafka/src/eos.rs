//! Exactly-once pipelines: group-committed producer transactions that carry the consumed
//! offsets (`send_offsets_to_transaction`, the KIP-447 consume-transform-produce shape).
//!
//! An [`EosPipeline`] shares one transactional producer across every handler of one or more
//! `Commit::Transactional` subscriptions. Handlers publish into the pipeline's open window;
//! on the commit interval the pipeline waits for the window's participants to settle, adds
//! their source positions to the transaction, and commits - records and offsets become
//! visible atomically, so a crash or an abort rewinds both and the output topic never sees a
//! duplicate. Concurrent publishes may join an open transaction (only the control calls are
//! exclusive), which is what lets a `workers(n, by_key)` pool share one transactional id.

pub(crate) mod acked;
#[cfg(test)]
pub(crate) mod capture;
pub(crate) mod letter;
mod options;
mod outage;

#[cfg(all(test, feature = "testing"))]
use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::fmt::Write as _;
use std::future::pending;
use std::hash::{BuildHasher as _, RandomState};
use std::mem;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
#[cfg(all(test, feature = "testing"))]
use std::sync::mpsc;
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::time::Duration;

use futures::future::select_all;
use rdkafka::consumer::{Consumer as _, ConsumerGroupMetadata, StreamConsumer};
use rdkafka::error::KafkaError as ClientError;
use rdkafka::types::RDKafkaErrorCode;
use rdkafka::{Offset, TopicPartitionList};
#[cfg(feature = "asyncapi")]
use ruststream::asyncapi::Bindings;
use ruststream::runtime::{
    BatchPublishTransform, ForReply, Outgoing, PublishContext, PublishTransform, Reads,
};
use ruststream::{
    FromFramework, Lend, OutgoingMessage, PairError, PublishPolicy, Publisher, Str,
    TransactionalPublisher as _,
};
use tokio::sync::futures::Notified;
use tokio::sync::{Mutex as AsyncMutex, Notify};
use tokio::task;
use tokio::time::{Instant, sleep, sleep_until, timeout_at};
use tracing::{debug, error, warn};

pub use self::options::{EosOptions, EosPublishSteps};
use crate::broker::{ConnState, ConnectedKafkaBroker, Farewell, say_unconfirmed};
use crate::context::KafkaBatchContext;
use crate::context::keys::Position;
use crate::error::KafkaError;
#[cfg(feature = "testing")]
use crate::in_process::Member;
use crate::message::{KafkaMessage, retry_count_of};
use crate::publisher::{
    CALL_SLICE, KafkaOutcome, KafkaPublish, KafkaTransactionalPublish, KafkaTransactionalPublisher,
    refused, transaction_time, work_time,
};
use crate::seek::RecordPosition;
use crate::subscription::Commit;
use crate::tracker::{
    CommitTracker, PartitionSlot, ReadPosition, Refused, Settled, TrackedConsumer, TrackingContext,
};
use outage::Outage;

/// The destinations a refusal for a missing source is reported for as an error.
const MAX_UNSOURCED_NAMES: usize = 32;

/// The Kafka Streams default for exactly-once commit intervals.
const DEFAULT_COMMIT_INTERVAL: Duration = Duration::from_millis(100);
/// How long a window waits before it asks for the group's committed offsets again.
const OFFSETS_RETRY: Duration = Duration::from_millis(100);

#[cfg(all(test, feature = "testing"))]
thread_local! {
    /// Told by [`EosPipeline::admit`] on this thread that it is about to take the window's lock.
    static AT_THE_WINDOW: RefCell<Option<mpsc::Sender<()>>> = const { RefCell::new(None) };
}

/// One `Commit::Transactional` subscription registered under a pipeline id: the watermark
/// tracker deciding which positions are settled, and the consumer whose group metadata
/// fences the offset commit.
///
/// Held weakly: the registry must not keep a dropped subscriber's consumer alive (it would
/// silently stay in its group and stall rebalances). A dead entry is pruned on lookup.
#[derive(Clone)]
pub(crate) struct EosSource {
    tracker: Weak<CommitTracker>,
    /// The tracker's own number, readable without upgrading it.
    id: u64,
    consumer: WeakConsumer,
    /// The subscription and its consumer group, as the logs name them.
    origin: Arc<str>,
}

/// The consumer behind a registered source, held weakly: a librdkafka consumer, or, under the
/// `testing` feature, a member of the in-process cluster. Without the feature there is one
/// variant.
#[derive(Clone)]
enum WeakConsumer {
    Kafka(Weak<TrackedConsumer>),
    #[cfg(feature = "testing")]
    InProcess(Weak<Member>),
}

/// The consumer behind a source pinned for one window commit.
enum LiveConsumer {
    Kafka(Arc<TrackedConsumer>),
    #[cfg(feature = "testing")]
    InProcess(Arc<Member>),
}

impl EosSource {
    pub(crate) fn new(
        tracker: &Arc<CommitTracker>,
        consumer: &Arc<TrackedConsumer>,
        origin: Arc<str>,
    ) -> Self {
        Self {
            origin,
            tracker: Arc::downgrade(tracker),
            id: tracker.id(),
            consumer: WeakConsumer::Kafka(Arc::downgrade(consumer)),
        }
    }

    /// A source reading through a member of the in-process cluster.
    #[cfg(feature = "testing")]
    pub(crate) fn in_process(
        tracker: &Arc<CommitTracker>,
        member: &Arc<Member>,
        origin: Arc<str>,
    ) -> Self {
        Self {
            origin,
            tracker: Arc::downgrade(tracker),
            id: tracker.id(),
            consumer: WeakConsumer::InProcess(Arc::downgrade(member)),
        }
    }

    /// The subscription's tracker and the name the logs give it, while it is alive.
    pub(crate) fn subscription(&self) -> Option<(Arc<CommitTracker>, Arc<str>)> {
        Some((self.tracker.upgrade()?, Arc::clone(&self.origin)))
    }

    /// Whether this is the subscription a delivery's read position names.
    pub(crate) fn reads(&self, subscription: u64) -> bool {
        self.id == subscription
    }

    pub(crate) fn alive(&self) -> bool {
        self.tracker.strong_count() > 0
            && match &self.consumer {
                WeakConsumer::Kafka(consumer) => consumer.strong_count() > 0,
                #[cfg(feature = "testing")]
                WeakConsumer::InProcess(member) => member.strong_count() > 0,
            }
    }

    fn upgrade(&self) -> Option<LiveSource> {
        Some(LiveSource {
            tracker: self.tracker.upgrade()?,
            origin: Arc::clone(&self.origin),
            consumer: match &self.consumer {
                WeakConsumer::Kafka(consumer) => LiveConsumer::Kafka(consumer.upgrade()?),
                #[cfg(feature = "testing")]
                WeakConsumer::InProcess(member) => LiveConsumer::InProcess(member.upgrade()?),
            },
        })
    }
}

/// An upgraded [`EosSource`] pinned for the duration of one window commit.
struct LiveSource {
    tracker: Arc<CommitTracker>,
    consumer: LiveConsumer,
    origin: Arc<str>,
}

impl LiveSource {
    /// The group this source's offsets are committed under, as it is now.
    fn group(&self) -> Result<Group, KafkaError> {
        match &self.consumer {
            LiveConsumer::Kafka(consumer) => group_metadata(consumer).map(Group::Kafka),
            #[cfg(feature = "testing")]
            LiveConsumer::InProcess(member) => member
                .group()
                .map(Group::InProcess)
                .ok_or_else(no_group_metadata),
        }
    }

    /// Whether the group's offsets carry `token` on any of the partitions `sent` named that are
    /// still this source's: a partition that moved may hold another member's commit.
    async fn committed_under(&self, sent: &[Settled], token: &str) -> Result<bool, KafkaError> {
        let consumer = match &self.consumer {
            LiveConsumer::Kafka(consumer) => Arc::clone(consumer),
            // The in-process cluster answers every commit.
            #[cfg(feature = "testing")]
            LiveConsumer::InProcess(_) => return Ok(false),
        };
        let mut wanted = TopicPartitionList::new();
        for settled in sent {
            let (topic, partition) = &settled.partition;
            if self.tracker.holds(topic, *partition) {
                wanted.add_partition(topic, *partition);
            }
        }
        if wanted.count() == 0 {
            return Ok(false);
        }
        let token = token.to_owned();
        task::spawn_blocking(move || {
            let committed = consumer.committed_offsets(wanted, CALL_SLICE)?;
            let mut found = false;
            for element in committed.elements() {
                // An offset a transaction still holds is an error here, not an absent token.
                element.error()?;
                found |= element.metadata() == token;
            }
            Ok::<_, ClientError>(found)
        })
        .await
        .map_err(|err| KafkaError::Publish(Box::new(err)))?
        .map_err(KafkaError::publish)
    }

    /// Takes one partition of this source back to where an aborted window is read again from,
    /// returning the read position of the replay. The source's stream moves the consumer before
    /// it pulls its next record.
    fn rewind(&self, topic: &Str, partition: i32) -> Option<ReadPosition> {
        #[cfg(feature = "testing")]
        if let LiveConsumer::InProcess(member) = &self.consumer {
            // The replay is outstanding work from here on, so the harness waits for it.
            member.expect_replay(topic, partition);
            let rewound = self.tracker.rewind(topic, partition);
            if rewound.is_none() {
                member.forget_replay(topic, partition);
            }
            return rewound;
        }
        self.tracker.rewind(topic, partition)
    }
}

/// The consumer group one source's offsets are committed under.
enum Group {
    Kafka(ConsumerGroupMetadata),
    #[cfg(feature = "testing")]
    InProcess(String),
}

impl Group {
    /// Adds `positions` to the pipeline's open transaction, fenced by this group.
    async fn send_offsets(
        self,
        publisher: &KafkaTransactionalPublisher,
        positions: &[Settled],
        token: &str,
    ) -> Result<(), KafkaError> {
        match self {
            Self::Kafka(metadata) => {
                let mut offsets = TopicPartitionList::new();
                for settled in positions {
                    let (topic, partition) = &settled.partition;
                    let mut element = offsets.add_partition(topic, *partition);
                    element
                        .set_offset(Offset::Offset(settled.next))
                        .map_err(KafkaError::publish)?;
                    element.set_metadata(token);
                }
                publisher.send_offsets(offsets, metadata).await
            }
            #[cfg(feature = "testing")]
            Self::InProcess(group) => {
                let positions: Vec<_> = positions
                    .iter()
                    .map(|settled| (settled.partition.clone(), settled.next))
                    .collect();
                publisher.send_offsets_in_process(&group, &positions)
            }
        }
    }
}

/// Where the pipeline's current window stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    /// No transaction open; the next publish opens one.
    Idle,
    /// A publish is opening the transaction; others wait for the outcome.
    Opening,
    /// The transaction is open and admitting publishes.
    Open,
    /// The commit interval elapsed: only what stands for something the window already holds
    /// may still publish, new deliveries wait for the next window.
    Committing,
}

/// One subscription's partition, as [`ReadPosition::partition`] names it. Subscriptions of one
/// pipeline may read the same topic, in other groups or sharing one, and each settles and commits
/// for itself.
type Participant = (u64, usize);

/// The source offsets of one participant that published into a window.
#[derive(Debug, Clone)]
struct Enrolled {
    topic: Str,
    partition: i32,
    lowest: i64,
    highest: i64,
}

/// Why a window can no longer commit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Failure {
    /// A publish into it failed, which poisons the transaction.
    Publish,
    /// A delivery that published into it was handed back with `nack(true)`, or a record it
    /// holds can no longer be committed (see [`Window::fail_if_held`]): the replay takes over.
    Retried,
    /// It is aborting, for whatever reason.
    Aborting,
}

/// A gap a refusal may have left in the sequence of a partition.
#[derive(Debug)]
struct Gap;

/// The delivery a publish stands for, or the batch by the record that heads it.
type Sender = (Participant, i64);

/// The open window's state.
#[derive(Debug)]
struct Window {
    phase: Phase,
    /// The source offsets enrolled per participant.
    enrolled: HashMap<Participant, Enrolled>,
    /// Publishes admitted and not finished: a transaction must not end under one, or its record
    /// would land in the next.
    publishing: usize,
    /// The delivery or batch every publish in flight stands for; `None` where they stand for
    /// several.
    in_flight: Option<Sender>,
    /// Counts the admissions beside no publish or beside one of another delivery: a publish that
    /// reads the same number when it is answered was joined by its own delivery's alone.
    admissions: u64,
    /// Set once a publish was dropped before its answer: its record may still be queued, so none
    /// of this window is alone.
    abandoned: bool,
    /// What the batches refused whole have left to do.
    careful: Careful,
    /// Set when the cluster refuses a publish, or may yet refuse one dropped before its answer,
    /// until a purge is put down to it. An abort that starts no new epoch leaves a gap in the
    /// refused partition's sequence: the next publish to it, in whichever window, has the client
    /// purge its transaction, and the abort that follows starts every partition anew. So it
    /// outlives the window, and however many refusals there were, it is one.
    gap: Option<Gap>,
    /// Set once the window asked for its commit, until it ends.
    commit_sent: bool,
    /// Set once a subscription is closing: the window does not wait out its interval.
    hurried: bool,
    /// Set once the window must abort; nothing is admitted from then on.
    failed: Option<Failure>,
    /// The current generation of every partition that was read again, by an aborted window or a
    /// reposition: a delivery of an earlier one is superseded by its replay.
    replayed: HashMap<(u64, usize), u64>,
    /// Distinguishes windows across commits, so a publish that outlives its window cannot touch
    /// the successor.
    epoch: u64,
    /// Why no transaction opens, while none does.
    outage: Outage,
}

/// Publishing for one delivery, or one batch, at a time, so that one refused again answers for
/// itself. The publishes of one go together: they share its attempt, and a large batch has no time
/// to send them one by one within its window.
#[derive(Debug, Default)]
struct Careful {
    /// The records whose publishes were refused in company and are not committed past yet. The
    /// pipeline is careful while there is any. They outlive their window: the next one may commit
    /// other partitions only.
    owed: HashMap<Participant, Owed>,
    /// Set while a publish waits for the ones in flight, whose end then wakes it.
    queued: bool,
    /// Set once the pipeline has said that a batch of it was refused whole.
    warned: bool,
}

/// What a partition still owes of the records refused in company.
#[derive(Debug)]
struct Owed {
    tracker: Weak<CommitTracker>,
    generation: u64,
    highest: i64,
}

impl Careful {
    /// Whether a record refused in company is still to be committed past. One whose partition has
    /// moved away, or whose subscription is gone, is owed no longer.
    fn is_on(&mut self) -> bool {
        if self.owed.is_empty() {
            return false;
        }
        self.owed.retain(|participant, owed| {
            owed.tracker
                .upgrade()
                .is_some_and(|tracker| tracker.owes(participant.1, owed.generation, owed.highest))
        });
        !self.owed.is_empty()
    }

    /// Keeps the pipeline careful until the records of `source` are committed past.
    fn owe(&mut self, tracker: &Arc<CommitTracker>, source: &RecordPosition) {
        let mut owe = |index: usize, generation: u64, highest: i64| {
            let owed = self
                .owed
                .entry((tracker.id(), index))
                .or_insert_with(|| Owed {
                    tracker: Arc::downgrade(tracker),
                    generation,
                    highest,
                });
            owed.generation = owed.generation.max(generation);
            owed.highest = owed.highest.max(highest);
        };
        if let Some(parts) = source.batch() {
            for part in parts {
                owe(part.index(), part.generation(), part.highest);
            }
        } else if let Some(read) = source.read() {
            owe(read.partition().1, read.generation(), source.offset());
        }
    }
}

impl Window {
    /// What [`Admitted`] keeps of the publish just enrolled: the count of admissions where only
    /// its own delivery publishes, a number never reached where another does.
    const fn ticket(&self) -> u64 {
        if self.in_flight.is_some() && !self.abandoned {
            self.admissions
        } else {
            0
        }
    }

    /// Adds a publish of `participant`'s on behalf of `source`, answering whether the window now
    /// reaches further than it did. A position that names a batch stands for every partition of
    /// it, looked up in `consulted`, the tracker of that subscription.
    ///
    /// The tracker's partitions are locked under the window lock, the order
    /// [`PipelineInner::close`] takes them in.
    fn enroll(
        &mut self,
        consulted: Option<&CommitTracker>,
        participant: Participant,
        source: &RecordPosition,
    ) -> bool {
        let sender = Some((participant, source.offset()));
        if self.publishing == 0 {
            self.in_flight = sender;
            self.admissions += 1;
        } else if self.in_flight != sender {
            self.in_flight = None;
            self.admissions += 1;
        }
        self.publishing += 1;
        let Some((tracker, parts)) = consulted.zip(source.batch()) else {
            let offset = source.offset();
            return self.extend(participant, offset, offset, || source.key());
        };
        let mut widened = false;
        tracker.name_parts(parts, |part, topic, partition| {
            widened |= self.extend(
                (participant.0, part.index()),
                part.lowest,
                part.highest,
                || (topic.clone(), partition),
            );
        });
        widened
    }

    /// Widens what the window holds of `participant`'s partition to `lowest..=highest`,
    /// answering whether that is a partition it did not hold or a higher offset.
    fn extend(
        &mut self,
        participant: Participant,
        lowest: i64,
        highest: i64,
        name: impl FnOnce() -> (Str, i32),
    ) -> bool {
        if let Some(enrolled) = self.enrolled.get_mut(&participant) {
            let higher = highest > enrolled.highest;
            enrolled.lowest = enrolled.lowest.min(lowest);
            enrolled.highest = enrolled.highest.max(highest);
            higher
        } else {
            let (topic, partition) = name();
            let only = Enrolled {
                topic,
                partition,
                lowest,
                highest,
            };
            self.enrolled.insert(participant, only);
            true
        }
    }

    /// Whether a publish on behalf of `source` belongs to a window that is committing: the
    /// window still waits for what it stands for. A record is waited for at or below what the
    /// window holds of its partition; a batch only while one of its offsets there is unsettled.
    fn joins(
        &self,
        consulted: Option<&CommitTracker>,
        participant: Participant,
        source: &RecordPosition,
    ) -> bool {
        let held = |participant: Participant| {
            self.enrolled
                .get(&participant)
                .map(|enrolled| enrolled.highest)
        };
        match consulted.zip(source.batch()) {
            Some((tracker, parts)) => {
                tracker.open_within(parts, |index| held((participant.0, index)))
            }
            None => held(participant).is_some_and(|highest| source.offset() <= highest),
        }
    }

    /// Why a publish on behalf of `source` is refused, if it is: its record is being read
    /// again, it names a batch any of whose records has gone back (to be read again, or to
    /// the partition's next owner), or it stands for a record at or behind a held offset, whose
    /// output could never commit with its input. A batch with a held record holds every
    /// partition it came from, whatever else is wrong with it, so that none of its records
    /// commits without a result.
    fn refusal(
        &mut self,
        tracker: Option<&CommitTracker>,
        participant: Participant,
        source: &RecordPosition,
    ) -> Option<KafkaError> {
        if let Some(parts) = source.batch()
            && let Some(tracker) = tracker.filter(|tracker| tracker.holds_back())
            && let Some(held) = parts
                .iter()
                .find_map(|part| tracker.held(part.index(), part.highest))
        {
            for part in parts {
                tracker.hold(
                    part.index(),
                    part.lowest,
                    part.highest,
                    Some(part.generation()),
                );
            }
            self.fail_if_held(tracker);
            return Some(behind_held(source, held));
        }
        let as_superseded = |refused: KafkaError| {
            if let Some(tracker) = tracker {
                note_refused(tracker, source, Refused::Superseded);
            }
            Some(refused)
        };
        if self.superseded(source) {
            return as_superseded(superseded(source));
        }
        let Some(parts) = source.batch() else {
            let tracker = tracker.filter(|tracker| tracker.holds_back())?;
            if let Some(held) = tracker.held(participant.1, source.offset()) {
                return Some(behind_held(source, held));
            }
            return tracker
                .lost(participant.1, source.offset())
                .then(|| superseded(source))
                .and_then(as_superseded);
        };
        let tracker = tracker?;
        if let Some((topic, partition)) = tracker.stale(parts) {
            return as_superseded(batch_superseded(source, &topic, partition));
        }
        // `lost` locks the tracker for each part, so it is asked only where something is.
        (tracker.holds_back()
            && parts
                .iter()
                .any(|part| tracker.lost(part.index(), part.highest)))
        .then(|| superseded(source))
        .and_then(as_superseded)
    }

    /// Fails the window when it holds a record of `tracker` at or behind an offset nothing may
    /// be committed past, held or to be read again: it could never commit, so it aborts at
    /// once.
    fn fail_if_held(&mut self, tracker: &CommitTracker) -> bool {
        if !tracker.holds_back() {
            return false;
        }
        let held = self.enrolled.iter().any(|(participant, enrolled)| {
            participant.0 == tracker.id() && tracker.stopped(participant.1, enrolled.highest)
        });
        if held {
            self.failed.get_or_insert(Failure::Retried);
        }
        held
    }

    /// Keeps the deliveries the new read positions superseded out of this pipeline.
    fn supersede(&mut self, reads: impl IntoIterator<Item = ReadPosition>) {
        for read in reads {
            self.replayed.insert(read.partition(), read.generation());
        }
    }

    /// Whether the record at `source` is being read again, by a delivery other than this one.
    fn superseded(&self, source: &RecordPosition) -> bool {
        !self.replayed.is_empty()
            && source.read().is_some_and(|read| {
                self.replayed
                    .get(&read.partition())
                    .is_some_and(|current| read.generation() < *current)
            })
    }

    /// Whether the window holds a record of `tracker` that has not settled.
    fn waits_for(&self, tracker: &CommitTracker) -> bool {
        self.enrolled.iter().any(|(participant, enrolled)| {
            participant.0 == tracker.id()
                && tracker
                    .stored_position(&enrolled.topic, enrolled.partition)
                    .is_none_or(|stored| stored < enrolled.highest)
        })
    }
}

pub(crate) struct PipelineInner {
    publisher: KafkaTransactionalPublisher,
    /// The pipeline id: the publisher's transactional id, which `Commit::Transactional`
    /// subscriptions name to register their offsets here.
    id: String,
    interval: Duration,
    tokens: Tokens,
    window: Mutex<Window>,
    /// Woken on every phase transition; publishers waiting for admission re-check then.
    phase_changed: Notify,
    /// Wakes the window's task when the window fails, or when the last publish of a failed one
    /// finishes.
    interrupted: Notify,
    /// The sources registered under this pipeline id, refreshed whenever a window opens and
    /// joined by the ones that register while it is open. The
    /// publish path reads them to notice a reposition without touching the broker-wide registry
    /// per message.
    sources: Mutex<Vec<EosSource>>,
    /// The subscriptions of other pipelines this one has reported: the error comes once for
    /// each, however many of their records it refuses.
    reported: Mutex<HashSet<u64>>,
    /// The destinations of records that named no source and have been logged.
    unsourced: Mutex<HashSet<String>>,
    /// Set while some partition waits to be read again for a publish that never got into a
    /// window.
    lost: AtomicBool,
    /// The answer the next commit is to wait for, where the model test keeps one back.
    #[cfg(all(test, feature = "testing"))]
    answer: Mutex<Option<model::Answer>>,
}

impl PipelineInner {
    /// Fails the open window when the delivery at `offset` of `participant` may have published
    /// into it, answering whether it did. The window then aborts, which delivers the record again.
    fn fail_participant(&self, participant: Participant, offset: i64) -> bool {
        let mut window = self.window.lock().expect("window mutex poisoned");
        let participant = window
            .enrolled
            .get(&participant)
            .is_some_and(|enrolled| (enrolled.lowest..=enrolled.highest).contains(&offset));
        if participant {
            window.failed.get_or_insert(Failure::Retried);
            drop(window);
            self.interrupted.notify_one();
        }
        participant
    }

    /// The pipeline's registered sources that are still alive.
    fn live_sources(&self) -> Vec<LiveSource> {
        self.publisher
            .state()
            .eos_sources(&self.id)
            .iter()
            .filter_map(EosSource::upgrade)
            .collect()
    }

    /// Takes every partition marked by a publish that never got into a window back to where an
    /// aborted one is read again from. Only with no window open: an open one may hold the
    /// partition, and nothing is rewound under a commit that has no answer.
    fn reread_lost(&self) {
        if !self.lost.load(Ordering::Acquire) {
            return;
        }
        let sources = self.live_sources();
        let mut window = self.window.lock().expect("window mutex poisoned");
        if window.phase != Phase::Idle {
            return;
        }
        self.lost.store(false, Ordering::Release);
        for source in &sources {
            // As a window's opening does: a reposition nobody took since would keep the
            // partition from being rewound.
            window.supersede(source.tracker.take_repositioned());
            for (topic, partition) in source.tracker.lost_partitions() {
                match source.rewind(&topic, partition) {
                    Some(read) => window.supersede([read]),
                    // Still marked: tried again the next time the pipeline is idle.
                    None => self.lost.store(true, Ordering::Release),
                }
            }
        }
    }

    fn has_failed(&self) -> bool {
        self.window
            .lock()
            .expect("window mutex poisoned")
            .failed
            .is_some()
    }

    /// Closes the window to new participants and names one it still waits for, if any.
    ///
    /// A window waiting for a retried delivery stays open instead, to whoever publishes: the
    /// next try of that delivery may be queued behind the ones asking to be admitted, and
    /// nothing commits before it settles.
    fn close(&self, sources: &[LiveSource]) -> Result<Option<Unsettled>, Abort> {
        let mut window = self.window.lock().expect("window mutex poisoned");
        if let Some(failure) = window.failed {
            return Err(match failure {
                Failure::Retried => Abort::Retried,
                Failure::Publish | Failure::Aborting => Abort::Failed(KafkaError::Publish(
                    "a publish into this window failed; the transaction is poisoned"
                        .to_owned()
                        .into(),
                )),
            });
        }
        // A seek while the window was open moved the read position out from under it: committing
        // would carry the group past everything the seek replays.
        if sources
            .iter()
            .any(|source| source.tracker.is_repositioned())
        {
            return Err(Abort::Failed(KafkaError::InvalidOptions(
                "the subscription was repositioned while this window was open; its records are \
                 discarded and the replayed deliveries are processed into a fresh window"
                    .to_owned(),
            )));
        }
        let unsettled = window
            .enrolled
            .iter()
            .find(|(participant, enrolled)| {
                !reader(sources, **participant).is_some_and(|source| {
                    source
                        .tracker
                        .stored_position(&enrolled.topic, enrolled.partition)
                        .is_some_and(|stored| stored >= enrolled.highest)
                })
            })
            .map(|(participant, enrolled)| Unsettled {
                participant: *participant,
                topic: enrolled.topic.clone(),
                partition: enrolled.partition,
                up_to: enrolled.highest,
            });
        let awaits_retry = unsettled.is_some()
            && window.enrolled.iter().any(|(participant, enrolled)| {
                reader(sources, *participant).is_some_and(|source| {
                    source.tracker.awaits_retry(
                        &enrolled.topic,
                        enrolled.partition,
                        enrolled.highest,
                    )
                })
            });
        let closed = mem::replace(
            &mut window.phase,
            if awaits_retry {
                Phase::Open
            } else {
                Phase::Committing
            },
        ) == Phase::Committing;
        drop(window);
        if awaits_retry && closed {
            self.phase_changed.notify_waiters();
        }
        Ok(unsettled)
    }
}

/// The source among `sources` that `participant` is a partition of.
fn reader(sources: &[LiveSource], participant: Participant) -> Option<&LiveSource> {
    sources
        .iter()
        .find(|source| source.tracker.id() == participant.0)
}

/// The participant a window waits for.
struct Unsettled {
    participant: Participant,
    topic: Str,
    partition: i32,
    up_to: i64,
}

/// Why a window aborts.
enum Abort {
    /// One of its participants answered `retry()`, which is the handler's own decision.
    Retried,
    /// A participant did not settle in the time the transaction's work has.
    Stalled(String),
    /// Something went wrong.
    Failed(KafkaError),
    /// The commit was asked for and failed.
    Commit(KafkaError),
}

impl From<KafkaError> for Abort {
    fn from(err: KafkaError) -> Self {
        Self::Failed(err)
    }
}

impl std::fmt::Debug for PipelineInner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PipelineInner")
            .field("id", &self.id)
            .finish_non_exhaustive()
    }
}

/// How a subscription reaches the pipeline that commits its positions, whichever of the two
/// comes up first: the pipeline registers itself here when it pairs.
#[derive(Default)]
pub(crate) struct PipelineLink {
    live: Mutex<Weak<PipelineInner>>,
    /// Held while a pairing looks the live pipeline up and builds one, so that two pairings of
    /// one id at the same time end with one.
    pairing: AsyncMutex<()>,
}

impl std::fmt::Debug for PipelineLink {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PipelineLink").finish_non_exhaustive()
    }
}

impl PipelineLink {
    fn set(&self, pipeline: &Arc<PipelineInner>) {
        *self.live.lock().expect("pipeline link mutex poisoned") = Arc::downgrade(pipeline);
    }

    /// Shows a new subscription to the pipeline, which may have a window open: a reposition of
    /// it voids that window like one of any other source.
    pub(crate) fn adopt(&self, source: EosSource) {
        if let Some(pipeline) = self.get() {
            keep(&source, &pipeline);
            pipeline
                .sources
                .lock()
                .expect("sources mutex poisoned")
                .push(source);
        }
    }

    fn get(&self) -> Option<Arc<PipelineInner>> {
        self.live
            .lock()
            .expect("pipeline link mutex poisoned")
            .upgrade()
    }
}

/// Answers a `nack(true)` under `Commit::Transactional`, so that the record is delivered again
/// exactly once.
///
/// - A delivery that published into the open window fails it: the window aborts at once, and its
///   replay brings the record back. Requeueing it instead would publish its output twice in one
///   transaction.
/// - A delivery that published nothing goes back to its subscription.
/// - A delivery its partition has moved on from is already on its way back.
/// - A delivery at or behind a held offset is not delivered again: its publish would be refused
///   the same way. Its record comes back after a restart, a seek or a rebalance.
/// - A delivery at or behind one to be read again is not requeued: the rewind brings it back.
pub(crate) fn retry(mut delivery: KafkaMessage, slot: PartitionSlot) {
    let tracker = Arc::clone(delivery.tracker());
    // Counted ahead of every way out: a window that took the partition back before the handler
    // answered still delivers this record again.
    let next = delivery.retry_count() + 1;
    if let Some(kept) = tracker.count_retry(slot, delivery.offset(), next) {
        delivery.set_retry_count(kept);
    }
    let Some(moved) = tracker.moved_before(slot) else {
        return;
    };
    if tracker.holds_back()
        && tracker.stopped(tracker.read_position(slot).partition().1, delivery.offset())
    {
        // The position stays behind the held offset, so settling it commits nothing.
        let _ = delivery.settle();
        return;
    }
    // A partition moved from outside is not rewound by the abort, so its deliveries come back
    // through the subscription whatever the window holds.
    if !moved
        && let Some(pipeline) = tracker.pipeline.get().and_then(|link| link.get())
        && pipeline.fail_participant(tracker.read_position(slot).partition(), delivery.offset())
    {
        return;
    }
    tracker.retried(slot, delivery.offset());
    tracker.attention.requeue(delivery);
}

/// The publish policy of [`EosPipeline`]: the pipeline id (the producer's transactional id)
/// plus the commit interval, declared anywhere and paired with the connected broker at startup.
///
/// A replying handler also names the [`EosReplies`] transform on its mount. Without it, or where
/// the ids below differ, there is no reply and the input can be lost; a `TestApp` test that checks
/// the reply catches this at once.
///
/// Wiring, all three naming the same id:
///
/// 1. The policy: `KafkaEosPublish::new("pipeline-1")`, attached at the include site
///    (`b.include(handler).out_reply(policy)`) or bound for an `after_startup` hook.
/// 2. Each source subscription: `Commit::Transactional("pipeline-1".into())` - its consumer
///    stops committing offsets on its own and registers with the pipeline instead.
/// 3. The records: a reply joins the window through the [`EosReplies`] transform, and a handler
///    that publishes through a slot names the delivery with the
///    [`source`](EosPublishSteps::source) step.
///
/// One connection has one live pipeline per id. Every place that names the id, a reply or a slot
/// of any handler, shares it: one producer and one window, so the handlers commit and abort
/// together. Those places give the same [`commit_interval`](KafkaEosPublish::commit_interval),
/// [`transaction_timeout`](KafkaEosPublish::transaction_timeout) and
/// [`queue_timeout`](KafkaEosPublish::queue_timeout); pairing a different value is refused with
/// [`KafkaError::InvalidOptions`], which names the id and the setting. Once every handle of the
/// pipeline and every subscription that commits by it is dropped, and its last window has ended,
/// the next pairing builds a new one. Two
/// connections of one process are two instances, as two processes are: they replace each other's
/// producer under one id.
///
/// A subscription of the pipeline ends the transaction a killed instance left open under the same
/// id before it waits for its offsets; one left under another id holds the start until the cluster
/// ends it. A process killed while its producer ran under a derived id (`pipeline-1.r1`) leaves
/// such a transaction, which a new process does not know by name. Its start waits for the cluster:
/// by default for the transaction time of the broker's configuration and 15 seconds more, and at
/// least for a minute. A start that runs out of it fails, and so does one under a shorter
/// [`assignment_timeout`](crate::KafkaBroker::assignment_timeout): raise that above the
/// transaction's time, or start again once the transaction has ended.
///
/// The id has to be unique per running instance. When the producer is declared dead (fenced by
/// another instance, or its transaction ran past its time), the next window runs on a new one
/// under `pipeline-1.r1`, then `.r2`, so a shared id does not keep two instances from both
/// writing. What protects the pipeline is that its offsets are committed with its consumer
/// group's membership.
///
/// During a rolling restart a new instance takes the id over when it opens its subscription, even
/// if it then fails to start. The running one goes on under a derived id: its window of that
/// moment is delivered again, and every input has its result once.
///
/// With ACLs the service needs `Write` and `Describe` on the id as a prefix.
///
/// # Examples
///
/// ```
/// use std::time::Duration;
///
/// use ruststream_rdkafka::prelude::*;
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Clone, Serialize, Deserialize, Outgoing)]
/// struct Order {
///     id: u64,
/// }
///
/// #[subscriber(
///     KafkaTopic::new("raw-orders")
///         .group("enrich-svc")
///         .commit(Commit::Transactional("enrich-1".into())),
///     reply("enriched-orders")
/// )]
/// async fn enrich(order: &Order) -> Order {
///     order.clone()
/// }
///
/// fn app() -> RustStream {
///     RustStream::new(AppInfo::new("enrich", "0.1.0")).with_broker(
///         KafkaBroker::new(["localhost:9092"]),
///         |b| {
///             let pipeline = EosPublish::new("enrich-1")
///                 .commit_interval(Duration::from_millis(50));
///             b.include(enrich).out_reply(pipeline).transform(EosReplies)
///         },
///     )
/// }
/// # let _ = app;
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
#[must_use]
pub struct KafkaEosPublish {
    transactional: KafkaTransactionalPublish,
    interval: Duration,
}

impl KafkaEosPublish {
    /// Declares a pipeline fenced by `id`, which doubles as the pipeline id that
    /// `Commit::Transactional` subscriptions register under.
    pub fn new(id: impl Into<String>) -> Self {
        Self {
            transactional: KafkaPublish::default().transactional_id(id),
            interval: DEFAULT_COMMIT_INTERVAL,
        }
    }

    /// How long a window stays open before committing; defaults to 100ms (the Kafka Streams
    /// exactly-once default). Longer intervals amortize the commit over more records at the
    /// cost of end-to-end latency (records become visible only at the commit).
    ///
    /// The interval has to be shorter than nine tenths of the transaction's time (54 seconds by
    /// default), which is when the window's work has to be over: a longer one would never commit,
    /// and pairing refuses it with [`KafkaError::InvalidOptions`]. Raise
    /// [`transaction_timeout`](Self::transaction_timeout) with it.
    pub const fn commit_interval(mut self, interval: Duration) -> Self {
        self.interval = interval;
        self
    }

    /// See [`KafkaTransactionalPublish::transaction_timeout`]; a window waits for its
    /// participants to settle until nine tenths of it have passed since the window opened.
    /// Starting the pipeline may wait twice as long.
    pub fn transaction_timeout(mut self, timeout: Duration) -> Self {
        self.transactional = self.transactional.transaction_timeout(timeout);
        self
    }

    /// See [`KafkaPublish::queue_timeout`].
    pub fn queue_timeout(mut self, timeout: Duration) -> Self {
        self.transactional = self.transactional.queue_timeout(timeout);
        self
    }

    /// The pipeline id.
    #[must_use]
    pub fn id(&self) -> &str {
        self.transactional.id()
    }

    /// Refuses an interval that leaves the window no time to commit: it would abort and be
    /// delivered again for ever.
    fn check_interval(&self, state: &ConnState) -> Result<(), KafkaError> {
        let work = work_time(transaction_time(
            &self.transactional.producer_config(state),
        )?);
        if self.interval < work {
            return Ok(());
        }
        Err(KafkaError::InvalidOptions(format!(
            "the exactly-once pipeline `{}` has a commit_interval of {:?}, and its transaction has \
             to be done after {work:?}, so no window could commit: shorten commit_interval, or \
             raise transaction_timeout",
            self.id(),
            self.interval,
        )))
    }

    /// Whether this policy asks for what the live pipeline of its id was built with; the error
    /// names the first setting that differs.
    fn agrees_with(&self, live: &PipelineInner, state: &ConnState) -> Result<(), KafkaError> {
        let publisher = &live.publisher;
        let asked_time = transaction_time(&self.transactional.producer_config(state))?;
        let differs = |setting: &str, live: &dyn std::fmt::Debug, asked: &dyn std::fmt::Debug| {
            Err(KafkaError::InvalidOptions(format!(
                "the exactly-once pipeline `{}` is named twice with a different {setting}: \
                 {live:?} and {asked:?}; give every place that names the id the same settings",
                self.id(),
            )))
        };
        if live.interval != self.interval {
            return differs("commit_interval", &live.interval, &self.interval);
        }
        if publisher.transaction_time() != asked_time {
            return differs(
                "transaction_timeout",
                &publisher.transaction_time(),
                &asked_time,
            );
        }
        let asked_queue = self.transactional.queue_timeout_setting();
        if publisher.queue_timeout() != asked_queue {
            return differs("queue_timeout", &publisher.queue_timeout(), &asked_queue);
        }
        Ok(())
    }
}

impl PublishPolicy<ConnectedKafkaBroker> for KafkaEosPublish {
    type Live = EosPipeline;

    async fn pair(self, connected: &ConnectedKafkaBroker) -> Result<Self::Live, PairError> {
        let state = connected.state();
        state.ensure_open(self.id()).map_err(PairError::new)?;
        self.check_interval(state).map_err(PairError::new)?;
        let link = state.pipeline_link(self.id());
        let _pairing = link.pairing.lock().await;
        if let Some(inner) = link.get() {
            self.agrees_with(&inner, state).map_err(PairError::new)?;
            return Ok(EosPipeline { inner });
        }
        let interval = self.interval;
        let publisher = self.transactional.pair(connected).await?;
        Ok(EosPipeline::new(publisher, interval))
    }

    /// The destination topic of this publish, which is what the channel stands for.
    #[cfg(feature = "asyncapi")]
    fn channel_bindings(&self, channel: &str) -> Bindings {
        crate::bindings::channel(channel)
    }
}

/// An exactly-once pipeline over one transactional producer, the live form of
/// [`KafkaEosPublish`].
///
/// Every [`commit_interval`](KafkaEosPublish::commit_interval) the pipeline closes the window:
/// it waits until every delivery that published into it has settled (the shared watermark
/// reached the enrolled offsets), adds the settled source positions and their group metadata to
/// the transaction, and commits. On any failure - a failed publish, a settle stall (a handler
/// that has not finished when nine tenths of the transaction's time have passed), a rebalance
/// revoking an enrolled partition, a commit error - the window aborts and the consumers seek back,
/// so the whole window redelivers and republishes into a fresh transaction; committed output still
/// never duplicates.
///
/// A commit that was sent and not answered has not failed: the window waits for the answer, and
/// neither aborts nor seeks back until it knows it. Closing the broker ends the wait.
///
/// While no transaction opens (a dead producer that cannot be replaced, say), the log names the
/// pipeline and the cause at ERROR, again once a minute and at once when the cause changes, and
/// says at INFO when one opens again. No record spends an attempt on it.
///
/// A publish for a delivery that is not part of such a window waits for the next one. Behind an
/// unanswered commit it waits for at most the transaction's time (`transaction.timeout.ms`), then
/// it is refused with [`KafkaError::TransactionOutcomeUnknown`]; the window goes on waiting.
/// Shutdown waits for a handler that waits so, and may take that long;
/// [`shutdown_timeout`](ruststream::runtime::RustStream::shutdown_timeout) shortens it. An
/// orchestrator may kill the service before that wait ends (Kubernetes does so 30 s after SIGTERM
/// by default), and under this pipeline nothing is lost or doubled by it.
///
/// The offsets a window commits carry a short mark in their metadata, by which the pipeline finds
/// out whether a commit whose answer was lost went through; the offsets alone cannot tell after a
/// replay. The mark reads `rs1:{instance}:{window}`. Reading it relies on the client waiting for
/// offsets no open transaction holds, which it does only under `isolation.level=read_committed`:
/// an exactly-once subscription keeps that default.
///
/// A handler that answers `retry()` gets its delivery again at once. When the delivery had
/// published into the open window, the window aborts and is delivered again whole. When it had
/// published nothing, it alone comes back, and a window holding later records of its partition
/// stays open until it settles, for up to nine tenths of the transaction timeout: the
/// partition's committed position never passes it.
///
/// A result published from a batch commits together with the offsets of the whole batch, and an
/// aborted window delivers the whole batch again.
///
/// A delivery dropped with `drop()` after its own publish failed is the exception to both: every
/// later replay passes over it, and its offset is committed with no result.
///
/// A delivery acknowledged after its own publish failed comes back with the window, and that was
/// an attempt of its record, as a `retry()` is. A reply is acknowledged so, and so is a handler
/// that answers `ack()` to a refused publish of a slot. At the last attempt `max_attempts(..)`
/// allows, the record goes to the declared dead letter, its payload and headers with the retry
/// count one higher. The broker sends that copy itself, past the transforms and publish layers of
/// `.out_retry(..)`, and `.error` does not hear of it. With no dead letter declared the record is
/// dropped with an error in the log. A batch's publish is every record's of the batch, so they all
/// count it and go together. A publish refused only because another record's failure aborted the
/// window counts for nothing. To have such a record's dead letter pass `.out_retry(..)`, answer
/// `retry()` to the refused publish.
///
/// A handler still running when its window aborts is running for a record that is delivered
/// again. What it publishes from then on under a position taken from its delivery is refused,
/// and how it settles moves no offset. Where the registration has `max_attempts(..)`, a dead
/// letter or `retry_after`, settling it can still make the runtime publish a copy of the
/// delivery outside the transaction. A batch any of whose records has gone back (to be read
/// again, or to the partition's next owner) publishes nothing more.
///
/// A position built with [`RecordPosition::new`](crate::RecordPosition::new) does not say which
/// read of the record it means, nor which batch it heads. A subscription that hands out batches
/// refuses it: a batch handler names its batch with
/// [`Ctx<BatchPosition>`](crate::context::keys::BatchPosition). Elsewhere it is accepted.
///
/// Every record names the delivery it comes from: a slot's publish with the
/// [`source`](EosPublishSteps::source) step, a reply through the [`EosReplies`] transform.
///
/// Works best over the default `LaneKey::Partition` worker lanes: a partition processes in
/// order on one lane, so the settle condition follows the lane head and windows close
/// promptly. Clones share the pipeline.
#[derive(Clone)]
pub struct EosPipeline {
    inner: Arc<PipelineInner>,
}

impl std::fmt::Debug for EosPipeline {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EosPipeline")
            .field("id", &self.inner.id)
            .field("interval", &self.inner.interval)
            .finish_non_exhaustive()
    }
}

impl EosPipeline {
    fn new(publisher: KafkaTransactionalPublisher, interval: Duration) -> Self {
        let id = publisher.id().to_owned();
        let link = publisher.state().pipeline_link(&id);
        let inner = Arc::new(PipelineInner {
            publisher,
            id,
            interval,
            tokens: Tokens::new(),
            window: Mutex::new(Window {
                phase: Phase::Idle,
                enrolled: HashMap::new(),
                publishing: 0,
                in_flight: None,
                admissions: 0,
                abandoned: false,
                careful: Careful::default(),
                gap: None,
                commit_sent: false,
                hurried: false,
                failed: None,
                replayed: HashMap::new(),
                epoch: 0,
                outage: Outage::default(),
            }),
            phase_changed: Notify::new(),
            interrupted: Notify::new(),
            sources: Mutex::new(Vec::new()),
            reported: Mutex::new(HashSet::new()),
            unsourced: Mutex::new(HashSet::new()),
            lost: AtomicBool::new(false),
            #[cfg(all(test, feature = "testing"))]
            answer: Mutex::new(None),
        });
        link.set(&inner);
        inner
            .publisher
            .state()
            .runtime()
            .spawn(commit_idle_positions(Arc::downgrade(&inner), interval));
        // The subscriptions that came up first: a position built by hand is resolved among them
        // before the first window reads the registry. Read under the lock `adopt` pushes under.
        for source in reread_sources(&inner.sources, || {
            inner.publisher.state().eos_sources(&inner.id)
        })
        .iter()
        {
            keep(source, &inner);
        }
        Self { inner }
    }

    /// The pipeline id: the configured transactional id, and the id `Commit::Transactional`
    /// subscriptions register under. A producer that replaced a dead one runs under a derived id;
    /// this keeps returning the configured one.
    #[must_use]
    pub fn id(&self) -> &str {
        &self.inner.id
    }

    /// Joins the open window (opening one when idle), waiting out a commit in progress
    /// unless the delivery is already part of it.
    async fn admit(&self, source: &RecordPosition) -> Result<Admitted<'_>, KafkaError> {
        let mut give_up = None;
        loop {
            let participant = self.participant(source)?;
            // The waiter is created before the phase check so a transition landing in
            // between is not missed.
            let phase_changed = self.inner.phase_changed.notified();
            // A window whose sources were repositioned is void: its transaction is about to
            // abort, and anything published into it would be purged with it. The replayed
            // delivery waits for the fresh window instead.
            let (mut voided, mut consulted, mut committed) = self.survey(participant);
            // A window would wait for a delivery it cannot commit until its transaction's time
            // ran out, and abort what its neighbours published.
            if !committed {
                drop(reread_sources(&self.inner.sources, || {
                    self.inner.publisher.state().eos_sources(&self.inner.id)
                }));
                (voided, consulted, committed) = self.survey(participant);
                if !committed {
                    return Err(self.refuse_foreign(source, participant));
                }
            }
            let mut widened = false;
            #[cfg(all(test, feature = "testing"))]
            AT_THE_WINDOW.with_borrow(|told| {
                if let Some(told) = told {
                    told.send(()).ok();
                }
            });
            let (action, unanswered) = {
                let mut window = self.inner.window.lock().expect("window mutex poisoned");
                if let Some(refused) = window.refusal(consulted.as_deref(), participant, source) {
                    let failed = window.failed.is_some();
                    drop(window);
                    if failed {
                        self.inner.interrupted.notify_one();
                    }
                    // The core acknowledges a refused publish: what of the record or batch is
                    // still of its generation comes back.
                    self.read_again(source, participant);
                    return Err(refused);
                }
                // While careful, a publish does not join those of another delivery: it waits for
                // their answers.
                let behind = window.publishing > 0
                    && window.in_flight != Some((participant, source.offset()))
                    && window.careful.is_on();
                let action = match window.phase {
                    Phase::Idle => {
                        window.phase = Phase::Opening;
                        Admission::Opener
                    }
                    _ if voided || window.failed.is_some() => Admission::Wait,
                    Phase::Open | Phase::Committing if behind => {
                        window.careful.queued = true;
                        Admission::Wait
                    }
                    Phase::Open => {
                        window.enroll(consulted.as_deref(), participant, source);
                        Admission::Admitted(window.epoch, window.ticket())
                    }
                    Phase::Opening => Admission::Wait,
                    Phase::Committing => {
                        // The commit is waiting for what the window holds to settle, so a
                        // publish that stands for any of it must land here: a batch in
                        // flight blocks the window and is blocked by it otherwise. A batch
                        // the window no longer waits for would leave its offsets behind, so
                        // it waits for the next window, as anything else does.
                        if window.joins(consulted.as_deref(), participant, source) {
                            widened = window.enroll(consulted.as_deref(), participant, source);
                            Admission::Admitted(window.epoch, window.ticket())
                        } else {
                            Admission::Wait
                        }
                    }
                };
                (action, window.commit_sent)
            };
            // An older batch may be waiting for what this one brought into the window, and the
            // window's own task may have to open again for a record handed back among it.
            if widened {
                self.inner.phase_changed.notify_waiters();
                self.inner.interrupted.notify_one();
            }
            match action {
                Admission::Admitted(epoch, ticket) => {
                    return Ok(Admitted::new(&self.inner, epoch, ticket));
                }
                Admission::Wait => {
                    self.wait_turn(phase_changed, unanswered, &mut give_up)
                        .await
                        .inspect_err(|_| {
                            self.note_failed(source, Refused::Unopened);
                            self.read_again(source, participant);
                        })?;
                }
                Admission::Opener => return self.open_window(source, participant).await,
            }
        }
    }

    /// The partition `source` was read from; a position built by hand names none.
    fn tracker_read(&self, source: &RecordPosition) -> Option<Arc<CommitTracker>> {
        source
            .read()
            .and_then(|read| self.tracker_of(read.partition()))
    }

    /// [`Admitted::refused_in_company`] for a delivery's own position; one built by hand keeps no
    /// attempts to spare.
    fn refused_in_company(
        &self,
        admitted: &mut Admitted<'_>,
        error: &KafkaError,
        source: &RecordPosition,
        topic: &str,
    ) -> bool {
        self.tracker_read(source)
            .is_some_and(|tracker| admitted.refused_in_company(error, &tracker, source, topic))
    }

    /// Refuses a record that names no source delivery. The first one for a destination is logged:
    /// the core acknowledges a delivery whose reply was refused.
    fn refuse_unsourced(&self, name: &str, uncommitted: bool) -> KafkaError {
        // Ahead of the error, and so ahead of the acknowledgement that follows it.
        self.inner.publisher.state().refuse_unsourced();
        let id = &self.inner.id;
        let fix = if uncommitted {
            format!(
                "the delivery it answers carries no source: set \
                 `.commit(Commit::Transactional(\"{id}\".into()))` on its subscription; where \
                 that is set, the reply is a batch's mounted with `for_batch(EosReplies)`, so \
                 mount `.batch_transform(EosReplies)`"
            )
        } else {
            "mount a reply with `.transform(EosReplies)` (`.batch_transform(EosReplies)` for a \
             batch's replies), and give a slot's publish `.source(position)`, read with \
             `Ctx(position): Ctx<Position>` (in a batch body, `Ctx<BatchPosition>`)"
                .to_owned()
        };
        let message = format!(
            "a record for {name} names no source delivery, so the exactly-once pipeline {id} has \
             no offset to commit it with: it is not published, and its input can be committed \
             without it. Until the service restarts, no exactly-once pipeline of this \
             `KafkaBroker` commits without a publish: the offsets of records that publish \
             nothing wait for a window with a publish, which carries them, or for the restart; \
             {fix}"
        );
        let mut reported = self
            .inner
            .unsourced
            .lock()
            .expect("unsourced mutex poisoned");
        let known = reported.contains(name);
        // A slot may publish to names built per record, so only so many are remembered.
        let full = reported.len() >= MAX_UNSOURCED_NAMES;
        if !known && !full {
            reported.insert(name.to_owned());
        }
        drop(reported);
        if !known && !full {
            error!(target: "ruststream_rdkafka", "{message}");
        } else if !known {
            debug!(target: "ruststream_rdkafka", "{message}");
        }
        KafkaError::InvalidOptions(message)
    }

    /// Refuses a delivery of a subscription the pipeline does not commit, and holds its offset:
    /// the core acknowledges a delivery whose reply was refused, and the next window of its own
    /// pipeline would commit it without a result.
    fn refuse_foreign(&self, source: &RecordPosition, participant: Participant) -> KafkaError {
        let Some((owner, subscription)) = self.inner.publisher.state().eos_owner(participant.0)
        else {
            return self.refuse_uncommitted(source, participant);
        };
        if let Some((tracker, origin)) = subscription.subscription() {
            self.hold(&tracker, &origin, &owner, source, participant);
        }
        if source.batch().is_some() {
            return foreign_batch(source, &self.inner.id, &owner);
        }
        KafkaError::InvalidOptions(format!(
            "the record {}[{}] offset {} is of a subscription that does not belong to the \
             exactly-once pipeline {}; it commits by {owner}: publish its results through the \
             pipeline its `Commit::Transactional` names",
            source.topic(),
            source.partition(),
            source.offset(),
            self.inner.id,
        ))
    }

    /// Refuses a delivery of a subscription no pipeline of this connection commits.
    fn refuse_uncommitted(&self, source: &RecordPosition, participant: Participant) -> KafkaError {
        let id = &self.inner.id;
        let message = format!(
            "the {} {}[{}] offset {} is of a subscription the exactly-once pipeline {id} does not \
             commit: the record is not published, and its input can be committed without it; set \
             `.commit(Commit::Transactional(\"{id}\".into()))` on the subscription (one of \
             another `KafkaBroker` publishes through a pipeline of its own broker)",
            if source.batch().is_some() {
                "batch headed by"
            } else {
                "record"
            },
            source.topic(),
            source.partition(),
            source.offset(),
        );
        let first = self
            .inner
            .reported
            .lock()
            .expect("reported mutex poisoned")
            .insert(participant.0);
        if first {
            error!(target: "ruststream_rdkafka", "{message}");
        }
        KafkaError::InvalidOptions(message)
    }

    /// Holds what `source` stands for in `tracker`, the subscription that commits by `owner`,
    /// and aborts an open window of `owner` that can no longer commit.
    fn hold(
        &self,
        tracker: &CommitTracker,
        origin: &str,
        owner: &str,
        source: &RecordPosition,
        participant: Participant,
    ) {
        // A part read again since belongs to the replay; the others are held all the same.
        let held = source.batch().map_or_else(
            || {
                tracker
                    .hold(
                        participant.1,
                        source.offset(),
                        source.offset(),
                        source.read().map(ReadPosition::generation),
                    )
                    .is_some()
            },
            |parts| {
                parts
                    .iter()
                    .filter_map(|part| {
                        let generation = Some(part.generation());
                        tracker.hold(part.index(), part.lowest, part.highest, generation)
                    })
                    .count()
                    > 0
            },
        );
        if !held {
            return;
        }
        if let Some(pipeline) = tracker.pipeline.get().and_then(|link| link.get()) {
            let failed = pipeline
                .window
                .lock()
                .expect("window mutex poisoned")
                .fail_if_held(tracker);
            if failed {
                pipeline.interrupted.notify_one();
            }
        }
        let first = self
            .inner
            .reported
            .lock()
            .expect("reported mutex poisoned")
            .insert(participant.0);
        let (topic, partition, offset) = (source.topic(), source.partition(), source.offset());
        if first {
            error!(
                target: "ruststream_rdkafka",
                "{origin} commits by the exactly-once pipeline {owner}, but its handler publishes \
                 through the pipeline {}: its offsets stand still from {topic}[{partition}] \
                 offset {offset} on, and nothing behind it is published; publish through \
                 KafkaEosPublish::new(\"{owner}\"), or name {} in its Commit::Transactional",
                self.inner.id,
                self.inner.id,
            );
        } else {
            debug!(
                target: "ruststream_rdkafka",
                "{origin} is held at {topic}[{partition}] offset {offset} too",
            );
        }
    }

    /// Has what `source` stands for read again, after a publish for it failed with no window
    /// to abort: the core acknowledges a delivery whose reply was not published.
    fn read_again(&self, source: &RecordPosition, participant: Participant) {
        let Some(tracker) = self.tracker_of(participant) else {
            return;
        };
        // A part read again since belongs to the replay; the others are marked all the same.
        let marked = source.batch().map_or_else(
            || {
                tracker.lose(
                    participant.1,
                    source.offset(),
                    source.offset(),
                    source.read().map(ReadPosition::generation),
                )
            },
            |parts| {
                parts
                    .iter()
                    .filter(|part| {
                        let generation = Some(part.generation());
                        tracker.lose(part.index(), part.lowest, part.highest, generation)
                    })
                    .count()
                    > 0
            },
        );
        if !marked {
            return;
        }
        // Another publisher may have opened a window over the partition since.
        let failed = self
            .inner
            .window
            .lock()
            .expect("window mutex poisoned")
            .fail_if_held(&tracker);
        if failed {
            self.inner.interrupted.notify_one();
        }
        self.inner.lost.store(true, Ordering::Release);
        self.inner.reread_lost();
    }

    /// The tracker of the subscription `participant` is of.
    fn tracker_of(&self, participant: Participant) -> Option<Arc<CommitTracker>> {
        self.inner
            .sources
            .lock()
            .expect("sources mutex poisoned")
            .iter()
            .filter_map(|source| source.tracker.upgrade())
            .find(|tracker| tracker.id() == participant.0)
    }

    /// Notes why a publish on behalf of `source` failed, which decides whether the delivery's
    /// `retry()` counts.
    fn note_failed(&self, source: &RecordPosition, cause: Refused) {
        let Some(read) = source.read() else {
            return;
        };
        if let Some(tracker) = self.tracker_of(read.partition()) {
            note_refused(&tracker, source, cause);
        }
    }

    /// [`note_failed`](Self::note_failed) for a publish that failed on its own with `error`.
    fn note_own_failure(&self, source: &RecordPosition, error: &KafkaError) {
        let Some(read) = source.read() else {
            return;
        };
        if let Some(tracker) = self.tracker_of(read.partition()) {
            if let Some(parts) = source.batch() {
                for part in parts {
                    tracker.note_own_failure(
                        part.index(),
                        part.generation(),
                        part.lowest,
                        part.highest,
                        error,
                    );
                }
            } else {
                let offset = source.offset();
                let index = read.partition().1;
                tracker.note_own_failure(index, read.generation(), offset, offset, error);
            }
        }
    }

    /// Whose partition a publish on behalf of `source` settles in. A position taken from a
    /// delivery says so itself, and [`survey`](Self::survey) checks that it is one of
    /// this pipeline's; one built by hand means the one subscription reading there.
    fn participant(&self, source: &RecordPosition) -> Result<Participant, KafkaError> {
        if let Some(read) = source.read() {
            return Ok(read.partition());
        }
        let (topic, partition) = source.key();
        let sources = self.inner.sources.lock().expect("sources mutex poisoned");
        let mut readers = sources
            .iter()
            .filter(|source| source.alive())
            .filter_map(|source| source.tracker.upgrade())
            .filter_map(|tracker| {
                let slot = tracker.delivered_slot(&topic, partition)?;
                Some(((tracker.id(), slot), tracker.hands_batches()))
            });
        // The line that hands over the delivery's own position.
        let own = "pass the delivery's own position, `Ctx(position): Ctx<Position>` (in a batch \
                   body, `Ctx<BatchPosition>`), to `.source(..)`";
        let (refused, fix) = match readers.next() {
            // A subscription listed twice is one reader.
            Some((only, batched)) if readers.all(|(other, _)| other == only) => {
                if !batched {
                    return Ok(only);
                }
                // A position built by hand cannot name its batch, and on its own record alone
                // the rest of the batch would be committed without its result.
                (
                    "is read in batches by a subscription",
                    "name the batch with `.source(position)`, `position` taken as \
                     `Ctx(position): Ctx<BatchPosition>`",
                )
            }
            Some(_) => ("is read by several subscriptions", own),
            None => ("has had no delivery to a subscription", own),
        };
        drop(readers);
        drop(sources);
        Err(KafkaError::InvalidOptions(format!(
            "{topic}[{partition}] {refused} of the exactly-once pipeline {}: {fix}",
            self.inner.id,
        )))
    }

    /// Waits for the window to move on. Behind an unanswered commit the wait ends after the
    /// transaction's time: shutdown waits for the waiting handler, and the broker handle, whose
    /// closing ends the commit's wait, closes only after that.
    async fn wait_turn(
        &self,
        moved: Notified<'_>,
        unanswered: bool,
        give_up: &mut Option<Instant>,
    ) -> Result<(), KafkaError> {
        if !unanswered {
            *give_up = None;
            moved.await;
            return Ok(());
        }
        let publisher = &self.inner.publisher;
        let by = *give_up.get_or_insert_with(|| Instant::now() + publisher.transaction_time());
        timeout_at(by, moved)
            .await
            .map_err(|_| publisher.outcome_unknown())
    }

    /// Opens the transaction as the winning publisher and spawns the window's commit task.
    async fn open_window(
        &self,
        source: &RecordPosition,
        participant: Participant,
    ) -> Result<Admitted<'_>, KafkaError> {
        // The begin below can suspend, and the publish that awaits it can be dropped there.
        let opening = Opening(&self.inner);
        // The registry lookup happens once per window, here, and the publish path reads the
        // cached list. A reposition from before this window is already reflected in the
        // sources' bookkeeping, so its flag is cleared: only a seek landing while the window is
        // open has offsets of this window to invalidate.
        let repositioned: Vec<_> = reread_sources(&self.inner.sources, || {
            self.inner.publisher.state().eos_sources(&self.inner.id)
        })
        .iter()
        .filter_map(|source| source.tracker.upgrade())
        .flat_map(|tracker| tracker.take_repositioned())
        .collect();
        let (_, consulted, _) = self.survey(participant);
        let (refused, in_outage) = {
            let mut window = self.inner.window.lock().expect("window mutex poisoned");
            window.supersede(repositioned);
            (
                window.refusal(consulted.as_deref(), participant, source),
                window.outage.is_on(),
            )
        };
        let refusing = refused.is_some();
        let begun = match refused {
            Some(refused) => Err(refused),
            None => self.inner.publisher.begin_while(in_outage).await,
        };
        match begun {
            Ok(()) => {
                // A reposition landing from here on voids the window whatever it holds.
                let mut window = self.inner.window.lock().expect("window mutex poisoned");
                mem::forget(opening);
                window.phase = Phase::Open;
                window.failed = None;
                window.publishing = 0;
                window.enroll(consulted.as_deref(), participant, source);
                // A partition held while the transaction was beginning.
                if let Some(tracker) = consulted.as_deref() {
                    window.fail_if_held(tracker);
                }
                let (epoch, ticket) = (window.epoch, window.ticket());
                let recovered = window.outage.opened();
                drop(window);
                if let Some(lasted) = recovered {
                    outage::say_opened(&self.inner.id, lasted);
                }
                // On the runtime the broker connected on, not the publishing caller's: the
                // publish that opens a window may come from a handler on a dedicated thread,
                // whose runtime may stop while the window still has to commit.
                self.inner
                    .publisher
                    .state()
                    .runtime()
                    .spawn(run_window(Arc::clone(&self.inner)));
                self.inner.phase_changed.notify_waiters();
                Ok(Admitted::new(&self.inner, epoch, ticket))
            }
            Err(err) => {
                let due = if refusing {
                    None
                } else {
                    self.inner
                        .window
                        .lock()
                        .expect("window mutex poisoned")
                        .outage
                        .failed(&err)
                };
                if let Some(lasted) = due {
                    outage::say_failed(&self.inner.id, &err, lasted);
                }
                if refusing {
                    self.read_again(source, participant);
                }
                // And ahead of the pause, which the next publish does not wait behind.
                drop(opening);
                if refusing {
                    self.inner.publisher.pause_if_dead().await;
                } else {
                    self.note_failed(source, Refused::Unopened);
                    // Marked as the guard goes: after the pause, so the next try of the record
                    // is at least that far off, and also when the publish is dropped in it.
                    let _lost = ReadAgain(self, source, participant);
                    self.inner.publisher.pause_after_failed_begin().await;
                }
                Err(err)
            }
        }
    }

    /// Whether any source of the open window has a pending reposition; `participant`'s tracker,
    /// whatever it holds back now, because a hold may land before the caller takes the window's
    /// lock; and whether this pipeline commits it at all. Reads the cached source list (refreshed
    /// once per window) and an atomic per source, so it stays cheap enough for the publish path.
    fn survey(&self, participant: Participant) -> (bool, Option<Arc<CommitTracker>>, bool) {
        let mut voided = false;
        let mut consulted = None;
        let mut committed = false;
        let sources = self.inner.sources.lock().expect("sources mutex poisoned");
        // The trackers alone: this runs on every publish, and a whole source would take a
        // reference to each thing it holds.
        for tracker in sources
            .iter()
            .filter(|source| source.alive())
            .filter_map(|source| source.tracker.upgrade())
        {
            voided = voided || tracker.is_repositioned();
            if tracker.id() == participant.0 {
                committed = true;
                consulted = Some(tracker);
            }
        }
        drop(sources);
        (voided, consulted, committed)
    }
}

/// Stores what `registry` answers in the cached source list, and hands the list back locked.
/// The registry is read under the lock `adopt` pushes under, so a subscription adopted meanwhile
/// is not dropped.
fn reread_sources(
    cached: &Mutex<Vec<EosSource>>,
    registry: impl FnOnce() -> Vec<EosSource>,
) -> MutexGuard<'_, Vec<EosSource>> {
    let mut cached = cached.lock().expect("sources mutex poisoned");
    *cached = registry();
    cached
}

/// Has the record of a publish whose window did not open read again, once dropped.
struct ReadAgain<'a>(&'a EosPipeline, &'a RecordPosition, Participant);

impl Drop for ReadAgain<'_> {
    fn drop(&mut self) {
        self.0.read_again(self.1, self.2);
    }
}

/// The window a publish is opening. Dropped before the window is open, it returns the window to
/// idle for the next publish.
struct Opening<'a>(&'a PipelineInner);

impl Drop for Opening<'_> {
    fn drop(&mut self) {
        let Ok(mut window) = self.0.window.lock() else {
            return;
        };
        window.phase = Phase::Idle;
        drop(window);
        self.0.reread_lost();
        self.0.phase_changed.notify_waiters();
    }
}

enum Admission {
    /// Into the window of this epoch, with this [`Window::ticket`].
    Admitted(u64, u64),
    Wait,
    Opener,
}

/// A publish admitted into a window, until it finishes or is dropped.
struct Admitted<'a> {
    inner: &'a PipelineInner,
    epoch: u64,
    /// [`Window::ticket`] at the admission.
    ticket: u64,
    /// Whether the client answered the publish; one dropped before that left its record behind.
    answered: bool,
    /// Whether the publish failed, which poisons the transaction it was admitted into.
    failed: bool,
}

impl<'a> Admitted<'a> {
    const fn new(inner: &'a PipelineInner, epoch: u64, ticket: u64) -> Self {
        Self {
            inner,
            epoch,
            ticket,
            answered: false,
            failed: false,
        }
    }
}

impl Admitted<'_> {
    /// Takes `error`, which the cluster answered the publish of `source` with, as nobody's where
    /// the whole producer batch can have got it and a publish of another delivery was in flight
    /// beside this one: fails the window, turns the pipeline careful and answers `true`.
    fn refused_in_company(
        &mut self,
        error: &KafkaError,
        tracker: &Arc<CommitTracker>,
        source: &RecordPosition,
        topic: &str,
    ) -> bool {
        if !refuses_a_batch(error) {
            return false;
        }
        let mut window = self.inner.window.lock().expect("window mutex poisoned");
        if self.ticket == window.admissions {
            return false;
        }
        self.failed = true;
        // Under one lock with the refusal, so a neighbour purged for it finds the window failed
        // and neither answers for the transaction nor takes the gap the refusal leaves.
        if window.epoch == self.epoch {
            window.failed.get_or_insert(Failure::Publish);
        }
        window.gap = Some(Gap);
        window.careful.owe(tracker, source);
        let warn = !mem::replace(&mut window.careful.warned, true);
        drop(window);
        self.inner.phase_changed.notify_waiters();
        if warn {
            warn!(
                target: "ruststream_rdkafka",
                pipeline = %self.inner.id,
                topic,
                error = %error,
                "the cluster refused a producer batch, so the pipeline publishes for one delivery \
                 at a time until its records commit; if each is taken alone, set the producer's \
                 message.max.bytes at least 100 bytes below the topic's max.message.bytes",
            );
        }
        true
    }

    /// Fails the window for the publish admitted here, which ended with `error`, and says why it
    /// did. `queued` says the record left for the cluster, so an error that is not the end of the
    /// transaction is the cluster's refusal of it. A producer that died, fenced by another
    /// instance for example, refuses any record, so that is no record's own failure.
    ///
    /// Where the window's transaction was ended under the publish, the failure is its own only if
    /// nothing else can have ended it: the window had not failed, no refusal left a
    /// [gap](Window::gap), and no other delivery's publish was in flight beside it. So a
    /// record whose every publish ends so still reaches its cap. One in company turns the pipeline
    /// careful, and is alone the next time.
    fn fail(
        &mut self,
        error: &KafkaError,
        queued: bool,
        tracker: Option<&Arc<CommitTracker>>,
        source: &RecordPosition,
    ) -> Refused {
        self.failed = true;
        let ended = ends_with_the_transaction(error);
        // Ahead of the window's lock: the producer in use is behind a lock of its own.
        let dead = self.inner.publisher.producer_failed();
        let mut window = self.inner.window.lock().expect("window mutex poisoned");
        let gone = window.epoch != self.epoch;
        if ended && (gone || window.failed.is_some()) {
            return Refused::Superseded;
        }
        // A window that is gone may have had another producer than the one asked.
        // Superseded says nothing against the record: it is read again whatever the handler
        // answers, `drop()` included.
        let cause = if !ended && (gone || !dead) {
            if queued {
                window.gap = Some(Gap);
            }
            Refused::Own
        } else if (dead && !gone) || window.gap.take().is_some() {
            Refused::Superseded
        } else if self.ticket != window.admissions {
            if let Some(tracker) = tracker {
                window.careful.owe(tracker, source);
            }
            Refused::Superseded
        } else {
            Refused::Own
        };
        // Under the lock of the look above, so one purged publish answers and no second.
        if !gone {
            window.failed.get_or_insert(Failure::Publish);
        }
        drop(window);
        self.inner.phase_changed.notify_waiters();
        cause
    }
}

/// Whether the cluster can answer a whole producer batch with `error`, so that a publish may get
/// it for a record beside its own.
fn refuses_a_batch(error: &KafkaError) -> bool {
    use RDKafkaErrorCode as Code;
    let KafkaError::Publish(source) = error else {
        return false;
    };
    matches!(
        source
            .downcast_ref::<ClientError>()
            .and_then(ClientError::rdkafka_error_code),
        Some(
            Code::InvalidMessage
                | Code::MessageSizeTooLarge
                | Code::MessageBatchTooLarge
                | Code::InvalidTimestamp
                | Code::PolicyViolation
                | Code::InvalidRecord
                | Code::InvalidDifferentRecord
        )
    )
}

/// Whether `error` is what a publish gets when its transaction is ended under it: the record was
/// purged out of the producer's queue, or refused because no transaction takes it any more.
fn ends_with_the_transaction(error: &KafkaError) -> bool {
    match error {
        KafkaError::NoTransaction { .. } => true,
        KafkaError::Publish(source) => matches!(
            source.downcast_ref::<ClientError>(),
            Some(ClientError::MessageProduction(
                RDKafkaErrorCode::PurgeQueue
                    | RDKafkaErrorCode::PurgeInflight
                    | RDKafkaErrorCode::State
            ))
        ),
        _ => false,
    }
}

impl Drop for Admitted<'_> {
    fn drop(&mut self) {
        let Ok(mut window) = self.inner.window.lock() else {
            return;
        };
        // The record left behind may still be refused, and nobody hears of the gap that leaves:
        // ahead of the epoch guard, as the gap outlives its window.
        if !self.answered {
            window.gap = Some(Gap);
        }
        // The epoch guard keeps a slow publish from an already-torn-down window off its
        // successor.
        if window.epoch != self.epoch {
            return;
        }
        window.publishing -= 1;
        window.abandoned |= !self.answered;
        if self.failed {
            window.failed.get_or_insert(Failure::Publish);
        }
        let wake = self.failed || (window.publishing == 0 && window.failed.is_some());
        let freed = window.publishing == 0 && mem::take(&mut window.careful.queued);
        drop(window);
        if freed {
            self.inner.phase_changed.notify_waiters();
        }
        if wake {
            self.inner.interrupted.notify_one();
        }
    }
}

/// Notes a refused publish on every record `source` stands for. A position built by hand names
/// no read of its record, so its delivery counts its `retry()`.
fn note_refused(tracker: &CommitTracker, source: &RecordPosition, cause: Refused) {
    if let Some(parts) = source.batch() {
        for part in parts {
            tracker.note_refused(
                part.index(),
                part.generation(),
                part.lowest,
                part.highest,
                cause,
            );
        }
    } else if let Some(read) = source.read() {
        let offset = source.offset();
        tracker.note_refused(read.partition().1, read.generation(), offset, offset, cause);
    }
}

/// A batch of a subscription the pipeline does not commit.
fn foreign_batch(source: &RecordPosition, pipeline: &str, owner: &str) -> KafkaError {
    KafkaError::InvalidOptions(format!(
        "the batch headed by {}[{}] offset {} is of a subscription that does not belong to the \
         exactly-once pipeline {pipeline}; it commits by {owner}: publish its results through the \
         pipeline its `Commit::Transactional` names",
        source.topic(),
        source.partition(),
        source.offset(),
    ))
}

/// The error of a publish on behalf of a record behind a held offset of its partition.
fn behind_held(source: &RecordPosition, held: i64) -> KafkaError {
    KafkaError::InvalidOptions(format!(
        "{}[{}] offset {} cannot be committed: its partition is held at offset {held}, where a \
         publish through an exactly-once pipeline that does not commit this subscription was \
         refused",
        source.topic(),
        source.partition(),
        source.offset(),
    ))
}

/// The error of a publish on behalf of a delivery whose record is being read again.
fn superseded(source: &RecordPosition) -> KafkaError {
    KafkaError::Publish(
        format!(
            "{}[{}] is being read again from offset {} or below, after an aborted EOS window, a failed \
             publish or a reposition; this delivery is superseded by its replay",
            source.topic(),
            source.partition(),
            source.offset(),
        )
        .into(),
    )
}

/// The error of a publish from a batch some of whose records went back, which is often not the
/// partition `source` names.
fn batch_superseded(source: &RecordPosition, topic: &str, partition: i32) -> KafkaError {
    KafkaError::Publish(
        format!(
            "{}[{}] offset {}: the batch holding it has records of {topic}[{partition}], which is \
             being read again or has left this subscription; a batch any of whose records has \
             gone back publishes nothing more",
            source.topic(),
            source.partition(),
            source.offset(),
        )
        .into(),
    )
}

/// The shortest pause between two looks for positions to commit, whatever the commit interval.
const IDLE_FLOOR: Duration = Duration::from_millis(10);

/// Once per commit interval, commits what settled with no window to carry it: a handler that
/// publishes nothing opens none. Ends with the pipeline, which it holds only while it commits.
async fn commit_idle_positions(pipeline: Weak<PipelineInner>, interval: Duration) {
    let mut failing = false;
    loop {
        sleep(interval.max(IDLE_FLOOR)).await;
        let Some(inner) = pipeline.upgrade() else {
            return;
        };
        if inner.publisher.state().ensure_open(&inner.id).is_err() {
            return;
        }
        match commit_idle(&inner).await {
            Ok(_) => failing = false,
            Err(err) => {
                // A begin that failed is said by the outage it belongs to.
                let said = inner
                    .window
                    .lock()
                    .expect("window mutex poisoned")
                    .outage
                    .is_on();
                if !said && !mem::replace(&mut failing, true) {
                    warn!(
                        target: "ruststream_rdkafka",
                        pipeline = %inner.id,
                        error = %err,
                        "offsets of records that published nothing are not committed; the next \
                         commit interval tries again",
                    );
                }
            }
        }
    }
}

/// Runs a window with no publishes where a settled position is past the last committed one.
/// Nothing is rewound when it fails: it produced nothing. `false` where a window holds the
/// pipeline, so nothing was looked at.
async fn commit_idle(inner: &PipelineInner) -> Result<bool, KafkaError> {
    let state = inner.publisher.state();
    // A record refused for naming no source is acknowledged all the same, and committing it
    // would lose it.
    if state.refused_unsourced() {
        return Ok(true);
    }
    drop(reread_sources(&inner.sources, || {
        state.eos_sources(&inner.id)
    }));
    let sources = inner.live_sources();
    if !sources
        .iter()
        .any(|source| source.tracker.has_uncommitted())
    {
        return Ok(true);
    }
    {
        let mut window = inner.window.lock().expect("window mutex poisoned");
        if window.phase != Phase::Idle {
            return Ok(false);
        }
        window.phase = Phase::Opening;
    }
    // Back to idle if the begin fails or this future is dropped in it.
    let opening = Opening(inner);
    // As a window's opening does: a reposition from before this one is already in the positions
    // it takes, and only one landing from here on voids it.
    let repositioned: Vec<_> = sources
        .iter()
        .flat_map(|source| source.tracker.take_repositioned())
        .collect();
    let in_outage = {
        let mut window = inner.window.lock().expect("window mutex poisoned");
        window.supersede(repositioned);
        window.outage.is_on()
    };
    if let Err(err) = inner.publisher.begin_while(in_outage).await {
        drop(opening);
        let due = inner
            .window
            .lock()
            .expect("window mutex poisoned")
            .outage
            .failed(&err);
        if let Some(lasted) = due {
            outage::say_failed(&inner.id, &err, lasted);
        }
        inner.publisher.pause_if_dead().await;
        return Err(err);
    }
    mem::forget(opening);
    let recovered = {
        let mut window = inner.window.lock().expect("window mutex poisoned");
        window.phase = Phase::Committing;
        window.outage.opened()
    };
    if let Some(lasted) = recovered {
        outage::say_opened(&inner.id, lasted);
    }
    let outcome = try_commit(inner, &sources).await;
    if outcome.is_err() {
        abort_window(inner).await;
    }
    end_window(inner);
    match outcome {
        Ok(()) | Err(Abort::Retried) => Ok(true),
        Err(Abort::Commit(err) | Abort::Failed(err)) => Err(err),
        Err(Abort::Stalled(stall)) => Err(KafkaError::Publish(stall.into())),
    }
}

/// Hands the pipeline to the next window.
fn end_window(inner: &PipelineInner) {
    {
        let mut window = inner.window.lock().expect("window mutex poisoned");
        window.phase = Phase::Idle;
        window.enrolled.clear();
        window.commit_sent = false;
        window.hurried = false;
        window.failed = None;
        window.abandoned = false;
        window.epoch += 1;
    }
    inner.reread_lost();
    inner.phase_changed.notify_waiters();
}

/// Has the subscription behind `source` hold `pipeline` until it closes.
fn keep(source: &EosSource, pipeline: &Arc<PipelineInner>) {
    if let Some(tracker) = source.tracker.upgrade() {
        *tracker
            .keeper
            .lock()
            .expect("pipeline keeper mutex poisoned") = Some(Arc::clone(pipeline));
    }
}

/// Commits what a subscription of `topic` that is being dropped has settled, while its consumer
/// still belongs to the group. [`ConnectedKafkaBroker::shutdown`] waits for it.
///
/// Settled positions that no pipeline ever took up are warned about here and not sooner: a
/// publisher paired after the subscription came up may still name its id.
pub(crate) fn farewell(tracker: &CommitTracker, commit: &Commit, topic: &str) {
    let kept = tracker
        .keeper
        .lock()
        .expect("pipeline keeper mutex poisoned")
        .take();
    let Some(inner) = kept else {
        if let Commit::Transactional(id) = commit
            && tracker.has_uncommitted()
        {
            warn!(
                target: "ruststream_rdkafka",
                topic = %topic,
                "no exactly-once publisher holds the pipeline id {id:?} of this subscription, \
                 so its offsets are not committed and its records are read again after a \
                 restart; mount a publisher with `KafkaEosPublish::new({id:?})`, or take \
                 another commit mode",
            );
        }
        return;
    };
    let state = inner.publisher.state();
    if state.ensure_open(&inner.id).is_err() {
        return;
    }
    drop(reread_sources(&inner.sources, || {
        state.eos_sources(&inner.id)
    }));
    // Holds the consumer, and with it the group's membership, until the commit is over.
    let Some(source) = inner
        .live_sources()
        .into_iter()
        .find(|source| source.tracker.id() == tracker.id())
    else {
        return;
    };
    if !source.tracker.close_uncommitted() {
        return;
    }
    let pipeline = Arc::clone(&inner);
    let closing = topic.to_owned();
    let task = state.runtime().spawn(async move {
        commit_last(&pipeline, &source, &closing).await;
        drop(source);
    });
    state.add_farewell(Farewell {
        pipeline: inner.id.clone(),
        topic: topic.to_owned(),
        task,
    });
}

/// Commits what `source`, a closed subscription of `topic`, has settled, or says why it is not
/// known to be committed.
async fn commit_last(pipeline: &PipelineInner, source: &LiveSource, topic: &str) {
    // A window that commits takes these positions along, and another publish may take the
    // pipeline each time it is free.
    loop {
        if !source.tracker.has_uncommitted() {
            // Taken back is not committed, and the consumer that would read it again is gone.
            if source.tracker.has_abandoned() {
                say_unconfirmed(
                    &pipeline.id,
                    topic,
                    &"its window was aborted, or its partition moved, before they were \
                      committed",
                );
            }
            break;
        }
        let phase_changed = pipeline.phase_changed.notified();
        match commit_idle(pipeline).await {
            Ok(true)
                if pipeline.publisher.state().refused_unsourced()
                    && source.tracker.has_uncommitted() =>
            {
                say_unconfirmed(
                    &pipeline.id,
                    topic,
                    &"after a record that named no source, nothing is committed without a \
                      publish",
                );
                break;
            }
            // A delivery that settled while the commit was under way is not in it.
            Ok(true) => continue,
            Ok(false) => {}
            Err(err) => {
                warn!(
                    target: "ruststream_rdkafka",
                    pipeline = %pipeline.id,
                    topic = %topic,
                    error = %err,
                    "the last offsets of a closing subscription are not committed",
                );
                break;
            }
        }
        let stuck = {
            let mut window = pipeline.window.lock().expect("window mutex poisoned");
            if window.phase != Phase::Idle {
                window.hurried = true;
            }
            window.waits_for(&source.tracker)
        };
        pipeline.interrupted.notify_one();
        // A window waiting for a delivery nobody will settle now is left to its deadline.
        if stuck {
            say_unconfirmed(
                &pipeline.id,
                topic,
                &"its window waits for a delivery that will not be settled",
            );
            return;
        }
        phase_changed.await;
    }
}

/// The per-window task: sleeps out the commit interval, closes admission, waits for the
/// participants to settle, and commits (or aborts and seeks back).
async fn run_window(inner: Arc<PipelineInner>) {
    stay_open(&inner).await;
    let outcome = commit_window(&inner).await;
    let closed = inner.publisher.state().ensure_open(&inner.id).is_err();
    match &outcome {
        Ok(()) => {}
        // Nothing more can be learned about the commit, so nothing is rewound on a guess.
        Err(Abort::Commit(_)) if closed => {}
        Err(_) => abort_window(&inner).await,
    }
    end_window(&inner);
    match outcome {
        Ok(()) => {}
        Err(Abort::Retried) => debug!(
            target: "ruststream_rdkafka",
            pipeline = %inner.id,
            "EOS window aborted for a retried delivery; its sources seek back and the window \
             redelivers",
        ),
        Err(Abort::Commit(err)) if closed => error!(
            target: "ruststream_rdkafka",
            pipeline = %inner.id,
            error = %err,
            "the publisher closed before the EOS window's commit finished",
        ),
        Err(Abort::Stalled(stall)) => error!(
            target: "ruststream_rdkafka",
            pipeline = %inner.id,
            "{stall}; the window is aborted and redelivers",
        ),
        Err(Abort::Commit(err) | Abort::Failed(err)) => error!(
            target: "ruststream_rdkafka",
            pipeline = %inner.id,
            error = %err,
            "EOS window aborted; its sources seek back and the window redelivers",
        ),
    }
}

/// Resolves with the first of `waiters`, and never when there are none.
async fn any(waiters: Vec<Pin<Box<Notified<'_>>>>) {
    if waiters.is_empty() {
        pending::<()>().await;
    }
    select_all(waiters).await;
}

/// Holds the window open for the commit interval, or until it can no longer commit.
///
/// A seek voids everything the window would commit, and so does a retry of a delivery that
/// published into it: waiting out the rest of the interval would only strand the replayed
/// deliveries behind a transaction that is going to abort.
async fn stay_open(inner: &PipelineInner) {
    let closes = Instant::now() + inner.interval;
    let sources: Vec<LiveSource> = inner
        .sources
        .lock()
        .expect("sources mutex poisoned")
        .iter()
        .filter_map(EosSource::upgrade)
        .collect();
    loop {
        // Waiters first, flags second: what lands between the two is caught by the
        // already-registered waiters.
        let repositions = sources
            .iter()
            .map(|source| Box::pin(source.tracker.reposition_waiter()))
            .collect();
        let interrupted = inner.interrupted.notified();
        if inner.has_failed()
            || inner.window.lock().expect("window mutex poisoned").hurried
            || sources
                .iter()
                .any(|source| source.tracker.is_repositioned())
        {
            return;
        }
        tokio::select! {
            () = sleep_until(closes) => return,
            () = any(repositions) => return,
            () = interrupted => {}
        }
    }
}

/// Names the offsets each window's commit carries, so the group's offsets tell whether that very
/// commit went through: `rs1:{pipeline instance}:{window}`.
struct Tokens {
    /// Drawn once per pipeline, so a restarted process repeats no token.
    instance: u64,
}

impl Tokens {
    fn new() -> Self {
        Self {
            instance: RandomState::new().hash_one(()),
        }
    }

    fn of(&self, window: u64) -> String {
        format!("rs1:{:016x}:{window}", self.instance)
    }
}

/// Commits the window: settle-wait, offsets into the transaction, commit. An error leaves the
/// transaction to the abort path.
async fn commit_window(inner: &PipelineInner) -> Result<(), Abort> {
    let sources = wait_settled(inner).await?;
    try_commit(inner, &sources).await?;
    Ok(())
}

/// Waits until every participant has settled up to its enrolled offset, for as
/// long as the transaction's work may take. Returns the sources to commit.
async fn wait_settled(inner: &PipelineInner) -> Result<Vec<LiveSource>, Abort> {
    let deadline = inner.publisher.work_deadline();
    loop {
        // Read again on every turn: a window that opened again for a retried delivery admits
        // subscriptions that came up since.
        let sources = inner.live_sources();
        // Waiters first, condition second: an advance between the two is caught by the
        // already-registered waiters.
        let wakes: Vec<_> = sources
            .iter()
            .flat_map(|source| {
                [
                    source.tracker.advance_waiter(),
                    source.tracker.reposition_waiter(),
                ]
            })
            .map(Box::pin)
            .collect();
        let interrupted = inner.interrupted.notified();
        let Some(unsettled) = inner.close(&sources)? else {
            drop(wakes);
            return Ok(sources);
        };
        let Unsettled {
            topic,
            partition,
            up_to,
            ..
        } = &unsettled;
        if sources.is_empty() {
            return Err(Abort::Failed(KafkaError::InvalidOptions(format!(
                "EOS pipeline has no registered sources for its id; is the subscription in \
                 `Commit::Transactional` mode with the matching pipeline id? (waiting on \
                 {topic}[{partition}] up to offset {up_to})",
            ))));
        }
        debug!(
            target: "ruststream_rdkafka",
            topic = %topic,
            partition = partition,
            up_to = up_to,
            "EOS window waiting for participants to settle",
        );
        tokio::select! {
            () = any(wakes) => {}
            () = interrupted => {}
            () = sleep_until(deadline) => {
                return Err(Abort::Stalled(stalled(&inner.publisher, &sources, &unsettled)));
            }
        }
    }
}

/// Names the delivery a window gave up waiting for.
fn stalled(
    publisher: &KafkaTransactionalPublisher,
    sources: &[LiveSource],
    unsettled: &Unsettled,
) -> String {
    let Unsettled {
        participant,
        topic,
        partition,
        up_to,
    } = unsettled;
    let (origin, offset) = reader(sources, *participant)
        .and_then(|source| {
            let offset = source.tracker.first_outstanding(topic, *partition)?;
            Some((&*source.origin, offset))
        })
        // The partition left its source after the delivery came.
        .unwrap_or(("an unknown subscription", *up_to));
    format!(
        "EOS window stalled: the handler of {origin}, has not settled {topic}[{partition}] \
         offset {offset} after {:?} of the transaction's {:?} (it hangs, or keeps answering \
         retry)",
        publisher.work_time(),
        publisher.transaction_time(),
    )
}

/// One source's part of a window's commit.
struct Taken<'a> {
    source: &'a LiveSource,
    group: Group,
    settled: Vec<Settled>,
}

/// Takes what each source commits and checks that it is still the whole window: a rebalance or a
/// seek empties positions after [`wait_settled`] saw them, and output committed without them would
/// be produced again.
fn take_positions<'a>(
    inner: &PipelineInner,
    sources: &'a [LiveSource],
) -> Result<Vec<Taken<'a>>, KafkaError> {
    let mut taken = Vec::with_capacity(sources.len());
    for source in sources {
        // The group first, so a position never goes out under a later generation than its own: a
        // rebalance from here on is seen by the check below, or by the cluster, which knows the
        // generation this group names.
        let group = source.group();
        let settled = source.tracker.settled();
        if !settled.is_empty() {
            taken.push(Taken {
                source,
                group: group?,
                settled,
            });
        }
    }
    let window = inner.window.lock().expect("window mutex poisoned");
    let covered = window.enrolled.iter().all(|(participant, enrolled)| {
        taken
            .iter()
            .filter(|part| part.source.tracker.id() == participant.0)
            .flat_map(|part| &part.settled)
            .any(|settled| {
                let (topic, partition) = &settled.partition;
                *topic == enrolled.topic
                    && *partition == enrolled.partition
                    && enrolled.highest < settled.next
            })
    });
    let moved = sources
        .iter()
        .any(|source| source.tracker.is_repositioned());
    drop(window);
    if !covered || moved {
        return Err(KafkaError::InvalidOptions(
            "a partition of this window was revoked or repositioned before its offsets were \
             taken; the window is delivered again"
                .to_owned(),
        ));
    }
    Ok(taken)
}

/// Adds every source's settled positions (with its group metadata) to the transaction and
/// commits it.
async fn try_commit(inner: &PipelineInner, sources: &[LiveSource]) -> Result<(), Abort> {
    let token = inner
        .tokens
        .of(inner.window.lock().expect("window mutex poisoned").epoch);
    let parts = take_positions(inner, sources)?;
    // Asked after the positions were read: a record is refused before it is acknowledged, so a
    // refusal the positions already pass is seen here.
    if inner.publisher.state().refused_unsourced()
        && inner
            .window
            .lock()
            .expect("window mutex poisoned")
            .enrolled
            .is_empty()
    {
        return Err(Abort::Retried);
    }
    let mut sent = Vec::with_capacity(parts.len());
    for Taken {
        source,
        group,
        settled,
    } in parts
    {
        // From here a rebalance is the cluster's to catch: it takes the offsets only from the
        // group's current generation, and the window aborts when it refuses them.
        group
            .send_offsets(&inner.publisher, &settled, &token)
            .await?;
        sent.push((source, settled));
    }
    inner
        .window
        .lock()
        .expect("window mutex poisoned")
        .commit_sent = true;
    // Publishers already waiting start counting their wait from here.
    inner.phase_changed.notify_waiters();
    if let Err(err) = commit_answered(inner).await {
        // The mark is the one witness: after a replay the group already holds the offsets this
        // commit sent, the client offers no DescribeTransactions, and the coordinator would report
        // only the newest producer's state.
        if !(inner.publisher.commit_in_doubt() && went_through(inner, &sent, &token).await) {
            return Err(Abort::Commit(err));
        }
        warn!(
            target: "ruststream_rdkafka",
            pipeline = %inner.id,
            error = %err,
            "the group's offsets show that the EOS window committed; the publisher is dead",
        );
    }
    for (source, settled) in sent {
        for settled in &settled {
            source.tracker.committed(settled);
        }
    }
    Ok(())
}

/// Asks the group's offsets whether the commit that carried `token` went through, for as long as
/// they cannot be read. `false` also once the broker handle closed.
async fn went_through(
    inner: &PipelineInner,
    sent: &[(&LiveSource, Vec<Settled>)],
    token: &str,
) -> bool {
    let mut reported = false;
    loop {
        if inner.publisher.state().ensure_open(&inner.id).is_err() {
            return false;
        }
        let mut unread = None;
        for (source, settled) in sent {
            match source.committed_under(settled, token).await {
                Ok(true) => return true,
                Ok(false) => {}
                Err(err) => unread = Some(err),
            }
        }
        let Some(err) = unread else {
            return false;
        };
        if !mem::replace(&mut reported, true) {
            warn!(
                target: "ruststream_rdkafka",
                pipeline = %inner.id,
                error = %err,
                "the group's offsets cannot be read; the EOS window waits for them",
            );
        }
        sleep(OFFSETS_RETRY).await;
    }
}

/// Commits, asking again for as long as the commit is sent and not answered: the window neither
/// rewinds nor aborts before it knows how the transaction ended.
async fn commit_answered(inner: &PipelineInner) -> Result<(), KafkaError> {
    #[cfg(all(test, feature = "testing"))]
    if let Some(answer) = model::kept_answer(inner).await {
        return answer;
    }
    let mut reported = false;
    loop {
        match inner.publisher.commit().await {
            Err(KafkaError::TransactionOutcomeUnknown { .. }) => {
                if !mem::replace(&mut reported, true) {
                    warn!(
                        target: "ruststream_rdkafka",
                        pipeline = %inner.id,
                        "the EOS window's commit is not answered; the window waits for it",
                    );
                }
            }
            answered => return answered,
        }
    }
}

fn group_metadata(
    consumer: &StreamConsumer<TrackingContext>,
) -> Result<ConsumerGroupMetadata, KafkaError> {
    consumer.group_metadata().ok_or_else(no_group_metadata)
}

fn no_group_metadata() -> KafkaError {
    KafkaError::Publish(
        "the source consumer has no group metadata (not a group member yet or already closed); \
         cannot commit its offsets transactionally"
            .to_owned()
            .into(),
    )
}

/// The abort path: take every enrolled partition back to the last committed offset (or the first
/// one it was delivered), and abort the transaction, so the whole window redelivers promptly
/// instead of waiting for a rebalance.
///
/// Deliveries still running for those partitions are superseded by the replay. A partition that
/// a seek or a rebalance moved while the window was open stays where that put it.
async fn abort_window(inner: &PipelineInner) {
    let sources = inner.live_sources();
    let enrolled = {
        let mut window = inner.window.lock().expect("window mutex poisoned");
        window.failed.get_or_insert(Failure::Aborting);
        mem::take(&mut window.enrolled)
    };
    // The remembered position is right after any abort, because nothing was committed. The
    // broker's offset is not a position to read from: a seek may have moved the subscription
    // away from it.
    let mut reads = Vec::new();
    for (participant, enrolled) in &enrolled {
        if let Some(source) = reader(&sources, *participant) {
            reads.extend(source.rewind(&enrolled.topic, enrolled.partition));
        }
    }
    for source in &sources {
        reads.extend(source.tracker.take_repositioned());
    }
    inner
        .window
        .lock()
        .expect("window mutex poisoned")
        .supersede(reads);
    abort_transaction(inner).await;
    // The abort refused or purged whatever was still being published. The next transaction
    // opens once those publishes returned, so none of them can reach it.
    let deadline = Instant::now() + inner.publisher.transaction_time();
    loop {
        let interrupted = inner.interrupted.notified();
        let publishing = inner
            .window
            .lock()
            .expect("window mutex poisoned")
            .publishing;
        if publishing == 0 || timeout_at(deadline, interrupted).await.is_err() {
            return;
        }
    }
}

/// Aborts what is left of the window's transaction: a commit that failed has usually closed it
/// already.
async fn abort_transaction(inner: &PipelineInner) {
    if let Err(err) = inner.publisher.abort().await
        && !matches!(err, KafkaError::NoTransaction { .. })
    {
        error!(
            target: "ruststream_rdkafka",
            pipeline = %inner.id,
            error = %err,
            "EOS window abort failed; the next transaction settles it, and the cluster aborts it \
             at its broker-side timeout",
        );
    }
}

/// The header a `Commit::Transactional` delivery carries its source coordinates in, as
/// `"{partition}:{offset}@{read}:{topic}"`, where `read` tells one read of the record from a
/// later one.
///
/// It is how [`EosReplies`] reads the coordinates under any handler context: the headers are all a
/// transform generic over the context sees of the delivery. It stays on the delivery, and a
/// publish that copies a delivery's headers onto its record leaves it off the wire.
pub(crate) const EOS_SOURCE_HEADER: &str = "kafka-eos-source";

pub(crate) fn encode_source(
    topic: &str,
    partition: i32,
    offset: i64,
    read: ReadPosition,
) -> String {
    // Room for the widest coordinates in one allocation: the numbers of a real delivery are far
    // shorter than their types allow.
    let mut source = String::with_capacity(topic.len() + 48);
    write!(source, "{partition}:{offset}@{read}:{topic}").expect("a string takes any text");
    source
}

fn decode_source(value: &str) -> Option<RecordPosition> {
    let mut parts = value.splitn(3, ':');
    let partition = parts.next()?.parse().ok()?;
    let (offset, read) = parts.next()?.split_once('@')?;
    let topic = parts.next()?;
    let source = RecordPosition::new(topic, partition, offset.parse().ok()?);
    Some(source.read_in(Some(read.parse().ok()?)))
}

/// The transform pairing a reply with the delivery it answers, as the
/// [`source`](EosPublishSteps::source) step does for a slot's publish.
///
/// It is a [`PublishTransform`] for the reply to a single delivery and a
/// [`BatchPublishTransform`] for the replies of a batch.
///
/// A replying handler over an exactly-once pipeline names it as the mount site's
/// transform step, right after the policy:
/// `b.include(enrich).out_reply(KafkaEosPublish::new("enrich-1")).transform(EosReplies)`. Every
/// reply then joins the pipeline's open window paired with its delivery's consumed offset,
/// making the publishing-handler form exactly-once end to end - the handler just returns the
/// value. The chain takes the codec the same way, with a `.codec(..)` step.
///
/// A reply the cluster does not take, one too large for example, is acknowledged too, and the
/// record is read again. That counts as an attempt: at the cap of `max_attempts(..)` the record
/// goes to the declared dead letter, past the transforms and publish layers of `.out_retry(..)`,
/// and `.error` does not hear of it. With none declared it is dropped with an error in the log. A
/// batch of replies takes all its records there (see [`EosPipeline`]).
///
/// Write both: the transform on the mount, and
/// [`Commit::Transactional`](crate::Commit::Transactional) with the pipeline's id on the
/// subscription. A delivery is acknowledged although its reply was not published, so where one
/// of the two is missing there is no reply and the input can be lost. Without the transform
/// (`for_batch(EosReplies)` names no batch position either) or from a subscription in another
/// commit mode, the publish fails and the first failure for a destination is logged as an error.
/// Where the two ids differ, the delivery is refused and held: the committed offset does not pass
/// it. A pipeline of another `KafkaBroker` cannot hold it, and the copy `retry_after` or
/// `max_attempts` publishes is refused again. A
/// [`TestApp`](ruststream::testing::TestApp) test that checks the reply catches all of this at
/// once.
///
/// It mounts over an exactly-once pipeline alone, whose per-record settings are the
/// [`EosOptions`] it writes. The `retry_after` deferred-republish fallback does not
/// apply to these replies either: a delayed copy would break the offset-record pairing.
///
/// The reply to a single delivery takes the coordinates from the delivery's headers, so its
/// handler needs no context: bare handlers (no ctx parameter, no `Ctx` extractors) work.
///
/// A batch body's replies take the batch's [`Position`](crate::context::keys::Position) and
/// commit with every record of the batch. Their mount names the step
/// `.batch_transform(EosReplies)`, and the body takes
/// [`Ctx<BatchPosition>`](crate::context::keys::BatchPosition) as `_: Ctx<BatchPosition>`; the
/// key's example is the whole mount. A body that also takes the seek handle names the whole
/// `ctx: &mut Context<'_, KafkaBatchContext>` instead. A batch body that names neither does not
/// mount:
///
/// ```compile_fail,E0277
/// use ruststream_rdkafka::prelude::*;
/// # #[derive(serde::Deserialize)]
/// # struct Order { id: u64 }
/// # #[derive(serde::Serialize, Outgoing)]
/// # #[outgoing(name = "invoices")]
/// # struct Invoice { id: u64 }
///
/// #[subscriber(KafkaTopic::new("orders").commit(Commit::Transactional("bill-1".into())), reply)]
/// async fn bill(orders: &[Order]) -> Vec<Invoice> {
///     orders.iter().map(|order| Invoice { id: order.id }).collect()
/// }
///
/// fn app() -> RustStream {
///     RustStream::new(AppInfo::new("billing", "0.1.0")).with_broker(
///         KafkaBroker::new(["localhost:9092"]),
///         |b| {
///             b.include(bill.batch(nonzero!(16)))
///                 .out_reply(EosPublish::new("bill-1"))
///                 .batch_transform(EosReplies)
///                 .build()
///         },
///     )
/// }
/// ```
#[derive(Debug, Clone, Copy, Default)]
pub struct EosReplies;

impl<C> PublishTransform<ForReply<C>, EosOptions> for EosReplies {
    // The coordinates come from the delivery being answered, and the destination is whatever the
    // reply already declares: this transform reads, it never names.
    type Destination = Reads;

    fn apply(
        &self,
        out: &mut Outgoing<'_>,
        options: &mut Option<EosOptions>,
        cx: &PublishContext<'_, C>,
    ) {
        // The runtime writes one more into the retry count of the copy it publishes for a
        // delivery, which is left without a source: a header forwarded into a reply is equal.
        if !out.headers().is_empty() && retry_count_of(out.headers()) > retry_count_of(cx.headers())
        {
            return;
        }
        let source = cx
            .headers()
            .get_str(EOS_SOURCE_HEADER)
            .and_then(decode_source);
        match source {
            Some(source) => *options = Some(options.take().unwrap_or_default().source(source)),
            None => options.get_or_insert_default().mark_uncommitted(),
        }
    }
}

/// A batch context that says where its batch is. It carries the diagnostic of a batch body that
/// mounts [`EosReplies`] and names none.
#[diagnostic::on_unimplemented(
    message = "`EosReplies` reads a batch's position from `KafkaBatchContext`, which this batch handler does not name",
    label = "this batch handler names no `KafkaBatchContext`",
    note = "take `_: Ctx<BatchPosition>` in the batch handler, or \
            `ctx: &mut Context<'_, KafkaBatchContext>` where it also takes the seek handle"
)]
trait NamesBatch: Sized {
    fn position(cx: &PublishContext<'_, Self>) -> RecordPosition;
}

impl NamesBatch for KafkaBatchContext {
    fn position(cx: &PublishContext<'_, Self>) -> RecordPosition {
        cx.context(Position)
    }
}

// A batch's replies have no delivery headers to read, so the batch's context names them.
impl<C: NamesBatch> BatchPublishTransform<C, EosOptions> for EosReplies {
    fn apply(
        &self,
        _out: &mut Outgoing<'_>,
        options: &mut Option<EosOptions>,
        cx: &PublishContext<'_, C>,
    ) {
        let position = C::position(cx);
        // Only a transactional subscription's positions carry where their record was read.
        if position.read().is_some() {
            *options = Some(options.take().unwrap_or_default().source(position));
        } else {
            options.get_or_insert_default().mark_uncommitted();
        }
    }
}

impl Publisher for EosPipeline {
    // The record goes out through the transactional publisher underneath, which reads the bytes.
    type Payload = Lend;
    type Error = KafkaError;
    type Options = EosOptions;

    /// Publishes `msg` into the pipeline's open window, paired with the delivery the options name
    /// as its [`source`](EosPublishSteps::source).
    ///
    /// The record joins the window's transaction and becomes visible at its commit, atomically
    /// with the source position. Publish, then return `Ack`: the settled watermark is what
    /// releases the window's commit.
    ///
    /// The copy the runtime publishes for a delivery, a dead letter or a `retry_after` copy,
    /// joins no window: bound to the retry slot, the pipeline sends it at once through the
    /// connection's plain producer.
    ///
    /// # Errors
    ///
    /// Returns [`KafkaError::InvalidOptions`] when the options name no source, or a position built
    /// by hand for a partition that none of the pipeline's subscriptions, or several of them, has
    /// delivered from, or that is read in batches, or a delivery of a subscription that has stopped
    /// or does not name this pipeline's id in
    /// [`Commit::Transactional`](crate::Commit::Transactional),
    /// [`KafkaError::Closed`] once the broker has shut down, and [`KafkaError::Publish`] when
    /// opening the transaction or producing the record fails, or when the delivery's window
    /// aborted and its record is being delivered again. The right response to a failed publish is
    /// to fail the handler (`retry()`): the record comes back either way. Three
    /// [`KafkaError::InvalidOptions`] refusals are the exception, and mark nothing to be read
    /// again: of a position built by hand, of a record that names no source, and of a delivery of a
    /// subscription that no pipeline commits. There the handler has to answer `retry()`, or the
    /// mount has to be put right.
    /// [`KafkaError::TransactionOutcomeUnknown`] when the window before has not had its commit
    /// answered within the transaction's time.
    ///
    /// A broker refuses a producer batch whole, so a record it will not take (too large for the
    /// topic, say) fails the publishes batched with it. Where a publish of another delivery was in
    /// flight, such a refusal is no attempt of any record. The pipeline then publishes for one
    /// delivery, or one batch, at a time until those records are committed, and a refusal is then
    /// that delivery's own. It is logged once. So the guilty record is refused once more than
    /// `max_attempts(..)` says, and its handler may run more often still. The window after a
    /// refusal may be aborted too, and its records delivered again. A producer whose
    /// `message.max.bytes` is at least 100 bytes below the topic's `max.message.bytes` refuses a
    /// large record itself, and the records beside it are not touched.
    ///
    /// A handler that answers `drop()` to a failed publish gives the record up: the replay passes
    /// over it. After a refusal shared by a batch a `drop()` is not final: the record comes back
    /// once more, alone, and a `drop()` there is. A `retry()` after a publish whose transaction
    /// did not open, or that waited out an unanswered commit, is no attempt of the record: an
    /// outage spends none of `max_attempts(..)`. A record on its last attempt (always with
    /// `max_attempts(1)`, or with `dead_letter` and no cap) is still sent to the dead letter by
    /// such a `retry()`.
    ///
    /// # Cancel safety
    ///
    /// Not cancel safe: dropping the future may leave the record in the window's transaction. A
    /// handler that drops its publish in every window keeps a bad record of the same windows from
    /// reaching its cap.
    ///
    /// # Panics
    ///
    /// Panics when the internal window mutex is poisoned, which requires a prior panic
    /// inside the pipeline (an invariant violation, not an operational failure).
    async fn send<'msg>(
        &self,
        msg: OutgoingMessage<'msg>,
        options: Option<&Self::Options>,
        _by: FromFramework,
    ) -> KafkaOutcome<'msg> {
        // A run-time check because the core hands a publisher its settings as an option every
        // publish may leave empty: a reply is published with whatever the mount site's transforms
        // wrote, and nothing in the types says a transform wrote this one.
        let Some((options, source)) =
            options.and_then(|options| Some((options, options.source_setting()?)))
        else {
            // The copy the runtime publishes for a delivery names no source: it follows the
            // delivery's settle, and a window that a neighbour aborts would take it along.
            if letter::of_settled_delivery(self.inner.publisher.state(), msg.headers()) {
                // Boxed, so a publish into a window holds nothing of it.
                let copy = self
                    .inner
                    .publisher
                    .send_outside(msg, options.map(EosOptions::record));
                return Box::pin(copy).await;
            }
            let uncommitted = options.is_some_and(EosOptions::answers_uncommitted);
            return refused(self.refuse_unsourced(msg.name(), uncommitted), msg);
        };
        let mut admitted = match self.admit(source).await {
            Ok(admitted) => admitted,
            Err(error) => return refused(error, msg),
        };
        let topic = msg.name();
        // Set where the client refused the record at once: it was never queued, so no batch.
        let mut unqueued = false;
        let sent = self
            .inner
            .publisher
            .publish_in_transaction(msg, Some(options.record()), &mut unqueued)
            .await;
        admitted.answered = true;
        if let Err(refused) = &sent {
            // Ahead of `admitted`, whose drop wakes the window to abort.
            if !unqueued && self.refused_in_company(&mut admitted, refused.error(), source, topic) {
                // Nothing is found against this record: the replay answers for it.
                self.note_failed(source, Refused::Superseded);
            } else {
                let tracker = self.tracker_read(source);
                match admitted.fail(refused.error(), !unqueued, tracker.as_ref(), source) {
                    Refused::Own => self.note_own_failure(source, refused.error()),
                    cause => self.note_failed(source, cause),
                }
            }
        }
        sent
    }
}

#[cfg(all(test, feature = "testing"))]
mod model;

#[cfg(test)]
mod tests {
    #[cfg(feature = "testing")]
    use std::num::NonZeroU32;
    use std::pin::pin;
    #[cfg(feature = "testing")]
    use std::{error::Error, future::poll_fn, iter::successors, thread};

    use futures::StreamExt as _;
    use futures::executor::block_on;
    use futures::future::join;
    #[cfg(feature = "testing")]
    use futures::future::join_all;
    #[cfg(feature = "testing")]
    use futures::poll;
    use rdkafka::mocking::MockCluster;
    #[cfg(feature = "testing")]
    use rdkafka::types::{RDKafkaApiKey, RDKafkaRespErr};
    #[cfg(feature = "testing")]
    use ruststream::testing::InProcess as _;
    #[cfg(feature = "testing")]
    use ruststream::{
        BatchStream as _, BatchSubscriber as _, BuildBatchContext as _, IncomingMessage as _,
        Seekable as _, Seeker as _, Settle as _,
    };
    use ruststream::{
        Broker as _, ConnectedBroker as _, OutgoingMessage, Subscriber as _,
        SubscriptionSource as _,
    };
    use tokio::task::yield_now;
    #[cfg(feature = "testing")]
    use tokio::time::sleep;
    use tokio::time::timeout;

    #[cfg(feature = "testing")]
    use super::capture::Log;
    use super::capture::capture;
    use super::letter::Turns;
    use super::*;
    #[cfg(feature = "testing")]
    use crate::context::KafkaBatchContext;
    #[cfg(feature = "testing")]
    use crate::publisher::batches::OVERSIZED;
    use crate::{Commit, KafkaBroker, KafkaPublish, KafkaSubscriber, KafkaTopic, StartOffset};
    #[cfg(feature = "testing")]
    use crate::{KafkaMessage, KafkaOptions, KafkaPosition, KafkaTopics};

    /// Two pairings of one id at the same time end with one pipeline, and once no handle of it is
    /// left and its window has ended the next pairing builds a new one.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn pairings_of_one_id_share_a_pipeline_while_it_has_a_handle() {
        let cluster = MockCluster::new(1).expect("mock cluster");
        let broker = KafkaBroker::new([cluster.bootstrap_servers()])
            .connect()
            .await
            .expect("connect");
        let policy = KafkaEosPublish::new("paired-twice");
        let (first, second) =
            tokio::join!(policy.clone().pair(&broker), policy.clone().pair(&broker));
        let (first, second) = (first.expect("pair"), second.expect("pair"));
        assert!(Arc::ptr_eq(&first.inner, &second.inner), "one pipeline");

        let (subscriber, source) = subscribed_position(&broker, "paired-twice").await;
        first
            .send(
                OutgoingMessage::new("paired-out", b"output"),
                Some(&EosOptions::default().source(source)),
                FromFramework::__VALUE,
            )
            .await
            .expect("publish into a window");
        // With its subscription gone the delivery never settles, and the window ends.
        drop(subscriber);
        let pipeline = Arc::downgrade(&first.inner);
        drop((first, second));
        // The window's task holds the pipeline until its window has ended.
        let other = policy.commit_interval(Duration::from_millis(5));
        other
            .clone()
            .pair(&broker)
            .await
            .map(drop)
            .expect_err("the window of the first pipeline is open");
        timeout(Duration::from_secs(10), async {
            while pipeline.upgrade().is_some() {
                yield_now().await;
            }
        })
        .await
        .expect("the window ends");
        // Settings of a pipeline that is gone bind nobody.
        other.pair(&broker).await.expect("a new pipeline");
        broker.shutdown().await.expect("shutdown");
    }

    /// A publish dropped while its window's transaction opens leaves the window openable.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_publish_dropped_while_the_window_opens_leaves_it_openable() {
        let cluster = MockCluster::new(1).expect("mock cluster");
        cluster
            .create_topic("dropped-opening", 1, 1)
            .expect("topic");
        let broker = KafkaBroker::new([cluster.bootstrap_servers()])
            .connect()
            .await
            .expect("connect");
        let publisher = broker
            .transactional_publisher(
                KafkaPublish::default()
                    .transactional_id("dropped-opening")
                    .transaction_timeout(Duration::from_secs(1)),
            )
            .await
            .expect("publisher");
        let pipeline = EosPipeline::new(publisher.clone(), Duration::from_secs(3600));
        let (_subscriber, source) = subscribed_position(&broker, "dropped-opening").await;
        publisher.begin_transaction().await.expect("begin");
        publisher
            .send(
                OutgoingMessage::new("dropped-opening", b"x".as_slice()),
                None,
                FromFramework::__VALUE,
            )
            .await
            .expect("publish");
        // The abort goes unanswered, so the next begin has it to settle first.
        cluster
            .broker_round_trip_time(1, Duration::from_secs(3))
            .expect("delay");
        publisher.abort().await.expect_err("not answered in time");

        timeout(Duration::from_millis(200), pipeline.admit(&source))
            .await
            .map(drop)
            .expect_err("the window is still opening");
        cluster
            .broker_round_trip_time(1, Duration::ZERO)
            .expect("recover");

        let admitted = timeout(Duration::from_secs(10), pipeline.admit(&source))
            .await
            .expect("the window opens again")
            .expect("admitted");
        drop(admitted);
        broker.shutdown().await.expect("shutdown");
    }

    /// A partition revoked after the window saw its deliveries settled leaves no offset to send:
    /// the output is not committed without it.
    #[cfg(feature = "testing")]
    #[tokio::test]
    async fn a_revoke_before_the_offsets_are_taken_commits_nothing() {
        let broker = KafkaBroker::new(["localhost:9092"])
            .connect_in_process()
            .await
            .expect("connect in process");
        let pipeline = KafkaEosPublish::new("revoked")
            .commit_interval(Duration::from_secs(3600))
            .transaction_timeout(Duration::from_secs(7200))
            .pair(&broker)
            .await
            .expect("pair");
        let mut subscriber = KafkaTopic::new("in")
            .group("revoked")
            .start(StartOffset::Earliest)
            .commit(Commit::Transactional("revoked".to_owned()))
            .subscribe(&broker)
            .await
            .expect("subscribe");
        broker
            .publisher(KafkaPublish::default())
            .send(
                OutgoingMessage::new("in", b"input"),
                None,
                FromFramework::__VALUE,
            )
            .await
            .expect("publish the input");
        let delivery = pin!(subscriber.stream())
            .next()
            .await
            .expect("a delivery")
            .expect("readable");
        let source = delivery
            .headers()
            .get_str(EOS_SOURCE_HEADER)
            .and_then(decode_source)
            .expect("the delivery names its source");
        let options = EosOptions::default().source(source);
        pipeline
            .send(
                OutgoingMessage::new("out", b"output"),
                Some(&options),
                FromFramework::__VALUE,
            )
            .await
            .expect("publish into the window");
        delivery.ack().await.expect("settle");

        let inner = &pipeline.inner;
        let Ok(sources) = wait_settled(inner).await else {
            panic!("the delivery is settled");
        };
        // What a rebalance does to a partition it takes away.
        sources[0].tracker.reposition(&Str::from("in"), 0);
        let committed = try_commit(inner, &sources).await.is_ok();

        let outputs = broker
            .state()
            .in_process()
            .expect("in process")
            .published("out");
        assert!(
            !committed && outputs.is_empty(),
            "{} outputs committed without their offsets",
            outputs.len()
        );
    }

    /// The log line of a window that waited for its handlers names the delivery still running.
    #[cfg(feature = "testing")]
    #[tokio::test(start_paused = true)]
    async fn a_stalled_window_names_the_handler_it_waited_for() {
        let broker = KafkaBroker::new(["localhost:9092"])
            .connect_in_process()
            .await
            .expect("connect in process");
        let publisher = broker
            .transactional_publisher(
                KafkaPublish::default()
                    .transactional_id("stalled")
                    .transaction_timeout(Duration::from_secs(60)),
            )
            .await
            .expect("publisher");
        // Built by hand: a policy may not ask for an interval this long, and the window's own task
        // must stay out of the way.
        let pipeline = EosPipeline::new(publisher, Duration::from_secs(3600));
        let mut subscriber = KafkaTopic::new("in")
            .group("stalled-group")
            .start(StartOffset::Earliest)
            .commit(Commit::Transactional("stalled".to_owned()))
            .subscribe(&broker)
            .await
            .expect("subscribe");
        broker
            .publisher(KafkaPublish::default())
            .send(
                OutgoingMessage::new("in", b"input"),
                None,
                FromFramework::__VALUE,
            )
            .await
            .expect("publish the input");
        let delivery = pin!(subscriber.stream())
            .next()
            .await
            .expect("a delivery")
            .expect("readable");
        let source = delivery
            .headers()
            .get_str(EOS_SOURCE_HEADER)
            .and_then(decode_source)
            .expect("the delivery names its source");
        let options = EosOptions::default().source(source);
        pipeline
            .send(
                OutgoingMessage::new("out", b"output"),
                Some(&options),
                FromFramework::__VALUE,
            )
            .await
            .expect("publish into the window");

        let Err(Abort::Stalled(stall)) = wait_settled(&pipeline.inner).await else {
            panic!("the delivery is never settled");
        };
        assert_eq!(
            stall,
            "EOS window stalled: the handler of subscription \"in\", consumer group \
             \"stalled-group\", has not settled in[0] offset 0 after 54s of the transaction's 60s \
             (it hangs, or keeps answering retry)"
        );
        drop(delivery);
    }

    /// The position of a delivery `pipeline` commits, from a subscription of a mock cluster's
    /// topic `in`. The delivery stays unsettled while the subscription lives.
    async fn subscribed_position(
        broker: &ConnectedKafkaBroker,
        pipeline: &str,
    ) -> (KafkaSubscriber, RecordPosition) {
        broker
            .publisher(KafkaPublish::default())
            .send(
                OutgoingMessage::new("in", b"input"),
                None,
                FromFramework::__VALUE,
            )
            .await
            .expect("publish the input");
        let mut subscriber = reading(broker, pipeline, pipeline).await;
        let position = pin!(subscriber.stream())
            .next()
            .await
            .expect("a delivery")
            .expect("it is readable")
            .record_position();
        (subscriber, position)
    }

    /// An exactly-once subscription of "in" in `group`, registered under the pipeline `id`.
    async fn reading(broker: &ConnectedKafkaBroker, group: &str, id: &str) -> KafkaSubscriber {
        KafkaTopic::new("in")
            .group(group)
            .start(StartOffset::Earliest)
            .commit(Commit::Transactional(id.to_owned()))
            .subscribe(broker)
            .await
            .expect("subscribe")
    }

    /// A dead letter that joins a transaction open on the publisher of the copies does not come
    /// to the once-per-record care, and is warned of.
    #[cfg(feature = "testing")]
    #[tokio::test(start_paused = true)]
    async fn a_dead_letter_joining_an_open_transaction_is_warned_of() {
        let broker = KafkaBroker::new(["localhost:9092"])
            .connect_in_process()
            .await
            .expect("connect in process");
        broker
            .publisher(KafkaPublish::default())
            .send(
                OutgoingMessage::new("in", b"input"),
                None,
                FromFramework::__VALUE,
            )
            .await
            .expect("publish the input");
        let mut subscriber = reading(&broker, "warned", "warned").await;
        let delivery = pin!(subscriber.stream())
            .next()
            .await
            .expect("a delivery")
            .expect("it is readable");
        let headers = delivery.headers().clone();
        let source = headers
            .get_str(EOS_SOURCE_HEADER)
            .and_then(decode_source)
            .expect("the delivery says where it is from");
        let read = source
            .read()
            .expect("read under a transactional subscription");
        let tracker = broker.state().eos_tracker(read.tracker()).expect("tracked");
        tracker.declare_dead_letter("dead", &Turns::default());
        delivery.nack(false).await.expect("rejected");
        let copies = KafkaPublish::default()
            .transactional_id("copies")
            .pair(&broker)
            .await
            .expect("pair");
        copies.begin().await.expect("begin");
        copies
            .send(
                OutgoingMessage::new("dead", b"input").with_headers(headers),
                None,
                FromFramework::__VALUE,
            )
            .await
            .expect("joins the transaction");

        assert!(
            !tracker.first_bypass(read.slot(), source.offset()),
            "the warning is given"
        );
    }

    /// The delivery is acknowledged at its last attempt once no letter can leave: the broker is
    /// closed, or the pipeline is gone with its subscription.
    #[cfg(feature = "testing")]
    #[tokio::test(start_paused = true)]
    async fn an_acknowledged_record_with_no_way_to_its_dead_letter_is_lost_with_one_error() {
        for closed in [true, false] {
            let (log, _guard) = capture();
            let broker = KafkaBroker::new(["localhost:9092"])
                .connect_in_process()
                .await
                .expect("connect in process");
            let id = format!("lost-{closed}");
            let (subscriber, delivery) = first_delivery(&broker, &id).await;
            let pipeline = KafkaEosPublish::new(&id).pair(&broker).await.expect("pair");
            let tracker = Arc::clone(delivery.tracker());
            tracker.declare_dead_letter("dead", &Turns::default());
            tracker.declare_cap(NonZeroU32::new(1));
            let too_large = vec![0; 2_000_000];
            let refused = pipeline
                .send(
                    OutgoingMessage::new("out", &too_large),
                    Some(&EosOptions::default().source(delivery.record_position())),
                    FromFramework::__VALUE,
                )
                .await;
            assert!(refused.is_err(), "the cluster takes no record this large");
            if closed {
                broker.shutdown().await.expect("shutdown");
            } else {
                drop((subscriber, pipeline));
                tracker.keeper.lock().expect("keeper mutex poisoned").take();
                // The failed window's task holds the pipeline until its abort is done.
                sleep(Duration::from_secs(1)).await;
                assert!(tracker.pipeline.get().and_then(|link| link.get()).is_none());
            }

            delivery.ack().await.expect("settled all the same");

            let mut lost = log.of("ERROR");
            lost.retain(|line| line.contains("dead letter"));
            assert_eq!(lost.len(), 1, "closed: {closed}, {:?}", log.of("ERROR"));
            assert!(lost[0].contains("NOT sent"), "closed: {closed}, {lost:?}");
        }
    }

    /// A seek or a revoke between the acknowledgement and the claim of its dead letter: no letter
    /// leaves, and the record is named once.
    #[cfg(feature = "testing")]
    #[tokio::test(start_paused = true)]
    async fn an_acknowledged_record_repositioned_before_its_dead_letter_is_named_once() {
        let (log, _guard) = capture();
        let broker = KafkaBroker::new(["localhost:9092"])
            .connect_in_process()
            .await
            .expect("connect in process");
        let (_subscriber, delivery) = first_delivery(&broker, "moved").await;
        let pipeline = KafkaEosPublish::new("moved")
            .pair(&broker)
            .await
            .expect("pair");
        let tracker = Arc::clone(delivery.tracker());
        tracker.declare_dead_letter("dead", &Turns::default());
        tracker.declare_cap(NonZeroU32::new(1));
        let too_large = vec![0; 2_000_000];
        let refused = pipeline
            .send(
                OutgoingMessage::new("out", &too_large),
                Some(&EosOptions::default().source(delivery.record_position())),
                FromFramework::__VALUE,
            )
            .await;
        assert!(refused.is_err(), "the cluster takes no record this large");

        let acknowledged = delivery.ack();
        tracker.reposition(&Str::from("in"), 0);
        acknowledged.await.expect("settled all the same");

        let cluster = pipeline.inner.publisher.state().in_process();
        assert_eq!(cluster.expect("in process").published("dead").len(), 0);
        let mut unsent = log.of("WARN");
        unsent.retain(|line| line.contains("was not sent"));
        assert_eq!(unsent.len(), 1, "{:?}", log.of("WARN"));
        for part in [
            "a seek or a revoke moved its partition",
            "topic=in ",
            "partition=0 ",
            "offset=0 ",
            "dead_letter=dead",
        ] {
            assert!(unsent[0].contains(part), "{part} in {unsent:?}");
        }
    }

    /// The first delivery of a subscription of "in" registered under the pipeline `id`.
    #[cfg(feature = "testing")]
    async fn first_delivery(
        broker: &ConnectedKafkaBroker,
        id: &str,
    ) -> (KafkaSubscriber, KafkaMessage) {
        broker
            .publisher(KafkaPublish::default())
            .send(
                OutgoingMessage::new("in", b"input"),
                None,
                FromFramework::__VALUE,
            )
            .await
            .expect("publish the input");
        let mut subscriber = reading(broker, id, id).await;
        let delivery = pin!(subscriber.stream())
            .next()
            .await
            .expect("a delivery")
            .expect("it is readable");
        (subscriber, delivery)
    }

    /// A pipeline of another connection has no way to the subscription, so it cannot hold the
    /// delivery: the publish is refused.
    #[cfg(feature = "testing")]
    #[tokio::test(start_paused = true)]
    async fn a_delivery_of_another_connection_is_refused_as_uncommitted() {
        let connect = || KafkaBroker::new(["localhost:9092"]).connect_in_process();
        let (read, published) = (
            connect().await.expect("connect in process"),
            connect().await.expect("connect in process"),
        );
        let pipeline = KafkaEosPublish::new("elsewhere")
            .pair(&published)
            .await
            .expect("pair");
        let (_subscriber, position) = subscribed_position(&read, "elsewhere").await;

        let refused = pipeline
            .admit(&position)
            .await
            .map(drop)
            .expect_err("not committed here");

        assert!(refused.to_string().contains("does not commit"), "{refused}");
    }

    /// A hold that lands while the window's transaction is still being opened fails the window
    /// that opens: it could never commit.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_hold_taken_while_the_window_opens_fails_it() {
        let cluster = MockCluster::new(1).expect("mock cluster");
        cluster.create_topic("held-opening", 1, 1).expect("topic");
        let broker = KafkaBroker::new([cluster.bootstrap_servers()])
            .connect()
            .await
            .expect("connect");
        let publisher = broker
            .transactional_publisher(
                KafkaPublish::default()
                    .transactional_id("held-opening")
                    .transaction_timeout(Duration::from_secs(5)),
            )
            .await
            .expect("publisher");
        let pipeline = EosPipeline::new(publisher.clone(), Duration::from_secs(3600));
        let (_subscriber, source) = subscribed_position(&broker, "held-opening").await;
        publisher.begin_transaction().await.expect("begin");
        publisher
            .send(
                OutgoingMessage::new("held-opening", b"x".as_slice()),
                None,
                FromFramework::__VALUE,
            )
            .await
            .expect("publish");
        // The abort goes unanswered, so the next begin has it to settle first and takes a while.
        cluster
            .broker_round_trip_time(1, Duration::from_secs(7))
            .expect("delay");
        publisher.abort().await.expect_err("not answered in time");

        let mut admitting = pin!(pipeline.admit(&source));
        timeout(Duration::from_millis(200), &mut admitting)
            .await
            .map(drop)
            .expect_err("the window is still opening");
        cluster
            .broker_round_trip_time(1, Duration::ZERO)
            .expect("recover");
        let participant = source.read().expect("a delivered position").partition();
        let (_, _, committed) = pipeline.survey(participant);
        assert!(committed);
        let tracker = pipeline
            .inner
            .sources
            .lock()
            .expect("sources mutex poisoned")
            .iter()
            .find_map(|source| source.tracker.upgrade())
            .expect("a live source");
        tracker.hold(participant.1, source.offset(), source.offset(), None);
        let admitted = timeout(Duration::from_secs(30), &mut admitting)
            .await
            .expect("the window opens")
            .expect("admitted");

        let failed = pipeline
            .inner
            .window
            .lock()
            .expect("window mutex poisoned")
            .failed;
        assert_eq!(failed, Some(Failure::Retried));
        drop(admitted);
        broker.shutdown().await.expect("shutdown");
    }

    /// One group's settled offset says nothing about another's: the window waits for the delivery
    /// still running, and its `retry()` brings the record back.
    #[cfg(feature = "testing")]
    #[tokio::test(start_paused = true)]
    async fn a_window_waits_for_every_group_it_enrolled() {
        let broker = KafkaBroker::new(["localhost:9092"])
            .connect_in_process()
            .await
            .expect("connect in process");
        let pipeline = KafkaEosPublish::new("grouped")
            .commit_interval(Duration::from_secs(3600))
            .transaction_timeout(Duration::from_secs(7200))
            .pair(&broker)
            .await
            .expect("pair");
        let mut fast = reading(&broker, "fast", "grouped").await;
        let mut slow = reading(&broker, "slow", "grouped").await;
        broker
            .publisher(KafkaPublish::default())
            .send(
                OutgoingMessage::new("in", b"input"),
                None,
                FromFramework::__VALUE,
            )
            .await
            .expect("publish the input");
        let mut fast = pin!(fast.stream());
        let mut slow = pin!(slow.stream());
        let done = fast.next().await.expect("a delivery").expect("readable");
        let running = slow.next().await.expect("a delivery").expect("readable");
        for delivery in [&done, &running] {
            let source = delivery
                .headers()
                .get_str(EOS_SOURCE_HEADER)
                .and_then(decode_source)
                .expect("the delivery names its source");
            pipeline
                .send(
                    OutgoingMessage::new("out", b"output"),
                    Some(&EosOptions::default().source(source)),
                    FromFramework::__VALUE,
                )
                .await
                .expect("publish into the window");
        }
        done.ack().await.expect("settle");

        let inner = &pipeline.inner;
        let closed = timeout(Duration::from_millis(1), wait_settled(inner)).await;
        // A window that took the other group for this one is committing now, and the retry
        // lands while the commit is on its way.
        running.nack(true).await.expect("retry");
        if closed.is_ok() {
            // The commit goes through and the window ends.
            let mut window = inner.window.lock().expect("window mutex poisoned");
            window.enrolled.clear();
            window.failed = None;
            window.epoch += 1;
            window.phase = Phase::Idle;
        }

        let replay = timeout(Duration::from_secs(1), slow.next()).await;
        assert!(
            replay.is_ok(),
            "the delivery handed back is not delivered again"
        );
    }

    /// The runtime settles a batch record by record, and the window of its result waits for the
    /// last of them.
    #[cfg(feature = "testing")]
    #[tokio::test(start_paused = true)]
    async fn a_window_does_not_commit_between_the_acks_of_its_batch() {
        let broker = KafkaBroker::new(["localhost:9092"])
            .connect_in_process()
            .await
            .expect("connect in process");
        let pipeline = KafkaEosPublish::new("acked-one-by-one")
            .commit_interval(Duration::from_secs(3600))
            .transaction_timeout(Duration::from_secs(7200))
            .pair(&broker)
            .await
            .expect("pair");
        for payload in [b"first", b"other"] {
            broker
                .publisher(KafkaPublish::default())
                .send(
                    OutgoingMessage::new("in", payload),
                    None,
                    FromFramework::__VALUE,
                )
                .await
                .expect("publish the input");
        }
        let mut subscriber = reading(&broker, "batched", "acked-one-by-one").await;
        let mut batches = pin!(subscriber.batches(ruststream::nonzero!(2)));
        let mut batch = Vec::new();
        poll_fn(|cx| batches.as_mut().poll_fill(cx, &mut batch))
            .await
            .expect("a batch")
            .expect("readable");
        assert_eq!(batch.len(), 2, "one batch of both records");
        publish_for(&pipeline, context_position(&batch))
            .await
            .expect("publish into the window");

        let second = batch.pop().expect("the second record");
        batch
            .pop()
            .expect("the first record")
            .ack()
            .await
            .expect("settle");
        let inner = &pipeline.inner;
        timeout(Duration::from_millis(1), wait_settled(inner))
            .await
            .map(drop)
            .expect_err("the second record of the batch has not settled");
        second.ack().await.expect("settle");
        let settled = timeout(Duration::from_secs(1), wait_settled(inner))
            .await
            .expect("the whole batch has settled");
        assert!(settled.is_ok());
    }

    /// An older batch that publishes while the window commits joins it for a partition the
    /// window holds, and brings the rest of its partitions with it.
    #[cfg(feature = "testing")]
    #[tokio::test(start_paused = true)]
    async fn a_batch_joining_a_committing_window_brings_all_its_partitions() {
        let broker = KafkaBroker::new(["localhost:9092"])
            .connect_in_process()
            .await
            .expect("connect in process");
        let pipeline = KafkaEosPublish::new("joining")
            .commit_interval(Duration::from_secs(3600))
            .transaction_timeout(Duration::from_secs(7200))
            .pair(&broker)
            .await
            .expect("pair");
        let send = async |topic: &'static str| {
            broker
                .publisher(KafkaPublish::default())
                .send(
                    OutgoingMessage::new(topic, b"input"),
                    None,
                    FromFramework::__VALUE,
                )
                .await
                .expect("publish the input");
        };
        send("in").await;
        send("other").await;
        let mut subscriber = KafkaTopics::new(["in", "other"])
            .group("joining")
            .start(StartOffset::Earliest)
            .commit(Commit::Transactional("joining".to_owned()))
            .subscribe(&broker)
            .await
            .expect("subscribe");
        let mut batches = pin!(subscriber.batches(ruststream::nonzero!(2)));
        let mut older = Vec::new();
        poll_fn(|cx| batches.as_mut().poll_fill(cx, &mut older))
            .await
            .expect("a batch")
            .expect("readable");
        send("in").await;
        let mut newer = Vec::new();
        poll_fn(|cx| batches.as_mut().poll_fill(cx, &mut newer))
            .await
            .expect("a batch")
            .expect("readable");
        assert_eq!((older.len(), newer.len()), (2, 1));
        let publish = async |batch: &[KafkaMessage]| {
            publish_for(&pipeline, context_position(batch))
                .await
                .expect("publish into the window");
        };
        publish(&newer).await;
        let inner = &pipeline.inner;
        timeout(Duration::from_millis(1), wait_settled(inner))
            .await
            .map(drop)
            .expect_err("the newer batch has not settled");

        publish(&older).await;

        let window = inner.window.lock().expect("window mutex poisoned");
        assert_eq!(window.phase, Phase::Committing);
        let mut enrolled: Vec<_> = window
            .enrolled
            .values()
            .map(|only| (only.topic.to_string(), only.lowest, only.highest))
            .collect();
        drop(window);
        enrolled.sort();
        assert_eq!(
            enrolled,
            [("in".to_owned(), 0, 1), ("other".to_owned(), 0, 0)]
        );
    }

    /// A batch of "in" and "other", read by the pipeline `id` behind a subscription of "side".
    #[cfg(feature = "testing")]
    async fn batch_of_two_partitions(
        id: &str,
    ) -> (
        EosPipeline,
        KafkaSubscriber,
        KafkaSubscriber,
        RecordPosition,
    ) {
        let broker = KafkaBroker::new(["localhost:9092"])
            .connect_in_process()
            .await
            .expect("connect in process");
        let pipeline = KafkaEosPublish::new(id)
            .commit_interval(Duration::from_secs(3600))
            .transaction_timeout(Duration::from_secs(7200))
            .pair(&broker)
            .await
            .expect("pair");
        for topic in ["in", "other"] {
            broker
                .publisher(KafkaPublish::default())
                .send(
                    OutgoingMessage::new(topic, b"input"),
                    None,
                    FromFramework::__VALUE,
                )
                .await
                .expect("publish the input");
        }
        let side = KafkaTopic::new("side")
            .group("side")
            .commit(Commit::Transactional(id.to_owned()))
            .subscribe(&broker)
            .await
            .expect("subscribe");
        let mut subscriber = KafkaTopics::new(["in", "other"])
            .group(id)
            .start(StartOffset::Earliest)
            .commit(Commit::Transactional(id.to_owned()))
            .subscribe(&broker)
            .await
            .expect("subscribe");
        let mut batch = Vec::new();
        {
            let mut batches = pin!(subscriber.batches(ruststream::nonzero!(2)));
            poll_fn(|cx| batches.as_mut().poll_fill(cx, &mut batch))
                .await
                .expect("a batch")
                .expect("readable");
        }
        assert_eq!(batch.len(), 2, "one record of each topic");
        let source = context_position(&batch);
        (pipeline, side, subscriber, source)
    }

    /// The topic of the batch that `source` does not name.
    #[cfg(feature = "testing")]
    fn other_topic(source: &RecordPosition) -> &'static str {
        if source.topic() == "in" {
            "other"
        } else {
            "in"
        }
    }

    /// The tracker of the pipeline's source at `at`, in the order they subscribed.
    #[cfg(feature = "testing")]
    fn tracker_of(pipeline: &EosPipeline, at: usize) -> Arc<CommitTracker> {
        pipeline
            .inner
            .sources
            .lock()
            .expect("sources mutex poisoned")[at]
            .tracker
            .upgrade()
            .expect("the subscription is alive")
    }

    #[cfg(feature = "testing")]
    async fn publish_for(pipeline: &EosPipeline, source: RecordPosition) -> Result<(), String> {
        let sent = pipeline
            .send(
                OutgoingMessage::new("out", b"output"),
                Some(&EosOptions::default().source(source)),
                FromFramework::__VALUE,
            )
            .await;
        // The whole chain, as a handler's log prints it.
        sent.map_err(|err| {
            successors(Some(&err as &dyn Error), |&err| err.source())
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(": ")
        })
    }

    #[cfg(feature = "testing")]
    #[tokio::test(start_paused = true)]
    async fn a_repositioned_source_does_not_hide_the_batch_of_another() {
        let (pipeline, _side, _batched, source) = batch_of_two_partitions("hidden").await;
        let participant = source.read().expect("a delivery's position").partition();
        tracker_of(&pipeline, 0).reposition(&"side".into(), 0);
        let (voided, consulted, _) = pipeline.survey(participant);
        assert!(voided);
        assert_eq!(consulted.map(|tracker| tracker.id()), Some(participant.0));
    }

    /// A partition of the batch is read again, or has been revoked, before or after the batch's
    /// first publish.
    #[cfg(feature = "testing")]
    #[tokio::test(start_paused = true)]
    async fn a_batch_with_a_record_gone_back_publishes_nothing_more() {
        for (revoked, published) in [(false, false), (false, true), (true, false), (true, true)] {
            let id = format!("gone-{revoked}-{published}");
            let (pipeline, _side, _batched, source) = batch_of_two_partitions(&id).await;
            if published {
                publish_for(&pipeline, source.clone())
                    .await
                    .expect("publish into the window");
            }
            let tracker = tracker_of(&pipeline, 1);
            let other = other_topic(&source);
            if revoked {
                tracker.reposition(&other.into(), 0);
            } else {
                tracker.rewind(&other.into(), 0).expect("rewound");
            }
            let named = source.topic().to_owned();
            let refused = publish_for(&pipeline, source)
                .await
                .expect_err("the batch holds a record that went back");
            assert!(
                refused.contains(&format!(
                    "{named}[0] offset 0: the batch holding it has records of {other}[0], which \
                     is being read again or has left this subscription"
                )),
                "revoked: {revoked}, published: {published}: {refused}"
            );
        }
    }

    /// The partition of the batch's first record has been revoked: naming the batch is refused,
    /// whether or not the other partition has gone too.
    #[cfg(feature = "testing")]
    #[tokio::test(start_paused = true)]
    async fn a_batch_publishes_nothing_under_a_first_record_that_has_left() {
        for (both, published) in [(false, false), (false, true), (true, false), (true, true)] {
            let id = format!("left-{both}-{published}");
            let (pipeline, _side, _batched, source) = batch_of_two_partitions(&id).await;
            if published {
                publish_for(&pipeline, source.clone())
                    .await
                    .expect("publish into the window");
            }
            let tracker = tracker_of(&pipeline, 1);
            tracker.reposition(&source.topic().into(), 0);
            if both {
                tracker.reposition(&other_topic(&source).into(), 0);
            }
            let refused = publish_for(&pipeline, source)
                .await
                .expect_err("the first record has left");
            assert!(
                refused.contains("being read again"),
                "both: {both}, published: {published}: {refused}"
            );
        }
    }

    /// The batch's context is built from its first delivery, which may be one that did not
    /// decode and was dropped before the handler: the publish still commits every offset.
    #[cfg(feature = "testing")]
    #[tokio::test(start_paused = true)]
    async fn a_batch_position_of_a_dropped_first_delivery_commits_every_partition() {
        let broker = KafkaBroker::new(["localhost:9092"])
            .connect_in_process()
            .await
            .expect("connect in process");
        let pipeline = KafkaEosPublish::new("dropped-first")
            .pair(&broker)
            .await
            .expect("pair");
        for topic in ["in", "other"] {
            broker
                .publisher(KafkaPublish::default())
                .send(
                    OutgoingMessage::new(topic, b"input"),
                    None,
                    FromFramework::__VALUE,
                )
                .await
                .expect("publish the input");
        }
        let topics = KafkaTopics::new(["in", "other"])
            .group("dropped-first")
            .start(StartOffset::Earliest)
            .commit(Commit::Transactional("dropped-first".to_owned()));
        let mut subscriber = topics.subscribe(&broker).await.expect("subscribe");
        let mut batch = Vec::new();
        {
            let mut batches = pin!(subscriber.batches(ruststream::nonzero!(2)));
            poll_fn(|cx| batches.as_mut().poll_fill(cx, &mut batch))
                .await
                .expect("a batch")
                .expect("readable");
        }
        let context = KafkaBatchContext::build(&batch[0]);
        let mut batch = batch.into_iter();
        batch.next().expect("first").ack().await.expect("settle");
        publish_for(&pipeline, context.position())
            .await
            .expect("publish");
        let cluster = broker.state().in_process().expect("in process");
        let committed =
            || ["in", "other"].map(|topic| cluster.committed("dropped-first", topic, 0));
        // Many commit intervals: the window still waits for the second record.
        sleep(Duration::from_secs(1)).await;
        assert_eq!(committed(), [None, None]);
        batch.next().expect("second").ack().await.expect("settle");
        sleep(Duration::from_secs(1)).await;
        assert_eq!(committed(), [Some(1), Some(1)]);
    }

    /// A subscription adopted while the registry is being read is pushed after the list is
    /// stored, not overwritten by it.
    #[test]
    fn the_registry_is_read_with_the_source_list_held() {
        let cached = Mutex::new(Vec::new());
        drop(reread_sources(&cached, || {
            assert!(cached.try_lock().is_err(), "an adoption could land here");
            Vec::new()
        }));
    }

    /// A delivery of another pipeline's subscription is refused: that pipeline commits its offset,
    /// so a window here could only drop the output.
    #[cfg(feature = "testing")]
    #[tokio::test(start_paused = true)]
    async fn a_delivery_of_another_pipeline_is_refused() {
        let broker = KafkaBroker::new(["localhost:9092"])
            .connect_in_process()
            .await
            .expect("connect in process");
        let own = KafkaEosPublish::new("own")
            .pair(&broker)
            .await
            .expect("pair");
        let other = KafkaEosPublish::new("other")
            .pair(&broker)
            .await
            .expect("pair");
        let mut subscriber = reading(&broker, "crossed", "own").await;
        broker
            .publisher(KafkaPublish::default())
            .send(
                OutgoingMessage::new("in", b"input"),
                None,
                FromFramework::__VALUE,
            )
            .await
            .expect("publish the input");
        let delivery = pin!(subscriber.stream())
            .next()
            .await
            .expect("a delivery")
            .expect("readable");
        let source = delivery
            .headers()
            .get_str(EOS_SOURCE_HEADER)
            .and_then(decode_source)
            .expect("the delivery names its source");
        let options = EosOptions::default().source(source);
        own.send(
            OutgoingMessage::new("own-out", b"output"),
            Some(&options),
            FromFramework::__VALUE,
        )
        .await
        .expect("publish into its own pipeline");

        let refused = other
            .send(
                OutgoingMessage::new("other-out", b"output"),
                Some(&options),
                FromFramework::__VALUE,
            )
            .await
            .map(drop)
            .map_err(|err| err.to_string());
        delivery.ack().await.expect("settle");
        sleep(Duration::from_secs(120)).await;

        let cluster = broker.state().in_process().expect("in process");
        // The refusal holds the delivery, so the window that had it aborts: no output of it
        // is committed without its offset.
        assert_eq!(cluster.published("own-out").len(), 0);
        assert_eq!(cluster.published("other-out").len(), 0);
        assert_eq!(cluster.committed("own", "in", 0), None);
        assert!(
            refused
                .as_ref()
                .is_err_and(|err| err.contains("Commit::Transactional")),
            "{refused:?}"
        );
    }

    /// A batch of a subscription that is not the pipeline's cannot be enrolled whole, so it is
    /// refused rather than enrolled by its first record.
    #[cfg(feature = "testing")]
    #[tokio::test(start_paused = true)]
    async fn a_batch_of_another_pipelines_subscription_is_refused() {
        let broker = KafkaBroker::new(["localhost:9092"])
            .connect_in_process()
            .await
            .expect("connect in process");
        let pipeline = KafkaEosPublish::new("foreign")
            .pair(&broker)
            .await
            .expect("pair");
        broker
            .publisher(KafkaPublish::default())
            .send(
                OutgoingMessage::new("in", b"input"),
                None,
                FromFramework::__VALUE,
            )
            .await
            .expect("publish the input");
        let mut subscriber = reading(&broker, "owned", "owner").await;
        let batch = next_batch(&mut subscriber).await;
        let refused = publish_for(&pipeline, context_position(&batch))
            .await
            .expect_err("the subscription is another pipeline's");
        assert!(refused.contains("pipeline foreign"), "{refused}");
    }

    /// A subscription that has just come up is in the broker's registry before the pipeline's
    /// list has it, and is not taken for another pipeline's.
    #[cfg(feature = "testing")]
    #[tokio::test]
    async fn a_delivery_the_cached_sources_miss_is_looked_up_before_it_is_refused() {
        let broker = KafkaBroker::new(["localhost:9092"])
            .connect_in_process()
            .await
            .expect("connect in process");
        let pipeline = KafkaEosPublish::new("late")
            .pair(&broker)
            .await
            .expect("pair");
        broker
            .publisher(KafkaPublish::default())
            .send(
                OutgoingMessage::new("in", b"input"),
                None,
                FromFramework::__VALUE,
            )
            .await
            .expect("publish the input");
        let mut subscriber = reading(&broker, "late", "late").await;
        let delivery = pin!(subscriber.stream())
            .next()
            .await
            .expect("a delivery")
            .expect("it is readable");
        pipeline
            .inner
            .sources
            .lock()
            .expect("sources mutex poisoned")
            .clear();

        publish_for(&pipeline, delivery.record_position())
            .await
            .expect("the registry has its subscription");
    }

    /// A record with no source comes from a publish that named none, or from a reply whose
    /// transform had nothing to read.
    #[cfg(feature = "testing")]
    #[tokio::test]
    async fn a_record_without_a_source_names_how_to_give_it_one() {
        let broker = KafkaBroker::new(["localhost:9092"])
            .connect_in_process()
            .await
            .expect("connect in process");
        let pipeline = KafkaEosPublish::new("sourceless")
            .pair(&broker)
            .await
            .expect("pair");

        let refused = pipeline
            .send(
                OutgoingMessage::new("out", b"output"),
                None,
                FromFramework::__VALUE,
            )
            .await
            .map(drop)
            .expect_err("it names no source");
        let refused = successors(Some(&refused as &dyn Error), |&err| err.source())
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join(": ");

        for part in [
            "`.transform(EosReplies)`",
            "`.batch_transform(EosReplies)`",
            "`.source(position)`",
        ] {
            assert!(refused.contains(part), "{refused}");
        }
    }

    /// A position built by hand cannot name its batch, so a subscription that hands out batches
    /// refuses it.
    #[cfg(feature = "testing")]
    #[tokio::test(start_paused = true)]
    async fn a_position_built_by_hand_is_refused_where_batches_are_handed_out() {
        let (pipeline, _side, _batched, _) = batch_of_two_partitions("by-hand-batch").await;
        let refused = publish_for(&pipeline, RecordPosition::new("in", 0, 0))
            .await
            .expect_err("it names no batch");
        assert!(
            refused.contains("`Ctx(position): Ctx<BatchPosition>`"),
            "{refused}"
        );
        assert!(!refused.contains("Ctx<Position>"), "{refused}");
        assert!(refused.contains("read in batches"), "{refused}");
    }

    /// A position built by hand does not say which of two subscriptions of its partition it was
    /// read by.
    #[cfg(feature = "testing")]
    #[tokio::test]
    async fn a_position_two_subscriptions_read_is_refused_without_its_delivery() {
        let broker = KafkaBroker::new(["localhost:9092"])
            .connect_in_process()
            .await
            .expect("connect in process");
        let pipeline = KafkaEosPublish::new("by-hand")
            .pair(&broker)
            .await
            .expect("pair");
        let mut first = reading(&broker, "first", "by-hand").await;
        let mut second = reading(&broker, "second", "by-hand").await;
        broker
            .publisher(KafkaPublish::default())
            .send(
                OutgoingMessage::new("in", b"input"),
                None,
                FromFramework::__VALUE,
            )
            .await
            .expect("publish the input");
        let _first = pin!(first.stream()).next().await.expect("a delivery");
        let _second = pin!(second.stream()).next().await.expect("a delivery");

        let refused = pipeline
            .send(
                OutgoingMessage::new("out", b"output"),
                Some(&EosOptions::default().source(RecordPosition::new("in", 0, 0))),
                FromFramework::__VALUE,
            )
            .await
            .map(drop)
            .map_err(|err| err.to_string());

        assert!(
            refused
                .as_ref()
                .is_err_and(|err| err.contains("Ctx(position)")),
            "{refused:?}"
        );
    }

    /// The batches `composition` names, handed out in that order by one pipeline whose window
    /// stays open for `interval`. Each record of a batch is the next one of its topic.
    #[cfg(feature = "testing")]
    async fn batches_in_order(
        id: &str,
        interval: Duration,
        composition: &[[&'static str; 2]],
    ) -> (EosPipeline, KafkaSubscriber, Vec<Vec<KafkaMessage>>) {
        let broker = KafkaBroker::new(["localhost:9092"])
            .connect_in_process()
            .await
            .expect("connect in process");
        let pipeline = KafkaEosPublish::new(id)
            .commit_interval(interval)
            .transaction_timeout((interval * 2).max(Duration::from_secs(60)))
            .pair(&broker)
            .await
            .expect("pair");
        let mut subscriber = KafkaTopics::new(["p0", "p1", "p2", "p3"])
            .group(id)
            .start(StartOffset::Earliest)
            .commit(Commit::Transactional(id.to_owned()))
            .subscribe(&broker)
            .await
            .expect("subscribe");
        let mut handed = Vec::new();
        {
            let mut batches = pin!(subscriber.batches(ruststream::nonzero!(2)));
            for records in composition {
                for topic in records {
                    broker
                        .publisher(KafkaPublish::default())
                        .send(
                            OutgoingMessage::new(topic, b"input"),
                            None,
                            FromFramework::__VALUE,
                        )
                        .await
                        .expect("publish the input");
                }
                let mut batch = Vec::new();
                poll_fn(|cx| batches.as_mut().poll_fill(cx, &mut batch))
                    .await
                    .expect("a batch")
                    .expect("readable");
                assert_eq!(batch.len(), 2);
                handed.push(batch);
            }
        }
        (pipeline, subscriber, handed)
    }

    /// Settles every batch and holds the window to committing at once, with nothing delivered
    /// a second time.
    #[cfg(feature = "testing")]
    async fn settle_and_commit(
        pipeline: &EosPipeline,
        subscriber: &mut KafkaSubscriber,
        handed: Vec<Vec<KafkaMessage>>,
    ) {
        for delivery in handed.into_iter().flatten() {
            delivery.ack().await.expect("settle");
        }
        let inner = &pipeline.inner;
        timeout(Duration::from_millis(10), async {
            loop {
                let moved = inner.phase_changed.notified();
                if inner.window.lock().expect("window mutex poisoned").phase == Phase::Idle {
                    break;
                }
                moved.await;
            }
        })
        .await
        .expect("the window commits");
        let mut batches = pin!(subscriber.batches(ruststream::nonzero!(2)));
        let mut again = Vec::new();
        timeout(
            Duration::from_secs(1),
            poll_fn(|cx| batches.as_mut().poll_fill(cx, &mut again)),
        )
        .await
        .map(drop)
        .expect_err("nothing is delivered again");
    }

    /// Lets the window's interval pass, so it closes and waits for what it holds.
    #[cfg(feature = "testing")]
    async fn close_window(pipeline: &EosPipeline, interval: Duration) {
        sleep(interval * 2).await;
        let window = pipeline.inner.window.lock().expect("window mutex poisoned");
        assert_eq!(window.phase, Phase::Committing);
    }

    /// The first batch shares a partition with the second, which the window already holds, but
    /// its position is of another one.
    #[cfg(feature = "testing")]
    #[tokio::test(start_paused = true)]
    async fn an_older_batch_joins_a_committing_window_through_any_of_its_partitions() {
        let interval = Duration::from_millis(100);
        let (pipeline, mut subscriber, handed) =
            batches_in_order("any-part", interval, &[["p0", "p1"], ["p1", "p2"]]).await;
        publish_for(&pipeline, context_position(&handed[1]))
            .await
            .expect("publish into the window");
        close_window(&pipeline, interval).await;

        timeout(
            Duration::from_millis(1),
            publish_for(&pipeline, context_position(&handed[0])),
        )
        .await
        .expect("the older batch joins")
        .expect("publish into the window");

        settle_and_commit(&pipeline, &mut subscriber, handed).await;
    }

    /// The oldest batch waits for the window until a younger one's join brings in a partition
    /// it shares.
    #[cfg(feature = "testing")]
    #[tokio::test(start_paused = true)]
    async fn a_join_that_widens_a_committing_window_wakes_the_batches_waiting() {
        let interval = Duration::from_millis(100);
        let (pipeline, mut subscriber, handed) = batches_in_order(
            "widened",
            interval,
            &[["p3", "p0"], ["p0", "p1"], ["p1", "p2"]],
        )
        .await;
        publish_for(&pipeline, context_position(&handed[2]))
            .await
            .expect("publish into the window");
        close_window(&pipeline, interval).await;

        let mut oldest = pin!(publish_for(&pipeline, context_position(&handed[0])));
        timeout(Duration::from_millis(1), &mut oldest)
            .await
            .expect_err("the window holds nothing of the oldest batch yet");
        publish_for(&pipeline, context_position(&handed[1]))
            .await
            .expect("publish into the window");
        timeout(Duration::from_millis(1), oldest)
            .await
            .expect("the oldest batch joins")
            .expect("publish into the window");

        settle_and_commit(&pipeline, &mut subscriber, handed).await;
    }

    /// The position a batch handler reads, which names its batch.
    #[cfg(feature = "testing")]
    fn context_position(batch: &[KafkaMessage]) -> RecordPosition {
        KafkaBatchContext::build(&batch[0]).position()
    }

    #[cfg(feature = "testing")]
    async fn next_batch(subscriber: &mut KafkaSubscriber) -> Vec<KafkaMessage> {
        let mut batches = pin!(subscriber.batches(ruststream::nonzero!(2)));
        let mut batch = Vec::new();
        poll_fn(|cx| batches.as_mut().poll_fill(cx, &mut batch))
            .await
            .expect("a batch")
            .expect("readable");
        batch
    }

    #[cfg(feature = "testing")]
    fn enrolled_topics(pipeline: &EosPipeline) -> Vec<String> {
        let window = pipeline.inner.window.lock().expect("window mutex poisoned");
        let mut topics: Vec<_> = window
            .enrolled
            .values()
            .map(|enrolled| enrolled.topic.to_string())
            .collect();
        drop(window);
        topics.sort();
        topics
    }

    /// Nothing of a batch's first partition is open and another has been read again: the
    /// publish is refused however many batches were collected since.
    #[cfg(feature = "testing")]
    #[tokio::test(start_paused = true)]
    async fn a_batch_of_a_dropped_first_record_is_refused_after_later_batches() {
        let (pipeline, mut subscriber, handed) = batches_in_order(
            "dropped-then-replayed",
            Duration::from_secs(3600),
            &[["p0", "p1"]],
        )
        .await;
        let source = context_position(&handed[0]);
        let mut batch = handed.into_iter().flatten();
        let first = batch.next().expect("first");
        let other = batch.next().expect("second").topic().to_owned();
        first.ack().await.expect("settle");
        tracker_of(&pipeline, 0)
            .rewind(&other.as_str().into(), 0)
            .expect("rewound");
        let replayed = next_batch(&mut subscriber).await;
        assert_eq!(replayed[0].topic(), other);

        let refused = publish_for(&pipeline, source)
            .await
            .expect_err("a record of the batch was read again");
        assert!(refused.contains("being read again"), "{refused}");
    }

    /// The window no longer waits for anything of an older batch, whatever offsets of that batch
    /// it has passed, so the batch's result goes into the next one.
    #[cfg(feature = "testing")]
    #[tokio::test(start_paused = true)]
    async fn a_batch_the_window_has_stopped_waiting_for_does_not_join_it() {
        let (pipeline, _subscriber, handed) = batches_in_order(
            "waited",
            Duration::from_secs(3600),
            &[["p2", "p1"], ["p1", "p3"]],
        )
        .await;
        let older = context_position(&handed[0]);
        let newer = context_position(&handed[1]);
        assert_eq!(older.topic(), "p1", "the batch names its settled record");
        let mut handed = handed.into_iter();
        for delivery in handed.next().expect("the older batch") {
            if delivery.topic() == "p1" {
                delivery.ack().await.expect("settle");
            }
        }
        publish_for(&pipeline, newer)
            .await
            .expect("publish into the window");
        for delivery in handed.next().expect("the newer batch") {
            delivery.ack().await.expect("settle");
        }
        // The window's own task has this to do when its interval ends.
        let sources = pipeline.inner.live_sources();
        assert!(
            matches!(pipeline.inner.close(&sources), Ok(None)),
            "nothing left to wait for"
        );

        timeout(Duration::from_millis(1), publish_for(&pipeline, older))
            .await
            .expect_err("the publish waits for the next window");
        assert_eq!(enrolled_topics(&pipeline), ["p1", "p3"]);
    }

    /// The first record of a batch is handed back and heads another batch while the handler runs:
    /// the handler's publish still stands for its own.
    #[cfg(feature = "testing")]
    #[tokio::test(start_paused = true)]
    async fn a_record_heading_a_later_batch_does_not_change_the_earlier_one() {
        let (pipeline, mut subscriber, handed) =
            batches_in_order("headed-again", Duration::from_secs(3600), &[["p0", "p1"]]).await;
        let source = context_position(&handed[0]);
        let mut batch = handed.into_iter().flatten();
        batch
            .next()
            .expect("first")
            .nack(true)
            .await
            .expect("handed back");
        let _rest: Vec<_> = batch.collect();
        let again = next_batch(&mut subscriber).await;
        assert_eq!(again.len(), 1);

        publish_for(&pipeline, source)
            .await
            .expect("publish into the window");
        assert_eq!(enrolled_topics(&pipeline), ["p0", "p1"]);
    }

    /// A join may bring the window a record that was handed back, which only an open window can
    /// deliver again.
    #[cfg(feature = "testing")]
    #[tokio::test(start_paused = true)]
    async fn a_join_that_brings_a_handed_back_record_reopens_the_window() {
        let interval = Duration::from_millis(100);
        let (pipeline, _subscriber, handed) =
            batches_in_order("reopened", interval, &[["p0", "p1"], ["p1", "p2"]]).await;
        let older = context_position(&handed[0]);
        publish_for(&pipeline, context_position(&handed[1]))
            .await
            .expect("publish into the window");
        close_window(&pipeline, interval).await;
        let mut handed = handed.into_iter().flatten();
        handed
            .next()
            .expect("first")
            .nack(true)
            .await
            .expect("handed back");
        for _ in 0..10 {
            yield_now().await;
        }

        publish_for(&pipeline, older)
            .await
            .expect("the older batch joins");
        for _ in 0..10 {
            yield_now().await;
        }
        let phase = pipeline
            .inner
            .window
            .lock()
            .expect("window mutex poisoned")
            .phase;
        assert_eq!(phase, Phase::Open);
    }

    #[test]
    fn source_header_roundtrips_topics_with_colons() {
        let read = "7.1.4".parse().expect("a read position");
        let encoded = encode_source("orders:eu:v1", 3, 42, read);
        let decoded = decode_source(&encoded).expect("decodes");
        assert_eq!(decoded, RecordPosition::new("orders:eu:v1", 3, 42));
        assert_eq!(decoded.read(), Some(read));
    }

    #[test]
    fn malformed_source_headers_are_rejected() {
        for bad in [
            "",
            "3",
            "3:x:orders",
            "x:42:orders",
            "3:42:orders",
            "3:42@7:orders",
            "3:42@7.x.1:orders",
        ] {
            assert!(decode_source(bad).is_none(), "{bad:?} must not decode");
        }
    }

    /// A token names one commit: the next window's differs, and so does the same window of a
    /// pipeline started again.
    #[test]
    fn no_two_commits_carry_one_token() {
        let (first, restarted) = (Tokens::new(), Tokens::new());
        assert!(first.of(0).starts_with("rs1:"), "{}", first.of(0));
        assert_ne!(first.of(0), first.of(1));
        assert_ne!(first.of(0), restarted.of(0));
    }

    #[test]
    fn the_policy_carries_the_pipeline_id_and_interval() {
        let policy = KafkaEosPublish::new("enrich-1").commit_interval(Duration::from_millis(250));
        assert_eq!(policy.id(), "enrich-1");
        assert_eq!(policy.interval, Duration::from_millis(250));
    }

    /// One subscription of `in` and `other` that commits by the pipeline `owner`, a second
    /// pipeline, and the deliveries of `in` (offsets 0 to 2) and `other`, in that order.
    #[cfg(feature = "testing")]
    async fn two_pipelines() -> (
        ConnectedKafkaBroker,
        EosPipeline,
        EosPipeline,
        KafkaSubscriber,
        Vec<KafkaMessage>,
    ) {
        let broker = KafkaBroker::new(["localhost:9092"])
            .connect_in_process()
            .await
            .expect("connect in process");
        let pair = async |id: &str| {
            KafkaEosPublish::new(id)
                .commit_interval(Duration::from_millis(100))
                .pair(&broker)
                .await
                .expect("pair")
        };
        let (owner, foreign) = (pair("owner").await, pair("foreign").await);
        for topic in ["in", "in", "in", "other"] {
            broker
                .publisher(KafkaPublish::default())
                .send(
                    OutgoingMessage::new(topic, b"input"),
                    None,
                    FromFramework::__VALUE,
                )
                .await
                .expect("publish the input");
        }
        let mut subscriber = KafkaTopics::new(["in", "other"])
            .group("held")
            .start(StartOffset::Earliest)
            .commit(Commit::Transactional("owner".to_owned()))
            .subscribe(&broker)
            .await
            .expect("subscribe");
        let deliveries = read(&mut subscriber, 4).await;
        (broker, owner, foreign, subscriber, deliveries)
    }

    /// The next `count` deliveries, ordered by topic and offset.
    #[cfg(feature = "testing")]
    async fn read(subscriber: &mut KafkaSubscriber, count: usize) -> Vec<KafkaMessage> {
        let mut stream = pin!(subscriber.stream());
        let mut deliveries = Vec::new();
        for _ in 0..count {
            let next = timeout(Duration::from_secs(1), stream.next()).await;
            deliveries.push(
                next.expect("in time")
                    .expect("a delivery")
                    .expect("readable"),
            );
        }
        deliveries.sort_by_key(|delivery| (delivery.topic().to_owned(), delivery.offset()));
        deliveries
    }

    /// The offsets of `in` and `other` once every window there is to commit has committed.
    #[cfg(feature = "testing")]
    async fn committed_after_the_windows(broker: &ConnectedKafkaBroker) -> [Option<i64>; 2] {
        sleep(Duration::from_secs(2)).await;
        let cluster = broker.state().in_process().expect("in process");
        ["in", "other"].map(|topic| cluster.committed("held", topic, 0))
    }

    /// The offset of a delivery another pipeline refused is never committed, nor is a later one
    /// of its partition published; the other partition commits as before.
    #[cfg(feature = "testing")]
    #[tokio::test(start_paused = true)]
    async fn a_refused_delivery_holds_its_partition_and_no_other() {
        let (broker, owner, foreign, _subscriber, deliveries) = two_pipelines().await;
        let [first, second, third, other] = <[_; 4]>::try_from(deliveries).expect("four");
        publish_for(&owner, first.record_position())
            .await
            .expect("publish");
        publish_for(&foreign, second.record_position())
            .await
            .expect_err("another pipeline's");
        let behind = publish_for(&owner, third.record_position())
            .await
            .expect_err("its offset cannot be committed");
        assert!(behind.contains("in[0] offset 2"), "{behind}");
        assert!(behind.contains("offset 1"), "{behind}");
        publish_for(&owner, other.record_position())
            .await
            .expect("another partition publishes");
        for delivery in [first, second, third, other] {
            delivery.ack().await.expect("settle");
        }
        assert_eq!(
            committed_after_the_windows(&broker).await,
            [Some(1), Some(1)]
        );
    }

    /// A hold that lands while a later record of its partition is on its way into an open window
    /// keeps that record out: with it the window could not commit, and nothing would end it before
    /// its transaction's time.
    #[cfg(feature = "testing")]
    #[tokio::test(start_paused = true)]
    async fn a_hold_taken_while_a_later_record_is_admitted_refuses_it() {
        let (_broker, owner, _foreign, _subscriber, deliveries) = two_pipelines().await;
        let [first, second, _third, other] = <[_; 4]>::try_from(deliveries).expect("four");
        publish_for(&owner, other.record_position())
            .await
            .expect("the window opens");
        let tracker = tracker_of(&owner, 0);
        let (held, later) = (first.record_position(), second.record_position());
        let (_, index) = owner.participant(&held).expect("delivered");
        let (told, at_the_window) = mpsc::channel();
        let admitted = thread::scope(|scope| {
            let mut window = owner.inner.window.lock().expect("window mutex poisoned");
            let admitting = scope.spawn(|| {
                AT_THE_WINDOW.set(Some(told));
                block_on(owner.admit(&later))
                    .map(drop)
                    .map_err(|err| err.to_string())
            });
            // The other thread is past every check that comes before the window's lock, which is
            // held here.
            let arrived = at_the_window.recv_timeout(Duration::from_secs(30));
            assert_eq!(tracker.hold(index, 0, 0, None), Some(0));
            assert!(!window.fail_if_held(&tracker), "nothing of it is in yet");
            // Released before anything can panic: the other thread waits for it.
            drop(window);
            let admitted = admitting.join().expect("no panic");
            arrived.expect("the record never got as far as the window's lock");
            admitted
        });
        let refused = admitted.expect_err("the window could never commit with it");
        assert!(refused.contains("held at offset 0"), "{refused}");
    }

    /// A service drops its handlers, and their publishers with them, before its subscriptions,
    /// whichever of the two came up first.
    #[cfg(feature = "testing")]
    #[tokio::test(start_paused = true)]
    async fn a_shutdown_commits_after_the_publisher_is_gone() {
        for paired_first in [true, false] {
            let broker = KafkaBroker::new(["localhost:9092"])
                .connect_in_process()
                .await
                .expect("connect in process");
            let pair = async || {
                KafkaEosPublish::new("alone")
                    .pair(&broker)
                    .await
                    .expect("pair")
            };
            let early = if paired_first {
                Some(pair().await)
            } else {
                None
            };
            let mut subscriber = reading(&broker, "alone", "alone").await;
            let pipeline = match early {
                Some(pipeline) => pipeline,
                None => pair().await,
            };
            broker
                .publisher(KafkaPublish::default())
                .send(
                    OutgoingMessage::new("in", b"input"),
                    None,
                    FromFramework::__VALUE,
                )
                .await
                .expect("publish the input");
            let delivery = read(&mut subscriber, 1).await.pop().expect("one");
            delivery.ack().await.expect("settle");
            drop(pipeline);
            drop(subscriber);
            let state = Arc::clone(broker.state());
            broker.shutdown().await.expect("shutdown");
            let cluster = state.in_process().expect("in process");
            assert_eq!(
                cluster.committed("alone", "in", 0),
                Some(1),
                "paired first: {paired_first}"
            );
        }
    }

    /// Destinations built per record do not grow what the pipeline remembers.
    #[cfg(feature = "testing")]
    #[tokio::test(start_paused = true)]
    async fn only_so_many_unsourced_destinations_are_remembered() {
        let (_broker, owner, _foreign, _subscriber, _deliveries) = two_pipelines().await;
        for record in 0..40 {
            let name = format!("out-{record}");
            owner
                .send(
                    OutgoingMessage::new(name.as_str(), b"output"),
                    None,
                    FromFramework::__VALUE,
                )
                .await
                .expect_err("no source");
        }
        assert_eq!(owner.inner.unsourced.lock().expect("unsourced").len(), 32);
    }

    /// The windows `pipeline` has ended.
    #[cfg(feature = "testing")]
    fn windows(pipeline: &EosPipeline) -> u64 {
        pipeline
            .inner
            .window
            .lock()
            .expect("window mutex poisoned")
            .epoch
    }

    /// Records a handler publishes nothing for are committed all the same, by one transaction;
    /// while nothing advances there is none.
    #[cfg(feature = "testing")]
    #[tokio::test(start_paused = true)]
    async fn what_settled_without_a_publish_is_committed_once() {
        let (broker, owner, _foreign, _subscriber, deliveries) = two_pipelines().await;
        sleep(Duration::from_secs(1)).await;
        assert_eq!(windows(&owner), 0, "nothing settled, no transaction");
        for delivery in deliveries {
            delivery.ack().await.expect("settle");
        }
        assert_eq!(
            committed_after_the_windows(&broker).await,
            [Some(3), Some(1)]
        );
        assert_eq!(
            windows(&owner),
            1,
            "nothing advanced, no second transaction"
        );
    }

    /// A seek or a rebalance before the commit voids nothing of it: the positions it takes are
    /// the ones read since.
    #[cfg(feature = "testing")]
    #[tokio::test(start_paused = true)]
    async fn a_commit_without_a_publish_succeeds_at_once_after_a_reposition() {
        let (broker, owner, _foreign, _subscriber, deliveries) = two_pipelines().await;
        tracker_of(&owner, 0).reposition(&"other".into(), 0);
        for delivery in deliveries {
            delivery.ack().await.expect("settle");
        }
        assert_eq!(committed_after_the_windows(&broker).await[0], Some(3));
        assert_eq!(windows(&owner), 1, "no try was wasted");
    }

    #[cfg(feature = "testing")]
    #[tokio::test(start_paused = true)]
    async fn a_failed_commit_without_a_publish_is_tried_again_at_the_next_interval() {
        let (broker, owner, _foreign, _subscriber, deliveries) = two_pipelines().await;
        owner.inner.publisher.begin().await.expect("taken");
        for delivery in deliveries {
            delivery.ack().await.expect("settle");
        }
        sleep(Duration::from_millis(150)).await;
        let cluster = broker.state().in_process().expect("in process");
        assert_eq!(
            cluster.committed("held", "in", 0),
            None,
            "no transaction to be had"
        );
        owner.inner.publisher.abort().await.expect("free again");
        assert_eq!(
            committed_after_the_windows(&broker).await,
            [Some(3), Some(1)]
        );
    }

    #[cfg(feature = "testing")]
    #[tokio::test(start_paused = true)]
    async fn a_batch_that_publishes_nothing_has_its_offsets_committed() {
        let broker = KafkaBroker::new(["localhost:9092"])
            .connect_in_process()
            .await
            .expect("connect in process");
        let _pipeline = KafkaEosPublish::new("quiet")
            .pair(&broker)
            .await
            .expect("pair");
        for _ in 0..2 {
            broker
                .publisher(KafkaPublish::default())
                .send(
                    OutgoingMessage::new("in", b"input"),
                    None,
                    FromFramework::__VALUE,
                )
                .await
                .expect("publish the input");
        }
        let mut subscriber = reading(&broker, "quiet", "quiet").await;
        for delivery in next_batch(&mut subscriber).await {
            delivery.ack().await.expect("settle");
        }
        sleep(Duration::from_secs(1)).await;
        let cluster = broker.state().in_process().expect("in process");
        assert_eq!(cluster.committed("quiet", "in", 0), Some(2));
    }

    /// Neither a record handed back nor one behind a held offset is passed.
    #[cfg(feature = "testing")]
    #[tokio::test(start_paused = true)]
    async fn a_commit_without_a_publish_stops_at_held_and_handed_back_records() {
        for held in [true, false] {
            let (broker, _owner, foreign, _subscriber, deliveries) = two_pipelines().await;
            let [first, second, third, other] = <[_; 4]>::try_from(deliveries).expect("four");
            if held {
                publish_for(&foreign, second.record_position())
                    .await
                    .expect_err("another pipeline's");
                second.ack().await.expect("settle");
            } else {
                second.nack(true).await.expect("hand back");
            }
            for delivery in [first, third, other] {
                delivery.ack().await.expect("settle");
            }
            assert_eq!(
                committed_after_the_windows(&broker).await,
                [Some(1), Some(1)],
                "held: {held}"
            );
        }
    }

    /// The input of a record refused for naming no source comes back after a restart, also
    /// where the refusing pipeline is not the one that commits it.
    #[cfg(feature = "testing")]
    #[tokio::test(start_paused = true)]
    async fn a_record_without_a_source_stops_commits_without_a_publish() {
        for by_owner in [true, false] {
            let (broker, owner, foreign, _subscriber, deliveries) = two_pipelines().await;
            let refusing = if by_owner { &owner } else { &foreign };
            refusing
                .send(
                    OutgoingMessage::new("out", b"output"),
                    None,
                    FromFramework::__VALUE,
                )
                .await
                .expect_err("no source");
            for delivery in deliveries {
                delivery.ack().await.expect("settle");
            }
            assert_eq!(
                committed_after_the_windows(&broker).await,
                [None, None],
                "refused by the owner: {by_owner}"
            );
        }
    }

    /// After a record refused for naming no source, settled positions begin no transaction.
    #[cfg(feature = "testing")]
    #[tokio::test(start_paused = true)]
    async fn a_refused_source_less_record_stops_a_commit_before_its_transaction() {
        let (_broker, pipeline, _subscriber, delivery) = one_delivery("unbegun").await;
        pipeline
            .send(
                OutgoingMessage::new("out", b"output"),
                None,
                FromFramework::__VALUE,
            )
            .await
            .expect_err("no source");
        delivery.ack().await.expect("settle");
        // A begin would fail: the producer's transaction is taken.
        pipeline.inner.publisher.begin().await.expect("taken");
        assert!(matches!(commit_idle(&pipeline.inner).await, Ok(true)));
    }

    /// A record refused for naming no source while a window without publishes commits stops
    /// that commit too: its input may be among the positions the window took.
    #[cfg(feature = "testing")]
    #[tokio::test(start_paused = true)]
    async fn a_source_less_record_refused_under_a_commit_without_a_publish_aborts_it() {
        let (broker, pipeline, _subscriber, delivery) = one_delivery("midway").await;
        pipeline.inner.publisher.begin().await.expect("begin");
        leave_a_commit_unanswered(&pipeline);
        pipeline
            .send(
                OutgoingMessage::new("out", b"output"),
                None,
                FromFramework::__VALUE,
            )
            .await
            .expect_err("no source");
        delivery.ack().await.expect("settle");
        let sources = pipeline.inner.live_sources();
        assert!(matches!(
            try_commit(&pipeline.inner, &sources).await,
            Err(Abort::Retried)
        ));
        let cluster = broker.state().in_process().expect("in process");
        assert_eq!(cluster.committed("lost", "in", 0), None);
    }

    /// A subscriber dropped and a broker shut down within the commit interval leave nothing
    /// that settled uncommitted, with a window open or without one.
    #[cfg(feature = "testing")]
    #[tokio::test(start_paused = true)]
    async fn an_ordinary_shutdown_commits_what_settled_last() {
        for published in [false, true] {
            let (broker, owner, _foreign, subscriber, deliveries) = two_pipelines().await;
            if published {
                publish_for(&owner, deliveries[0].record_position())
                    .await
                    .expect("publish");
            }
            for delivery in deliveries {
                delivery.ack().await.expect("settle");
            }
            drop(subscriber);
            let state = Arc::clone(broker.state());
            broker.shutdown().await.expect("shutdown");
            let cluster = state.in_process().expect("in process");
            assert_eq!(
                ["in", "other"].map(|topic| cluster.committed("held", topic, 0)),
                [Some(3), Some(1)],
                "published: {published}"
            );
        }
    }

    /// A delivery of one partition that its closing subscription never settles does not cost
    /// another partition the open window that carries its result.
    #[cfg(feature = "testing")]
    #[tokio::test(start_paused = true)]
    async fn a_farewell_outlasts_a_delivery_the_window_does_not_wait_for() {
        let broker = KafkaBroker::new(["localhost:9092"])
            .connect_in_process()
            .await
            .expect("connect in process");
        let cluster = broker.state().in_process().expect("in process");
        cluster.create_partitioned("in", 2);
        let pipeline = KafkaEosPublish::new("dropped")
            .commit_interval(Duration::from_millis(100))
            .pair(&broker)
            .await
            .expect("pair");
        for partition in 0..2 {
            broker
                .publisher(KafkaPublish::default())
                .send(
                    OutgoingMessage::new("in", b"input"),
                    Some(&KafkaOptions::default().partition(partition)),
                    FromFramework::__VALUE,
                )
                .await
                .expect("publish an input");
        }
        let mut subscriber = reading(&broker, "dropped", "dropped").await;
        let mut deliveries = read(&mut subscriber, 2).await;
        deliveries.sort_by_key(KafkaMessage::partition);
        let [published, retried] = <[_; 2]>::try_from(deliveries).expect("two");
        publish_for(&pipeline, published.record_position())
            .await
            .expect("publish the result");
        published.ack().await.expect("settle");
        retried.nack(true).await.expect("retry");
        drop(subscriber);
        sleep(Duration::from_secs(10)).await;
        assert_eq!(cluster.committed("dropped", "in", 0), Some(1));
        assert_eq!(cluster.published("out").len(), 1);
    }

    /// Every line that says a closed subscription's last offsets may be read again.
    #[cfg(feature = "testing")]
    fn unconfirmed(log: &Log) -> Vec<String> {
        let mut lines = log.of("WARN");
        lines.retain(|line| line.contains("not known to be committed"));
        lines
    }

    /// Two subscriptions of one pipeline, each with a result in the open window. The second
    /// never settles, so the window cannot commit what the first settled before it closed.
    #[cfg(feature = "testing")]
    #[tokio::test(start_paused = true)]
    async fn shutdown_says_which_last_offsets_were_not_committed_in_time() {
        let (log, _guard) = capture();
        let broker = KafkaBroker::new(["localhost:9092"])
            .connect_in_process()
            .await
            .expect("connect in process");
        broker
            .publisher(KafkaPublish::default())
            .send(
                OutgoingMessage::new("in", b"input"),
                None,
                FromFramework::__VALUE,
            )
            .await
            .expect("publish an input");
        let pipeline = KafkaEosPublish::new("late")
            .commit_interval(Duration::from_millis(100))
            .pair(&broker)
            .await
            .expect("pair");
        let mut closed = reading(&broker, "closed", "late").await;
        let mut held = reading(&broker, "held", "late").await;
        let settled = read(&mut closed, 1).await.remove(0);
        let unsettled = read(&mut held, 1).await.remove(0);
        for delivery in [&settled, &unsettled] {
            publish_for(&pipeline, delivery.record_position())
                .await
                .expect("publish the result");
        }
        settled.ack().await.expect("settle");
        drop(closed);
        broker.shutdown().await.expect("shutdown");

        let lines = unconfirmed(&log);
        assert!(
            matches!(&lines[..], [line]
                if line.contains("pipeline=late") && line.contains("topic=in")),
            "{lines:?}"
        );
    }

    /// The lines of a shutdown after which a subscription is closed whose settled record was in a
    /// window that aborted for a delivery of another one, before it closed or after.
    #[cfg(feature = "testing")]
    async fn said_of_an_aborted_window(aborts_first: bool) -> Vec<String> {
        let (log, _guard) = capture();
        let broker = KafkaBroker::new(["localhost:9092"])
            .connect_in_process()
            .await
            .expect("connect in process");
        broker
            .publisher(KafkaPublish::default())
            .send(
                OutgoingMessage::new("in", b"input"),
                None,
                FromFramework::__VALUE,
            )
            .await
            .expect("publish an input");
        let pipeline = KafkaEosPublish::new("aborted")
            .commit_interval(Duration::from_secs(10))
            .pair(&broker)
            .await
            .expect("pair");
        let mut closed = reading(&broker, "closed", "aborted").await;
        let mut retried = reading(&broker, "retried", "aborted").await;
        let settled = read(&mut closed, 1).await.remove(0);
        let failing = read(&mut retried, 1).await.remove(0);
        for delivery in [&settled, &failing] {
            publish_for(&pipeline, delivery.record_position())
                .await
                .expect("publish the result");
        }
        settled.ack().await.expect("settle");
        if aborts_first {
            failing.nack(true).await.expect("retry");
            sleep(Duration::from_millis(10)).await;
            drop(closed);
        } else {
            drop(closed);
            sleep(Duration::from_millis(10)).await;
            failing.nack(true).await.expect("retry");
        }
        let cluster = broker.state().in_process().expect("in process").clone();
        broker.shutdown().await.expect("shutdown");

        assert_eq!(cluster.committed("closed", "in", 0), None);
        unconfirmed(&log)
    }

    /// The consumer that would read the record again is gone, and shutdown says so, whichever of
    /// the abort and the close came first.
    #[cfg(feature = "testing")]
    #[tokio::test(start_paused = true)]
    async fn a_farewell_whose_window_aborts_is_said() {
        for aborts_first in [false, true] {
            let lines = said_of_an_aborted_window(aborts_first).await;
            assert!(
                matches!(&lines[..], [line]
                    if line.contains("pipeline=aborted") && line.contains("topic=in")),
                "aborts first: {aborts_first}, {lines:?}"
            );
        }
    }

    /// The subscription's own delivery is never settled: nobody waits for its last offsets, so
    /// the farewell says so at once.
    #[cfg(feature = "testing")]
    #[tokio::test(start_paused = true)]
    async fn a_farewell_left_to_the_window_is_said() {
        let (log, _guard) = capture();
        let broker = KafkaBroker::new(["localhost:9092"])
            .connect_in_process()
            .await
            .expect("connect in process");
        let cluster = broker.state().in_process().expect("in process");
        cluster.create_partitioned("in", 2);
        let pipeline = KafkaEosPublish::new("left")
            .commit_interval(Duration::from_millis(100))
            .pair(&broker)
            .await
            .expect("pair");
        for partition in 0..2 {
            broker
                .publisher(KafkaPublish::default())
                .send(
                    OutgoingMessage::new("in", b"input"),
                    Some(&KafkaOptions::default().partition(partition)),
                    FromFramework::__VALUE,
                )
                .await
                .expect("publish an input");
        }
        let mut subscriber = reading(&broker, "left", "left").await;
        let mut deliveries = read(&mut subscriber, 2).await;
        deliveries.sort_by_key(KafkaMessage::partition);
        let [settled, unsettled] = <[_; 2]>::try_from(deliveries).expect("two");
        for delivery in [&settled, &unsettled] {
            publish_for(&pipeline, delivery.record_position())
                .await
                .expect("publish the result");
        }
        settled.ack().await.expect("settle");
        drop(subscriber);
        sleep(Duration::from_millis(10)).await;

        let lines = unconfirmed(&log);
        assert!(
            matches!(&lines[..], [line]
                if line.contains("pipeline=left") && line.contains("topic=in")),
            "{lines:?}"
        );
        drop(unsettled);
    }

    /// The window commits what the closed subscription settled before the shutdown's limit.
    #[cfg(feature = "testing")]
    #[tokio::test(start_paused = true)]
    async fn a_farewell_committed_in_time_says_nothing() {
        let (log, _guard) = capture();
        let broker = KafkaBroker::new(["localhost:9092"])
            .connect_in_process()
            .await
            .expect("connect in process");
        broker
            .publisher(KafkaPublish::default())
            .send(
                OutgoingMessage::new("in", b"input"),
                None,
                FromFramework::__VALUE,
            )
            .await
            .expect("publish an input");
        let pipeline = KafkaEosPublish::new("timely")
            .commit_interval(Duration::from_secs(10))
            .pair(&broker)
            .await
            .expect("pair");
        let mut subscriber = reading(&broker, "timely", "timely").await;
        let delivery = read(&mut subscriber, 1).await.remove(0);
        publish_for(&pipeline, delivery.record_position())
            .await
            .expect("publish the result");
        delivery.ack().await.expect("settle");
        drop(subscriber);
        let cluster = broker.state().in_process().expect("in process").clone();
        broker.shutdown().await.expect("shutdown");

        assert_eq!(cluster.committed("timely", "in", 0), Some(1));
        assert_eq!(log.of("WARN"), [""; 0]);
    }

    /// The one line that shutdown leaves about a subscription of `in` that settled a record and
    /// closed, on a pipeline that `spoil` keeps from committing.
    #[cfg(feature = "testing")]
    async fn said_of_a_spoiled_farewell(id: &str, spoil: impl AsyncFnOnce(&EosPipeline)) -> String {
        let (log, _guard) = capture();
        let broker = KafkaBroker::new(["localhost:9092"])
            .connect_in_process()
            .await
            .expect("connect in process");
        broker
            .publisher(KafkaPublish::default())
            .send(
                OutgoingMessage::new("in", b"input"),
                None,
                FromFramework::__VALUE,
            )
            .await
            .expect("publish an input");
        let pipeline = KafkaEosPublish::new(id)
            .commit_interval(Duration::from_secs(10))
            .pair(&broker)
            .await
            .expect("pair");
        let mut subscriber = reading(&broker, id, id).await;
        let delivery = read(&mut subscriber, 1).await.remove(0);
        spoil(&pipeline).await;
        delivery.ack().await.expect("settle");
        drop(subscriber);
        let cluster = broker.state().in_process().expect("in process").clone();
        broker.shutdown().await.expect("shutdown");

        assert_eq!(cluster.committed(id, "in", 0), None);
        let mut lines = log.of("WARN");
        lines.retain(|line| line.contains("the last offsets of a closing subscription"));
        assert_eq!(lines.len(), 1, "{lines:?}");
        lines.remove(0)
    }

    #[cfg(feature = "testing")]
    #[tokio::test(start_paused = true)]
    async fn a_farewell_whose_commit_fails_names_the_topic() {
        let line = said_of_a_spoiled_farewell("failing", async |pipeline| {
            *pipeline.inner.answer.lock().expect("answer") = Some(model::Answer::failed());
        })
        .await;
        assert!(
            line.contains("pipeline=failing")
                && line.contains("topic=in")
                && line.contains("the commit failed"),
            "{line}"
        );
    }

    /// After a record that named no source, the pipeline commits nothing without a publish.
    #[cfg(feature = "testing")]
    #[tokio::test(start_paused = true)]
    async fn a_farewell_held_back_by_an_unsourced_record_is_said() {
        let line = said_of_a_spoiled_farewell("unsourced", async |pipeline| {
            pipeline
                .send(
                    OutgoingMessage::new("out", b"output"),
                    None,
                    FromFramework::__VALUE,
                )
                .await
                .expect_err("names no source");
        })
        .await;
        assert!(
            line.contains("pipeline=unsourced") && line.contains("topic=in"),
            "{line}"
        );
    }

    /// A delivery that outlives its subscription may settle while the farewell's commit waits for
    /// its answer: the farewell commits that one too.
    #[cfg(feature = "testing")]
    #[tokio::test(start_paused = true)]
    async fn a_farewell_commits_what_settles_during_its_commit() {
        let (log, _guard) = capture();
        let broker = KafkaBroker::new(["localhost:9092"])
            .connect_in_process()
            .await
            .expect("connect in process");
        for _ in 0..2 {
            broker
                .publisher(KafkaPublish::default())
                .send(
                    OutgoingMessage::new("in", b"input"),
                    None,
                    FromFramework::__VALUE,
                )
                .await
                .expect("publish an input");
        }
        let pipeline = KafkaEosPublish::new("during")
            .commit_interval(Duration::from_secs(10))
            .pair(&broker)
            .await
            .expect("pair");
        let mut subscriber = reading(&broker, "during", "during").await;
        let [first, second] = <[_; 2]>::try_from(read(&mut subscriber, 2).await).expect("two");
        first.ack().await.expect("settle");
        let (answer, given) = model::Answer::kept();
        *pipeline.inner.answer.lock().expect("answer") = Some(answer);
        drop(subscriber);
        while pipeline.inner.answer.lock().expect("answer").is_some() {
            yield_now().await;
        }
        second.ack().await.expect("settle");
        given.send(()).expect("the commit waits");
        let cluster = broker.state().in_process().expect("in process").clone();
        broker.shutdown().await.expect("shutdown");

        assert_eq!(log.of("WARN"), [""; 0]);
        assert_eq!(cluster.committed("during", "in", 0), Some(2));
    }

    /// A window that holds a record behind the refused one could never commit: it aborts at
    /// once, and the replay of that record is refused too.
    #[cfg(feature = "testing")]
    #[tokio::test(start_paused = true)]
    async fn a_window_holding_a_later_record_aborts_at_once() {
        for published_behind in [2, 1] {
            let (broker, owner, foreign, mut subscriber, deliveries) = two_pipelines().await;
            publish_for(&owner, deliveries[published_behind].record_position())
                .await
                .expect("publish");
            publish_for(&foreign, deliveries[1].record_position())
                .await
                .expect_err("another pipeline's");
            assert!(owner.inner.has_failed(), "the window cannot commit");
            assert_eq!(committed_after_the_windows(&broker).await, [None, None]);
            drop(deliveries);
            let replayed = read(&mut subscriber, 3).await;
            publish_for(&owner, replayed[2].record_position())
                .await
                .expect_err("still behind the refused one");
            publish_for(&owner, replayed[0].record_position())
                .await
                .expect("ahead of it");
        }
    }

    /// A handler answers a refused publish with `retry()`, and the next try would fail the same
    /// way: neither the refused delivery nor one behind it comes again.
    #[cfg(feature = "testing")]
    #[tokio::test(start_paused = true)]
    async fn a_refused_delivery_is_not_requeued() {
        let (broker, owner, foreign, mut subscriber, deliveries) = two_pipelines().await;
        let [first, second, third, other] = <[_; 4]>::try_from(deliveries).expect("four");
        publish_for(&foreign, second.record_position())
            .await
            .expect_err("another pipeline's");
        second.nack(true).await.expect("retry");
        third.nack(true).await.expect("retry");
        let mut stream = pin!(subscriber.stream());
        timeout(Duration::from_secs(1), stream.next())
            .await
            .map(drop)
            .expect_err("nothing is delivered again");
        publish_for(&owner, other.record_position())
            .await
            .expect("another partition publishes");
        first.ack().await.expect("settle");
        other.ack().await.expect("settle");
        assert_eq!(
            committed_after_the_windows(&broker).await,
            [Some(1), Some(1)]
        );
    }

    /// A refused batch holds every partition it came from: the pipeline it was refused by, and
    /// its own where one of its partitions is held already.
    #[cfg(feature = "testing")]
    #[tokio::test(start_paused = true)]
    async fn a_refused_batch_holds_every_partition_of_it() {
        for held_already in [false, true] {
            let (broker, owner, foreign, _subscriber, deliveries) = two_pipelines().await;
            let neighbour = &deliveries[3];
            let send = async |topic: &'static str| {
                broker
                    .publisher(KafkaPublish::default())
                    .send(
                        OutgoingMessage::new(topic, b"input"),
                        None,
                        FromFramework::__VALUE,
                    )
                    .await
                    .expect("publish the input");
            };
            let mut mixed = KafkaTopics::new(["mixed", "side"])
                .group("mixed")
                .start(StartOffset::Earliest)
                .commit(Commit::Transactional("owner".to_owned()))
                .subscribe(&broker)
                .await
                .expect("subscribe");
            if held_already {
                send("mixed").await;
                let single = read(&mut mixed, 1).await.pop().expect("the record");
                publish_for(&foreign, single.record_position())
                    .await
                    .expect_err("another pipeline's");
                single.ack().await.expect("settle");
            }
            send("mixed").await;
            send("side").await;
            let batch = next_batch(&mut mixed).await;
            assert_eq!(batch.len(), 2, "one batch of both partitions");
            let refusing = if held_already { &owner } else { &foreign };
            publish_for(refusing, context_position(&batch))
                .await
                .expect_err("part of the batch cannot be committed");
            for delivery in batch {
                delivery.ack().await.expect("settle");
            }
            // A neighbour's window commits whatever every subscription has settled.
            publish_for(&owner, neighbour.record_position())
                .await
                .expect("another subscription publishes");
            for delivery in deliveries {
                delivery.ack().await.expect("settle");
            }
            sleep(Duration::from_secs(2)).await;
            let cluster = broker.state().in_process().expect("in process");
            assert_eq!(
                ["mixed", "side"].map(|topic| cluster.committed("mixed", topic, 0)),
                [None, None],
                "held already: {held_already}"
            );
        }
    }

    /// One subscription of `id` and its first delivery, not settled.
    #[cfg(feature = "testing")]
    async fn one_delivery(
        id: &str,
    ) -> (
        ConnectedKafkaBroker,
        EosPipeline,
        KafkaSubscriber,
        KafkaMessage,
    ) {
        one_delivery_of(KafkaEosPublish::new(id), id).await
    }

    #[cfg(feature = "testing")]
    async fn one_delivery_of(
        policy: KafkaEosPublish,
        id: &str,
    ) -> (
        ConnectedKafkaBroker,
        EosPipeline,
        KafkaSubscriber,
        KafkaMessage,
    ) {
        let broker = KafkaBroker::new(["localhost:9092"])
            .connect_in_process()
            .await
            .expect("connect in process");
        let pipeline = policy
            .commit_interval(Duration::from_millis(100))
            .pair(&broker)
            .await
            .expect("pair");
        broker
            .publisher(KafkaPublish::default())
            .send(
                OutgoingMessage::new("in", b"input"),
                None,
                FromFramework::__VALUE,
            )
            .await
            .expect("publish the input");
        let mut subscriber = reading(&broker, "lost", id).await;
        let delivery = read(&mut subscriber, 1).await.pop().expect("one");
        (broker, pipeline, subscriber, delivery)
    }

    /// The core acknowledges a delivery whose reply was not published; its record has to come
    /// back all the same, and its offset has to stay.
    #[cfg(feature = "testing")]
    async fn assert_read_again(broker: &ConnectedKafkaBroker, subscriber: &mut KafkaSubscriber) {
        sleep(Duration::from_secs(2)).await;
        let cluster = broker.state().in_process().expect("in process");
        assert_eq!(
            cluster.committed("lost", "in", 0),
            None,
            "the offset is committed without a result"
        );
        assert_eq!(read(subscriber, 1).await[0].offset(), 0);
    }

    #[cfg(feature = "testing")]
    #[tokio::test(start_paused = true)]
    async fn a_publish_whose_transaction_did_not_begin_is_read_again() {
        let (broker, pipeline, mut subscriber, delivery) = one_delivery("busy").await;
        pipeline.inner.publisher.begin().await.expect("taken");
        publish_for(&pipeline, delivery.record_position())
            .await
            .expect_err("no transaction for the window");
        pipeline.inner.publisher.abort().await.expect("free again");
        delivery.ack().await.expect("settle");
        assert_read_again(&broker, &mut subscriber).await;
    }

    #[cfg(feature = "testing")]
    #[tokio::test(start_paused = true)]
    async fn a_publish_of_a_dead_producer_is_read_again() {
        let (broker, pipeline, mut subscriber, delivery) = one_delivery("fenced").await;
        let _fencer = KafkaPublish::default()
            .transactional_id("fenced")
            .pair(&broker)
            .await
            .expect("pair");
        publish_for(&pipeline, delivery.record_position())
            .await
            .expect_err("fenced");
        delivery.ack().await.expect("settle");
        assert_read_again(&broker, &mut subscriber).await;
    }

    #[cfg(feature = "testing")]
    #[tokio::test(start_paused = true)]
    async fn a_publish_that_gave_up_behind_an_unanswered_commit_is_read_again() {
        let (broker, pipeline, mut subscriber, delivery) = one_delivery("slow").await;
        {
            let mut window = pipeline.inner.window.lock().expect("window mutex poisoned");
            window.phase = Phase::Committing;
            window.commit_sent = true;
        }
        publish_for(&pipeline, delivery.record_position())
            .await
            .expect_err("the wait ran out");
        delivery.ack().await.expect("settle");
        end_window(&pipeline.inner);
        assert_read_again(&broker, &mut subscriber).await;
    }

    /// A replay of a seek publishes behind an unanswered commit and gives up, and the commit is
    /// answered: nobody has taken the reposition by then, and the record still has to come back.
    #[cfg(feature = "testing")]
    #[tokio::test(start_paused = true)]
    async fn a_record_lost_under_a_reposition_nobody_took_is_read_again() {
        let (broker, pipeline, mut subscriber, delivery) = one_delivery("repositioned").await;
        leave_a_commit_unanswered(&pipeline);
        subscriber
            .seeker()
            .seek(KafkaPosition::topic_offset("in", 0, 0))
            .await
            .expect("seek");
        delivery.ack().await.expect("settle");
        let replayed = read(&mut subscriber, 1).await.pop().expect("one");
        publish_for(&pipeline, replayed.record_position())
            .await
            .expect_err("the wait ran out");
        replayed.ack().await.expect("settle");
        end_window(&pipeline.inner);
        assert_read_again(&broker, &mut subscriber).await;
    }

    /// A batch with a record that has gone back publishes nothing, and its other records are
    /// read again: the core acknowledges them all.
    #[cfg(feature = "testing")]
    #[tokio::test(start_paused = true)]
    async fn the_rest_of_a_batch_refused_for_a_record_gone_back_is_read_again() {
        for gone in [0, 1] {
            let (pipeline, _side, mut subscriber, source) = batch_of_two_partitions("rest").await;
            let topics = [source.topic(), other_topic(&source)];
            let tracker = tracker_of(&pipeline, 1);
            tracker.reposition(&topics[gone].into(), 0);
            publish_for(&pipeline, source.clone())
                .await
                .expect_err("a record has gone back");
            let again = read(&mut subscriber, 1).await;
            assert_eq!(
                (again[0].topic().to_owned(), again[0].offset()),
                (topics[1 - gone].to_owned(), 0),
                "the other record can be committed without a result"
            );
        }
    }

    /// A window that commits takes the settled positions of a closing subscription along, so
    /// its farewell ends there, however soon another publish takes the window.
    #[cfg(feature = "testing")]
    #[tokio::test(start_paused = true)]
    async fn a_farewell_ends_with_the_window_that_commits_for_it() {
        let (broker, pipeline, subscriber, delivery) = one_delivery("farewell").await;
        let closing = Arc::downgrade(delivery.tracker());
        delivery.ack().await.expect("settle");
        // A window of the neighbours, committing.
        pipeline.inner.publisher.begin().await.expect("begin");
        leave_a_commit_unanswered(&pipeline);
        drop(subscriber);
        yield_now().await;
        let sources = pipeline.inner.live_sources();
        assert!(try_commit(&pipeline.inner, &sources).await.is_ok());
        drop(sources);
        end_window(&pipeline.inner);
        // The next publish takes the window before the farewell runs.
        leave_a_commit_unanswered(&pipeline);
        for _ in 0..10 {
            yield_now().await;
        }
        let cluster = broker.state().in_process().expect("in process");
        assert_eq!(cluster.committed("lost", "in", 0), Some(1));
        assert!(
            closing.upgrade().is_none(),
            "the farewell still holds the closed subscription"
        );
    }

    /// Nothing arrives for a second of the paused clock.
    #[cfg(feature = "testing")]
    async fn assert_nothing_delivered(subscriber: &mut KafkaSubscriber) {
        let mut stream = pin!(subscriber.stream());
        let next = timeout(Duration::from_secs(1), stream.next()).await;
        assert!(next.is_err(), "a delivery nobody asked for");
    }

    /// A window that waits for the answer of its commit, for as long as the test keeps it.
    #[cfg(feature = "testing")]
    fn leave_a_commit_unanswered(pipeline: &EosPipeline) {
        let mut window = pipeline.inner.window.lock().expect("window mutex poisoned");
        window.phase = Phase::Committing;
        window.commit_sent = true;
    }

    /// While no transaction begins, each try of the record is a pause apart from the last.
    #[cfg(feature = "testing")]
    #[tokio::test(start_paused = true)]
    async fn a_record_is_tried_no_sooner_than_a_pause_after_a_failed_begin() {
        let (_broker, pipeline, mut subscriber, mut delivery) = one_delivery("away").await;
        pipeline.inner.publisher.begin().await.expect("taken");
        for _ in 0..3 {
            let tried = Instant::now();
            publish_for(&pipeline, delivery.record_position())
                .await
                .expect_err("no transaction for the window");
            delivery.ack().await.expect("settle");
            delivery = read(&mut subscriber, 1).await.pop().expect("one");
            assert_eq!(delivery.offset(), 0);
            assert!(
                tried.elapsed() >= Duration::from_secs(1),
                "{:?}",
                tried.elapsed()
            );
        }
    }

    /// A pipeline whose transaction, taken to stage an outage, outlives the minutes of the test.
    #[cfg(feature = "testing")]
    fn long_transactions(id: &str) -> KafkaEosPublish {
        KafkaEosPublish::new(id).transaction_timeout(Duration::from_secs(600))
    }

    /// One try of the record that finds no transaction, up to the next delivery of it.
    #[cfg(feature = "testing")]
    async fn try_in_vain(
        pipeline: &EosPipeline,
        subscriber: &mut KafkaSubscriber,
        delivery: KafkaMessage,
    ) -> KafkaMessage {
        publish_for(pipeline, delivery.record_position())
            .await
            .expect_err("no transaction for the window");
        delivery.ack().await.expect("settle");
        read(subscriber, 1).await.pop().expect("one")
    }

    /// A transaction that does not open is said at once, again once a minute with how long it has
    /// lasted, at once when the cause changes, and its end once.
    #[cfg(feature = "testing")]
    #[tokio::test(start_paused = true)]
    async fn an_outage_is_said_once_a_minute_and_its_end_once() {
        let (broker, pipeline, mut subscriber, mut delivery) =
            one_delivery_of(long_transactions("said"), "said").await;
        let (log, _guard) = capture();
        pipeline.inner.publisher.begin().await.expect("taken");

        delivery = try_in_vain(&pipeline, &mut subscriber, delivery).await;
        let errors = log.of("ERROR");
        assert_eq!(errors.len(), 1, "{errors:?}");
        for part in ["pipeline=said", "already open"] {
            assert!(errors[0].contains(part), "{part} in {}", errors[0]);
        }
        for _ in 0..5 {
            delivery = try_in_vain(&pipeline, &mut subscriber, delivery).await;
        }
        assert_eq!(log.count("ERROR"), 1, "{:?}", log.of("ERROR"));

        sleep(Duration::from_secs(60)).await;
        delivery = try_in_vain(&pipeline, &mut subscriber, delivery).await;
        let errors = log.of("ERROR");
        assert_eq!(errors.len(), 2, "{errors:?}");
        assert!(errors[1].contains("lasted_secs=6"), "{}", errors[1]);

        // Another pairing fences the producer: the cause is now the cluster's refusal.
        pipeline.inner.publisher.abort().await.expect("free again");
        let cluster = broker.state().in_process().expect("in process");
        let _fence = cluster.init_transactions("said", Duration::from_secs(10));
        delivery = try_in_vain(&pipeline, &mut subscriber, delivery).await;
        let errors = log.of("ERROR");
        assert_eq!(errors.len(), 3, "{errors:?}");
        assert!(!errors[2].contains("already open"), "{}", errors[2]);
        assert_eq!(log.count("INFO"), 0, "{:?}", log.of("INFO"));

        publish_for(&pipeline, delivery.record_position())
            .await
            .expect("publish");
        delivery.ack().await.expect("ack");
        sleep(Duration::from_secs(1)).await;
        let opened = log.of("INFO");
        assert_eq!(opened.len(), 1, "{opened:?}");
        assert!(opened[0].contains("opens again"), "{}", opened[0]);
        assert_eq!((log.count("ERROR"), log.count("WARN")), (3, 0));
    }

    /// The idle commit's begin reports into the same outage, and says nothing of its own.
    #[cfg(feature = "testing")]
    #[tokio::test(start_paused = true)]
    async fn an_idle_commit_reports_into_the_same_outage() {
        let (broker, pipeline, _subscriber, delivery) =
            one_delivery_of(long_transactions("idle-said"), "idle-said").await;
        let (log, _guard) = capture();
        pipeline.inner.publisher.begin().await.expect("taken");
        delivery.ack().await.expect("settle");

        sleep(Duration::from_secs(30)).await;
        assert_eq!(log.count("ERROR"), 1, "{:?}", log.of("ERROR"));
        sleep(Duration::from_secs(60)).await;
        assert_eq!(log.count("ERROR"), 2, "{:?}", log.of("ERROR"));
        assert_eq!(log.count("WARN"), 0, "{:?}", log.of("WARN"));

        pipeline.inner.publisher.abort().await.expect("free again");
        sleep(Duration::from_secs(5)).await;
        assert_eq!(log.count("INFO"), 1, "{:?}", log.of("INFO"));
        let cluster = broker.state().in_process().expect("in process");
        assert_eq!(cluster.committed("lost", "in", 0), Some(1));
    }

    /// A handler that answers `retry()` gets the record once for each try, whether the partition
    /// is taken back at once or only when the window before it has ended.
    #[cfg(feature = "testing")]
    #[tokio::test(start_paused = true)]
    async fn a_retried_record_of_a_failed_publish_comes_back_once() {
        for unanswered in [false, true] {
            let (_broker, pipeline, mut subscriber, delivery) = one_delivery("again").await;
            if unanswered {
                leave_a_commit_unanswered(&pipeline);
            } else {
                pipeline.inner.publisher.begin().await.expect("taken");
            }
            publish_for(&pipeline, delivery.record_position())
                .await
                .expect_err("no window");
            delivery.nack(true).await.expect("retry");
            if unanswered {
                assert_nothing_delivered(&mut subscriber).await;
                end_window(&pipeline.inner);
            }
            let again = read(&mut subscriber, 1).await;
            assert_eq!(again[0].offset(), 0);
            assert_eq!(
                again[0].redelivery_count(),
                Some(1),
                "unanswered: {unanswered}"
            );
            assert_nothing_delivered(&mut subscriber).await;
        }
    }

    /// Nothing behind a record to be read again is published: its replay brings it too.
    #[cfg(feature = "testing")]
    #[tokio::test(start_paused = true)]
    async fn a_record_behind_one_to_be_read_again_is_refused_at_once() {
        let (broker, pipeline, mut subscriber, first) = one_delivery("behind").await;
        broker
            .publisher(KafkaPublish::default())
            .send(
                OutgoingMessage::new("in", b"input"),
                None,
                FromFramework::__VALUE,
            )
            .await
            .expect("publish the input");
        let second = read(&mut subscriber, 1).await.pop().expect("one");
        leave_a_commit_unanswered(&pipeline);
        publish_for(&pipeline, first.record_position())
            .await
            .expect_err("the wait ran out");
        let asked = Instant::now();
        let refused = publish_for(&pipeline, second.record_position())
            .await
            .expect_err("behind the first");
        assert!(refused.contains("superseded by its replay"), "{refused}");
        assert_eq!(asked.elapsed(), Duration::ZERO);
        first.ack().await.expect("settle");
        second.ack().await.expect("settle");
        end_window(&pipeline.inner);
        let again = read(&mut subscriber, 2).await;
        assert_eq!([again[0].offset(), again[1].offset()], [0, 1]);
    }

    /// A window another publisher opened over the partition during the pause could never commit.
    #[cfg(feature = "testing")]
    #[tokio::test(start_paused = true)]
    async fn a_window_over_a_record_to_be_read_again_aborts() {
        let (broker, pipeline, mut subscriber, first) = one_delivery("over").await;
        broker
            .publisher(KafkaPublish::default())
            .send(
                OutgoingMessage::new("in", b"input"),
                None,
                FromFramework::__VALUE,
            )
            .await
            .expect("publish the input");
        let second = read(&mut subscriber, 1).await.pop().expect("one");
        pipeline.inner.publisher.begin().await.expect("taken");
        let later = async {
            sleep(Duration::from_millis(10)).await;
            pipeline.inner.publisher.abort().await.expect("free again");
            publish_for(&pipeline, second.record_position()).await
        };
        let (lost, published) =
            tokio::join!(publish_for(&pipeline, first.record_position()), later);
        lost.expect_err("no transaction for the window");
        published.expect("a window of its own");
        first.ack().await.expect("settle");
        second.ack().await.expect("settle");
        let again = read(&mut subscriber, 2).await;
        assert_eq!([again[0].offset(), again[1].offset()], [0, 1]);
        let cluster = broker.state().in_process().expect("in process");
        assert_eq!(cluster.committed("lost", "in", 0), None);
    }

    /// A batch any of whose partitions waits to be read again publishes nothing more.
    #[cfg(feature = "testing")]
    #[tokio::test(start_paused = true)]
    async fn a_batch_to_be_read_again_is_refused() {
        let (pipeline, _side, _subscriber, source) = batch_of_two_partitions("batch-again").await;
        leave_a_commit_unanswered(&pipeline);
        publish_for(&pipeline, source.clone())
            .await
            .expect_err("the wait ran out");
        let refused = publish_for(&pipeline, source)
            .await
            .expect_err("to be read again");
        assert!(refused.contains("superseded by its replay"), "{refused}");
    }

    /// A record marked while another publisher opens a window is taken back when that opening
    /// comes to nothing.
    #[cfg(feature = "testing")]
    #[tokio::test(start_paused = true)]
    async fn a_record_marked_while_a_window_opens_is_read_again_when_it_does_not() {
        let (_broker, pipeline, mut subscriber, delivery) = one_delivery("opening").await;
        let source = delivery.record_position();
        let participant = pipeline.participant(&source).expect("delivered");
        pipeline
            .inner
            .window
            .lock()
            .expect("window mutex poisoned")
            .phase = Phase::Opening;
        let opening = Opening(&pipeline.inner);
        pipeline.read_again(&source, participant);
        delivery.ack().await.expect("settle");
        assert_nothing_delivered(&mut subscriber).await;
        drop(opening);
        assert_eq!(read(&mut subscriber, 1).await[0].offset(), 0);
    }

    /// The next delivery `subscriber` yields.
    #[cfg(feature = "testing")]
    async fn delivery_of(subscriber: &mut KafkaSubscriber) -> KafkaMessage {
        timeout(Duration::from_secs(30), pin!(subscriber.stream()).next())
            .await
            .expect("delivered in time")
            .expect("a delivery")
            .expect("it is readable")
    }

    /// A publish still in flight when another record's failure aborts the window ends on the
    /// client's purge: its delivery's `retry()` is not an attempt, the failed one's is.
    #[cfg(feature = "testing")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_publish_purged_by_a_neighbours_abort_counts_no_retry() {
        let cluster = MockCluster::new(1).expect("mock cluster");
        for topic in ["in", "out", "late"] {
            cluster.create_topic(topic, 1, 1).expect("topic");
        }
        let broker = KafkaBroker::new([cluster.bootstrap_servers()])
            .connect()
            .await
            .expect("connect");
        let pipeline = KafkaEosPublish::new("in-flight")
            .commit_interval(Duration::from_secs(30))
            .pair(&broker)
            .await
            .expect("pair");
        for payload in [b"0", b"1"] {
            broker
                .publisher(KafkaPublish::default())
                .send(
                    OutgoingMessage::new("in", payload),
                    None,
                    FromFramework::__VALUE,
                )
                .await
                .expect("publish the input");
        }
        let mut subscriber = reading(&broker, "in-flight", "in-flight").await;
        let poisoned = delivery_of(&mut subscriber).await;
        let innocent = delivery_of(&mut subscriber).await;
        let options =
            |delivery: &KafkaMessage| EosOptions::default().source(delivery.record_position());
        let (of_poisoned, of_innocent) = (options(&poisoned), options(&innocent));
        // Opens the window, so that the next publish is queued on its first poll.
        pipeline
            .send(
                OutgoingMessage::new("out", b"output"),
                Some(&of_innocent),
                FromFramework::__VALUE,
            )
            .await
            .expect("publish into a window");
        // The record waits in the producer's queue while the cluster is slow to tell of its
        // topic.
        cluster
            .broker_round_trip_time(1, Duration::from_secs(1))
            .expect("delay");
        let mut in_flight = pin!(pipeline.send(
            OutgoingMessage::new("late", b"output"),
            Some(&of_innocent),
            FromFramework::__VALUE
        ));
        assert!(poll!(in_flight.as_mut()).is_pending(), "in flight");
        let too_large = vec![0; 2_000_000];
        pipeline
            .send(
                OutgoingMessage::new("out", &too_large),
                Some(&of_poisoned),
                FromFramework::__VALUE,
            )
            .await
            .expect_err("larger than the producer takes");
        let purged = in_flight.await.expect_err("purged with the transaction");
        assert!(ends_with_the_transaction(purged.error()), "{purged:?}");
        cluster
            .broker_round_trip_time(1, Duration::ZERO)
            .expect("recover");

        for delivery in [poisoned, innocent] {
            delivery.nack(true).await.expect("retry");
        }
        let again = [
            delivery_of(&mut subscriber).await,
            delivery_of(&mut subscriber).await,
        ];
        assert_eq!(
            again.map(|delivery| delivery.redelivery_count()),
            [Some(2), Some(1)],
            "its own failure counts, the neighbour's abort does not"
        );
    }

    /// Has the cluster refuse one publish with `code` while its neighbours wait behind it, all of
    /// them retried, and asserts the refused record comes back as attempt `first` and the others
    /// as their first.
    #[cfg(feature = "testing")]
    // The mock cluster is not `Send`, and the test drives this on its own thread.
    #[allow(clippy::future_not_send)]
    async fn purged_with(code: RDKafkaRespErr, first: u64) {
        const NEIGHBOURS: usize = 16;
        let cluster = MockCluster::new(1).expect("mock cluster");
        for topic in ["in", "out", "late"] {
            cluster.create_topic(topic, 1, 1).expect("topic");
        }
        let broker = KafkaBroker::new([cluster.bootstrap_servers()])
            // What follows the refused record waits in the client's queue for its answer.
            .producer_config("max.in.flight.requests.per.connection", "1")
            .connect()
            .await
            .expect("connect");
        let pipeline = KafkaEosPublish::new("purged-with")
            .commit_interval(Duration::from_secs(30))
            .pair(&broker)
            .await
            .expect("pair");
        for _ in 0..=NEIGHBOURS {
            broker
                .publisher(KafkaPublish::default())
                .send(
                    OutgoingMessage::new("in", b"input"),
                    None,
                    FromFramework::__VALUE,
                )
                .await
                .expect("publish the input");
        }
        let mut subscriber = reading(&broker, "purged-with", "purged-with").await;
        let mut deliveries = Vec::new();
        for _ in 0..=NEIGHBOURS {
            deliveries.push(delivery_of(&mut subscriber).await);
        }
        // Opens the window, and has the client know both topics.
        for topic in ["out", "late"] {
            let options = EosOptions::default().source(deliveries[0].record_position());
            pipeline
                .send(
                    OutgoingMessage::new(topic, b"output"),
                    Some(&options),
                    FromFramework::__VALUE,
                )
                .await
                .expect("publish into a window");
        }
        cluster
            .broker_round_trip_time(1, Duration::from_millis(300))
            .expect("delay");
        cluster.request_errors(RDKafkaApiKey::Produce, &[code]);
        let mut publishing = Vec::new();
        for (index, delivery) in deliveries.into_iter().enumerate() {
            let pipeline = pipeline.clone();
            publishing.push(tokio::spawn(async move {
                let topic = if index == 0 { "out" } else { "late" };
                let options = EosOptions::default().source(delivery.record_position());
                let sent = pipeline
                    .send(
                        OutgoingMessage::new(topic, b"output"),
                        Some(&options),
                        FromFramework::__VALUE,
                    )
                    .await;
                let error = sent.expect_err("the transaction is gone").into_error();
                assert_eq!(ends_with_the_transaction(&error), index != 0, "{error:?}");
                delivery.nack(true).await.expect("retry");
            }));
            if index == 0 {
                // The refused record is on the wire before its neighbours are queued.
                sleep(Duration::from_millis(100)).await;
            }
        }
        for publish in publishing {
            publish.await.expect("the handler ends");
        }
        cluster
            .broker_round_trip_time(1, Duration::ZERO)
            .expect("recover");
        let mut attempts = Vec::new();
        for _ in 0..=NEIGHBOURS {
            attempts.push(delivery_of(&mut subscriber).await.redelivery_count());
        }
        let mut expected = vec![Some(1); NEIGHBOURS + 1];
        expected[0] = Some(first);
        assert_eq!(attempts, expected);
    }

    /// Another instance takes the transactional id over: the record whose publish finds that out,
    /// by a purge as its partition joins the transaction or by the cluster's refusal, has spent no
    /// attempt, and is read again.
    #[cfg(feature = "testing")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_fenced_producer_spends_no_attempt() {
        for (request, answer, to) in [
            (
                RDKafkaApiKey::AddPartitionsToTxn,
                RDKafkaRespErr::RD_KAFKA_RESP_ERR_PRODUCER_FENCED,
                "late",
            ),
            (
                RDKafkaApiKey::Produce,
                RDKafkaRespErr::RD_KAFKA_RESP_ERR_INVALID_PRODUCER_EPOCH,
                "out",
            ),
        ] {
            let cluster = MockCluster::new(1).expect("mock cluster");
            for topic in ["in", "out", "late"] {
                cluster.create_topic(topic, 1, 1).expect("topic");
            }
            let broker = KafkaBroker::new([cluster.bootstrap_servers()])
                .connect()
                .await
                .expect("connect");
            let pipeline = KafkaEosPublish::new("taken-over")
                .commit_interval(Duration::from_secs(30))
                .pair(&broker)
                .await
                .expect("pair");
            broker
                .publisher(KafkaPublish::default())
                .send(
                    OutgoingMessage::new("in", b"input"),
                    None,
                    FromFramework::__VALUE,
                )
                .await
                .expect("publish the input");
            let mut subscriber = reading(&broker, "taken-over", "taken-over").await;
            let delivery = delivery_of(&mut subscriber).await;
            let options = EosOptions::default().source(delivery.record_position());
            pipeline
                .send(
                    OutgoingMessage::new("out", b"output"),
                    Some(&options),
                    FromFramework::__VALUE,
                )
                .await
                .expect("publish into a window");
            cluster.request_errors(request, &[answer]);
            pipeline
                .send(
                    OutgoingMessage::new(to, b"output"),
                    Some(&options),
                    FromFramework::__VALUE,
                )
                .await
                .expect_err("the producer is fenced");
            delivery.nack(true).await.expect("retry");
            let again = delivery_of(&mut subscriber).await;
            assert_eq!(again.redelivery_count(), Some(1), "{to}");
        }
    }

    /// The in-process twin of the test above.
    #[cfg(feature = "testing")]
    #[tokio::test(start_paused = true)]
    async fn a_producer_fenced_in_process_spends_no_attempt() {
        let (broker, pipeline, mut subscriber, delivery) = one_delivery("taken-over").await;
        let source = delivery.record_position();
        publish_for(&pipeline, source.clone())
            .await
            .expect("publish into a window");
        KafkaPublish::default()
            .transactional_id("taken-over")
            .pair(&broker)
            .await
            .expect("take the id over");
        publish_for(&pipeline, source)
            .await
            .expect_err("the producer is fenced");
        delivery.nack(true).await.expect("retry");
        let again = read(&mut subscriber, 1).await;
        assert_eq!(again[0].redelivery_count(), Some(1));
    }

    /// The cluster refuses one record, and the client purges the publishes of its neighbours in
    /// the same breath: whichever is heard of first, only the refused record's is an attempt.
    #[cfg(feature = "testing")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_publish_purged_with_a_refused_one_counts_no_retry() {
        // A refusal no batch gets is the refused record's own.
        purged_with(
            RDKafkaRespErr::RD_KAFKA_RESP_ERR_TOPIC_AUTHORIZATION_FAILED,
            2,
        )
        .await;
    }

    /// The refusal is one a whole batch can get, and the neighbours were in flight beside the
    /// refused publish: nobody's attempt, the refused record's included.
    #[cfg(feature = "testing")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn nothing_counts_where_a_batch_refusal_is_answered_in_company() {
        purged_with(RDKafkaRespErr::RD_KAFKA_RESP_ERR_MSG_SIZE_TOO_LARGE, 1).await;
    }

    /// A publish dropped before its answer (a handler's `timeout`, say) leaves its record in the
    /// client's queue, where the next one of the window joins its batch: that one is not alone.
    #[cfg(feature = "testing")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_publish_beside_an_abandoned_one_is_not_alone() {
        let cluster = MockCluster::new(1).expect("mock cluster");
        for topic in ["in", "out"] {
            cluster.create_topic(topic, 1, 1).expect("topic");
        }
        let broker = KafkaBroker::new([cluster.bootstrap_servers()])
            // Keeps both records in one batch.
            .producer_config("linger.ms", "300")
            .connect()
            .await
            .expect("connect");
        let pipeline = KafkaEosPublish::new("abandoned")
            .commit_interval(Duration::from_secs(30))
            .pair(&broker)
            .await
            .expect("pair");
        for _ in 0..2 {
            broker
                .publisher(KafkaPublish::default())
                .send(
                    OutgoingMessage::new("in", b"input"),
                    None,
                    FromFramework::__VALUE,
                )
                .await
                .expect("publish the input");
        }
        let mut subscriber = reading(&broker, "abandoned", "abandoned").await;
        let left = delivery_of(&mut subscriber).await;
        let beside = delivery_of(&mut subscriber).await;
        let to = |delivery: &KafkaMessage| EosOptions::default().source(delivery.record_position());
        // Opens the window, and has the client know the topic.
        pipeline
            .send(
                OutgoingMessage::new("out", b"output"),
                Some(&to(&left)),
                FromFramework::__VALUE,
            )
            .await
            .expect("publish into a window");
        cluster.request_errors(
            RDKafkaApiKey::Produce,
            &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_MSG_SIZE_TOO_LARGE],
        );
        let abandoned = timeout(
            Duration::ZERO,
            pipeline.send(
                OutgoingMessage::new("out", b"left"),
                Some(&to(&left)),
                FromFramework::__VALUE,
            ),
        )
        .await;
        assert!(abandoned.is_err(), "the publish was answered at once");
        pipeline
            .send(
                OutgoingMessage::new("out", b"beside"),
                Some(&to(&beside)),
                FromFramework::__VALUE,
            )
            .await
            .expect_err("the batch is refused");
        beside.nack(true).await.expect("retry");
        left.nack(true).await.expect("retry");

        let mut attempts = Vec::new();
        for _ in 0..2 {
            attempts.push(delivery_of(&mut subscriber).await.redelivery_count());
        }
        // The first gave its publish up and asked for the retry itself.
        assert_eq!(attempts, [Some(2), Some(1)]);
    }

    /// A handler that abandons the publish of its own record and asks for the retry spends an
    /// attempt each time, although the record is refused only after it has answered.
    #[cfg(feature = "testing")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_retry_after_an_abandoned_publish_is_counted_every_time() {
        let cluster = MockCluster::new(1).expect("mock cluster");
        for topic in ["in", "out"] {
            cluster.create_topic(topic, 1, 1).expect("topic");
        }
        let broker = KafkaBroker::new([cluster.bootstrap_servers()])
            .connect()
            .await
            .expect("connect");
        let pipeline = KafkaEosPublish::new("abandons")
            .commit_interval(Duration::from_millis(200))
            .pair(&broker)
            .await
            .expect("pair");
        broker
            .publisher(KafkaPublish::default())
            .send(
                OutgoingMessage::new("in", b"input"),
                None,
                FromFramework::__VALUE,
            )
            .await
            .expect("publish the input");
        let mut subscriber = reading(&broker, "abandons", "abandons").await;
        for attempt in 1..=5 {
            let delivery = delivery_of(&mut subscriber).await;
            assert_eq!(delivery.redelivery_count(), Some(attempt));
            let options = EosOptions::default().source(delivery.record_position());
            cluster.request_errors(
                RDKafkaApiKey::Produce,
                &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_MSG_SIZE_TOO_LARGE],
            );
            let abandoned = timeout(
                Duration::ZERO,
                pipeline.send(
                    OutgoingMessage::new("out", b"output"),
                    Some(&options),
                    FromFramework::__VALUE,
                ),
            )
            .await;
            assert!(abandoned.is_err(), "the publish was answered at once");
            delivery.nack(true).await.expect("retry");
        }
    }

    const WINDOW_LINGER: Duration = Duration::from_millis(100);
    const WINDOW_DEADLINE: Duration = Duration::from_secs(5);

    /// A pipeline whose publishes lie in the cluster's batches, and a subscription of it that
    /// has `records` of `in` to read.
    #[cfg(feature = "testing")]
    async fn batched(
        id: &str,
        records: usize,
    ) -> (ConnectedKafkaBroker, EosPipeline, KafkaSubscriber) {
        let broker = KafkaBroker::new(["localhost:9092"])
            .connect_in_process()
            .await
            .expect("connect in process");
        for _ in 0..records {
            broker
                .publisher(KafkaPublish::default())
                .send(
                    OutgoingMessage::new("in", b"input"),
                    None,
                    FromFramework::__VALUE,
                )
                .await
                .expect("publish the input");
        }
        let pipeline = KafkaEosPublish::new(id)
            .commit_interval(WINDOW_LINGER)
            .transaction_timeout(WINDOW_DEADLINE)
            .pair(&broker)
            .await
            .expect("pair");
        pipeline.inner.publisher.batches().turn_on();
        let subscriber = reading(&broker, id, id).await;
        (broker, pipeline, subscriber)
    }

    /// Publishes to `destination` for the record `source` names, saying whether it went.
    #[cfg(feature = "testing")]
    async fn sent_for(pipeline: &EosPipeline, destination: &str, source: RecordPosition) -> bool {
        let options = EosOptions::default().source(source);
        pipeline
            .send(
                OutgoingMessage::new(destination, destination.as_bytes()),
                Some(&options),
                FromFramework::__VALUE,
            )
            .await
            .is_ok()
    }

    #[cfg(feature = "testing")]
    fn careful(pipeline: &EosPipeline) -> bool {
        let mut window = pipeline.inner.window.lock().expect("window mutex poisoned");
        window.careful.is_on()
    }

    /// Has two records refused in one batch and reads both again: the pipeline is careful now.
    #[cfg(feature = "testing")]
    async fn refused_together(
        pipeline: &EosPipeline,
        subscriber: &mut KafkaSubscriber,
    ) -> [KafkaMessage; 2] {
        let (first, second) = (delivery_of(subscriber).await, delivery_of(subscriber).await);
        let sent = join(
            sent_for(pipeline, OVERSIZED, first.record_position()),
            sent_for(pipeline, "out", second.record_position()),
        )
        .await;
        assert_eq!(sent, (false, false), "one batch, refused whole");
        first.nack(true).await.expect("retry");
        second.nack(true).await.expect("retry");
        let read = [delivery_of(subscriber).await, delivery_of(subscriber).await];
        for record in &read {
            assert_eq!(record.redelivery_count(), Some(1), "nobody's attempt");
        }
        assert!(careful(pipeline));
        read
    }

    /// Nothing is found against a record refused in company, nor against the one purged for the
    /// gap that leaves: its `drop()` is not final. The one refused again, alone, is given up.
    #[cfg(feature = "testing")]
    #[tokio::test(start_paused = true)]
    async fn a_drop_is_final_only_for_a_record_refused_on_its_own() {
        let (_broker, pipeline, mut subscriber) = batched("dropped-together", 2).await;
        let (first, second) = (
            delivery_of(&mut subscriber).await,
            delivery_of(&mut subscriber).await,
        );
        let sent = join(
            sent_for(&pipeline, OVERSIZED, first.record_position()),
            sent_for(&pipeline, "out", second.record_position()),
        )
        .await;
        assert_eq!(sent, (false, false), "one batch, refused whole");
        first.nack(false).await.expect("drop");
        second.nack(false).await.expect("drop");

        let first = delivery_of(&mut subscriber).await;
        let second = delivery_of(&mut subscriber).await;
        assert_eq!((first.offset(), second.offset()), (0, 1), "both are back");
        assert!(
            !sent_for(&pipeline, "out", first.record_position()).await,
            "purged for the gap"
        );
        first.nack(false).await.expect("drop");
        // It published nothing here, so the replay alone brings it back.
        drop(second);

        let first = delivery_of(&mut subscriber).await;
        let second = delivery_of(&mut subscriber).await;
        assert_eq!((first.offset(), second.offset()), (0, 1), "both are back");
        assert!(!sent_for(&pipeline, OVERSIZED, first.record_position()).await);
        first.nack(false).await.expect("drop");
        // It published nothing here, so the replay alone brings it back.
        drop(second);

        assert_eq!(delivery_of(&mut subscriber).await.offset(), 1);
    }

    /// A handler that polls one publish and then awaits another of a careful pipeline holds the
    /// second behind the first only until the window gives up on it: the second is answered, as
    /// superseded, and the record is read again.
    #[cfg(feature = "testing")]
    #[tokio::test(start_paused = true)]
    async fn a_publish_behind_one_no_longer_polled_is_freed_with_the_window() {
        let (_broker, pipeline, mut subscriber) = batched("unpolled", 2).await;
        let [first, second] = refused_together(&pipeline, &mut subscriber).await;
        let mut left = pin!(sent_for(&pipeline, "out", first.record_position()));
        assert!(timeout(Duration::ZERO, &mut left).await.is_err());

        let asked = Instant::now();
        let sent = timeout(
            Duration::from_secs(60),
            sent_for(&pipeline, "out", second.record_position()),
        )
        .await;

        assert_eq!(sent, Ok(false), "answered, not held for ever");
        assert!(asked.elapsed() >= WINDOW_DEADLINE, "freed by the deadline");
    }

    /// The publish dropped while it waits its turn was never queued, so the one it waited for is
    /// still alone and its refusal is its record's own.
    #[cfg(feature = "testing")]
    #[tokio::test(start_paused = true)]
    async fn a_publish_dropped_while_it_waits_leaves_the_one_before_it_alone() {
        let (_broker, pipeline, mut subscriber) = batched("queued", 2).await;
        let [first, second] = refused_together(&pipeline, &mut subscriber).await;
        let mut ahead = pin!(sent_for(&pipeline, OVERSIZED, first.record_position()));
        assert!(timeout(Duration::ZERO, &mut ahead).await.is_err());
        let waiting = sent_for(&pipeline, "out", second.record_position());
        assert!(timeout(Duration::ZERO, waiting).await.is_err());

        assert!(!ahead.await, "refused");
        first.nack(true).await.expect("retry");
        second.nack(true).await.expect("retry");

        let again = delivery_of(&mut subscriber).await;
        assert_eq!(again.redelivery_count(), Some(2));
    }

    /// Two publishes of one record joined lie in one batch, and its refusal is that record's own:
    /// no other delivery had a part in it.
    #[cfg(feature = "testing")]
    #[tokio::test(start_paused = true)]
    async fn a_refusal_among_the_publishes_of_one_record_is_its_own() {
        let (_broker, pipeline, mut subscriber) = batched("joined", 1).await;
        for attempt in 1..=3 {
            let delivery = delivery_of(&mut subscriber).await;
            assert_eq!(delivery.redelivery_count(), Some(attempt));
            let sent = join(
                sent_for(&pipeline, OVERSIZED, delivery.record_position()),
                sent_for(&pipeline, "out", delivery.record_position()),
            )
            .await;
            assert!(!sent.0, "{attempt}");
            delivery.nack(true).await.expect("retry");
        }
        assert!(!careful(&pipeline));
    }

    /// Two handlers of one batch subscription hold a batch each: refused together, neither
    /// batch's records lose an attempt.
    #[cfg(feature = "testing")]
    #[tokio::test(start_paused = true)]
    async fn two_batches_refused_in_one_producer_batch_lose_no_attempt() {
        let (_broker, pipeline, mut subscriber) = batched("batches", 2).await;
        {
            let mut batches = pin!(subscriber.batches(ruststream::nonzero!(1)));
            let mut held = Vec::new();
            for _ in 0..2 {
                let mut records = Vec::new();
                poll_fn(|cx| batches.as_mut().poll_fill(cx, &mut records))
                    .await
                    .expect("open")
                    .expect("readable");
                held.push(records);
            }
            let position =
                |records: &[KafkaMessage]| KafkaBatchContext::build(&records[0]).position();
            let sent = join(
                sent_for(&pipeline, OVERSIZED, position(&held[0])),
                sent_for(&pipeline, "out", position(&held[1])),
            )
            .await;
            assert_eq!(sent, (false, false));
            for record in held.into_iter().flatten() {
                record.nack(true).await.expect("retry");
            }
        }
        for _ in 0..2 {
            let again = delivery_of(&mut subscriber).await;
            assert_eq!(again.redelivery_count(), Some(1));
        }
    }

    /// Two batches refused together then go one after the other, each with all its publishes at
    /// once: one by one they would take longer than the window has, every time.
    #[cfg(feature = "testing")]
    #[tokio::test(start_paused = true)]
    async fn a_careful_pipeline_sends_a_large_batch_together() {
        const RECORDS: usize = 600;
        let (_broker, pipeline, mut subscriber) = batched("large", 2 * RECORDS).await;
        let mut batches = pin!(subscriber.batches(ruststream::nonzero!(600)));
        let mut refuses = true;
        let mut committed = 0;
        for _ in 0..6 {
            let mut held: Vec<Vec<KafkaMessage>> = Vec::new();
            while held.iter().map(Vec::len).sum::<usize>() < 2 * RECORDS - committed {
                let mut records = Vec::new();
                timeout(
                    Duration::from_secs(60),
                    poll_fn(|cx| batches.as_mut().poll_fill(cx, &mut records)),
                )
                .await
                .expect("the records are read again")
                .expect("open")
                .expect("readable");
                held.push(records);
            }
            let handled = held.into_iter().enumerate().map(|(at, records)| {
                let (pipeline, oversized) = (&pipeline, refuses && at == 0);
                async move {
                    for record in &records {
                        assert_eq!(record.redelivery_count(), Some(1), "nobody's attempt");
                    }
                    let position = KafkaBatchContext::build(&records[0]).position();
                    let sent = join_all((0..records.len()).map(|index| {
                        let destination = if oversized && index == 0 {
                            OVERSIZED
                        } else {
                            "out"
                        };
                        sent_for(pipeline, destination, position.clone())
                    }))
                    .await;
                    let went = sent.into_iter().all(|sent| sent);
                    let published = records.len();
                    for record in records {
                        let settled = if went {
                            record.ack().await
                        } else {
                            record.nack(true).await
                        };
                        settled.expect("settle");
                    }
                    if went { published } else { 0 }
                }
            });
            committed += join_all(handled).await.into_iter().sum::<usize>();
            if refuses {
                assert_eq!(committed, 0, "one producer batch, refused whole");
                assert!(careful(&pipeline));
                refuses = false;
            }
            if committed == 2 * RECORDS {
                sleep(WINDOW_DEADLINE).await;
                assert!(!careful(&pipeline), "committed past");
                return;
            }
        }
        panic!("the batches never got through: {committed} records published");
    }

    /// A seek, or a revoke, takes the records a careful pipeline waits for away from it, and the
    /// publishes go together again.
    #[cfg(feature = "testing")]
    #[tokio::test(start_paused = true)]
    async fn a_seek_or_a_revoke_ends_the_careful_publishing() {
        for revoke in [false, true] {
            let id = if revoke { "revoked" } else { "sought" };
            let (_broker, pipeline, mut subscriber) = batched(id, 2).await;
            let [first, _second] = refused_together(&pipeline, &mut subscriber).await;
            if revoke {
                let position = first.record_position();
                let read = position.read().expect("a delivery's position");
                let tracker = pipeline.tracker_of(read.partition()).expect("tracked");
                tracker.reposition(&Str::from_static("in"), 0);
            } else {
                subscriber
                    .seeker()
                    .seek(KafkaPosition::topic_offset("in", 0, 0))
                    .await
                    .expect("seek");
            }
            assert!(!careful(&pipeline), "revoke: {revoke}");
        }
    }

    /// Careful is a state of one pipeline: another one writing the same topic goes on as before.
    #[cfg(feature = "testing")]
    #[tokio::test(start_paused = true)]
    async fn a_careful_pipeline_holds_back_no_other() {
        let (broker, first, mut subscriber) = batched("careful", 2).await;
        refused_together(&first, &mut subscriber).await;
        let other = KafkaEosPublish::new("other")
            .commit_interval(WINDOW_LINGER)
            .pair(&broker)
            .await
            .expect("pair");
        other.inner.publisher.batches().turn_on();
        let mut subscriber = reading(&broker, "other", "other").await;
        let one = delivery_of(&mut subscriber).await;
        let two = delivery_of(&mut subscriber).await;
        // Opens the window.
        assert!(sent_for(&other, "out", one.record_position()).await);

        let asked = Instant::now();
        let sent = join(
            sent_for(&other, "out", one.record_position()),
            sent_for(&other, "out", two.record_position()),
        )
        .await;

        assert_eq!(sent, (true, true));
        assert_eq!(asked.elapsed(), Duration::from_millis(10), "in one batch");
        assert!(!careful(&other));
    }

    /// What an ended transaction answers is this publish's own only while the window it was
    /// admitted into is sound; any other error is its own whatever the window holds.
    #[cfg(feature = "testing")]
    #[tokio::test(start_paused = true)]
    async fn a_publish_is_superseded_only_by_a_window_that_failed_before_it() {
        let (_broker, pipeline, _subscriber, delivery) = one_delivery("causes").await;
        let mut admitted = pipeline
            .admit(&delivery.record_position())
            .await
            .expect("admitted");
        let purged =
            || KafkaError::publish(ClientError::MessageProduction(RDKafkaErrorCode::PurgeQueue));
        let gone = || KafkaError::NoTransaction {
            id: "causes".to_owned(),
        };
        let too_large = KafkaError::publish(ClientError::MessageProduction(
            RDKafkaErrorCode::MessageSizeTooLarge,
        ));
        let window = || pipeline.inner.window.lock().expect("not poisoned");
        let source = delivery.record_position();
        let mut fail = |error: &KafkaError| admitted.fail(error, true, None, &source);
        // Its window was torn down and another one took its place.
        window().epoch += 1;
        assert_eq!(fail(&purged()), Refused::Superseded);
        assert_eq!(window().failed, None, "the successor is sound");
        window().epoch -= 1;
        assert_eq!(fail(&purged()), Refused::Own, "nothing else failed");
        assert_eq!(window().failed, Some(Failure::Publish));
        assert_eq!(fail(&purged()), Refused::Superseded);
        assert_eq!(fail(&gone()), Refused::Superseded);
        assert_eq!(fail(&too_large), Refused::Own, "its own error");
    }

    /// A refusal can leave a gap that no publish runs into: the next purge is then put down to it
    /// once, however many refusals there were, and the one after is the record's own.
    #[cfg(feature = "testing")]
    #[tokio::test(start_paused = true)]
    async fn refusals_with_no_purge_after_them_forgive_one_later_purge() {
        let (_broker, pipeline, _subscriber, delivery) = one_delivery("forgiven").await;
        let source = delivery.record_position();
        let refused = |code| KafkaError::publish(ClientError::MessageProduction(code));
        let mut heard = Vec::new();
        for code in [
            RDKafkaErrorCode::MessageSizeTooLarge,
            RDKafkaErrorCode::TopicAuthorizationFailed,
            RDKafkaErrorCode::PurgeQueue,
            RDKafkaErrorCode::PurgeQueue,
        ] {
            let mut admitted = pipeline.admit(&source).await.expect("admitted");
            heard.push(admitted.fail(&refused(code), true, None, &source));
            admitted.answered = true;
            drop(admitted);
            // As the window's own task does after its abort.
            pipeline.inner.publisher.abort().await.ok();
            end_window(&pipeline.inner);
        }
        assert_eq!(
            heard,
            [
                Refused::Own,
                Refused::Own,
                Refused::Superseded,
                Refused::Own
            ]
        );
    }

    /// The record of a publish dropped before its answer may still be refused, leaving a gap
    /// nobody hears of: the purge it brings in a later window is nobody's, once.
    #[cfg(feature = "testing")]
    #[tokio::test(start_paused = true)]
    async fn an_abandoned_publish_forgives_one_later_purge() {
        let (_broker, pipeline, _subscriber, delivery) = one_delivery("left-behind").await;
        let source = delivery.record_position();
        let purged =
            || KafkaError::publish(ClientError::MessageProduction(RDKafkaErrorCode::PurgeQueue));
        drop(pipeline.admit(&source).await.expect("admitted"));
        let mut heard = Vec::new();
        for _ in 0..2 {
            // As the window's own task does.
            pipeline.inner.publisher.abort().await.ok();
            end_window(&pipeline.inner);
            let mut admitted = pipeline.admit(&source).await.expect("admitted");
            heard.push(admitted.fail(&purged(), true, None, &source));
            admitted.answered = true;
        }
        assert_eq!(heard, [Refused::Superseded, Refused::Own]);
    }

    /// A transaction that did not open is no attempt of the record: however long the outage,
    /// `retry()` brings the record back with the count it had, and the recovery gives one result.
    #[cfg(feature = "testing")]
    #[tokio::test(start_paused = true)]
    async fn an_outage_spends_none_of_a_records_attempts() {
        let (broker, pipeline, mut subscriber, mut delivery) = one_delivery("outage").await;
        pipeline.inner.publisher.begin().await.expect("take it");
        // More tries than a cap of three would give it.
        for _ in 0..5 {
            publish_for(&pipeline, delivery.record_position())
                .await
                .expect_err("a transaction is open already");
            delivery.nack(true).await.expect("retry");
            delivery = read(&mut subscriber, 1).await.pop().expect("one");
            assert_eq!(delivery.redelivery_count(), Some(1));
        }
        pipeline.inner.publisher.abort().await.expect("recovered");
        publish_for(&pipeline, delivery.record_position())
            .await
            .expect("publish");
        delivery.ack().await.expect("ack");
        sleep(Duration::from_secs(1)).await;
        let cluster = broker.state().in_process().expect("in process");
        assert_eq!(cluster.published("out").len(), 1);
        assert_eq!(cluster.committed("lost", "in", 0), Some(1));
    }

    /// A publish of the same delivery that failed on its own still counts.
    #[cfg(feature = "testing")]
    #[tokio::test(start_paused = true)]
    async fn an_own_failure_counts_beside_a_transaction_that_did_not_open() {
        let (_broker, pipeline, mut subscriber, delivery) = one_delivery("unopened").await;
        let source = delivery.record_position();
        pipeline.inner.publisher.begin().await.expect("take it");
        publish_for(&pipeline, source.clone())
            .await
            .expect_err("a transaction is open already");
        note_refused(&tracker_of(&pipeline, 0), &source, Refused::Own);
        pipeline.inner.publisher.abort().await.expect("free it");
        delivery.nack(true).await.expect("retry");
        let again = read(&mut subscriber, 1).await;
        assert_eq!(again[0].redelivery_count(), Some(2));
    }

    /// `drop()` gives a record up also where no transaction opened for its publish: nothing of it
    /// was published, and it does not go round.
    #[cfg(feature = "testing")]
    #[tokio::test(start_paused = true)]
    async fn a_drop_after_a_transaction_that_did_not_open_gives_the_record_up() {
        let (broker, pipeline, mut subscriber, delivery) = one_delivery("given-up").await;
        pipeline.inner.publisher.begin().await.expect("take it");
        publish_for(&pipeline, delivery.record_position())
            .await
            .expect_err("a transaction is open already");
        delivery.nack(false).await.expect("drop");
        pipeline.inner.publisher.abort().await.expect("free it");
        assert_nothing_delivered(&mut subscriber).await;
        let cluster = broker.state().in_process().expect("in process");
        assert_eq!(cluster.published("out").len(), 0);
    }
}
