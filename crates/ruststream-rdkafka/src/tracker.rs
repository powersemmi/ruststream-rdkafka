//! The per-partition acknowledgement watermark behind `Commit::Tracked`.
//!
//! Kafka commits a single position per partition, so per-message acknowledgement has to be
//! reduced to one: the tracker records every delivered offset, and settling advances the
//! stored position to just below the lowest still-outstanding delivery (or to the highest
//! delivered offset once none are outstanding). Only delivered offsets are tracked, so gaps in
//! the offset space that consumers never receive - transaction control records, aborted
//! batches under `read_committed`, compacted-away records - can never block the position.
//! Acks arriving out of order simply shrink the outstanding set, which keeps the committed
//! position correct under concurrent handler lanes. librdkafka's auto-commit flushes the
//! stored position in the background and once more when the consumer closes.

use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::convert::Infallible;
use std::fmt::{self, Display};
use std::mem;
use std::num::NonZeroU32;
use std::ops::Deref;
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use rdkafka::consumer::{
    BaseConsumer, Consumer as _, ConsumerContext, RebalanceProtocol, StreamConsumer,
};
use rdkafka::error::{KafkaError as RdKafkaError, RDKafkaErrorCode};
use rdkafka::types::RDKafkaRespErr;
use rdkafka::{ClientContext, Offset, TopicPartitionList};
use ruststream::Str;
use tokio::sync::Notify;
use tokio::sync::futures::Notified;
use tokio::time::Instant;
use tracing::{error, warn};

use crate::attention::Attention;
use crate::eos::letter::{Turn, Turns};
use crate::eos::{PipelineInner, PipelineLink};
use crate::error::KafkaError;
use crate::pulse::DEFAULT_MAX_POLL_INTERVAL;
use crate::seek::{self, KafkaPosition};
use crate::startup::Startup;
use crate::subscription::GroupSettings;

/// Which partition's bookkeeping a delivery settles into, and which read position it belongs to.
///
/// Resolved once, where the record is pulled, and carried by the delivery from there: settling
/// indexes the partition instead of hashing its name again. The generation is what makes a settle
/// that arrives after a reposition (a seek, a revoke) a no-op rather than a move of a position
/// that no longer describes what this consumer reads.
///
/// Packed to 12 bytes, so that a settlement's tag and this share three words with the batch a
/// delivery heads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(Rust, packed(4))]
pub(crate) struct PartitionSlot {
    index: u32,
    generation: u64,
}

impl PartitionSlot {
    fn new(index: usize, generation: u64) -> Self {
        Self {
            index: u32::try_from(index)
                .expect("a subscription holds the state of fewer than 2^32 partitions in memory"),
            generation,
        }
    }

    /// Where the partition's state sits in its tracker.
    const fn index(self) -> usize {
        self.index as usize
    }
}

/// One read position of one partition of one subscription: a [`PartitionSlot`] that also names
/// its tracker, which is what tells it apart from every other one a pipeline reads.
///
/// A delivery of a `Commit::Transactional` subscription publishes under it, so its pipeline
/// recognizes a delivery whose record is being read again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ReadPosition {
    tracker: u64,
    slot: PartitionSlot,
}

impl ReadPosition {
    /// The number of the subscription's tracker.
    pub(crate) const fn tracker(self) -> u64 {
        self.tracker
    }

    /// The read the delivery was pulled under.
    pub(crate) const fn slot(self) -> PartitionSlot {
        self.slot
    }

    /// The partition this is a position of, among every partition of every subscription.
    pub(crate) const fn partition(self) -> (u64, usize) {
        (self.tracker, self.slot.index())
    }

    /// Which of the partition's positions this is; a later one is higher.
    pub(crate) const fn generation(self) -> u64 {
        self.slot.generation
    }
}

impl Display for ReadPosition {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}.{}.{}",
            self.tracker,
            self.slot.index(),
            self.generation()
        )
    }
}

/// The text is not a read position.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ParseReadPositionError;

impl FromStr for ReadPosition {
    type Err = ParseReadPositionError;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let mut parts = text.splitn(3, '.');
        let mut part = || parts.next().ok_or(ParseReadPositionError);
        let (tracker, index, generation) = (part()?, part()?, part()?);
        Ok(Self {
            tracker: tracker.parse().map_err(|_| ParseReadPositionError)?,
            slot: PartitionSlot {
                index: index.parse().map_err(|_| ParseReadPositionError)?,
                generation: generation.parse().map_err(|_| ParseReadPositionError)?,
            },
        })
    }
}

/// A tracker's own number, unique in the process.
#[derive(Debug)]
struct TrackerId(u64);

impl Default for TrackerId {
    fn default() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        Self(NEXT.fetch_add(1, Ordering::Relaxed))
    }
}

/// The settled position of one partition, as a pipeline adds it to its transaction.
#[derive(Debug, Clone)]
pub(crate) struct Settled {
    slot: PartitionSlot,
    /// The partition, by name.
    pub(crate) partition: (Str, i32),
    /// The next offset to consume, which is what a Kafka commit names.
    pub(crate) next: i64,
}

/// A partition the stream has to move back to `offset`.
#[derive(Debug, Clone)]
pub(crate) struct Rewind {
    slot: PartitionSlot,
    pub(crate) topic: Str,
    pub(crate) partition: i32,
    pub(crate) offset: i64,
}

/// The partitions this subscription has delivered from, and the slot each one owns.
///
/// Entries are never removed - a revoked partition keeps its slot and takes a new generation -
/// so a slot handed to a delivery indexes the same partition for as long as that delivery lives.
#[derive(Debug, Default)]
struct Assigned {
    states: Vec<PartitionState>,
    /// Consulted when a partition is seen for the first time since the one before it, never
    /// once a run of its records is flowing.
    slots: HashMap<(Str, i32), usize>,
    /// The slot the last lookup resolved. A fetch hands a consumer one partition's records at a
    /// time, so a run of deliveries asks for the same partition under the very name the
    /// subscription minted, and answering from here is a name comparison instead of a hash of
    /// it.
    last: Option<(Str, i32, usize)>,
    /// When the first wait for a dead letter began, since the stream last handed a delivery out.
    letter_wait: Option<Instant>,
    /// Whether the subscription closes: what is taken back from now on, nobody here reads again.
    closing: bool,
}

/// The records one batch has of one partition, by the lowest and highest offset.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct BatchPart {
    index: usize,
    generation: u64,
    pub(crate) lowest: i64,
    pub(crate) highest: i64,
}

impl BatchPart {
    /// The partition's index among its subscription's.
    pub(crate) const fn index(&self) -> usize {
        self.index
    }

    /// The generation of the partition's read position its records were pulled in.
    pub(crate) const fn generation(&self) -> u64 {
        self.generation
    }
}

/// What one batch holds of its subscription's partitions. Its first delivery carries it, and
/// so does every position taken from that delivery.
pub(crate) type Batch = Arc<Vec<BatchPart>>;

impl Assigned {
    /// The slot of a partition, opening one the first time it is seen.
    fn slot(&mut self, topic: &Str, partition: i32) -> usize {
        if let Some((name, known, index)) = &self.last
            && *known == partition
            && name == topic
        {
            return *index;
        }
        let next = self.states.len();
        let index = *self.slots.entry((topic.clone(), partition)).or_insert(next);
        if index == next {
            self.states
                .push(PartitionState::new(topic.clone(), partition));
        }
        self.last = Some((topic.clone(), partition, index));
        index
    }
}

/// The delivered offsets of one partition that have not settled yet, lowest first.
///
/// Offsets are delivered in increasing order within a read position, so a new one always goes
/// at the back and the lowest is always at the front. A handler that settles in order takes the
/// front every time; one settling out of order (concurrent worker lanes, a `nack(true)` that
/// holds an offset back) finds its offset by a binary search and closes the hole in place. The
/// ring keeps its capacity across settles and repositions, so after the first burst reaches its
/// size nothing is allocated per delivery: the queue is as long as the deliveries in flight,
/// which the runtime's buffers bound.
#[derive(Debug, Default)]
struct Outstanding(VecDeque<i64>);

impl Outstanding {
    /// Records a delivered offset as open. The caller guarantees it is above every offset open
    /// so far (a regressing offset starts the partition over instead).
    fn insert(&mut self, offset: i64) {
        debug_assert!(self.0.back().is_none_or(|last| *last < offset));
        self.0.push_back(offset);
    }

    /// Settles an offset, answering whether it was open. A settle of an offset that is not is a
    /// duplicate, or a leftover from before a replay reset.
    fn remove(&mut self, offset: i64) -> bool {
        if self.0.front() == Some(&offset) {
            self.0.pop_front();
            return true;
        }
        match self.0.binary_search(&offset) {
            Ok(index) => {
                self.0.remove(index);
                true
            }
            Err(_) => false,
        }
    }

    /// The lowest offset still open, which is what bounds the position that may be stored.
    fn lowest(&self) -> Option<i64> {
        self.0.front().copied()
    }

    /// Whether an offset within `lowest..=highest` is still open.
    fn any_within(&self, lowest: i64, highest: i64) -> bool {
        self.first_within(lowest, highest).is_some()
    }

    /// The lowest offset still open within `lowest..=highest`.
    fn first_within(&self, lowest: i64, highest: i64) -> Option<i64> {
        let from = self.0.partition_point(|&offset| offset < lowest);
        self.0
            .get(from)
            .copied()
            .filter(|&offset| offset <= highest)
    }

    /// Forgets every open offset, keeping the ring's capacity.
    fn clear(&mut self) {
        self.0.clear();
    }
}

/// The one-partition list a settled position is handed to librdkafka through, when the position
/// is not the settling record's own offset.
///
/// Built on the first such store of a read position and reused from then on: a store by name
/// would copy the topic into a C string and look the topic up on every settle, while the list
/// only has its offset rewritten, and librdkafka keeps the partition it resolved on the list's
/// element, so the lookup happens once. That cached partition is a reference into the client,
/// which is why the list is dropped on every reposition and before the consumer goes (see
/// [`TrackedConsumer`]).
#[derive(Debug)]
pub(crate) struct StoreTarget<'a> {
    topic: &'a Str,
    partition: i32,
    list: &'a mut Option<TopicPartitionList>,
}

impl StoreTarget<'_> {
    /// The partition's topic.
    #[cfg(feature = "testing")]
    pub(crate) fn topic(&self) -> &str {
        self.topic
    }

    /// The partition.
    #[cfg(feature = "testing")]
    pub(crate) const fn partition(&self) -> i32 {
        self.partition
    }

    /// The list naming `position` as this partition's processed position (librdkafka resumes
    /// at the offset after it).
    pub(crate) fn list(&mut self, position: i64) -> Result<&TopicPartitionList, RdKafkaError> {
        let next = Offset::Offset(position + 1);
        if let Some(list) = self.list {
            list.set_all_offsets(next)?;
            return Ok(list);
        }
        let mut list = TopicPartitionList::with_capacity(1);
        list.add_partition_offset(self.topic, self.partition, next)?;
        Ok(self.list.insert(list))
    }
}

/// Why a publish on behalf of a delivery was refused, which decides whether its `retry()`
/// counts.
// In the order of precedence: of several refusals of one delivery the greatest says what its
// answer means.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Refused {
    /// The record is being read again, so the delivery is superseded by its replay.
    Superseded,
    /// No transaction took the publish: it did not open, or an unanswered commit was waited out.
    /// That is no attempt of the record, and `drop()` still gives the record up.
    Unopened,
    /// The publish failed on its own.
    Own,
}

/// The refused publishes of the deliveries of `lowest..=highest` pulled in `generation`.
#[derive(Debug, Clone)]
struct RefusedPublish {
    generation: u64,
    lowest: i64,
    highest: i64,
    cause: Refused,
    /// What the publish that failed on its own said, where a record can be dropped over it.
    error: Option<Arc<str>>,
}

/// A record given up at the cap because the delivery that spent its last attempt was
/// acknowledged: its dead letter is sent, or the loss logged, once the partitions are unlocked.
///
/// Dropping it is the report of the loss, so a letter nobody takes over is not lost in silence,
/// however its sending ends. [`said`](Self::said) disarms it.
pub(crate) struct Spent {
    topic: Str,
    partition: i32,
    offset: i64,
    attempts: u64,
    error: Option<Arc<str>>,
    /// Where the record was to go.
    dead_letter: Option<Box<str>>,
    /// Why its letter did not leave, where that is known.
    unsent: Option<String>,
    /// Someone else answers for saying how the record ended.
    said: bool,
}

impl Spent {
    /// The record's letter has left, or what becomes of it is logged by whoever took it over.
    pub(crate) fn said(mut self) {
        self.said = true;
    }

    /// Reports the record lost: `why` its letter was not sent.
    pub(crate) fn unsent(mut self, why: &dyn Display) {
        self.unsent = Some(why.to_string());
    }
}

impl Drop for Spent {
    /// The one error of a record lost: no letter of it leaves.
    fn drop(&mut self) {
        if self.said {
            return;
        }
        let message = self.dead_letter.as_deref().map_or_else(
            || {
                "a record is dropped: its publish failed at its last attempt and it was \
                acknowledged"
                    .to_owned()
            },
            |topic| {
                format!(
                    "a record is dropped and was NOT sent to the dead letter {topic}: its \
                     publish failed at its last attempt and it was acknowledged"
                )
            },
        );
        error!(
            target: "ruststream_rdkafka",
            topic = %self.topic,
            partition = self.partition,
            offset = self.offset,
            attempts = self.attempts,
            cause = self.error.as_deref().unwrap_or("not recorded"),
            error = self.unsent.as_deref(),
            "{message}",
        );
    }
}

/// The rejection of one delivery, kept for its dead letter.
#[derive(Debug, Clone, Copy)]
struct Rejection {
    /// The delivery gave its record up: a publish of it failed on its own, or no transaction
    /// took one.
    gave_up: bool,
    /// The delivery was acknowledged: the runtime publishes no letter of it, so it hears of none
    /// that is not sent.
    acked: bool,
    /// The record was already being read again when the delivery was rejected, or its window had
    /// failed and was about to have it read again.
    superseded: bool,
    /// What the commit of the delivery's own settle found, `None` until one took it.
    committed: Option<Committed>,
}

/// The record of a rejection, as the commit that took its offset left it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Committed {
    /// Nobody reads it again, so its letter leaves whatever happens to the partition.
    Unanswered,
    /// Another delivery of the record has sent its letter.
    Answered,
}

/// Whether the dead letter of a record given up has gone out.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum GivenUp {
    Unlettered,
    Lettered,
}

/// What becomes of a publish on behalf of a delivery to the dead-letter topic of its
/// subscription (see [`CommitTracker::claim_letter`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Letter {
    /// The delivery was not rejected here, so the publish is the handler's own.
    NotOurs,
    /// The record is read again and no publish of the delivery failed: the replay answers for it.
    Superseded,
    /// A seek or a revoke came first, so the record is left to the new read position.
    Repositioned,
    /// As `Repositioned`, for a delivery that was acknowledged.
    AckedRepositioned,
    /// Another delivery of the record has sent its letter.
    Duplicate,
    /// The letter leaves, and the record is not run again.
    Send,
}

#[derive(Debug)]
struct PartitionState {
    /// The partition this state belongs to, so the pipeline can name it back.
    topic: Str,
    partition: i32,
    /// Delivered offsets that have not settled yet.
    outstanding: Outstanding,
    /// The list positions are stored through (see [`StoreTarget`]), `None` until the first store
    /// that needs it.
    store_list: Option<TopicPartitionList>,
    /// The highest delivered offset, `None` before the first delivery of this generation.
    highest: Option<i64>,
    /// The last position handed to the offset store; kept monotonic within a generation.
    stored: Option<i64>,
    /// Bumped by every reposition of this partition (a seek, a revoke). Deliveries carry the
    /// generation they were pulled in, and settling under a superseded one is a no-op.
    generation: u64,
    /// Where this read position resumes when an exactly-once window aborts: after the last
    /// position a pipeline committed, or at the first record delivered. Nothing below it is
    /// waiting to settle or to commit. `None` before the first delivery.
    resume: Option<i64>,
    /// The highest settled position this partition was taken back from with no commit covering it.
    /// `None` once a commit does, and after a seek or a revoke of a subscription that stays open.
    abandoned: Option<i64>,
    /// The offset the stream has yet to move the partition back to, after an aborted window.
    /// Records pulled until it does belong to the position the rewind replaced.
    rewind: Option<i64>,
    /// Whether the partition was repositioned from outside its pipeline (a seek, a revoke)
    /// since the pipeline last asked.
    moved: bool,
    /// Offsets handed back with `nack(true)` that have not settled since. A window that covers
    /// one waits for its next try.
    retried: Vec<i64>,
    /// The lowest offset a pipeline that does not commit this subscription refused a publish
    /// for: the position never passes it, however its delivery and the later ones settle. A
    /// reposition forgets it; the replay of an aborted window does not.
    held: Option<i64>,
    /// The lowest offset whose publish failed before any transaction could abort for it. The
    /// partition is taken back to be read again once no window is open.
    lost: Option<i64>,
    /// The retry count of each record answered with `retry()` under `Commit::Transactional`, or
    /// acknowledged after its own publish failed, by offset. It outlives an aborted window and its
    /// replay, and goes with the committed offset, a seek or a revoke.
    attempts: BTreeMap<i64, u64>,
    /// The refused publishes of the deliveries at or past the committed offset. A settlement
    /// takes its delivery out of them; the rest go with that offset, a seek or a revoke.
    refused: Vec<RefusedPublish>,
    /// The offsets every later replay passes over: a delivery of theirs gave the record up, or
    /// sent its dead letter. Goes with the committed offset, a seek or a revoke.
    given_up: BTreeMap<i64, GivenUp>,
    /// The rejections awaiting their dead letter, by offset and the generation of the delivery.
    /// Each goes with its letter, or with the second commit past its offset.
    rejected: BTreeMap<(i64, u64), Rejection>,
    /// The generation the last seek or revoke opened: a delivery pulled before it counts nothing.
    repositioned_at: u64,
}

impl PartitionState {
    fn new(topic: Str, partition: i32) -> Self {
        Self {
            topic,
            partition,
            outstanding: Outstanding::default(),
            store_list: None,
            highest: None,
            stored: None,
            generation: 0,
            resume: None,
            abandoned: None,
            rewind: None,
            moved: false,
            retried: Vec::new(),
            held: None,
            lost: None,
            attempts: BTreeMap::new(),
            refused: Vec::new(),
            given_up: BTreeMap::new(),
            rejected: BTreeMap::new(),
            repositioned_at: 0,
        }
    }

    /// Opens a fresh generation, forgetting every offset of the one before it.
    fn supersede(&mut self) {
        if self.is_uncommitted() {
            self.abandoned = self.abandoned.max(self.stored);
        }
        self.generation += 1;
        self.outstanding.clear();
        self.retried.clear();
        // The partition librdkafka resolved for the old assignment may not be the one a new
        // assignment reads, so the list resolves it again on the next store.
        self.store_list = None;
        self.highest = None;
        self.stored = None;
        self.rewind = None;
        self.lost = None;
    }

    /// Whether the settled position is past the last one committed.
    fn is_uncommitted(&self) -> bool {
        self.stored
            .is_some_and(|stored| self.resume.is_none_or(|resume| stored >= resume))
    }

    /// Whether the record at `offset` was given up.
    fn gave_up(&self, offset: i64) -> bool {
        !self.given_up.is_empty() && self.given_up.contains_key(&offset)
    }

    /// Takes `offset`, pulled in `generation`, out of the notes of refused publishes, shortening
    /// or splitting a batch's range around it, and says why they refused it, if they did (see
    /// [`Refused`] for which of several counts), with the error of the publish where it was kept.
    fn take_refused(
        &mut self,
        generation: u64,
        offset: i64,
    ) -> Option<(Refused, Option<Arc<str>>)> {
        let mut cause = None;
        let mut error = None;
        let mut index = 0;
        while index < self.refused.len() {
            let note = &mut self.refused[index];
            if note.generation != generation || !(note.lowest..=note.highest).contains(&offset) {
                index += 1;
                continue;
            }
            cause = cause.max(Some(note.cause));
            if note.error.is_some() {
                error.clone_from(&note.error);
            }
            match (note.lowest == offset, note.highest == offset) {
                (true, true) => {
                    self.refused.swap_remove(index);
                    continue;
                }
                (true, false) => note.lowest += 1,
                (false, true) => note.highest -= 1,
                (false, false) => {
                    let above = RefusedPublish {
                        lowest: offset + 1,
                        ..note.clone()
                    };
                    note.highest = offset - 1;
                    self.refused.push(above);
                }
            }
            index += 1;
        }
        cause.map(|cause| (cause, error))
    }

    /// The lowest offset nothing may be committed at or past.
    fn stop(&self) -> Option<i64> {
        self.held.into_iter().chain(self.lost).min()
    }

    /// Starts the offset bookkeeping over at `offset` without touching the generation: a
    /// replayed delivery is the same read position continuing, not a new one.
    fn replay_from(&mut self, offset: i64) {
        self.outstanding.clear();
        self.outstanding.insert(offset);
        self.retried.clear();
        self.highest = Some(offset);
        self.stored = None;
        self.resume = Some(offset);
    }
}

/// Where a subscription's rejected records go, and the turn its letters there take.
#[derive(Debug)]
struct DeadLetterTopic {
    name: Box<str>,
    turn: Turn,
}

/// Shared offset bookkeeping for one subscription in `Commit::Tracked` or
/// `Commit::Transactional` mode.
#[derive(Debug, Default)]
pub(crate) struct CommitTracker {
    id: TrackerId,
    /// The topic the subscription's rejected records are sent to, where it declares one.
    dead_letter: OnceLock<DeadLetterTopic>,
    /// The attempts the subscription gives a record, where it declares a cap.
    max_attempts: OnceLock<NonZeroU32>,
    /// Whether a dead letter of the subscription has been warned of as leaving past its care.
    bypassed: AtomicBool,
    /// Whether the letter of an acknowledged record has been warned of.
    acked_letter: AtomicBool,
    /// How long publishes may wait for dead letters while the stream hands nothing out.
    letter_bound: Option<Duration>,
    partitions: Mutex<Assigned>,
    /// The exactly-once pipeline that commits this subscription's positions, under
    /// `Commit::Transactional`.
    pub(crate) pipeline: OnceLock<Arc<PipelineLink>>,
    /// Holds that pipeline until the subscription closes: a service may drop its publishers
    /// first, and the last positions are committed through it.
    pub(crate) keeper: Mutex<Option<Arc<PipelineInner>>>,
    /// Woken whenever a stored position advances; the EOS committer waits on it for its
    /// settle condition.
    advanced: Notify,
    /// Whether anything has ever waited on `advanced`. Only an EOS pipeline does, and a
    /// subscription without one would otherwise wake an empty list on every acknowledgement.
    watched: AtomicBool,
    /// Set by every reposition, consumed by the EOS pipeline: an open window whose sources
    /// moved underneath it must abort instead of committing offsets from the read position the
    /// seek replaced.
    repositioned: AtomicBool,
    /// Woken by every reposition, so an open window closes at once instead of holding the
    /// replayed deliveries behind an interval it can no longer commit.
    repositions: Notify,
    /// What the subscription's stream serves ahead of the fetch queue. It lives here because the
    /// tracker is the one block the consumer's context, the stream and every delivery already
    /// share.
    pub(crate) attention: Attention,
    /// Whether a batch was ever recorded, which is what tells a subscription that hands out
    /// batches.
    batched: AtomicBool,
    /// Whether a partition is held or waits to be read again, which is all a publish of a well
    /// mounted subscription reads of it.
    holding: AtomicBool,
}

impl CommitTracker {
    /// The tracker of a subscription whose consumer is put out of its group after
    /// `max_poll_interval` unpolled: publishes wait for its dead letters half as long, so the
    /// member keeps its place.
    pub(crate) fn bounded(max_poll_interval: Duration) -> Self {
        Self {
            letter_bound: Some(max_poll_interval / 2),
            ..Self::default()
        }
    }

    /// Records a delivery as outstanding and returns the generation it belongs to; settling it
    /// later must carry that generation back (see [`settle_with`](Self::settle_with)).
    ///
    /// Kafka delivers strictly increasing offsets per partition within a session, so a
    /// regressing offset means the partition is being replayed (a seek or a re-assignment);
    /// the state resets so the watermark follows the replay instead of the stale position.
    // The guard spans the whole update: the generation returned here must be the one this
    // delivery was recorded under, so a concurrent reposition cannot slip in between.
    #[allow(clippy::significant_drop_tightening)]
    pub(crate) fn delivered(&self, topic: &Str, partition: i32, offset: i64) -> PartitionSlot {
        let mut partitions = self
            .partitions
            .lock()
            .expect("commit tracker mutex poisoned");
        let index = partitions.slot(topic, partition);
        self.pull(&mut partitions.states[index], index, offset)
    }

    /// [`delivered`](Self::delivered), with the retry count kept for the record, if it was
    /// retried, and whether the record was [given up](Self::give_up): the caller settles it then
    /// and hands it to nobody.
    #[allow(clippy::significant_drop_tightening)]
    pub(crate) fn delivered_retried(
        &self,
        topic: &Str,
        partition: i32,
        offset: i64,
    ) -> (PartitionSlot, Option<u64>, bool) {
        let mut partitions = self
            .partitions
            .lock()
            .expect("commit tracker mutex poisoned");
        // A hand-out is a poll of the stream: the next wait for a dead letter has the whole bound.
        partitions.letter_wait = None;
        let index = partitions.slot(topic, partition);
        let state = &mut partitions.states[index];
        let kept = if state.attempts.is_empty() {
            None
        } else {
            state.attempts.get(&offset).copied()
        };
        let given_up = state.gave_up(offset);
        (self.pull(state, index, offset), kept, given_up)
    }

    /// Records the delivery of `offset` in the partition held at `index`.
    // Shared by the two above and inlined into both, so `delivered` pays nothing for what only
    // exactly-once deliveries read.
    #[allow(clippy::inline_always)]
    #[inline(always)]
    fn pull(&self, state: &mut PartitionState, index: usize, offset: i64) -> PartitionSlot {
        if state.rewind.is_some() {
            // Pulled ahead of the seek that takes the partition back: the replay delivers this
            // record again, so this delivery settles into nothing.
            self.attention.call_rewind();
            return PartitionSlot::new(index, state.generation - 1);
        }
        match state.highest {
            Some(highest) if offset <= highest => state.replay_from(offset),
            Some(_) => {
                state.highest = Some(offset);
                state.outstanding.insert(offset);
            }
            None => {
                state.resume.get_or_insert(offset);
                state.highest = Some(offset);
                state.outstanding.insert(offset);
            }
        }
        PartitionSlot::new(index, state.generation)
    }

    /// Gives up the record of a delivery dropped after its own publish failed: the window
    /// aborts and reads the record again, and every later replay passes over it (see
    /// [`delivered_retried`](Self::delivered_retried)). Nothing is marked for a delivery whose
    /// publishes did not fail, nor for one pulled before a seek or a revoke.
    ///
    /// Every rejection is also noted, for the copy the runtime publishes next (see
    /// [`is_settled`](Self::is_settled) and [`claim_letter`](Self::claim_letter)).
    pub(crate) fn give_up(&self, slot: PartitionSlot, offset: i64) {
        let mut partitions = self
            .partitions
            .lock()
            .expect("commit tracker mutex poisoned");
        let state = &mut partitions.states[slot.index()];
        let cause = if state.refused.is_empty() {
            None
        } else {
            state
                .take_refused(slot.generation, offset)
                .map(|(cause, _)| cause)
        };
        // A handler that drops a record no transaction opened for gives it up all the same.
        let gave_up = cause >= Some(Refused::Unopened);
        let rejection = Rejection {
            gave_up,
            acked: false,
            // A publish refused for its failed window: the abort that reads the record again may
            // not have come to it yet.
            superseded: slot.generation < state.generation || cause == Some(Refused::Superseded),
            committed: None,
        };
        state.rejected.insert((offset, slot.generation), rejection);
        if !gave_up || slot.generation < state.repositioned_at {
            return;
        }
        // A letter already sent for the record stays noted.
        state.given_up.entry(offset).or_insert(GivenUp::Unlettered);
        drop(partitions);
    }

    /// Names the topic the subscription's rejected records are sent to, and takes the topic's
    /// turn from `turns`.
    pub(crate) fn declare_dead_letter<'a>(&self, topic: impl Into<Option<&'a str>>, turns: &Turns) {
        // A tracker serves one subscription, so nothing has named it before.
        if let Some(name) = topic.into() {
            let turn = turns.of(name);
            let _ = self.dead_letter.set(DeadLetterTopic {
                name: name.into(),
                turn,
            });
        }
    }

    /// Keeps what the registration declared that the tracker acts on.
    pub(crate) fn declare_retry(&self, settings: &GroupSettings, turns: &Turns) {
        self.declare_dead_letter(settings.dead_letter.as_deref(), turns);
        self.declare_cap(settings.max_attempts);
    }

    /// Keeps the attempts the subscription gives a record.
    pub(crate) fn declare_cap(&self, max_attempts: Option<NonZeroU32>) {
        // As above, nothing has named it before.
        if let Some(cap) = max_attempts {
            let _ = self.max_attempts.set(cap);
        }
    }

    /// Where the subscription's rejected records are sent, where it declares a dead letter.
    pub(crate) fn dead_letter(&self) -> Option<&str> {
        self.dead_letter.get().map(|dead| &*dead.name)
    }

    /// Whether this is the first letter of an acknowledged record the subscription sends.
    pub(crate) fn first_acked_letter(&self) -> bool {
        !self.acked_letter.swap(true, Ordering::Relaxed)
    }

    /// Whether `topic` is where the subscription's rejected records are sent.
    pub(crate) fn is_dead_letter(&self, topic: &str) -> bool {
        self.turn_of_dead_letter(topic).is_some()
    }

    /// The turn of the letters to `topic`, where it is the subscription's dead letter.
    pub(crate) fn turn_of_dead_letter(&self, topic: &str) -> Option<&Turn> {
        let dead = self.dead_letter.get()?;
        (*dead.name == *topic).then_some(&dead.turn)
    }

    /// Decides a publish to the dead-letter topic on behalf of the delivery of `offset` pulled
    /// under `slot`. A letter that leaves takes its record over under the same lock, so no abort
    /// comes between the decision and the mark: every later replay passes over the record.
    pub(crate) fn claim_letter(&self, slot: PartitionSlot, offset: i64) -> Letter {
        let mut partitions = self
            .partitions
            .lock()
            .expect("commit tracker mutex poisoned");
        let state = &mut partitions.states[slot.index()];
        let Some(rejection) = state.rejected.remove(&(offset, slot.generation)) else {
            return Letter::NotOurs;
        };
        // Ahead of every other look: a committed record is lost unless its letter leaves now.
        match rejection.committed {
            Some(Committed::Unanswered) => return Letter::Send,
            Some(Committed::Answered) => return Letter::Duplicate,
            None => {}
        }
        if slot.generation < state.repositioned_at {
            return if rejection.acked {
                Letter::AckedRepositioned
            } else {
                Letter::Repositioned
            };
        }
        if !rejection.gave_up && (rejection.superseded || slot.generation < state.generation) {
            return Letter::Superseded;
        }
        if state.given_up.insert(offset, GivenUp::Lettered) == Some(GivenUp::Lettered) {
            return Letter::Duplicate;
        }
        drop(partitions);
        Letter::Send
    }

    /// Whether the delivery of `offset` pulled under `slot` is settled here: it was rejected, or
    /// its record is not waiting to be committed. A copy is published for no other delivery.
    pub(crate) fn is_settled(&self, slot: PartitionSlot, offset: i64) -> bool {
        let partitions = self
            .partitions
            .lock()
            .expect("commit tracker mutex poisoned");
        let state = &partitions.states[slot.index()];
        let settled = state.rejected.contains_key(&(offset, slot.generation))
            || state.resume.is_none_or(|resume| offset < resume);
        drop(partitions);
        settled
    }

    /// Whether the delivery of `offset` pulled under `slot` was rejected, and this is the first
    /// dead letter of the subscription to be asked about. Its rejection is left as it is.
    pub(crate) fn first_bypass(&self, slot: PartitionSlot, offset: i64) -> bool {
        let partitions = self
            .partitions
            .lock()
            .expect("commit tracker mutex poisoned");
        partitions.states[slot.index()]
            .rejected
            .contains_key(&(offset, slot.generation))
            && !self.bypassed.swap(true, Ordering::Relaxed)
    }

    /// The moment a wait for a dead letter begun now has to end. The bound runs from the first
    /// such wait since the last hand-out, so the letters of one batch share it.
    pub(crate) fn letter_deadline(&self) -> Instant {
        let bound = self.letter_bound.unwrap_or(DEFAULT_MAX_POLL_INTERVAL / 2);
        let mut partitions = self
            .partitions
            .lock()
            .expect("commit tracker mutex poisoned");
        *partitions.letter_wait.get_or_insert_with(Instant::now) + bound
    }

    /// The generation `slot` was taken in, and the one its partition is in now.
    #[cfg(test)]
    pub(crate) fn generations(&self, slot: PartitionSlot) -> (u64, u64) {
        let partitions = self
            .partitions
            .lock()
            .expect("commit tracker mutex poisoned");
        (slot.generation, partitions.states[slot.index()].generation)
    }

    /// Whether a delivery that waited to be handed out is of a record given up since it was
    /// read.
    pub(crate) fn given_up(&self, slot: PartitionSlot, offset: i64) -> bool {
        let partitions = self
            .partitions
            .lock()
            .expect("commit tracker mutex poisoned");
        partitions.states[slot.index()].gave_up(offset)
    }

    /// Notes a refused publish on behalf of the deliveries of `lowest..=highest` pulled in
    /// `generation`.
    pub(crate) fn note_refused(
        &self,
        index: usize,
        generation: u64,
        lowest: i64,
        highest: i64,
        cause: Refused,
    ) {
        self.note(index, generation, (lowest, highest), cause, None);
    }

    /// [`note_refused`](Self::note_refused) for a publish that failed on its own with `error`,
    /// which is kept where the subscription has a cap a record can be dropped at.
    pub(crate) fn note_own_failure(
        &self,
        index: usize,
        generation: u64,
        lowest: i64,
        highest: i64,
        error: &dyn Display,
    ) {
        let error = self
            .max_attempts
            .get()
            .map(|_| Arc::from(error.to_string()));
        self.note(index, generation, (lowest, highest), Refused::Own, error);
    }

    fn note(
        &self,
        index: usize,
        generation: u64,
        (lowest, highest): (i64, i64),
        cause: Refused,
        error: Option<Arc<str>>,
    ) {
        let mut partitions = self
            .partitions
            .lock()
            .expect("commit tracker mutex poisoned");
        let notes = &mut partitions.states[index].refused;
        let same = notes.iter_mut().find(|note| {
            note.generation == generation && note.lowest == lowest && note.highest == highest
        });
        match same {
            Some(note) => {
                note.cause = note.cause.max(cause);
                note.error = error.or_else(|| note.error.take());
            }
            None => notes.push(RefusedPublish {
                generation,
                lowest,
                highest,
                cause,
                error,
            }),
        }
        drop(partitions);
    }

    /// Keeps the retry count of a record answered with `retry()`, which was `count` as this
    /// delivery answered, and returns what the next delivery of the record carries. A delivery
    /// none of whose publishes failed on its own, one refused as superseded or one no transaction
    /// took, counts nothing: the count already kept stands. `None` for a
    /// delivery pulled before the last seek or revoke, whose record starts over, and where no
    /// count is kept.
    pub(crate) fn count_retry(&self, slot: PartitionSlot, offset: i64, count: u64) -> Option<u64> {
        let mut partitions = self
            .partitions
            .lock()
            .expect("commit tracker mutex poisoned");
        let state = &mut partitions.states[slot.index()];
        if slot.generation < state.repositioned_at {
            return None;
        }
        // The `retry()` consumes its delivery, so its note goes with it: notes do not pile up
        // over the aborted windows a record goes through.
        if !state.refused.is_empty()
            && state
                .take_refused(slot.generation, offset)
                .is_some_and(|(cause, _)| cause != Refused::Own)
        {
            return state.attempts.get(&offset).copied();
        }
        let kept = state.attempts.entry(offset).or_default();
        *kept = count.max(*kept);
        let kept = *kept;
        drop(partitions);
        Some(kept)
    }

    /// Whether the record at `highest` pulled in `generation` is still to be committed past, by
    /// the partition it was pulled from.
    pub(crate) fn owes(&self, index: usize, generation: u64, highest: i64) -> bool {
        let partitions = self
            .partitions
            .lock()
            .expect("commit tracker mutex poisoned");
        let state = &partitions.states[index];
        let owes =
            state.repositioned_at <= generation && state.resume.is_none_or(|next| next <= highest);
        drop(partitions);
        owes
    }

    /// The generation the last seek or revoke of a partition opened, for the model.
    #[cfg(test)]
    pub(crate) fn repositioned_at(&self, topic: &str, partition: i32) -> u64 {
        let mut partitions = self
            .partitions
            .lock()
            .expect("commit tracker mutex poisoned");
        let index = partitions.slot(&Str::from(topic), partition);
        partitions.states[index].repositioned_at
    }

    /// Writes into `parts` what one batch whose collection ended holds, from each delivery's
    /// slot and offset.
    pub(crate) fn record_batch(
        &self,
        parts: &mut Vec<BatchPart>,
        deliveries: impl Iterator<Item = (PartitionSlot, i64)>,
    ) {
        parts.clear();
        for (slot, offset) in deliveries {
            // A fetch hands over one partition's records in a run, so the last part matches.
            let known = parts
                .iter_mut()
                .rev()
                .find(|part| part.index == slot.index() && part.generation == slot.generation);
            if let Some(part) = known {
                part.lowest = part.lowest.min(offset);
                part.highest = part.highest.max(offset);
            } else {
                parts.push(BatchPart {
                    index: slot.index(),
                    generation: slot.generation,
                    lowest: offset,
                    highest: offset,
                });
            }
        }
        // The runtime's hand-over of a batch orders this before any publish of its handler.
        self.batched.store(true, Ordering::Relaxed);
    }

    /// Whether this subscription ever recorded a batch.
    pub(crate) fn hands_batches(&self) -> bool {
        self.batched.load(Ordering::Relaxed)
    }

    /// The first partition of the batch that has been read again, or has gone to another owner,
    /// since the batch was collected.
    pub(crate) fn stale(&self, parts: &[BatchPart]) -> Option<(Str, i32)> {
        let partitions = self
            .partitions
            .lock()
            .expect("commit tracker mutex poisoned");
        parts
            .iter()
            .map(|part| (part, &partitions.states[part.index]))
            .find(|(part, state)| part.generation != state.generation)
            .map(|(_, state)| (state.topic.clone(), state.partition))
    }

    /// Calls `each` with every part of the batch and the name of its partition. `each` runs
    /// while the tracker lock is held.
    pub(crate) fn name_parts(
        &self,
        parts: &[BatchPart],
        mut each: impl FnMut(&BatchPart, &Str, i32),
    ) {
        let partitions = self
            .partitions
            .lock()
            .expect("commit tracker mutex poisoned");
        for part in parts {
            let state = &partitions.states[part.index];
            each(part, &state.topic, state.partition);
        }
        drop(partitions);
    }

    /// Whether a part of the batch has an unsettled offset at or below what `held` names for its
    /// partition.
    pub(crate) fn open_within(
        &self,
        parts: &[BatchPart],
        held: impl Fn(usize) -> Option<i64>,
    ) -> bool {
        let partitions = self
            .partitions
            .lock()
            .expect("commit tracker mutex poisoned");
        parts.iter().any(|part| {
            held(part.index).is_some_and(|held| {
                partitions.states[part.index]
                    .outstanding
                    .any_within(part.lowest, part.highest.min(held))
            })
        })
    }

    /// Moves the bookkeeping of a partition to a fresh read position, as
    /// [`KafkaSeeker`](crate::KafkaSeeker) does before it repositions the consumer (and as a
    /// revoked partition does implicitly).
    ///
    /// Everything the old position knew is dropped: the outstanding set (those deliveries are
    /// no longer this subscription's to settle), the stored watermark (a commit must never
    /// advance past a message the seek replayed but nobody has handled yet), and the highest
    /// delivered offset. The generation bump is what makes an in-flight delivery pulled before
    /// the seek settle into nothing instead of into the new position.
    pub(crate) fn reposition(&self, topic: &Str, partition: i32) {
        let mut partitions = self
            .partitions
            .lock()
            .expect("commit tracker mutex poisoned");
        let index = partitions.slot(topic, partition);
        let closing = partitions.closing;
        let state = &mut partitions.states[index];
        state.supersede();
        if !closing {
            state.abandoned = None;
        }
        state.attempts.clear();
        state.refused.clear();
        state.given_up.clear();
        state.repositioned_at = state.generation;
        state.held = None;
        state.resume = None;
        state.moved = true;
        drop(partitions);
        self.repositioned.store(true, Ordering::Release);
        self.repositions.notify_waiters();
    }

    /// Whether a delivery pulled under `slot` still belongs to the partition's read position: a
    /// seek or a revoke since then hands its record to the replay or to the next owner instead.
    pub(crate) fn is_current(&self, slot: PartitionSlot) -> bool {
        let partitions = self
            .partitions
            .lock()
            .expect("commit tracker mutex poisoned");
        partitions.states[slot.index()].generation == slot.generation
    }

    /// The first half of every [`ReadPosition::partition`] of this subscription.
    pub(crate) const fn id(&self) -> u64 {
        self.id.0
    }

    /// The slot of a partition this subscription has delivered from, unless a seek or a revoke
    /// has moved it since the last delivery.
    pub(crate) fn delivered_slot(&self, topic: &Str, partition: i32) -> Option<usize> {
        let partitions = self
            .partitions
            .lock()
            .expect("commit tracker mutex poisoned");
        let index = *partitions.slots.get(&(topic.clone(), partition))?;
        partitions.states[index].resume.map(|_| index)
    }

    /// The read position a delivery pulled under `slot` belongs to.
    pub(crate) const fn read_position(&self, slot: PartitionSlot) -> ReadPosition {
        ReadPosition {
            tracker: self.id.0,
            slot,
        }
    }

    /// The current read position of every partition repositioned since the last call, which
    /// clears them.
    ///
    /// The EOS pipeline takes them when a window opens (to start from a clean slate) and again
    /// when one aborts (a seek during the window invalidates the offsets it would commit).
    pub(crate) fn take_repositioned(&self) -> Vec<ReadPosition> {
        if !self.repositioned.swap(false, Ordering::AcqRel) {
            return Vec::new();
        }
        let mut partitions = self
            .partitions
            .lock()
            .expect("commit tracker mutex poisoned");
        partitions
            .states
            .iter_mut()
            .enumerate()
            .filter_map(|(index, state)| {
                mem::take(&mut state.moved)
                    .then(|| self.read_position(PartitionSlot::new(index, state.generation)))
            })
            .collect()
    }

    /// Whether the partition still reads where this subscription left it: no seek and no revoke
    /// has moved it since it last delivered.
    pub(crate) fn holds(&self, topic: &Str, partition: i32) -> bool {
        let partitions = self
            .partitions
            .lock()
            .expect("commit tracker mutex poisoned");
        partitions
            .slots
            .get(&(topic.clone(), partition))
            .is_some_and(|index| {
                let state = &partitions.states[*index];
                !state.moved && state.resume.is_some()
            })
    }

    /// Takes a partition back to where an aborted window has to read it again from, returning
    /// the read position its replay is delivered under.
    ///
    /// Every delivery pulled so far is superseded: it settles into nothing, and the replay
    /// delivers its record again. The stream moves the consumer before it pulls the next record,
    /// so no record slips in between the two.
    ///
    /// `None` leaves the partition alone: this subscription delivered nothing from it, or a seek
    /// or a revoke moved it since the window opened, and rewinding would undo that.
    pub(crate) fn rewind(&self, topic: &Str, partition: i32) -> Option<ReadPosition> {
        let mut partitions = self
            .partitions
            .lock()
            .expect("commit tracker mutex poisoned");
        let index = *partitions.slots.get(&(topic.clone(), partition))?;
        let state = &mut partitions.states[index];
        if state.moved {
            return None;
        }
        let target = state.resume?;
        state.supersede();
        state.rewind = Some(target);
        let generation = state.generation;
        let stopped = partitions.states.iter().any(|state| state.stop().is_some());
        self.holding.store(stopped, Ordering::Relaxed);
        drop(partitions);
        self.attention.call_rewind();
        Some(self.read_position(PartitionSlot::new(index, generation)))
    }

    /// The partitions the stream has yet to move back.
    pub(crate) fn rewinds(&self) -> Vec<Rewind> {
        let partitions = self
            .partitions
            .lock()
            .expect("commit tracker mutex poisoned");
        partitions
            .states
            .iter()
            .enumerate()
            .filter_map(|(index, state)| {
                state.rewind.map(|offset| Rewind {
                    slot: PartitionSlot::new(index, state.generation),
                    topic: state.topic.clone(),
                    partition: state.partition,
                    offset,
                })
            })
            .collect()
    }

    /// Records that the consumer moved back as `rewind` asked: what it delivers from here is the
    /// replay.
    pub(crate) fn rewound(&self, rewind: &Rewind) {
        let mut partitions = self
            .partitions
            .lock()
            .expect("commit tracker mutex poisoned");
        let state = &mut partitions.states[rewind.slot.index()];
        if state.generation == rewind.slot.generation {
            state.rewind = None;
        }
        drop(partitions);
    }

    /// Whether the partition of a delivery was repositioned since its pipeline last asked, or
    /// `None` when the delivery itself was pulled before that.
    pub(crate) fn moved_before(&self, slot: PartitionSlot) -> Option<bool> {
        let partitions = self
            .partitions
            .lock()
            .expect("commit tracker mutex poisoned");
        let state = &partitions.states[slot.index()];
        let current = (state.generation == slot.generation).then_some(state.moved);
        drop(partitions);
        current
    }

    /// Records that a delivery was handed back and is on its way to another try.
    pub(crate) fn retried(&self, slot: PartitionSlot, offset: i64) {
        let mut partitions = self
            .partitions
            .lock()
            .expect("commit tracker mutex poisoned");
        let state = &mut partitions.states[slot.index()];
        if state.generation == slot.generation && !state.retried.contains(&offset) {
            state.retried.push(offset);
        }
        drop(partitions);
        // A closing window that covers the offset opens again for its next try.
        self.advanced.notify_waiters();
    }

    /// Whether a delivery at or below `offset` was handed back and has not settled since.
    pub(crate) fn awaits_retry(&self, topic: &Str, partition: i32, offset: i64) -> bool {
        let partitions = self
            .partitions
            .lock()
            .expect("commit tracker mutex poisoned");
        partitions
            .slots
            .get(&(topic.clone(), partition))
            .is_some_and(|index| {
                partitions.states[*index]
                    .retried
                    .iter()
                    .any(|retried| *retried <= offset)
            })
    }

    /// Keeps the committed position of the partition at `index` behind the lowest offset of
    /// `lowest..=highest` that has not settled, answering the offset the partition is held at.
    ///
    /// Nothing is held where all of them have settled, nor for a delivery of an earlier
    /// `generation`: the replay or the partition's next owner delivers its record.
    pub(crate) fn hold(
        &self,
        index: usize,
        lowest: i64,
        highest: i64,
        generation: Option<u64>,
    ) -> Option<i64> {
        let mut partitions = self
            .partitions
            .lock()
            .expect("commit tracker mutex poisoned");
        let state = &mut partitions.states[index];
        if generation.is_some_and(|generation| generation != state.generation) {
            return None;
        }
        let open = state.outstanding.first_within(lowest, highest)?;
        let held = state.held.map_or(open, |held| held.min(open));
        state.held = Some(held);
        // The hold wins: the record would be refused again however often it was read.
        state.lost = state.lost.filter(|lost| *lost < held);
        state.retried.retain(|retried| *retried < held);
        self.holding.store(true, Ordering::Relaxed);
        drop(partitions);
        Some(held)
    }

    /// Marks the partition at `index` to be read again from the lowest delivery still open in
    /// `lowest..=highest`, unless it is held there. Until then nothing is committed at or past
    /// that offset. Answers whether it marked anything.
    pub(crate) fn lose(
        &self,
        index: usize,
        lowest: i64,
        highest: i64,
        generation: Option<u64>,
    ) -> bool {
        let mut partitions = self
            .partitions
            .lock()
            .expect("commit tracker mutex poisoned");
        let state = &mut partitions.states[index];
        if generation.is_some_and(|generation| generation != state.generation) {
            return false;
        }
        let Some(open) = state.outstanding.first_within(lowest, highest) else {
            return false;
        };
        if state.held.is_some_and(|held| held <= open) {
            return false;
        }
        let lost = state.lost.map_or(open, |lost| lost.min(open));
        state.lost = Some(lost);
        state.retried.retain(|retried| *retried < lost);
        self.holding.store(true, Ordering::Relaxed);
        drop(partitions);
        true
    }

    /// Whether the record at `offset` of the partition at `index` is at or behind one marked to
    /// be read again.
    pub(crate) fn lost(&self, index: usize, offset: i64) -> bool {
        let partitions = self
            .partitions
            .lock()
            .expect("commit tracker mutex poisoned");
        partitions.states[index]
            .lost
            .is_some_and(|lost| lost <= offset)
    }

    /// Whether the record at `offset` is held or marked to be read again, or behind one that is.
    pub(crate) fn stopped(&self, index: usize, offset: i64) -> bool {
        let partitions = self
            .partitions
            .lock()
            .expect("commit tracker mutex poisoned");
        partitions.states[index]
            .stop()
            .is_some_and(|stop| stop <= offset)
    }

    /// The partitions marked to be read again.
    pub(crate) fn lost_partitions(&self) -> Vec<(Str, i32)> {
        let partitions = self
            .partitions
            .lock()
            .expect("commit tracker mutex poisoned");
        partitions
            .states
            .iter()
            .filter(|state| state.lost.is_some())
            .map(|state| (state.topic.clone(), state.partition))
            .collect()
    }

    /// Whether a partition is held or waits to be read again.
    pub(crate) fn holds_back(&self) -> bool {
        self.holding.load(Ordering::Relaxed)
    }

    /// The offset the partition at `index` is held at, when it is at or below `offset`.
    pub(crate) fn held(&self, index: usize, offset: i64) -> Option<i64> {
        let partitions = self
            .partitions
            .lock()
            .expect("commit tracker mutex poisoned");
        partitions.states[index].held.filter(|held| *held <= offset)
    }

    /// The lowest delivered offset of a partition that has not settled.
    pub(crate) fn first_outstanding(&self, topic: &Str, partition: i32) -> Option<i64> {
        let partitions = self
            .partitions
            .lock()
            .expect("commit tracker mutex poisoned");
        partitions
            .slots
            .get(&(topic.clone(), partition))
            .and_then(|index| partitions.states[*index].outstanding.lowest())
    }

    /// Records that a pipeline committed `settled`: an abort from here on resumes after it.
    pub(crate) fn committed(&self, settled: &Settled) {
        let mut partitions = self
            .partitions
            .lock()
            .expect("commit tracker mutex poisoned");
        let state = &mut partitions.states[settled.slot.index()];
        // Also where the partition has been moved since: the offsets are committed all the same.
        // Only the rejections of the generation that settled them: an older one's settle did
        // nothing, and the record is answered for by its replay.
        if !state.rejected.is_empty() {
            for (&(offset, generation), rejection) in state.rejected.range_mut(..(settled.next, 0))
            {
                if generation == settled.slot.generation && rejection.committed.is_none() {
                    let answered = state.given_up.get(&offset) == Some(&GivenUp::Lettered);
                    rejection.committed = Some(if answered {
                        Committed::Answered
                    } else {
                        Committed::Unanswered
                    });
                }
            }
        }
        if state.abandoned.is_some_and(|offset| offset < settled.next) {
            state.abandoned = None;
        }
        if state.generation == settled.slot.generation {
            // A rejection outlives the commit that covers it: its letter follows the settle,
            // and that commit may come in between.
            if !state.rejected.is_empty()
                && let Some(before) = state.resume
            {
                state.rejected = state.rejected.split_off(&(before, 0));
            }
            state.resume = Some(settled.next);
            if !state.attempts.is_empty() {
                state.attempts = state.attempts.split_off(&settled.next);
            }
            if !state.refused.is_empty() {
                state.refused.retain(|note| note.highest >= settled.next);
            }
            if !state.given_up.is_empty() {
                state.given_up = state.given_up.split_off(&settled.next);
            }
        }
        drop(partitions);
    }

    /// Whether a reposition is pending, without consuming it: the publish path reads this to
    /// keep new records out of a window that is already void.
    pub(crate) fn is_repositioned(&self) -> bool {
        self.repositioned.load(Ordering::Acquire)
    }

    /// A waiter for the next reposition. Create it BEFORE checking
    /// [`is_repositioned`](Self::is_repositioned), so a reposition landing between the two is
    /// not missed.
    pub(crate) fn reposition_waiter(&self) -> Notified<'_> {
        self.repositions.notified()
    }

    /// Marks `offset` settled and, when the stored position advances, hands the new position
    /// to `store` together with the partition's [`StoreTarget`] (librdkafka commits it + 1).
    ///
    /// `store` runs while the tracker lock is held - it is a cheap in-memory librdkafka call,
    /// and ordering it under the lock is what keeps concurrent settles from ever handing the
    /// offset store a regressing position.
    // Holding the guard across `store` is the point of this method, not contention to tighten.
    #[allow(clippy::significant_drop_tightening)]
    pub(crate) fn settle_with<E>(
        &self,
        slot: PartitionSlot,
        offset: i64,
        store: impl FnOnce(i64, StoreTarget<'_>) -> Result<(), E>,
    ) -> Result<(), E> {
        let mut partitions = self
            .partitions
            .lock()
            .expect("commit tracker mutex poisoned");
        // A slot is only ever handed out by `delivered`, and the list it indexes never shrinks.
        self.settle_in_state(&mut partitions.states[slot.index()], slot, offset, store)
    }

    /// [`settle_with`](Self::settle_with) under `Commit::Transactional`, where an
    /// acknowledgement that follows a publish of the delivery's own failure is an attempt of the
    /// record, the one `attempt` names. The last attempt the cap allows gives the record up
    /// and returns it: the caller owes it its dead letter, or the report of its loss.
    // The guard spans the count and the settlement: no replay is pulled between them.
    #[allow(clippy::significant_drop_tightening)]
    pub(crate) fn settle_published(
        &self,
        slot: PartitionSlot,
        offset: i64,
        attempt: impl FnOnce() -> u64,
    ) -> Option<Box<Spent>> {
        let mut partitions = self
            .partitions
            .lock()
            .expect("commit tracker mutex poisoned");
        let state = &mut partitions.states[slot.index()];
        let spent = if state.refused.is_empty() {
            None
        } else {
            self.count_acked(state, slot, offset, attempt)
        };
        let settled: Result<(), Infallible> =
            self.settle_in_state(state, slot, offset, |_position, _target| Ok(()));
        settled.expect("no-op store cannot fail");
        drop(partitions);
        spent
    }

    /// Counts the delivery of `offset` being acknowledged, where a publish of it failed on its
    /// own, and gives its record up where that spent the last attempt. With a dead letter
    /// declared the delivery is noted as rejected, so that its letter is claimed as any other.
    fn count_acked(
        &self,
        state: &mut PartitionState,
        slot: PartitionSlot,
        offset: i64,
        attempt: impl FnOnce() -> u64,
    ) -> Option<Box<Spent>> {
        let (cause, error) = state.take_refused(slot.generation, offset)?;
        if cause != Refused::Own || slot.generation < state.repositioned_at {
            return None;
        }
        let kept = state.attempts.entry(offset).or_default();
        *kept = attempt().max(*kept);
        let attempts = *kept;
        if attempts < u64::from(self.max_attempts.get()?.get()) {
            return None;
        }
        let Entry::Vacant(mark) = state.given_up.entry(offset) else {
            return None;
        };
        mark.insert(GivenUp::Unlettered);
        if self.dead_letter.get().is_some() {
            let rejection = Rejection {
                gave_up: true,
                acked: true,
                superseded: slot.generation < state.generation,
                committed: None,
            };
            state.rejected.insert((offset, slot.generation), rejection);
        }
        Some(Box::new(Spent {
            topic: state.topic.clone(),
            partition: state.partition,
            offset,
            attempts,
            error,
            dead_letter: self.dead_letter().map(Box::from),
            unsent: None,
            said: false,
        }))
    }

    #[allow(clippy::significant_drop_tightening)]
    fn settle_in_state<E>(
        &self,
        state: &mut PartitionState,
        slot: PartitionSlot,
        offset: i64,
        store: impl FnOnce(i64, StoreTarget<'_>) -> Result<(), E>,
    ) -> Result<(), E> {
        if state.generation != slot.generation {
            // The delivery was pulled before a reposition: its offset says nothing about the
            // position the subscription reads from now, so settling it must not move anything.
            return Ok(());
        }
        if !state.outstanding.remove(offset) {
            // A duplicate settle, or a leftover from before a replay reset.
            return Ok(());
        }
        if !state.retried.is_empty() {
            state.retried.retain(|retried| *retried != offset);
        }
        let Some(highest) = state.highest else {
            return Ok(());
        };
        let mut position = state
            .outstanding
            .lowest()
            .map_or(highest, |lowest| lowest - 1);
        if let Some(stop) = state.stop() {
            position = position.min(stop - 1);
        }
        if position < 0 || state.stored.is_some_and(|stored| position <= stored) {
            // Nothing committable yet (an unsettled delivery still bounds the position).
            return Ok(());
        }
        store(
            position,
            StoreTarget {
                topic: &state.topic,
                partition: state.partition,
                list: &mut state.store_list,
            },
        )?;
        state.stored = Some(position);
        // Read while the partitions are still locked, which is what makes the gate safe: a
        // waiter registers itself before it reads the position it is waiting for, and that read
        // takes this same lock. So either the flag is already set here and the waiter is woken,
        // or the waiter's own read comes after this store and finds it.
        if self.watched.load(Ordering::Acquire) {
            self.advanced.notify_waiters();
        }
        Ok(())
    }

    /// The stored (settled) position of a partition, when this tracker owns it and progress
    /// has been made. The next offset to consume - what a Kafka commit wants - is this + 1.
    pub(crate) fn stored_position(&self, topic: &Str, partition: i32) -> Option<i64> {
        let partitions = self
            .partitions
            .lock()
            .expect("commit tracker mutex poisoned");
        partitions
            .slots
            .get(&(topic.clone(), partition))
            .and_then(|index| partitions.states[*index].stored)
    }

    /// Every partition with settled progress.
    pub(crate) fn settled(&self) -> Vec<Settled> {
        let partitions = self
            .partitions
            .lock()
            .expect("commit tracker mutex poisoned");
        partitions
            .states
            .iter()
            .enumerate()
            .filter_map(|(index, state)| {
                state.stored.map(|stored| Settled {
                    slot: PartitionSlot::new(index, state.generation),
                    partition: (state.topic.clone(), state.partition),
                    next: stored + 1,
                })
            })
            .collect()
    }

    /// Whether a settled position is past the last one committed.
    pub(crate) fn has_uncommitted(&self) -> bool {
        self.partitions
            .lock()
            .expect("commit tracker mutex poisoned")
            .states
            .iter()
            .any(PartitionState::is_uncommitted)
    }

    /// Marks the subscription as closing, answering whether it leaves a settled position that no
    /// commit has covered: one still to commit, or one an aborted window has taken back and its
    /// replay has not brought to a commit.
    pub(crate) fn close_uncommitted(&self) -> bool {
        let mut partitions = self
            .partitions
            .lock()
            .expect("commit tracker mutex poisoned");
        partitions.closing = true;
        partitions
            .states
            .iter()
            .any(|state| state.is_uncommitted() || state.abandoned.is_some())
    }

    /// Whether a partition was taken back from a settled position that no commit has covered: by
    /// an aborted window, or, once the subscription closes, by a seek or a revoke.
    pub(crate) fn has_abandoned(&self) -> bool {
        self.partitions
            .lock()
            .expect("commit tracker mutex poisoned")
            .states
            .iter()
            .any(|state| state.abandoned.is_some())
    }

    /// A waiter for the next stored-position advance. Create it BEFORE checking the awaited
    /// condition, so an advance landing between the check and the await is not missed.
    pub(crate) fn advance_waiter(&self) -> Notified<'_> {
        self.watched.store(true, Ordering::Release);
        self.advanced.notified()
    }

    /// Drops every partition's store list, and with it the partitions librdkafka resolved on
    /// them: the client requires those released before it is destroyed.
    fn release_store_lists(&self) {
        let mut partitions = self
            .partitions
            .lock()
            .expect("commit tracker mutex poisoned");
        for state in &mut partitions.states {
            state.store_list = None;
        }
    }

    /// Resets the state of revoked partitions so a later re-assignment starts fresh.
    ///
    /// A revoke is a reposition like any other: the assignment the offsets belonged to is gone,
    /// which is exactly why a rebalance discards a seek - the subscription resumes from the
    /// committed offsets when the partition comes back.
    fn revoke(&self, revoked: &TopicPartitionList) {
        for element in revoked.elements() {
            self.reposition(&Str::from(element.topic()), element.partition());
        }
    }
}

/// Consumer context that resets the tracker when partitions are revoked in a rebalance, and that
/// carries a subscription's start position to the assignment it applies to.
pub(crate) struct TrackingContext {
    tracker: Arc<CommitTracker>,
    /// The subscription's name, so a rebalance that cannot honour its start position says which
    /// subscription it was.
    subscription: String,
    /// The position a `start_at(..)` named, waiting for partitions to apply it to: a group can
    /// open a subscription with none, so the position outlives the seek call that carried it.
    start: Mutex<Option<KafkaPosition>>,
    /// The subscription between `subscribe` returning and its stream starting.
    pub(crate) startup: Startup,
}

impl TrackingContext {
    pub(crate) fn new(
        tracker: Arc<CommitTracker>,
        subscription: impl Into<String>,
        startup: Startup,
    ) -> Self {
        Self {
            tracker,
            subscription: subscription.into(),
            start: Mutex::new(None),
            startup,
        }
    }

    /// The subscription's name.
    pub(crate) fn subscription(&self) -> &str {
        &self.subscription
    }

    /// Keeps `position` for the next assignment, as a seek on a consumer holding nothing does.
    pub(crate) fn hold_start(&self, position: KafkaPosition) {
        *self.start.lock().expect("start position mutex poisoned") = Some(position);
    }

    /// Takes the held start position, if any. It applies to one assignment, the first that holds
    /// partitions: a later rebalance discards a reposition like any other, and the group's
    /// committed offsets take over.
    fn take_start(&self) -> Option<KafkaPosition> {
        self.start
            .lock()
            .expect("start position mutex poisoned")
            .take()
    }

    /// Writes the held start position, if any, into the assignment the group just handed over.
    fn open_at_start(&self, consumer: &BaseConsumer<Self>, partitions: &mut TopicPartitionList) {
        // A group hands a member an empty assignment while others hold every partition, and an
        // empty increment under the cooperative protocol: the position waits past both.
        if partitions.count() == 0 {
            return;
        }
        let Some(position) = self.take_start() else {
            return;
        };
        if let Err(err) = seek::position_assignment(
            consumer,
            &self.tracker,
            partitions,
            &position,
            self.startup.repeat_deadlines().any,
        ) {
            // A callback can return nothing, so the failure travels to the subscriber instead:
            // reading from the group's committed position when the mount site named another one
            // is exactly what must not pass for a working subscription.
            self.tracker
                .attention
                .record_start_failure(KafkaError::InvalidOptions(format!(
                    "subscription {:?} could not be opened at its start position: {err}",
                    self.subscription,
                )));
        }
    }
}

impl ClientContext for TrackingContext {}

impl ConsumerContext for TrackingContext {
    /// Applies a rebalance the way librdkafka's default handling does, with steps of this
    /// crate's own: a revoke resets the tracker, an assignment carries the subscription's start
    /// position, and a subscription whose stream has not started yet gets a concrete start for
    /// every partition (see `startup`).
    ///
    /// A start position held for a subscription that opened with no partitions is written into
    /// the assignment before librdkafka takes it (see [`seek::position_assignment`]): seeking the
    /// new partitions instead would race the committed-offset fetch librdkafka starts with them.
    fn rebalance(
        &self,
        consumer: &BaseConsumer<Self>,
        err: RDKafkaRespErr,
        partitions: &mut TopicPartitionList,
    ) {
        // A subscription whose stream has not started yet is kept (see `startup`): its
        // partitions get a concrete start before librdkafka takes them.
        let mut kept = false;
        let assigning = match err {
            RDKafkaRespErr::RD_KAFKA_RESP_ERR__ASSIGN_PARTITIONS => {
                kept = self.startup.assigning(consumer, partitions);
                self.open_at_start(consumer, partitions);
                true
            }
            RDKafkaRespErr::RD_KAFKA_RESP_ERR__REVOKE_PARTITIONS => {
                self.startup.revoking(consumer, partitions);
                self.tracker.revoke(partitions);
                false
            }
            other => {
                warn!(
                    subscription = %self.subscription,
                    error = %RDKafkaErrorCode::from(other),
                    "the group reported a rebalance error; this member releases its assignment",
                );
                false
            }
        };
        let cooperative = matches!(
            consumer.rebalance_protocol(),
            RebalanceProtocol::Cooperative
        );
        let applied = match (assigning, cooperative) {
            (true, true) => consumer.incremental_assign(partitions),
            (true, false) => consumer.assign(partitions),
            (false, true) => consumer.incremental_unassign(partitions),
            (false, false) => consumer.unassign(),
        };
        if let Err(err) = &applied {
            warn!(
                subscription = %self.subscription,
                error = %err,
                "librdkafka did not apply the rebalance",
            );
        }
        if assigning {
            self.startup
                .assigned(consumer, partitions, applied.as_ref().copied(), kept);
        }
    }
}

/// The consumer a tracked subscription reads through.
///
/// It exists for the order of teardown: the tracker's store lists hold partitions librdkafka
/// resolved, the client has to see them released before it is destroyed, and the tracker lives
/// in the consumer's context, which the client drops only after destroying itself. Releasing
/// them here, ahead of the consumer, keeps that order whichever handle drops last.
pub(crate) struct TrackedConsumer(StreamConsumer<TrackingContext>);

impl TrackedConsumer {
    pub(crate) const fn new(consumer: StreamConsumer<TrackingContext>) -> Self {
        Self(consumer)
    }
}

impl Deref for TrackedConsumer {
    type Target = StreamConsumer<TrackingContext>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl Drop for TrackedConsumer {
    fn drop(&mut self) {
        self.0.context().tracker.release_store_lists();
    }
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;
    use std::future::Future as _;
    use std::pin::pin;
    use std::task::{Context, Waker};

    use super::*;

    /// The name a subscription would have minted, which is what the real path carries.
    fn topic() -> Str {
        Str::from_static("t")
    }

    /// Every settled position, by partition.
    fn stored_positions(tracker: &CommitTracker) -> Vec<((Str, i32), i64)> {
        tracker
            .settled()
            .into_iter()
            .map(|settled| (settled.partition, settled.next - 1))
            .collect()
    }

    /// Runs a settle in the partition's current slot and returns the position it stored.
    fn settle(tracker: &CommitTracker, offset: i64) -> Option<i64> {
        settle_in(tracker, offset, slot(tracker, "t", 0))
    }

    /// Runs a settle carrying `slot`, returning the position it stored, if any.
    fn settle_in(tracker: &CommitTracker, offset: i64, slot: PartitionSlot) -> Option<i64> {
        let mut stored = None;
        tracker
            .settle_with(slot, offset, |position, _target| {
                stored = Some(position);
                Ok::<(), Infallible>(())
            })
            .expect("infallible");
        stored
    }

    /// The current slot of a partition, without recording a delivery.
    fn slot(tracker: &CommitTracker, topic: &str, partition: i32) -> PartitionSlot {
        let mut partitions = tracker
            .partitions
            .lock()
            .expect("commit tracker mutex poisoned");
        let index = partitions.slot(&Str::from(topic), partition);
        PartitionSlot::new(index, partitions.states[index].generation)
    }

    fn collect(tracker: &CommitTracker, records: &[(i32, i64)]) -> Vec<(PartitionSlot, i64)> {
        records
            .iter()
            .map(|&(partition, offset)| (tracker.delivered(&topic(), partition, offset), offset))
            .collect()
    }

    fn ranges(parts: &[BatchPart]) -> Vec<(usize, i64, i64)> {
        parts
            .iter()
            .map(|part| (part.index, part.lowest, part.highest))
            .collect()
    }

    #[test]
    fn a_batch_holds_the_lowest_and_highest_offset_of_each_partition() {
        let tracker = CommitTracker::default();
        let records = collect(&tracker, &[(0, 0), (1, 7), (0, 1), (0, 2)]);
        let mut parts = Vec::new();
        assert!(!tracker.hands_batches());
        tracker.record_batch(&mut parts, records.into_iter());
        assert!(tracker.hands_batches());
        assert_eq!(ranges(&parts), [(0, 0, 2), (1, 7, 7)]);
    }

    /// A log that regressed replays the partition in the same read position: a delivery pulled
    /// before it can still be handed back.
    #[test]
    fn a_delivery_from_before_a_replay_is_still_current() {
        let tracker = CommitTracker::default();
        let before = tracker.delivered(&topic(), 0, 1);
        let replayed = tracker.delivered(&topic(), 0, 0);
        assert!(tracker.is_current(before));
        assert_eq!(before, replayed);
    }

    #[test]
    fn a_batch_is_stale_once_a_partition_of_it_is_read_again() {
        for gone in ["rewind", "seek"] {
            let tracker = CommitTracker::default();
            let records = collect(&tracker, &[(0, 0), (1, 0), (1, 1)]);
            let mut parts = Vec::new();
            tracker.record_batch(&mut parts, records.into_iter());
            assert_eq!(tracker.stale(&parts), None, "{gone}");
            match gone {
                "rewind" => drop(tracker.rewind(&topic(), 1).expect("rewound")),
                _ => tracker.reposition(&topic(), 1),
            }
            assert_eq!(tracker.stale(&parts), Some((topic(), 1)), "{gone}");
        }
    }

    #[test]
    fn a_batch_is_open_while_an_offset_of_it_is_unsettled_within_reach() {
        let tracker = CommitTracker::default();
        let records = collect(&tracker, &[(0, 0), (0, 1)]);
        let slot = records[0].0;
        let mut parts = Vec::new();
        tracker.record_batch(&mut parts, records.into_iter());
        assert!(tracker.open_within(&parts, |_| Some(0)));
        assert!(!tracker.open_within(&parts, |_| None), "not held");
        settle_in(&tracker, 0, slot);
        assert!(!tracker.open_within(&parts, |_| Some(0)), "settled");
        assert!(tracker.open_within(&parts, |_| Some(1)));
    }

    #[test]
    fn a_held_offset_bounds_the_position_until_a_reposition() {
        let tracker = CommitTracker::default();
        let first = tracker.delivered(&topic(), 0, 0);
        for offset in 1..4 {
            tracker.delivered(&topic(), 0, offset);
        }
        assert_eq!(tracker.hold(first.index(), 1, 1, None), Some(1));
        for offset in 0..4 {
            settle_in(&tracker, offset, first);
        }
        assert_eq!(tracker.stored_position(&topic(), 0), Some(0));
        assert_eq!(tracker.held(first.index(), 0), None);
        assert_eq!(tracker.held(first.index(), 3), Some(1));

        // The replay of an aborted window reads under the same hold.
        tracker.rewind(&topic(), 0).expect("rewound");
        assert_eq!(tracker.held(first.index(), 3), Some(1));

        tracker.reposition(&topic(), 0);
        assert_eq!(tracker.held(first.index(), 3), None);
    }

    #[test]
    fn a_settled_or_superseded_delivery_holds_nothing() {
        let tracker = CommitTracker::default();
        let first = tracker.delivered(&topic(), 0, 0);
        settle_in(&tracker, 0, first);
        assert_eq!(tracker.hold(first.index(), 0, 0, None), None);

        tracker.delivered(&topic(), 0, 1);
        let stale = first.generation + 1;
        assert_eq!(tracker.hold(first.index(), 1, 1, Some(stale)), None);
        assert!(!tracker.holds_back());
    }

    #[test]
    fn contiguous_acks_advance_the_position() {
        let tracker = CommitTracker::default();
        tracker.delivered(&topic(), 0, 5);
        tracker.delivered(&topic(), 0, 6);
        assert_eq!(settle(&tracker, 5), Some(5));
        assert_eq!(settle(&tracker, 6), Some(6));
    }

    #[test]
    fn offset_gaps_never_block_the_position() {
        // Offset 2 is a gap the consumer never receives (a transaction marker or a
        // compacted-away record): settling around it must still advance.
        let tracker = CommitTracker::default();
        tracker.delivered(&topic(), 0, 0);
        tracker.delivered(&topic(), 0, 1);
        tracker.delivered(&topic(), 0, 3);
        assert_eq!(settle(&tracker, 0), Some(0));
        assert_eq!(settle(&tracker, 1), Some(2));
        assert_eq!(settle(&tracker, 3), Some(3));
    }

    #[test]
    fn out_of_order_acks_stay_bounded_by_the_lowest_outstanding() {
        let tracker = CommitTracker::default();
        for offset in 3..=5 {
            tracker.delivered(&topic(), 0, offset);
        }
        assert_eq!(settle(&tracker, 4), Some(2));
        assert_eq!(settle(&tracker, 5), None);
        assert_eq!(settle(&tracker, 3), Some(5));
    }

    #[test]
    fn unsettled_delivery_blocks_the_position() {
        let tracker = CommitTracker::default();
        for offset in 0..3 {
            tracker.delivered(&topic(), 0, offset);
        }
        // Offset 0 is never settled (a nack(true) hole): nothing may be stored.
        assert_eq!(settle(&tracker, 1), None);
        assert_eq!(settle(&tracker, 2), None);
    }

    #[test]
    fn partitions_are_tracked_independently() {
        let tracker = CommitTracker::default();
        tracker.delivered(&topic(), 0, 10);
        let one = tracker.delivered(&topic(), 1, 20);
        assert_eq!(settle_in(&tracker, 20, one), Some(20));
        assert_eq!(settle(&tracker, 10), Some(10));
    }

    #[test]
    fn a_slot_settles_the_partition_it_was_resolved_for() {
        // Three partitions of two topics, delivered in an interleaved order so a slot that
        // pointed at the wrong one would advance a position that belongs to another partition.
        let other = Str::from_static("u");
        let tracker = CommitTracker::default();
        let a = tracker.delivered(&topic(), 0, 100);
        let b = tracker.delivered(&topic(), 1, 200);
        let c = tracker.delivered(&other, 0, 300);

        assert_eq!(settle_in(&tracker, 200, b), Some(200));
        assert_eq!(tracker.stored_position(&topic(), 1), Some(200));
        assert_eq!(tracker.stored_position(&topic(), 0), None);
        assert_eq!(tracker.stored_position(&other, 0), None);

        assert_eq!(settle_in(&tracker, 300, c), Some(300));
        assert_eq!(settle_in(&tracker, 100, a), Some(100));
        let mut stored = stored_positions(&tracker);
        stored.sort();
        assert_eq!(
            stored,
            vec![((topic(), 0), 100), ((topic(), 1), 200), ((other, 0), 300),],
        );
    }

    #[test]
    fn a_partition_keeps_its_slot_across_repositions() {
        // A revoke and a re-assignment of the same partition must not open a second slot: the
        // position the new generation stores has to be the one the pipeline reads back.
        let tracker = CommitTracker::default();
        let before = tracker.delivered(&topic(), 0, 5);
        tracker.reposition(&topic(), 0);
        let after = tracker.delivered(&topic(), 0, 9);
        assert_eq!(
            before.index, after.index,
            "the same partition keeps one slot across a reposition",
        );
        assert_eq!(settle_in(&tracker, 9, after), Some(9));
        assert_eq!(stored_positions(&tracker), vec![((topic(), 0), 9)]);
    }

    #[test]
    fn a_reposition_drops_the_settles_of_deliveries_pulled_before_it() {
        let tracker = CommitTracker::default();
        let before = tracker.delivered(&topic(), 0, 10);
        // The seek target is offset 4: nothing at or past 10 may be committed any more.
        tracker.reposition(&topic(), 0);
        assert_eq!(
            settle_in(&tracker, 10, before),
            None,
            "a delivery pulled before the seek must not advance the position",
        );

        // The replayed deliveries carry the new generation and store normally.
        let after = tracker.delivered(&topic(), 0, 4);
        assert_ne!(after, before, "a reposition must start a new generation");
        assert_eq!(settle_in(&tracker, 4, after), Some(4));
    }

    #[test]
    fn a_reposition_clears_the_stored_watermark() {
        let tracker = CommitTracker::default();
        tracker.delivered(&topic(), 0, 7);
        assert_eq!(settle(&tracker, 7), Some(7));
        tracker.reposition(&topic(), 0);
        assert_eq!(
            tracker.stored_position(&topic(), 0),
            None,
            "the watermark of the replaced read position must not survive the seek",
        );

        // A commit may only resume from what the new position actually delivered.
        let generation = tracker.delivered(&topic(), 0, 2);
        assert_eq!(settle_in(&tracker, 2, generation), Some(2));
    }

    #[test]
    fn the_reposition_flag_is_taken_once() {
        let tracker = CommitTracker::default();
        assert_eq!(tracker.take_repositioned(), Vec::new());
        tracker.reposition(&topic(), 0);
        let moved = tracker.read_position(slot(&tracker, "t", 0));
        assert_eq!(tracker.take_repositioned(), [moved]);
        assert_eq!(
            tracker.take_repositioned(),
            Vec::new(),
            "each reposition is reported to the pipeline exactly once",
        );
    }

    /// Answers the call to rewind as the stream does, returning where each partition went.
    fn seek_back(tracker: &CommitTracker) -> Vec<i64> {
        assert!(tracker.attention.take_rewind(), "the stream is called");
        let rewinds = tracker.rewinds();
        for rewind in &rewinds {
            tracker.rewound(rewind);
        }
        rewinds.iter().map(|rewind| rewind.offset).collect()
    }

    #[test]
    fn a_rewind_goes_back_to_the_first_delivery_then_to_the_last_commit() {
        let tracker = CommitTracker::default();
        for offset in 4..7 {
            tracker.delivered(&topic(), 0, offset);
        }
        settle(&tracker, 5);
        tracker.rewind(&topic(), 0).expect("the partition rewinds");
        assert_eq!(
            seek_back(&tracker),
            [4],
            "4 was delivered and never settled"
        );

        tracker.delivered(&topic(), 0, 4);
        tracker.delivered(&topic(), 0, 5);
        settle(&tracker, 4);
        for settled in tracker.settled() {
            tracker.committed(&settled);
        }
        tracker.rewind(&topic(), 0).expect("the partition rewinds");
        assert_eq!(seek_back(&tracker), [5], "4 is committed, 5 is not");
    }

    #[test]
    fn a_record_pulled_ahead_of_the_seek_back_settles_into_nothing() {
        let tracker = CommitTracker::default();
        tracker.delivered(&topic(), 0, 4);
        let replay = tracker.rewind(&topic(), 0).expect("the partition rewinds");
        assert!(tracker.attention.take_rewind());

        // The stream was already past the check when the window aborted.
        let early = tracker.delivered(&topic(), 0, 5);
        assert!(tracker.read_position(early).generation() < replay.generation());
        assert_eq!(settle_in(&tracker, 5, early), None);
        assert_eq!(tracker.stored_position(&topic(), 0), None);
        assert_eq!(seek_back(&tracker), [4], "the stream is called again");

        let replayed = tracker.delivered(&topic(), 0, 4);
        assert_eq!(tracker.read_position(replayed), replay);
        assert_eq!(settle_in(&tracker, 4, replayed), Some(4));
    }

    #[test]
    fn a_position_taken_back_is_abandoned_until_a_commit_covers_it() {
        let tracker = CommitTracker::default();
        let pulled = tracker.delivered(&topic(), 0, 4);
        settle_in(&tracker, 4, pulled);
        assert!(tracker.close_uncommitted());
        assert!(!tracker.has_abandoned(), "still there to commit");
        let taken = tracker.settled();
        tracker.reposition(&topic(), 0);
        assert!(!tracker.has_uncommitted() && tracker.has_abandoned());

        // The commit was under way when the partition moved.
        tracker.committed(&taken[0]);
        assert!(!tracker.has_abandoned());

        let pulled = tracker.delivered(&topic(), 0, 5);
        settle_in(&tracker, 5, pulled);
        tracker.committed(&tracker.settled()[0]);
        tracker.reposition(&topic(), 0);
        assert!(!tracker.has_abandoned(), "all of it was committed");
    }

    /// The replay of an aborted window may be cut short by the close; where a live subscription
    /// seeks or loses the partition, somebody reads on from the new position.
    #[test]
    fn a_rewound_position_stays_abandoned_until_its_replay_commits_or_the_partition_moves() {
        let abandoned = || {
            let tracker = CommitTracker::default();
            let pulled = tracker.delivered(&topic(), 0, 4);
            settle_in(&tracker, 4, pulled);
            tracker.rewind(&topic(), 0).expect("delivered");
            assert!(tracker.has_abandoned());
            tracker
        };
        assert!(abandoned().close_uncommitted());

        let replayed = abandoned();
        seek_back(&replayed);
        let pulled = replayed.delivered(&topic(), 0, 4);
        settle_in(&replayed, 4, pulled);
        replayed.committed(&replayed.settled()[0]);
        assert!(!replayed.close_uncommitted());

        let moved = abandoned();
        moved.reposition(&topic(), 0);
        assert!(!moved.close_uncommitted());
    }

    #[test]
    fn a_partition_moved_from_outside_is_not_rewound() {
        let tracker = CommitTracker::default();
        assert_eq!(tracker.rewind(&topic(), 0), None, "nothing was delivered");
        tracker.delivered(&topic(), 0, 4);
        tracker.reposition(&topic(), 0);
        tracker.delivered(&topic(), 0, 1);
        assert_eq!(tracker.rewind(&topic(), 0), None, "the seek stands");

        tracker.take_repositioned();
        tracker.rewind(&topic(), 0).expect("the partition rewinds");
        tracker.reposition(&topic(), 0);
        assert_eq!(
            seek_back(&tracker),
            Vec::<i64>::new(),
            "a later seek replaces the rewind"
        );
    }

    #[test]
    fn a_retried_offset_is_awaited_until_it_settles() {
        let tracker = CommitTracker::default();
        let slot = tracker.delivered(&topic(), 0, 4);
        tracker.delivered(&topic(), 0, 5);
        tracker.retried(slot, 4);
        assert!(tracker.awaits_retry(&topic(), 0, 5));
        assert!(!tracker.awaits_retry(&topic(), 0, 3));
        settle(&tracker, 4);
        assert!(!tracker.awaits_retry(&topic(), 0, 5));
    }

    #[test]
    fn a_read_position_survives_its_text() {
        let tracker = CommitTracker::default();
        let read = tracker.read_position(tracker.delivered(&topic(), 0, 4));
        assert_eq!(read.to_string().parse(), Ok(read));
        for bad in ["", "1", "1.2", "x.2.3", "1.x.3", "1.2.x"] {
            assert_eq!(bad.parse::<ReadPosition>(), Err(ParseReadPositionError));
        }
    }

    #[test]
    fn replay_resets_the_partition_state() {
        let tracker = CommitTracker::default();
        tracker.delivered(&topic(), 0, 10);
        assert_eq!(settle(&tracker, 10), Some(10));
        // A replay from an earlier offset (seek / re-assignment) starts the state over, and
        // the monotonic guard resets with it: the replayed offsets store again.
        tracker.delivered(&topic(), 0, 4);
        assert_eq!(settle(&tracker, 4), Some(4));
    }

    #[test]
    fn a_waiter_registered_before_a_settle_is_woken_by_it() {
        // The EOS committer registers its waiter and only then reads the position it is waiting
        // for. A settle that advances the position while that waiter is registered has to wake
        // it; nothing else ends the window before the transaction deadline.
        let tracker = CommitTracker::default();
        let slot = tracker.delivered(&topic(), 0, 0);
        let mut waiter = pin!(tracker.advance_waiter());
        let mut cx = Context::from_waker(Waker::noop());
        assert!(
            waiter.as_mut().poll(&mut cx).is_pending(),
            "nothing has advanced yet",
        );

        assert_eq!(settle_in(&tracker, 0, slot), Some(0));
        assert!(
            waiter.as_mut().poll(&mut cx).is_ready(),
            "a settle that advanced the stored position has to wake a registered waiter",
        );
    }

    #[test]
    fn a_burst_of_open_offsets_collapses_and_reopens() {
        // Out-of-order settling opens several offsets, the set closes back down to one, and a
        // later delivery has to reopen it: the position stays bounded by the lowest open offset
        // through all three shapes.
        let tracker = CommitTracker::default();
        for offset in 0..=2 {
            tracker.delivered(&topic(), 0, offset);
        }
        assert_eq!(settle(&tracker, 1), None, "offset 0 is still open");
        assert_eq!(settle(&tracker, 1), None, "and 1 settles only once");
        assert_eq!(settle(&tracker, 2), None);
        assert_eq!(settle(&tracker, 0), Some(2), "the whole prefix is settled");

        tracker.delivered(&topic(), 0, 3);
        tracker.delivered(&topic(), 0, 4);
        assert_eq!(settle(&tracker, 4), None, "offset 3 is open again");
        assert_eq!(settle(&tracker, 3), Some(4));
    }

    #[test]
    fn holes_settled_in_any_order_keep_the_lowest_open_offset_as_the_bound() {
        // Offsets 0..8 with a gap at 4, settled from the middle out: every settle but the one
        // that closes the prefix leaves an open offset below it, and the position may only
        // move up to just below the lowest one still open.
        let tracker = CommitTracker::default();
        for offset in [0, 1, 2, 3, 5, 6, 7, 8] {
            tracker.delivered(&topic(), 0, offset);
        }
        assert_eq!(settle(&tracker, 5), None, "0 is still open");
        assert_eq!(settle(&tracker, 2), None);
        assert_eq!(settle(&tracker, 8), None);
        assert_eq!(settle(&tracker, 0), Some(0), "1 bounds the position now");
        assert_eq!(settle(&tracker, 3), None, "1 is still open");
        assert_eq!(settle(&tracker, 1), Some(5), "6 is the lowest open offset");
        assert_eq!(settle(&tracker, 7), None, "6 is still open");
        assert_eq!(
            settle(&tracker, 7),
            None,
            "a duplicate in the middle moves nothing"
        );
        assert_eq!(
            settle(&tracker, 6),
            Some(8),
            "the whole partition is settled"
        );
    }

    #[test]
    fn the_open_offsets_keep_their_storage_across_settles_and_repositions() {
        // A settle allocating once per burst instead of once per delivery is the point of the
        // ring: its capacity survives the burst draining and the partition being repositioned.
        let tracker = CommitTracker::default();
        for offset in 0..64 {
            tracker.delivered(&topic(), 0, offset);
        }
        let capacity = |tracker: &CommitTracker| {
            let partitions = tracker.partitions.lock().expect("not poisoned");
            partitions.states[0].outstanding.0.capacity()
        };
        let grown = capacity(&tracker);
        for offset in (0..64).rev() {
            settle(&tracker, offset);
        }
        assert_eq!(
            capacity(&tracker),
            grown,
            "the drained burst keeps its storage"
        );
        tracker.reposition(&topic(), 0);
        assert_eq!(capacity(&tracker), grown, "a reposition keeps it too");
        for offset in 100..164 {
            tracker.delivered(&topic(), 0, offset);
        }
        assert_eq!(
            capacity(&tracker),
            grown,
            "the next burst fits without growing"
        );
        tracker.delivered(&topic(), 0, 50);
        assert_eq!(
            capacity(&tracker),
            grown,
            "and so does a replay from an earlier offset"
        );
    }

    /// Runs a settle carrying the partition's current slot and returns what its target's list
    /// names: the topic, the partition and the offset librdkafka would resume at.
    fn store_through_list(tracker: &CommitTracker, offset: i64) -> Option<(String, i32, Offset)> {
        let mut named = None;
        tracker
            .settle_with(slot(tracker, "t", 0), offset, |position, mut target| {
                let list = target.list(position)?;
                let element = &list.elements()[0];
                named = Some((
                    element.topic().to_owned(),
                    element.partition(),
                    element.offset(),
                ));
                Ok::<(), RdKafkaError>(())
            })
            .expect("a valid offset");
        named
    }

    fn has_store_list(tracker: &CommitTracker) -> bool {
        let partitions = tracker.partitions.lock().expect("not poisoned");
        partitions.states[0].store_list.is_some()
    }

    #[test]
    fn the_store_list_names_the_next_offset_and_is_rebuilt_after_a_reposition() {
        let tracker = CommitTracker::default();
        for offset in 0..3 {
            tracker.delivered(&topic(), 0, offset);
        }
        assert_eq!(store_through_list(&tracker, 1), None);
        assert_eq!(
            store_through_list(&tracker, 0),
            Some(("t".to_owned(), 0, Offset::Offset(2))),
            "position 1 is stored as the offset to resume at",
        );
        assert_eq!(
            store_through_list(&tracker, 2),
            Some(("t".to_owned(), 0, Offset::Offset(3))),
            "the reused list carries the new position",
        );

        // A reposition drops the list, with the partition librdkafka resolved on it.
        tracker.reposition(&topic(), 0);
        assert!(!has_store_list(&tracker));
        tracker.delivered(&topic(), 0, 10);
        assert_eq!(
            store_through_list(&tracker, 10),
            Some(("t".to_owned(), 0, Offset::Offset(11))),
        );
        assert!(has_store_list(&tracker));

        // And so does the teardown ahead of the consumer.
        tracker.release_store_lists();
        assert!(!has_store_list(&tracker));
    }

    #[test]
    fn duplicate_settles_are_ignored() {
        let tracker = CommitTracker::default();
        tracker.delivered(&topic(), 0, 0);
        tracker.delivered(&topic(), 0, 1);
        assert_eq!(settle(&tracker, 0), Some(0));
        assert_eq!(settle(&tracker, 0), None);
        assert_eq!(settle(&tracker, 1), Some(1));
    }

    #[test]
    fn store_failure_is_retried_by_the_next_settle() {
        let tracker = CommitTracker::default();
        tracker.delivered(&topic(), 0, 0);
        tracker.delivered(&topic(), 0, 1);
        let failed: Result<(), &str> =
            tracker.settle_with(slot(&tracker, "t", 0), 0, |_, _| Err("store failed"));
        assert!(failed.is_err());
        // The failed settle consumed offset 0; the next settle advances past both.
        assert_eq!(settle(&tracker, 1), Some(1));
    }

    #[test]
    fn a_hold_wins_over_reading_again() {
        let tracker = CommitTracker::default();
        for offset in 0..3 {
            tracker.delivered(&topic(), 0, offset);
        }
        assert!(tracker.lose(0, 2, 2, None));
        assert_eq!(tracker.hold(0, 1, 1, None), Some(1));
        assert!(tracker.lost_partitions().is_empty(), "the hold covers it");
        assert!(!tracker.lose(0, 2, 2, None), "behind the held offset");
        assert!(tracker.lose(0, 0, 0, None), "ahead of it");
    }

    /// The retry count the next delivery of `offset` is read with.
    fn kept(tracker: &CommitTracker, offset: i64) -> Option<u64> {
        tracker.delivered_retried(&topic(), 0, offset).1
    }

    #[test]
    fn a_retry_count_is_the_highest_one_told() {
        let tracker = CommitTracker::default();
        let slot = tracker.delivered(&topic(), 0, 0);
        assert_eq!(tracker.count_retry(slot, 0, 2), Some(2));
        assert_eq!(tracker.count_retry(slot, 0, 1), Some(2), "never lower");
        assert_eq!(tracker.count_retry(slot, 0, 3), Some(3));
        assert_eq!(kept(&tracker, 0), Some(3), "and it outlives the replay");
    }

    #[test]
    fn a_retry_count_goes_with_the_committed_offset() {
        let tracker = CommitTracker::default();
        let first = tracker.delivered(&topic(), 0, 0);
        let second = tracker.delivered(&topic(), 0, 1);
        tracker.count_retry(first, 0, 1);
        tracker.count_retry(second, 1, 1);
        settle_in(&tracker, 0, first);
        for settled in tracker.settled() {
            tracker.committed(&settled);
        }
        assert_eq!(kept(&tracker, 1), Some(1), "at the position: still owed");
        assert_eq!(kept(&tracker, 0), None, "committed");
    }

    #[test]
    fn a_seek_starts_the_retry_counts_over() {
        let tracker = CommitTracker::default();
        let before = tracker.delivered(&topic(), 0, 0);
        tracker.count_retry(before, 0, 2);
        tracker.reposition(&topic(), 0);
        assert_eq!(kept(&tracker, 0), None);
        assert_eq!(
            tracker.count_retry(before, 0, 3),
            None,
            "a delivery pulled before the seek counts nothing",
        );
        assert_eq!(kept(&tracker, 0), None);
    }

    #[test]
    fn a_revoke_starts_the_retry_counts_over() {
        let tracker = CommitTracker::default();
        let before = tracker.delivered(&topic(), 0, 0);
        tracker.count_retry(before, 0, 2);
        let mut revoked = TopicPartitionList::new();
        revoked.add_partition("t", 0);
        tracker.revoke(&revoked);
        assert_eq!(kept(&tracker, 0), None);
        assert_eq!(tracker.count_retry(before, 0, 3), None);
    }

    /// A replay is the same read position: the delivery pulled before it still counts.
    #[test]
    fn a_delivery_from_before_a_replay_counts() {
        let tracker = CommitTracker::default();
        let before = tracker.delivered(&topic(), 0, 0);
        tracker.delivered(&topic(), 0, 1);
        tracker.delivered(&topic(), 0, 0);
        assert_eq!(tracker.count_retry(before, 0, 1), Some(1));
    }

    #[test]
    fn a_superseded_refusal_counts_no_retry() {
        let tracker = CommitTracker::default();
        let slot = tracker.delivered(&topic(), 0, 0);
        tracker.note_refused(0, 0, 0, 0, Refused::Superseded);
        assert_eq!(tracker.count_retry(slot, 0, 1), None);
        assert_eq!(kept(&tracker, 0), None);
    }

    #[test]
    fn a_superseded_refusal_leaves_the_kept_count() {
        let tracker = CommitTracker::default();
        let slot = tracker.delivered(&topic(), 0, 0);
        tracker.count_retry(slot, 0, 1);
        tracker.note_refused(0, 0, 0, 0, Refused::Superseded);
        assert_eq!(tracker.count_retry(slot, 0, 2), Some(1));
    }

    #[test]
    fn an_own_failure_outweighs_a_superseded_refusal() {
        for causes in [
            [Refused::Own, Refused::Superseded],
            [Refused::Superseded, Refused::Own],
        ] {
            let tracker = CommitTracker::default();
            let slot = tracker.delivered(&topic(), 0, 0);
            for cause in causes {
                tracker.note_refused(0, 0, 0, 0, cause);
            }
            assert_eq!(tracker.count_retry(slot, 0, 1), Some(1), "{causes:?}");
        }
    }

    /// The note is of one read of the record, and a batch's covers each of its offsets.
    #[test]
    fn a_refusal_is_of_its_own_generation_and_offsets() {
        let tracker = CommitTracker::default();
        let slot = tracker.delivered(&topic(), 0, 0);
        tracker.note_refused(0, 1, 0, 0, Refused::Superseded);
        tracker.note_refused(0, 0, 1, 2, Refused::Superseded);
        assert_eq!(tracker.count_retry(slot, 0, 1), Some(1));
        assert_eq!(tracker.count_retry(slot, 1, 1), None);
        assert_eq!(tracker.count_retry(slot, 2, 1), None);
    }

    fn noted(tracker: &CommitTracker) -> usize {
        let partitions = tracker.partitions.lock().expect("not poisoned");
        partitions.states[0].refused.len()
    }

    #[test]
    fn a_refusal_goes_with_the_committed_offset() {
        let tracker = CommitTracker::default();
        let first = tracker.delivered(&topic(), 0, 0);
        tracker.delivered(&topic(), 0, 1);
        tracker.note_refused(0, 0, 0, 0, Refused::Own);
        tracker.note_refused(0, 0, 0, 1, Refused::Superseded);
        settle_in(&tracker, 0, first);
        for settled in tracker.settled() {
            tracker.committed(&settled);
        }
        assert_eq!(
            noted(&tracker),
            1,
            "the one reaching past the position stays"
        );
    }

    /// Every aborted window reads the record again in a new generation.
    #[test]
    fn a_retry_takes_its_offset_out_of_the_notes() {
        let tracker = CommitTracker::default();
        for round in 0..16 {
            let slot = tracker.delivered(&topic(), 0, 0);
            tracker.note_refused(0, slot.generation, 0, 0, Refused::Superseded);
            tracker.note_refused(0, slot.generation, 0, 0, Refused::Own);
            assert_eq!(tracker.count_retry(slot, 0, round), Some(round));
            assert_eq!(noted(&tracker), 0, "round {round}");
            tracker.rewind(&topic(), 0);
        }
    }

    /// The records of a batch are settled one by one, in any order, and each finds the note.
    #[test]
    fn a_batch_note_is_shortened_and_split_as_its_records_retry() {
        for order in [[0, 1, 2], [2, 1, 0], [1, 0, 2], [1, 2, 0]] {
            let tracker = CommitTracker::default();
            for round in 0..16 {
                let slot = tracker.delivered(&topic(), 0, 0);
                tracker.delivered(&topic(), 0, 1);
                tracker.delivered(&topic(), 0, 2);
                tracker.note_refused(0, slot.generation, 0, 2, Refused::Superseded);
                for offset in order {
                    assert_eq!(
                        tracker.count_retry(slot, offset, 1),
                        None,
                        "offset {offset} of {order:?}, round {round}"
                    );
                }
                assert_eq!(noted(&tracker), 0, "{order:?}, round {round}");
                tracker.rewind(&topic(), 0);
            }
        }
    }

    #[test]
    fn a_seek_or_a_revoke_forgets_the_refusals() {
        let tracker = CommitTracker::default();
        tracker.delivered(&topic(), 0, 0);
        tracker.note_refused(0, 0, 0, 0, Refused::Superseded);
        tracker.reposition(&topic(), 0);
        assert_eq!(noted(&tracker), 0);
        tracker.note_refused(0, 1, 0, 0, Refused::Superseded);
        let mut revoked = TopicPartitionList::new();
        revoked.add_partition("t", 0);
        tracker.revoke(&revoked);
        assert_eq!(noted(&tracker), 0);
    }

    /// Drops a delivery of `offset`, pulled under `slot`, after a publish of it failed on its
    /// own.
    fn dropped_after_own(tracker: &CommitTracker, slot: PartitionSlot, offset: i64) {
        tracker.note_refused(0, slot.generation, offset, offset, Refused::Own);
        tracker.give_up(slot, offset);
    }

    /// The open window aborts, the partition is moved back, and `offset` is delivered again.
    fn replayed(tracker: &CommitTracker, offset: i64) -> bool {
        tracker
            .rewind(&topic(), 0)
            .expect("a partition to take back");
        for rewind in tracker.rewinds() {
            tracker.rewound(&rewind);
        }
        tracker.delivered_retried(&topic(), 0, offset).2
    }

    #[test]
    fn a_record_given_up_is_passed_over_by_every_later_replay() {
        // How many aborts have gone by when the delivery is dropped.
        for late in 0..=2 {
            let tracker = CommitTracker::default();
            let slot = tracker.delivered(&topic(), 0, 0);
            for _ in 0..late {
                assert!(!replayed(&tracker, 0), "{late} aborts before the drop");
            }
            dropped_after_own(&tracker, slot, 0);
            for abort in 1..=3 {
                assert!(replayed(&tracker, 0), "abort {abort}, after {late}");
            }
        }
    }

    #[test]
    fn a_drop_with_no_failure_of_its_own_gives_nothing_up() {
        let tracker = CommitTracker::default();
        let slot = tracker.delivered(&topic(), 0, 0);
        tracker.give_up(slot, 0);
        tracker.note_refused(0, 0, 0, 0, Refused::Superseded);
        tracker.give_up(slot, 0);
        assert!(!replayed(&tracker, 0));
    }

    #[test]
    fn a_commit_past_a_record_given_up_forgets_it() {
        let tracker = CommitTracker::default();
        let slot = tracker.delivered(&topic(), 0, 0);
        dropped_after_own(&tracker, slot, 0);
        assert!(tracker.given_up(slot, 0));
        settle_in(&tracker, 0, slot);
        for settled in tracker.settled() {
            tracker.committed(&settled);
        }
        assert!(!tracker.given_up(slot, 0));
    }

    #[test]
    fn a_seek_or_a_revoke_takes_a_given_up_record_back() {
        let mut revoked = TopicPartitionList::new();
        revoked.add_partition("t", 0);
        for seek in [true, false] {
            let tracker = CommitTracker::default();
            let reposition = || {
                if seek {
                    tracker.reposition(&topic(), 0);
                } else {
                    tracker.revoke(&revoked);
                }
            };
            let slot = tracker.delivered(&topic(), 0, 0);
            dropped_after_own(&tracker, slot, 0);
            reposition();
            assert!(!tracker.given_up(slot, 0), "seek: {seek}");
            // A delivery pulled before it says nothing about the position read since.
            dropped_after_own(&tracker, slot, 0);
            assert!(!tracker.delivered_retried(&topic(), 0, 0).2, "seek: {seek}");
        }
    }

    /// A delivery of offset 0 of a subscription with a dead letter.
    fn declared() -> (CommitTracker, PartitionSlot) {
        let tracker = CommitTracker::default();
        tracker.declare_dead_letter("dead", &Turns::default());
        let slot = tracker.delivered(&topic(), 0, 0);
        (tracker, slot)
    }

    /// Settles `offset` and commits past it.
    fn commit(tracker: &CommitTracker, offset: i64, slot: PartitionSlot) {
        settle_in(tracker, offset, slot);
        for settled in tracker.settled() {
            tracker.committed(&settled);
        }
    }

    #[test]
    fn only_a_rejected_delivery_has_a_letter() {
        let (tracker, slot) = declared();
        assert_eq!(tracker.claim_letter(slot, 0), Letter::NotOurs);
        tracker.give_up(slot, 0);
        assert_eq!(tracker.claim_letter(slot, 0), Letter::Send);
        assert_eq!(tracker.claim_letter(slot, 0), Letter::NotOurs);
    }

    /// Every rejection is noted, a dead letter declared or not, and two commits forget it: the
    /// record is then below the committed offset, and settled all the same.
    #[test]
    fn a_rejection_stays_settled_after_the_commits_that_forget_it() {
        let tracker = CommitTracker::default();
        let first = tracker.delivered(&topic(), 0, 0);
        let second = tracker.delivered(&topic(), 0, 1);
        let third = tracker.delivered(&topic(), 0, 2);
        assert!(!tracker.is_settled(first, 0), "still at work");
        tracker.give_up(first, 0);
        assert!(tracker.is_settled(first, 0), "rejected, not committed yet");
        commit(&tracker, 0, first);
        commit(&tracker, 1, second);
        let noted = tracker.partitions.lock().expect("not poisoned").states[0]
            .rejected
            .len();
        assert_eq!(noted, 0, "the note is gone");
        assert!(tracker.is_settled(first, 0), "below the committed offset");
        assert!(!tracker.is_settled(third, 2), "still at work");
        tracker.reposition(&topic(), 0);
        assert!(tracker.is_settled(third, 2), "moved away from");
    }

    #[test]
    fn only_the_first_rejected_delivery_asked_of_is_a_first_bypass() {
        let (tracker, slot) = declared();
        assert!(!tracker.first_bypass(slot, 0), "nothing was rejected");
        tracker.give_up(slot, 0);
        assert!(tracker.first_bypass(slot, 0));
        assert!(!tracker.first_bypass(slot, 0), "warned already");
        assert_eq!(tracker.claim_letter(slot, 0), Letter::Send);
    }

    #[test]
    fn a_letter_takes_its_record_over_every_later_abort() {
        let (tracker, slot) = declared();
        tracker.give_up(slot, 0);
        assert_eq!(tracker.claim_letter(slot, 0), Letter::Send);
        for abort in 0..3 {
            assert!(replayed(&tracker, 0), "abort {abort}");
        }
    }

    #[test]
    fn a_seek_or_a_revoke_between_the_rejection_and_the_letter_refuses_it() {
        let mut revoked = TopicPartitionList::new();
        revoked.add_partition("t", 0);
        for (seek, own) in [(true, false), (false, false), (true, true), (false, true)] {
            let (tracker, slot) = declared();
            if own {
                dropped_after_own(&tracker, slot, 0);
            } else {
                tracker.give_up(slot, 0);
            }
            if seek {
                tracker.reposition(&topic(), 0);
            } else {
                tracker.revoke(&revoked);
            }
            assert_eq!(
                tracker.claim_letter(slot, 0),
                Letter::Repositioned,
                "seek: {seek}, own: {own}"
            );
            assert!(!tracker.delivered_retried(&topic(), 0, 0).2);
        }
    }

    #[test]
    fn an_abort_leaves_the_letter_to_the_replay_unless_the_delivery_failed_itself() {
        // Whether the abort goes by before the rejection, or between it and the letter.
        for before in [true, false] {
            for own in [false, true] {
                let (tracker, slot) = declared();
                if before {
                    replayed(&tracker, 0);
                }
                if own {
                    dropped_after_own(&tracker, slot, 0);
                } else {
                    tracker.give_up(slot, 0);
                }
                if !before {
                    replayed(&tracker, 0);
                }
                let expected = if own {
                    Letter::Send
                } else {
                    Letter::Superseded
                };
                assert_eq!(
                    tracker.claim_letter(slot, 0),
                    expected,
                    "before: {before}, own: {own}"
                );
            }
        }
    }

    #[test]
    fn a_letter_whose_offset_is_committed_first_leaves() {
        for abort in [false, true] {
            let (tracker, slot) = declared();
            tracker.give_up(slot, 0);
            commit(&tracker, 0, slot);
            if abort {
                tracker.rewind(&topic(), 0);
            }
            assert_eq!(
                tracker.claim_letter(slot, 0),
                Letter::Send,
                "abort: {abort}"
            );
        }
    }

    #[test]
    fn a_seek_or_a_revoke_after_the_commit_leaves_the_letter_to_go() {
        let mut revoked = TopicPartitionList::new();
        revoked.add_partition("t", 0);
        // Nobody reads a committed record again, whatever moves the partition afterwards.
        for (seek, abort) in [(true, false), (false, false), (true, true), (false, true)] {
            let (tracker, slot) = declared();
            tracker.give_up(slot, 0);
            commit(&tracker, 0, slot);
            if abort {
                tracker.rewind(&topic(), 0);
            }
            if seek {
                tracker.reposition(&topic(), 0);
            } else {
                tracker.revoke(&revoked);
            }
            assert_eq!(
                tracker.claim_letter(slot, 0),
                Letter::Send,
                "seek: {seek}, abort: {abort}"
            );
        }
    }

    #[test]
    fn a_revoke_of_a_settled_record_not_yet_committed_refuses_its_letter() {
        let (tracker, slot) = declared();
        tracker.give_up(slot, 0);
        settle_in(&tracker, 0, slot);
        tracker.reposition(&topic(), 0);
        assert_eq!(tracker.claim_letter(slot, 0), Letter::Repositioned);
    }

    #[test]
    fn a_commit_does_not_bring_a_second_letter_for_a_record() {
        let (tracker, slot) = declared();
        replayed(&tracker, 0);
        let again = self::slot(&tracker, "t", 0);
        dropped_after_own(&tracker, slot, 0);
        assert_eq!(tracker.claim_letter(slot, 0), Letter::Send);
        // The replay was at work already: it is rejected and committed before its letter asks.
        tracker.give_up(again, 0);
        commit(&tracker, 0, again);
        assert_eq!(tracker.claim_letter(again, 0), Letter::Duplicate);
    }

    #[test]
    fn a_second_commit_forgets_a_rejection_with_no_letter() {
        let (tracker, slot) = declared();
        let next = tracker.delivered(&topic(), 0, 1);
        tracker.give_up(slot, 0);
        commit(&tracker, 0, slot);
        commit(&tracker, 1, next);
        assert_eq!(tracker.claim_letter(slot, 0), Letter::NotOurs);
    }

    #[test]
    fn a_second_delivery_of_a_record_sends_no_second_letter() {
        let (tracker, slot) = declared();
        replayed(&tracker, 0);
        let again = self::slot(&tracker, "t", 0);
        dropped_after_own(&tracker, slot, 0);
        assert_eq!(tracker.claim_letter(slot, 0), Letter::Send);
        // The replay was at work already, and fails as the first delivery did.
        dropped_after_own(&tracker, again, 0);
        assert_eq!(tracker.claim_letter(again, 0), Letter::Duplicate);
        assert!(replayed(&tracker, 0), "the mark keeps no last abort");
    }

    #[test]
    fn a_delivery_rejected_behind_its_replay_has_no_letter_once_the_replay_commits() {
        let (tracker, slot) = declared();
        replayed(&tracker, 0);
        tracker.give_up(slot, 0);
        let again = self::slot(&tracker, "t", 0);
        commit(&tracker, 0, again);
        assert_eq!(tracker.claim_letter(slot, 0), Letter::Superseded);
    }

    /// The rejection comes before the abort of the window its publish was refused for.
    #[test]
    fn a_delivery_refused_for_its_window_has_no_letter_ahead_of_the_abort() {
        let (tracker, slot) = declared();
        tracker.note_refused(0, 0, 0, 0, Refused::Superseded);
        tracker.give_up(slot, 0);
        assert_eq!(tracker.claim_letter(slot, 0), Letter::Superseded);
        assert!(!replayed(&tracker, 0), "the replay answers for the record");
    }

    /// The attempt a delivery of `offset` acknowledged now leaves its record at.
    fn acknowledged(tracker: &CommitTracker, slot: PartitionSlot, attempt: u64) -> u64 {
        tracker.settle_published(slot, 0, || attempt);
        tracker.count_retry(slot, 0, 0).expect("a count is kept")
    }

    #[test]
    fn an_acknowledgement_counts_its_own_failed_publish_alone() {
        for (cause, count) in [
            (Refused::Superseded, 0),
            (Refused::Unopened, 0),
            (Refused::Own, 2),
        ] {
            let tracker = CommitTracker::default();
            let slot = tracker.delivered(&topic(), 0, 0);
            tracker.note_refused(0, 0, 0, 0, cause);
            assert_eq!(acknowledged(&tracker, slot, 2), count, "{cause:?}");
            assert!(!tracker.given_up(slot, 0), "no cap is declared");
        }
    }

    #[test]
    fn a_record_given_up_at_its_acknowledgement_has_one_letter() {
        for declared in [true, false] {
            let tracker = CommitTracker::default();
            tracker.declare_cap(NonZeroU32::new(1));
            tracker.declare_dead_letter(declared.then_some("dead"), &Turns::default());
            let slot = tracker.delivered(&topic(), 0, 0);
            tracker.note_refused(0, 0, 0, 0, Refused::Own);
            assert!(tracker.settle_published(slot, 0, || 1).is_some());
            let expected = if declared {
                Letter::Send
            } else {
                Letter::NotOurs
            };
            assert_eq!(tracker.claim_letter(slot, 0), expected, "{declared}");
            assert_eq!(tracker.claim_letter(slot, 0), Letter::NotOurs);
            assert!(
                tracker.settle_published(slot, 0, || 1).is_none(),
                "given up once"
            );
        }
    }

    #[test]
    fn the_last_attempt_gives_the_record_up_at_the_answer() {
        let tracker = CommitTracker::default();
        tracker.declare_cap(NonZeroU32::new(2));
        let slot = tracker.delivered(&topic(), 0, 0);
        tracker.note_own_failure(0, 0, 0, 0, &"too large");
        tracker.settle_published(slot, 0, || 1);
        assert!(!tracker.given_up(slot, 0), "an attempt is left");
        let again = tracker.delivered(&topic(), 0, 0);
        tracker.note_own_failure(0, 0, 0, 0, &"too large");
        tracker.settle_published(again, 0, || 2);
        assert!(tracker.given_up(again, 0));
    }

    #[test]
    fn a_failed_publish_of_a_delivery_behind_a_seek_counts_nothing() {
        let tracker = CommitTracker::default();
        tracker.declare_cap(NonZeroU32::new(1));
        let slot = tracker.delivered(&topic(), 0, 0);
        tracker.reposition(&topic(), 0);
        tracker.note_own_failure(0, 0, 0, 0, &"too large");
        tracker.settle_published(slot, 0, || 1);
        assert!(!tracker.given_up(slot, 0));
    }
}
