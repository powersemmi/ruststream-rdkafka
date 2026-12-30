//! A group subscription between `subscribe` returning and its stream starting.
//!
//! librdkafka assigns a group's partitions only while something polls the consumer, and it
//! resolves where each partition starts only after the assignment: the group's committed offset,
//! or, when there is none, the `auto.offset.reset` end of the log. A subscription that returned
//! before either happened would miss what is published in between under the `latest` reset, so
//! `subscribe` waits here for the first assignment and writes a concrete start into every
//! assigned partition before librdkafka takes it. The start outlives the wait: a partition the
//! group hands back to this member later, with nothing committed for it, resumes there instead of
//! at the reset end.
//!
//! The subscription is then handed to the runtime, which may subscribe other registrations before
//! it polls any stream. A member that nobody polls cannot answer a rebalance, and a second member
//! joining its group would wait for it until the group gives up on it. So the consumer is kept:
//! a thread of the blocking pool polls it until the stream takes over, serving the group's events.
//! Its partitions are paused while it is kept, which is what keeps records off the queue the
//! keeper polls; the stream seeks each partition to its start and resumes it when it takes over.

use std::collections::HashMap;
use std::future::{Future as _, poll_fn};
use std::pin::pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, MutexGuard};
use std::task::{Poll, Waker};
use std::thread;
use std::time::{Duration, Instant};

use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::error::{KafkaError as RdKafkaError, RDKafkaErrorCode};
use rdkafka::{ClientConfig, Offset, TopicPartitionList};
use tokio::sync::oneshot;
use tracing::warn;

use crate::error::KafkaError;
use crate::record::{Cart, HeldRecord};
use crate::tracker::{CommitTracker, TrackedConsumer, TrackingContext};

/// What a group subscription tells about each topic it is assigned: the schema sets of a pattern
/// subscription, checked as their topics appear.
#[cfg(feature = "schema-registry")]
pub(crate) type TopicWatch = Option<std::sync::Arc<crate::schema::SchemaWatch>>;
/// What a group subscription tells about each topic it is assigned: nothing without a registry.
#[cfg(not(feature = "schema-registry"))]
pub(crate) type TopicWatch = Option<std::convert::Infallible>;

#[cfg(feature = "schema-registry")]
fn notice(watch: &TopicWatch, partitions: &TopicPartitionList) {
    if let Some(watch) = watch {
        for element in partitions.elements() {
            watch.appeared(element.topic());
        }
    }
}

#[cfg(not(feature = "schema-registry"))]
#[expect(
    clippy::trivially_copy_pass_by_ref,
    reason = "one signature with the registry form, which borrows its watch"
)]
const fn notice(_watch: &TopicWatch, _partitions: &TopicPartitionList) {}

/// Until when an opening subscription repeats the reads of its start positions.
#[derive(Debug, Clone, Copy)]
pub(crate) struct StartDeadlines {
    /// For every request the cluster answered with a retriable error.
    pub(crate) any: Instant,
    /// For the group's committed offsets when they go unanswered, which an open transaction
    /// holding them does: never earlier than `any`.
    pub(crate) unanswered_offsets: Instant,
}

impl StartDeadlines {
    /// One limit for every request.
    pub(crate) const fn single(until: Instant) -> Self {
        Self {
            any: until,
            unanswered_offsets: until,
        }
    }
}

/// How long one request resolving start positions waits for the cluster.
const RESOLVE_TIMEOUT: Duration = Duration::from_secs(10);

/// The pause before the first repeat of a request the cluster answered with a retriable error.
const FIRST_BACKOFF: Duration = Duration::from_millis(100);

/// The longest pause between two repeats of such a request.
const MAX_BACKOFF: Duration = Duration::from_secs(1);

/// What `auto.offset.reset` makes of a partition the group has no committed offset for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Reset {
    Earliest,
    Latest,
    /// The reset is an error librdkafka reports; the start is left to it.
    Error,
}

impl Reset {
    /// The reset a consumer created from `config` applies, librdkafka's spellings included.
    pub(crate) fn of(config: &ClientConfig) -> Self {
        match config.get("auto.offset.reset") {
            Some("smallest" | "earliest" | "beginning") => Self::Earliest,
            Some("error") => Self::Error,
            _ => Self::Latest,
        }
    }
}

/// A partition, as the start positions are keyed.
type PartitionKey = (String, i32);

/// Writes a concrete start into every partition of `list` whose offset librdkafka would
/// otherwise resolve after taking it: the group's committed offset, else `remembered`, else the
/// reset; the log ends are read now. A request the cluster answers with a retriable error (a
/// partition whose leader moved, a coordinator still loading) is repeated until `deadline`.
///
/// # Errors
///
/// Returns the client's error when the committed offsets or the log ends cannot be read: an error
/// no repeat changes at once, a retriable one once `deadline` has passed.
pub(crate) fn resolve_starts<C>(
    consumer: &C,
    list: &mut TopicPartitionList,
    remembered: &HashMap<PartitionKey, Offset>,
    reset: Reset,
    deadlines: StartDeadlines,
) -> Result<(), RdKafkaError>
where
    C: Consumer<TrackingContext>,
{
    let mut unresolved = TopicPartitionList::new();
    for element in list.elements() {
        if matches!(element.offset(), Offset::Invalid | Offset::Stored) {
            unresolved.add_partition(element.topic(), element.partition());
        }
    }
    // The log ends are repeated until `any`, unless the offsets were waited for past it.
    let mut ends_until = deadlines.any;
    if unresolved.count() > 0 {
        let committed = retrying_until(
            |err| {
                if is_unanswered(err) {
                    deadlines.unanswered_offsets
                } else {
                    deadlines.any
                }
            },
            || {
                let startup = &consumer.context().startup;
                startup.lock().reading_offsets = true;
                let answered = consumer.committed_offsets(unresolved.clone(), RESOLVE_TIMEOUT);
                let mut kept = startup.lock();
                kept.reading_offsets = false;
                kept.offsets_unanswered |= answered.as_ref().is_err_and(is_unanswered);
                drop(kept);
                answered
            },
        )?;
        if Instant::now() >= deadlines.any {
            ends_until = deadlines.unanswered_offsets;
        }
        for element in committed.elements() {
            let key = (element.topic().to_owned(), element.partition());
            let start = match element.offset() {
                Offset::Offset(offset) if offset >= 0 => Offset::Offset(offset),
                _ => match (remembered.get(&key), reset) {
                    (Some(start), _) => *start,
                    (None, Reset::Earliest) => Offset::Beginning,
                    (None, Reset::Latest) => Offset::End,
                    (None, Reset::Error) => continue,
                },
            };
            list.set_partition_offset(element.topic(), element.partition(), start)?;
        }
    }
    // A logical end resolves whenever the fetcher first asks the broker, which puts what is
    // published in the meantime behind the start: asking now pins it to this moment. Both ends
    // go in one request.
    let mut ends = TopicPartitionList::new();
    for element in list.elements() {
        if matches!(element.offset(), Offset::Beginning | Offset::End) {
            ends.add_partition_offset(element.topic(), element.partition(), element.offset())?;
        }
    }
    if ends.count() > 0 {
        let resolved = retrying(ends_until, || {
            let resolved = consumer.offsets_for_times(ends.clone(), RESOLVE_TIMEOUT)?;
            for element in resolved.elements() {
                element.error()?;
            }
            Ok(resolved)
        })?;
        for element in resolved.elements() {
            if let Offset::Offset(offset) = element.offset() {
                list.set_partition_offset(
                    element.topic(),
                    element.partition(),
                    Offset::Offset(offset),
                )?;
            }
        }
    }
    Ok(())
}

/// Runs `request` until it succeeds, fails with an error no repeat changes, or `deadline` passes,
/// pausing between repeats with a backoff that doubles up to [`MAX_BACKOFF`].
pub(crate) fn retrying<Answer>(
    deadline: Instant,
    request: impl FnMut() -> Result<Answer, RdKafkaError>,
) -> Result<Answer, RdKafkaError> {
    retrying_until(|_| deadline, request)
}

/// [`retrying`], with a deadline that depends on the error `request` failed with.
fn retrying_until<Answer>(
    deadline: impl Fn(&RdKafkaError) -> Instant,
    mut request: impl FnMut() -> Result<Answer, RdKafkaError>,
) -> Result<Answer, RdKafkaError> {
    let mut backoff = FIRST_BACKOFF;
    loop {
        match request() {
            Err(err) if is_retriable(&err) && Instant::now() + backoff < deadline(&err) => {
                thread::sleep(backoff);
                backoff = (backoff * 2).min(MAX_BACKOFF);
            }
            answered => return answered,
        }
    }
}

/// Whether the client gave up on an answer, which is all it says of offsets an open transaction
/// holds.
fn is_unanswered(err: &RdKafkaError) -> bool {
    err.rdkafka_error_code() == Some(RDKafkaErrorCode::OperationTimedOut)
}

/// Whether `err` is one the cluster answers while it moves partition leaders or group
/// coordinators, or while a broker is briefly out of reach: the same request succeeds once that
/// settles.
fn is_retriable(err: &RdKafkaError) -> bool {
    err.rdkafka_error_code().is_some_and(|code| {
        matches!(
            code,
            RDKafkaErrorCode::LeaderNotAvailable
                | RDKafkaErrorCode::NotLeaderForPartition
                | RDKafkaErrorCode::FencedLeaderEpoch
                | RDKafkaErrorCode::UnknownLeaderEpoch
                | RDKafkaErrorCode::PreferredLeaderNotAvailable
                | RDKafkaErrorCode::ReplicaNotAvailable
                | RDKafkaErrorCode::OffsetNotAvailable
                | RDKafkaErrorCode::KafkaStorageError
                | RDKafkaErrorCode::CoordinatorLoadInProgress
                | RDKafkaErrorCode::CoordinatorNotAvailable
                | RDKafkaErrorCode::NotCoordinator
                | RDKafkaErrorCode::WaitingForCoordinator
                | RDKafkaErrorCode::UnstableOffsetCommit
                | RDKafkaErrorCode::RequestTimedOut
                | RDKafkaErrorCode::OperationTimedOut
                | RDKafkaErrorCode::NetworkException
                | RDKafkaErrorCode::BrokerNotAvailable
                | RDKafkaErrorCode::BrokerTransportFailure
                | RDKafkaErrorCode::AllBrokersDown
        )
    })
}

/// How the wait in `subscribe` ended.
pub(crate) type Opened = Result<(), String>;

/// What the keeper and the rebalance callback share while a subscription is kept.
struct Kept {
    /// Set when the stream takes the consumer over, or the subscription closes before it does.
    released: bool,
    /// Answers the wait in `subscribe`, once.
    opened: Option<oneshot::Sender<Opened>>,
    /// Where each partition this member was given starts: what the stream seeks it to when it
    /// takes over, and where a partition handed back to this member resumes, since nothing has
    /// read it since.
    starts: HashMap<PartitionKey, Offset>,
    /// Wakes the keeper so it sees the release.
    waker: Option<Waker>,
    /// What the consumer last reported while the subscription waited, for the error a wait that
    /// runs out names.
    last_error: Option<String>,
    /// Set once a read of the group's committed offsets ran out of time, which is all the client
    /// says while a transaction holds them.
    offsets_unanswered: bool,
    /// Whether such a read is waiting for its answer now.
    reading_offsets: bool,
}

/// A group subscription's state before its stream starts; see the module documentation.
pub(crate) struct Startup {
    /// Read once per stream opened, without the lock.
    released: AtomicBool,
    /// Held across each poll of the keeper and across the hand-over, so the two never poll the
    /// consumer at once: a record the keeper took after the hand-over would never be delivered.
    polling: Mutex<()>,
    kept: Mutex<Kept>,
    reset: Reset,
    /// The names subscribed that are not patterns: whether the cluster has any of them decides
    /// whether an assignment can come at all.
    literals: Vec<String>,
    /// Whether a subscribed name is a pattern.
    patterns: bool,
    /// Told the topics of every assignment, off the delivery path.
    watch: TopicWatch,
    /// Until when the wait in `subscribe` lasts, which also bounds the repeats of a start-position
    /// read the cluster answered with a retriable error while the subscription opens.
    deadlines: StartDeadlines,
}

impl std::fmt::Debug for Startup {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Startup")
            .field("released", &self.released.load(Ordering::Relaxed))
            .field("reset", &self.reset)
            .finish_non_exhaustive()
    }
}

impl Startup {
    /// A group subscription to `names`, kept until its stream starts, and the wait for its first
    /// assignment, which lasts until `deadlines`.
    pub(crate) fn kept(
        names: &[String],
        reset: Reset,
        watch: TopicWatch,
        deadlines: StartDeadlines,
    ) -> (Self, oneshot::Receiver<Opened>) {
        let (opened, wait) = oneshot::channel();
        let startup = Self {
            released: AtomicBool::new(false),
            polling: Mutex::new(()),
            kept: Mutex::new(Kept {
                released: false,
                opened: Some(opened),
                starts: HashMap::new(),
                waker: None,
                last_error: None,
                offsets_unanswered: false,
                reading_offsets: false,
            }),
            reset,
            literals: names
                .iter()
                .filter(|name| !name.starts_with('^'))
                .cloned()
                .collect(),
            patterns: names.iter().any(|name| name.starts_with('^')),
            watch,
            deadlines,
        };
        (startup, wait)
    }

    /// A consumer that is never kept: one that names its partitions, and joins no group.
    pub(crate) fn released() -> Self {
        Self {
            released: AtomicBool::new(true),
            polling: Mutex::new(()),
            kept: Mutex::new(Kept {
                released: true,
                opened: None,
                starts: HashMap::new(),
                waker: None,
                last_error: None,
                offsets_unanswered: false,
                reading_offsets: false,
            }),
            reset: Reset::Latest,
            literals: Vec::new(),
            patterns: false,
            watch: TopicWatch::default(),
            deadlines: StartDeadlines::single(Instant::now()),
        }
    }

    fn lock(&self) -> MutexGuard<'_, Kept> {
        self.kept.lock().expect("startup mutex poisoned")
    }

    fn lock_polling(&self) -> MutexGuard<'_, ()> {
        self.polling.lock().expect("startup polling mutex poisoned")
    }

    /// Until when a read of start positions the cluster answered with a retriable error is
    /// repeated: the end of the wait in `subscribe` while the subscription opens, and no repeat
    /// once it has started, since a started one reads inside the poll of its stream.
    pub(crate) fn repeat_deadlines(&self) -> StartDeadlines {
        if self.lock().opened.is_some() {
            self.deadlines
        } else {
            StartDeadlines::single(Instant::now())
        }
    }

    /// Whether a read of the group's committed offsets ran out of time, or has no answer yet: the
    /// first one may start late, once the group has waited out a dead member.
    pub(crate) fn offsets_unanswered(&self) -> bool {
        let kept = self.lock();
        kept.offsets_unanswered || kept.reading_offsets
    }

    /// What the consumer last reported while the subscription waited.
    pub(crate) fn last_error(&self) -> Option<String> {
        self.lock().last_error.clone()
    }

    /// Prepares an assignment the group just handed over: every partition gets a concrete start,
    /// a partition this member had before resuming where it was given. Returns whether the
    /// subscription is kept, which is what [`assigned`](Self::assigned) is told after librdkafka
    /// took the assignment.
    ///
    /// A started subscription is prepared too. Under the eager protocol a member gives every
    /// partition back whenever another member joins, and a partition the group has committed
    /// nothing for would come back at the `auto.offset.reset` end, resolved whenever the fetcher
    /// asks: what was published after the subscription opened and before it got the partition
    /// back would be skipped. Where the group committed nothing, nothing was read past the start
    /// this member was given, so that start is where the partition resumes.
    pub(crate) fn assigning<C>(&self, consumer: &C, partitions: &mut TopicPartitionList) -> bool
    where
        C: Consumer<TrackingContext>,
    {
        // Copied out rather than read under the lock: resolving asks the cluster, and a
        // subscription closing meanwhile must not wait for the answer.
        let (released, remembered) = {
            let kept = self.lock();
            (kept.released, kept.starts.clone())
        };
        // A started subscription leaves to librdkafka what a refused read leaves unresolved.
        let deadlines = self.repeat_deadlines();
        if let Err(err) = resolve_starts(consumer, partitions, &remembered, self.reset, deadlines) {
            let reason = format!("the start positions of its partitions could not be read: {err}");
            let opened = self.lock().opened.take();
            if let Some(opened) = opened {
                let _ = opened.send(Err(reason));
            } else {
                // librdkafka resolves what was left unresolved itself, as it does for a
                // partition whose start could not be read.
                warn!(error = %err, "{reason}");
            }
        }
        !released
    }

    /// Finishes an assignment once librdkafka took it: the starts are remembered, and a kept
    /// subscription pauses its partitions until the stream takes over and answers the wait in
    /// `subscribe` with the first one.
    pub(crate) fn assigned<C>(
        &self,
        consumer: &C,
        partitions: &TopicPartitionList,
        applied: Result<(), &RdKafkaError>,
        kept: bool,
    ) where
        C: Consumer<TrackingContext>,
    {
        // Paused after the assignment, because a partition librdkafka has not been given yet has
        // no state to pause. The pause fences off what was fetched before it: that is dropped,
        // and the stream seeks the partition back to its start when it takes over.
        if kept
            && partitions.count() > 0
            && let Err(err) = consumer.pause(partitions)
        {
            warn!(error = %err, "a kept subscription could not pause its partitions");
        }
        notice(&self.watch, partitions);
        let mut state = self.lock();
        for element in partitions.elements() {
            if matches!(element.offset(), Offset::Offset(_)) {
                state.starts.insert(
                    (element.topic().to_owned(), element.partition()),
                    element.offset(),
                );
            }
        }
        if let Some(opened) = state.opened.take() {
            let _ = opened.send(
                applied.map_err(|err| format!("librdkafka did not take its assignment: {err}")),
            );
        }
    }

    /// Releases the pause of partitions the group takes back from a kept subscription: a pause
    /// outlives the assignment in librdkafka, and would hold the partition if it came back after
    /// the stream took over.
    pub(crate) fn revoking<C>(&self, consumer: &C, partitions: &TopicPartitionList)
    where
        C: Consumer<TrackingContext>,
    {
        if self.lock().released || partitions.count() == 0 {
            return;
        }
        if let Err(err) = consumer.resume(partitions) {
            warn!(error = %err, "a kept subscription could not release its revoked partitions");
        }
    }

    /// Records where a seek moved a kept subscription, so the stream starts there.
    pub(crate) fn moved(&self, targets: &TopicPartitionList) {
        let mut kept = self.lock();
        if kept.released {
            return;
        }
        for element in targets.elements() {
            kept.starts.insert(
                (element.topic().to_owned(), element.partition()),
                element.offset(),
            );
        }
    }

    /// Hands the consumer over to the stream: the keeper stops, and every assigned partition
    /// resumes from its start. A failure is left to the stream's side channel, since a
    /// subscription that does not read from where it was opened must not pass for a working one.
    pub(crate) fn hand_over(&self, consumer: &TrackedConsumer, tracker: &CommitTracker) {
        if self.released.load(Ordering::Acquire) {
            return;
        }
        let _polling = self.lock_polling();
        let mut kept = self.lock();
        if kept.released {
            return;
        }
        self.release_locked(&mut kept);
        if let Err(err) = resume_from_starts(consumer, &kept.starts) {
            tracker
                .attention
                .record_start_failure(KafkaError::InvalidOptions(format!(
                    "subscription {:?} could not resume its partitions from where it was opened: \
                     {err}",
                    consumer.context().subscription(),
                )));
        }
    }

    /// Stops the keeper of a subscription that closes before its stream started.
    pub(crate) fn release(&self) {
        if self.released.load(Ordering::Acquire) {
            return;
        }
        let mut kept = self.lock();
        self.release_locked(&mut kept);
    }

    fn release_locked(&self, kept: &mut Kept) {
        kept.released = true;
        self.released.store(true, Ordering::Release);
        if let Some(waker) = kept.waker.take() {
            waker.wake();
        }
    }

    /// A record the keeper took although the partition was paused: the stream takes the
    /// partition over from that record at the latest, and the partition is paused again.
    fn took<C>(&self, consumer: &C, topic: &str, partition: i32, offset: i64)
    where
        C: Consumer<TrackingContext>,
    {
        self.lock()
            .starts
            .entry((topic.to_owned(), partition))
            .and_modify(|start| {
                if matches!(start, Offset::Offset(known) if *known > offset) {
                    *start = Offset::Offset(offset);
                }
            })
            .or_insert(Offset::Offset(offset));
        let mut list = TopicPartitionList::new();
        list.add_partition(topic, partition);
        if let Err(err) = consumer.pause(&list) {
            warn!(error = %err, topic, partition, "a kept subscription could not pause a partition");
        }
    }

    /// What the consumer reported while kept. Two reports end the wait in `subscribe` early: a
    /// join the cluster refuses, which no retry changes, and a subscription that names only
    /// topics the cluster does not have, which is assigned nothing until one appears.
    fn reported<C>(&self, consumer: &C, err: &RdKafkaError)
    where
        C: Consumer<TrackingContext>,
    {
        let code = err.rdkafka_error_code();
        let mut kept = self.lock();
        kept.last_error = Some(err.to_string());
        if kept.opened.is_none() {
            return;
        }
        if code.is_some_and(refuses_the_join) {
            if let Some(opened) = kept.opened.take() {
                let _ = opened.send(Err(format!("the cluster refused its join: {err}")));
            }
            return;
        }
        if code != Some(RDKafkaErrorCode::UnknownTopicOrPartition) {
            return;
        }
        drop(kept);
        if self.patterns || !self.any_literal_exists(consumer) {
            let opened = self.lock().opened.take();
            if let Some(opened) = opened {
                let _ = opened.send(Ok(()));
            }
        }
    }

    /// Whether the cluster has any of the topics subscribed by name. A cluster that cannot be
    /// asked counts as having them, so the wait goes on to its bound.
    fn any_literal_exists<C>(&self, consumer: &C) -> bool
    where
        C: Consumer<TrackingContext>,
    {
        let Ok(metadata) = consumer.fetch_metadata(None, RESOLVE_TIMEOUT) else {
            return true;
        };
        metadata.topics().iter().any(|topic| {
            topic.error().is_none() && self.literals.iter().any(|name| name == topic.name())
        })
    }
}

/// Whether `code` is a refusal of the group join that librdkafka keeps retrying to no effect.
fn refuses_the_join(code: RDKafkaErrorCode) -> bool {
    matches!(
        code,
        RDKafkaErrorCode::InconsistentGroupProtocol
            | RDKafkaErrorCode::InvalidGroupId
            | RDKafkaErrorCode::GroupAuthorizationFailed
            | RDKafkaErrorCode::TopicAuthorizationFailed
    )
}

/// Seeks every assigned partition with a remembered start back to it, then resumes the whole
/// assignment. Nothing has read a kept partition, so its start is where it resumes: the seek
/// undoes what the pause dropped, which librdkafka would otherwise skip.
fn resume_from_starts(
    consumer: &TrackedConsumer,
    starts: &HashMap<PartitionKey, Offset>,
) -> Result<(), RdKafkaError> {
    let assignment = consumer.assignment()?;
    let mut seek = TopicPartitionList::new();
    for element in assignment.elements() {
        if let Some(start) = starts.get(&(element.topic().to_owned(), element.partition())) {
            seek.add_partition_offset(element.topic(), element.partition(), *start)?;
        }
    }
    if seek.count() > 0 {
        let outcome = consumer.seek_partitions(seek, RESOLVE_TIMEOUT)?;
        for element in outcome.elements() {
            element.error()?;
        }
    }
    consumer.resume(&assignment)
}

/// Polls a kept consumer until its stream takes over, serving the group's events. Runs on the
/// blocking pool: the rebalance callbacks it serves ask the cluster for start positions.
pub(crate) fn keep(cart: &Cart) {
    let client: &StreamConsumer<TrackingContext> = &cart.consumer;
    let startup = &client.context().startup;
    let mut next = pin!(HeldRecord::next(cart));
    futures::executor::block_on(poll_fn(|cx| {
        let _polling = startup.lock_polling();
        {
            let mut kept = startup.lock();
            if kept.released {
                return Poll::Ready(());
            }
            kept.waker = Some(cx.waker().clone());
        }
        loop {
            match next.as_mut().poll(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Ok(record)) => {
                    startup.took(client, record.topic(), record.partition(), record.offset());
                }
                Poll::Ready(Err(err)) => startup.reported(client, &err),
            }
            next.set(HeldRecord::next(cart));
        }
    }));
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use rdkafka::consumer::BaseConsumer;
    use rdkafka::mocking::MockCluster;
    use rdkafka::types::{RDKafkaApiKey, RDKafkaRespErr};

    use super::*;
    use crate::tracker::CommitTracker;

    /// The committed offsets are answered only after `any` has passed, and the first reads of the
    /// log's ends meet a leader that moved: they are repeated until the later deadline.
    #[test]
    fn ends_are_repeated_when_the_offsets_were_waited_for_beyond_any() {
        let cluster = MockCluster::new(1).expect("mock cluster");
        cluster.create_topic("waited", 1, 1).expect("topic");
        let consumer: BaseConsumer<TrackingContext> = ClientConfig::new()
            .set("bootstrap.servers", cluster.bootstrap_servers())
            .set("group.id", "waited-group")
            .create_with_context(TrackingContext::new(
                Arc::new(CommitTracker::default()),
                "waited",
                Startup::released(),
            ))
            .expect("consumer");
        cluster.request_errors(
            RDKafkaApiKey::ListOffsets,
            &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_NOT_LEADER_FOR_PARTITION; 3],
        );
        cluster
            .broker_round_trip_time(1, Duration::from_secs(1))
            .expect("delay");
        let mut list = TopicPartitionList::new();
        list.add_partition("waited", 0);
        let now = Instant::now();

        resolve_starts(
            &consumer,
            &mut list,
            &HashMap::new(),
            Reset::Latest,
            StartDeadlines {
                any: now + Duration::from_millis(500),
                unanswered_offsets: now + Duration::from_secs(60),
            },
        )
        .expect("the ends are read once the leader settles");

        assert_eq!(list.elements()[0].offset(), Offset::Offset(0));
    }

    /// A wait that ends while the offsets are being read counts them as unanswered: the first read
    /// of a group that had to wait out a dead member may start shortly before the end.
    #[test]
    fn offsets_still_being_read_are_unanswered() {
        let cluster = MockCluster::new(1).expect("mock cluster");
        cluster.create_topic("reading", 1, 1).expect("topic");
        let consumer: BaseConsumer<TrackingContext> = ClientConfig::new()
            .set("bootstrap.servers", cluster.bootstrap_servers())
            .set("group.id", "reading-group")
            .create_with_context(TrackingContext::new(
                Arc::new(CommitTracker::default()),
                "reading",
                Startup::released(),
            ))
            .expect("consumer");
        // Every answer takes this long, so the read is unanswered for at least as long.
        cluster
            .broker_round_trip_time(1, Duration::from_secs(1))
            .expect("delay");
        let mut list = TopicPartitionList::new();
        list.add_partition("reading", 0);
        let until = Instant::now() + Duration::from_secs(60);

        let startup = &consumer.context().startup;
        assert!(!startup.offsets_unanswered());
        thread::scope(|scope| {
            let reading = scope.spawn(|| {
                resolve_starts(
                    &consumer,
                    &mut list,
                    &HashMap::new(),
                    Reset::Latest,
                    StartDeadlines::single(until),
                )
            });
            let deadline = Instant::now() + Duration::from_secs(30);
            while !startup.offsets_unanswered() {
                assert!(
                    !reading.is_finished() && Instant::now() < deadline,
                    "the read was never seen without an answer"
                );
                thread::sleep(Duration::from_millis(1));
            }
            reading.join().expect("no panic").expect("answered");
        });
        assert!(!startup.offsets_unanswered(), "the read was answered");
    }

    fn refused(code: RDKafkaErrorCode) -> RdKafkaError {
        RdKafkaError::MetadataFetch(code)
    }

    #[test]
    fn a_read_refused_while_a_leader_moves_is_repeated_until_it_is_answered() {
        let mut asked = 0;
        let answer = retrying(Instant::now() + Duration::from_secs(10), || {
            asked += 1;
            if asked < 3 {
                Err(refused(RDKafkaErrorCode::NotLeaderForPartition))
            } else {
                Ok(asked)
            }
        });
        assert_eq!(answer.expect("answered once the leader settles"), 3);
    }

    #[test]
    fn a_refusal_no_repeat_changes_is_returned_at_once() {
        let mut asked = 0;
        let answer = retrying(Instant::now() + Duration::from_secs(10), || {
            asked += 1;
            Err::<(), _>(refused(RDKafkaErrorCode::TopicAuthorizationFailed))
        });
        assert_eq!(
            answer.unwrap_err().rdkafka_error_code(),
            Some(RDKafkaErrorCode::TopicAuthorizationFailed)
        );
        assert_eq!(asked, 1);
    }

    #[test]
    fn a_retriable_refusal_is_returned_once_the_deadline_passed() {
        let mut asked = 0;
        let answer = retrying(Instant::now(), || {
            asked += 1;
            Err::<(), _>(refused(RDKafkaErrorCode::NotLeaderForPartition))
        });
        assert_eq!(
            answer.unwrap_err().rdkafka_error_code(),
            Some(RDKafkaErrorCode::NotLeaderForPartition)
        );
        assert_eq!(asked, 1);
    }
}
