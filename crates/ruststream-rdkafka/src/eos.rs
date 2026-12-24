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

use std::collections::HashMap;
use std::fmt::Write as _;
use std::future::pending;
use std::mem;
use std::pin::Pin;
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use futures::future::select_all;
use rdkafka::consumer::{Consumer as _, ConsumerGroupMetadata, StreamConsumer};
use rdkafka::{Offset, TopicPartitionList};
#[cfg(feature = "asyncapi")]
use ruststream::asyncapi::Bindings;
use ruststream::runtime::{
    ForReply, OutPipeline, Outgoing, PublishContext, PublishTransform, Reads, Slot,
};
use ruststream::{
    Lend, OutgoingMessage, PairError, PublishMessageError, PublishOutcome, PublishPolicy,
    Publisher, Str, TransactionalPublisher as _,
};
use tokio::sync::Notify;
use tokio::sync::futures::Notified;
use tokio::time::{Instant, sleep_until, timeout_at};
use tracing::{debug, error};

use crate::broker::ConnectedKafkaBroker;
use crate::error::KafkaError;
#[cfg(feature = "testing")]
use crate::in_process::Member;
use crate::message::KafkaMessage;
use crate::publisher::{
    KafkaOptions, KafkaOutcome, KafkaPublish, KafkaTransactionalPublish,
    KafkaTransactionalPublisher, refused,
};
use crate::tracker::{
    CommitTracker, PartitionSlot, ReadPosition, Settled, TrackedConsumer, TrackingContext,
};

/// The Kafka Streams default for exactly-once commit intervals.
const DEFAULT_COMMIT_INTERVAL: Duration = Duration::from_millis(100);

/// One `Commit::Transactional` subscription registered under a pipeline id: the watermark
/// tracker deciding which positions are settled, and the consumer whose group metadata
/// fences the offset commit.
///
/// Held weakly: the registry must not keep a dropped subscriber's consumer alive (it would
/// silently stay in its group and stall rebalances). A dead entry is pruned on lookup.
#[derive(Clone)]
pub(crate) struct EosSource {
    tracker: Weak<CommitTracker>,
    consumer: WeakConsumer,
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
    pub(crate) fn new(tracker: &Arc<CommitTracker>, consumer: &Arc<TrackedConsumer>) -> Self {
        Self {
            tracker: Arc::downgrade(tracker),
            consumer: WeakConsumer::Kafka(Arc::downgrade(consumer)),
        }
    }

    /// A source reading through a member of the in-process cluster.
    #[cfg(feature = "testing")]
    pub(crate) fn in_process(tracker: &Arc<CommitTracker>, member: &Arc<Member>) -> Self {
        Self {
            tracker: Arc::downgrade(tracker),
            consumer: WeakConsumer::InProcess(Arc::downgrade(member)),
        }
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
}

impl LiveSource {
    /// Adds this source's settled positions to the pipeline's open transaction, fenced by the
    /// source's group.
    async fn send_offsets(
        &self,
        publisher: &KafkaTransactionalPublisher,
        positions: &[Settled],
    ) -> Result<(), KafkaError> {
        match &self.consumer {
            LiveConsumer::Kafka(consumer) => {
                let mut offsets = TopicPartitionList::new();
                for settled in positions {
                    let (topic, partition) = &settled.partition;
                    offsets
                        .add_partition_offset(topic, *partition, Offset::Offset(settled.next))
                        .map_err(KafkaError::publish)?;
                }
                publisher
                    .send_offsets(offsets, group_metadata(consumer)?)
                    .await
            }
            #[cfg(feature = "testing")]
            LiveConsumer::InProcess(member) => {
                let group = member.group().ok_or_else(no_group_metadata)?;
                let positions: Vec<_> = positions
                    .iter()
                    .map(|settled| (settled.partition.clone(), settled.next))
                    .collect();
                publisher.send_offsets_in_process(&group, &positions)
            }
        }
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

/// The source coordinates of one delivery, as [`EosPipeline::publish`] needs them.
///
/// In a handler, take them as a `Ctx(source): Ctx<Source>` extractor parameter, or read the
/// [`keys::Source`](crate::context::keys::Source) field off a declared ctx parameter.
///
/// Coordinates taken from a delivery also say which read of the record it was. When a window
/// aborts, its records are read again, and a handler still running for the earlier read can no
/// longer publish: [`EosPipeline::publish`] refuses its coordinates, so the output is published
/// by the new read alone. Two values are equal when they name the same record.
#[derive(Debug, Clone)]
pub struct SourceOffset {
    topic: Str,
    partition: i32,
    offset: i64,
    /// The read position the delivery was pulled in, for coordinates that come from one.
    read: Option<ReadPosition>,
}

impl PartialEq for SourceOffset {
    fn eq(&self, other: &Self) -> bool {
        self.topic == other.topic
            && self.partition == other.partition
            && self.offset == other.offset
    }
}

impl Eq for SourceOffset {}

impl SourceOffset {
    /// Builds the coordinates by hand; in a handler prefer the
    /// [`keys::Source`](crate::context::keys::Source) key, whose coordinates also say which read
    /// of the record the delivery was.
    #[must_use]
    pub fn new(topic: impl Into<Str>, partition: i32, offset: i64) -> Self {
        Self {
            // The name is shared from here on: a window enrolls, waits on and commits a
            // partition under this key many times over, and none of those copies it. A caller
            // holding the subscription's own name hands it over for a reference count.
            topic: topic.into(),
            partition,
            offset,
            read: None,
        }
    }

    /// The same coordinates, as the delivery pulled in `read` carries them.
    pub(crate) const fn read_in(mut self, read: Option<ReadPosition>) -> Self {
        self.read = read;
        self
    }

    fn key(&self) -> (Str, i32) {
        (self.topic.clone(), self.partition)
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
    /// The commit interval elapsed: only participants already enrolled may still publish,
    /// new deliveries wait for the next window.
    Committing,
}

/// The source offsets of one partition that published into a window.
#[derive(Debug, Clone, Copy)]
struct Enrolled {
    lowest: i64,
    highest: i64,
}

/// Why a window can no longer commit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Failure {
    /// A publish into it failed, which poisons the transaction.
    Publish,
    /// A delivery that published into it was handed back with `nack(true)`.
    Retried,
    /// It is aborting, for whatever reason.
    Aborting,
}

/// The open window's state.
#[derive(Debug)]
struct Window {
    phase: Phase,
    /// The source offsets enrolled per (topic, partition).
    enrolled: HashMap<(Str, i32), Enrolled>,
    /// Publishes admitted and not finished: a transaction must not end under one, or its record
    /// would land in the next.
    publishing: usize,
    /// Set once the window must abort; nothing is admitted from then on.
    failed: Option<Failure>,
    /// The current generation of every partition that was read again, by an aborted window or a
    /// reposition: a delivery of an earlier one is superseded by its replay.
    replayed: HashMap<(u64, usize), u64>,
    /// Distinguishes windows across commits, so a publish that outlives its window cannot touch
    /// the successor.
    epoch: u64,
}

impl Window {
    /// Adds a publish on behalf of `key`'s record at `offset`.
    fn enroll(&mut self, key: &(Str, i32), offset: i64) {
        self.publishing += 1;
        if let Some(enrolled) = self.enrolled.get_mut(key) {
            enrolled.lowest = enrolled.lowest.min(offset);
            enrolled.highest = enrolled.highest.max(offset);
        } else {
            let only = Enrolled {
                lowest: offset,
                highest: offset,
            };
            self.enrolled.insert(key.clone(), only);
        }
    }

    /// Keeps the deliveries the new read positions superseded out of this pipeline.
    fn supersede(&mut self, reads: impl IntoIterator<Item = ReadPosition>) {
        for read in reads {
            self.replayed.insert(read.partition(), read.generation());
        }
    }

    /// Whether the record at `source` is being read again, by a delivery other than this one.
    fn superseded(&self, source: &SourceOffset) -> bool {
        !self.replayed.is_empty()
            && source.read.is_some_and(|read| {
                self.replayed
                    .get(&read.partition())
                    .is_some_and(|current| read.generation() < *current)
            })
    }
}

pub(crate) struct PipelineInner {
    publisher: KafkaTransactionalPublisher,
    /// The pipeline id: the publisher's transactional id, which `Commit::Transactional`
    /// subscriptions name to register their offsets here.
    id: String,
    interval: Duration,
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
}

impl PipelineInner {
    /// Fails the open window when the delivery at `offset` of `key` may have published into it,
    /// answering whether it did. The window then aborts, which delivers the record again.
    fn fail_participant(&self, key: &(Str, i32), offset: i64) -> bool {
        let mut window = self.window.lock().expect("window mutex poisoned");
        let participant = window
            .enrolled
            .get(key)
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
            .find(|((topic, partition), enrolled)| {
                !sources.iter().any(|source| {
                    source
                        .tracker
                        .stored_position(topic, *partition)
                        .is_some_and(|stored| stored >= enrolled.highest)
                })
            })
            .map(|((topic, partition), enrolled)| Unsettled {
                topic: topic.clone(),
                partition: *partition,
                up_to: enrolled.highest,
            });
        let awaits_retry = unsettled.is_some()
            && window
                .enrolled
                .iter()
                .any(|((topic, partition), enrolled)| {
                    sources.iter().any(|source| {
                        source
                            .tracker
                            .awaits_retry(topic, *partition, enrolled.highest)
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

/// The participant a window waits for.
struct Unsettled {
    topic: Str,
    partition: i32,
    up_to: i64,
}

/// Why a window aborts.
enum Abort {
    /// One of its participants answered `retry()`, which is the handler's own decision.
    Retried,
    /// Something went wrong.
    Failed(KafkaError),
}

impl From<KafkaError> for Abort {
    fn from(err: KafkaError) -> Self {
        Self::Failed(err)
    }
}

/// How a subscription reaches the pipeline that commits its positions, whichever of the two
/// comes up first: the pipeline registers itself here when it pairs.
#[derive(Default)]
pub(crate) struct PipelineLink(Mutex<Weak<PipelineInner>>);

impl std::fmt::Debug for PipelineLink {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PipelineLink").finish_non_exhaustive()
    }
}

impl PipelineLink {
    fn set(&self, pipeline: &Arc<PipelineInner>) {
        *self.0.lock().expect("pipeline link mutex poisoned") = Arc::downgrade(pipeline);
    }

    /// Shows a new subscription to the pipeline, which may have a window open: a reposition of
    /// it voids that window like one of any other source.
    pub(crate) fn adopt(&self, source: EosSource) {
        if let Some(pipeline) = self.get() {
            pipeline
                .sources
                .lock()
                .expect("sources mutex poisoned")
                .push(source);
        }
    }

    fn get(&self) -> Option<Arc<PipelineInner>> {
        self.0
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
pub(crate) fn retry(delivery: KafkaMessage, slot: PartitionSlot) {
    let tracker = Arc::clone(delivery.tracker());
    let Some(moved) = tracker.moved_before(slot) else {
        return;
    };
    // A partition moved from outside is not rewound by the abort, so its deliveries come back
    // through the subscription whatever the window holds.
    if !moved
        && let Some(pipeline) = tracker.pipeline.get().and_then(|link| link.get())
        && pipeline.fail_participant(&delivery.source_key(), delivery.offset())
    {
        return;
    }
    tracker.retried(slot, delivery.offset());
    tracker.attention.requeue(delivery);
}

/// The publish policy of [`EosPipeline`]: the pipeline id (the producer's transactional id)
/// plus the commit interval, declared anywhere and paired with the connected broker at startup.
///
/// Wiring, all three naming the same id:
///
/// 1. The policy: `KafkaEosPublish::new("pipeline-1")`, attached at the include site
///    (`b.include(handler).out_reply(policy)`) or bound for an `after_startup` hook.
/// 2. Each source subscription: `Commit::Transactional("pipeline-1".into())` - its consumer
///    stops committing offsets on its own and registers with the pipeline instead.
/// 3. The handler: it receives the paired [`EosPipeline`] and calls
///    [`publish`](EosPipeline::publish) with the delivery's [`SourceOffset`].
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
    pub const fn commit_interval(mut self, interval: Duration) -> Self {
        self.interval = interval;
        self
    }

    /// See [`KafkaTransactionalPublish::transaction_timeout`]; it doubles as the deadline a
    /// window waits for its participants to settle.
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
}

impl PublishPolicy<ConnectedKafkaBroker> for KafkaEosPublish {
    type Live = EosPipeline;

    async fn pair(self, connected: &ConnectedKafkaBroker) -> Result<Self::Live, PairError> {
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
/// hanging past the publisher's transaction timeout), a rebalance revoking an enrolled
/// partition, a commit error - the window aborts and the consumers seek back, so the whole
/// window redelivers and republishes into a fresh transaction; committed output still never
/// duplicates.
///
/// A handler that answers `retry()` gets its delivery again at once. When the delivery had
/// published into the open window, the window aborts and is delivered again whole. When it had
/// published nothing, it alone comes back, and a window holding later records of its partition
/// stays open until it settles, for up to the transaction timeout: the partition's committed
/// position never passes it.
///
/// A handler still running when its window aborts is running for a record that is delivered
/// again. What it publishes from then on is refused, and how it settles changes nothing.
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
            window: Mutex::new(Window {
                phase: Phase::Idle,
                enrolled: HashMap::new(),
                publishing: 0,
                failed: None,
                replayed: HashMap::new(),
                epoch: 0,
            }),
            phase_changed: Notify::new(),
            interrupted: Notify::new(),
            sources: Mutex::new(Vec::new()),
        });
        link.set(&inner);
        Self { inner }
    }

    /// The pipeline id: the transactional id its producer is fenced by, and the id
    /// `Commit::Transactional` subscriptions register under.
    #[must_use]
    pub fn id(&self) -> &str {
        &self.inner.id
    }

    /// Publishes `msg` into the pipeline's open window on behalf of the delivery at `source`,
    /// with the per-record settings in `options` (`None` for the producer's own placement).
    ///
    /// The record joins the window's transaction and becomes visible at its commit, atomically
    /// with the source position. Publish, then return `Ack`: the settled watermark is what
    /// releases the window's commit.
    ///
    /// # Errors
    ///
    /// Returns [`KafkaError::Closed`] once the broker has shut down and
    /// [`KafkaError::Publish`] when opening the transaction or producing the record fails, or when
    /// the delivery's window aborted and its record is being delivered again. The right response
    /// is to fail the handler (`retry()`): the record comes back either way.
    ///
    /// # Cancel safety
    ///
    /// Not cancel safe: dropping the future may leave the record in the window's transaction.
    ///
    /// # Panics
    ///
    /// Panics when the internal window mutex is poisoned, which requires a prior panic
    /// inside the pipeline (an invariant violation, not an operational failure).
    pub async fn publish<'msg>(
        &self,
        source: &SourceOffset,
        msg: OutgoingMessage<'msg>,
        options: Option<&KafkaOptions>,
    ) -> KafkaOutcome<'msg> {
        let mut admitted = match self.admit(source).await {
            Ok(admitted) => admitted,
            Err(error) => return refused(error, msg),
        };
        let sent = self
            .inner
            .publisher
            .publish_in_transaction(msg, options)
            .await;
        admitted.failed = sent.is_err();
        sent
    }

    /// Joins the open window (opening one when idle), waiting out a commit in progress
    /// unless the delivery is already part of it.
    async fn admit(&self, source: &SourceOffset) -> Result<Admitted<'_>, KafkaError> {
        let key = source.key();
        loop {
            // The waiter is created before the phase check so a transition landing in
            // between is not missed.
            let phase_changed = self.inner.phase_changed.notified();
            // A window whose sources were repositioned is void: its transaction is about to
            // abort, and anything published into it would be purged with it. The replayed
            // delivery waits for the fresh window instead.
            let voided = self.repositioned();
            let action = {
                let mut window = self.inner.window.lock().expect("window mutex poisoned");
                match window.phase {
                    _ if window.superseded(source) => return Err(superseded(source)),
                    Phase::Idle => {
                        window.phase = Phase::Opening;
                        Admission::Opener
                    }
                    _ if voided || window.failed.is_some() => Admission::Wait,
                    Phase::Open => {
                        window.enroll(&key, source.offset);
                        Admission::Admitted(window.epoch)
                    }
                    Phase::Opening => Admission::Wait,
                    Phase::Committing => {
                        // A delivery at or below the window's enrolled offsets is part of
                        // the committing window: its records must land in it (the commit is
                        // waiting for its settle). Anything else waits for the next window.
                        let participant = window
                            .enrolled
                            .get(&key)
                            .is_some_and(|enrolled| source.offset <= enrolled.highest);
                        if participant {
                            window.enroll(&key, source.offset);
                            Admission::Admitted(window.epoch)
                        } else {
                            Admission::Wait
                        }
                    }
                }
            };
            match action {
                Admission::Admitted(epoch) => return Ok(Admitted::new(&self.inner, epoch)),
                Admission::Wait => {
                    phase_changed.await;
                }
                Admission::Opener => return self.open_window(source, &key).await,
            }
        }
    }

    /// Opens the transaction as the winning publisher and spawns the window's commit task.
    async fn open_window(
        &self,
        source: &SourceOffset,
        key: &(Str, i32),
    ) -> Result<Admitted<'_>, KafkaError> {
        // The registry lookup happens once per window, here, and the publish path reads the
        // cached list. A reposition from before this window is already reflected in the
        // sources' bookkeeping, so its flag is cleared: only a seek landing while the window is
        // open has offsets of this window to invalidate.
        let registered = self.inner.publisher.state().eos_sources(&self.inner.id);
        let repositioned: Vec<_> = registered
            .iter()
            .filter_map(EosSource::upgrade)
            .flat_map(|source| source.tracker.take_repositioned())
            .collect();
        *self.inner.sources.lock().expect("sources mutex poisoned") = registered;
        let stale = {
            let mut window = self.inner.window.lock().expect("window mutex poisoned");
            window.supersede(repositioned);
            window.superseded(source)
        };
        let begun = if stale {
            Err(superseded(source))
        } else {
            self.inner.publisher.begin_transaction().await
        };
        let mut window = self.inner.window.lock().expect("window mutex poisoned");
        match begun {
            Ok(()) => {
                window.phase = Phase::Open;
                window.failed = None;
                window.publishing = 0;
                window.enroll(key, source.offset);
                let epoch = window.epoch;
                drop(window);
                // On the runtime the broker connected on, not the publishing caller's: the
                // publish that opens a window may come from a handler on a dedicated thread,
                // whose runtime may stop while the window still has to commit.
                self.inner
                    .publisher
                    .state()
                    .runtime()
                    .spawn(run_window(Arc::clone(&self.inner)));
                self.inner.phase_changed.notify_waiters();
                Ok(Admitted::new(&self.inner, epoch))
            }
            Err(err) => {
                window.phase = Phase::Idle;
                drop(window);
                self.inner.phase_changed.notify_waiters();
                Err(err)
            }
        }
    }

    /// Whether any source of the open window has a pending reposition. Reads the cached source
    /// list (refreshed once per window) and one atomic per source, so it stays cheap enough for
    /// the publish path.
    fn repositioned(&self) -> bool {
        self.inner
            .sources
            .lock()
            .expect("sources mutex poisoned")
            .iter()
            .filter_map(EosSource::upgrade)
            .any(|source| source.tracker.is_repositioned())
    }
}

enum Admission {
    Admitted(u64),
    Wait,
    Opener,
}

/// A publish admitted into a window, until it finishes or is dropped.
struct Admitted<'a> {
    inner: &'a PipelineInner,
    epoch: u64,
    /// Whether the publish failed, which poisons the transaction it was admitted into.
    failed: bool,
}

impl<'a> Admitted<'a> {
    const fn new(inner: &'a PipelineInner, epoch: u64) -> Self {
        Self {
            inner,
            epoch,
            failed: false,
        }
    }
}

impl Drop for Admitted<'_> {
    fn drop(&mut self) {
        let Ok(mut window) = self.inner.window.lock() else {
            return;
        };
        // The epoch guard keeps a slow publish from an already-torn-down window off its
        // successor.
        if window.epoch != self.epoch {
            return;
        }
        window.publishing -= 1;
        if self.failed {
            window.failed.get_or_insert(Failure::Publish);
        }
        let wake = self.failed || (window.publishing == 0 && window.failed.is_some());
        drop(window);
        if wake {
            self.inner.interrupted.notify_one();
        }
    }
}

/// The error of a publish on behalf of a delivery whose record is being read again.
fn superseded(source: &SourceOffset) -> KafkaError {
    KafkaError::Publish(
        format!(
            "{}[{}] is being read again from offset {} or below, after an aborted EOS window or a \
             reposition; this delivery is superseded by its replay",
            source.topic, source.partition, source.offset,
        )
        .into(),
    )
}

/// The per-window task: sleeps out the commit interval, closes admission, waits for the
/// participants to settle, and commits (or aborts and seeks back).
async fn run_window(inner: Arc<PipelineInner>) {
    stay_open(&inner).await;
    let outcome = commit_window(&inner).await;
    if outcome.is_err() {
        abort_window(&inner).await;
    }
    {
        let mut window = inner.window.lock().expect("window mutex poisoned");
        window.phase = Phase::Idle;
        window.enrolled.clear();
        window.failed = None;
        window.epoch += 1;
    }
    inner.phase_changed.notify_waiters();
    match outcome {
        Ok(()) => {}
        Err(Abort::Retried) => debug!(
            target: "ruststream_rdkafka",
            pipeline = %inner.id,
            "EOS window aborted for a retried delivery; its sources seek back and the window \
             redelivers",
        ),
        Err(Abort::Failed(err)) => error!(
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

/// Commits the window: settle-wait, offsets into the transaction, commit. An error leaves the
/// transaction to the abort path.
async fn commit_window(inner: &PipelineInner) -> Result<(), Abort> {
    let sources = wait_settled(inner).await?;
    try_commit(inner, &sources).await?;
    Ok(())
}

/// Waits until every enrolled (topic, partition) has settled up to its enrolled offset, with
/// the publisher's transaction-timeout as the stall deadline. Returns the sources to commit.
async fn wait_settled(inner: &PipelineInner) -> Result<Vec<LiveSource>, Abort> {
    let deadline = Instant::now() + inner.publisher.deadline();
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
            () = sleep_until(deadline) => return Err(Abort::Failed(KafkaError::Publish(
                format!(
                    "EOS window stalled: {topic}[{partition}] did not settle up to offset \
                     {up_to} within the transaction deadline (a hung handler, or a delivery \
                     retried until then)",
                )
                .into(),
            ))),
        }
    }
}

/// Adds every source's settled positions (with its group metadata) to the transaction and
/// commits it.
async fn try_commit(inner: &PipelineInner, sources: &[LiveSource]) -> Result<(), KafkaError> {
    let mut sent = Vec::with_capacity(sources.len());
    for source in sources {
        let settled = source.tracker.settled();
        if settled.is_empty() {
            continue;
        }
        source.send_offsets(&inner.publisher, &settled).await?;
        sent.push((source, settled));
    }
    inner.publisher.commit().await?;
    for (source, settled) in sent {
        for settled in &settled {
            source.tracker.committed(settled);
        }
    }
    Ok(())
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

/// The abort path: take every enrolled partition back to the last offset this pipeline committed
/// (or the first one it was delivered), and abort the transaction, so the whole window
/// redelivers promptly instead of waiting for a rebalance.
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
    let mut reads = Vec::new();
    for source in &sources {
        reads.extend(
            enrolled
                .keys()
                .filter_map(|(topic, partition)| source.rewind(topic, *partition)),
        );
        reads.extend(source.tracker.take_repositioned());
    }
    inner
        .window
        .lock()
        .expect("window mutex poisoned")
        .supersede(reads);
    if let Err(err) = inner.publisher.abort().await {
        error!(
            target: "ruststream_rdkafka",
            error = %err,
            "EOS window abort failed; the transaction resolves by its broker-side timeout",
        );
    }
    // The abort refused or purged whatever was still being published. The next transaction
    // opens once those publishes returned, so none of them can reach it.
    let deadline = Instant::now() + inner.publisher.deadline();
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

/// Header carrying a transactional delivery's source coordinates through the reply path.
///
/// Stamped onto every incoming delivery of a `Commit::Transactional` subscription (the value is
/// `"{partition}:{offset}@{read}:{topic}"`, where `read` tells one read of the record from a
/// later one), relayed onto a publishing handler's reply by
/// [`EosReplies`], and consumed by the pipeline's [`Publisher`] impl to pair the reply with the
/// consumed offset. It is stripped from every outgoing publish, so it never reaches the wire.
pub const EOS_SOURCE_HEADER: &str = "kafka-eos-source";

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

fn decode_source(value: &str) -> Option<SourceOffset> {
    let mut parts = value.splitn(3, ':');
    let partition = parts.next()?.parse().ok()?;
    let offset = parts.next()?;
    let topic = parts.next()?;
    // Coordinates written by hand name the record alone.
    let (offset, read) = match offset.split_once('@') {
        Some((offset, read)) => (offset, Some(read.parse().ok()?)),
        None => (offset, None),
    };
    Some(SourceOffset::new(topic, partition, offset.parse().ok()?).read_in(read))
}

/// The [`PublishTransform`] relaying [`EOS_SOURCE_HEADER`] from the originating delivery onto
/// the reply, so the pipeline's [`Publisher`] impl can pair the reply with its consumed offset.
///
/// A replying handler over an exactly-once pipeline names it as the mount site's
/// transform step, right after the policy:
/// `b.include(enrich).out_reply(KafkaEosPublish::new("enrich-1")).transform(EosReplies)`. Every
/// reply then joins the pipeline's open window paired with its delivery's consumed offset,
/// making the publishing-handler form exactly-once end to end - the handler just returns the
/// value. The chain takes the codec the same way, with a `.codec(..)` step.
///
/// This works only for subscriptions in `Commit::Transactional` mode naming that pipeline's id
/// (they are what stamps the source coordinates being relayed); a reply from any other
/// subscription fails with a clear error. The `retry_after` deferred-republish fallback does not
/// apply to these replies either: a delayed copy would break the offset-record pairing.
///
/// Generic over the handler's context type, so bare handlers (no ctx parameter, no `Ctx`
/// extractors) work.
#[derive(Debug, Clone, Copy, Default)]
pub struct EosReplies;

// Generic over the per-record settings too: it writes none, so it mounts over the exactly-once
// pipeline and over any other Kafka publisher alike.
impl<C, Options> PublishTransform<ForReply<C>, Options> for EosReplies {
    // The coordinates come from the delivery being answered, and the destination is whatever the
    // reply already declares: this transform reads, it never names.
    type Destination = Reads;

    fn apply(
        &self,
        out: &mut Outgoing<'_>,
        _options: &mut Option<Options>,
        cx: &PublishContext<'_, C>,
    ) {
        if let Some(source) = cx.headers().get_shared(EOS_SOURCE_HEADER) {
            out.headers_mut()
                .insert(Str::from_static(EOS_SOURCE_HEADER), source);
        }
    }
}

/// A slot a handler writes into an exactly-once pipeline's open window through: each record
/// paired with the delivery it came from.
///
/// A handler bounds its slot `Out<impl EosWindow>` and the mount site attaches
/// [`KafkaEosPublish`]; the records join the window's transaction and become visible at its
/// commit, atomically with the source positions.
///
/// # Examples
///
/// ```
/// # #[cfg(feature = "json")]
/// # mod demo {
/// use ruststream::OutgoingMessage;
/// use ruststream_rdkafka::prelude::*;
/// # #[derive(serde::Deserialize)]
/// # struct Cart { id: u64, items: Vec<String> }
///
/// /// Splits a cart into one record per item, all committed with the cart's offset.
/// #[subscriber(KafkaTopic::new("carts").commit(Commit::Transactional("checkout-1".into())))]
/// async fn split(
///     cart: &Cart,
///     Ctx(source): Ctx<Source>,
///     Out(window): Out<impl EosWindow>,
/// ) -> HandlerOutcome {
///     for item in &cart.items {
///         let record = OutgoingMessage::new("cart-lines", item.as_bytes());
///         // A failed publish aborts the window, which redelivers the cart.
///         if window.publish_paired(&source, record, None).await.is_err() {
///             return HandlerOutcome::retry();
///         }
///     }
///     tracing::info!(cart.id, "split");
///     HandlerOutcome::ack()
/// }
///
/// fn app() -> impl App {
///     RustStream::new(AppInfo::new("checkout", "0.1.0")).with_broker(
///         KafkaBroker::new(["localhost:9092"]).default_group("checkout-svc"),
///         |b| {
///             b.include(split)
///                 .out(DefaultSlot, EosPublish::new("checkout-1"))
///                 .build()
///         },
///     )
/// }
/// # }
/// # fn main() {}
/// ```
#[diagnostic::on_unimplemented(
    message = "`{Self}` does not write into an exactly-once pipeline's window",
    note = "for an `Out<impl EosWindow, _>` slot, attach a `KafkaEosPublish` policy"
)]
pub trait EosWindow: Send + Sync {
    /// Publishes `msg` into the open window on behalf of the delivery at `source`, as
    /// [`EosPipeline::publish`] does.
    ///
    /// # Errors
    ///
    /// As [`EosPipeline::publish`].
    fn publish_paired<'msg>(
        &self,
        source: &SourceOffset,
        msg: OutgoingMessage<'msg>,
        options: Option<&KafkaOptions>,
    ) -> impl Future<Output = PublishOutcome<'msg, KafkaError, Lend>> + Send;
}

impl EosWindow for EosPipeline {
    fn publish_paired<'msg>(
        &self,
        source: &SourceOffset,
        msg: OutgoingMessage<'msg>,
        options: Option<&KafkaOptions>,
    ) -> impl Future<Output = PublishOutcome<'msg, KafkaError, Lend>> + Send {
        self.publish(source, msg, options)
    }
}

// The arena entry a handler's `Out` parameter binds, as for `PartitionLanes`: the entry's `Deref`
// reaches the wired pipeline, and this impl lets the slot satisfy the capability bound itself.
// The records leave through the pipeline, outside the slot's test capture.
impl<M, W, EncodeCodec, Pipe, Body> EosWindow for Slot<M, W, EncodeCodec, Pipe, Body>
where
    W: EosWindow,
    EncodeCodec: Send + Sync,
    Pipe: OutPipeline<W>,
{
    fn publish_paired<'msg>(
        &self,
        source: &SourceOffset,
        msg: OutgoingMessage<'msg>,
        options: Option<&KafkaOptions>,
    ) -> impl Future<Output = PublishOutcome<'msg, KafkaError, Lend>> + Send {
        (**self).publish_paired(source, msg, options)
    }
}

impl Publisher for EosPipeline {
    // The record goes out through the transactional publisher underneath, which reads the bytes.
    type Payload = Lend;
    type Error = KafkaError;
    type Options = KafkaOptions;

    /// Publishes a reply into the pipeline's open window, paired with the source coordinates
    /// the [`EOS_SOURCE_HEADER`] carries (stripped before the record is produced).
    ///
    /// # Errors
    ///
    /// Returns [`KafkaError::InvalidOptions`] when the header is missing or malformed - the
    /// originating subscription is not in `Commit::Transactional` mode for this pipeline, or
    /// the mount site left the [`EosReplies`] transform off the chain; otherwise as
    /// [`EosPipeline::publish`](EosPipeline::publish).
    ///
    /// # Cancel safety
    ///
    /// Not cancel safe: dropping the future may leave the record in the window's transaction.
    async fn publish<'msg>(
        &self,
        msg: OutgoingMessage<'msg>,
        options: Option<&Self::Options>,
    ) -> KafkaOutcome<'msg> {
        let Some(source) = msg
            .headers()
            .get_str(EOS_SOURCE_HEADER)
            .and_then(decode_source)
        else {
            return refused(
                KafkaError::InvalidOptions(
                    "an EOS reply carries no source coordinates: the subscription must be in \
                 `Commit::Transactional` mode for this pipeline, and the reply publisher must \
                 relay them (add the `EosReplies` transform to the mount site's chain, \
                 `.out_reply(KafkaEosPublish::new(id)).transform(EosReplies)`)"
                        .to_owned(),
                ),
                msg,
            );
        };
        // The reply is rebuilt without the coordinates, so the map the publish filled moves into
        // the record rather than being copied into it.
        let (topic, payload, mut headers) = msg.into_parts();
        let coordinates = headers.remove(EOS_SOURCE_HEADER);
        let stripped = OutgoingMessage::with_payload(topic, payload).with_headers(headers);
        self.publish(&source, stripped, options)
            .await
            .map_err(|failed| {
                // The message goes back the way it came, coordinates included, so a caller that
                // publishes it again reaches the same window.
                let (error, unsent) = failed.into_parts();
                let Some(unsent) = unsent else {
                    return PublishMessageError::new(error);
                };
                let (topic, payload, mut headers) = unsent.into_parts();
                if let Some(coordinates) = coordinates {
                    headers.insert(Str::from_static(EOS_SOURCE_HEADER), coordinates);
                }
                let restored = OutgoingMessage::with_payload(topic, payload).with_headers(headers);
                PublishMessageError::with_message(error, restored)
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn source_header_roundtrips_topics_with_colons() {
        let read = "7.1.4".parse().expect("a read position");
        let encoded = encode_source("orders:eu:v1", 3, 42, read);
        let decoded = decode_source(&encoded).expect("decodes");
        assert_eq!(decoded, SourceOffset::new("orders:eu:v1", 3, 42));
        assert_eq!(decoded.read, Some(read));
    }

    #[test]
    fn coordinates_written_by_hand_name_the_record_alone() {
        let decoded = decode_source("3:42:orders").expect("decodes");
        assert_eq!(decoded, SourceOffset::new("orders", 3, 42));
        assert_eq!(decoded.read, None);
    }

    #[test]
    fn malformed_source_headers_are_rejected() {
        for bad in [
            "",
            "3",
            "3:x:orders",
            "x:42:orders",
            "3:42@7:orders",
            "3:42@7.x.1:orders",
        ] {
            assert!(decode_source(bad).is_none(), "{bad:?} must not decode");
        }
    }

    #[test]
    fn the_policy_carries_the_pipeline_id_and_interval() {
        let policy = KafkaEosPublish::new("enrich-1").commit_interval(Duration::from_millis(250));
        assert_eq!(policy.id(), "enrich-1");
        assert_eq!(policy.interval, Duration::from_millis(250));
    }
}
