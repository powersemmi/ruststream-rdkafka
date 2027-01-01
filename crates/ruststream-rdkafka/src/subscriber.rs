//! The subscriber: a stream of Kafka deliveries from one topic subscription.

use std::convert::Infallible;
use std::fmt;
use std::future::Future;
use std::num::NonZeroUsize;
use std::pin::{Pin, pin};
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

#[cfg(feature = "schema-registry")]
use bytes::Bytes;
#[cfg(feature = "testing")]
use futures::future::Either;
use futures::{Stream, ready};
use rdkafka::consumer::Consumer as _;
use rdkafka::error::RDKafkaErrorCode;
use rdkafka::{ClientConfig, Offset};
#[cfg(feature = "schema-registry")]
use ruststream::IncomingMessage;
use ruststream::{BatchStream, BatchSubscriber, Seekable, Str, Subscriber};
use tracing::{debug, warn};

#[cfg(feature = "testing")]
use crate::batch::Arm;
use crate::batch::Refill;
use crate::broker::ConnState;
use crate::convert;
use crate::eos::{self, EOS_SOURCE_HEADER, encode_source};
use crate::error::KafkaError;
#[cfg(feature = "testing")]
use crate::in_process::Member;
use crate::message::keep_retry_count;
use crate::message::{KafkaMessage, Lane, Settlement};
use crate::pulse::Pulse;
use crate::record::{Cart, HeldRecord, LiveShared, Shared};
#[cfg(feature = "schema-registry")]
use crate::schema_registry::{SchemaPrefetch, SchemaRegistry};
use crate::seek::KafkaSeeker;
use crate::subscription::{Commit, LaneKey};
use crate::tracker::{Batch, CommitTracker, PartitionSlot, Rewind, TrackedConsumer};

/// Whether librdkafka is already retrying this error by itself, making a stream error item
/// noise rather than signal. The set is deliberately small and explicit; when in doubt, the
/// error is forwarded.
fn is_transient(err: &rdkafka::error::KafkaError) -> bool {
    // A subscribed topic that does not exist (yet): pending creation is routine when the
    // broker auto-creates topics, and librdkafka keeps refreshing metadata until it appears.
    err.rdkafka_error_code() == Some(RDKafkaErrorCode::UnknownTopicOrPartition)
}

/// How long the stream waits for librdkafka to move a partition back after an aborted
/// exactly-once window.
pub(crate) const SEEK_BACK_TIMEOUT: Duration = Duration::from_secs(5);

/// Where a delivery's topic name comes from.
///
/// A subscription over one literal topic knows the answer before its first record, so its
/// deliveries read the name the subscription's shared block holds and carry none of their own.
/// Reading it back out of librdkafka
/// costs a `CStr` walk and a UTF-8 validation of the same bytes on every delivery, and answers
/// what the descriptor said.
#[derive(Debug)]
pub(crate) enum DeliveredTopic {
    /// Every record of this subscription comes from this topic: one literal name, or the topic
    /// whose partitions were assigned by hand.
    One(Str),
    /// Several names or a pattern: only the record knows which topic it came from. The last one
    /// is kept because a fetch hands a consumer one topic's records at a time, so a whole run
    /// answers without minting the name again.
    PerRecord(Option<Str>),
}

impl DeliveredTopic {
    /// The name the subscription's shared block holds: its one topic, or, when the records name
    /// their own, the name the subscription was declared with.
    fn shared(&self, declared: &str) -> Str {
        match self {
            Self::One(name) => name.clone(),
            Self::PerRecord(_) => Str::from(declared),
        }
    }

    /// The name a delivery carries itself: none when the subscription reads one topic, whose
    /// name the shared block holds; otherwise the record's topic, as the shared string every
    /// delivery of that topic carries.
    // Follows `map_delivery` into the stream, which would otherwise leave it a call.
    #[allow(clippy::inline_always)]
    #[inline(always)]
    fn own(&mut self, record: &HeldRecord) -> Option<Str> {
        let Self::PerRecord(last) = self else {
            return None;
        };
        let name = record.topic();
        if let Some(known) = last
            && &**known == name
        {
            return Some(known.clone());
        }
        let minted = Str::from(name);
        *last = Some(minted.clone());
        Some(minted)
    }
}

/// A consumer-group member on one topic, yielding [`KafkaMessage`] deliveries.
///
/// Created by subscribing a [`KafkaTopic`](crate::KafkaTopic) descriptor (or a bare topic name)
/// through [`KafkaBroker`](crate::KafkaBroker). The subscriber owns a dedicated librdkafka
/// consumer; dropping it closes the consumer, which leaves the group and (under auto-commit)
/// commits the final stored position. Under `Commit::Tracked` each in-flight delivery keeps
/// the consumer alive, so the close happens once the last outstanding message settles or
/// drops - do not rely on subscriber drop as an immediate group-departure barrier.
///
/// Back-pressure: polling the stream is what drives the consumer, so consuming slower simply
/// fetches slower; librdkafka's own fetch queue bounds (`queued.max.messages.kbytes` and
/// friends, settable through [`KafkaTopic::config`](crate::KafkaTopic::config)) cap local
/// buffering.
///
/// # Examples
///
/// A handler whose payload parameter is a slice reads batches, and the mount site names the
/// largest one it accepts. A batch is one delivery plus what librdkafka has already fetched, so
/// it is often smaller than that size:
///
/// ```
/// # #[cfg(feature = "json")]
/// # mod demo {
/// use ruststream_rdkafka::prelude::*;
/// use serde::Deserialize;
///
/// #[derive(Deserialize)]
/// struct Event {
///     id: u64,
/// }
///
/// #[subscriber(KafkaTopic::new("events").group("indexer").commit(Commit::Tracked))]
/// async fn index(events: &[Event]) -> HandlerOutcome {
///     tracing::info!(count = events.len(), "indexing");
///     HandlerOutcome::ack()
/// }
///
/// fn app() -> RustStream {
///     RustStream::new(AppInfo::new("indexer", "0.1.0")).with_broker(
///         KafkaBroker::new(["localhost:9092"]),
///         |b| {
///             b.include(index.batch(nonzero!(500usize)))
///         },
///     )
/// }
/// # }
/// # fn main() {}
/// ```
pub struct KafkaSubscriber {
    /// What the subscription reads through.
    source: Source,
    topic: String,
    /// Where a delivery's topic name comes from; see [`DeliveredTopic`].
    delivered_topic: DeliveredTopic,
    commit: Commit,
    tracker: Arc<CommitTracker>,
    lane_key: LaneKey,
    /// Minted once, when the subscription opens. The shared block every delivery reaches holds
    /// the same handle, so a handler's context hands it out without a count of its own.
    seeker: Arc<KafkaSeeker>,
    #[cfg(feature = "schema-registry")]
    schema_registry: Option<SchemaRegistry>,
    #[cfg(feature = "schema-registry")]
    schema_prefetch: Option<SchemaPrefetch>,
    /// Whether the subscriber is inside an episode of transient consume errors; the first
    /// error of an episode warns, repeats are debug, recovery closes the episode.
    in_transient_episode: bool,
    /// The blocks exactly-once batches say what they hold in, written over once nothing else
    /// holds one.
    blocks: Vec<Batch>,
    /// When the consumer is next owed a poll while a handed-back delivery waits.
    pulse: Pulse,
}

/// How many blocks a subscription keeps to write over. With more held at once, by batches in flight
/// or by stored positions, each further batch allocates its own.
const KEPT_BLOCKS: usize = 32;

/// What a subscription reads through: its librdkafka consumer, or, under the `testing` feature,
/// its member of the in-process cluster.
///
/// Without the feature there is one variant, so the type is the cart itself and every `match` on
/// it is irrefutable.
enum Source {
    Kafka(Cart),
    #[cfg(feature = "testing")]
    InProcess(Arc<Member>, Arc<Shared>),
}

#[cfg(not(feature = "testing"))]
const _: () = assert!(size_of::<Source>() == size_of::<Cart>());

impl KafkaSubscriber {
    pub(crate) fn new(
        consumer: Arc<TrackedConsumer>,
        topic: String,
        delivered_topic: DeliveredTopic,
        commit: Commit,
        tracker: Arc<CommitTracker>,
        lane_key: LaneKey,
        connection: Arc<ConnState>,
    ) -> Self {
        let seeker = Arc::new(KafkaSeeker::new(
            Arc::clone(&consumer),
            Arc::clone(&tracker),
            connection,
            Str::from(topic.as_str()),
        ));
        let cart = Arc::new(LiveShared {
            consumer,
            shared: Arc::new(Shared::new(
                Arc::clone(&tracker),
                Arc::clone(&seeker),
                delivered_topic.shared(&topic),
            )),
        });
        Self {
            source: Source::Kafka(cart),
            topic,
            delivered_topic,
            commit,
            tracker,
            lane_key,
            seeker,
            #[cfg(feature = "schema-registry")]
            schema_registry: None,
            #[cfg(feature = "schema-registry")]
            schema_prefetch: None,
            in_transient_episode: false,
            blocks: Vec::new(),
            pulse: Pulse::from_config(&ClientConfig::new()),
        }
    }

    /// A subscription reading through its member of the in-process cluster.
    #[cfg(feature = "testing")]
    pub(crate) fn in_process(
        member: Arc<Member>,
        topic: String,
        delivered_topic: DeliveredTopic,
        commit: Commit,
        tracker: Arc<CommitTracker>,
        lane_key: LaneKey,
        connection: Arc<ConnState>,
    ) -> Self {
        let seeker = Arc::new(KafkaSeeker::in_process(
            Arc::clone(&member),
            connection,
            Str::from(topic.as_str()),
        ));
        let shared = Arc::new(Shared::new(
            Arc::clone(&tracker),
            Arc::clone(&seeker),
            delivered_topic.shared(&topic),
        ));
        Self {
            source: Source::InProcess(member, shared),
            topic,
            delivered_topic,
            commit,
            tracker,
            lane_key,
            seeker,
            #[cfg(feature = "schema-registry")]
            schema_registry: None,
            #[cfg(feature = "schema-registry")]
            schema_prefetch: None,
            in_transient_episode: false,
            blocks: Vec::new(),
            pulse: Pulse::from_config(&ClientConfig::new()),
        }
    }

    /// Takes the pulse of the consumer's own configuration.
    pub(crate) fn with_pulse(mut self, pulse: Pulse) -> Self {
        self.pulse = pulse;
        self
    }

    #[cfg(feature = "schema-registry")]
    pub(crate) fn with_schema_registry(mut self, registry: Option<SchemaRegistry>) -> Self {
        self.schema_registry = registry;
        self
    }

    #[cfg(feature = "schema-registry")]
    pub(crate) fn with_schema_prefetch(mut self, prefetch: Option<SchemaPrefetch>) -> Self {
        self.schema_prefetch = prefetch;
        self
    }

    /// Logs a transient consume error: one warning when the episode starts (the signal a
    /// human acts on in monitoring), debug for the repeats.
    fn note_transient(&mut self, err: &rdkafka::error::KafkaError) {
        Self::note_transient_in(&mut self.in_transient_episode, &self.topic, err);
    }

    /// [`note_transient`](Self::note_transient) over the fields it takes, for a caller that holds
    /// another part of the subscriber.
    fn note_transient_in(in_episode: &mut bool, topic: &str, err: &rdkafka::error::KafkaError) {
        if *in_episode {
            debug!(
                target: "ruststream_rdkafka",
                topic = %topic,
                error = %err,
                "transient consume error (repeat)",
            );
        } else {
            *in_episode = true;
            warn!(
                target: "ruststream_rdkafka",
                topic = %topic,
                error = %err,
                "transient consume error; librdkafka keeps retrying",
            );
        }
    }

    /// Polls Kafka where a handed-back delivery is due to be served (see
    /// [`pulse`](crate::pulse)): with nothing read ahead, the record the poll brings becomes the
    /// one read ahead; with one read ahead already, the assignment is paused for the poll, and
    /// only once a period. Returns the error the stream has to yield, if any.
    fn poll_while_retried(&mut self, cart: &Cart) -> Option<rdkafka::error::KafkaError> {
        // One whose partition moved since is dropped here, and its place is free.
        let held = self
            .tracker
            .attention
            .take_ahead()
            .filter(KafkaMessage::is_current);
        let has_room = held.is_none();
        if let Some(held) = held {
            self.tracker.attention.read_ahead(held);
            if !self.pulse.due(Instant::now()) {
                return None;
            }
        }
        let mut passed_over = |err: &rdkafka::error::KafkaError| {
            let transient = is_transient(err);
            if transient {
                Self::note_transient_in(&mut self.in_transient_episode, &self.topic, err);
            }
            transient
        };
        let polled = if has_room {
            self.pulse.read(cart, &mut passed_over)
        } else {
            self.pulse
                .poll_paused(cart, &mut passed_over)
                .map(|()| None)
        };
        match polled {
            Ok(Some(record)) => {
                self.note_recovered();
                // Mapped at once, so it belongs to the read position it was read under.
                if let Some(delivery) = self.map_delivery(record) {
                    self.tracker.attention.read_ahead(delivery);
                }
                None
            }
            Ok(None) => None,
            Err(err) => Some(err),
        }
    }

    /// Closes a transient-error episode once deliveries flow again.
    fn note_recovered(&mut self) {
        if self.in_transient_episode {
            self.in_transient_episode = false;
            debug!(
                target: "ruststream_rdkafka",
                topic = %self.topic,
                "recovered from transient consume errors",
            );
        }
    }

    /// The cart a subscription over librdkafka reads through, for the keeper that polls it
    /// before its stream starts (see `startup`).
    pub(crate) fn cart(&self) -> Cart {
        match &self.source {
            Source::Kafka(cart) => Arc::clone(cart),
            #[cfg(feature = "testing")]
            Source::InProcess(..) => unreachable!("an in-process subscription is never kept"),
        }
    }

    /// The topic this subscriber consumes.
    #[must_use]
    pub fn topic(&self) -> &str {
        &self.topic
    }

    /// The registry middleware over one delivery of a batch, as the stream runs it over each
    /// delivery (see [`finish_delivery`]): the schema prefetch reads the envelope, then a framed
    /// payload is transcoded to plain JSON, so handlers and the default codec see JSON
    /// regardless of the wire format. A no-op without an attached registry or prefetch.
    ///
    /// The prefetch runs on every delivery, as the single stream runs it: a registry codec
    /// decodes from the cache alone, so a writer schema the subscription has not met yet is
    /// resolved here or the delivery fails to decode.
    #[cfg(feature = "schema-registry")]
    async fn finish_in_place(&self, item: &mut KafkaMessage) {
        if let Some(prefetch) = &self.schema_prefetch {
            prefetch.warm_delivery(IncomingMessage::payload(item)).await;
        }
        if let Some(registry) = &self.schema_registry
            && let Some(json) = registry
                .incoming_to_json(IncomingMessage::payload(item))
                .await
        {
            item.replace_payload(Bytes::from(json));
        }
    }

    /// Gives the first delivery of an exactly-once batch what the batch holds, so a publish on
    /// behalf of it covers every record.
    fn record_batch(&mut self, batch: &mut [KafkaMessage]) {
        if !matches!(self.commit, Commit::Transactional(_)) {
            return;
        }
        // A block nothing else holds is written over, so a warm subscription allocates none.
        let free = self
            .blocks
            .iter_mut()
            .position(|block| Arc::get_mut(block).is_some());
        let mut own;
        let block = match free {
            Some(at) => &mut self.blocks[at],
            None if self.blocks.len() < KEPT_BLOCKS => {
                let at = self.blocks.len();
                self.blocks.push(Batch::default());
                &mut self.blocks[at]
            }
            None => {
                own = Batch::default();
                &mut own
            }
        };
        let parts = Arc::get_mut(block).expect("nothing else holds this block");
        let records = batch.iter().filter_map(KafkaMessage::transactional_record);
        self.tracker.record_batch(parts, records);
        if let Some(first) = batch.first_mut() {
            first.head_batch(Arc::clone(block));
        }
    }

    /// Settles a record given up under exactly-once commits, which reaches no handler.
    // Kept out of `map_delivery`, which every commit mode runs for every record.
    #[cold]
    #[inline(never)]
    fn pass_over(&self, slot: PartitionSlot, topic: &str, partition: i32, offset: i64) {
        let settled: Result<(), Infallible> =
            self.tracker
                .settle_with(slot, offset, |_position, _target| Ok(()));
        settled.expect("no-op store cannot fail");
        debug!(
            target: "ruststream_rdkafka",
            topic = %topic,
            partition,
            offset,
            "passed over a record dropped after its publish failed",
        );
    }

    /// Turns a fetched record into a delivery. The record travels into the delivery whole: what
    /// is read here is what a delivery cannot answer from the record later, or what a later read
    /// could no longer see.
    ///
    /// `None` for a record given up under exactly-once commits: it is settled here and reaches
    /// no handler.
    // Inlined into the stream: returned through a call, the delivery is moved once more.
    #[allow(clippy::inline_always)]
    #[inline(always)]
    fn map_delivery(&mut self, record: HeldRecord) -> Option<KafkaMessage> {
        // Minted once per topic and shared from here on: the delivery carries it, and the
        // tracker opens this partition's slot under it.
        let own_topic = self.delivered_topic.own(&record);
        let topic = record.shared().topic(own_topic.as_ref());
        let partition = record.partition();
        let offset = record.offset();
        // The headers stay unread unless the delivery is asked for them - except under
        // transactional commits, where the source coordinates ride them so a reply can be paired
        // with the offset it answers (see `EosReplies`).
        let headers = OnceLock::new();
        // The generation is captured here, where the delivery is pulled, never where it settles:
        // that is what lets a reposition landing in between tell a delivery of the replaced read
        // position apart from one the new position produced.
        let settlement = match &self.commit {
            Commit::Auto => Settlement::Advisory,
            Commit::Tracked => Settlement::Tracked {
                slot: self.tracker.delivered(topic, partition, offset),
            },
            Commit::Transactional(_) => {
                let (slot, retried, given_up) =
                    self.tracker.delivered_retried(topic, partition, offset);
                if given_up {
                    self.pass_over(slot, topic, partition, offset);
                    return None;
                }
                let mut map = convert::headers_from_message(&record);
                if let Some(kept) = retried {
                    keep_retry_count(&mut map, kept);
                }
                map.insert(
                    Str::from_static(EOS_SOURCE_HEADER),
                    encode_source(topic, partition, offset, self.tracker.read_position(slot)),
                );
                headers.set(map).expect("the cell was just created");
                Settlement::Transactional { slot, batch: None }
            }
        };
        // The key itself is not built here: a subscription with no keyed lanes is never asked
        // for one, and both forms answer out of what the delivery already holds.
        let lane = match self.lane_key {
            LaneKey::RecordKey => Lane::RecordKey,
            LaneKey::Partition => Lane::Partition(OnceLock::new()),
        };
        Some(KafkaMessage::new(
            record, headers, own_topic, partition, offset, settlement, lane,
        ))
    }
}

impl Drop for KafkaSubscriber {
    /// Releases the deliveries handed back to this subscription and not delivered again: each one
    /// holds the consumer open, and the group hands their records to the partition's next owner.
    fn drop(&mut self) {
        self.tracker.attention.close();
        // Ahead of the consumer's release below: the commit needs it in the group.
        eos::farewell(&self.tracker, &self.commit, &self.topic);
        // A subscription closed before its stream started leaves the group rather than being
        // kept in it.
        match &self.source {
            Source::Kafka(cart) => cart.consumer.context().startup.release(),
            #[cfg(feature = "testing")]
            Source::InProcess(..) => {}
        }
    }
}

impl fmt::Debug for KafkaSubscriber {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KafkaSubscriber")
            .field("topic", &self.topic)
            .field("commit", &self.commit)
            .finish_non_exhaustive()
    }
}

impl Subscriber for KafkaSubscriber {
    type Message = KafkaMessage;
    type Error = KafkaError;

    const DELIVERS_BATCHES: bool = true;

    /// Streams deliveries as they arrive; the stream yields an error item when the consumer
    /// fails (it does not end on its own - drop the subscriber to leave the group).
    ///
    /// Errors librdkafka is already retrying by itself are not forwarded as stream items:
    /// today that is exactly `UnknownTopicOrPartition` (a subscribed topic pending creation).
    /// Such an episode surfaces as one warning when it starts - the monitoring signal to act
    /// on - with debug lines for the repeats and for the recovery, so a topic that appears
    /// late (broker auto-creation, provisioning races) recovers without flooding the dispatch
    /// error log, while a topic that never appears leaves the warning standing. Everything
    /// else is forwarded.
    ///
    /// # Cancel safety
    ///
    /// Polling is cancel safe (the underlying `recv` is documented cancellation safe, so no
    /// delivery is lost by dropping the stream between polls), and the stream can be re-created
    /// by calling `stream` again: deliveries buffer in the consumer, not in the returned stream.
    fn stream(&mut self) -> impl Stream<Item = Result<Self::Message, Self::Error>> + Send + '_ {
        // Cloned once per stream and never per delivery: a wait owns the handles it needs, so
        // it borrows nothing from the stream that holds it.
        let cart = match &self.source {
            Source::Kafka(cart) => Arc::clone(cart),
            #[cfg(feature = "testing")]
            Source::InProcess(member, shared) => {
                let (member, shared) = (Arc::clone(member), Arc::clone(shared));
                return Either::Right(in_process::stream(self, member, shared));
            }
        };
        cart.consumer
            .context()
            .startup
            .hand_over(&cart.consumer, &self.tracker);
        let stream = KafkaStream {
            #[cfg(feature = "schema-registry")]
            registry: self.schema_registry.clone(),
            #[cfg(feature = "schema-registry")]
            prefetch: self.schema_prefetch.clone(),
            #[cfg(feature = "schema-registry")]
            finishing: None,
            tracker: Arc::clone(&self.tracker),
            sub: self,
            cart,
            waiting: None,
        };
        #[cfg(feature = "testing")]
        let stream = Either::Left(stream);
        stream
    }
}

/// The stream [`KafkaSubscriber::stream`] hands out.
///
/// Written out rather than unfolded from a closure: a combinator carries the delivery out of a
/// future's output, through a tuple and into the stream's own return, and this type is 216 bytes,
/// so the compiler moved it three times per message before the caller ever saw it.
pub(crate) struct KafkaStream<'a> {
    sub: &'a mut KafkaSubscriber,
    /// Held here for the one question every turn asks it, whether anything waits ahead of the
    /// fetch queue (see [`Attention`](crate::attention::Attention)).
    tracker: Arc<CommitTracker>,
    cart: Cart,
    /// The wait, kept across polls for as long as the fetch queue stays dry: the registration
    /// `recv` makes with the consumer's queue dies with the future that made it, so re-arming it
    /// per poll would drop the wakeup it was waiting for. Boxed because an `async fn` future
    /// cannot be named, and built once per idle episode - a subscription keeping up with its
    /// topic never reaches it.
    waiting: Option<Pin<Box<dyn Future<Output = ColdTurn> + Send>>>,
    /// The registry middleware, held here rather than reached through the subscriber, so the
    /// future below owns what it reads.
    #[cfg(feature = "schema-registry")]
    registry: Option<SchemaRegistry>,
    #[cfg(feature = "schema-registry")]
    prefetch: Option<SchemaPrefetch>,
    /// The registry's own async step, for the deliveries that have one. A subscription with no
    /// registry attached never builds it.
    #[cfg(feature = "schema-registry")]
    finishing: Option<Pin<Box<dyn Future<Output = KafkaMessage> + Send>>>,
}

/// What one turn of the cold path resolved to.
enum ColdTurn {
    /// A record the wait took, or what the consumer reported instead of one.
    Record(Result<HeldRecord, rdkafka::error::KafkaError>),
    /// Something waits ahead of the fetch queue (a requeued delivery, a start failure); the top
    /// of the next turn serves it.
    Woken,
}

/// Waits for a record, or for something left ahead of the fetch queue: a delivery handed back
/// with `nack(true)`, or a start position the rebalance could not apply.
///
/// The waiter is enabled before the flag is read, so what lands between the two wakes this wait
/// instead of being missed - which is what makes it reach a subscription whose topic may never
/// deliver anything.
///
/// # Cancel safety
///
/// Cancel safe: dropping this future before it resolves takes no record.
async fn cold_turn(tracker: Arc<CommitTracker>, cart: Cart) -> ColdTurn {
    let mut woken = pin!(tracker.attention.waiter());
    woken.as_mut().enable();
    if tracker.attention.raised() {
        return ColdTurn::Woken;
    }
    tokio::select! {
        biased;
        () = woken => ColdTurn::Woken,
        received = HeldRecord::next(&cart) => ColdTurn::Record(received),
    }
}

/// One thing served ahead of the fetch queue.
enum Ahead {
    /// A delivery handed back with `nack(true)`.
    Returned(KafkaMessage),
    /// The record read ahead, a delivery the registry middleware has not seen.
    Read(KafkaMessage),
    Failed(KafkaError),
}

/// What waits ahead of the fetch queue, once the flag says something does: a start failure
/// first, then a delivery handed back with `nack(true)`, then the record read ahead. A delivery
/// whose partition moved since (a seek, a revoke, an aborted window) is released instead, since
/// the replay or the partition's next owner delivers its record.
///
/// Partitions an aborted exactly-once window has to read again are moved back here, through
/// `seek`: between two pulls of the one stream that reads them, so no record of the old position
/// is taken for one of the replay.
fn attended(
    tracker: &CommitTracker,
    seek: impl Fn(&Rewind) -> Result<(), KafkaError>,
    poll: impl FnOnce() -> Option<rdkafka::error::KafkaError>,
) -> Option<Ahead> {
    if let Some(err) = tracker.attention.take_start_failure() {
        return Some(Ahead::Failed(err));
    }
    if tracker.attention.take_rewind() {
        for rewind in tracker.rewinds() {
            match seek(&rewind) {
                Ok(()) => tracker.rewound(&rewind),
                // A revoked partition cannot seek, and its new owner resumes from the committed
                // offset on its own. Any other partition stays marked, which keeps its records
                // from settling and asks for the seek again with the next one it delivers.
                Err(err) => warn!(
                    target: "ruststream_rdkafka",
                    topic = %rewind.topic,
                    partition = rewind.partition,
                    offset = rewind.offset,
                    error = %err,
                    "seek-back after an aborted EOS window failed",
                ),
            }
        }
    }
    // Before a handed-back delivery goes out again; a poll that sees its partition revoked
    // releases it below.
    if tracker.attention.has_requeued()
        && let Some(err) = poll()
    {
        return Some(Ahead::Failed(KafkaError::consume(err)));
    }
    while let Some(delivery) = tracker.attention.take_requeued() {
        if let Some(delivery) = still_wanted(delivery) {
            return Some(Ahead::Returned(delivery));
        }
    }
    tracker
        .attention
        .take_ahead()
        .and_then(still_wanted)
        .map(Ahead::Read)
}

/// A delivery that waited ahead of the fetch queue, if it is still to be handled. One whose
/// partition moved is dropped, and one whose record was given up while it waited is settled.
fn still_wanted(delivery: KafkaMessage) -> Option<KafkaMessage> {
    if !delivery.is_current() {
        return None;
    }
    if delivery.given_up() {
        // Infallible under exactly-once commits, the only mode that gives a record up.
        let _ = delivery.settle();
        return None;
    }
    Some(delivery)
}

/// Fills a batch that opened with a handed-back delivery with the others that wait, up to its
/// size, and then with the record read ahead: what was handed back goes before anything new, so
/// a new record joins the batch only once none of them is left.
fn gather_handed_back(tracker: &CommitTracker, batch: &mut Vec<KafkaMessage>, size: usize) {
    while batch.len() < size
        && let Some(delivery) = tracker.attention.take_requeued()
    {
        batch.extend(still_wanted(delivery));
    }
    if batch.len() < size
        && let Some(delivery) = tracker.attention.take_ahead()
    {
        batch.extend(still_wanted(delivery));
    }
}

/// Moves one partition of a live consumer back, after an aborted exactly-once window.
fn seek_back(cart: &Cart, rewind: &Rewind) -> Result<(), KafkaError> {
    cart.consumer
        .seek(
            &rewind.topic,
            rewind.partition,
            Offset::Offset(rewind.offset),
            SEEK_BACK_TIMEOUT,
        )
        .map_err(KafkaError::consume)
}

/// Runs the registry middleware over a delivery.
///
/// The prefetch first: it reads the envelope, which the transcode would have replaced with a
/// JSON document. The two are alternatives anyway.
#[cfg(feature = "schema-registry")]
async fn finish_delivery(
    registry: Option<SchemaRegistry>,
    prefetch: Option<SchemaPrefetch>,
    mut item: KafkaMessage,
) -> KafkaMessage {
    if let Some(prefetch) = &prefetch {
        prefetch
            .warm_delivery(IncomingMessage::payload(&item))
            .await;
    }
    if let Some(registry) = &registry
        && let Some(json) = registry
            .incoming_to_json(IncomingMessage::payload(&item))
            .await
    {
        item.replace_payload(Bytes::from(json));
    }
    item
}

impl KafkaStream<'_> {
    /// Hands the delivery on, through the registry middleware when one is attached. `Pending`
    /// where there is nothing to hand yet: the middleware is at work, or the record was given up.
    fn deliver(&mut self, record: HeldRecord) -> Poll<Option<Result<KafkaMessage, KafkaError>>> {
        self.sub.note_recovered();
        self.sub
            .map_delivery(record)
            .map_or(Poll::Pending, |item| self.hand_on(item))
    }

    /// [`deliver`](Self::deliver) for a delivery already mapped.
    // Without the registry there is no middleware to run, and the stream is left untouched.
    #[cfg_attr(
        not(feature = "schema-registry"),
        allow(clippy::unused_self, clippy::needless_pass_by_ref_mut)
    )]
    fn hand_on(&mut self, item: KafkaMessage) -> Poll<Option<Result<KafkaMessage, KafkaError>>> {
        #[cfg(feature = "schema-registry")]
        if self.registry.is_some() || self.prefetch.is_some() {
            self.finishing = Some(Box::pin(finish_delivery(
                self.registry.clone(),
                self.prefetch.clone(),
                item,
            )));
            return Poll::Pending;
        }
        Poll::Ready(Some(Ok(item)))
    }
}

impl Stream for KafkaStream<'_> {
    type Item = Result<KafkaMessage, KafkaError>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        loop {
            #[cfg(feature = "schema-registry")]
            if let Some(finishing) = &mut this.finishing {
                let item = ready!(finishing.as_mut().poll(cx));
                this.finishing = None;
                return Poll::Ready(Some(Ok(item)));
            }
            // What waits ahead of the fetch queue preempts it: a start position the rebalance
            // could not apply (a subscription that was not opened where it was asked must not
            // pass for a working one), then a delivery handed back with `nack(true)`.
            if this.tracker.attention.raised()
                && let Some(served) = attended(
                    &this.tracker,
                    |rewind| seek_back(&this.cart, rewind),
                    || this.sub.poll_while_retried(&this.cart),
                )
            {
                match served {
                    Ahead::Returned(delivery) => return Poll::Ready(Some(Ok(delivery))),
                    Ahead::Failed(err) => return Poll::Ready(Some(Err(err))),
                    Ahead::Read(delivery) => {
                        if let Poll::Ready(item) = this.hand_on(delivery) {
                            return Poll::Ready(item);
                        }
                        continue;
                    }
                }
            }
            if let Some(waiting) = &mut this.waiting {
                let turn = ready!(waiting.as_mut().poll(cx));
                this.waiting = None;
                match turn {
                    // The waiter fired: the flag is read at the top of the next turn.
                    ColdTurn::Woken => continue,
                    ColdTurn::Record(Ok(record)) => {
                        if let Poll::Ready(item) = this.deliver(record) {
                            return Poll::Ready(item);
                        }
                        continue;
                    }
                    ColdTurn::Record(Err(err)) if is_transient(&err) => {
                        this.sub.note_transient(&err);
                        continue;
                    }
                    ColdTurn::Record(Err(err)) => {
                        return Poll::Ready(Some(Err(KafkaError::consume(err))));
                    }
                }
            }
            // A record already fetched needs no waiter: the failure flag above is sticky, so it
            // is read on the turn that finds nothing to deliver.
            match HeldRecord::ready(&this.cart) {
                Some(Ok(record)) => {
                    if let Poll::Ready(item) = this.deliver(record) {
                        return Poll::Ready(item);
                    }
                }
                Some(Err(err)) if is_transient(&err) => this.sub.note_transient(&err),
                Some(Err(err)) => return Poll::Ready(Some(Err(KafkaError::consume(err)))),
                // Nothing fetched, so the wait begins on the next turn of this loop.
                None => {
                    this.waiting = Some(Box::pin(cold_turn(
                        Arc::clone(&this.tracker),
                        Arc::clone(&this.cart),
                    )));
                }
            }
        }
    }
}

impl Seekable for KafkaSubscriber {
    type Seeker = KafkaSeeker;

    /// Hands out a handle for repositioning this subscription; see [`KafkaSeeker`] for the
    /// scope of a seek and what a rebalance does to it.
    fn seeker(&self) -> Self::Seeker {
        KafkaSeeker::clone(&self.seeker)
    }
}

impl BatchSubscriber for KafkaSubscriber {
    type Batch = Vec<KafkaMessage>;

    /// Streams non-empty batches natively: each waits for one delivery, then drains what
    /// librdkafka has already fetched, up to `size` messages in total. The batch never carries
    /// more than the registration's `batch(n)` asked for, and carries fewer whenever the fetch
    /// queue holds less; how much librdkafka keeps queued locally stays a consumer setting
    /// (`queued.max.messages.kbytes` and friends, settable through
    /// [`KafkaTopic::config`](crate::KafkaTopic::config)). A consumer error inside an open batch
    /// yields the batch first; the error (if it persists) surfaces on the next poll.
    ///
    /// # Cancel safety
    ///
    /// Same guarantees as [`Subscriber::stream`]: cancel safe between polls, no delivery is
    /// lost by dropping the stream.
    fn batches(
        &mut self,
        size: NonZeroUsize,
    ) -> impl BatchStream<Self::Batch, Error = <Self as Subscriber>::Error> + Send + '_ {
        let size = size.get();
        // The stream's own buffer, allocated once per stream: it alternates with the slot the
        // runtime lends, so no batch allocates (see `batch`).
        let buffer = Vec::with_capacity(size);
        // See `stream`: the consumer is held beside the subscriber, not through it.
        let cart = match &self.source {
            Source::Kafka(cart) => Arc::clone(cart),
            #[cfg(feature = "testing")]
            Source::InProcess(member, shared) => {
                let (member, shared) = (Arc::clone(member), Arc::clone(shared));
                return Arm::InProcess {
                    stream: in_process::batches(self, member, shared, size, buffer),
                };
            }
        };
        cart.consumer
            .context()
            .startup
            .hand_over(&cart.consumer, &self.tracker);
        let tracker = Arc::clone(&self.tracker);
        // The size rides the state: an async closure that captured it could not be called again.
        let batches = Refill::new(
            (self, tracker, cart, size),
            buffer,
            async move |(sub, tracker, cart, size), mut batch: Vec<KafkaMessage>| {
                // Wait for the batch's first delivery, or for what waits ahead of the fetch
                // queue - see `stream` for why the wait is a select and not a check.
                let (first, handed_back) = loop {
                    let woken = tracker.attention.waiter();
                    let waiting = if tracker.attention.raised() {
                        attended(
                            &tracker,
                            |rewind| seek_back(&cart, rewind),
                            || sub.poll_while_retried(&cart),
                        )
                    } else {
                        None
                    };
                    match waiting {
                        Some(Ahead::Returned(delivery)) => break (delivery, true),
                        Some(Ahead::Read(delivery)) => break (delivery, false),
                        Some(Ahead::Failed(err)) => {
                            drop(woken);
                            return (Some(Err(err)), (sub, tracker, cart, size), batch);
                        }
                        None => {}
                    }
                    let received = tokio::select! {
                        biased;
                        () = woken => continue,
                        received = HeldRecord::next(&cart) => received,
                    };
                    match received {
                        Ok(record) => {
                            if let Some(delivery) = sub.map_delivery(record) {
                                break (delivery, false);
                            }
                        }
                        Err(err) if is_transient(&err) => sub.note_transient(&err),
                        Err(err) => {
                            let failed = Some(Err(KafkaError::consume(err)));
                            return (failed, (sub, tracker, cart, size), batch);
                        }
                    }
                };
                sub.note_recovered();

                batch.push(first);
                if handed_back {
                    gather_handed_back(&tracker, &mut batch, size);
                }
                // Drain what is already fetched, stopping at the batch size; recv is cancel safe,
                // so dropping the probe future loses nothing.
                while batch.len() < size {
                    let Some(result) = HeldRecord::ready(&cart) else {
                        break;
                    };
                    match result {
                        Ok(record) => batch.extend(sub.map_delivery(record)),
                        Err(err) if is_transient(&err) => sub.note_transient(&err),
                        // Yield what was collected; a persistent error re-surfaces on the next
                        // batch's first recv.
                        Err(_) => break,
                    }
                }
                sub.record_batch(&mut batch);
                #[cfg(feature = "schema-registry")]
                for item in &mut batch {
                    sub.finish_in_place(item).await;
                }
                (Some(Ok(())), (sub, tracker, cart, size), batch)
            },
        );
        #[cfg(feature = "testing")]
        let batches = Arm::Live { stream: batches };
        batches
    }
}

/// The in-process arm of the subscriber: the same deliveries, fetched from the subscription's
/// member of the in-process cluster.
#[cfg(feature = "testing")]
mod in_process {
    use std::sync::Arc;

    use futures::Stream;
    use ruststream::BatchStream;

    use super::{Ahead, KafkaSubscriber, attended, gather_handed_back};
    use crate::batch::Refill;
    use crate::error::KafkaError;
    use crate::in_process::{InProcessRecord, Member};
    use crate::message::KafkaMessage;
    use crate::record::{HeldRecord, Shared};
    use crate::tracker::CommitTracker;

    /// What one wait of the in-process stream resolved to.
    enum Turn {
        /// What waited ahead of the member's records (see [`attended`]).
        Attended(Result<KafkaMessage, KafkaError>),
        /// A record the member fetched, or what it reported instead.
        Fetched(Result<InProcessRecord, KafkaError>),
    }

    /// Serves what waits ahead of the member's records, or waits for either, as the live stream
    /// does.
    async fn turn(member: &Arc<Member>, tracker: &CommitTracker) -> Turn {
        loop {
            let woken = tracker.attention.waiter();
            // The in-process cluster has no group to leave, so nothing is polled for.
            if let Some(served) = attended(tracker, |rewind| member.replay(rewind), || None) {
                return Turn::Attended(match served {
                    // Nothing is read ahead where nothing polls.
                    Ahead::Returned(delivery) | Ahead::Read(delivery) => Ok(delivery),
                    Ahead::Failed(err) => Err(err),
                });
            }
            tokio::select! {
                biased;
                () = woken => {}
                fetched = member.next() => return Turn::Fetched(fetched),
            }
        }
    }

    /// Turns a fetched record into a delivery, `None` for a record given up.
    fn deliver(
        sub: &mut KafkaSubscriber,
        shared: &Arc<Shared>,
        record: InProcessRecord,
    ) -> Option<KafkaMessage> {
        sub.map_delivery(HeldRecord::InProcess {
            shared: Arc::clone(shared),
            record: Box::new(record),
        })
    }

    /// Runs the registry middleware over a delivery, as the live stream does.
    #[cfg(feature = "schema-registry")]
    async fn finish(sub: &KafkaSubscriber, item: KafkaMessage) -> KafkaMessage {
        super::finish_delivery(
            sub.schema_registry.clone(),
            sub.schema_prefetch.clone(),
            item,
        )
        .await
    }

    pub(super) fn stream(
        sub: &mut KafkaSubscriber,
        member: Arc<Member>,
        shared: Arc<Shared>,
    ) -> impl Stream<Item = Result<KafkaMessage, KafkaError>> + Send + '_ {
        futures::stream::unfold((sub, member, shared), async move |(sub, member, shared)| {
            let item = loop {
                match turn(&member, &shared.tracker).await {
                    Turn::Attended(item) => break item,
                    Turn::Fetched(Ok(record)) => {
                        let Some(item) = deliver(sub, &shared, record) else {
                            continue;
                        };
                        #[cfg(feature = "schema-registry")]
                        let item = finish(sub, item).await;
                        break Ok(item);
                    }
                    Turn::Fetched(Err(err)) => break Err(err),
                }
            };
            Some((item, (sub, member, shared)))
        })
    }

    pub(super) fn batches(
        sub: &mut KafkaSubscriber,
        member: Arc<Member>,
        shared: Arc<Shared>,
        size: usize,
        buffer: Vec<KafkaMessage>,
    ) -> impl BatchStream<Vec<KafkaMessage>, Error = KafkaError> + Send + '_ {
        // The size rides the state: an async closure that captured it could not be called again.
        Refill::new(
            (sub, member, shared, size, None::<KafkaError>),
            buffer,
            async move |(sub, member, shared, size, failed), mut batch: Vec<KafkaMessage>| {
                if let Some(err) = failed {
                    return (Some(Err(err)), (sub, member, shared, size, None), batch);
                }
                let (first, handed_back) = loop {
                    match turn(&member, &shared.tracker).await {
                        Turn::Attended(Ok(delivery)) => break (delivery, true),
                        Turn::Fetched(Ok(record)) => {
                            if let Some(delivery) = deliver(sub, &shared, record) {
                                break (delivery, false);
                            }
                        }
                        Turn::Attended(Err(err)) | Turn::Fetched(Err(err)) => {
                            return (Some(Err(err)), (sub, member, shared, size, None), batch);
                        }
                    }
                };
                batch.push(first);
                if handed_back {
                    gather_handed_back(&shared.tracker, &mut batch, size);
                }
                let mut failed = None;
                while batch.len() < size {
                    match member.fetch() {
                        Some(Ok(record)) => batch.extend(deliver(sub, &shared, record)),
                        // A failure inside an open batch yields the batch first, as the live
                        // subscriber does, and surfaces on the next poll.
                        Some(Err(err)) => {
                            failed = Some(err);
                            break;
                        }
                        None => break,
                    }
                }
                sub.record_batch(&mut batch);
                #[cfg(feature = "schema-registry")]
                for item in &mut batch {
                    sub.finish_in_place(item).await;
                }
                (Some(Ok(())), (sub, member, shared, size, failed), batch)
            },
        )
    }
}

#[cfg(test)]
mod tests {
    use ruststream::FromFramework;
    use std::cell::Cell;
    #[cfg(feature = "testing")]
    use std::{future::poll_fn, pin::pin};

    #[cfg(feature = "testing")]
    use ruststream::testing::InProcess as _;
    #[cfg(feature = "testing")]
    use ruststream::{
        OutgoingMessage, PublishPolicy as _, Publisher as _, Settle as _, SubscriptionSource as _,
    };

    use super::*;
    #[cfg(feature = "testing")]
    use crate::tracker::Refused;
    #[cfg(feature = "testing")]
    use crate::{KafkaBroker, KafkaPublish, KafkaTopic};
    #[cfg(feature = "testing")]
    use rdkafka::types::RDKafkaErrorCode;

    #[test]
    fn a_seek_back_that_fails_is_asked_for_again_with_the_next_record() {
        let tracker = CommitTracker::default();
        let topic = Str::from_static("t");
        tracker.delivered(&topic, 0, 4);
        let replay = tracker.rewind(&topic, 0).expect("the partition rewinds");
        let refused = attended(
            &tracker,
            |_| Err(KafkaError::InvalidOptions("not now".to_owned())),
            || None,
        );
        assert!(refused.is_none());

        // The consumer still reads on from where it was, which must not count as the replay.
        let early = tracker.delivered(&topic, 0, 5);
        assert!(!tracker.is_current(early));
        let target = Cell::new(None);
        let moved = attended(
            &tracker,
            |rewind| {
                target.set(Some(rewind.offset));
                Ok(())
            },
            || None,
        );
        assert!(moved.is_none());
        assert_eq!(target.get(), Some(4));
        assert_eq!(
            tracker.read_position(tracker.delivered(&topic, 0, 4)),
            replay
        );
    }

    /// The error of a poll is yielded once, and what waits comes after it in order: what was
    /// handed back, then the record read ahead.
    #[cfg(feature = "testing")]
    #[tokio::test]
    async fn the_record_read_ahead_goes_out_after_what_was_handed_back() {
        let broker = KafkaBroker::new(["localhost:9092"])
            .connect_in_process()
            .await
            .expect("connect in process");
        for _ in 0..3 {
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
        let mut subscriber = KafkaTopic::new("in")
            .group("ahead")
            .start(crate::StartOffset::Earliest)
            .commit(Commit::Tracked)
            .subscribe(&broker)
            .await
            .expect("subscribe");
        let mut taken = Vec::new();
        {
            let mut stream = pin!(subscriber.stream());
            for _ in 0..3 {
                let next = poll_fn(|cx| stream.as_mut().poll_next(cx)).await;
                taken.push(next.expect("a delivery").expect("readable"));
            }
        }
        let tracker = Arc::clone(&subscriber.tracker);
        tracker
            .attention
            .read_ahead(taken.pop().expect("the third"));
        for delivery in taken {
            tracker.attention.requeue(delivery);
        }
        let failed = attended(
            &tracker,
            |_| Ok(()),
            || {
                Some(rdkafka::error::KafkaError::MessageConsumption(
                    RDKafkaErrorCode::Fail,
                ))
            },
        );
        assert!(matches!(failed, Some(Ahead::Failed(_))));
        let Some(Ahead::Returned(first)) = attended(&tracker, |_| Ok(()), || None) else {
            panic!("a handed-back delivery goes first");
        };
        let mut batch = vec![first];
        gather_handed_back(&tracker, &mut batch, 4);
        let offsets: Vec<i64> = batch.iter().map(KafkaMessage::offset).collect();
        assert_eq!(offsets, [0, 1, 2]);
        assert!(!tracker.attention.raised());

        // One whose partition is to be read again meanwhile is dropped: the replay brings it.
        let last = batch.pop().expect("the third");
        tracker.attention.read_ahead(last);
        tracker
            .rewind(&Str::from_static("in"), 0)
            .expect("the partition rewinds");
        assert!(attended(&tracker, |_| Ok(()), || None).is_none());
        assert!(!tracker.attention.raised());
    }

    /// A record can be given up while a delivery of it waits ahead of the fetch queue: that
    /// delivery is settled and reaches no handler.
    #[cfg(feature = "testing")]
    #[tokio::test]
    async fn a_waiting_delivery_of_a_record_given_up_is_not_handed_out() {
        let broker = KafkaBroker::new(["localhost:9092"])
            .connect_in_process()
            .await
            .expect("connect in process");
        let publisher = KafkaPublish::default()
            .pair(&broker)
            .await
            .expect("pair a publisher");
        for payload in [b"0", b"1", b"2"] {
            publisher
                .send(
                    OutgoingMessage::new("waiting", payload),
                    None,
                    FromFramework::__VALUE,
                )
                .await
                .expect("publish");
        }
        let mut subscriber = KafkaTopic::new("waiting")
            .group("waiting")
            .start(crate::StartOffset::Earliest)
            .commit(Commit::Transactional("waiting".to_owned()))
            .subscribe(&broker)
            .await
            .expect("subscribe");
        let mut taken = Vec::new();
        {
            let mut stream = pin!(subscriber.stream());
            for _ in 0..3 {
                let next = poll_fn(|cx| stream.as_mut().poll_next(cx)).await;
                taken.push(next.expect("a delivery").expect("readable"));
            }
        }
        let tracker = Arc::clone(&subscriber.tracker);
        tracker
            .attention
            .read_ahead(taken.pop().expect("the third"));
        for delivery in taken {
            tracker.attention.requeue(delivery);
        }
        let topic = Str::from_static("waiting");
        let slot = tracker.delivered(&topic, 0, 3);
        for offset in [0, 2] {
            tracker.note_refused(0, 0, offset, offset, Refused::Own);
            tracker.give_up(slot, offset);
        }
        let nothing_polled = || attended(&tracker, |_| Ok(()), || None);
        let Some(Ahead::Returned(second)) = nothing_polled() else {
            panic!("the record that was not given up comes back");
        };
        assert_eq!(second.offset(), 1);
        assert!(nothing_polled().is_none());
        assert_eq!(tracker.first_outstanding(&topic, 0), Some(1));
        second.ack().await.expect("ack");
        assert_eq!(tracker.first_outstanding(&topic, 0), Some(3));
    }

    /// A batch's block is written over once its first delivery and every position of it are
    /// gone, so a warm subscription allocates none, however long one of them is held.
    #[cfg(feature = "testing")]
    #[tokio::test]
    async fn the_blocks_of_finished_batches_are_written_over() {
        let broker = KafkaBroker::new(["localhost:9092"])
            .connect_in_process()
            .await
            .expect("connect in process");
        for _ in 0..12 {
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
        let mut subscriber = KafkaTopic::new("in")
            .group("blocks")
            .start(crate::StartOffset::Earliest)
            .commit(Commit::Transactional("blocks".to_owned()))
            .subscribe(&broker)
            .await
            .expect("subscribe");
        let mut held = None;
        for round in 0..12 {
            let mut batch = Vec::new();
            {
                let mut batches = pin!(subscriber.batches(ruststream::nonzero!(1)));
                poll_fn(|cx| batches.as_mut().poll_fill(cx, &mut batch))
                    .await
                    .expect("a batch")
                    .expect("readable");
            }
            // A handler slower than the batches after it.
            if round == 2 {
                held = Some(batch[0].record_position());
            }
            for delivery in batch {
                delivery.ack().await.expect("settle");
            }
            let in_use = if round <= 2 { 1 } else { 2 };
            assert_eq!(subscriber.blocks.len(), in_use, "round {round}");
        }
        drop(held);
    }

    /// A handler that stores positions holds their blocks: the stream keeps only so many, so
    /// such a handler does not make each later batch look through every one before it.
    #[cfg(feature = "testing")]
    #[tokio::test]
    async fn the_pool_of_blocks_stops_growing() {
        let broker = KafkaBroker::new(["localhost:9092"])
            .connect_in_process()
            .await
            .expect("connect in process");
        for _ in 0..KEPT_BLOCKS + 8 {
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
        let mut subscriber = KafkaTopic::new("in")
            .group("stored")
            .start(crate::StartOffset::Earliest)
            .commit(Commit::Transactional("stored".to_owned()))
            .subscribe(&broker)
            .await
            .expect("subscribe");
        let mut stored = Vec::new();
        for _ in 0..KEPT_BLOCKS + 8 {
            let mut batch = Vec::new();
            {
                let mut batches = pin!(subscriber.batches(ruststream::nonzero!(1)));
                poll_fn(|cx| batches.as_mut().poll_fill(cx, &mut batch))
                    .await
                    .expect("a batch")
                    .expect("readable");
            }
            stored.push(batch[0].record_position());
            for delivery in batch {
                delivery.ack().await.expect("settle");
            }
        }
        assert_eq!(subscriber.blocks.len(), KEPT_BLOCKS);
        assert!(
            stored
                .iter()
                .all(|position| position.batch().is_some_and(|parts| parts.len() == 1)),
            "a batch past the pool still says what it holds"
        );
    }
}
