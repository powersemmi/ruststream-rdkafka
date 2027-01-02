//! The publish policies and the live publishers they pair into, transactions included.

// Without the `testing` feature a transport enum has one variant, so a `match` on it has a single
// arm; the matches stay so the in-process arm has its place when the feature is on.
#![cfg_attr(
    not(feature = "testing"),
    allow(clippy::infallible_destructuring_match)
)]

use std::collections::HashMap;
use std::fmt;
use std::future::{Future, ready};
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, RwLock, RwLockReadGuard, RwLockWriteGuard};
use std::thread;
use std::time::{Duration, Instant as StdInstant};

use futures::{FutureExt, TryFutureExt};
use rdkafka::TopicPartitionList;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::ConsumerGroupMetadata;
use rdkafka::error::{KafkaError as ClientError, RDKafkaErrorCode};
use rdkafka::message::{OwnedHeaders, ToBytes};
use rdkafka::producer::future_producer::OwnedDeliveryResult;
use rdkafka::producer::{
    BaseProducer, DeliveryFuture, FutureProducer, FutureRecord, Producer as _,
};
use rdkafka::util::Timeout;
#[cfg(feature = "asyncapi")]
use ruststream::asyncapi::Bindings;
use ruststream::runtime::{OutPipeline, PublishBuilder, PublishSink, Slot};
use ruststream::{
    DefaultPublish, FromFramework, Lend, OutgoingMessage, PairError, PublishMessageError,
    PublishOutcome, PublishPolicy, Publisher, TransactionalPublisher,
};
use tokio::sync::OnceCell;
use tokio::task;
use tokio::time::{Instant, sleep, timeout};
use tracing::{debug, error, warn};

#[cfg(feature = "testing")]
use rdkafka::types::RDKafkaType;
#[cfg(feature = "testing")]
use ruststream::Str;

use crate::broker::{ConnState, ConnectedKafkaBroker};
use crate::convert;
use crate::eos::letter::{self, DeadLetter, Passage};
use crate::error::KafkaError;
#[cfg(feature = "testing")]
use crate::in_process::{Cluster, ProducerId, create_offline};

/// The longest one commit, abort or replacement's initialization call blocks. One that is not
/// answered by then is made again, which resumes it, until its time is over or the broker handle
/// is closed.
pub(crate) const CALL_SLICE: Duration = Duration::from_secs(1);
/// The longest transaction time the producer that takes an id over asks for. It runs no transaction,
/// and a cluster refuses a time above its own `transaction.max.timeout.ms`.
const TAKEOVER_TIME: Duration = Duration::from_secs(10);
/// How long a dead publisher holds back the caller of `begin_transaction`, and a lane that cannot
/// start the caller of `for_partition`.
const DEAD_PAUSE: Duration = Duration::from_secs(1);

/// Holds a caller back for [`DEAD_PAUSE`], or until the broker closes.
async fn pause(state: &ConnState) {
    // Elapsed is the ordinary end: the broker is still open.
    let _ = timeout(DEAD_PAUSE, state.closed()).await;
}

/// The least a turn of a retried call takes: the client can answer long before the call's time
/// is up, and asking again at once would spin the thread.
const MIN_TURN: Duration = Duration::from_millis(100);

/// Sleeps out what is left of the turn started at `turn`. Blocks, like the calls it paces.
fn pace(turn: Instant) {
    if let Some(rest) = MIN_TURN.checked_sub(turn.elapsed()) {
        thread::sleep(rest);
    }
}

/// Repeats `end`, a commit or an abort that succeeded, until the client answers that it has no
/// transaction to end. librdkafka can take the result of an earlier step of a resumed call for the
/// one of its last step: it then reports success, stays in `CommitNotAcked` or `AbortedNotAcked`
/// and refuses every later begin. The repeated call takes the step left out, and asks the cluster
/// nothing. Blocks.
fn acknowledge(deadline: Instant, mut end: impl FnMut() -> Result<(), ClientError>) {
    loop {
        let turn = Instant::now();
        match end() {
            Ok(()) => {}
            Err(err) if matches!(Failure::of(&err), Failure::Unanswered) => pace(turn),
            // Nothing is left to end. A producer that died meanwhile says so to the next begin.
            Err(_) => return,
        }
        if Instant::now() >= deadline {
            return;
        }
    }
}

/// What one Kafka record carries beyond its topic, payload and headers.
///
/// A publish builder writes these through the steps of [`KafkaPublishSteps`]; nothing else needs
/// to name the type, except an assertion reading back what a publish carried
/// (`tb.out::<Marker>().with_options(&KafkaOptions::default().partition(3))`).
///
/// The record key is deliberately absent: it is the core's [`Partitioned`](ruststream::Partitioned)
/// contract, carried by the [`PARTITION_KEY_HEADER`](crate::PARTITION_KEY_HEADER) header so that
/// broker-agnostic code can set it, and Kafka maps it onto the native key.
///
/// # Examples
///
/// A test reading back the partition a handler's publish asked for:
///
/// ```
/// # #[cfg(all(feature = "json", feature = "testing"))]
/// # mod demo {
/// use std::error::Error;
///
/// use ruststream::testing::TestApp;
/// use ruststream_rdkafka::prelude::*;
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Serialize, Deserialize, Outgoing)]
/// struct Order {
///     id: u64,
/// }
///
/// #[derive(Serialize, Outgoing)]
/// #[outgoing(name = "audit")]
/// struct Audit {
///     id: u64,
/// }
///
/// #[derive(OutSlot)]
/// #[publishes(Audit)]
/// struct Journal;
///
/// #[subscriber(KafkaTopic::new("orders").commit(Commit::Tracked))]
/// async fn record(
///     order: &Order,
///     Out(journal): Out<impl Publisher<Options = KafkaOptions>, Journal>,
/// ) -> HandlerOutcome {
///     let sent = journal.message(&Audit { id: order.id }).partition(0).publish().await;
///     if let Err(err) = sent {
///         tracing::warn!(order.id, error = %err, "audit record not published");
///         return HandlerOutcome::retry();
///     }
///     HandlerOutcome::ack()
/// }
///
/// pub fn app() -> RustStream {
///     RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(
///         KafkaBroker::new(["kafka:9092"]).default_group("orders-svc"),
///         |b| {
///             b.include(record).out(Journal, Publish::default()).build()
///         },
///     )
/// }
///
/// pub async fn audits_go_to_partition_zero() -> Result<(), Box<dyn Error + Send + Sync>> {
///     let tb = TestApp::start(app()).await?;
///
///     tb.broker::<KafkaBroker>()
///         .message(&Order { id: 7 })
///         .to("orders")
///         .publish()
///         .await?;
///
///     tb.out::<Journal>()
///         .assert_called(1)
///         .with_options(&KafkaOptions::default().partition(0));
///     tb.shutdown().await?;
///     Ok(())
/// }
/// # }
/// # #[cfg(all(feature = "json", feature = "testing"))]
/// # #[tokio::main(flavor = "multi_thread", worker_threads = 2)]
/// # async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
/// #     demo::audits_go_to_partition_zero().await
/// # }
/// # #[cfg(not(all(feature = "json", feature = "testing")))]
/// # fn main() {}
/// ```
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[must_use]
pub struct KafkaOptions {
    partition: Option<i32>,
}

impl KafkaOptions {
    /// Produces the record to exactly this partition, ahead of the partitioner and the record
    /// key.
    pub const fn partition(mut self, partition: i32) -> Self {
        self.partition = Some(partition);
        self
    }

    /// The partition this record is pinned to, or `None` when the partitioner places it.
    #[must_use]
    pub const fn partition_setting(self) -> Option<i32> {
        self.partition
    }
}

/// The per-message steps this crate adds to the publish builder.
///
/// A handler body that names one imports this crate's prelude and bounds its slot on the options
/// type: `Out<impl Publisher<Options = KafkaOptions>, Marker>`. The bound on the sink is what
/// keeps these steps off a builder over another broker's publisher.
///
/// # Examples
///
/// ```
/// # #[cfg(feature = "json")]
/// # mod demo {
/// use ruststream_rdkafka::prelude::*;
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Deserialize)]
/// struct Order {
///     id: u64,
/// }
///
/// #[derive(Serialize, Outgoing)]
/// struct Audit {
///     id: u64,
/// }
///
/// #[derive(OutSlot)]
/// #[publishes(Audit)]
/// struct Journal;
///
/// /// The slot is bounded on the options type, which is what puts `partition(..)` on its builder.
/// #[subscriber(KafkaTopic::new("orders").commit(Commit::Tracked))]
/// async fn record(
///     order: &Order,
///     Out(journal): Out<impl Publisher<Options = KafkaOptions>, Journal>,
/// ) -> HandlerOutcome {
///     let sent = journal
///         .message(&Audit { id: order.id })
///         .to("audit")
///         .partition(0)
///         .publish()
///         .await;
///     if let Err(err) = sent {
///         tracing::warn!(order.id, error = %err, "audit record not published");
///         return HandlerOutcome::retry();
///     }
///     HandlerOutcome::ack()
/// }
///
/// fn app() -> RustStream {
///     RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(
///         KafkaBroker::new(["localhost:9092"]).default_group("orders-svc"),
///         |b| {
///             b.include(record).out(Journal, Publish::default()).build()
///         },
///     )
/// }
/// # }
/// # fn main() {}
/// ```
pub trait KafkaPublishSteps {
    /// Produces this one record to `partition`, ahead of the partitioner and the record key.
    #[must_use]
    fn partition(self, partition: i32) -> Self;
}

impl<Sink, Body, Enc, Hdrs, Dest> KafkaPublishSteps for PublishBuilder<Sink, Body, Enc, Hdrs, Dest>
where
    Sink: PublishSink<Options = KafkaOptions>,
{
    fn partition(mut self, partition: i32) -> Self {
        self.options_mut()
            .get_or_insert_with(KafkaOptions::default)
            .partition = Some(partition);
        self
    }
}

/// The publish policy of [`KafkaPublisher`]: pure declaration, no connection, no publish
/// surface.
///
/// Constructible anywhere - in a router definition, in configuration, before startup - because
/// it holds nothing but options. The runtime pairs it with the connected broker at startup (or
/// [`ConnectedKafkaBroker::publisher`] does it by hand), and only the resulting
/// [`KafkaPublisher`] can publish.
///
/// [`transactional_id`](Self::transactional_id) is a type transition, not a flag: it yields a
/// [`KafkaTransactionalPublish`], so a plain publisher carries no transactional surface at all.
///
/// # Examples
///
/// ```
/// use std::time::Duration;
///
/// use ruststream_rdkafka::prelude::*;
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Deserialize)]
/// struct Order {
///     id: u64,
/// }
///
/// #[derive(Serialize, Outgoing)]
/// #[outgoing(name = "confirmations")]
/// struct Confirmation {
///     id: u64,
/// }
///
/// #[subscriber("orders", reply)]
/// async fn confirm(order: &Order) -> Confirmation {
///     Confirmation { id: order.id }
/// }
///
/// fn app() -> RustStream {
///     RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(
///         KafkaBroker::new(["localhost:9092"]).default_group("orders-svc"),
///         |b| {
///             b.include(confirm)
///                 .out_reply(Publish::default().queue_timeout(Duration::from_secs(5)))
///         },
///     )
/// }
/// # let _ = app;
/// ```
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[must_use]
pub struct KafkaPublish {
    queue_timeout: Option<Duration>,
}

impl KafkaPublish {
    /// How long a publish may wait for space when librdkafka's local queue is full, before
    /// failing with a queue-full error. Without it a publish waits for space indefinitely,
    /// which is the natural back-pressure behavior.
    pub const fn queue_timeout(mut self, timeout: Duration) -> Self {
        self.queue_timeout = Some(timeout);
        self
    }

    /// Turns this into a transactional publish policy fenced by `id` (Kafka's
    /// `transactional.id`).
    ///
    /// The id is unique per running instance. A producer that initializes it aborts the previous
    /// holder's open transaction and fences that producer. The fenced publisher goes on under a
    /// derived id (see [`KafkaTransactionalPublisher`]), so a shared id does not keep two
    /// instances from both writing. For concurrent transactional flows pair distinct policies, or
    /// take one publisher per source partition with [`KafkaTransactionalPublish::per_partition`].
    ///
    /// A plain transactional publisher does not commit the input its service reads, so that
    /// service is at-least-once. The exactly-once pipeline commits its offsets with the consumer
    /// group's membership, which protects it. With ACLs the service needs `Write` and `Describe`
    /// on the id as a prefix, for the derived ids.
    ///
    /// # Examples
    ///
    /// ```
    /// use ruststream_rdkafka::prelude::*;
    /// # use serde::{Deserialize, Serialize};
    /// # #[derive(Deserialize)]
    /// # struct Refund { order_id: u64, lines: u64 }
    /// # #[derive(Serialize, Outgoing)]
    /// # #[outgoing(name = "refund-lines")]
    /// # struct RefundLine { order_id: u64, line: u64 }
    /// # #[derive(OutSlot)]
    /// # #[publishes(RefundLine)]
    /// # struct Lines;
    /// #
    /// #[subscriber(KafkaTopic::new("refunds").commit(Commit::Tracked))]
    /// async fn refund(
    ///     order: &Refund,
    ///     Out(lines): Out<impl TransactionalPublisher, Lines>,
    /// ) -> HandlerOutcome {
    ///     if let Err(err) = lines.begin_transaction().await {
    ///         tracing::warn!(order.order_id, error = %err, "transaction not begun");
    ///         return HandlerOutcome::retry();
    ///     }
    ///     for line in 0..order.lines {
    ///         let entry = RefundLine {
    ///             order_id: order.order_id,
    ///             line,
    ///         };
    ///         if let Err(err) = lines.message(&entry).publish().await {
    ///             tracing::warn!(order.order_id, error = %err, "refund line not published");
    ///             if let Err(err) = lines.abort().await {
    ///                 tracing::warn!(order.order_id, error = %err, "transaction not aborted");
    ///             }
    ///             return HandlerOutcome::retry();
    ///         }
    ///     }
    ///     if let Err(err) = lines.commit().await {
    ///         tracing::warn!(order.order_id, error = %err, "transaction not committed");
    ///         return HandlerOutcome::retry();
    ///     }
    ///     HandlerOutcome::ack()
    /// }
    ///
    /// fn app() -> RustStream {
    ///     RustStream::new(AppInfo::new("refunds", "0.1.0")).with_broker(
    ///         KafkaBroker::new(["localhost:9092"]).default_group("refunds-svc"),
    ///         |b| {
    ///             b.include(refund)
    ///                 .out(Lines, Publish::default().transactional_id("refunds-svc-1"))
    ///                 .build()
    ///         },
    ///     )
    /// }
    /// # let _ = app;
    /// ```
    pub fn transactional_id(self, id: impl Into<String>) -> KafkaTransactionalPublish {
        KafkaTransactionalPublish {
            queue_timeout: self.queue_timeout,
            id: id.into(),
            transaction_timeout: None,
        }
    }

    /// Frames every message this policy publishes in the Confluent wire format, resolving each
    /// destination topic's subject through `registry`.
    ///
    /// This is what lets a Protobuf handler stay a plain function that returns its reply: the
    /// value writes bare Protobuf through `#[wire(encode = ::prost::Message::encode)]`, and the
    /// publisher this pairs into puts the schema id and the message-index path in front of it. A
    /// value cannot do that itself - `Serialized::wire_bytes` is synchronous and has only
    /// `&self` - while the publish path knows the destination topic, which is what names the
    /// subject.
    ///
    /// Short for [`KafkaFramedPublish::over`](crate::KafkaFramedPublish::over) over the default
    /// producer settings; take that one to keep the settings a configured [`KafkaPublish`]
    /// holds. See [`KafkaFramedPublish`](crate::KafkaFramedPublish) for what it refuses, and for
    /// when it resolves a subject.
    ///
    /// # Examples
    ///
    /// ```
    /// use ruststream_rdkafka::prelude::*;
    /// use ruststream_rdkafka::SchemaRegistry;
    ///
    /// #[derive(Clone, PartialEq, prost::Message, Deserialized)]
    /// #[wire(decode = ruststream_rdkafka::protobuf::decode_confluent)]
    /// struct Order {
    ///     #[prost(int64, tag = "1")]
    ///     id: i64,
    /// }
    ///
    /// #[derive(Clone, PartialEq, prost::Message, Serialized, Outgoing)]
    /// #[wire(encode = ::prost::Message::encode)]
    /// #[outgoing(name = "confirmations")]
    /// struct Confirmation {
    ///     #[prost(int64, tag = "1")]
    ///     id: i64,
    /// }
    ///
    /// #[subscriber("orders", reply)]
    /// async fn confirm(order: &Order) -> Confirmation {
    ///     Confirmation { id: order.id }
    /// }
    ///
    /// fn app() -> RustStream {
    ///     let registry = SchemaRegistry::new("http://localhost:8081");
    ///     RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(
    ///         KafkaBroker::new(["localhost:9092"]).default_group("orders-svc"),
    ///         |b| {
    ///             b.include(confirm).out_reply(Publish::framed(&registry))
    ///         },
    ///     )
    /// }
    /// # let _ = app;
    /// ```
    #[cfg(feature = "protobuf")]
    pub fn framed(registry: &crate::SchemaRegistry) -> crate::protobuf::KafkaFramedPublish {
        crate::protobuf::KafkaFramedPublish::over(Self::default(), registry)
    }

    pub(crate) const fn queue_timeout_setting(self) -> Option<Duration> {
        self.queue_timeout
    }
}

impl PublishPolicy<ConnectedKafkaBroker> for KafkaPublish {
    type Live = KafkaPublisher;

    fn pair(
        self,
        connected: &ConnectedKafkaBroker,
    ) -> impl Future<Output = Result<Self::Live, PairError>> {
        ready(Ok(connected.publisher(self)))
    }

    /// The destination topic of this publish, which is what the channel stands for.
    #[cfg(feature = "asyncapi")]
    fn channel_bindings(&self, channel: &str) -> Bindings {
        crate::bindings::channel(channel)
    }
}

impl DefaultPublish for ConnectedKafkaBroker {
    type Policy = KafkaPublish;
}

/// A live producer handle on the broker's shared producer.
///
/// [`OutgoingMessage::name`] is the destination topic. A
/// [`PARTITION_KEY_HEADER`](crate::PARTITION_KEY_HEADER) header becomes the record's native key,
/// so Kafka routes messages that share a key to the same partition; without it the configured
/// partitioner picks one.
///
/// Each publish awaits the broker's delivery report, so an `Ok` means the cluster accepted the
/// record (durability then depends on the producer's `acks` setting, configurable through
/// [`KafkaBroker::producer_config`](crate::KafkaBroker::producer_config)).
///
/// Exists only from a connected broker, so it never sees a "not connected" state; it does alias
/// that connection and may outlive it, so after the broker shuts down every publish reports
/// [`KafkaError::Closed`]. Cheap to clone.
#[derive(Clone)]
pub struct KafkaPublisher {
    state: Arc<ConnState>,
    queue_timeout: Option<Duration>,
}

impl fmt::Debug for KafkaPublisher {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KafkaPublisher")
            .field("queue_timeout", &self.queue_timeout)
            .finish_non_exhaustive()
    }
}

impl KafkaPublisher {
    pub(crate) const fn new(state: Arc<ConnState>, queue_timeout: Option<Duration>) -> Self {
        Self {
            state,
            queue_timeout,
        }
    }
}

/// What a publish of this crate returns: librdkafka copies the payload into its own queue, so a
/// refused record is always the caller's message to hand back.
pub(crate) type KafkaOutcome<'msg> = PublishOutcome<'msg, KafkaError, Lend>;

/// The refusal of `msg` with `error`, the message handed back unsent.
pub(crate) fn refused(error: KafkaError, msg: OutgoingMessage<'_>) -> KafkaOutcome<'_> {
    Err(PublishMessageError::with_message(error, msg))
}

/// The pause between two tries at a full producer queue, the client's own.
const QUEUE_FULL_PAUSE: Duration = Duration::from_millis(100);

/// The record librdkafka is handed for `msg`, with the key and headers split off it.
fn future_record<'a>(
    msg: &'a OutgoingMessage<'_>,
    key: Option<&'a [u8]>,
    headers: Option<OwnedHeaders>,
    options: Option<&KafkaOptions>,
) -> FutureRecord<'a, [u8], [u8]> {
    let mut record = FutureRecord::<[u8], [u8]>::to(msg.name()).payload(msg.payload());
    if let Some(key) = key {
        record = record.key(key);
    }
    if let Some(partition) = options.and_then(|options| options.partition_setting()) {
        // An explicit partition wins over the partitioner and the record key.
        record = record.partition(partition);
    }
    if let Some(headers) = headers {
        record = record.headers(headers);
    }
    record
}

/// What a delivery report says of the record.
fn delivered(report: OwnedDeliveryResult) -> Result<(), KafkaError> {
    report
        .map(|_delivery| ())
        .map_err(|(err, _record)| KafkaError::publish(err))
}

/// Sends one record through `producer` and awaits its delivery report.
async fn send_via<'msg>(
    producer: &FutureProducer,
    queue_timeout: Option<Duration>,
    msg: OutgoingMessage<'msg>,
    options: Option<&KafkaOptions>,
    state: &ConnState,
) -> KafkaOutcome<'msg> {
    let parts = convert::headers_for_publish(msg.headers());
    let letter = if parts.source {
        match letter::passage(state, msg.name(), msg.headers()) {
            Passage::Send(letter) => letter,
            Passage::Answered => return Ok(()),
            Passage::Refused(error) => return refused(error, msg),
        }
    } else {
        None
    };
    if let Some(letter) = letter {
        // Boxed and erased, so an ordinary publish's future holds and drops nothing of the tries
        // of a dead letter.
        let tries: Pin<Box<dyn Future<Output = KafkaOutcome<'msg>> + Send + '_>> = Box::pin(
            send_letter(state, letter, producer, queue_timeout, msg, options),
        );
        return tries.await;
    }
    let sent = {
        let record = future_record(&msg, parts.key.as_deref(), parts.headers, options);
        let queue_timeout = queue_timeout.map_or(Timeout::Never, Timeout::After);
        producer.send(record, queue_timeout).await
    };
    match delivered(sent) {
        Ok(()) => Ok(()),
        Err(error) => refused(error, msg),
    }
}

/// Sends a dead letter through `producer`, as often as [`letter::send`] asks.
pub(crate) async fn send_letter<'msg>(
    state: &ConnState,
    letter: Box<DeadLetter>,
    producer: &FutureProducer,
    queue_timeout: Option<Duration>,
    msg: OutgoingMessage<'msg>,
    options: Option<&KafkaOptions>,
) -> KafkaOutcome<'msg> {
    let once = || queue_letter(producer, queue_timeout, &msg, options).map_ok(answered);
    let followed = state.followed();
    let sent = letter::send(&letter, msg.name(), state.closed(), followed, once).await;
    match sent {
        Ok(()) => Ok(()),
        Err(error) => refused(error, msg),
    }
}

/// The bytes of a dead letter's record, a type of their own: the client's send is then built
/// apart for letters, and the one an ordinary publish makes keeps a single caller and inlines.
struct LetterBytes<'a>(&'a [u8]);

impl ToBytes for LetterBytes<'_> {
    fn to_bytes(&self) -> &[u8] {
        self.0
    }
}

/// One try of a dead letter as far as the client's queue, its record built anew: librdkafka took
/// the last one's headers. It waits for room as the client's `send` does; dropped before it
/// resolves, the record was never handed over.
pub(crate) async fn queue_letter(
    producer: &FutureProducer,
    queue_timeout: Option<Duration>,
    msg: &OutgoingMessage<'_>,
    options: Option<&KafkaOptions>,
) -> Result<DeliveryFuture, KafkaError> {
    let parts = convert::headers_for_publish(msg.headers());
    let built = future_record(msg, parts.key.as_deref(), parts.headers, options);
    let (payload, key) = (built.payload.map(LetterBytes), built.key.map(LetterBytes));
    let mut record = FutureRecord {
        topic: built.topic,
        partition: built.partition,
        payload: payload.as_ref(),
        key: key.as_ref(),
        timestamp: built.timestamp,
        headers: built.headers,
    };
    let since = Instant::now();
    loop {
        match producer.send_result(record) {
            Ok(delivery) => return Ok(delivery),
            Err((ClientError::MessageProduction(RDKafkaErrorCode::QueueFull), back))
                if queue_timeout.is_none_or(|limit| since.elapsed() < limit) =>
            {
                record = back;
                sleep(QUEUE_FULL_PAUSE).await;
            }
            Err((error, _record)) => return Err(KafkaError::publish(error)),
        }
    }
}

/// What the cluster says of a queued record. Dropping this leaves the record with the client.
pub(crate) fn answered(
    delivery: DeliveryFuture,
) -> impl Future<Output = Result<(), KafkaError>> + Send + Unpin + 'static {
    delivery.map(|answer| {
        answer.map_or_else(
            // The producer went away without a report.
            |_canceled| Err(KafkaError::publish(ClientError::Canceled)),
            delivered,
        )
    })
}

/// What one try at queuing a record into the open transaction found.
enum Attempt<'a> {
    /// No transaction was begun, or the last one settled.
    Idle,
    /// The record is in the producer's queue.
    Queued(DeliveryFuture),
    /// The producer's queue is full, and the record comes back.
    Full(FutureRecord<'a, [u8], [u8]>),
    /// The record was answered at once: refused, or written by the in-process cluster.
    Answered(Result<(), KafkaError>),
}

impl Publisher for KafkaPublisher {
    // librdkafka's record takes the payload as `&[u8]` and copies it into the producer queue,
    // so this transport reads the bytes and keeps nothing.
    type Payload = Lend;
    type Error = KafkaError;
    type Options = KafkaOptions;

    /// Publishes `msg` to the topic named by [`OutgoingMessage::name`] and awaits the delivery
    /// report.
    ///
    /// # Errors
    ///
    /// Returns [`KafkaError::Closed`] once the connection this handle aliases has been shut
    /// down, and [`KafkaError::Publish`] when the cluster rejects the record or the delivery
    /// times out (librdkafka's `message.timeout.ms`).
    ///
    /// # Cancel safety
    ///
    /// Not cancel safe: dropping the future may leave the record in flight, delivered or not.
    async fn send<'msg>(
        &self,
        msg: OutgoingMessage<'msg>,
        options: Option<&Self::Options>,
        _by: FromFramework,
    ) -> KafkaOutcome<'msg> {
        send_plain(&self.state, self.queue_timeout, msg, options).await
    }
}

/// Sends `msg` through the connection's plain producer, the dead letter of a record with the care
/// [`letter::passage`] gives it.
async fn send_plain<'msg>(
    state: &ConnState,
    queue_timeout: Option<Duration>,
    msg: OutgoingMessage<'msg>,
    options: Option<&KafkaOptions>,
) -> KafkaOutcome<'msg> {
    if let Err(error) = state.ensure_open(msg.name()) {
        return refused(error, msg);
    }
    #[cfg(feature = "testing")]
    if let Some(cluster) = state.in_process() {
        let letter = match letter::passage(state, msg.name(), msg.headers()) {
            Passage::Send(letter) => letter,
            Passage::Answered => return Ok(()),
            Passage::Refused(error) => return refused(error, msg),
        };
        let sent = match letter {
            None => produce_in_process(cluster, &msg, options, None),
            Some(letter) => {
                let once = || {
                    let answer = produce_in_process(cluster, &msg, options, None);
                    ready(Ok(ready(answer)))
                };
                let (closed, followed) = (state.closed(), state.followed());
                Box::pin(letter::send(&letter, msg.name(), closed, followed, once)).await
            }
        };
        return match sent {
            Ok(()) => Ok(()),
            Err(error) => refused(error, msg),
        };
    }
    match state.producer() {
        Ok(producer) => send_via(producer, queue_timeout, msg, options, state).await,
        Err(error) => refused(error, msg),
    }
}

/// Hands one record to the in-process cluster, as `send_via` hands it to librdkafka.
#[cfg(feature = "testing")]
pub(crate) fn produce_in_process(
    cluster: &Cluster,
    msg: &OutgoingMessage<'_>,
    options: Option<&KafkaOptions>,
    transaction: Option<&ProducerId>,
) -> Result<(), KafkaError> {
    cluster.produce(
        msg.name(),
        options.and_then(|options| options.partition_setting()),
        msg.payload(),
        msg.headers(),
        transaction,
    )
}

/// The publish policy of [`KafkaTransactionalPublisher`]: the transactional mode as its own
/// type, reached from [`KafkaPublish::transactional_id`].
///
/// Pairing it is where Kafka does the real work: the transactional producer is created and its
/// transactions initialized (the call that fences earlier producers with the same id), so a
/// misconfigured transactional id fails at startup rather than at the first transaction.
///
/// During a rolling restart a new instance therefore takes the id over as it starts, even if it
/// then fails to start. The running one goes on under a derived id from its next transaction;
/// the one open at that moment fails.
///
/// # Examples
///
/// ```
/// use std::time::Duration;
///
/// use ruststream_rdkafka::prelude::*;
/// # use serde::{Deserialize, Serialize};
/// # #[derive(Deserialize)]
/// # struct Refund { order_id: u64, lines: u64 }
/// # #[derive(Serialize, Outgoing)]
/// # #[outgoing(name = "refund-lines")]
/// # struct RefundLine { order_id: u64, line: u64 }
/// # #[derive(OutSlot)]
/// # #[publishes(RefundLine)]
/// # struct Lines;
/// #
/// #[subscriber(KafkaTopic::new("refunds").commit(Commit::Tracked))]
/// async fn refund(
///     order: &Refund,
///     Out(lines): Out<impl TransactionalPublisher, Lines>,
/// ) -> HandlerOutcome {
///     if let Err(err) = lines.begin_transaction().await {
///         tracing::warn!(order.order_id, error = %err, "transaction not begun");
///         return HandlerOutcome::retry();
///     }
///     for line in 0..order.lines {
///         let entry = RefundLine {
///             order_id: order.order_id,
///             line,
///         };
///         if let Err(err) = lines.message(&entry).publish().await {
///             tracing::warn!(order.order_id, error = %err, "refund line not published");
///             if let Err(err) = lines.abort().await {
///                 tracing::warn!(order.order_id, error = %err, "transaction not aborted");
///             }
///             return HandlerOutcome::retry();
///         }
///     }
///     if let Err(err) = lines.commit().await {
///         tracing::warn!(order.order_id, error = %err, "transaction not committed");
///         return HandlerOutcome::retry();
///     }
///     HandlerOutcome::ack()
/// }
///
/// fn app() -> RustStream {
///     let lines = Publish::default()
///         .transactional_id("refunds-svc-1")
///         .transaction_timeout(Duration::from_secs(10));
///     RustStream::new(AppInfo::new("refunds", "0.1.0")).with_broker(
///         KafkaBroker::new(["localhost:9092"]).default_group("refunds-svc"),
///         |b| {
///             b.include(refund).out(Lines, lines).build()
///         },
///     )
/// }
/// # let _ = app;
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
#[must_use]
pub struct KafkaTransactionalPublish {
    queue_timeout: Option<Duration>,
    id: String,
    transaction_timeout: Option<Duration>,
}

impl KafkaTransactionalPublish {
    /// The configuration of this policy's producer on the connection `state`.
    pub(crate) fn producer_config(&self, state: &ConnState) -> ClientConfig {
        let mut config = state.producer_config().clone();
        config.set("transactional.id", &self.id);
        if let Some(timeout) = self.transaction_timeout {
            config.set("transaction.timeout.ms", timeout.as_millis().to_string());
        }
        config
    }

    pub(crate) const fn queue_timeout_setting(&self) -> Option<Duration> {
        self.queue_timeout
    }

    /// See [`KafkaPublish::queue_timeout`].
    pub const fn queue_timeout(mut self, timeout: Duration) -> Self {
        self.queue_timeout = Some(timeout);
        self
    }

    /// How long one transaction may take: the producer's `transaction.timeout.ms`, which the
    /// cluster's coordinator enforces too, aborting a transaction open longer and fencing its
    /// producer. It wins over the same property set through
    /// [`KafkaBroker::producer_config`](crate::KafkaBroker::producer_config) or
    /// [`config`](crate::KafkaBroker::config). Without it nothing is set, and librdkafka's
    /// default of 60 seconds holds unless those set another.
    ///
    /// The value in force limits every call. The work of a transaction has to be over nine tenths
    /// of that time after `begin_transaction` (54 seconds by default): the flush before a commit,
    /// and in an exactly-once window the wait for its handlers and the offsets, end there, and
    /// the transaction is aborted. The last tenth is kept for that abort, or for the commit, so
    /// set the time no tighter than the network allows: with one second the abort has 100 ms,
    /// less than a round trip to a distant cluster may take. A commit already sent is waited for
    /// until the whole time has passed since `begin_transaction`, and an abort or the settling of
    /// an earlier call may each block that long. Starting the publisher may wait twice as long
    /// (120 seconds by default).
    ///
    /// The client refuses the start on a value below one second, and on a `message.timeout.ms`
    /// or `socket.timeout.ms` set above it.
    pub const fn transaction_timeout(mut self, timeout: Duration) -> Self {
        self.transaction_timeout = Some(timeout);
        self
    }

    /// Turns this into a per-partition policy: the id becomes the base of one transactional id
    /// per source partition (`"{base}-p{partition}"`), pairing into
    /// [`TransactionalPartitions`].
    ///
    /// Each partition is isolated in a transaction of its own, and the same partition is always
    /// handed the same publisher. A lane whose producer dies goes on under a derived id; what a
    /// rebalance allows is said on [`TransactionalPartitions`].
    ///
    /// # Examples
    ///
    /// ```
    /// use ruststream_rdkafka::prelude::*;
    /// # use serde::{Deserialize, Serialize};
    /// # #[derive(Deserialize)]
    /// # struct Invoice { id: u64, lines: u64 }
    /// # #[derive(Serialize, Outgoing)]
    /// # #[outgoing(name = "invoice-lines")]
    /// # struct InvoiceLine { invoice_id: u64, line: u64 }
    /// # #[subscriber(KafkaTopic::new("invoices").commit(Commit::Tracked), workers(4, by_key))]
    /// # async fn bill(
    /// #     invoice: &Invoice,
    /// #     Ctx(partition): Ctx<Partition>,
    /// #     Out(lanes): Out<impl PartitionLanes>,
    /// # ) -> HandlerOutcome {
    /// #     let lane = match lanes.for_partition(partition).await {
    /// #         Ok(lane) => lane,
    /// #         Err(err) => {
    /// #             tracing::warn!(invoice.id, error = %err, "no lane for the partition");
    /// #             return HandlerOutcome::retry();
    /// #         }
    /// #     };
    /// #     if let Err(err) = lane.begin_transaction().await {
    /// #         tracing::warn!(invoice.id, error = %err, "transaction not begun");
    /// #         return HandlerOutcome::retry();
    /// #     }
    /// #     for line in 0..invoice.lines {
    /// #         let entry = InvoiceLine { invoice_id: invoice.id, line };
    /// #         if let Err(err) = lane.message(&entry).publish().await {
    /// #             tracing::warn!(invoice.id, error = %err, "invoice line not published");
    /// #             if let Err(err) = lane.abort().await {
    /// #                 tracing::warn!(invoice.id, error = %err, "transaction not aborted");
    /// #             }
    /// #             return HandlerOutcome::retry();
    /// #         }
    /// #     }
    /// #     if let Err(err) = lane.commit().await {
    /// #         tracing::warn!(invoice.id, error = %err, "transaction not committed");
    /// #         return HandlerOutcome::retry();
    /// #     }
    /// #     HandlerOutcome::ack()
    /// # }
    ///
    /// fn app() -> RustStream {
    ///     RustStream::new(AppInfo::new("billing", "0.1.0")).with_broker(
    ///         KafkaBroker::new(["localhost:9092"]).default_group("billing-svc"),
    ///         |b| {
    ///             // One transactional id per source partition: "billing-svc-1-p0", "-p1", ...
    ///             b.include(bill)
    ///                 .out(
    ///                     DefaultSlot,
    ///                     Publish::default().transactional_id("billing-svc-1").per_partition(),
    ///                 )
    ///                 .build()
    ///         },
    ///     )
    /// }
    /// # let _ = app;
    /// ```
    pub fn per_partition(self) -> KafkaPartitionedPublish {
        KafkaPartitionedPublish { template: self }
    }

    /// The transactional id this policy fences with.
    #[must_use]
    pub fn id(&self) -> &str {
        &self.id
    }

    pub(crate) fn with_id(&self, id: String) -> Self {
        Self {
            queue_timeout: self.queue_timeout,
            id,
            transaction_timeout: self.transaction_timeout,
        }
    }
}

impl PublishPolicy<ConnectedKafkaBroker> for KafkaTransactionalPublish {
    type Live = KafkaTransactionalPublisher;

    async fn pair(self, connected: &ConnectedKafkaBroker) -> Result<Self::Live, PairError> {
        connected
            .transactional_publisher(self)
            .await
            .map_err(PairError::new)
    }

    /// The destination topic of this publish, which is what the channel stands for.
    #[cfg(feature = "asyncapi")]
    fn channel_bindings(&self, channel: &str) -> Bindings {
        crate::bindings::channel(channel)
    }
}

impl ConnectedKafkaBroker {
    /// A live transactional publisher: creates the transactional producer from the broker's
    /// resolved producer configuration and initializes its transactions.
    ///
    /// Async because the initialization is real work (it fences earlier producers holding the
    /// same transactional id); it runs once, when the publisher comes alive.
    ///
    /// # Errors
    ///
    /// Returns [`KafkaError::Closed`] once the connection has been shut down and
    /// [`KafkaError::Publish`] when the producer cannot be created or the initialization fails
    /// within twice the transaction's time
    /// ([`transaction_timeout`](KafkaTransactionalPublish::transaction_timeout)).
    ///
    /// # Examples
    ///
    /// A migration tool that copies a batch of records all-or-nothing:
    ///
    /// ```no_run
    /// use std::error::Error;
    ///
    /// use ruststream::Broker;
    /// use ruststream_rdkafka::prelude::*;
    /// use serde::Serialize;
    ///
    /// #[derive(Serialize, Outgoing)]
    /// #[outgoing(name = "accounts-v2")]
    /// struct Account {
    ///     id: u64,
    /// }
    ///
    /// async fn migrate(accounts: &[Account]) -> Result<(), Box<dyn Error + Send + Sync>> {
    ///     let connected = KafkaBroker::new(["localhost:9092"]).connect().await?;
    ///     let publisher = connected
    ///         .transactional_publisher(Publish::default().transactional_id("accounts-migration"))
    ///         .await?;
    ///     publisher.begin_transaction().await?;
    ///     for account in accounts {
    ///         if let Err(err) = publisher.message(account).publish().await {
    ///             publisher.abort().await?;
    ///             return Err(err.into());
    ///         }
    ///     }
    ///     publisher.commit().await?;
    ///     Ok(())
    /// }
    /// # let _ = migrate;
    /// ```
    pub async fn transactional_publisher(
        &self,
        policy: KafkaTransactionalPublish,
    ) -> Result<KafkaTransactionalPublisher, KafkaError> {
        open_transactional(self.state(), &policy).await
    }
}

/// Creates and initializes one transactional producer for `policy`.
pub(crate) async fn open_transactional(
    state: &Arc<ConnState>,
    policy: &KafkaTransactionalPublish,
) -> Result<KafkaTransactionalPublisher, KafkaError> {
    state.ensure_open(policy.id())?;
    let config = policy.producer_config(state);
    #[cfg(feature = "testing")]
    if let Some(cluster) = state.in_process() {
        // The configuration is validated as the live producer's creation would validate it, and
        // the pairing fences every earlier one with this id, as `init_transactions` does.
        create_offline(&config, RDKafkaType::RD_KAFKA_PRODUCER).map_err(KafkaError::publish)?;
        let transaction_time = transaction_time(&config)?;
        let producer = TxProducer::InProcess {
            cluster: Arc::clone(cluster),
            id: cluster.init_transactions(policy.id(), transaction_time),
        };
        return Ok(KafkaTransactionalPublisher::with(
            state,
            producer,
            policy,
            transaction_time,
        ));
    }
    let producer: FutureProducer = config.create().map_err(KafkaError::publish)?;
    let transaction_time = transaction_time(&config)?;
    // Held until the producer is initialized: a subscription of this id's pipeline that opens now
    // waits, and then leaves the id alone. The blocking call owns the guard, so that a caller
    // that goes away leaves the id locked until the call has ended.
    let mut taken = state.taken_id(policy.id()).lock_owned().await;
    // init_transactions blocks (it fences earlier producers with this id), so it runs on the
    // blocking pool. librdkafka documents twice the transaction's time as its own limit for it.
    let init = producer.clone();
    task::spawn_blocking(move || {
        init.init_transactions(transaction_time.saturating_mul(2))?;
        *taken = true;
        Ok::<_, ClientError>(())
    })
    .await
    .map_err(|err| KafkaError::Publish(Box::new(err)))?
    .map_err(KafkaError::publish)?;
    Ok(KafkaTransactionalPublisher::with(
        state,
        TxProducer::Kafka(producer),
        policy,
        transaction_time,
    ))
}

/// Ends what earlier producers of the transactional `id` left behind, once per connection: a
/// producer of the id is initialized, which aborts their open transaction, and dropped. It is
/// not the pipeline's: that one's configuration carries its policy's transaction time, which has
/// to be set when it is created and is not known here.
// The guard is not dropped early: the blocking call takes it over.
#[allow(clippy::significant_drop_tightening)]
pub(crate) async fn end_left_behind(
    state: &ConnState,
    id: &str,
    deadline: StdInstant,
) -> Result<(), KafkaError> {
    let mut taken = state.taken_id(id).lock_owned().await;
    if *taken {
        return Ok(());
    }
    let config = takeover_config(state.producer_config(), id)?;
    let left = deadline.saturating_duration_since(StdInstant::now());
    task::spawn_blocking(move || {
        let producer: BaseProducer = config.create()?;
        producer.init_transactions(left)?;
        *taken = true;
        Ok::<_, ClientError>(())
    })
    .await
    .map_err(|err| KafkaError::Publish(Box::new(err)))?
    .map_err(KafkaError::publish)
}

/// The configuration of the producer that takes the transactional `id` over, out of the broker's
/// own `producer_config`.
fn takeover_config(producer_config: &ClientConfig, id: &str) -> Result<ClientConfig, KafkaError> {
    let mut config = producer_config.clone();
    config.set("transactional.id", id);
    // It sends nothing, and a message or socket time the pipeline's own transaction time allows
    // would be refused beside this one.
    config.remove("message.timeout.ms");
    config.remove("delivery.timeout.ms");
    config.remove("socket.timeout.ms");
    // The pipeline's policy may ask for less than the broker's time because the cluster allows no
    // more, so the broker's time is not asked for here.
    let time = transaction_time(&config)?.min(TAKEOVER_TIME);
    config.set("transaction.timeout.ms", time.as_millis().to_string());
    Ok(config)
}

/// How long the cluster lets one transaction of a producer built from `config` live: its
/// `transaction.timeout.ms`, the client's default when unset.
pub(crate) fn transaction_time(config: &ClientConfig) -> Result<Duration, KafkaError> {
    let native = config.create_native_config().map_err(KafkaError::publish)?;
    let millis = native
        .get("transaction.timeout.ms")
        .map_err(KafkaError::publish)?;
    millis.parse().map(Duration::from_millis).map_err(|_| {
        KafkaError::InvalidOptions(format!("transaction.timeout.ms is not a number: {millis}"))
    })
}

/// The producer a transactional publisher runs its transactions on: a librdkafka producer, or,
/// under the `testing` feature, a producer id paired with the in-process cluster.
///
/// Without the feature there is one variant, so the type is the producer itself.
#[derive(Clone)]
enum TxProducer {
    Kafka(FutureProducer),
    #[cfg(feature = "testing")]
    InProcess {
        cluster: Arc<Cluster>,
        id: ProducerId,
    },
}

#[cfg(not(feature = "testing"))]
const _: () = assert!(size_of::<TxProducer>() == size_of::<FutureProducer>());

/// The producer in use and where its transaction stands: one lock, so that a publish takes both
/// at once.
///
/// A record is queued while a reader of this lock sees the transaction open, so it cannot slip in
/// after a commit was asked for. Readers, the publishes, copy their payloads side by side; a state
/// change waits for them.
struct Current {
    state: TxState,
    producer: TxProducer,
}

/// What the blocking calls on the producer leave behind, one at a time.
#[derive(Default)]
struct Calls {
    /// The last transaction a commit or abort ended: its begin, and whether it committed.
    ended: Option<(Instant, bool)>,
    /// How many times the producer was replaced, which numbers the derived id in use.
    replaced: u32,
}

struct TxInner {
    state: Arc<ConnState>,
    queue_timeout: Option<Duration>,
    /// `transaction.timeout.ms` in force: the cluster's limit on one transaction, and the limit
    /// of every call about one.
    transaction_time: Duration,
    id: String,
    /// Where the transaction stands. Interleaving `publish` with
    /// `begin_transaction`/`commit` from concurrent tasks is not supported: which side of the
    /// transaction boundary a concurrent publish lands on would be a race either way.
    transaction: RwLock<Current>,
    /// Held across a blocking commit, abort or replacement, so that a second caller waits for the
    /// first instead of colliding with it.
    calls: Mutex<Calls>,
    #[cfg(all(test, feature = "testing"))]
    batches: batches::Batches,
}

/// Where a publisher's transaction stands.
#[derive(Debug)]
enum TxState {
    /// No transaction: never begun, or the last one settled.
    Idle,
    /// The last begin failed, so what the caller publishes next was meant for a transaction.
    Refused,
    /// Open since its begin.
    Open(Instant),
    /// A commit was asked of the transaction begun at this instant, and its records have not all
    /// left yet, so nothing was sent.
    Flushing(Instant),
    /// `sent` was asked of the client for the transaction begun at `since`, and is not answered.
    Unresolved { sent: Sent, since: Instant },
    /// A call failed for good, so the producer runs no further transaction. `commit_in_doubt`
    /// says it was a commit, which the cluster may have applied all the same.
    Dead { cause: Cause, commit_in_doubt: bool },
}

/// Why a publisher runs no further transaction.
#[derive(Debug, Clone)]
enum Cause {
    Client(ClientError),
    /// What the in-process cluster answered.
    #[cfg(feature = "testing")]
    InProcess(Arc<str>),
}

impl Cause {
    fn error(&self) -> KafkaError {
        match self {
            Self::Client(err) => KafkaError::publish(err.clone()),
            #[cfg(feature = "testing")]
            Self::InProcess(answer) => KafkaError::Publish(answer.to_string().into()),
        }
    }
}

/// The call that ends a transaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Sent {
    Commit,
    Abort,
}

/// What an attempt to open a transaction found.
enum Next {
    Opened,
    /// An end of the transaction begun at this instant is not answered.
    Settle(Sent, Instant),
    /// The producer is dead, and to be replaced.
    Replace(Cause),
}

/// What the client says a failed commit or abort leaves to do.
enum Failure {
    /// The transaction can only be aborted.
    AbortRequired,
    /// Not answered yet: the same call again resumes it.
    Unanswered,
    /// The producer is of no further use.
    Final,
}

impl Failure {
    fn of(err: &ClientError) -> Self {
        match err {
            ClientError::Transaction(err) if err.txn_requires_abort() => Self::AbortRequired,
            ClientError::Transaction(err) if err.is_retriable() => Self::Unanswered,
            // A commit flushes first; a flush that runs out has sent nothing yet.
            ClientError::Flush(_) => Self::Unanswered,
            _ => Self::Final,
        }
    }
}

/// The part of `transaction_time` the work of a transaction has; see [`TxInner::work_time`].
pub(crate) fn work_time(transaction_time: Duration) -> Duration {
    transaction_time.saturating_sub(transaction_time / 10)
}

impl TxInner {
    fn transaction(&self) -> RwLockWriteGuard<'_, Current> {
        self.transaction
            .write()
            .expect("transaction state lock poisoned")
    }

    fn current(&self) -> RwLockReadGuard<'_, Current> {
        self.transaction
            .read()
            .expect("transaction state lock poisoned")
    }

    fn no_transaction(&self) -> KafkaError {
        KafkaError::NoTransaction {
            id: self.id.clone(),
        }
    }

    fn calls(&self) -> MutexGuard<'_, Calls> {
        self.calls.lock().expect("transaction call mutex poisoned")
    }

    /// The transactional id of the producer in use once it was replaced `replaced` times.
    fn id_after(&self, replaced: u32) -> String {
        match replaced {
            0 => self.id.clone(),
            _ => format!("{}.r{replaced}", self.id),
        }
    }

    /// Leaves the producer dead. The one place that says so in the log: what follows on it is
    /// only the callers' own retries. Quiet where the pipeline's outage already says it (`said`).
    fn die(&self, transaction: &mut Current, cause: Cause, commit_in_doubt: bool, said: bool) {
        if said {
            debug!(
                target: "ruststream_rdkafka",
                transactional_id = %self.id,
                error = %cause.error(),
                "the transactional producer is dead: the next begin_transaction replaces it",
            );
        } else {
            error!(
                target: "ruststream_rdkafka",
                transactional_id = %self.id,
                error = %cause.error(),
                "the transactional producer is dead: the next begin_transaction replaces it",
            );
        }
        transaction.state = TxState::Dead {
            cause,
            commit_in_doubt,
        };
    }

    /// Gives a dead publisher a new producer under the next derived id, and drops the dead one.
    /// A second caller waits here and finds the work done. A failure leaves the publisher dead and
    /// the number unused, for the next begin. Blocks (the new producer is initialized, and the
    /// dead one flushes as it drops), so it runs on the blocking pool.
    // The lock is held across the calls on purpose: it is what keeps the replacement single.
    #[allow(clippy::significant_drop_tightening)]
    fn replace(&self, said: bool) -> Result<(), KafkaError> {
        let mut calls = self.calls();
        let (dead, cause) = match &*self.current() {
            Current {
                state: TxState::Dead { cause, .. },
                producer,
            } => (producer.clone(), cause.clone()),
            _ => return Ok(()),
        };
        self.state.ensure_open(&self.id)?;
        let next = calls.replaced + 1;
        let new_id = self.id_after(next);
        let producer = self.successor(&dead, &new_id)?;
        {
            let mut transaction = self.transaction();
            transaction.producer = producer;
            transaction.state = TxState::Idle;
        }
        let old_id = self.id_after(calls.replaced);
        calls.replaced = next;
        drop(calls);
        if said {
            debug!(
                target: "ruststream_rdkafka",
                old_transactional_id = %old_id,
                transactional_id = %new_id,
                cause = %cause.error(),
                "the dead transactional producer is replaced",
            );
        } else {
            warn!(
                target: "ruststream_rdkafka",
                old_transactional_id = %old_id,
                transactional_id = %new_id,
                cause = %cause.error(),
                "the dead transactional producer is replaced",
            );
        }
        drop(dead);
        Ok(())
    }

    /// Creates and initializes a producer under `id`, of the same kind as `dead`.
    fn successor(&self, dead: &TxProducer, id: &str) -> Result<TxProducer, KafkaError> {
        match dead {
            TxProducer::Kafka(_) => {
                let mut config = self.state.producer_config().clone();
                config.set("transactional.id", id);
                config.set(
                    "transaction.timeout.ms",
                    self.transaction_time.as_millis().to_string(),
                );
                let producer: FutureProducer = config.create().map_err(KafkaError::publish)?;
                self.initialize(&producer)?;
                Ok(TxProducer::Kafka(producer))
            }
            #[cfg(feature = "testing")]
            TxProducer::InProcess { cluster, .. } => Ok(TxProducer::InProcess {
                id: cluster.init_transactions(id, self.transaction_time),
                cluster: Arc::clone(cluster),
            }),
        }
    }

    /// Initializes a replacement within one transaction's time, in calls of [`CALL_SLICE`] so
    /// that a closed broker ends the wait. Blocks.
    fn initialize(&self, producer: &FutureProducer) -> Result<(), KafkaError> {
        let deadline = Instant::now() + self.transaction_time;
        loop {
            self.state.ensure_open(&self.id)?;
            let turn = Instant::now();
            let Err(err) = producer.init_transactions(CALL_SLICE) else {
                return Ok(());
            };
            if !matches!(Failure::of(&err), Failure::Unanswered) || Instant::now() >= deadline {
                return Err(KafkaError::publish(err));
            }
            pace(turn);
        }
    }

    fn unknown(&self) -> KafkaError {
        KafkaError::TransactionOutcomeUnknown {
            id: self.id.clone(),
        }
    }

    fn went_through(&self) -> KafkaError {
        KafkaError::Publish(
            format!(
                "the commit on publisher {} went through before the abort; there is nothing left \
                 to abort",
                self.id
            )
            .into(),
        )
    }

    /// Answers an abort whose transaction ended on a failed commit: nothing of it is visible,
    /// unless the producer died on that commit, which the cluster may have applied before.
    fn undone(&self) -> Result<(), KafkaError> {
        match &self.current().state {
            TxState::Dead {
                cause,
                commit_in_doubt: true,
            } => Err(KafkaError::Publish(
                format!(
                    "the commit on publisher {} may have gone through before the abort: the \
                     producer died on it ({})",
                    self.id,
                    cause.error()
                )
                .into(),
            )),
            _ => Ok(()),
        }
    }

    /// Finishes the call the transaction begun at `since` waits for, on behalf of a caller that
    /// asked for `asked`, waiting for the answer until `deadline`. Blocks, so it runs on the
    /// blocking pool, where it also completes when the caller's future is dropped.
    // The lock is held across the call on purpose: it is what makes a second caller wait.
    #[allow(clippy::significant_drop_tightening)]
    fn settle(
        &self,
        producer: &FutureProducer,
        asked: Sent,
        since: Instant,
        deadline: Instant,
    ) -> Result<(), KafkaError> {
        let mut calls = self.calls();
        let sent = {
            let mut transaction = self.transaction();
            match transaction.state {
                TxState::Flushing(current) if current == since => {
                    // With no commit sent there is nothing to settle before an abort.
                    if asked == Sent::Abort {
                        transaction.state = TxState::Unresolved { sent: asked, since };
                    }
                    Some(asked)
                }
                TxState::Unresolved {
                    sent,
                    since: current,
                } if current == since => Some(sent),
                _ => None,
            }
        };
        let Some(sent) = sent else {
            // Another call ended it while this one waited for the lock.
            return match (asked, calls.ended == Some((since, true))) {
                (Sent::Abort, false) if calls.ended == Some((since, false)) => self.undone(),
                (Sent::Commit, true) | (Sent::Abort, false) => Ok(()),
                (Sent::Abort, true) => Err(self.went_through()),
                (Sent::Commit, false) => Err(self.no_transaction()),
            };
        };
        let result = match sent {
            Sent::Commit => self.send_commit(producer, since, deadline),
            Sent::Abort => self.send_abort(producer, deadline),
        };
        let unanswered = matches!(
            self.current().state,
            TxState::Flushing(_) | TxState::Unresolved { .. }
        );
        if !unanswered {
            calls.ended = Some((since, sent == Sent::Commit && result.is_ok()));
        }
        match (asked, sent) {
            (Sent::Abort, Sent::Commit) if !unanswered => match result {
                Ok(()) => Err(self.went_through()),
                Err(_) => self.undone(),
            },
            (Sent::Commit, Sent::Abort) if !unanswered => {
                result.and_then(|()| Err(self.no_transaction()))
            }
            _ => result,
        }
    }

    fn send_commit(
        &self,
        producer: &FutureProducer,
        since: Instant,
        deadline: Instant,
    ) -> Result<(), KafkaError> {
        // Only the first call of a transaction gets here with its records unflushed: a flush
        // that failed on a resumed commit would abort a commit already sent.
        let mut resumed = !matches!(self.current().state, TxState::Flushing(_));
        if !resumed {
            self.flush(producer, since)?;
            self.transaction().state = TxState::Unresolved {
                sent: Sent::Commit,
                since,
            };
        }
        loop {
            let turn = Instant::now();
            let Err(err) = producer.commit_transaction(CALL_SLICE) else {
                if resumed {
                    acknowledge(Instant::now() + CALL_SLICE, || {
                        producer.commit_transaction(CALL_SLICE)
                    });
                }
                self.transaction().state = TxState::Idle;
                return Ok(());
            };
            match Failure::of(&err) {
                Failure::AbortRequired => {
                    self.abandon(producer, since);
                    return Err(KafkaError::publish(err));
                }
                Failure::Unanswered => {
                    resumed = true;
                    // Before the checks: a caller that resumes past the transaction's time
                    // must not spin either.
                    pace(turn);
                    if Instant::now() >= deadline || self.state.ensure_open(&self.id).is_err() {
                        return Err(self.unknown());
                    }
                }
                Failure::Final => {
                    self.die(
                        &mut self.transaction(),
                        Cause::Client(err.clone()),
                        true,
                        false,
                    );
                    return Err(KafkaError::publish(err));
                }
            }
        }
    }

    /// How long after its begin the work of a transaction has to be over. The coordinator counts
    /// the whole time from that begin and fences the producer at its end, so the last tenth is
    /// left for the abort, or for sending the commit.
    fn work_time(&self) -> Duration {
        work_time(self.transaction_time)
    }

    /// The moment the work of the transaction begun at `since` has to be over.
    fn work_by(&self, since: Instant) -> Instant {
        since + self.work_time()
    }

    /// Waits for the transaction's records to leave before its commit is sent, aborting one whose
    /// records are still there when its work has to be over.
    fn flush(&self, producer: &FutureProducer, since: Instant) -> Result<(), KafkaError> {
        let deadline = self.work_by(since);
        loop {
            // Nothing was sent, so a closed handle has nothing to wait for.
            self.state.ensure_open(&self.id)?;
            let left = deadline.saturating_duration_since(Instant::now());
            let Err(err) = producer.flush(left.min(CALL_SLICE)) else {
                return Ok(());
            };
            if Instant::now() >= deadline {
                self.abandon(producer, since);
                return Err(KafkaError::publish(err));
            }
        }
    }

    /// Aborts the transaction a commit could not go through with.
    fn abandon(&self, producer: &FutureProducer, since: Instant) {
        self.transaction().state = TxState::Unresolved {
            sent: Sent::Abort,
            since,
        };
        if let Err(err) = self.send_abort(producer, Instant::now() + self.transaction_time) {
            warn!(
                target: "ruststream_rdkafka",
                transactional_id = %self.id,
                error = %err,
                "the abort after a failed commit failed",
            );
        }
    }

    fn send_abort(&self, producer: &FutureProducer, deadline: Instant) -> Result<(), KafkaError> {
        loop {
            let turn = Instant::now();
            let Err(err) = producer.abort_transaction(CALL_SLICE) else {
                // Always: whether an earlier call left this abort unanswered is not recorded.
                acknowledge(Instant::now() + CALL_SLICE, || {
                    producer.abort_transaction(CALL_SLICE)
                });
                self.transaction().state = TxState::Idle;
                return Ok(());
            };
            if matches!(Failure::of(&err), Failure::Final) {
                self.die(
                    &mut self.transaction(),
                    Cause::Client(err.clone()),
                    false,
                    false,
                );
                return Err(KafkaError::publish(err));
            }
            if Instant::now() >= deadline || self.state.ensure_open(&self.id).is_err() {
                return Err(KafkaError::publish(err));
            }
            pace(turn);
        }
    }
}

/// A live publisher that produces inside Kafka transactions.
///
/// Records between `begin_transaction` and `commit` become visible atomically (readers on
/// Kafka's default `read_committed` isolation see all of them or none); `abort` discards them
/// broker-side.
///
/// Its transactional producer is created and initialized when the
/// [`KafkaTransactionalPublish`] policy pairs, so nothing is lazy here: the handle is fenced
/// from the moment it exists. Clones share one producer and one transaction state.
///
/// When the cluster fences the producer (another instance took its id, or its transaction ran past
/// its time) or the client declares it dead for another reason, nothing of that transaction is
/// sent again. The next `begin_transaction` creates a new producer under the configured id with
/// `.r1` appended, then `.r2` and so on, which fences nobody, and logs a warning naming both ids
/// and the cause. A replacement that fails answers after a second and is tried again by the next
/// call. The id has to be unique per running instance: a shared one does not keep two instances
/// from both writing. A lane of [`TransactionalPartitions`] is replaced the same way.
///
/// Outside an open transaction the handle publishes like a plain one, unless the last
/// `begin_transaction` failed, a commit is still flushing, a commit or an abort is unanswered or
/// the producer is dead. A second
/// `begin_transaction` reports [`KafkaError::TransactionBusy`], and a `commit` or `abort` with
/// nothing open reports [`KafkaError::NoTransaction`].
///
/// A commit or abort the cluster did not answer in time is remembered: the next call on the
/// publisher resumes it before it does anything else. A scope that ends without `commit` or
/// `abort` leaves its transaction open until someone aborts it.
///
/// After the cluster refused a record of a transaction, the next transaction to that partition may
/// fail too: its publish and its commit return an error, and the one after it works. The service
/// repeats it like any failed transaction. The producer's `message.max.bytes` at least 100 bytes
/// below the topic's `max.message.bytes` keeps the size of a record from causing this.
///
/// # Examples
///
/// A handler receives the publisher through an `Out` slot bounded by the core's
/// [`TransactionalPublisher`] capability, so its body names nothing of this crate's:
///
/// ```
/// # #[cfg(feature = "json")]
/// # mod demo {
/// use ruststream_rdkafka::prelude::*;
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Deserialize)]
/// struct Refund {
///     order_id: u64,
///     lines: u64,
/// }
///
/// #[derive(Serialize, Outgoing)]
/// #[outgoing(name = "refund-lines")]
/// struct RefundLine {
///     order_id: u64,
///     line: u64,
/// }
///
/// #[derive(OutSlot)]
/// #[publishes(RefundLine)]
/// struct Lines;
///
/// #[subscriber(KafkaTopic::new("refunds").commit(Commit::Tracked))]
/// async fn refund(
///     order: &Refund,
///     Out(lines): Out<impl TransactionalPublisher, Lines>,
/// ) -> HandlerOutcome {
///     if let Err(err) = lines.begin_transaction().await {
///         tracing::warn!(order.order_id, error = %err, "transaction not begun");
///         return HandlerOutcome::retry();
///     }
///     for line in 0..order.lines {
///         let entry = RefundLine {
///             order_id: order.order_id,
///             line,
///         };
///         if let Err(err) = lines.message(&entry).publish().await {
///             tracing::warn!(order.order_id, error = %err, "refund line not published");
///             if let Err(err) = lines.abort().await {
///                 tracing::warn!(order.order_id, error = %err, "transaction not aborted");
///             }
///             return HandlerOutcome::retry();
///         }
///     }
///     if let Err(err) = lines.commit().await {
///         tracing::warn!(order.order_id, error = %err, "transaction not committed");
///         return HandlerOutcome::retry();
///     }
///     HandlerOutcome::ack()
/// }
///
/// fn app() -> RustStream {
///     RustStream::new(AppInfo::new("refunds", "0.1.0")).with_broker(
///         KafkaBroker::new(["localhost:9092"]).default_group("refunds-svc"),
///         |b| {
///             b.include(refund)
///                 .out(Lines, Publish::default().transactional_id("refunds-svc-1"))
///                 .build()
///         },
///     )
/// }
/// # }
/// # fn main() {}
/// ```
#[derive(Clone)]
pub struct KafkaTransactionalPublisher {
    inner: Arc<TxInner>,
}

#[cfg(all(test, feature = "testing"))]
impl KafkaTransactionalPublisher {
    /// The producer batches of this publisher, for the model.
    pub(crate) fn batches(&self) -> &batches::Batches {
        &self.inner.batches
    }

    /// What the record gets for the time it spends in a batch: the batch's refusal, or the
    /// client's purge where its transaction ended meanwhile.
    async fn batched(&self, destination: &str, payload: &[u8]) -> Option<KafkaError> {
        let open = || match self.inner.current().state {
            TxState::Open(since) => Some(since),
            _ => None,
        };
        let queued_in = open();
        let answer = self.inner.batches.join(destination, payload, queued_in);
        if let Some(refusal) = answer.await {
            return Some(refusal);
        }
        (queued_in.is_some() && open() != queued_in).then(batches::purged)
    }
}

#[cfg(all(test, feature = "testing"))]
pub(crate) mod batches;

impl fmt::Debug for KafkaTransactionalPublisher {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KafkaTransactionalPublisher")
            .field("id", &self.inner.id)
            .field("transaction_time", &self.inner.transaction_time)
            .finish_non_exhaustive()
    }
}

impl KafkaTransactionalPublisher {
    fn with(
        state: &Arc<ConnState>,
        producer: TxProducer,
        policy: &KafkaTransactionalPublish,
        transaction_time: Duration,
    ) -> Self {
        Self {
            inner: Arc::new(TxInner {
                state: Arc::clone(state),
                queue_timeout: policy.queue_timeout,
                transaction_time,
                id: policy.id.clone(),
                transaction: RwLock::new(Current {
                    state: TxState::Idle,
                    producer,
                }),
                #[cfg(all(test, feature = "testing"))]
                batches: batches::Batches::default(),
                calls: Mutex::new(Calls::default()),
            }),
        }
    }

    /// The configured transactional id. A producer that replaced a dead one runs under a derived
    /// id (`{id}.r1`, `{id}.r2`, ..); this keeps returning the configured one.
    #[must_use]
    pub fn id(&self) -> &str {
        &self.inner.id
    }

    /// How long a publish waits for room in the producer's queue; `None` waits without limit.
    pub(crate) fn queue_timeout(&self) -> Option<Duration> {
        self.inner.queue_timeout
    }

    /// The transaction's own time, the native `transaction.timeout.ms`.
    pub(crate) fn transaction_time(&self) -> Duration {
        self.inner.transaction_time
    }

    pub(crate) fn outcome_unknown(&self) -> KafkaError {
        self.inner.unknown()
    }

    pub(crate) fn state(&self) -> &Arc<ConnState> {
        &self.inner.state
    }

    /// Why a record meant for a transaction is not taken in `state`. It never leaves outside one.
    fn refusal(&self, state: &TxState) -> KafkaError {
        match state {
            TxState::Unresolved {
                sent: Sent::Commit, ..
            } => self.inner.unknown(),
            _ => self.no_transaction(),
        }
    }

    /// Tries once to queue `record` into the transaction begun at `began`, which a first try takes
    /// from the one open.
    fn try_queue<'a>(
        &self,
        record: FutureRecord<'a, [u8], [u8]>,
        began: &mut Option<Instant>,
        #[cfg(feature = "testing")] msg: &OutgoingMessage<'_>,
        #[cfg(feature = "testing")] options: Option<&KafkaOptions>,
    ) -> Attempt<'a> {
        // Held over the queuing: the state seen is the one the record is queued in.
        let current = self.inner.current();
        match (&current.state, *began) {
            (TxState::Open(since), None) => *began = Some(*since),
            (TxState::Open(since), Some(first)) if *since == first => {}
            (TxState::Idle, None) => return Attempt::Idle,
            (state, _) => return Attempt::Answered(Err(self.refusal(state))),
        }
        match &current.producer {
            TxProducer::Kafka(producer) => match producer.send_result(record) {
                Ok(delivery) => Attempt::Queued(delivery),
                Err((ClientError::MessageProduction(RDKafkaErrorCode::QueueFull), record)) => {
                    Attempt::Full(record)
                }
                Err((err, _record)) => Attempt::Answered(Err(KafkaError::publish(err))),
            },
            #[cfg(feature = "testing")]
            TxProducer::InProcess { cluster, id } => {
                Attempt::Answered(produce_in_process(cluster, msg, options, Some(id)))
            }
        }
    }

    /// Publishes `msg` outside any transaction, through the connection's plain producer, waiting
    /// for room in its queue for at most this publisher's `queue_timeout`.
    pub(crate) async fn send_outside<'msg>(
        &self,
        msg: OutgoingMessage<'msg>,
        options: Option<&KafkaOptions>,
    ) -> KafkaOutcome<'msg> {
        send_plain(&self.inner.state, self.inner.queue_timeout, msg, options).await
    }

    /// Publishes `msg` into the open transaction, waiting for room in the producer's queue for
    /// at most `queue_timeout`. Hands `msg` back, unsent, when none was begun or the last one
    /// settled. Sets `unqueued` where the answer came at once, without the record being queued.
    async fn send_transactional<'msg>(
        &self,
        msg: OutgoingMessage<'msg>,
        options: Option<&KafkaOptions>,
        unqueued: &mut bool,
    ) -> Result<KafkaOutcome<'msg>, OutgoingMessage<'msg>> {
        let sent = {
            let parts = convert::headers_for_publish(msg.headers());
            let mut record = future_record(&msg, parts.key.as_deref(), parts.headers, options);
            let mut began = None;
            let mut full_since = None;
            let sent = loop {
                let attempt = self.try_queue(
                    record,
                    &mut began,
                    #[cfg(feature = "testing")]
                    &msg,
                    #[cfg(feature = "testing")]
                    options,
                );
                match attempt {
                    Attempt::Idle => break None,
                    Attempt::Answered(answer) => {
                        *unqueued = true;
                        break Some(answer);
                    }
                    Attempt::Queued(delivery) => {
                        break Some(delivery.await.map_or_else(
                            // The producer went away without a report.
                            |_canceled| Err(KafkaError::publish(ClientError::Canceled)),
                            delivered,
                        ));
                    }
                    Attempt::Full(back) => {
                        let since = *full_since.get_or_insert_with(Instant::now);
                        if self
                            .inner
                            .queue_timeout
                            .is_some_and(|limit| since.elapsed() >= limit)
                        {
                            break Some(Err(KafkaError::publish(ClientError::MessageProduction(
                                RDKafkaErrorCode::QueueFull,
                            ))));
                        }
                        record = back;
                        sleep(QUEUE_FULL_PAUSE).await;
                    }
                }
            };
            if sent.is_some() && parts.source {
                letter::warn_bypass(&self.inner.state, msg.name(), msg.headers());
            }
            sent
        };
        match sent {
            None => Err(msg),
            Some(Ok(())) => Ok(Ok(())),
            Some(Err(error)) => Ok(refused(error, msg)),
        }
    }

    /// Whether the publisher died on a commit it cannot tell the outcome of.
    pub(crate) fn commit_in_doubt(&self) -> bool {
        matches!(
            self.inner.current().state,
            TxState::Dead {
                commit_in_doubt: true,
                ..
            }
        )
    }

    /// Whether the cluster or the client declared the producer in use dead, fenced by another
    /// instance for example: it takes no record any more, whichever it is.
    pub(crate) fn producer_failed(&self) -> bool {
        match &self.inner.current().producer {
            TxProducer::Kafka(producer) => producer.client().fatal_error().is_some(),
            #[cfg(feature = "testing")]
            TxProducer::InProcess { cluster, id } => cluster.is_fenced(id),
        }
    }

    /// The producer of the open transaction.
    fn in_transaction(&self) -> Result<TxProducer, KafkaError> {
        let transaction = self.inner.transaction();
        match transaction.state {
            TxState::Open(_) => Ok(transaction.producer.clone()),
            _ => Err(self.no_transaction()),
        }
    }

    /// Runs the call the transaction begun at `since` waits for on the blocking pool.
    async fn settle(
        &self,
        producer: FutureProducer,
        asked: Sent,
        since: Instant,
        deadline: Instant,
    ) -> Result<(), KafkaError> {
        let inner = Arc::clone(&self.inner);
        task::spawn_blocking(move || inner.settle(&producer, asked, since, deadline))
            .await
            .map_err(|err| KafkaError::Publish(Box::new(err)))?
    }

    /// How long the work of one transaction may take, out of the transaction's time.
    pub(crate) fn work_time(&self) -> Duration {
        self.inner.work_time()
    }

    /// The moment the work of the transaction under way has to be over. Now, when none is.
    pub(crate) fn work_deadline(&self) -> Instant {
        match self.inner.transaction().state {
            TxState::Open(since) | TxState::Flushing(since) | TxState::Unresolved { since, .. } => {
                self.inner.work_by(since)
            }
            TxState::Idle | TxState::Refused | TxState::Dead { .. } => Instant::now(),
        }
    }

    /// Ends the transaction with `asked`, or settles the call an earlier end left unanswered.
    // Each guard spans its check and the state change that claims the transaction.
    #[allow(clippy::significant_drop_tightening)]
    async fn end(&self, asked: Sent) -> Result<(), KafkaError> {
        self.inner.state.ensure_open(&self.inner.id)?;
        let (producer, since) = {
            let mut transaction = self.inner.transaction();
            let producer = match transaction.producer.clone() {
                TxProducer::Kafka(producer) => producer,
                #[cfg(feature = "testing")]
                TxProducer::InProcess { cluster, id } => {
                    if !matches!(transaction.state, TxState::Open(_)) {
                        return Err(self.inner.no_transaction());
                    }
                    // A failed commit closes the transaction too, as on the live path.
                    transaction.state = TxState::Idle;
                    let ended = match asked {
                        Sent::Commit => cluster.commit(&id),
                        Sent::Abort => cluster.abort(&id),
                    };
                    // The cluster refuses an end only to a producer it has fenced.
                    if let Err(err) = &ended {
                        let cause = Cause::InProcess(err.to_string().into());
                        self.inner.die(&mut transaction, cause, false, false);
                    }
                    return ended;
                }
            };
            let since = match transaction.state {
                TxState::Open(since) => {
                    transaction.state = match asked {
                        Sent::Commit => TxState::Flushing(since),
                        Sent::Abort => TxState::Unresolved { sent: asked, since },
                    };
                    since
                }
                TxState::Flushing(since) | TxState::Unresolved { since, .. } => since,
                TxState::Idle | TxState::Refused | TxState::Dead { .. } => {
                    return Err(self.inner.no_transaction());
                }
            };
            (producer, since)
        };
        let deadline = match asked {
            Sent::Commit => since + self.inner.transaction_time,
            Sent::Abort => Instant::now() + self.inner.transaction_time,
        };
        self.settle(producer, asked, since, deadline).await
    }

    /// [`begin_transaction`](TransactionalPublisher::begin_transaction) without the pause of a
    /// dead publisher, for a caller that holds something others wait for.
    pub(crate) async fn begin(&self) -> Result<(), KafkaError> {
        self.begin_while(false).await
    }

    /// [`begin`](Self::begin) for a caller that has already said why transactions do not open
    /// (`said`), so the producer's own lines about its death and replacement are not said again.
    pub(crate) async fn begin_while(&self, said: bool) -> Result<(), KafkaError> {
        self.inner.state.ensure_open(&self.inner.id)?;
        // One recovery per call: an unanswered end is settled, or a dead producer is replaced.
        // What it leaves behind is answered to the caller.
        match self.try_begin(said)? {
            Next::Opened => return Ok(()),
            Next::Replace(_) => self.replace(said).await?,
            Next::Settle(sent, since) => {
                let producer = self.inner.current().producer.clone();
                let producer = match producer {
                    TxProducer::Kafka(producer) => producer,
                    // The in-process cluster answers every call at once.
                    #[cfg(feature = "testing")]
                    TxProducer::InProcess { .. } => return Err(self.inner.unknown()),
                };
                let deadline = Instant::now() + self.inner.transaction_time;
                let settled = self.settle(producer, sent, since, deadline).await;
                if sent == Sent::Commit && settled.is_ok() {
                    warn!(
                        target: "ruststream_rdkafka",
                        transactional_id = %self.inner.id,
                        "an earlier commit that was not answered in time went through",
                    );
                }
            }
        }
        match self.try_begin(said)? {
            Next::Opened => Ok(()),
            Next::Replace(cause) => Err(cause.error()),
            Next::Settle(..) => Err(self.inner.unknown()),
        }
    }

    /// Replaces the dead producer on the blocking pool, where it also completes when the caller's
    /// future is dropped.
    async fn replace(&self, said: bool) -> Result<(), KafkaError> {
        // The in-process cluster answers at once, so the harness sees no work off the runtime.
        #[cfg(feature = "testing")]
        if self.inner.state.in_process().is_some() {
            return self.inner.replace(said);
        }
        let inner = Arc::clone(&self.inner);
        task::spawn_blocking(move || inner.replace(said))
            .await
            .map_err(|err| KafkaError::Publish(Box::new(err)))?
    }

    /// Holds back the caller of a dead publisher, so that a handler that answers `retry()` tries
    /// about once a second. Ends early when the broker closes.
    pub(crate) async fn pause_if_dead(&self) {
        let dead = matches!(self.inner.current().state, TxState::Dead { .. });
        if dead {
            pause(&self.inner.state).await;
        }
    }

    /// Holds back a publish whose window did not open, whatever stopped it: its record is read
    /// again, and no sooner than this. Ends early when the broker closes.
    pub(crate) async fn pause_after_failed_begin(&self) {
        pause(&self.inner.state).await;
    }

    /// Opens a transaction if nothing stands in the way, or names what does.
    // The guard spans the begin call on purpose, so clippy's earlier drop would be a race.
    #[allow(clippy::significant_drop_tightening)]
    fn try_begin(&self, said: bool) -> Result<Next, KafkaError> {
        // The guard spans the begin call: check-and-begin must be atomic so two concurrent
        // begins cannot both pass the check.
        let mut transaction = self.inner.transaction();
        match &transaction.state {
            TxState::Idle | TxState::Refused => {}
            TxState::Open(_) => {
                return Err(KafkaError::TransactionBusy {
                    id: self.inner.id.clone(),
                });
            }
            TxState::Flushing(since) => return Ok(Next::Settle(Sent::Commit, *since)),
            TxState::Unresolved { sent, since } => return Ok(Next::Settle(*sent, *since)),
            TxState::Dead { cause, .. } => return Ok(Next::Replace(cause.clone())),
        }
        match transaction.producer.clone() {
            TxProducer::Kafka(producer) => {
                if let Err(err) = producer.begin_transaction() {
                    if matches!(&err, ClientError::Transaction(err) if err.is_fatal()) {
                        self.inner
                            .die(&mut transaction, Cause::Client(err.clone()), false, said);
                    } else {
                        transaction.state = TxState::Refused;
                    }
                    return Err(KafkaError::publish(err));
                }
            }
            #[cfg(feature = "testing")]
            TxProducer::InProcess { cluster, id } => {
                if let Err(err) = cluster.begin(&id, self.inner.state.runtime()) {
                    let cause = Cause::InProcess(err.to_string().into());
                    self.inner.die(&mut transaction, cause, false, said);
                    return Err(err);
                }
            }
        }
        transaction.state = TxState::Open(Instant::now());
        Ok(Next::Opened)
    }

    fn no_transaction(&self) -> KafkaError {
        self.inner.no_transaction()
    }

    /// Publishes `msg` into the open transaction, and never outside one: the EOS pipeline's
    /// publish, whose window may abort while the record is on its way here.
    pub(crate) async fn publish_in_transaction<'msg>(
        &self,
        msg: OutgoingMessage<'msg>,
        options: Option<&KafkaOptions>,
        unqueued: &mut bool,
    ) -> KafkaOutcome<'msg> {
        if let Err(error) = self.inner.state.ensure_open(msg.name()) {
            return refused(error, msg);
        }
        #[cfg(all(test, feature = "testing"))]
        if let Some(error) = self.batched(msg.name(), msg.payload()).await {
            return refused(error, msg);
        }
        match self.send_transactional(msg, options, unqueued).await {
            Ok(outcome) => outcome,
            Err(msg) => refused(self.no_transaction(), msg),
        }
    }

    /// Adds consumed source offsets (and their group's metadata) to the open transaction, so
    /// they commit atomically with the records published into it. The EOS pipeline's commit
    /// path; must run between `begin_transaction` and `commit`.
    pub(crate) async fn send_offsets(
        &self,
        offsets: TopicPartitionList,
        metadata: ConsumerGroupMetadata,
    ) -> Result<(), KafkaError> {
        self.inner.state.ensure_open(&self.inner.id)?;
        let producer = match self.in_transaction()? {
            TxProducer::Kafka(producer) => producer,
            #[cfg(feature = "testing")]
            TxProducer::InProcess { .. } => {
                return Err(KafkaError::InvalidOptions(
                    "librdkafka offsets reached an in-process transaction".to_owned(),
                ));
            }
        };
        let timeout = self
            .work_deadline()
            .saturating_duration_since(Instant::now());
        task::spawn_blocking(move || {
            producer.send_offsets_to_transaction(&offsets, &metadata, timeout)
        })
        .await
        .map_err(|err| KafkaError::Publish(Box::new(err)))?
        .map_err(KafkaError::publish)
    }
}

#[cfg(feature = "testing")]
impl KafkaTransactionalPublisher {
    /// Adds consumed positions to the open transaction on the in-process cluster, to commit into
    /// `group` with it: the in-process counterpart of [`send_offsets`](Self::send_offsets).
    pub(crate) fn send_offsets_in_process(
        &self,
        group: &str,
        positions: &[((Str, i32), i64)],
    ) -> Result<(), KafkaError> {
        self.inner.state.ensure_open(&self.inner.id)?;
        match self.in_transaction()? {
            TxProducer::InProcess { cluster, id } => cluster.send_offsets(&id, group, positions),
            TxProducer::Kafka(_) => Err(KafkaError::InvalidOptions(
                "in-process offsets reached a librdkafka transaction".to_owned(),
            )),
        }
    }
}

impl Publisher for KafkaTransactionalPublisher {
    // The same record as the plain publisher's, inside a transaction.
    type Payload = Lend;
    type Error = KafkaError;
    type Options = KafkaOptions;

    /// Publishes `msg` to the topic named by [`OutgoingMessage::name`]. Inside an open
    /// transaction the record joins it; on a publisher that never began one, or settled the last
    /// one, it goes out through the broker's shared plain producer.
    ///
    /// # Errors
    ///
    /// Returns [`KafkaError::Closed`] once the connection this handle aliases has been shut
    /// down, [`KafkaError::NoTransaction`] after a failed `begin_transaction` and while the producer
    /// is dead (until the next `begin_transaction` replaces it),
    /// [`KafkaError::TransactionOutcomeUnknown`] while a
    /// commit is unanswered, and [`KafkaError::Publish`] when the cluster rejects the record or
    /// the delivery times out. A record that still waits for room in the producer queue when a
    /// concurrent task calls `commit` or `abort` is not sent, neither in a later transaction nor
    /// outside one: its publish returns [`KafkaError::NoTransaction`], or
    /// [`KafkaError::TransactionOutcomeUnknown`] while that commit is unanswered. The record
    /// comes back with the error.
    ///
    /// # Cancel safety
    ///
    /// Not cancel safe: dropping the future may leave the record in flight, delivered or not.
    async fn send<'msg>(
        &self,
        msg: OutgoingMessage<'msg>,
        options: Option<&Self::Options>,
        _by: FromFramework,
    ) -> KafkaOutcome<'msg> {
        if let Err(error) = self.inner.state.ensure_open(msg.name()) {
            return refused(error, msg);
        }
        match self.send_transactional(msg, options, &mut false).await {
            Ok(outcome) => outcome,
            Err(msg) => self.send_outside(msg, options).await,
        }
    }
}

impl TransactionalPublisher for KafkaTransactionalPublisher {
    /// Begins a Kafka transaction.
    ///
    /// One producer runs one transaction at a time, so beginning while one is open is an
    /// error, not a queue: a second begin means two flows share one publisher, and silently
    /// merging their messages into one transaction would commit one flow's records with the
    /// other's. Concurrent transactional flows use distinct publishers (see
    /// [`TransactionalPartitions`]).
    ///
    /// A commit or an abort still running, or not answered when its call gave up, is settled
    /// first, for at most the policy's
    /// [`transaction_timeout`](KafkaTransactionalPublish::transaction_timeout). A commit that
    /// turns out to have gone through is logged as a warning.
    ///
    /// A dead producer is replaced here, under a derived id, for at most the transaction's time.
    /// A replacement that fails answers after a second, so a handler that answers `retry()` tries
    /// about once a second; closing the broker ends that wait. The death is logged once, as an
    /// error that names the cause, and the replacement once, as a warning.
    ///
    /// # Errors
    ///
    /// Returns [`KafkaError::TransactionBusy`] when a transaction is already open on this
    /// publisher (or a clone sharing it), [`KafkaError::TransactionOutcomeUnknown`] when an
    /// earlier call stays unanswered, [`KafkaError::Closed`] after the broker shut down, and
    /// [`KafkaError::Publish`] when the begin call fails, an earlier commit or abort it settles
    /// failed for good, or the replacement of a dead producer fails.
    async fn begin_transaction(&self) -> Result<(), Self::Error> {
        let begun = self.begin().await;
        if begun.is_err() {
            self.pause_if_dead().await;
        }
        begun
    }

    /// Commits the open transaction, making its records visible atomically.
    ///
    /// The call flushes the records first, until nine tenths of the transaction's time
    /// ([`transaction_timeout`](KafkaTransactionalPublish::transaction_timeout)) have passed
    /// since `begin_transaction`; a flush that runs out aborts the transaction. It then waits for
    /// the cluster's answer while the whole of that time lasts.
    ///
    /// After an error the transaction is closed, except for
    /// [`KafkaError::TransactionOutcomeUnknown`]: there the commit was sent and may still be
    /// applied, and calling `commit` again resumes it. An error the client cannot recover from
    /// (a fenced producer, for one, which is also what the cluster makes of a producer whose
    /// transaction outlived its time) leaves the producer dead: the next `begin_transaction`
    /// replaces it (see [`KafkaTransactionalPublisher`]).
    ///
    /// A transaction dropped without `commit` or `abort` stays open until someone aborts it.
    /// After a record the server refused for good, the next transaction to that partition may
    /// fail once more although the abort succeeded (librdkafka behaviour), and the one after it
    /// works.
    ///
    /// # Errors
    ///
    /// Returns [`KafkaError::NoTransaction`] when no transaction is open on this publisher,
    /// [`KafkaError::TransactionOutcomeUnknown`] when the commit is not answered in time,
    /// [`KafkaError::Closed`] after the broker shut down, and [`KafkaError::Publish`] when the
    /// commit fails.
    ///
    /// # Cancel safety
    ///
    /// Cancel safe: the call goes on when the future is dropped, and the next call on the
    /// publisher waits for it.
    async fn commit(&self) -> Result<(), Self::Error> {
        self.end(Sent::Commit).await
    }

    /// Aborts the open transaction, discarding its records broker-side.
    ///
    /// The call waits for the cluster for at most the policy's
    /// [`transaction_timeout`](KafkaTransactionalPublish::transaction_timeout). One not answered
    /// by then is resumed by the next call on the publisher. Called while an earlier commit is
    /// unanswered, it settles that commit first and reports an error if the commit went through, or
    /// may have: the producer died on it.
    ///
    /// A transaction dropped without `commit` or `abort` stays open until someone aborts it.
    /// After a record the server refused for good, the next transaction to that partition may
    /// fail once more although the abort succeeded (librdkafka behaviour), and the one after it
    /// works.
    ///
    /// # Errors
    ///
    /// Returns [`KafkaError::NoTransaction`] when no transaction is open on this publisher,
    /// [`KafkaError::TransactionOutcomeUnknown`] when an earlier commit stays unanswered,
    /// [`KafkaError::Closed`] after the broker shut down, and [`KafkaError::Publish`] when the
    /// abort fails, or the commit it was asked to undo went through or may have.
    ///
    /// # Cancel safety
    ///
    /// Cancel safe, as [`commit`](TransactionalPublisher::commit) is.
    async fn abort(&self) -> Result<(), Self::Error> {
        self.end(Sent::Abort).await
    }
}

/// The publish policy of [`TransactionalPartitions`], reached from
/// [`KafkaTransactionalPublish::per_partition`].
///
/// # Examples
///
/// ```
/// use ruststream_rdkafka::prelude::*;
/// # use serde::{Deserialize, Serialize};
/// # #[derive(Deserialize)]
/// # struct Invoice { id: u64, lines: u64 }
/// # #[derive(Serialize, Outgoing)]
/// # #[outgoing(name = "invoice-lines")]
/// # struct InvoiceLine { invoice_id: u64, line: u64 }
/// # #[subscriber(KafkaTopic::new("invoices").commit(Commit::Tracked), workers(4, by_key))]
/// # async fn bill(
/// #     invoice: &Invoice,
/// #     Ctx(partition): Ctx<Partition>,
/// #     Out(lanes): Out<impl PartitionLanes>,
/// # ) -> HandlerOutcome {
/// #     let lane = match lanes.for_partition(partition).await {
/// #         Ok(lane) => lane,
/// #         Err(err) => {
/// #             tracing::warn!(invoice.id, error = %err, "no lane for the partition");
/// #             return HandlerOutcome::retry();
/// #         }
/// #     };
/// #     if let Err(err) = lane.begin_transaction().await {
/// #         tracing::warn!(invoice.id, error = %err, "transaction not begun");
/// #         return HandlerOutcome::retry();
/// #     }
/// #     for line in 0..invoice.lines {
/// #         let entry = InvoiceLine { invoice_id: invoice.id, line };
/// #         if let Err(err) = lane.message(&entry).publish().await {
/// #             tracing::warn!(invoice.id, error = %err, "invoice line not published");
/// #             if let Err(err) = lane.abort().await {
/// #                 tracing::warn!(invoice.id, error = %err, "transaction not aborted");
/// #             }
/// #             return HandlerOutcome::retry();
/// #         }
/// #     }
/// #     if let Err(err) = lane.commit().await {
/// #         tracing::warn!(invoice.id, error = %err, "transaction not committed");
/// #         return HandlerOutcome::retry();
/// #     }
/// #     HandlerOutcome::ack()
/// # }
///
/// fn app() -> RustStream {
///     RustStream::new(AppInfo::new("billing", "0.1.0")).with_broker(
///         KafkaBroker::new(["localhost:9092"]).default_group("billing-svc"),
///         |b| {
///             // One transactional id per source partition: "billing-svc-1-p0", "-p1", ...
///             b.include(bill)
///                 .out(
///                     DefaultSlot,
///                     Publish::default().transactional_id("billing-svc-1").per_partition(),
///                 )
///                 .build()
///         },
///     )
/// }
/// # let _ = app;
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
#[must_use]
pub struct KafkaPartitionedPublish {
    template: KafkaTransactionalPublish,
}

impl PublishPolicy<ConnectedKafkaBroker> for KafkaPartitionedPublish {
    type Live = TransactionalPartitions;

    fn pair(
        self,
        connected: &ConnectedKafkaBroker,
    ) -> impl Future<Output = Result<Self::Live, PairError>> {
        ready(Ok(TransactionalPartitions {
            inner: Arc::new(PartitionsInner {
                state: Arc::clone(connected.state()),
                template: self.template,
                publishers: Mutex::new(HashMap::new()),
            }),
        }))
    }

    /// The destination topic of this publish, which is what the channel stands for.
    #[cfg(feature = "asyncapi")]
    fn channel_bindings(&self, channel: &str) -> Bindings {
        crate::bindings::channel(channel)
    }
}

/// Transactional publishers, one per source partition, materialized on first use.
///
/// Kafka permits one open transaction per producer and one live producer per transactional id
/// (initializing a second fences the first), so concurrent transactional handlers need one
/// producer each. The source partition is the natural scope: under the default
/// [`LaneKey::Partition`](crate::LaneKey::Partition) worker pool a partition's deliveries
/// process serially on one lane, so a publisher per partition gives every lane an independent
/// transaction with no coordination. The id set (`"{base}-p{partition}"`) follows the topic's
/// partitions rather than the worker count: changing `workers(n)` does not change the ids.
///
/// What is promised is isolation, one partition's transaction being its own, and the same handler
/// for the same partition. A lane whose producer the cluster declared dead goes on under
/// `"{base}-p{partition}.r1"`, then `.r2` and so on, at its next `begin_transaction`. During a
/// rebalance the previous owner finishes the records it has already received, and the new owner
/// handles them too: both may commit results for the same records, and the previous owner's may
/// come last. On a compacted topic the one written last stays. Where each input must have one
/// result, take the [exactly-once pipeline](crate::KafkaEosPublish): there the consumer group
/// refuses the previous owner's commit.
///
/// Not for [`LaneKey::RecordKey`](crate::LaneKey::RecordKey) pools: record-key lanes spread
/// one partition across lanes, so two lanes would share a partition's publisher and collide
/// on its single transaction ([`KafkaError::TransactionBusy`]).
///
/// Clones share the cache, so one injected handle serves every handler invocation.
#[derive(Clone)]
pub struct TransactionalPartitions {
    inner: Arc<PartitionsInner>,
}

struct PartitionsInner {
    state: Arc<ConnState>,
    template: KafkaTransactionalPublish,
    /// The per-partition publishers. The set of partitions is only known as deliveries arrive,
    /// so materialization stays lazy here (a cell per partition, so two lanes racing the same
    /// partition initialize one producer, not two).
    publishers: Mutex<HashMap<i32, Arc<OnceCell<KafkaTransactionalPublisher>>>>,
}

impl fmt::Debug for TransactionalPartitions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TransactionalPartitions")
            .field("id_base", &self.inner.template.id())
            .finish_non_exhaustive()
    }
}

impl TransactionalPartitions {
    /// The publisher owning `partition`'s transactional id, created and initialized on first
    /// use.
    ///
    /// `partition` is the delivery's source partition (`KafkaContext`'s `Partition` field in a
    /// handler); passing anything else still works but forfeits the serialization argument
    /// that makes the per-partition scope safe. The same `partition` is handed the same publisher
    /// on every call, also after its producer was replaced under a derived id.
    ///
    /// A producer that cannot start answers after a second, so a handler that answers `retry()`
    /// tries about once a second; closing the broker ends that wait.
    ///
    /// # Errors
    ///
    /// Returns [`KafkaError::Closed`] once the broker has shut down and
    /// [`KafkaError::Publish`] when the partition's producer cannot be created or its
    /// transactions cannot be initialized.
    ///
    /// # Panics
    ///
    /// Panics when the internal cache mutex is poisoned, which requires a prior panic while
    /// materializing a publisher (an invariant violation, not an operational failure).
    pub async fn for_partition(
        &self,
        partition: i32,
    ) -> Result<KafkaTransactionalPublisher, KafkaError> {
        let cell = {
            let mut publishers = self
                .inner
                .publishers
                .lock()
                .expect("partition publisher cache mutex poisoned");
            Arc::clone(publishers.entry(partition).or_default())
        };
        let policy = self
            .inner
            .template
            .with_id(format!("{}-p{partition}", self.inner.template.id()));
        let lane = cell
            .get_or_try_init(|| open_transactional(&self.inner.state, &policy))
            .await
            .cloned();
        if lane.is_err() {
            pause(&self.inner.state).await;
        }
        lane
    }
}

/// The capability of handing out one transactional publisher per source partition.
///
/// A handler that drives per-partition transactions names this in its `Out` slot
/// (`Out(lanes): Out<impl PartitionLanes>`) instead of a publisher type: the concrete value is
/// [`TransactionalPartitions`], inferred from the [`KafkaTransactionalPublish::per_partition`]
/// policy attached at the include site.
///
/// # Test capture
///
/// This is a router, not a publisher: it hands out a publisher of its own rather than sending a
/// message. What a lane then publishes leaves through that publisher, so it lands in the
/// broker's publish log and not in the slot's test record - the same boundary a settled owned
/// transaction's buffer has. Assert on the publish log for lane traffic, and keep the slot
/// record for handlers that publish through the slot itself.
///
/// # Examples
///
/// ```
/// use ruststream_rdkafka::prelude::*;
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Deserialize)]
/// struct Invoice {
///     id: u64,
///     lines: u64,
/// }
///
/// #[derive(Serialize, Outgoing)]
/// #[outgoing(name = "invoice-lines")]
/// struct InvoiceLine {
///     invoice_id: u64,
///     line: u64,
/// }
///
/// /// Each lane runs the transactions of its own source partition, so four workers never share
/// /// one producer.
/// #[subscriber(KafkaTopic::new("invoices").commit(Commit::Tracked), workers(4, by_key))]
/// async fn bill(
///     invoice: &Invoice,
///     Ctx(partition): Ctx<Partition>,
///     Out(lanes): Out<impl PartitionLanes>,
/// ) -> HandlerOutcome {
///     let lane = match lanes.for_partition(partition).await {
///         Ok(lane) => lane,
///         Err(err) => {
///             tracing::warn!(invoice.id, error = %err, "no lane for the partition");
///             return HandlerOutcome::retry();
///         }
///     };
///     if let Err(err) = lane.begin_transaction().await {
///         tracing::warn!(invoice.id, error = %err, "transaction not begun");
///         return HandlerOutcome::retry();
///     }
///     for line in 0..invoice.lines {
///         let entry = InvoiceLine { invoice_id: invoice.id, line };
///         if let Err(err) = lane.message(&entry).publish().await {
///             tracing::warn!(invoice.id, error = %err, "invoice line not published");
///             if let Err(err) = lane.abort().await {
///                 tracing::warn!(invoice.id, error = %err, "transaction not aborted");
///             }
///             return HandlerOutcome::retry();
///         }
///     }
///     if let Err(err) = lane.commit().await {
///         tracing::warn!(invoice.id, error = %err, "transaction not committed");
///         return HandlerOutcome::retry();
///     }
///     HandlerOutcome::ack()
/// }
/// ```
#[diagnostic::on_unimplemented(
    message = "`{Self}` does not hand out per-partition transactional publishers",
    note = "for an `Out<impl PartitionLanes, _>` slot, attach a \
            `KafkaPublish::default().transactional_id(..).per_partition()` policy"
)]
pub trait PartitionLanes: Send + Sync {
    /// The transactional publisher a lane is handed.
    ///
    /// An associated type rather than the concrete [`KafkaTransactionalPublisher`]: a handler
    /// bounds its slot `Out<impl PartitionLanes>` on the capability, and the policy attached at
    /// the mount site decides the publisher.
    type Publisher: TransactionalPublisher<Error = KafkaError>;

    /// The publisher owning `partition`'s transaction: isolated from the other partitions', and
    /// the same one on every call for this `partition`.
    ///
    /// # Errors
    ///
    /// See [`TransactionalPartitions::for_partition`].
    fn for_partition(
        &self,
        partition: i32,
    ) -> impl Future<Output = Result<Self::Publisher, KafkaError>> + Send;
}

impl PartitionLanes for TransactionalPartitions {
    type Publisher = KafkaTransactionalPublisher;

    fn for_partition(
        &self,
        partition: i32,
    ) -> impl Future<Output = Result<KafkaTransactionalPublisher, KafkaError>> + Send {
        Self::for_partition(self, partition)
    }
}

// The arena entry a handler's `Out` parameter binds. `Slot`'s `Deref` already routes method
// calls to the wired value, but only this impl lets a body hand the entry to a function generic
// over the capability (`fn issue<L: PartitionLanes>(lanes: &L, ..)`), which is the whole point of
// bounding the slot with a trait instead of a concrete type. Both paths reach the same unwrapped
// value, which is what puts a lane's publishes outside the slot's test capture (see the trait's
// documentation).
impl<M, L, EncodeCodec, Pipe, Body> PartitionLanes for Slot<M, L, EncodeCodec, Pipe, Body>
where
    L: PartitionLanes,
    EncodeCodec: Send + Sync,
    // The entry's publish path, over the wired value whose per-record settings its transforms
    // write. A lane's traffic never travels it (it leaves through the unwrapped value), but
    // naming the bound the mount site's entry already carries keeps this impl on exactly the
    // slots the runtime builds.
    Pipe: OutPipeline<L>,
{
    type Publisher = L::Publisher;

    fn for_partition(
        &self,
        partition: i32,
    ) -> impl Future<Output = Result<Self::Publisher, KafkaError>> + Send {
        (**self).for_partition(partition)
    }
}

#[cfg(test)]
mod tests {
    use std::mem;
    use std::pin::pin;

    use rdkafka::Offset;
    use rdkafka::client::ClientContext;
    use rdkafka::consumer::{BaseConsumer, Consumer as _};
    use rdkafka::mocking::MockCluster;
    use rdkafka::producer::DefaultProducerContext;
    use rdkafka::types::{RDKafkaApiKey, RDKafkaRespErr};
    use ruststream::{Broker as _, ConnectedBroker as _};
    use tokio::time;

    use super::*;
    use crate::KafkaBroker;

    /// A transactional publisher on a mock cluster whose producer the coordinator fenced at a
    /// commit, so the client declared it dead.
    // A test runs on one task, and the mock cluster is not `Sync`.
    #[allow(clippy::future_not_send)]
    async fn fenced(
        cluster: &MockCluster<'_, impl ClientContext>,
        publisher: &KafkaTransactionalPublisher,
    ) {
        publisher.begin().await.expect("begin");
        // Without a record the client ends its transaction without asking anyone.
        publisher
            .send(
                OutgoingMessage::new("records", b"one".as_slice()),
                None,
                FromFramework::__VALUE,
            )
            .await
            .expect("publish");
        cluster.request_errors(
            RDKafkaApiKey::EndTxn,
            &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_PRODUCER_FENCED],
        );
        publisher.commit().await.expect_err("fenced");
    }

    /// An end that reports success and leaves the client in the transaction is asked again, until
    /// the client can begin the next one.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_success_that_left_the_transaction_unfinished_is_asked_again() {
        for sent in [Sent::Commit, Sent::Abort] {
            let (_cluster, publisher) = on_mock("unfinished").await;
            let TxProducer::Kafka(producer) = publisher.inner.current().producer.clone() else {
                panic!("a mock cluster is reached through librdkafka");
            };
            producer.begin_transaction().expect("begin");

            // The first success is the one librdkafka reports too early: it ends nothing.
            let mut answers = Vec::new();
            acknowledge(Instant::now() + Duration::from_secs(10), || {
                let answer = match (answers.len(), sent) {
                    (0, _) => Ok(()),
                    (_, Sent::Commit) => producer.commit_transaction(CALL_SLICE),
                    (_, Sent::Abort) => producer.abort_transaction(CALL_SLICE),
                };
                answers.push(answer.is_ok());
                answer
            });

            assert_eq!(answers, [true, true, false], "{sent:?}");
            producer.begin_transaction().expect("the next transaction");
        }
    }

    fn current_id(publisher: &KafkaTransactionalPublisher) -> String {
        let replaced = publisher.inner.calls().replaced;
        publisher.inner.id_after(replaced)
    }

    #[allow(clippy::future_not_send)]
    async fn on_mock(
        id: &str,
    ) -> (
        MockCluster<'static, DefaultProducerContext>,
        KafkaTransactionalPublisher,
    ) {
        let cluster = MockCluster::new(1).expect("mock cluster");
        let broker = KafkaBroker::new([cluster.bootstrap_servers()])
            .connect()
            .await
            .expect("connect");
        let publisher = broker
            .transactional_publisher(
                KafkaPublish::default()
                    .transactional_id(id)
                    .transaction_timeout(Duration::from_secs(10)),
            )
            .await
            .expect("publisher");
        (cluster, publisher)
    }

    /// A lane asked for again after its first caller went away mid-start waits for that start, so
    /// that it is the last producer of its id, and commits under the id it was given.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_lane_asked_for_after_a_dropped_caller_commits_under_its_id() {
        let cluster = MockCluster::new(1).expect("mock cluster");
        cluster.create_topic("records", 1, 1).expect("topic");
        let broker = KafkaBroker::new([cluster.bootstrap_servers()])
            .connect()
            .await
            .expect("connect");
        let lanes = KafkaPublish::default()
            .transactional_id("abandoned")
            .transaction_timeout(Duration::from_secs(5))
            .per_partition()
            .pair(&broker)
            .await
            .expect("pair");
        cluster
            .broker_round_trip_time(1, Duration::from_secs(1))
            .expect("delay");
        timeout(Duration::from_millis(200), lanes.for_partition(0))
            .await
            .map(drop)
            .expect_err("the lane is still starting");
        // The mock cluster does not fence, so what is checked is that the abandoned start keeps
        // the id to itself until it is over: the cluster hands an id to whichever asks last.
        assert!(
            broker.state().taken_id("abandoned-p0").try_lock().is_err(),
            "the abandoned start still holds the id"
        );
        cluster
            .broker_round_trip_time(1, Duration::ZERO)
            .expect("recover");

        let lane = lanes.for_partition(0).await.expect("the lane starts");
        lane.begin_transaction().await.expect("begin");
        lane.send(
            OutgoingMessage::new("records", b"x".as_slice()),
            None,
            FromFramework::__VALUE,
        )
        .await
        .expect("publish");
        lane.commit().await.expect("commit");
        assert_eq!(current_id(&lane), "abandoned-p0");
        broker.shutdown().await.expect("shutdown");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_replacement_that_fails_is_tried_again() {
        let (cluster, publisher) = on_mock("retried").await;
        fenced(&cluster, &publisher).await;
        cluster.request_errors(
            RDKafkaApiKey::InitProducerId,
            &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_TRANSACTIONAL_ID_AUTHORIZATION_FAILED],
        );
        let asked = Instant::now();
        publisher
            .begin_transaction()
            .await
            .expect_err("the replacement is refused");
        assert!(asked.elapsed() >= DEAD_PAUSE, "{:?}", asked.elapsed());
        publisher.begin_transaction().await.expect("the next try");
        publisher.commit().await.expect("commit");
        assert_eq!(current_id(&publisher), "retried.r1");

        // A derived id that dies is followed by the next number, under the same configured id.
        fenced(&cluster, &publisher).await;
        publisher.begin_transaction().await.expect("replaced again");
        assert_eq!(current_id(&publisher), "retried.r2");
        assert_eq!(publisher.id(), "retried");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn clones_that_begin_at_once_make_one_replacement() {
        let (cluster, publisher) = on_mock("shared").await;
        fenced(&cluster, &publisher).await;
        let clone = publisher.clone();
        let (first, second) = tokio::join!(publisher.begin(), clone.begin());
        let busy = [&first, &second]
            .iter()
            .filter(|begun| matches!(begun, Err(KafkaError::TransactionBusy { .. })))
            .count();
        assert_eq!(
            (first.is_ok() || second.is_ok(), busy),
            (true, 1),
            "{first:?} {second:?}"
        );
        publisher.commit().await.expect("commit");
        assert_eq!(current_id(&publisher), "shared.r1");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_dead_lane_goes_on_under_a_derived_id() {
        let cluster = MockCluster::new(1).expect("mock cluster");
        let broker = KafkaBroker::new([cluster.bootstrap_servers()])
            .connect()
            .await
            .expect("connect");
        let lanes = KafkaPublish::default()
            .transactional_id("lanes")
            .per_partition()
            .pair(&broker)
            .await
            .expect("lanes");
        let lane = lanes.for_partition(0).await.expect("lane");
        fenced(&cluster, &lane).await;
        lane.begin().await.expect("replaced");
        lane.commit().await.expect("commit");
        assert_eq!(current_id(&lane), "lanes-p0.r1");
    }

    /// A lane that cannot start answers after a pause, as a dead publisher does, so that a handler
    /// that answers `retry()` does not go round as fast as it can.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_lane_that_cannot_start_answers_after_a_pause() {
        let cluster = MockCluster::new(1).expect("mock cluster");
        let broker = KafkaBroker::new([cluster.bootstrap_servers()])
            .connect()
            .await
            .expect("connect");
        let lanes = KafkaPublish::default()
            .transactional_id("refused")
            .per_partition()
            .pair(&broker)
            .await
            .expect("lanes");
        cluster.request_errors(
            RDKafkaApiKey::InitProducerId,
            &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_TRANSACTIONAL_ID_AUTHORIZATION_FAILED],
        );
        let asked = Instant::now();
        lanes
            .for_partition(0)
            .await
            .map(drop)
            .expect_err("the id is refused");
        assert!(asked.elapsed() >= DEAD_PAUSE, "{:?}", asked.elapsed());
        lanes.for_partition(0).await.expect("the next try");
    }

    /// A dead publisher's pause and a lane's: it lasts [`DEAD_PAUSE`], and closing the broker ends
    /// it at once. The clock is paused, so the time it takes is the pause's own.
    #[tokio::test]
    async fn a_pause_ends_after_its_time_or_with_the_broker() {
        let cluster = MockCluster::new(1).expect("mock cluster");
        let broker = KafkaBroker::new([cluster.bootstrap_servers()])
            .connect()
            .await
            .expect("connect");
        let state = Arc::clone(broker.state());
        time::pause();

        let asked = Instant::now();
        pause(&state).await;
        assert_eq!(asked.elapsed().as_secs(), DEAD_PAUSE.as_secs());

        let mut waiting = pin!(pause(&state));
        timeout(Duration::ZERO, waiting.as_mut())
            .await
            .expect_err("the broker is open");
        let closed = Instant::now();
        broker.shutdown().await.expect("shutdown");
        waiting.await;
        assert_eq!(closed.elapsed(), Duration::ZERO, "a caller in the pause");

        let asked = Instant::now();
        pause(&state).await;
        assert_eq!(asked.elapsed(), Duration::ZERO, "a caller after the close");
    }

    /// The producer can be replaced while a record is in flight: the publish keeps no handle on it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_producer_dropped_with_a_record_in_flight_answers_an_error() {
        let cluster = MockCluster::new(1).expect("mock cluster");
        cluster.create_topic("records", 1, 1).expect("topic");
        let broker = KafkaBroker::new([cluster.bootstrap_servers()])
            .producer_config("linger.ms", "10000")
            .connect()
            .await
            .expect("connect");
        let publisher = broker
            .transactional_publisher(KafkaPublish::default().transactional_id("in-flight"))
            .await
            .expect("publisher");
        publisher.begin().await.expect("begin");
        let mut publish = pin!(publisher.send(
            OutgoingMessage::new("records", b"one".as_slice()),
            None,
            FromFramework::__VALUE
        ));
        assert!(timeout(Duration::ZERO, publish.as_mut()).await.is_err());

        let dead = publisher.inner.transaction().producer.clone();
        let fresh = publisher
            .inner
            .successor(&dead, "in-flight.r1")
            .expect("successor");
        let replaced = mem::replace(&mut publisher.inner.transaction().producer, fresh);
        drop((replaced, dead));

        let answer = timeout(Duration::from_secs(5), publish)
            .await
            .expect("answered");
        answer.expect_err("the record went with its producer");
    }

    /// The offsets are asked for until the work of the transaction has to be over, not for the
    /// whole time again.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn offsets_are_not_waited_for_past_the_work_time() {
        let cluster = MockCluster::new(1).expect("mock cluster");
        cluster.create_topic("offsets", 1, 1).expect("topic");
        let broker = KafkaBroker::new([cluster.bootstrap_servers()])
            .connect()
            .await
            .expect("connect");
        let publisher = broker
            .transactional_publisher(
                KafkaPublish::default()
                    .transactional_id("offsets")
                    .transaction_timeout(Duration::from_secs(10)),
            )
            .await
            .expect("publisher");
        let consumer: BaseConsumer = ClientConfig::new()
            .set("bootstrap.servers", cluster.bootstrap_servers())
            .set("group.id", "offsets")
            .create()
            .expect("consumer");
        let metadata = consumer.group_metadata().expect("group metadata");
        let mut offsets = TopicPartitionList::new();
        offsets
            .add_partition_offset("offsets", 0, Offset::Offset(1))
            .expect("offset");

        let began = Instant::now();
        publisher.begin_transaction().await.expect("begin");
        cluster.request_errors(
            RDKafkaApiKey::AddOffsetsToTxn,
            &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_COORDINATOR_LOAD_IN_PROGRESS; 100],
        );
        // A good part of the work time is spent: a wait counted from the call would end at 13 s.
        sleep(Duration::from_secs(4)).await;
        publisher
            .send_offsets(offsets, metadata)
            .await
            .expect_err("refused until the time is up");
        let took = began.elapsed();

        assert!(
            (Duration::from_secs(9)..Duration::from_secs(11)).contains(&took),
            "took {took:?}"
        );
        publisher
            .abort()
            .await
            .expect("the transaction is still its own to abort");
        broker.shutdown().await.expect("shutdown");
    }

    /// The work of a transaction has nine tenths of its time: a flush with a record that cannot
    /// leave is given up there, not at the transaction's end.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_flush_is_given_up_a_tenth_before_the_transaction_ends() {
        let cluster = MockCluster::new(1).expect("mock cluster");
        cluster.create_topic("tenth", 1, 1).expect("topic");
        let broker = KafkaBroker::new([cluster.bootstrap_servers()])
            .connect()
            .await
            .expect("connect");
        let publisher = broker
            .transactional_publisher(
                KafkaPublish::default()
                    .transactional_id("tenth")
                    .transaction_timeout(Duration::from_secs(100)),
            )
            .await
            .expect("publisher");
        publisher.begin_transaction().await.expect("begin");
        cluster.request_errors(
            RDKafkaApiKey::Produce,
            &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_REQUEST_TIMED_OUT; 200],
        );
        let mut queued = pin!(publisher.send(
            OutgoingMessage::new("tenth", b"one".as_slice()),
            None,
            FromFramework::__VALUE
        ));
        assert!(timeout(Duration::ZERO, queued.as_mut()).await.is_err());
        let TxProducer::Kafka(producer) = publisher.inner.current().producer.clone() else {
            panic!("a librdkafka producer");
        };
        // As if it had begun 95 s ago: its work is over, and 5 s of the transaction are left.
        let since = Instant::now()
            .checked_sub(Duration::from_secs(95))
            .expect("a clock that has run long enough");

        let asked = Instant::now();
        publisher
            .inner
            .flush(&producer, since)
            .expect_err("the record cannot leave");

        let took = asked.elapsed();
        assert!(took < Duration::from_millis(2500), "took {took:?}");
        broker.shutdown().await.expect("shutdown");
    }

    /// The producer that takes a pipeline's id over does not ask the cluster for the broker's
    /// transaction time, which the cluster may refuse where it allows the pipeline's.
    #[test]
    fn a_takeover_asks_for_a_short_transaction_time() {
        let mut broker = ClientConfig::new();
        let asked = |broker: &ClientConfig| {
            let config = takeover_config(broker, "id").expect("a configuration");
            config.create::<BaseProducer>().expect("a valid producer");
            transaction_time(&config).expect("a time")
        };
        assert_eq!(
            asked(&broker),
            TAKEOVER_TIME,
            "the client's default is 60 s"
        );
        broker.set("transaction.timeout.ms", "5000");
        assert_eq!(asked(&broker), Duration::from_secs(5));
        broker.set("message.timeout.ms", "4000");
        broker.set("socket.timeout.ms", "60000");
        assert_eq!(asked(&broker), Duration::from_secs(5));
    }

    #[test]
    fn transactional_id_is_a_type_transition() {
        let plain = KafkaPublish::default().queue_timeout(Duration::from_secs(1));
        let transactional = plain.transactional_id("svc-1");
        assert_eq!(transactional.id(), "svc-1");
        assert_eq!(transactional.queue_timeout, plain.queue_timeout_setting());
        assert_eq!(transactional.transaction_timeout, None);
    }

    /// The value in force is the policy's, else the broker's property, else the client's own.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_calls_are_limited_by_the_transaction_time_in_force() {
        let cluster = MockCluster::new(1).expect("mock cluster");
        let unset = KafkaPublish::default().transactional_id("unset");
        let set = unset.clone().transaction_timeout(Duration::from_secs(10));
        for (property, policy, expected) in [
            (None, unset.clone(), 60),
            (Some("45000"), unset, 45),
            (Some("45000"), set, 10),
        ] {
            let mut broker = KafkaBroker::new([cluster.bootstrap_servers()]);
            if let Some(millis) = property {
                broker = broker.producer_config("transaction.timeout.ms", millis);
            }
            let broker = broker.connect().await.expect("connect");
            let publisher = broker
                .transactional_publisher(policy)
                .await
                .expect("publisher");
            assert_eq!(publisher.transaction_time(), Duration::from_secs(expected));
        }
    }

    #[test]
    fn per_partition_derives_ids_from_the_base() {
        let policy = KafkaPublish::default()
            .transactional_id("svc-1")
            .transaction_timeout(Duration::from_secs(5));
        let derived = policy.with_id(format!("{}-p3", policy.id()));
        assert_eq!(derived.id(), "svc-1-p3");
        assert_eq!(derived.transaction_timeout, Some(Duration::from_secs(5)));
    }
}
