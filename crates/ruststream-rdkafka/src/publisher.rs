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
use std::sync::{Arc, Mutex, MutexGuard};
use std::thread;
use std::time::{Duration, Instant as StdInstant};

use rdkafka::TopicPartitionList;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::ConsumerGroupMetadata;
use rdkafka::error::KafkaError as ClientError;
use rdkafka::producer::{BaseProducer, FutureProducer, FutureRecord, Producer as _};
use rdkafka::util::Timeout;
#[cfg(feature = "asyncapi")]
use ruststream::asyncapi::Bindings;
use ruststream::runtime::{OutPipeline, PublishBuilder, PublishSink, Slot};
use ruststream::{
    DefaultPublish, Lend, OutgoingMessage, PairError, PublishMessageError, PublishOutcome,
    PublishPolicy, Publisher, TransactionalPublisher,
};
use tokio::sync::OnceCell;
use tokio::task;
use tokio::time::{Instant, timeout};
use tracing::{error, warn};

#[cfg(feature = "testing")]
use rdkafka::types::RDKafkaType;
#[cfg(feature = "testing")]
use ruststream::Str;

use crate::broker::{ConnState, ConnectedKafkaBroker};
use crate::convert;
use crate::error::KafkaError;
#[cfg(feature = "testing")]
use crate::in_process::{Cluster, ProducerId, create_offline};

/// The longest one commit or abort call blocks. One that is not answered by then is made again,
/// which resumes it, until its time is over or the broker handle is closed.
pub(crate) const CALL_SLICE: Duration = Duration::from_secs(1);
/// How long a dead publisher holds back the caller of `begin_transaction`.
const DEAD_PAUSE: Duration = Duration::from_secs(1);

/// The least a turn of a retried call takes: the client can answer long before the call's time
/// is up, and asking again at once would spin the thread.
const MIN_TURN: Duration = Duration::from_millis(100);

/// Sleeps out what is left of the turn started at `turn`. Blocks, like the calls it paces.
fn pace(turn: Instant) {
    if let Some(rest) = MIN_TURN.checked_sub(turn.elapsed()) {
        thread::sleep(rest);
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
/// #[subscriber("orders")]
/// async fn record(
///     order: &Order,
///     Out(journal): Out<impl Publisher<Options = KafkaOptions>, Journal>,
/// ) -> HandlerOutcome {
///     let sent = journal.message(&Audit { id: order.id }).partition(3).publish().await;
///     if sent.is_err() {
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
/// pub async fn audits_go_to_partition_three() -> Result<(), Box<dyn Error + Send + Sync>> {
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
///         .with_options(&KafkaOptions::default().partition(3));
///     tb.shutdown().await?;
///     Ok(())
/// }
/// # }
/// # #[cfg(all(feature = "json", feature = "testing"))]
/// # #[tokio::main(flavor = "multi_thread", worker_threads = 2)]
/// # async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
/// #     demo::audits_go_to_partition_three().await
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
/// #[subscriber("orders")]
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
///     if sent.is_err() {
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
    /// The id must be stable and unique per concurrent producer: Kafka uses it to fence
    /// zombies, so two live producers sharing an id abort each other. Pair distinct policies
    /// for concurrent transactional flows, or take one publisher per source partition with
    /// [`KafkaTransactionalPublish::per_partition`].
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
    /// #[subscriber("refunds")]
    /// async fn refund(
    ///     order: &Refund,
    ///     Out(lines): Out<impl TransactionalPublisher, Lines>,
    /// ) -> HandlerOutcome {
    ///     if lines.begin_transaction().await.is_err() {
    ///         return HandlerOutcome::retry();
    ///     }
    ///     for line in 0..order.lines {
    ///         let entry = RefundLine {
    ///             order_id: order.order_id,
    ///             line,
    ///         };
    ///         if lines.message(&entry).publish().await.is_err() {
    ///             lines.abort().await.ok();
    ///             return HandlerOutcome::retry();
    ///         }
    ///     }
    ///     if lines.commit().await.is_err() {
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

/// Sends one record through `producer` and awaits its delivery report.
async fn send_via<'msg>(
    producer: &FutureProducer,
    queue_timeout: Option<Duration>,
    msg: OutgoingMessage<'msg>,
    options: Option<&KafkaOptions>,
) -> KafkaOutcome<'msg> {
    let sent = {
        let parts = convert::headers_for_publish(msg.headers());
        let mut record = FutureRecord::<[u8], [u8]>::to(msg.name()).payload(msg.payload());
        if let Some(key) = &parts.key {
            record = record.key(key.as_ref());
        }
        if let Some(partition) = options.and_then(|options| options.partition_setting()) {
            // An explicit partition wins over the partitioner and the record key.
            record = record.partition(partition);
        }
        if let Some(headers) = parts.headers {
            record = record.headers(headers);
        }
        let queue_timeout = queue_timeout.map_or(Timeout::Never, Timeout::After);
        producer.send(record, queue_timeout).await
    };
    match sent {
        Ok(_delivery) => Ok(()),
        Err((err, _record)) => refused(KafkaError::publish(err), msg),
    }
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
    async fn publish<'msg>(
        &self,
        msg: OutgoingMessage<'msg>,
        options: Option<&Self::Options>,
    ) -> KafkaOutcome<'msg> {
        if let Err(error) = self.state.ensure_open(msg.name()) {
            return refused(error, msg);
        }
        #[cfg(feature = "testing")]
        if let Some(cluster) = self.state.in_process() {
            return match produce_in_process(cluster, &msg, options, None) {
                Ok(()) => Ok(()),
                Err(error) => refused(error, msg),
            };
        }
        match self.state.producer() {
            Ok(producer) => send_via(producer, self.queue_timeout, msg, options).await,
            Err(error) => refused(error, msg),
        }
    }
}

/// Hands one record to the in-process cluster, as `send_via` hands it to librdkafka.
#[cfg(feature = "testing")]
fn produce_in_process(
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
/// #[subscriber("refunds")]
/// async fn refund(
///     order: &Refund,
///     Out(lines): Out<impl TransactionalPublisher, Lines>,
/// ) -> HandlerOutcome {
///     if lines.begin_transaction().await.is_err() {
///         return HandlerOutcome::retry();
///     }
///     for line in 0..order.lines {
///         let entry = RefundLine {
///             order_id: order.order_id,
///             line,
///         };
///         if lines.message(&entry).publish().await.is_err() {
///             lines.abort().await.ok();
///             return HandlerOutcome::retry();
///         }
///     }
///     if lines.commit().await.is_err() {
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
    /// #     let Ok(lane) = lanes.for_partition(partition).await else {
    /// #         return HandlerOutcome::retry();
    /// #     };
    /// #     if lane.begin_transaction().await.is_err() {
    /// #         return HandlerOutcome::retry();
    /// #     }
    /// #     for line in 0..invoice.lines {
    /// #         let entry = InvoiceLine { invoice_id: invoice.id, line };
    /// #         if lane.message(&entry).publish().await.is_err() {
    /// #             lane.abort().await.ok();
    /// #             return HandlerOutcome::retry();
    /// #         }
    /// #     }
    /// #     if lane.commit().await.is_err() {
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
    let mut config = state.producer_config().clone();
    config.set("transactional.id", policy.id());
    if let Some(timeout) = policy.transaction_timeout {
        config.set("transaction.timeout.ms", timeout.as_millis().to_string());
    }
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
    let mut config = state.producer_config().clone();
    config.set("transactional.id", id);
    // It sends nothing, and a message or socket time the pipeline's own transaction time allows
    // would be refused beside the default one.
    config.remove("message.timeout.ms");
    config.remove("delivery.timeout.ms");
    config.remove("socket.timeout.ms");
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

struct TxInner {
    state: Arc<ConnState>,
    producer: TxProducer,
    queue_timeout: Option<Duration>,
    /// `transaction.timeout.ms` in force: the cluster's limit on one transaction, and the limit
    /// of every call about one.
    transaction_time: Duration,
    id: String,
    /// Where the transaction stands. Interleaving `publish` with
    /// `begin_transaction`/`commit` from concurrent tasks is not supported: which side of the
    /// transaction boundary a concurrent publish lands on would be a race either way.
    transaction: Mutex<TxState>,
    /// Held across a blocking commit or abort call, so that a second caller waits for the first
    /// instead of colliding with it. Records the last transaction such a call ended: its begin,
    /// and whether it committed.
    ended: Mutex<Option<(Instant, bool)>>,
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

/// The producer a publish goes through.
enum Route {
    /// The broker's shared plain producer.
    Plain,
    /// The transactional producer, into its open transaction.
    Transaction,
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

impl TxInner {
    fn transaction(&self) -> MutexGuard<'_, TxState> {
        self.transaction
            .lock()
            .expect("transaction state mutex poisoned")
    }

    fn no_transaction(&self) -> KafkaError {
        KafkaError::NoTransaction {
            id: self.id.clone(),
        }
    }

    /// Leaves the publisher dead. The one place that says so in the log: what follows on it is
    /// only the callers' own retries.
    fn die(&self, transaction: &mut TxState, cause: Cause, commit_in_doubt: bool) {
        error!(
            target: "ruststream_rdkafka",
            transactional_id = %self.id,
            error = %cause.error(),
            "the transactional publisher is dead: every later transaction on it is refused",
        );
        *transaction = TxState::Dead {
            cause,
            commit_in_doubt,
        };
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
        let mut ended = self.ended.lock().expect("transaction call mutex poisoned");
        let sent = {
            let mut transaction = self.transaction();
            match *transaction {
                TxState::Flushing(current) if current == since => {
                    // With no commit sent there is nothing to settle before an abort.
                    if asked == Sent::Abort {
                        *transaction = TxState::Unresolved { sent: asked, since };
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
            return match (asked, *ended == Some((since, true))) {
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
            *self.transaction(),
            TxState::Flushing(_) | TxState::Unresolved { .. }
        );
        if !unanswered {
            *ended = Some((since, sent == Sent::Commit && result.is_ok()));
        }
        match (asked, sent) {
            (Sent::Abort, Sent::Commit) if !unanswered => match result {
                Ok(()) => Err(self.went_through()),
                Err(_) => Ok(()),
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
        if matches!(*self.transaction(), TxState::Flushing(_)) {
            self.flush(producer, since)?;
            *self.transaction() = TxState::Unresolved {
                sent: Sent::Commit,
                since,
            };
        }
        loop {
            let turn = Instant::now();
            let Err(err) = producer.commit_transaction(CALL_SLICE) else {
                *self.transaction() = TxState::Idle;
                return Ok(());
            };
            match Failure::of(&err) {
                Failure::AbortRequired => {
                    self.abandon(producer, since);
                    return Err(KafkaError::publish(err));
                }
                Failure::Unanswered => {
                    // Before the checks: a caller that resumes past the transaction's time
                    // must not spin either.
                    pace(turn);
                    if Instant::now() >= deadline || self.state.ensure_open(&self.id).is_err() {
                        return Err(self.unknown());
                    }
                }
                Failure::Final => {
                    self.die(&mut self.transaction(), Cause::Client(err.clone()), true);
                    return Err(KafkaError::publish(err));
                }
            }
        }
    }

    /// How long after its begin the work of a transaction has to be over. The coordinator counts
    /// the whole time from that begin and fences the producer at its end, so the last tenth is
    /// left for the abort, or for sending the commit.
    fn work_time(&self) -> Duration {
        self.transaction_time
            .saturating_sub(self.transaction_time / 10)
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
        *self.transaction() = TxState::Unresolved {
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
                *self.transaction() = TxState::Idle;
                return Ok(());
            };
            if matches!(Failure::of(&err), Failure::Final) {
                self.die(&mut self.transaction(), Cause::Client(err.clone()), false);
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
/// Outside an open transaction the handle publishes like a plain one, unless the last
/// `begin_transaction` failed, a commit is unanswered or the publisher is dead. A second
/// `begin_transaction` reports [`KafkaError::TransactionBusy`], and a `commit` or `abort` with
/// nothing open reports [`KafkaError::NoTransaction`].
///
/// A commit or abort the cluster did not answer in time is remembered: the next call on the
/// publisher resumes it before it does anything else. A scope that ends without `commit` or
/// `abort` leaves its transaction open until someone aborts it. After a record the server refused
/// for good, the next transaction to that partition may fail once more although the abort
/// succeeded (librdkafka behaviour), and the one after it works.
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
/// #[subscriber("refunds")]
/// async fn refund(
///     order: &Refund,
///     Out(lines): Out<impl TransactionalPublisher, Lines>,
/// ) -> HandlerOutcome {
///     if lines.begin_transaction().await.is_err() {
///         return HandlerOutcome::retry();
///     }
///     for line in 0..order.lines {
///         let entry = RefundLine {
///             order_id: order.order_id,
///             line,
///         };
///         if lines.message(&entry).publish().await.is_err() {
///             lines.abort().await.ok();
///             return HandlerOutcome::retry();
///         }
///     }
///     if lines.commit().await.is_err() {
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
                producer,
                queue_timeout: policy.queue_timeout,
                transaction_time,
                id: policy.id.clone(),
                transaction: Mutex::new(TxState::Idle),
                ended: Mutex::new(None),
            }),
        }
    }

    /// The transactional id fencing this publisher.
    #[must_use]
    pub fn id(&self) -> &str {
        &self.inner.id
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

    /// Where a publish goes. A record that may have been meant for a transaction never leaves
    /// outside one.
    fn route(&self) -> Result<Route, KafkaError> {
        match &*self.inner.transaction() {
            TxState::Idle => Ok(Route::Plain),
            TxState::Open(_) => Ok(Route::Transaction),
            TxState::Unresolved {
                sent: Sent::Commit, ..
            } => Err(self.inner.unknown()),
            TxState::Refused
            | TxState::Flushing(_)
            | TxState::Unresolved { .. }
            | TxState::Dead { .. } => Err(self.no_transaction()),
        }
    }

    /// Whether the publisher died on a commit it cannot tell the outcome of.
    pub(crate) fn commit_in_doubt(&self) -> bool {
        matches!(
            *self.inner.transaction(),
            TxState::Dead {
                commit_in_doubt: true,
                ..
            }
        )
    }

    fn is_open(&self) -> bool {
        matches!(*self.inner.transaction(), TxState::Open(_))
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
        match *self.inner.transaction() {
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
        let producer = match &self.inner.producer {
            TxProducer::Kafka(producer) => producer.clone(),
            #[cfg(feature = "testing")]
            TxProducer::InProcess { cluster, id } => {
                {
                    let mut transaction = self.inner.transaction();
                    if !matches!(*transaction, TxState::Open(_)) {
                        return Err(self.inner.no_transaction());
                    }
                    // A failed commit closes the transaction too, as on the live path.
                    *transaction = TxState::Idle;
                }
                let ended = match asked {
                    Sent::Commit => cluster.commit(id),
                    Sent::Abort => cluster.abort(id),
                };
                // The cluster refuses an end only to a producer it has fenced.
                if let Err(err) = &ended {
                    let cause = Cause::InProcess(err.to_string().into());
                    self.inner.die(&mut self.inner.transaction(), cause, false);
                }
                return ended;
            }
        };
        let since = {
            let mut transaction = self.inner.transaction();
            match *transaction {
                TxState::Open(since) => {
                    *transaction = match asked {
                        Sent::Commit => TxState::Flushing(since),
                        Sent::Abort => TxState::Unresolved { sent: asked, since },
                    };
                    since
                }
                TxState::Flushing(since) | TxState::Unresolved { since, .. } => since,
                TxState::Idle | TxState::Refused | TxState::Dead { .. } => {
                    return Err(self.inner.no_transaction());
                }
            }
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
        self.inner.state.ensure_open(&self.inner.id)?;
        let Some((sent, since)) = self.try_begin()? else {
            return Ok(());
        };
        let producer = match &self.inner.producer {
            TxProducer::Kafka(producer) => producer.clone(),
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
        match self.try_begin()? {
            None => Ok(()),
            Some(_) => Err(self.inner.unknown()),
        }
    }

    /// Holds back the caller of a dead publisher, so that a handler that answers `retry()` tries
    /// about once a second. Ends early when the broker closes.
    pub(crate) async fn pause_if_dead(&self) {
        let dead = matches!(*self.inner.transaction(), TxState::Dead { .. });
        if dead {
            // Elapsed is the ordinary end: the broker is still open.
            let _ = timeout(DEAD_PAUSE, self.inner.state.closed()).await;
        }
    }

    /// Opens a transaction if nothing stands in the way, or names the unanswered call that does.
    // The guard spans the begin call on purpose, so clippy's earlier drop would be a race.
    #[allow(clippy::significant_drop_tightening)]
    fn try_begin(&self) -> Result<Option<(Sent, Instant)>, KafkaError> {
        // The guard spans the begin call: check-and-begin must be atomic so two concurrent
        // begins cannot both pass the check.
        let mut transaction = self.inner.transaction();
        match &*transaction {
            TxState::Idle | TxState::Refused => {}
            TxState::Open(_) => {
                return Err(KafkaError::TransactionBusy {
                    id: self.inner.id.clone(),
                });
            }
            TxState::Flushing(since) => return Ok(Some((Sent::Commit, *since))),
            TxState::Unresolved { sent, since } => return Ok(Some((*sent, *since))),
            TxState::Dead { cause, .. } => return Err(cause.error()),
        }
        match &self.inner.producer {
            TxProducer::Kafka(producer) => {
                if let Err(err) = producer.begin_transaction() {
                    if matches!(&err, ClientError::Transaction(err) if err.is_fatal()) {
                        self.inner
                            .die(&mut transaction, Cause::Client(err.clone()), false);
                    } else {
                        *transaction = TxState::Refused;
                    }
                    return Err(KafkaError::publish(err));
                }
            }
            #[cfg(feature = "testing")]
            TxProducer::InProcess { cluster, id } => {
                if let Err(err) = cluster.begin(id, self.inner.state.runtime()) {
                    let cause = Cause::InProcess(err.to_string().into());
                    self.inner.die(&mut transaction, cause, false);
                    return Err(err);
                }
            }
        }
        *transaction = TxState::Open(Instant::now());
        Ok(None)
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
    ) -> KafkaOutcome<'msg> {
        if let Err(error) = self.inner.state.ensure_open(msg.name()) {
            return refused(error, msg);
        }
        if !self.is_open() {
            return refused(self.no_transaction(), msg);
        }
        self.send_transactional(msg, options).await
    }

    /// Hands `msg` to the transactional producer, whose transaction the caller saw open.
    async fn send_transactional<'msg>(
        &self,
        msg: OutgoingMessage<'msg>,
        options: Option<&KafkaOptions>,
    ) -> KafkaOutcome<'msg> {
        match &self.inner.producer {
            TxProducer::Kafka(producer) => {
                send_via(producer, self.inner.queue_timeout, msg, options).await
            }
            #[cfg(feature = "testing")]
            TxProducer::InProcess { cluster, id } => {
                match produce_in_process(cluster, &msg, options, Some(id)) {
                    Ok(()) => Ok(()),
                    Err(error) => refused(error, msg),
                }
            }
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
        if !self.is_open() {
            return Err(self.no_transaction());
        }
        let producer = match &self.inner.producer {
            TxProducer::Kafka(producer) => producer.clone(),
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
        if !self.is_open() {
            return Err(self.no_transaction());
        }
        match &self.inner.producer {
            TxProducer::InProcess { cluster, id } => cluster.send_offsets(id, group, positions),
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
    /// down, [`KafkaError::NoTransaction`] after a failed `begin_transaction` and on a publisher a
    /// failed commit or abort left dead, [`KafkaError::TransactionOutcomeUnknown`] while a
    /// commit is unanswered, and [`KafkaError::Publish`] when the cluster rejects the record or
    /// the delivery times out. The record comes back with the error.
    ///
    /// # Cancel safety
    ///
    /// Not cancel safe: dropping the future may leave the record in flight, delivered or not.
    async fn publish<'msg>(
        &self,
        msg: OutgoingMessage<'msg>,
        options: Option<&Self::Options>,
    ) -> KafkaOutcome<'msg> {
        if let Err(error) = self.inner.state.ensure_open(msg.name()) {
            return refused(error, msg);
        }
        match self.route() {
            Ok(Route::Plain) => {}
            Ok(Route::Transaction) => return self.send_transactional(msg, options).await,
            Err(error) => return refused(error, msg),
        }
        #[cfg(feature = "testing")]
        if let TxProducer::InProcess { cluster, .. } = &self.inner.producer {
            return match produce_in_process(cluster, &msg, options, None) {
                Ok(()) => Ok(()),
                Err(error) => refused(error, msg),
            };
        }
        match self.inner.state.producer() {
            Ok(shared) => send_via(shared, self.inner.queue_timeout, msg, options).await,
            Err(error) => refused(error, msg),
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
    /// A dead publisher answers after a second, so a handler that answers `retry()` tries about
    /// once a second; closing the broker ends that wait. Its death is logged once, as an error
    /// that names the cause.
    ///
    /// # Errors
    ///
    /// Returns [`KafkaError::TransactionBusy`] when a transaction is already open on this
    /// publisher (or a clone sharing it), [`KafkaError::TransactionOutcomeUnknown`] when an
    /// earlier call stays unanswered, [`KafkaError::Closed`] after the broker shut down, and
    /// [`KafkaError::Publish`] when the begin call fails or an earlier commit or abort failed for
    /// good.
    async fn begin_transaction(&self) -> Result<(), Self::Error> {
        let begun = self.begin().await;
        if begun.is_err() {
            self.pause_if_dead().await;
        }
        begun
    }

    /// Commits the open transaction, making its records visible atomically.
    ///
    /// The call flushes the records first, for at most the transaction's time
    /// ([`transaction_timeout`](KafkaTransactionalPublish::transaction_timeout)); a flush that
    /// runs out aborts the transaction. It then waits for the cluster's answer while that time,
    /// counted from `begin_transaction`, lasts.
    ///
    /// After an error the transaction is closed, except for
    /// [`KafkaError::TransactionOutcomeUnknown`]: there the commit was sent and may still be
    /// applied, and calling `commit` again resumes it. An error the client cannot recover from
    /// (a fenced producer, for one, which is also what the cluster makes of a producer whose
    /// transaction outlived its time) leaves the publisher dead: every later `begin_transaction`
    /// reports it.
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
    /// unanswered, it settles that commit first and reports an error if the commit went through.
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
    /// abort fails or the commit it was asked to undo went through.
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
/// #     let Ok(lane) = lanes.for_partition(partition).await else {
/// #         return HandlerOutcome::retry();
/// #     };
/// #     if lane.begin_transaction().await.is_err() {
/// #         return HandlerOutcome::retry();
/// #     }
/// #     for line in 0..invoice.lines {
/// #         let entry = InvoiceLine { invoice_id: invoice.id, line };
/// #         if lane.message(&entry).publish().await.is_err() {
/// #             lane.abort().await.ok();
/// #             return HandlerOutcome::retry();
/// #         }
/// #     }
/// #     if lane.commit().await.is_err() {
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
/// partitions rather than the worker count: changing `workers(n)` neither changes the ids nor
/// weakens zombie fencing - the scheme Kafka Streams uses for its per-task producers.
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
    /// that makes the per-partition scope safe.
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
        cell.get_or_try_init(|| open_transactional(&self.inner.state, &policy))
            .await
            .cloned()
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
///     let Ok(lane) = lanes.for_partition(partition).await else {
///         return HandlerOutcome::retry();
///     };
///     if lane.begin_transaction().await.is_err() {
///         return HandlerOutcome::retry();
///     }
///     for line in 0..invoice.lines {
///         let entry = InvoiceLine { invoice_id: invoice.id, line };
///         if lane.message(&entry).publish().await.is_err() {
///             lane.abort().await.ok();
///             return HandlerOutcome::retry();
///         }
///     }
///     if lane.commit().await.is_err() {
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

    /// The publisher owning `partition`'s transactional id.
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
    use rdkafka::Offset;
    use rdkafka::consumer::{BaseConsumer, Consumer as _};
    use rdkafka::mocking::MockCluster;
    use rdkafka::types::{RDKafkaApiKey, RDKafkaRespErr};
    use ruststream::{Broker as _, ConnectedBroker as _};

    use super::*;
    use crate::KafkaBroker;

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
        publisher
            .send_offsets(offsets, metadata)
            .await
            .expect_err("refused until the time is up");
        let took = began.elapsed();

        assert!(
            (Duration::from_secs(9)..Duration::from_millis(9800)).contains(&took),
            "took {took:?}"
        );
        publisher
            .abort()
            .await
            .expect("the transaction is still its own to abort");
        broker.shutdown().await.expect("shutdown");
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
