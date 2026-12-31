//! Per-delivery and per-batch context fields exposed to handlers.
//!
//! A handler types its context parameter as `Context<'_, KafkaContext>`, or binds one field as a
//! parameter with the core's `Ctx<K>` extractor and a key from [`keys`]. A batch handler takes its
//! batch's position the same way, `Ctx<BatchPosition>`.
//!
//! - [Kafka context][context]: [`KafkaContext`], the record's topic, partition, offset, timestamp
//!   and key, under the keys [`keys::Topic`], [`keys::Partition`], [`keys::Offset`],
//!   [`keys::TimestampMillis`] and [`keys::Key`].
//! - [KafkaBatchContext][batch]: [`KafkaBatchContext`], a batch handler's context, which carries
//!   the seek handle and the position of the batch's first delivery; each element of a
//!   `&[Message<H, T>]` batch carries its own coordinates.
//! - [Seek][seek]: [`keys::SeekHandle`] and [`keys::Position`] move a running subscription.
//! - [EosPipeline][eos]: [`keys::Position`] names the delivery an exactly-once publish is paired
//!   with, [`keys::BatchPosition`] the batch.
//!
//! [context]: https://powersemmi.github.io/ruststream-rdkafka/latest/components/context/
//! [batch]: https://powersemmi.github.io/ruststream-rdkafka/latest/components/context/batch-context/
//! [seek]: https://powersemmi.github.io/ruststream-rdkafka/latest/components/positions/seek/
//! [eos]: https://powersemmi.github.io/ruststream-rdkafka/latest/components/transactions/exactly-once/eos-pipeline/

use std::fmt;
use std::sync::Arc;

use bytes::Bytes;
use ruststream::{BuildBatchContext, BuildContext, Field, Str};

use crate::message::KafkaMessage;
use crate::record::Shared;
use crate::seek::{KafkaSeeker, RecordPosition};
use crate::tracker::ReadPosition;

/// Native Kafka delivery metadata plus this subscription's reposition handle, built once per
/// delivery.
#[derive(Clone)]
pub struct KafkaContext {
    /// What the subscription shares, the seeker and the topic name among it, behind one
    /// reference count.
    shared: Arc<Shared>,
    /// The record's own topic, when the subscription reads several.
    topic: Option<Str>,
    partition: i32,
    offset: i64,
    timestamp_millis: Option<i64>,
    key: Option<Bytes>,
    /// The read position of a `Commit::Transactional` delivery.
    read: Option<ReadPosition>,
}

impl KafkaContext {
    /// The topic the record was consumed from.
    #[must_use]
    pub fn topic(&self) -> &str {
        self.topic_name()
    }

    /// The topic as the shared string: the record's own, or the subscription's.
    fn topic_name(&self) -> &Str {
        self.shared.topic(self.topic.as_ref())
    }

    /// The partition the record was consumed from.
    #[must_use]
    pub fn partition(&self) -> i32 {
        self.partition
    }

    /// The record's offset within its partition.
    #[must_use]
    pub fn offset(&self) -> i64 {
        self.offset
    }

    /// The record's timestamp in milliseconds since the epoch, when the broker provided one.
    #[must_use]
    pub fn timestamp_millis(&self) -> Option<i64> {
        self.timestamp_millis
    }

    /// The record key, or `None` for keyless records.
    #[must_use]
    pub fn key(&self) -> Option<&[u8]> {
        self.key.as_deref()
    }

    /// The topic name in the form the subscription minted it: a field key reading it hands it
    /// over for a reference count instead of copying it.
    pub(crate) fn shared_topic(&self) -> Str {
        self.topic_name().clone()
    }

    /// The record key in the form the delivery carries it, handed over the same way.
    pub(crate) fn shared_key(&self) -> Option<Bytes> {
        self.key.clone()
    }

    /// This delivery's own place in the log. An exactly-once publish is paired with it, and a
    /// seek to it redelivers exactly this record, and the ordered suffix behind it on the
    /// partition.
    #[must_use]
    pub fn position(&self) -> RecordPosition {
        RecordPosition::new(self.shared_topic(), self.partition, self.offset).read_in(self.read)
    }

    /// The handle repositioning the subscription this delivery came from.
    #[must_use]
    pub fn seeker(&self) -> &KafkaSeeker {
        &self.shared.seeker
    }
}

impl fmt::Debug for KafkaContext {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KafkaContext")
            .field("topic", self.topic_name())
            .field("partition", &self.partition)
            .field("offset", &self.offset)
            .field("timestamp_millis", &self.timestamp_millis)
            .field("key", &self.key)
            .field("read", &self.read)
            .field("seeker", &self.shared.seeker)
            .finish()
    }
}

impl BuildContext<KafkaMessage> for KafkaContext {
    fn build(msg: &KafkaMessage) -> Self {
        Self {
            shared: msg.shared_handle(),
            topic: msg.own_topic(),
            partition: msg.partition(),
            offset: msg.offset(),
            timestamp_millis: msg.timestamp_millis(),
            key: msg.key().map(Bytes::copy_from_slice),
            read: msg.read_position(),
        }
    }
}

/// The context of a batch handler: the reposition handle of its subscription, and the position of
/// the batch's first delivery.
///
/// Built once per dispatched batch, off its first delivery, one that does not decode included. An
/// exactly-once publish from the batch body names its position as the source and stands for the
/// whole batch. A body that needs the position alone takes
/// [`Ctx<BatchPosition>`](keys::BatchPosition); one that also takes the seek handle names this
/// context. The coordinates a body reacts
/// to per record travel with the elements, and keeping this a type of its own is what rejects a
/// batch body naming [`KafkaContext`] at compile time.
///
/// # Examples
///
/// ```
/// # #[cfg(feature = "json")]
/// # mod demo {
/// use ruststream_rdkafka::context::KafkaBatchContext;
/// use ruststream_rdkafka::prelude::*;
/// # #[derive(serde::Deserialize)]
/// # struct Order { id: u64, resume_at: Option<i64>, partition: i32 }
///
/// /// The batch is settled first; the reposition then opens the next batch at the target the
/// /// producer marked on one of the elements. The target lies past the record that names it:
/// /// an earlier one would read that record again, and it would ask again. A seek this member
/// /// cannot make, to a partition another one holds, is logged: a retry would ask for it forever.
/// #[subscriber(KafkaTopic::new("orders").group("orders-svc").commit(Commit::Tracked))]
/// async fn reprocess(orders: &[Order], ctx: &mut Context<'_, KafkaBatchContext>) -> HandlerOutcome {
///     for order in orders {
///         let Some(at) = order.resume_at else { continue };
///         let target = KafkaPosition::offset(order.partition, at);
///         if let Err(error) = ctx.context(SeekHandle).seek(target).await {
///             tracing::warn!(order.id, order.partition, %error, "not repositioned");
///         }
///     }
///     HandlerOutcome::ack()
/// }
///
/// fn app() -> RustStream {
///     RustStream::new(AppInfo::new("orders", "0.1.0"))
///         .with_broker(KafkaBroker::new(["localhost:9092"]), |b| {
///             b.include(reprocess.batch(nonzero!(100usize)))
///         })
/// }
/// # }
/// ```
///
/// A batch under exactly-once publishes one result for all its records:
///
/// ```
/// # #[cfg(feature = "json")]
/// # mod demo {
/// use ruststream_rdkafka::prelude::*;
/// # #[derive(serde::Deserialize)]
/// # struct Order { id: u64 }
/// # #[derive(serde::Serialize, Outgoing)]
/// # struct Invoice { orders: Vec<u64> }
///
/// #[subscriber(KafkaTopic::new("orders").commit(Commit::Transactional("billing-1".to_owned())))]
/// async fn bill(
///     orders: &[Order],
///     Ctx(position): Ctx<BatchPosition>,
///     Out(invoices): Out<impl Publisher<Options = EosOptions>>,
/// ) -> HandlerOutcome {
///     let invoice = Invoice {
///         orders: orders.iter().map(|order| order.id).collect(),
///     };
///     let sent = invoices
///         .message(&invoice)
///         .to("invoices")
///         .source(position)
///         .publish()
///         .await;
///     if let Err(err) = sent {
///         tracing::warn!(orders = ?invoice.orders, error = %err, "invoice not published");
///         return HandlerOutcome::retry();
///     }
///     HandlerOutcome::ack()
/// }
///
/// fn app() -> RustStream {
///     RustStream::new(AppInfo::new("billing", "0.1.0"))
///         .with_broker(KafkaBroker::new(["localhost:9092"]), |b| {
///             b.include(bill.batch(nonzero!(100usize)))
///                 .out(DefaultSlot, EosPublish::new("billing-1"))
///                 .build()
///         })
/// }
/// # }
/// ```
#[derive(Debug, Clone)]
pub struct KafkaBatchContext {
    seeker: Arc<KafkaSeeker>,
    first: RecordPosition,
}

impl KafkaBatchContext {
    /// The place in the log of the batch's first delivery. An exactly-once publish paired with it
    /// stands for the whole batch, and it is refused once a record of the batch has been read
    /// again.
    #[must_use]
    pub fn position(&self) -> RecordPosition {
        self.first.clone()
    }

    /// The handle repositioning the subscription this batch came from.
    #[must_use]
    pub fn seeker(&self) -> &KafkaSeeker {
        &self.seeker
    }
}

impl BuildBatchContext<KafkaMessage> for KafkaBatchContext {
    fn build(first: &KafkaMessage) -> Self {
        Self {
            seeker: first.seeker_handle(),
            first: first.record_position(),
        }
    }
}

/// Implemented for nothing: it carries the diagnostic of a batch body that asks for a
/// per-delivery context.
#[diagnostic::on_unimplemented(
    message = "a batch handler has no `KafkaContext`, so it takes no per-delivery `Ctx<..>` parameter",
    label = "this batch handler asks for the context of a single delivery",
    note = "take the batch's position as `Ctx(position): Ctx<BatchPosition>`; for the seek handle take `ctx: &mut Context<'_, KafkaBatchContext>` and read `ctx.context(SeekHandle)`"
)]
trait PerDeliveryContext {
    fn context(&self) -> KafkaContext;
}

impl<M: PerDeliveryContext> BuildBatchContext<M> for KafkaContext {
    fn build(first: &M) -> Self {
        first.context()
    }
}

/// Zero-sized [`Field`] keys reading one [`KafkaContext`] field each.
pub mod keys {
    use bytes::Bytes;
    use ruststream::{ContextField, Str};

    use super::{Field, KafkaBatchContext, KafkaContext, KafkaSeeker, RecordPosition};

    /// Reads the source topic name.
    ///
    /// Both forms hand over the name the subscription minted: the borrow is a [`Str`], so owning
    /// it is a reference count rather than a copy.
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
    pub struct Topic;

    impl Field<KafkaContext> for Topic {
        type Value<'a> = &'a Str;

        fn get(self, src: &KafkaContext) -> &Str {
            src.topic_name()
        }
    }

    impl ContextField for Topic {
        type Context = KafkaContext;
        type Value = Str;
        fn read(self, src: &KafkaContext) -> Str {
            src.shared_topic()
        }
    }

    /// Reads the source partition.
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
    pub struct Partition;

    impl Field<KafkaContext> for Partition {
        type Value<'a> = i32;

        fn get(self, src: &KafkaContext) -> i32 {
            src.partition()
        }
    }

    impl ContextField for Partition {
        type Context = KafkaContext;
        type Value = i32;
        fn read(self, src: &KafkaContext) -> i32 {
            src.partition()
        }
    }

    /// Reads the record offset.
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
    pub struct Offset;

    impl Field<KafkaContext> for Offset {
        type Value<'a> = i64;

        fn get(self, src: &KafkaContext) -> i64 {
            src.offset()
        }
    }

    impl ContextField for Offset {
        type Context = KafkaContext;
        type Value = i64;
        fn read(self, src: &KafkaContext) -> i64 {
            src.offset()
        }
    }

    /// Reads the record timestamp in milliseconds since the epoch, when present.
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
    pub struct TimestampMillis;

    impl Field<KafkaContext> for TimestampMillis {
        type Value<'a> = Option<i64>;

        fn get(self, src: &KafkaContext) -> Option<i64> {
            src.timestamp_millis()
        }
    }

    impl ContextField for TimestampMillis {
        type Context = KafkaContext;
        type Value = Option<i64>;
        fn read(self, src: &KafkaContext) -> Option<i64> {
            src.timestamp_millis()
        }
    }

    /// Reads the record key, when present.
    ///
    /// The owned form is the delivery's own buffer: the first read promotes it to a shared block,
    /// one allocation per delivery, and every read after that is a reference count.
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
    pub struct Key;

    impl Field<KafkaContext> for Key {
        type Value<'a> = Option<&'a [u8]>;

        fn get(self, src: &KafkaContext) -> Option<&[u8]> {
            src.key()
        }
    }

    impl ContextField for Key {
        type Context = KafkaContext;
        type Value = Option<Bytes>;
        fn read(self, src: &KafkaContext) -> Option<Bytes> {
            src.shared_key()
        }
    }

    /// Reads this delivery's own place in the log, a [`RecordPosition`].
    ///
    /// The `Ctx<Position>` parameter is for a single delivery. A batch body takes the place of its
    /// first delivery as `Ctx<BatchPosition>` ([`BatchPosition`]); one that names the whole
    /// [`KafkaBatchContext`] reads it with `ctx.context(Position)`.
    ///
    /// The [`source`](crate::EosPublishSteps::source) step of an exactly-once publish takes it as
    /// it is. [`Seeker::seek`](ruststream::Seeker::seek) takes it converted, `position.into()`,
    /// and redelivers exactly this record.
    ///
    /// # Examples
    ///
    /// ```
    /// use ruststream_rdkafka::prelude::*;
    /// # #[derive(serde::Deserialize)]
    /// # struct Order { id: u64 }
    ///
    /// # async fn reserve(order: &Order) -> Result<(), ()> { Ok(()) }
    ///
    /// /// Rewinds to the record it is holding when a downstream dependency fails for a moment,
    /// /// so the partition resumes here with this record and everything after it. While the
    /// /// dependency stays down, the rewind loops without a pause.
    /// #[subscriber(KafkaTopic::new("orders").commit(Commit::Tracked))]
    /// async fn place(
    ///     order: &Order,
    ///     Ctx(position): Ctx<Position>,
    ///     Ctx(seeker): Ctx<SeekHandle>,
    /// ) -> HandlerOutcome {
    ///     if reserve(order).await.is_ok() {
    ///         return HandlerOutcome::ack();
    ///     }
    ///     if seeker.seek(position.into()).await.is_err() {
    ///         return HandlerOutcome::retry();
    ///     }
    ///     // The rewind brings the record back, and the ack of this delivery commits nothing.
    ///     HandlerOutcome::ack()
    /// }
    /// ```
    ///
    /// A batch body has no delivery of its own to take the parameter from, and takes
    /// [`Ctx<BatchPosition>`](BatchPosition) instead:
    ///
    /// ```compile_fail,E0277
    /// use ruststream_rdkafka::prelude::*;
    /// # #[derive(serde::Deserialize)]
    /// # struct Order { id: u64 }
    ///
    /// #[subscriber("orders")]
    /// async fn place(orders: &[Order], Ctx(position): Ctx<Position>) -> HandlerOutcome {
    ///     HandlerOutcome::ack()
    /// }
    ///
    /// fn app() -> RustStream {
    ///     RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(
    ///         KafkaBroker::new(["localhost:9092"]),
    ///         |b| b.include(place.batch(nonzero!(16))),
    ///     )
    /// }
    /// ```
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
    pub struct Position;

    impl Field<KafkaContext> for Position {
        type Value<'a> = RecordPosition;

        fn get(self, src: &KafkaContext) -> RecordPosition {
            src.position()
        }
    }

    impl Field<KafkaBatchContext> for Position {
        type Value<'a> = RecordPosition;

        fn get(self, src: &KafkaBatchContext) -> RecordPosition {
            src.position()
        }
    }

    impl ContextField for Position {
        type Context = KafkaContext;
        type Value = RecordPosition;
        fn read(self, src: &KafkaContext) -> RecordPosition {
            src.position()
        }
    }

    /// Reads the place of a batch's first delivery, a [`RecordPosition`], as the parameter
    /// `Ctx<BatchPosition>` of a batch handler.
    ///
    /// The value stands for the whole batch: the replies of
    /// [`EosReplies`](crate::EosReplies) commit under it, and so does a publish that names it in
    /// its [`source`](crate::EosPublishSteps::source) step. It is the position
    /// [`KafkaBatchContext::position`] returns. Taking it costs one copy of the position per
    /// batch.
    ///
    /// A handler that also takes the seek handle names the whole
    /// `ctx: &mut Context<'_, KafkaBatchContext>`: `Ctx<SeekHandle>` belongs to a single
    /// delivery.
    ///
    /// # Examples
    ///
    /// ```
    /// # #[cfg(feature = "json")]
    /// # mod demo {
    /// use ruststream_rdkafka::context::keys::BatchPosition;
    /// use ruststream_rdkafka::prelude::*;
    /// # #[derive(serde::Deserialize)]
    /// # struct Payment { id: u64 }
    /// # #[derive(serde::Serialize, Outgoing)]
    /// # #[outgoing(name = "ledger-entries")]
    /// # struct LedgerEntry { payment_id: u64 }
    ///
    /// #[subscriber(KafkaTopic::new("payments").commit(Commit::Transactional("ledger-1".into())), reply)]
    /// async fn book(payments: &[Payment], _: Ctx<BatchPosition>) -> Vec<LedgerEntry> {
    ///     payments
    ///         .iter()
    ///         .map(|payment| LedgerEntry { payment_id: payment.id })
    ///         .collect()
    /// }
    ///
    /// fn app() -> RustStream {
    ///     RustStream::new(AppInfo::new("ledger", "0.1.0")).with_broker(
    ///         KafkaBroker::new(["localhost:9092"]).default_group("ledger-svc"),
    ///         |b| {
    ///             b.include(book.batch(nonzero!(64)))
    ///                 .out_reply(EosPublish::new("ledger-1"))
    ///                 .batch_transform(EosReplies)
    ///                 .build()
    ///         },
    ///     )
    /// }
    /// # }
    /// ```
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
    pub struct BatchPosition;

    impl ContextField for BatchPosition {
        type Context = KafkaBatchContext;
        type Value = RecordPosition;
        fn read(self, src: &KafkaBatchContext) -> RecordPosition {
            src.position()
        }
    }

    /// Reads the subscription's reposition handle.
    ///
    /// The same key serves the per-delivery [`KafkaContext`] and the batch-scoped
    /// [`KafkaBatchContext`], because a seek is a subscription operation either way.
    ///
    /// # Examples
    ///
    /// ```
    /// use ruststream_rdkafka::prelude::*;
    /// # #[derive(serde::Deserialize)]
    /// # struct Job { id: u64, resume_at: Option<i64> }
    ///
    /// /// Jumps the partition past a run the producer marked unprocessable.
    /// #[subscriber(KafkaTopic::new("jobs").group("jobs-svc").commit(Commit::Tracked))]
    /// async fn work(
    ///     job: &Job,
    ///     Ctx(partition): Ctx<Partition>,
    ///     Ctx(seeker): Ctx<SeekHandle>,
    /// ) -> HandlerOutcome {
    ///     if let Some(resume_at) = job.resume_at
    ///         && seeker
    ///             .seek(KafkaPosition::offset(partition, resume_at))
    ///             .await
    ///             .is_err()
    ///     {
    ///         return HandlerOutcome::retry();
    ///     }
    ///     HandlerOutcome::ack()
    /// }
    /// ```
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
    pub struct SeekHandle;

    impl Field<KafkaContext> for SeekHandle {
        type Value<'a> = &'a KafkaSeeker;

        fn get(self, src: &KafkaContext) -> &KafkaSeeker {
            src.seeker()
        }
    }

    impl ContextField for SeekHandle {
        type Context = KafkaContext;
        type Value = KafkaSeeker;
        fn read(self, src: &KafkaContext) -> KafkaSeeker {
            src.seeker().clone()
        }
    }

    impl Field<KafkaBatchContext> for SeekHandle {
        type Value<'a> = &'a KafkaSeeker;

        fn get(self, src: &KafkaBatchContext) -> &KafkaSeeker {
            src.seeker()
        }
    }
}
