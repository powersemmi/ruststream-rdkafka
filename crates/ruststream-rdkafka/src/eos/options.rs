//! What one record published into an exactly-once window carries of its own, and the builder steps
//! that write it.

use ruststream::runtime::{PublishBuilder, PublishSink};

use crate::publisher::KafkaOptions;
use crate::seek::RecordPosition;

/// The per-record settings of a publish into an exactly-once pipeline's window: the delivery the
/// record comes from, and the partition it goes to.
///
/// A publish builder writes these through the steps of [`EosPublishSteps`]; nothing else needs to
/// name the type, except the bound of a handler's slot and an assertion reading back what a
/// publish carried
/// (`tb.out::<Marker>().with_options(&EosOptions::default().source(source))`).
///
/// # Examples
///
/// A test reading back the delivery a handler's record was paired with:
///
/// ```
/// # #[cfg(all(feature = "json", feature = "testing"))]
/// # mod demo {
/// use std::error::Error;
///
/// use ruststream::testing::TestApp;
/// use ruststream_rdkafka::RecordPosition;
/// use ruststream_rdkafka::prelude::*;
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Serialize, Deserialize, Outgoing)]
/// #[outgoing(name = "payments")]
/// struct Payment {
///     id: u64,
/// }
///
/// #[derive(Serialize, Outgoing)]
/// #[outgoing(name = "ledger")]
/// struct Entry {
///     payment_id: u64,
/// }
///
/// #[derive(OutSlot)]
/// #[publishes(Entry)]
/// struct Ledger;
///
/// #[subscriber(KafkaTopic::new("payments").commit(Commit::Transactional("ledger-1".into())))]
/// async fn book(
///     payment: &Payment,
///     Ctx(position): Ctx<Position>,
///     Out(ledger): Out<impl Publisher<Options = EosOptions>, Ledger>,
/// ) -> HandlerOutcome {
///     let entry = Entry { payment_id: payment.id };
///     if let Err(err) = ledger.message(&entry).source(position).publish().await {
///         tracing::warn!(payment.id, error = %err, "ledger entry not published");
///         return HandlerOutcome::retry();
///     }
///     HandlerOutcome::ack()
/// }
///
/// pub fn app() -> impl App {
///     RustStream::new(AppInfo::new("ledger", "0.1.0")).with_broker(
///         KafkaBroker::new(["kafka:9092"]).default_group("ledger-svc"),
///         |b| b.include(book).out(Ledger, EosPublish::new("ledger-1")).build(),
///     )
/// }
///
/// pub async fn an_entry_is_paired_with_its_payment() -> Result<(), Box<dyn Error>> {
///     let tb = TestApp::start(app()).await?;
///
///     tb.broker::<KafkaBroker>().message(&Payment { id: 7 }).publish().await?;
///
///     tb.out::<Ledger>()
///         .assert_called_once()
///         .with_options(&EosOptions::default().source(RecordPosition::new("payments", 0, 0)));
///     tb.shutdown().await?;
///     Ok(())
/// }
/// # }
/// # #[cfg(all(feature = "json", feature = "testing"))]
/// # #[tokio::main(flavor = "multi_thread", worker_threads = 2)]
/// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
/// #     demo::an_entry_is_paired_with_its_payment().await
/// # }
/// # #[cfg(not(all(feature = "json", feature = "testing")))]
/// # fn main() {}
/// ```
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[must_use]
pub struct EosOptions {
    source: Option<RecordPosition>,
    /// Set by `EosReplies` when the delivery it answers carries no source, so that the refusal
    /// can name the subscription's commit mode rather than the transform that is already there.
    uncommitted: bool,
    /// What the record carries as any Kafka record does.
    record: KafkaOptions,
}

impl EosOptions {
    /// Pairs the record with the delivery at `source`: it joins the window that commits that
    /// delivery's offset.
    pub fn source(mut self, source: RecordPosition) -> Self {
        self.source = Some(source);
        self
    }

    /// Produces the record to exactly this partition, ahead of the partitioner and the record
    /// key.
    pub const fn partition(mut self, partition: i32) -> Self {
        self.record = self.record.partition(partition);
        self
    }

    /// The delivery this record is paired with, or `None` when nothing named one.
    #[must_use]
    pub const fn source_setting(&self) -> Option<&RecordPosition> {
        self.source.as_ref()
    }

    pub(super) const fn mark_uncommitted(&mut self) {
        self.uncommitted = true;
    }

    pub(super) const fn answers_uncommitted(&self) -> bool {
        self.uncommitted
    }

    /// The partition this record is pinned to, or `None` when the partitioner places it.
    #[must_use]
    pub const fn partition_setting(&self) -> Option<i32> {
        self.record.partition_setting()
    }

    /// The settings the producer underneath takes.
    pub(super) const fn record(&self) -> &KafkaOptions {
        &self.record
    }
}

/// The per-message steps of a publish into an exactly-once pipeline's window.
///
/// A handler body that names one imports this crate's prelude and bounds its slot on the options
/// type: `Out<impl Publisher<Options = EosOptions>, Marker>`. The bound is what the mount site's
/// [`KafkaEosPublish`](crate::KafkaEosPublish) policy answers, and it keeps
/// [`source`](Self::source) off a publisher that has no window to pair a record in.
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
/// struct Cart {
///     id: u64,
///     items: Vec<String>,
/// }
///
/// #[derive(Serialize, Outgoing)]
/// #[outgoing(name = "cart-lines")]
/// struct CartLine {
///     cart_id: u64,
///     item: String,
/// }
///
/// #[derive(OutSlot)]
/// #[publishes(CartLine)]
/// struct Lines;
///
/// /// Splits a cart into one record per item, all committed with the cart's offset.
/// #[subscriber(KafkaTopic::new("carts").commit(Commit::Transactional("checkout-1".into())))]
/// async fn split(
///     cart: &Cart,
///     Ctx(position): Ctx<Position>,
///     Out(lines): Out<impl Publisher<Options = EosOptions>, Lines>,
/// ) -> HandlerOutcome {
///     for item in &cart.items {
///         let line = CartLine { cart_id: cart.id, item: item.clone() };
///         // A failed publish aborts the window, which redelivers the cart.
///         if let Err(err) = lines.message(&line).source(position.clone()).publish().await {
///             tracing::warn!(cart.id, error = %err, "cart line not published");
///             return HandlerOutcome::retry();
///         }
///     }
///     HandlerOutcome::ack()
/// }
///
/// fn app() -> impl App {
///     RustStream::new(AppInfo::new("checkout", "0.1.0")).with_broker(
///         KafkaBroker::new(["localhost:9092"]).default_group("checkout-svc"),
///         |b| b.include(split).out(Lines, EosPublish::new("checkout-1")).build(),
///     )
/// }
/// # }
/// # fn main() {}
/// ```
///
/// A plain publisher has no window, so a slot bounded on its options offers no `source`:
///
/// ```compile_fail,E0599
/// use ruststream_rdkafka::RecordPosition;
/// use ruststream_rdkafka::prelude::*;
///
/// #[derive(serde::Serialize, Outgoing)]
/// #[outgoing(name = "cart-lines")]
/// struct CartLine {
///     cart_id: u64,
/// }
///
/// async fn write(lines: impl Publisher<Options = KafkaOptions>, position: RecordPosition) {
///     let _ = lines.message(&CartLine { cart_id: 7 }).source(position).publish().await;
/// }
/// ```
///
/// A source is one delivered record, so a place in the log that names none does not compile:
///
/// ```compile_fail,E0308
/// use ruststream_rdkafka::prelude::*;
///
/// #[derive(serde::Serialize, Outgoing)]
/// #[outgoing(name = "cart-lines")]
/// struct CartLine {
///     cart_id: u64,
/// }
///
/// async fn write(lines: impl Publisher<Options = EosOptions>) {
///     let line = CartLine { cart_id: 7 };
///     let _ = lines.message(&line).source(KafkaPosition::earliest()).publish().await;
/// }
/// ```
pub trait EosPublishSteps {
    /// Pairs this record with the delivery at `source`, which a handler reads with
    /// `Ctx(position): Ctx<Position>`: the record becomes visible in the same commit that moves the
    /// delivery's offset.
    ///
    /// Every publish into a window names its source; one that does not fails with
    /// [`KafkaError::InvalidOptions`](crate::KafkaError::InvalidOptions).
    #[must_use]
    fn source(self, source: RecordPosition) -> Self;

    /// Produces this one record to `partition`, ahead of the partitioner and the record key.
    #[must_use]
    fn partition(self, partition: i32) -> Self;
}

impl<Sink, Body, Enc, Hdrs, Dest> EosPublishSteps for PublishBuilder<Sink, Body, Enc, Hdrs, Dest>
where
    Sink: PublishSink<Options = EosOptions>,
{
    fn source(mut self, source: RecordPosition) -> Self {
        self.options_mut()
            .get_or_insert_with(EosOptions::default)
            .source = Some(source);
        self
    }

    fn partition(mut self, partition: i32) -> Self {
        let options = self.options_mut().get_or_insert_with(EosOptions::default);
        options.record = options.record.partition(partition);
        self
    }
}
