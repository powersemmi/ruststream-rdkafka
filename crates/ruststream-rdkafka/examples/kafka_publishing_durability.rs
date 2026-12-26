//! Durability of what a service publishes: the producer's `acks` and idempotence are broker
//! settings, and together with `Commit::Tracked` they give at-least-once from input to output.
//!
//! ```text
//! cargo test --example kafka_publishing_durability --features testing
//! cargo run --example kafka_publishing_durability --features testing,ruststream/logging -- run
//! ```

use ruststream_rdkafka::prelude::*;
use serde::{Deserialize, Serialize};

#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing)]
#[outgoing(name = "payments")]
struct Payment {
    id: u64,
}

#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing)]
#[outgoing(name = "receipts")]
struct Receipt {
    payment_id: u64,
}

#[derive(OutSlot)]
#[publishes(Receipt)]
struct Receipts;

// --8<-- [start:durability]
/// The input's offset is committed once the receipt is acknowledged by every in-sync replica,
/// so a crash in between brings the payment back instead of losing the receipt. A receipt the
/// cluster refuses brings the payment back too.
#[subscriber(KafkaTopic::new("payments").group("receipts-svc").commit(Commit::Tracked))]
async fn issue_receipt(
    payment: &Payment,
    Out(receipts): Out<impl Publisher, Receipts>,
) -> HandlerOutcome {
    let receipt = Receipt {
        payment_id: payment.id,
    };
    if let Err(err) = receipts.message(&receipt).publish().await {
        tracing::warn!(subscription = "payments", payment.id, error = %err, "no receipt");
        return HandlerOutcome::retry();
    }
    HandlerOutcome::ack()
}

#[ruststream::app]
fn app() -> impl App {
    // Every in-sync replica confirms a record, and a retried send is written once.
    let broker = KafkaBroker::new(["localhost:9092"])
        .producer_config("acks", "all")
        .producer_config("enable.idempotence", "true");
    RustStream::new(AppInfo::new("receipts", "0.1.0")).with_broker(broker, |b| {
        b.include(issue_receipt)
            .out(Receipts, Publish::default())
            .build()
    })
}
// --8<-- [end:durability]

#[cfg(test)]
mod tests {
    use std::error::Error;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    use ruststream::runtime::{ContextKind, Outgoing as OutgoingRecord, PublishTransform, Reads};
    use ruststream::testing::TestApp;
    use ruststream_rdkafka::prelude::*;

    use super::{Payment, Receipt, Receipts, app, issue_receipt};

    /// Makes the cluster refuse the first receipt as too large; the next one goes through.
    #[derive(Clone, Default)]
    struct TooLargeOnce(Arc<AtomicBool>);

    impl<K: ContextKind, Options> PublishTransform<K, Options> for TooLargeOnce {
        type Destination = Reads;

        fn apply(
            &self,
            out: &mut OutgoingRecord<'_>,
            _options: &mut Option<Options>,
            _cx: &K::View<'_>,
        ) {
            if !self.0.swap(true, Ordering::Relaxed) {
                out.headers_mut().insert("x-bulk", "x".repeat(2_000_000));
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_durable_producer_starts_and_delivers_the_receipt() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app()).await?;
        tb.broker::<KafkaBroker>()
            .message(&Payment { id: 3 })
            .publish()
            .await?;

        tb.broker::<KafkaBroker>()
            .published::<Receipt>("receipts")
            .assert_called_once()
            .with(&Receipt { payment_id: 3 });
        tb.broker::<KafkaBroker>()
            .subscriber("payments")
            .assert_called_once()
            .settled(HandlerOutcome::ack());
        tb.shutdown().await?;
        Ok(())
    }

    #[tokio::test]
    async fn a_refused_receipt_brings_the_payment_back() -> Result<(), Box<dyn Error>> {
        let broker = KafkaBroker::new(["localhost:9092"]);
        let app = RustStream::new(AppInfo::new("receipts", "0.1.0")).with_broker(broker, |b| {
            b.include(issue_receipt)
                .out(Receipts, Publish::default())
                .transform(TooLargeOnce::default())
                .build()
        });
        let tb = TestApp::start(app).await?;
        tb.broker::<KafkaBroker>()
            .message(&Payment { id: 4 })
            .publish()
            .await?;

        tb.broker::<KafkaBroker>()
            .published::<Receipt>("receipts")
            .assert_called_once()
            .with(&Receipt { payment_id: 4 });
        tb.broker::<KafkaBroker>()
            .subscriber("payments")
            .assert_called(2);
        tb.shutdown().await?;
        Ok(())
    }
}
