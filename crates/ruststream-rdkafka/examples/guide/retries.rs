//! The refunds service of the Retries and dead-letter topics guide: a busy card processor is asked
//! again later, a silent one at once, five deliveries at most, then the dead-letter topic.
//!
//! ```text
//! just brokers-up
//! cargo run --example guide_retries --features testing,ruststream/logging -- run
//! ```

use std::convert::Infallible;
use std::future::{Future, ready};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use ruststream::runtime::RETRY_COUNT_HEADER;
use ruststream_rdkafka::prelude::*;
use serde::{Deserialize, Serialize};

/// Why the card processor refused a refund.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Refusal {
    /// The processor's rate limit is used up for now.
    Busy,
    /// The processor did not answer.
    Unavailable,
    /// The card account is closed; another try gets the same answer.
    Declined,
}

/// A card the processor is too busy for the first time it is asked.
const BUSY_CARD: &str = "4000-busy";

/// A card the processor never answers for.
const SILENT_CARD: &str = "4000-silent";

/// Stands in for the card processor's client: the card says how it answers.
#[derive(Debug, Default)]
struct Processor {
    /// Set by the first call for `BUSY_CARD`, which finds the processor busy.
    was_busy: AtomicBool,
}

impl Processor {
    fn refund(&self, refund: &Refund) -> impl Future<Output = Result<(), Refusal>> {
        ready(match refund.card.as_str() {
            "" => Err(Refusal::Declined),
            SILENT_CARD => Err(Refusal::Unavailable),
            BUSY_CARD if !self.was_busy.swap(true, Ordering::Relaxed) => Err(Refusal::Busy),
            _ => Ok(()),
        })
    }
}

/// The clients the handlers share, opened once at startup.
#[derive(Debug, Default, Clone, FromRef)]
struct Clients {
    processor: Arc<Processor>,
}

// --8<-- [start:refund]
/// How long a busy processor asks its callers to wait.
const BACKOFF: Duration = Duration::from_secs(30);

#[derive(Debug, PartialEq, Serialize, Deserialize, Outgoing)]
struct Refund {
    id: u64,
    card: String,
    amount_cents: u64,
}

#[subscriber(KafkaTopic::new("refunds").commit(Commit::Tracked))]
async fn process_refund(
    refund: &Refund,
    State(processor): State<Arc<Processor>>,
) -> HandlerOutcome {
    settle(&processor, refund).await
}

async fn settle(processor: &Processor, refund: &Refund) -> HandlerOutcome {
    match processor.refund(refund).await {
        Ok(()) => HandlerOutcome::ack(),
        // Past the rate limit: a delivery right now would be refused again.
        Err(Refusal::Busy) => HandlerOutcome::retry_after(BACKOFF),
        // No answer: try again at once, up to the attempt cap.
        Err(Refusal::Unavailable) => HandlerOutcome::retry(),
        Err(Refusal::Declined) => {
            tracing::warn!(refund.id, "card declined, refund dropped");
            HandlerOutcome::drop()
        }
    }
}
// --8<-- [end:refund]

// --8<-- [start:dead_letters]
#[subscriber(
    KafkaTopic::new("refunds.dlq")
        .group("refunds-review")
        .start(StartOffset::Earliest)
)]
async fn review(refund: &Refund, ctx: &mut Context<'_>) -> HandlerOutcome {
    let deliveries = ctx.headers().get_str(RETRY_COUNT_HEADER).unwrap_or("1");
    tracing::error!(refund.id, deliveries, "refund needs a person to look at it");
    HandlerOutcome::ack()
}
// --8<-- [end:dead_letters]

// --8<-- [start:regional]
#[subscriber(
    KafkaTopics::new(["refunds.eu", "refunds.us"])
        .group("regional-refunds")
        .commit(Commit::Tracked)
)]
async fn process_regional_refund(
    refund: &Refund,
    Ctx(topic): Ctx<Topic>,
    State(processor): State<Arc<Processor>>,
) -> HandlerOutcome {
    tracing::debug!(refund.id, %topic, "regional refund");
    settle(&processor, refund).await
}
// --8<-- [end:regional]

// --8<-- [start:app]
#[ruststream::app]
fn app() -> impl App<State = Clients> {
    RustStream::new(AppInfo::new("refunds", "0.1.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(Clients::default()))
        .with_broker(
            KafkaBroker::new(["localhost:9092"]).default_group("refunds"),
            |b| {
                // Five deliveries of one refund, the first included; then the dead-letter topic.
                b.include(process_refund)
                    .max_attempts(nonzero!(5u32))
                    .dead_letter("refunds.dlq")
                    .include(review)
                    // A set of topics names where a copy goes: back to the topic it came from.
                    .include(process_regional_refund)
                    .max_attempts(nonzero!(5u32))
                    .dead_letter("refunds.dlq")
                    .out_retry(Publish::default())
                    .transform(ToSourceTopic)
            },
        )
}
// --8<-- [end:app]

#[cfg(test)]
mod tests {
    use std::error::Error;

    use ruststream::runtime::RETRY_COUNT_HEADER;
    use ruststream::testing::{Outcome, TestApp};
    use ruststream_rdkafka::prelude::*;

    use super::{BACKOFF, BUSY_CARD, Refund, SILENT_CARD, app};

    fn refund(id: u64) -> Refund {
        Refund {
            id,
            card: "4242".to_owned(),
            amount_cents: 1500,
        }
    }

    fn refund_to(card: &str, id: u64) -> Refund {
        Refund {
            card: card.to_owned(),
            ..refund(id)
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_busy_processor_is_asked_again_after_the_backoff() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app()).await?;

        tb.broker::<KafkaBroker>()
            .message(&refund_to(BUSY_CARD, 1))
            .to("refunds")
            .publish()
            .await?;
        tb.broker::<KafkaBroker>()
            .subscriber("refunds")
            .assert_called_once()
            .settled(HandlerOutcome::retry_after(BACKOFF));

        tb.advance(BACKOFF).await?;

        assert_eq!(
            tb.broker::<KafkaBroker>().subscriber("refunds").outcomes(),
            [Outcome::Nack, Outcome::Ack],
        );
        tb.broker::<KafkaBroker>()
            .published::<Refund>("refunds")
            .assert_called(2)
            .with(&refund_to(BUSY_CARD, 1))
            .with_header(RETRY_COUNT_HEADER, "1");
        tb.shutdown().await?;
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn a_silent_processor_sends_the_refund_to_the_dead_letter_topic()
    -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app()).await?;

        tb.broker::<KafkaBroker>()
            .message(&refund_to(SILENT_CARD, 2))
            .to("refunds")
            .publish()
            .await?;

        tb.broker::<KafkaBroker>()
            .subscriber("refunds")
            .assert_called(5);
        tb.broker::<KafkaBroker>()
            .published::<Refund>("refunds.dlq")
            .assert_called_once()
            .with(&refund_to(SILENT_CARD, 2))
            .with_header(RETRY_COUNT_HEADER, "5");
        tb.broker::<KafkaBroker>()
            .subscriber("refunds.dlq")
            .assert_called_once()
            .settled(HandlerOutcome::ack());
        tb.shutdown().await?;
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn a_declined_card_is_dropped() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app()).await?;
        let declined = Refund {
            card: String::new(),
            ..refund(3)
        };

        tb.broker::<KafkaBroker>()
            .message(&declined)
            .to("refunds")
            .publish()
            .await?;

        tb.broker::<KafkaBroker>()
            .subscriber("refunds")
            .assert_called_once()
            .settled(HandlerOutcome::drop());
        tb.broker::<KafkaBroker>()
            .published::<Refund>("refunds.dlq")
            .assert_not_called();
        tb.shutdown().await?;
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn a_regional_copy_returns_to_its_own_topic() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app()).await?;

        tb.broker::<KafkaBroker>()
            .message(&refund_to(BUSY_CARD, 4))
            .to("refunds.us")
            .publish()
            .await?;
        tb.advance(BACKOFF).await?;

        tb.broker::<KafkaBroker>()
            .published::<Refund>("refunds.us")
            .assert_called(2)
            .with_header(RETRY_COUNT_HEADER, "1");
        tb.broker::<KafkaBroker>()
            .published::<Refund>("refunds.eu")
            .assert_not_called();
        tb.shutdown().await?;
        Ok(())
    }
}
