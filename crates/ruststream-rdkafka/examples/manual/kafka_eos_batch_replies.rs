//! The service of `examples/kafka_eos_batch_replies.rs` with its handler written as a `Handle`
//! impl instead of `#[subscriber]`.
//!
//! ```text
//! cargo test --example manual_kafka_eos_batch_replies --features testing
//! ```

// A plain build compiles the service; the tests that use it exist only in the test build.
#![cfg_attr(not(test), allow(dead_code, unused_imports))]

use std::future::{Future, ready};

use ruststream::schemars::{self, JsonSchema};
use ruststream_rdkafka::context::KafkaBatchContext;
use ruststream_rdkafka::prelude::*;
use serde::{Deserialize, Serialize};

#[derive(Debug, PartialEq, Serialize, Deserialize, Outgoing, JsonSchema)]
#[outgoing(name = "payments")]
struct Payment {
    id: u64,
    cents: u64,
}

#[derive(Debug, PartialEq, Serialize, Deserialize, Outgoing, JsonSchema)]
#[outgoing(name = "ledger-entries")]
struct LedgerEntry {
    payment_id: u64,
    cents: u64,
}

// --8<-- [start:batch]
/// Books a batch of payments: one entry for each.
struct Book;

impl Handle<[Payment], Vec<LedgerEntry>, (), KafkaBatchContext> for Book {
    fn handle(
        &self,
        payments: &[Payment],
        _outs: &(),
        _ctx: &mut Context<'_, KafkaBatchContext>,
    ) -> impl Future<Output = Result<Vec<LedgerEntry>, Vec<HandlerOutcome>>> {
        ready(Ok(payments
            .iter()
            .map(|payment| LedgerEntry {
                payment_id: payment.id,
                cents: payment.cents,
            })
            .collect()))
    }
}

fn app() -> impl App {
    RustStream::new(AppInfo::new("ledger", "0.1.0")).with_broker(
        KafkaBroker::new(["localhost:9092"]).default_group("ledger-svc"),
        |b| {
            let payments = subscriber("payments", Book)
                .map_source(|_| {
                    KafkaTopic::new("payments").commit(Commit::Transactional("ledger-1".into()))
                })
                .reply()
                .batch(nonzero!(64));
            // The transform names the batch's position on every reply.
            b.include(payments.build())
                .out_reply(EosPublish::new("ledger-1"))
                .batch_transform(EosReplies)
        },
    )
}
// --8<-- [end:batch]

// The scenarios are the tests below; the command in the header runs them.
fn main() {}

#[cfg(test)]
mod tests {
    use std::error::Error;

    use ruststream::testing::TestApp;
    use ruststream_rdkafka::prelude::*;

    use super::{LedgerEntry, Payment, app};

    #[tokio::test(start_paused = true)]
    async fn a_batch_of_replies_commits_with_its_batch() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app()).await?;
        let broker = tb.broker::<KafkaBroker>();
        let (first, second) = tokio::join!(
            broker.message(&Payment { id: 1, cents: 500 }).publish(),
            broker.message(&Payment { id: 2, cents: 700 }).publish(),
        );
        first?;
        second?;

        broker
            .published::<LedgerEntry>("ledger-entries")
            .assert_called(2)
            .with(&LedgerEntry {
                payment_id: 2,
                cents: 700,
            });
        broker
            .subscriber("payments")
            .assert_called_once()
            .assert_batch_sizes(&[2])
            .settled(HandlerOutcome::ack());
        tb.shutdown().await?;
        Ok(())
    }
}
