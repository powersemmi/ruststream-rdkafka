//! The `source` step of an exactly-once publish: a handler writes several records into the
//! pipeline's open window, each paired with the delivery it came from. The scenarios are tests.
//!
//! ```text
//! cargo test --example kafka_eos_pipeline --features testing
//! ```

// A plain build compiles the service; the tests that use it exist only in the test build.
#![cfg_attr(not(test), allow(dead_code, unused_imports))]

use ruststream_rdkafka::prelude::*;
use serde::{Deserialize, Serialize};

#[derive(Debug, PartialEq, Serialize, Deserialize, Outgoing)]
#[outgoing(name = "carts")]
struct Cart {
    id: u64,
    items: Vec<String>,
}

#[derive(Debug, PartialEq, Serialize, Deserialize, Outgoing)]
#[outgoing(name = "cart-lines")]
struct CartLine {
    cart_id: u64,
    item: String,
}

#[derive(OutSlot)]
#[publishes(CartLine)]
struct Lines;

// --8<-- [start:handler]
/// Splits a cart into one record per item, all committed with the cart's offset.
#[subscriber(KafkaTopic::new("carts").commit(Commit::Transactional("checkout-1".into())))]
async fn split(
    cart: &Cart,
    Ctx(position): Ctx<Position>,
    Out(lines): Out<impl Publisher<Options = EosOptions>, Lines>,
) -> HandlerOutcome {
    for item in &cart.items {
        let line = CartLine {
            cart_id: cart.id,
            item: item.clone(),
        };
        let sent = lines
            .message(&line)
            .source(position.clone())
            .publish()
            .await;
        // A failed publish aborts the window, which redelivers the cart.
        if let Err(err) = sent {
            tracing::warn!(cart.id, error = %err, "cart line not published");
            return HandlerOutcome::retry();
        }
    }
    HandlerOutcome::ack()
}
// --8<-- [end:handler]

// --8<-- [start:app]
fn app() -> impl App {
    RustStream::new(AppInfo::new("checkout", "0.1.0")).with_broker(
        KafkaBroker::new(["localhost:9092"]).default_group("checkout-svc"),
        |b| {
            b.include(split)
                .out(Lines, EosPublish::new("checkout-1"))
                .build()
        },
    )
}
// --8<-- [end:app]

// The scenarios are the tests below; the command in the header runs them.
fn main() {}

#[cfg(test)]
mod tests {
    use std::error::Error;

    use ruststream::testing::TestApp;
    use ruststream_rdkafka::RecordPosition;
    use ruststream_rdkafka::prelude::*;

    use super::{Cart, CartLine, Lines, app};

    #[tokio::test(start_paused = true)]
    async fn every_line_commits_with_the_carts_offset() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app()).await?;
        let broker = tb.broker::<KafkaBroker>();
        broker
            .message(&Cart {
                id: 4,
                items: vec!["tea".to_owned(), "cups".to_owned(), "tray".to_owned()],
            })
            .publish()
            .await?;

        broker
            .published::<CartLine>("cart-lines")
            .assert_called(3)
            .with(&CartLine {
                cart_id: 4,
                item: "tray".to_owned(),
            });
        tb.out::<Lines>()
            .assert_called(3)
            .with_options(&EosOptions::default().source(RecordPosition::new("carts", 0, 0)));
        broker
            .subscriber("carts")
            .assert_called_once()
            .settled(HandlerOutcome::ack());
        tb.shutdown().await?;
        Ok(())
    }
}
