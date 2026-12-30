//! The service of `examples/kafka_transactions.rs` with its handler written as a `Handle` impl
//! instead of `#[subscriber]`.
//!
//! ```text
//! cargo test --example manual_kafka_transactions --features testing
//! ```

// A plain build compiles the service; the tests that use it exist only in the test build.
#![cfg_attr(not(test), allow(dead_code, unused_imports))]

use std::fmt::Display;
use std::time::Duration;

use ruststream::schemars::{self, JsonSchema};
use ruststream_rdkafka::prelude::*;
use serde::{Deserialize, Serialize};

#[derive(Debug, PartialEq, Serialize, Deserialize, Outgoing, JsonSchema)]
#[outgoing(name = "orders")]
struct Order {
    id: u64,
    items: Vec<String>,
}

#[derive(Debug, PartialEq, Serialize, Deserialize, Outgoing, JsonSchema)]
#[outgoing(name = "shipments")]
struct Shipment {
    order_id: u64,
    item: String,
}

// --8<-- [start:handler]
struct Shipments;

impl OutSlot for Shipments {
    const NAME: &'static str = "Shipments";
    type Destination = Reads;
}

impl PublishedThrough<Shipments> for Shipment {}

/// One shipment per item, published in one transaction.
struct Ship;

impl<S> Handle<Order, (), Outs<(S,)>> for Ship
where
    S: OutEntry<Shipments, Wire: TransactionalPublisher>,
{
    async fn handle(
        &self,
        order: &Order,
        outs: &Outs<(S,)>,
        _ctx: &mut Context<'_>,
    ) -> Result<(), HandlerOutcome> {
        let failed = |step: &str, err: &dyn Display| {
            tracing::warn!(subscription = "orders", order.id, error = %err, "{step}");
        };
        let shipments = outs.get(Shipments);
        if let Err(err) = shipments.begin_transaction().await {
            failed("transaction not begun", &err);
            return Err(HandlerOutcome::retry());
        }
        for item in &order.items {
            if item.is_empty() {
                // The shipments already sent belong to the transaction, so the abort discards
                // them.
                if let Err(err) = shipments.abort().await {
                    failed("transaction not aborted", &err);
                    return Err(HandlerOutcome::retry());
                }
                tracing::warn!(
                    order = order.id,
                    "an item has no name, the order ships nothing"
                );
                return Err(HandlerOutcome::drop());
            }
            let shipment = Shipment {
                order_id: order.id,
                item: item.clone(),
            };
            if let Err(err) = shipments.message(&shipment).publish().await {
                failed("shipment not published", &err);
                if let Err(err) = shipments.abort().await {
                    failed("transaction not aborted", &err);
                }
                return Err(HandlerOutcome::retry());
            }
        }
        if let Err(err) = shipments.commit().await {
            failed("transaction not committed", &err);
            return Err(HandlerOutcome::retry());
        }
        Ok(())
    }
}
// --8<-- [end:handler]

// --8<-- [start:app]
fn app() -> impl App {
    let shipments = Publish::default()
        .transactional_id("shipments-svc-1")
        .transaction_timeout(Duration::from_secs(10));
    RustStream::new(AppInfo::new("shipments", "0.1.0")).with_broker(
        KafkaBroker::new(["localhost:9092"]).default_group("shipments-svc"),
        |b| {
            let ship = subscriber("orders", Ship)
                .map_source(|_| KafkaTopic::new("orders").commit(Commit::Tracked));
            b.include(ship.build()).out(Shipments, shipments).build()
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
    use ruststream_rdkafka::prelude::*;

    use super::{Order, Shipment, Shipments, app};

    #[tokio::test]
    async fn an_order_ships_every_item_at_the_commit() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app()).await?;
        let broker = tb.broker::<KafkaBroker>();
        broker
            .message(&Order {
                id: 1,
                items: vec!["anvil".to_owned(), "rope".to_owned()],
            })
            .publish()
            .await?;

        broker
            .published::<Shipment>("shipments")
            .assert_called(2)
            .with(&Shipment {
                order_id: 1,
                item: "rope".to_owned(),
            });
        broker
            .subscriber("orders")
            .assert_called_once()
            .settled(HandlerOutcome::ack());
        tb.shutdown().await?;
        Ok(())
    }

    #[tokio::test]
    async fn an_aborted_order_ships_nothing() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app()).await?;
        let broker = tb.broker::<KafkaBroker>();
        broker
            .message(&Order {
                id: 2,
                items: vec!["anvil".to_owned(), String::new()],
            })
            .publish()
            .await?;

        // The first shipment went into the transaction, and the abort discarded it.
        tb.out::<Shipments>().assert_called_once();
        broker
            .published::<Shipment>("shipments")
            .assert_not_called();
        broker
            .subscriber("orders")
            .assert_called_once()
            .settled(HandlerOutcome::drop());
        tb.shutdown().await?;
        Ok(())
    }
}
