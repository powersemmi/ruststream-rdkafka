//! The service of `examples/kafka_publishing_partition.rs` written without `#[subscriber]`: the
//! body bounds its slot on `KafkaOptions`, which is what puts the `partition` step in reach.
//!
//! ```text
//! cargo test --example manual_kafka_publishing_partition --features testing
//! cargo run --example manual_kafka_publishing_partition --features testing,ruststream/logging -- run
//! ```

use std::process::ExitCode;

use ruststream::runtime::cli::run_main;
use ruststream::schemars::JsonSchema;
use ruststream_rdkafka::prelude::*;
use serde::{Deserialize, Serialize};

#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing, JsonSchema)]
#[schemars(crate = "ruststream::schemars")]
#[outgoing(name = "dispatch.orders")]
struct Order {
    id: u64,
    /// The courier lane the order belongs to.
    lane: i32,
}

#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing, JsonSchema)]
#[schemars(crate = "ruststream::schemars")]
#[outgoing(name = "dispatch.lanes")]
struct Pickup {
    order_id: u64,
}

#[derive(OutSlot)]
#[publishes(Pickup)]
struct Lanes;

// --8<-- [start:partition]
/// Each partition of `dispatch.lanes` is one courier lane, read by that lane's courier alone, so
/// a pickup goes to the partition its order names. A refused pickup is retried as a copy at the
/// end of `dispatch.orders`, and the third failure moves the order to `dispatch.orders.dlq`.
struct Dispatch;

impl<Entry> Handle<Order, (), Outs<(Entry,)>> for Dispatch
where
    Entry: OutEntry<Lanes, Wire: Publisher<Options = KafkaOptions>>,
{
    async fn handle(
        &self,
        order: &Order,
        outs: &Outs<(Entry,)>,
        _ctx: &mut Context<'_>,
    ) -> Result<(), HandlerOutcome> {
        let pickup = Pickup { order_id: order.id };
        let sent = outs
            .get(Lanes)
            .message(&pickup)
            .partition(order.lane)
            .publish()
            .await;
        if let Err(err) = sent {
            tracing::warn!(order.id, order.lane, %err, "pickup not dispatched");
            return Err(HandlerOutcome::retry());
        }
        Ok(())
    }
}

fn orders() -> KafkaTopic {
    KafkaTopic::new("dispatch.orders")
        .group("dispatch")
        .commit(Commit::Tracked)
}
// --8<-- [end:partition]

/// The service on the cluster `broker` connects to.
fn service(broker: KafkaBroker) -> impl App {
    RustStream::new(AppInfo::new("dispatch", "0.1.0")).with_broker(broker, |b| {
        let dispatch = subscriber("dispatch.orders", Dispatch).map_source(|_| orders());
        b.include(dispatch.build())
            .max_attempts(nonzero!(3u32))
            .dead_letter("dispatch.orders.dlq")
            .out(Lanes, Publish::default())
            .build()
    })
}

fn app() -> impl App {
    service(KafkaBroker::new(["localhost:9092"]))
}

fn main() -> ExitCode {
    run_main(app)
}

#[cfg(test)]
#[path = "../support/kafka_publishing_live.rs"]
mod live;

#[cfg(test)]
mod tests {
    use std::error::Error;
    use std::time::Duration;

    use ruststream::testing::TestApp;
    use ruststream_rdkafka::prelude::*;

    use super::{Lanes, Order, Pickup, app, live, service};

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_pickup_is_pinned_to_its_lane() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app()).await?;
        tb.broker::<KafkaBroker>()
            .message(&Order { id: 7, lane: 0 })
            .publish()
            .await?;

        tb.out::<Lanes>()
            .assert_called_once()
            .with_options(&KafkaOptions::default().partition(0));
        tb.broker::<KafkaBroker>()
            .published::<Pickup>("dispatch.lanes")
            .assert_called_once()
            .with(&Pickup { order_id: 7 });
        tb.shutdown().await?;
        Ok(())
    }

    /// In process every topic has one partition, so a pin to another one is refused, as a
    /// cluster refuses a partition its topic does not have. The order is tried three times and
    /// then dead-lettered.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_lane_the_topic_does_not_have_is_refused() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app()).await?;
        tb.broker::<KafkaBroker>()
            .message(&Order { id: 8, lane: 2 })
            .publish()
            .await?;

        tb.broker::<KafkaBroker>()
            .subscriber("dispatch.orders")
            .assert_called(3)
            .settled(HandlerOutcome::retry());
        tb.broker::<KafkaBroker>()
            .published::<Order>("dispatch.orders.dlq")
            .assert_called_once()
            .with(&Order { id: 8, lane: 2 });
        tb.broker::<KafkaBroker>()
            .published::<Pickup>("dispatch.lanes")
            .assert_not_called();
        tb.shutdown().await?;
        Ok(())
    }

    /// On a topic with three partitions the pickup lands on the one its order names.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn live_a_pickup_lands_on_the_partition_of_its_lane() -> Result<(), Box<dyn Error>> {
        let Some(url) = live::url() else {
            return Ok(());
        };
        live::recreate_topic(&url, "dispatch.orders", 1).await;
        live::recreate_topic(&url, "dispatch.lanes", 3).await;
        // A group forms on the stand in seconds, which the default deadline leaves too little
        // room for.
        let broker = KafkaBroker::new([url.as_str()]);
        let tb = TestApp::start_live_within(service(broker), Duration::from_secs(30)).await?;
        tb.broker::<KafkaBroker>()
            .message(&Order { id: 9, lane: 2 })
            .publish()
            .await?;
        tb.settle().await?;

        tb.out::<Lanes>()
            .assert_called_once()
            .with_options(&KafkaOptions::default().partition(2));
        tb.shutdown().await?;
        assert_eq!(
            live::records_per_partition(&url, "dispatch.lanes", 3),
            [0, 0, 1]
        );
        Ok(())
    }
}
