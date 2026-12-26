//! What the live tests of the publishing examples share: the gate on the stand and the topic
//! administration a test does around the service it runs.
//!
//! A live test skips when `KAFKA_TEST_URL` is unset; `RUSTSTREAM_REQUIRE_LIVE` turns that skip
//! into a failure, so a run that stood a cluster up cannot pass without reaching it.

use std::time::Duration;

use rdkafka::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer};

#[path = "../../tests/live/mod.rs"]
mod gate;

pub(crate) use gate::recreate_topic;

/// The stand's address, or `None` to skip the test.
///
/// # Panics
///
/// Panics when `RUSTSTREAM_REQUIRE_LIVE` is set and `KAFKA_TEST_URL` is not.
pub(crate) fn url() -> Option<String> {
    let required = std::env::var("RUSTSTREAM_REQUIRE_LIVE").is_ok_and(|value| !value.is_empty());
    match std::env::var("KAFKA_TEST_URL") {
        Ok(value) if !value.is_empty() => Some(value),
        _ => {
            assert!(
                !required,
                "RUSTSTREAM_REQUIRE_LIVE is set, so this test must run, but KAFKA_TEST_URL is unset",
            );
            None
        }
    }
}

/// How many records each partition of `topic` holds, partition 0 first.
pub(crate) fn records_per_partition(url: &str, topic: &str, partitions: i32) -> Vec<i64> {
    let consumer: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", url)
        .create()
        .expect("consumer");
    (0..partitions)
        .map(|partition| {
            let (low, high) = consumer
                .fetch_watermarks(topic, partition, Duration::from_secs(5))
                .expect("fetch_watermarks call");
            high - low
        })
        .collect()
}
