//! Bringing your own Schema Registry stack: `schema_registry_converter` doing the schema work,
//! and this crate carrying the bytes it produces.
//!
//! Nothing but bytes crosses between the two: the converter turns a value into a
//! Confluent-framed `Vec<u8>` and back, and the byte lanes carry that buffer to and from the topic
//! without looking inside it. The converter's own `apache-avro` and `prost` versions therefore
//! never meet this crate's types.
//!
//! ```text
//! just brokers-up
//! cargo run --example kafka_third_party_registry --features avro,testing,ruststream/logging -- run
//! SCHEMA_REGISTRY_TEST_URL=http://127.0.0.1:8081 \
//!     cargo test --example kafka_third_party_registry --features avro,testing
//! ```

use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

use apache_avro::types::Value as AvroValue;
use ruststream_rdkafka::prelude::*;
use schema_registry_converter::async_impl::avro::{AvroDecoder, AvroEncoder};
use schema_registry_converter::async_impl::schema_registry::SrSettings;
use schema_registry_converter::schema_registry_common::SubjectNameStrategy;
use serde::Serialize;

// --8<-- [start:app]
/// The delivery as it arrived: a view of the bytes, handed straight to the converter.
#[derive(Deserialized)]
struct Framed<'a>(&'a [u8]);

/// What the converter produced; the lane sends the bytes as they are.
#[derive(Serialized, Outgoing)]
#[outgoing(name = "rental-confirmations")]
struct Encoded(Vec<u8>);

#[derive(Serialize)]
struct Confirmation {
    id: i64,
    accepted: bool,
}

/// The service's own registry stack, held as application state.
#[derive(Clone)]
struct Converter {
    decoder: Arc<AvroDecoder>,
    encoder: Arc<AvroEncoder>,
}

#[derive(FromRef)]
struct Rentals {
    converter: Converter,
}

/// How long a rental waits before the registry is asked again.
const BACKOFF: Duration = Duration::from_secs(5);

#[subscriber(KafkaTopic::new("rentals").commit(Commit::Tracked), reply)]
async fn confirm(
    framed: &Framed<'_>,
    State(converter): State<Converter>,
) -> Result<Encoded, HandlerOutcome> {
    // The converter resolves the schema the envelope names through its own client and cache.
    let decoded = converter
        .decoder
        .decode(Some(framed.0))
        .await
        .map_err(|error| {
            tracing::warn!(topic = "rentals", %error, "the converter could not decode a record");
            // The converter marks a 500, a 504 and a 429 final, so every failure is retried. The app
            // caps the attempts, and a record that never decodes is kept in the dead letter.
            HandlerOutcome::retry_after(BACKOFF)
        })?;
    let AvroValue::Record(fields) = &decoded.value else {
        return Err(HandlerOutcome::drop());
    };
    let id = fields
        .iter()
        .find_map(|(name, value)| match (name.as_str(), value) {
            ("id", AvroValue::Long(id)) => Some(*id),
            _ => None,
        })
        .ok_or(HandlerOutcome::drop())?;
    tracing::info!(id, "rental confirmed");

    let bytes = converter
        .encoder
        .encode_struct(
            Confirmation { id, accepted: true },
            &SubjectNameStrategy::TopicNameStrategy("rental-confirmations".to_owned(), false),
        )
        .await
        .map_err(|error| {
            tracing::warn!(topic = "rental-confirmations", %error, "the converter could not encode");
            HandlerOutcome::retry_after(BACKOFF)
        })?;
    Ok(Encoded(bytes))
}

fn app(registry_url: String) -> impl App {
    // A plain broker: the schemas are the converter's business.
    let broker = KafkaBroker::new(["localhost:9092"]).default_group("rentals-svc");
    RustStream::new(AppInfo::new("rentals", "0.1.0"))
        .on_startup(async move |()| {
            let settings = SrSettings::new(registry_url);
            Ok::<_, Infallible>(Rentals {
                converter: Converter {
                    decoder: Arc::new(AvroDecoder::new(settings.clone())),
                    encoder: Arc::new(AvroEncoder::new(settings)),
                },
            })
        })
        .with_broker(broker, |b| {
            b.include(confirm)
                .max_attempts(nonzero!(5u32))
                .dead_letter("rentals.dlq")
        })
}

#[ruststream::app]
fn service() -> impl App {
    app("http://localhost:8081".to_owned())
}
// --8<-- [end:app]

#[cfg(test)]
#[path = "../tests/live/mod.rs"]
mod live;

#[cfg(test)]
mod tests {
    use std::error::Error;

    use ruststream::testing::TestApp;
    use ruststream_rdkafka::SchemaRegistry;
    use ruststream_rdkafka::avro::{self, AvroSchema};
    use ruststream_rdkafka::prelude::*;
    use ruststream_rdkafka::schema_registry::{encode_envelope, parse_envelope};
    use serde::{Deserialize, Serialize};

    use super::{BACKOFF, app, live};

    /// Bytes published as they are: what a registry-backed producer puts on the topic.
    #[derive(Serialized, Outgoing)]
    struct Wire(Vec<u8>);

    /// The producer's model of a rental, which owns the `rentals-value` subject.
    #[derive(Serialize, AvroSchema)]
    #[serde(rename = "Rental")]
    struct Rental {
        id: i64,
    }

    /// The model the confirmations subject holds.
    #[derive(Debug, PartialEq, Serialize, Deserialize, AvroSchema)]
    #[serde(rename = "Confirmation")]
    struct Confirmed {
        id: i64,
        accepted: bool,
    }

    #[tokio::test]
    async fn the_converter_reads_and_writes_the_framed_records() -> Result<(), Box<dyn Error>> {
        let Some(url) = live::url("SCHEMA_REGISTRY_TEST_URL") else {
            return Ok(());
        };
        let registry = SchemaRegistry::new(&url);
        let rentals = registry.register_avro::<Rental>("rentals-value").await?;
        let confirmations = registry
            .register_avro::<Confirmed>("rental-confirmations-value")
            .await?;
        let mut datum = BytesMut::new();
        avro::encode(&Rental { id: 42 }, &mut datum)?;
        let tb = TestApp::start(app(url)).await?;
        let kafka = tb.broker::<KafkaBroker>();

        kafka
            .message(&Wire(encode_envelope(rentals, &datum)))
            .to("rentals")
            .publish()
            .await?;

        let published = kafka
            .published::<()>("rental-confirmations")
            .assert_called_once();
        let (id, datum) = parse_envelope(published.messages()[0].payload())
            .ok_or("the confirmation went out without an envelope")?;
        assert_eq!(id, confirmations);
        assert_eq!(
            avro::decode::<Confirmed>(datum)?,
            Confirmed {
                id: 42,
                accepted: true,
            },
        );
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn a_rental_the_registry_cannot_answer_for_is_dead_lettered() -> Result<(), Box<dyn Error>>
    {
        // Nothing listens on port 9, so the converter's lookup fails as a passing outage does.
        let tb = TestApp::start(app("http://127.0.0.1:9".to_owned())).await?;
        tb.broker::<KafkaBroker>()
            .message(&Wire(encode_envelope(7, b"rental")))
            .to("rentals")
            .publish()
            .await?;
        tb.broker::<KafkaBroker>()
            .subscriber("rentals")
            .assert_called_once()
            .settled(HandlerOutcome::retry_after(BACKOFF));

        for _ in 0..4 {
            tb.advance(BACKOFF).await?;
        }

        tb.broker::<KafkaBroker>()
            .subscriber("rentals")
            .assert_called(5);
        tb.broker::<KafkaBroker>()
            .published::<()>("rentals.dlq")
            .assert_called_once();
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn a_record_without_an_envelope_is_dead_lettered() -> Result<(), Box<dyn Error>> {
        // No registry is asked: the converter refuses the bytes themselves.
        let tb = TestApp::start(app("http://127.0.0.1:9".to_owned())).await?;
        tb.broker::<KafkaBroker>()
            .message(&Wire(b"rental".to_vec()))
            .to("rentals")
            .publish()
            .await?;

        for _ in 0..4 {
            tb.advance(BACKOFF).await?;
        }

        tb.broker::<KafkaBroker>()
            .subscriber("rentals")
            .assert_called(5);
        tb.broker::<KafkaBroker>()
            .published::<()>("rentals.dlq")
            .assert_called_once();
        Ok(())
    }
}
