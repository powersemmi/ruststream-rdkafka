//! Schema Registry client tests against a mock HTTP registry: caching (one network hit per
//! id/subject), registration, warm-only resolution, and authentication headers. The live
//! tests at the bottom drive the full middleware round trip against a real registry and
//! Kafka.

#![cfg(feature = "schema-registry")]

use ruststream::FromFramework;
use std::num::NonZeroUsize;
use std::time::{Duration, Instant};

use ruststream::runtime::{App, AppInfo, Reply, RustStream, SubscriberSettings as _};
use ruststream::{
    Broker, ConnectedBroker, IncomingMessage, Outgoing, OutgoingMessage, Publisher, Settle,
    Subscriber, subscriber,
};
use ruststream_rdkafka::schema_registry::{JsonSchema, parse_envelope};
use ruststream_rdkafka::{
    ConnectedKafkaBroker, KafkaBroker, KafkaError, KafkaPublish, KafkaTopic, SchemaCachePolicy,
    SchemaFrame, SchemaRegistry, SchemaType, StartOffset,
};
use serde::{Deserialize, Serialize};
use wiremock::matchers::{basic_auth, body_partial_json, method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

const ORDER_SCHEMA: &str =
    r#"{"type":"record","name":"Order","fields":[{"name":"id","type":"long"}]}"#;

#[tokio::test]
async fn schema_by_id_caches_after_one_fetch() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/schemas/ids/7"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(serde_json::json!({ "schema": ORDER_SCHEMA })),
        )
        .expect(1)
        .mount(&server)
        .await;

    let sr = SchemaRegistry::new(server.uri());
    assert!(sr.cached_schema(7).is_none());
    let first = sr.schema_by_id(7).await.expect("fetch");
    assert_eq!(first.id(), 7);
    assert_eq!(first.schema_type(), SchemaType::Avro, "untyped means Avro");
    assert_eq!(first.definition(), ORDER_SCHEMA);

    // The second lookup and the sync accessor must both hit the cache (expect(1) verifies).
    let second = sr.schema_by_id(7).await.expect("cached");
    assert_eq!(second.id(), 7);
    assert!(sr.cached_schema(7).is_some());
}

/// A registry that accepts the connection and then says nothing: without a deadline this is an
/// unbounded stall, because both edges resolve schemas while a delivery or a publish waits.
#[tokio::test]
async fn a_silent_registry_expires_instead_of_holding_the_caller() {
    const DEADLINE: Duration = Duration::from_millis(150);
    const SILENCE: Duration = Duration::from_secs(30);

    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/schemas/ids/7"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(serde_json::json!({ "schema": ORDER_SCHEMA }))
                .set_delay(SILENCE),
        )
        .mount(&server)
        .await;

    let sr = SchemaRegistry::new(server.uri()).request_timeout(DEADLINE);
    let started = Instant::now();
    let err = sr
        .schema_by_id(7)
        .await
        .expect_err("the deadline must expire");
    let waited = started.elapsed();

    match err {
        KafkaError::SchemaRegistryTimeout { request, timeout } => {
            assert_eq!(request, "/schemas/ids/7", "the error names the request");
            assert_eq!(
                timeout, DEADLINE,
                "the error names the deadline that expired"
            );
        }
        other => panic!("expected the request to time out, got {other:?}"),
    }
    assert!(
        waited < SILENCE / 2,
        "the caller waited {waited:?} against a {DEADLINE:?} deadline, so nothing bounded it",
    );
    assert!(
        sr.cached_schema(7).is_none(),
        "a lookup that timed out must cache nothing",
    );
}

#[tokio::test]
async fn register_caches_subject_and_id() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/subjects/orders-value/versions"))
        .and(body_partial_json(
            serde_json::json!({ "schemaType": "AVRO" }),
        ))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({ "id": 42 })))
        .expect(1)
        .mount(&server)
        .await;

    let sr = SchemaRegistry::new(server.uri());
    let id = sr
        .register("orders-value", SchemaType::Avro, ORDER_SCHEMA)
        .await
        .expect("register");
    assert_eq!(id, 42);

    let cached = sr.cached_subject("orders-value").expect("subject cached");
    assert_eq!(cached.id(), 42);
    assert_eq!(cached.definition(), ORDER_SCHEMA);
    assert!(sr.cached_schema(42).is_some(), "id cache fed too");
}

#[tokio::test]
async fn lookup_id_answers_for_the_callers_own_schema() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/subjects/orders-value"))
        .and(body_partial_json(
            serde_json::json!({ "schema": ORDER_SCHEMA }),
        ))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "subject": "orders-value",
            "id": 5,
            "version": 2,
            "schema": ORDER_SCHEMA,
        })))
        .mount(&server)
        .await;

    let sr = SchemaRegistry::new(server.uri());
    let id = sr
        .lookup_id("orders-value", SchemaType::Avro, ORDER_SCHEMA)
        .await
        .expect("lookup");
    assert_eq!(id, 5);
    assert!(
        sr.cached_subject("orders-value").is_none(),
        "a lookup answers about the caller's schema, not about what the subject holds",
    );
}

#[tokio::test]
async fn lookup_id_names_the_subject_it_could_not_find() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/subjects/missing-value"))
        .respond_with(ResponseTemplate::new(404))
        .mount(&server)
        .await;

    let sr = SchemaRegistry::new(server.uri());
    let err = sr
        .lookup_id("missing-value", SchemaType::Avro, ORDER_SCHEMA)
        .await
        .expect_err("unregistered");
    assert!(err.to_string().contains("missing-value"));
}

/// The point of the seam: a client of the caller's own reaches everything written against
/// `SchemaRegistry`, with no HTTP anywhere.
#[tokio::test]
async fn a_supplied_client_answers_for_the_whole_crate() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use futures::future::BoxFuture;
    use ruststream_rdkafka::schema_registry::{RegisteredSchema, RegistryClient};

    struct Counting {
        calls: AtomicUsize,
    }

    impl RegistryClient for Counting {
        fn schema_by_id(
            &self,
            id: u32,
        ) -> BoxFuture<'_, Result<Arc<RegisteredSchema>, KafkaError>> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            Box::pin(async move {
                Ok(Arc::new(RegisteredSchema::new(
                    id,
                    SchemaType::Avro,
                    ORDER_SCHEMA,
                )))
            })
        }

        fn latest(
            &self,
            _subject: &str,
        ) -> BoxFuture<'_, Result<Option<Arc<RegisteredSchema>>, KafkaError>> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            Box::pin(async move {
                Ok(Some(Arc::new(RegisteredSchema::new(
                    77,
                    SchemaType::Avro,
                    ORDER_SCHEMA,
                ))))
            })
        }

        fn register(
            &self,
            _subject: &str,
            _schema_type: SchemaType,
            _definition: String,
        ) -> BoxFuture<'_, Result<u32, KafkaError>> {
            Box::pin(async move { Ok(77) })
        }

        fn lookup_id(
            &self,
            _subject: &str,
            _schema_type: SchemaType,
            _definition: String,
        ) -> BoxFuture<'_, Result<u32, KafkaError>> {
            Box::pin(async move { Ok(77) })
        }
    }

    let client = Arc::new(Counting {
        calls: AtomicUsize::new(0),
    });
    let sr = SchemaRegistry::with_client(Arc::clone(&client) as Arc<dyn RegistryClient>);

    assert_eq!(sr.schema_by_id(5).await.expect("by id").id(), 5);
    assert_eq!(sr.warm("orders-value").await.expect("warm").id(), 77);
    // And the facade's cache still sits in front of it: the repeat asks nobody.
    assert_eq!(sr.schema_by_id(5).await.expect("cached").id(), 5);
    assert_eq!(
        client.calls.load(Ordering::Relaxed),
        2,
        "one call per distinct lookup, the cache absorbing the repeat",
    );
    assert!(sr.cached_subject("orders-value").is_some());
}

#[tokio::test]
async fn a_disabled_cache_remembers_nothing() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/schemas/ids/7"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(serde_json::json!({ "schema": ORDER_SCHEMA })),
        )
        .expect(2)
        .mount(&server)
        .await;

    let sr = SchemaRegistry::new(server.uri()).cache_policy(SchemaCachePolicy::Disabled);
    sr.schema_by_id(7).await.expect("first fetch");
    sr.schema_by_id(7)
        .await
        .expect("the second reaches the registry too (expect(2) verifies)");

    assert!(sr.cached_schema(7).is_none(), "nothing is remembered");
    assert!(sr.cached_subject("orders-value").is_none());
}

#[tokio::test]
async fn the_id_cache_is_bounded_and_drops_the_oldest() {
    let server = MockServer::start().await;
    for id in 1..=3u32 {
        Mock::given(method("GET"))
            .and(path(format!("/schemas/ids/{id}")))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(serde_json::json!({ "schema": ORDER_SCHEMA })),
            )
            .mount(&server)
            .await;
    }

    let sr = SchemaRegistry::new(server.uri()).cache_policy(SchemaCachePolicy::Cached {
        capacity: NonZeroUsize::new(2).expect("non-zero"),
        subject_ttl: None,
    });
    for id in 1..=3u32 {
        sr.schema_by_id(id).await.expect("fetch");
    }

    assert!(sr.cached_schema(1).is_none(), "the oldest is dropped");
    assert!(sr.cached_schema(2).is_some());
    assert!(sr.cached_schema(3).is_some());
}

/// The split the whole policy rests on: a subject's latest version moves, a schema id never
/// does, so only the subject-keyed claim can expire.
#[tokio::test]
async fn a_subject_entry_expires_but_the_id_it_named_does_not() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/subjects/orders-value/versions/latest"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "id": 9,
            "version": 1,
            "schema": ORDER_SCHEMA,
            "schemaType": "AVRO",
        })))
        .mount(&server)
        .await;

    let sr = SchemaRegistry::new(server.uri()).cache_policy(SchemaCachePolicy::Cached {
        capacity: NonZeroUsize::new(8).expect("non-zero"),
        // Elapsed by the time it is read: the entry is stamped when it is stored.
        subject_ttl: Some(Duration::ZERO),
    });
    sr.warm("orders-value").await.expect("warm");

    assert!(
        sr.cached_subject("orders-value").is_none(),
        "the claim that this subject points at that id has expired",
    );
    assert!(
        sr.cached_schema(9).is_some(),
        "the id itself is immutable, so its entry stands",
    );
}

#[tokio::test]
async fn warm_resolves_the_latest_version() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/subjects/orders-value/versions/latest"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "id": 9,
            "version": 3,
            "schema": ORDER_SCHEMA,
            "schemaType": "AVRO",
        })))
        .expect(1)
        .mount(&server)
        .await;

    let sr = SchemaRegistry::new(server.uri());
    let schema = sr.warm("orders-value").await.expect("warm");
    assert_eq!(schema.id(), 9);
    assert_eq!(sr.cached_subject("orders-value").expect("cached").id(), 9);
}

#[tokio::test]
async fn basic_auth_rides_every_request() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/schemas/ids/1"))
        .and(basic_auth("svc", "secret"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(serde_json::json!({ "schema": ORDER_SCHEMA })),
        )
        .expect(1)
        .mount(&server)
        .await;

    let sr = SchemaRegistry::new(server.uri()).basic_auth("svc", "secret");
    sr.schema_by_id(1).await.expect("authenticated fetch");
}

#[tokio::test]
async fn unknown_ids_and_subjects_error_clearly() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/schemas/ids/404"))
        .respond_with(ResponseTemplate::new(404))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/subjects/nope-value/versions/latest"))
        .respond_with(ResponseTemplate::new(404))
        .mount(&server)
        .await;

    let sr = SchemaRegistry::new(server.uri());
    let err = sr.schema_by_id(404).await.expect_err("unknown id");
    assert!(matches!(err, KafkaError::SchemaRegistry(_)));
    let err = sr.warm("nope-value").await.expect_err("unknown subject");
    assert!(matches!(err, KafkaError::SchemaRegistry(_)));
    assert!(sr.cached_schema(404).is_none(), "failures are not cached");
}

// --- live tests: a real registry (and, for the prefetch path, a real Kafka) ---

use crate::live;

fn registry_url() -> Option<String> {
    live::url("SCHEMA_REGISTRY_TEST_URL")
}

fn unique(base: &str) -> String {
    use std::sync::atomic::{AtomicU64, Ordering};
    static NEXT: AtomicU64 = AtomicU64::new(0);
    format!(
        "{base}-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    )
}

#[tokio::test]
async fn live_registry_roundtrips_register_warm_and_fetch() {
    let Some(url) = registry_url() else { return };
    let subject = unique("ruststream-orders");

    let sr = SchemaRegistry::new(&url);
    let id = sr
        .register(&subject, SchemaType::Avro, ORDER_SCHEMA)
        .await
        .expect("register");

    // A fresh client (empty cache) must resolve both by subject and by id.
    let other = SchemaRegistry::new(&url);
    let latest = other.warm(&subject).await.expect("warm");
    assert_eq!(latest.id(), id);
    assert_eq!(latest.schema_type(), SchemaType::Avro);
    let by_id = other.schema_by_id(id).await.expect("by id");
    assert_eq!(by_id.definition(), latest.definition());
}

/// The fixed reply topic of the live framing test: the macro's `reply(..)` takes a string
/// literal, so runs share it and pick their own messages out by a unique marker id.
const FRAMED_TOPIC: &str = "sr-json-frames-placeholder";

// The relay republishes the order it read, so the type declares no topic of its own: the run's
// reply topic stays the mount site's.
#[derive(Debug, Clone, Serialize, Deserialize, Outgoing, JsonSchema)]
struct SrOrder {
    id: i64,
}

// The producing side of the live test: a plain publishing handler; the app's `SchemaFrame`
// publish layer frames its replies for the wire.
#[subscriber(KafkaTopic, reply("sr-json-frames-placeholder"))]
async fn relay(order: &SrOrder) -> SrOrder {
    order.clone()
}

/// Scans `topic` from the earliest offset until `pick` accepts a payload, returning it.
async fn scan_topic(
    broker: &ConnectedKafkaBroker,
    topic: &str,
    pick: impl Fn(&[u8]) -> bool + Send + Sync,
) -> Vec<u8> {
    use futures::StreamExt;

    let mut subscriber = broker
        .subscribe_with(
            KafkaTopic::new(topic)
                .group(unique("scan"))
                .start(StartOffset::Earliest),
        )
        .await
        .expect("subscribe");
    let mut stream = Box::pin(subscriber.stream());
    let found = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let msg = stream
                .next()
                .await
                .expect("stream has next")
                .expect("delivery ok");
            let payload = IncomingMessage::payload(&msg).to_vec();
            msg.ack().await.expect("ack");
            if pick(&payload) {
                return payload;
            }
        }
    })
    .await
    .expect("marker message within the timeout");
    drop(stream);
    found
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_json_frame_and_transcode_end_to_end() {
    let Some(registry) = registry_url() else {
        return;
    };
    let Some(kafka) = live::url("KAFKA_TEST_URL") else {
        return;
    };
    let trigger = unique("sr-json-trigger");
    let group = unique("sr-json-group");
    let marker = i64::from(std::process::id()) * 1000 + 7;

    // The reply subject exists in the registry; the app's SchemaFrame resolves it lazily
    // (through its own cold client) on the first publish - no startup ceremony.
    let sr = SchemaRegistry::new(&registry);
    let id = sr
        .register(
            &format!("{FRAMED_TOPIC}-value"),
            SchemaType::Json,
            r#"{"type":"object","properties":{"id":{"type":"integer"}}}"#,
        )
        .await
        .expect("register");

    // The scan below can subscribe before the first reply: a topic that appears only with that
    // reply is noticed by a later metadata refresh, which can outlast the scan's deadline.
    live::create_topic(&kafka, FRAMED_TOPIC, 1).await;

    // Seed the trigger before the app starts (its handler reads from the earliest offset).
    let seed_broker = KafkaBroker::new([kafka.clone()])
        .connect()
        .await
        .expect("connect seed");
    seed_broker
        .publisher(KafkaPublish::default())
        .send(
            OutgoingMessage::new(&trigger, format!(r#"{{"id":{marker}}}"#).as_bytes()),
            None,
            FromFramework::__VALUE,
        )
        .await
        .expect("seed trigger");
    seed_broker.shutdown().await.expect("seed shutdown");

    let app = RustStream::new(AppInfo::new("sr-json", "0.0.0"))
        .publish_layer(SchemaFrame::new(SchemaRegistry::new(&registry)))
        .with_broker(KafkaBroker::new([kafka.clone()]), |b| {
            b.include(relay.map_source(|_| {
                KafkaTopic::new(&trigger)
                    .group(group)
                    .start(StartOffset::Earliest)
            }))
            .out(Reply, KafkaPublish::default())
        });

    let registry_for_wait = registry.clone();
    let wait = async move {
        // A registry-less consumer sees the raw wire: the reply must carry the envelope.
        let raw_broker = KafkaBroker::new([kafka.clone()])
            .connect()
            .await
            .expect("connect raw");
        let framed = scan_topic(&raw_broker, FRAMED_TOPIC, |payload| {
            parse_envelope(payload).is_some_and(|(_, datum)| {
                serde_json::from_slice::<SrOrder>(datum).is_ok_and(|order| order.id == marker)
            })
        })
        .await;
        let (wire_id, _) = parse_envelope(&framed).expect("framed");
        assert_eq!(
            wire_id, id,
            "the envelope must carry the subject's schema id"
        );
        raw_broker.shutdown().await.expect("raw shutdown");

        // A transcoding consumer (cold client) sees plain JSON and warms its cache.
        let consumer_sr = SchemaRegistry::new(&registry_for_wait);
        let transcoding_broker = KafkaBroker::new([kafka])
            .schema_registry(consumer_sr.clone())
            .connect()
            .await
            .expect("connect transcoding");
        let plain = scan_topic(&transcoding_broker, FRAMED_TOPIC, |payload| {
            serde_json::from_slice::<SrOrder>(payload).is_ok_and(|order| order.id == marker)
        })
        .await;
        assert!(
            parse_envelope(&plain).is_none(),
            "the envelope must be stripped before the delivery reaches handlers",
        );
        assert!(
            consumer_sr.cached_schema(id).is_some(),
            "the middleware fetched the schema into the cold client's cache",
        );
        transcoding_broker
            .shutdown()
            .await
            .expect("transcoding shutdown");
    };
    App::run_until(app, wait).await.expect("run");
}
