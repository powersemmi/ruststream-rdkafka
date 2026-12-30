//! What the `SchemaFrame` publish layer allocates for a message, read off this thread's counter
//! by two layers around it, and that the frames it hands on never share bytes.
//!
//! The registry is a mock server: a subject is asked about on the first publish of its topic and
//! answered from the cache ever after, so the measured publishes touch no network.

#![cfg(all(feature = "testing", feature = "schema-registry"))]
// The helpers run on the test's own thread, whose counter they read.
#![allow(clippy::future_not_send)]

use std::error::Error as StdError;
use std::sync::{Arc, Mutex};

use ruststream::prelude::*;
use ruststream::runtime::{Outgoing, PublishLayer, PublishNext, PublishPipeline};
use ruststream::testing::TestApp;
use ruststream::{Bytes, OutSlot, Publisher};
use ruststream_rdkafka::{KafkaBroker, KafkaPublish, SchemaFrame, SchemaRegistry};
use serde::{Deserialize, Serialize};
use tokio::sync::Barrier;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

use crate::alloc_watch::allocations;

/// The schema id every registered subject answers with.
const SCHEMA_ID: u32 = 7;

/// The record the Avro subject holds, and the one the Protobuf subject holds.
#[cfg(feature = "avro")]
const AVRO_SCHEMA: &str = r#"{"type":"record","name":"Order","fields":[
    {"name":"id","type":"long"},{"name":"item","type":"string"}]}"#;
#[cfg(feature = "protobuf")]
const PROTO_SCHEMA: &str = "syntax = \"proto3\"; message Order { int64 id = 1; string item = 2; }";

/// Above the size at which an allocator or a buffer changes its habits.
const LARGE: usize = 64 * 1024;

#[derive(Debug, Serialize, Deserialize, Outgoing)]
struct Order {
    id: i64,
    item: String,
}

/// The publish the reply path makes: its destination is the mount site's.
#[derive(Debug, Serialize, Outgoing)]
struct Confirmation {
    id: i64,
    item: String,
}

/// The publish the builder path makes.
#[derive(Debug, Serialize, Outgoing)]
#[outgoing(name = "shipments")]
struct Shipment {
    id: i64,
    item: String,
}

#[derive(OutSlot)]
#[publishes(Shipment)]
struct Shipments;

#[subscriber("orders", reply("confirmations"))]
async fn confirm(order: &Order) -> Confirmation {
    Confirmation {
        id: order.id,
        item: order.item.clone(),
    }
}

#[subscriber("placed")]
async fn ship(order: &Order, Out(shipments): Out<impl Publisher, Shipments>) -> HandlerOutcome {
    let shipment = Shipment {
        id: order.id,
        item: order.item.clone(),
    };
    match shipments.message(&shipment).publish().await {
        Ok(()) => HandlerOutcome::ack(),
        Err(_) => HandlerOutcome::drop(),
    }
}

/// Two publishes of one handler in flight together, on one thread.
#[subscriber("paired")]
async fn ship_two(order: &Order, Out(shipments): Out<impl Publisher, Shipments>) -> HandlerOutcome {
    let first = Shipment {
        id: order.id,
        item: order.item.clone(),
    };
    let second = Shipment {
        id: order.id + 1,
        item: "second".to_owned(),
    };
    let (one, two) = tokio::join!(
        shipments.message(&first).publish(),
        shipments.message(&second).publish(),
    );
    assert!(one.is_ok() && two.is_ok(), "both publishes pass");
    HandlerOutcome::ack()
}

/// What passed through the layer for one message.
#[derive(Debug)]
struct Sample {
    spent: usize,
    moved: bool,
    before: Vec<u8>,
    after: Vec<u8>,
}

/// State the two taps around the layer share.
#[derive(Default)]
struct Watch {
    entered: Mutex<(usize, usize)>,
    plain: Mutex<Vec<u8>>,
    samples: Mutex<Vec<Sample>>,
}

/// The tap in front of the layer.
#[derive(Clone)]
struct Before(Arc<Watch>);

/// The tap behind it.
#[derive(Clone)]
struct After(Arc<Watch>);

impl PublishLayer for Before {
    async fn on_publish<'a, N: PublishPipeline, P: Publisher>(
        &'a self,
        out: &'a mut Outgoing<'_>,
        next: PublishNext<'a, N, P>,
    ) -> Result<(), Box<dyn StdError + Send + Sync>> {
        {
            let mut plain = self.0.plain.lock().expect("plain");
            plain.clear();
            plain.extend_from_slice(out.payload());
        }
        *self.0.entered.lock().expect("entered") = (allocations(), out.payload().as_ptr() as usize);
        next.run(out).await
    }
}

impl PublishLayer for After {
    async fn on_publish<'a, N: PublishPipeline, P: Publisher>(
        &'a self,
        out: &'a mut Outgoing<'_>,
        next: PublishNext<'a, N, P>,
    ) -> Result<(), Box<dyn StdError + Send + Sync>> {
        let now = allocations();
        let (entered, address) = *self.0.entered.lock().expect("entered");
        let sample = Sample {
            spent: now - entered,
            moved: out.payload().as_ptr() as usize != address,
            before: self.0.plain.lock().expect("plain").clone(),
            after: out.payload().to_vec(),
        };
        self.0.samples.lock().expect("samples").push(sample);
        next.run(out).await
    }
}

/// A registry holding `subjects`; every other subject is unknown to it.
async fn registry(subjects: &[(&str, &str, &str)]) -> (MockServer, SchemaRegistry) {
    let server = MockServer::start().await;
    for (subject, kind, schema) in subjects {
        Mock::given(method("GET"))
            .and(path(format!("/subjects/{subject}/versions/latest")))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "id": SCHEMA_ID,
                "version": 1,
                "schema": schema,
                "schemaType": kind,
            })))
            .mount(&server)
            .await;
    }
    let registry = SchemaRegistry::new(server.uri());
    (server, registry)
}

/// The JSON subjects both paths publish under.
const JSON_SUBJECTS: [(&str, &str, &str); 2] = [
    ("confirmations-value", "JSON", r#"{"type":"object"}"#),
    ("shipments-value", "JSON", r#"{"type":"object"}"#),
];

#[derive(Debug, Clone, Copy)]
enum Path {
    Reply,
    Builder,
}

/// Publishes one message per item through `path` with `frame` in the pipeline, and returns what
/// passed through it.
async fn publish_through(frame: SchemaFrame, path: Path, items: &[String]) -> Vec<Sample> {
    let watch = Arc::new(Watch::default());
    // A layer added later wraps the ones added before it.
    let app = RustStream::new(AppInfo::new("frame-cost", "0.1.0"))
        .publish_layer(After(Arc::clone(&watch)))
        .publish_layer(frame)
        .publish_layer(Before(Arc::clone(&watch)))
        .with_broker(KafkaBroker::new(["kafka:9092"]).default_group("svc"), |b| {
            b.include(confirm)
                .out_reply(KafkaPublish::default())
                .include(ship)
                .out(Shipments, KafkaPublish::default())
        });
    let tb = TestApp::start(app).await.expect("start");
    let trigger = match path {
        Path::Reply => "orders",
        Path::Builder => "placed",
    };
    for (id, item) in items.iter().enumerate() {
        tb.broker::<KafkaBroker>()
            .message(&Order {
                id: i64::try_from(id).expect("small"),
                item: item.clone(),
            })
            .to(trigger)
            .publish()
            .await
            .expect("publish");
        tb.settle().await.expect("settle");
    }
    let samples = std::mem::take(&mut *watch.samples.lock().expect("samples"));
    assert_eq!(samples.len(), items.len(), "every message was published");
    samples
}

fn items(size: usize) -> Vec<String> {
    (0..6).map(|n| format!("{n}{}", "x".repeat(size))).collect()
}

fn framed(plain: &[u8]) -> Vec<u8> {
    let mut frame = vec![0];
    frame.extend_from_slice(&SCHEMA_ID.to_be_bytes());
    frame.extend_from_slice(plain);
    frame
}

/// Publishes through both paths at both sizes and holds the warm publishes to nothing.
async fn assert_costs_nothing(frame: impl Fn() -> SchemaFrame, framing: bool) {
    for path in [Path::Reply, Path::Builder] {
        for size in [100, LARGE] {
            let samples = publish_through(frame(), path, &items(size)).await;
            for sample in &samples[2..] {
                assert_eq!(sample.spent, 0, "{path:?}, {size} bytes");
                if framing {
                    assert_eq!(
                        sample.after,
                        framed(&sample.before),
                        "{path:?}, {size} bytes"
                    );
                } else {
                    assert_eq!(sample.after, sample.before, "{path:?}, {size} bytes");
                    assert!(!sample.moved, "{path:?}: the payload was copied");
                }
            }
        }
    }
}

#[tokio::test]
async fn a_warm_json_publish_costs_no_allocation() {
    let (_server, registry) = registry(&JSON_SUBJECTS).await;
    assert_costs_nothing(|| SchemaFrame::new(registry.clone()), true).await;
}

#[tokio::test]
async fn a_warm_publish_under_a_pinned_subject_costs_no_allocation() {
    let (_server, registry) = registry(&[("pinned", "JSON", r#"{"type":"object"}"#)]).await;
    assert_costs_nothing(
        || {
            SchemaFrame::new(registry.clone())
                .subject("confirmations", "pinned")
                .subject("shipments", "pinned")
        },
        true,
    )
    .await;
}

#[tokio::test]
async fn a_topic_without_a_subject_costs_no_allocation_and_no_copy() {
    let (_server, registry) = registry(&[]).await;
    assert_costs_nothing(|| SchemaFrame::new(registry.clone()), false).await;
}

/// What the transcoding libraries themselves allocate for `json`, writing into room made ahead,
/// which is the floor of the layer: whatever it spends above this is its own.
#[cfg(feature = "avro")]
fn avro_floor(json: &[u8]) -> usize {
    use apache_avro::Schema;
    use apache_avro::types::Value;
    use apache_avro::writer::datum::GenericDatumWriter;

    let schema = Schema::parse_str(AVRO_SCHEMA).expect("schema");
    let mut room = Vec::with_capacity(json.len() * 2);
    let before = allocations();
    let value: serde_json::Value = serde_json::from_slice(json).expect("json");
    let value = Value::try_from(value)
        .expect("value")
        .resolve(&schema)
        .expect("resolve");
    GenericDatumWriter::builder(&schema)
        .build()
        .expect("writer")
        .write_value(&mut room, value)
        .expect("write");
    allocations() - before
}

#[cfg(feature = "protobuf")]
fn protobuf_floor(json: &[u8]) -> usize {
    use prost::Message as _;
    use prost_reflect::{DescriptorPool, DynamicMessage};
    use protox::file::{File, FileResolver};

    struct Single;
    impl FileResolver for Single {
        fn open_file(&self, name: &str) -> Result<File, protox::Error> {
            File::from_source(name, PROTO_SCHEMA)
        }
    }
    let mut compiler = protox::Compiler::with_file_resolver(Single);
    compiler.open_file("registry.proto").expect("compile");
    let pool =
        DescriptorPool::from_file_descriptor_set(compiler.file_descriptor_set()).expect("pool");
    let mut room = Vec::with_capacity(json.len() * 2);
    let before = allocations();
    let descriptor = pool
        .files()
        .last()
        .and_then(|file| file.messages().next())
        .expect("message");
    let value: serde_json::Value = serde_json::from_slice(json).expect("json");
    DynamicMessage::deserialize(descriptor, value)
        .expect("message")
        .encode(&mut room)
        .expect("encode");
    allocations() - before
}

/// Publishes a transcoded subject through both paths and holds each warm publish to what the
/// transcoding alone allocates.
#[cfg(any(feature = "avro", feature = "protobuf"))]
async fn assert_costs_the_transcoding_only(kind: &str, schema: &str, floor: fn(&[u8]) -> usize) {
    let (_server, registry) = registry(&[
        ("confirmations-value", kind, schema),
        ("shipments-value", kind, schema),
    ])
    .await;
    for path in [Path::Reply, Path::Builder] {
        for size in [100, LARGE] {
            let samples =
                publish_through(SchemaFrame::new(registry.clone()), path, &items(size)).await;
            for sample in &samples[2..] {
                assert_eq!(
                    sample.spent,
                    floor(&sample.before),
                    "{kind}, {path:?}, {size} bytes",
                );
                assert_eq!(sample.after[..5], framed(b"")[..], "{kind}, {path:?}");
            }
        }
    }
}

#[cfg(feature = "avro")]
#[tokio::test]
async fn a_warm_avro_publish_allocates_for_the_transcoding_only() {
    assert_costs_the_transcoding_only("AVRO", AVRO_SCHEMA, avro_floor).await;
}

#[cfg(feature = "protobuf")]
#[tokio::test]
async fn a_warm_protobuf_publish_allocates_for_the_transcoding_only() {
    assert_costs_the_transcoding_only("PROTOBUF", PROTO_SCHEMA, protobuf_floor).await;
}

/// Keeps the frame of every message marked `refuse`, and refuses it.
#[derive(Clone, Default)]
struct Keeper(Arc<Mutex<Vec<Bytes>>>);

impl PublishLayer for Keeper {
    async fn on_publish<'a, N: PublishPipeline, P: Publisher>(
        &'a self,
        out: &'a mut Outgoing<'_>,
        next: PublishNext<'a, N, P>,
    ) -> Result<(), Box<dyn StdError + Send + Sync>> {
        if out.payload().windows(6).any(|word| word == b"refuse") {
            let kept = out
                .take_owned_payload()
                .expect("the frame is the message's");
            self.0.lock().expect("kept").push(kept);
            return Err("refused".into());
        }
        next.run(out).await
    }
}

/// A frame somebody still holds is never written over, and the storage is reused again after it.
#[tokio::test]
async fn a_frame_kept_by_a_refused_publish_is_left_alone() {
    let (_server, registry) = registry(&JSON_SUBJECTS).await;
    let watch = Arc::new(Watch::default());
    let keeper = Keeper::default();
    let app = RustStream::new(AppInfo::new("frame-kept", "0.1.0"))
        .publish_layer(keeper.clone())
        .publish_layer(After(Arc::clone(&watch)))
        .publish_layer(SchemaFrame::new(registry))
        .publish_layer(Before(Arc::clone(&watch)))
        .with_broker(KafkaBroker::new(["kafka:9092"]).default_group("svc"), |b| {
            b.include(ship).out(Shipments, KafkaPublish::default())
        });
    let tb = TestApp::start(app).await.expect("start");
    let large = "y".repeat(LARGE);
    let sent = [
        large.clone(),
        large.clone(),
        format!("refuse{large}"),
        large.clone(),
        large.clone(),
        large,
    ];
    for (id, item) in sent.into_iter().enumerate() {
        tb.broker::<KafkaBroker>()
            .message(&Order {
                id: i64::try_from(id).expect("small"),
                item,
            })
            .to("placed")
            .publish()
            .await
            .expect("publish");
        tb.settle().await.expect("settle");
    }

    let samples = std::mem::take(&mut *watch.samples.lock().expect("samples"));
    assert_eq!(samples.len(), 6);
    for sample in &samples {
        assert_eq!(sample.after, framed(&sample.before));
    }
    let kept = keeper.0.lock().expect("kept");
    assert_eq!(kept.len(), 1);
    assert_eq!(&kept[0][..], &framed(&samples[2].before)[..]);
    assert!(samples[3].spent > 0, "the held storage is not reused");
    assert_eq!(samples[4].spent, 0);
    assert_eq!(samples[5].spent, 0);
}

/// Holds each publish of a pair until both frames exist, then records what each one carries.
#[derive(Clone)]
struct Meet {
    both: Arc<Barrier>,
    carried: Arc<Mutex<Vec<Vec<u8>>>>,
}

impl PublishLayer for Meet {
    async fn on_publish<'a, N: PublishPipeline, P: Publisher>(
        &'a self,
        out: &'a mut Outgoing<'_>,
        next: PublishNext<'a, N, P>,
    ) -> Result<(), Box<dyn StdError + Send + Sync>> {
        self.both.wait().await;
        self.carried
            .lock()
            .expect("carried")
            .push(out.payload().to_vec());
        next.run(out).await
    }
}

#[tokio::test]
async fn two_frames_alive_on_one_thread_keep_their_own_bytes() {
    let (_server, registry) = registry(&JSON_SUBJECTS).await;
    let meet = Meet {
        both: Arc::new(Barrier::new(2)),
        carried: Arc::default(),
    };
    let app = RustStream::new(AppInfo::new("frame-pair", "0.1.0"))
        .publish_layer(meet.clone())
        .publish_layer(SchemaFrame::new(registry))
        .with_broker(KafkaBroker::new(["kafka:9092"]).default_group("svc"), |b| {
            b.include(ship_two).out(Shipments, KafkaPublish::default())
        });
    let tb = TestApp::start(app).await.expect("start");
    for _ in 0..3 {
        tb.broker::<KafkaBroker>()
            .message(&Order {
                id: 1,
                item: "first".to_owned(),
            })
            .to("paired")
            .publish()
            .await
            .expect("publish");
        tb.settle().await.expect("settle");
    }

    let mut carried = meet.carried.lock().expect("carried").clone();
    carried.sort();
    carried.dedup();
    let expected: Vec<Vec<u8>> = [
        br#"{"id":1,"item":"first"}"#.as_slice(),
        br#"{"id":2,"item":"second"}"#.as_slice(),
    ]
    .map(framed)
    .into();
    assert_eq!(carried, expected);
}

/// Publishes `size` letters, so a small delivery can make a publish of any size.
#[subscriber("sized")]
async fn ship_sized(order: &Order, Out(shipments): Out<impl Publisher, Shipments>) {
    let size = usize::try_from(order.id).expect("a size");
    let shipment = Shipment {
        id: 1,
        item: "x".repeat(size),
    };
    // A record over `message.max.bytes` is refused behind the layer, which has framed it by then.
    let _ = shipments.message(&shipment).publish().await;
}

/// What the layer spent on each message it framed, one delivery after another: `sized` publishes
/// a record of `size` letters under `shipments`, `orders` replies with a small one under
/// `confirmations`.
async fn publish_sizes(frame: SchemaFrame, deliveries: &[(&str, usize)]) -> Vec<usize> {
    let watch = Arc::new(Watch::default());
    let app = RustStream::new(AppInfo::new("frame-sizes", "0.1.0"))
        .publish_layer(After(Arc::clone(&watch)))
        .publish_layer(frame)
        .publish_layer(Before(Arc::clone(&watch)))
        .with_broker(KafkaBroker::new(["kafka:9092"]).default_group("svc"), |b| {
            b.include(confirm)
                .out_reply(KafkaPublish::default())
                .include(ship_sized)
                .out(Shipments, KafkaPublish::default())
        });
    let tb = TestApp::start(app).await.expect("start");
    for (topic, size) in deliveries {
        tb.broker::<KafkaBroker>()
            .message(&Order {
                id: i64::try_from(*size).expect("small"),
                item: "reply".to_owned(),
            })
            .to(*topic)
            .publish()
            .await
            .expect("publish");
        tb.settle().await.expect("settle");
    }
    let samples = std::mem::take(&mut *watch.samples.lock().expect("samples"));
    samples.iter().map(|sample| sample.spent).collect()
}

/// Deliveries that each publish a record of the given number of letters.
fn sized<const N: usize>(sizes: [usize; N]) -> [(&'static str, usize); N] {
    sizes.map(|size| ("sized", size))
}

/// The largest frame whose storage a thread keeps.
const KEPT: usize = 1024 * 1024;

/// The `item` that makes a JSON frame of `frame` bytes: the envelope and `{"id":1,"item":""}`.
const fn item_for(frame: usize) -> usize {
    frame - 5 - 18
}

#[tokio::test]
async fn a_frame_at_the_limit_is_kept() {
    let (_server, registry) = registry(&JSON_SUBJECTS).await;
    let limit = item_for(KEPT);
    let spent = publish_sizes(
        SchemaFrame::new(registry),
        &sized([10, 10, limit, limit, 10]),
    )
    .await;
    assert_eq!(spent.len(), 5);
    assert_eq!(spent[3..], [0, 0]);
}

#[tokio::test]
async fn a_frame_over_the_limit_takes_its_storage_with_it() {
    let (_server, registry) = registry(&JSON_SUBJECTS).await;
    let over = item_for(KEPT + 1);
    let spent = publish_sizes(SchemaFrame::new(registry), &sized([10, 10, over, 10, 10])).await;
    assert_eq!(spent.len(), 5);
    assert!(spent[3] > 0, "the large storage is still the thread's");
    assert_eq!(spent[4], 0);
}

/// The payload decides how much room is taken, however small the datum written into it is.
#[cfg(feature = "avro")]
#[tokio::test]
async fn a_small_datum_of_a_large_payload_leaves_no_large_storage() {
    let schema = r#"{"type":"record","name":"Order","fields":[{"name":"id","type":"long"}]}"#;
    let (_server, registry) = registry(&[("shipments-value", "AVRO", schema)]).await;
    // What a warm publish of a small payload spends on the transcoding.
    let warm = publish_sizes(SchemaFrame::new(registry.clone()), &sized([10, 10, 10])).await;
    let spent = publish_sizes(SchemaFrame::new(registry), &sized([10, 10, KEPT, 10, 10])).await;
    assert!(
        spent[3] > warm[2],
        "the large storage is still the thread's"
    );
    assert_eq!(spent[4], warm[2]);
}

/// A publish that fails leaves no large storage behind either.
#[cfg(feature = "protobuf")]
#[tokio::test]
async fn a_large_payload_that_fails_to_encode_leaves_no_large_storage() {
    let (_server, registry) = registry(&[
        ("shipments-value", "PROTOBUF", PROTO_SCHEMA),
        ("confirmations-value", "PROTOBUF", PROTO_SCHEMA),
    ])
    .await;
    // The pinned message is not in the schema, so every publish of `shipments` fails once the
    // room for its payload is taken.
    let frame = SchemaFrame::new(registry).message("shipments", "Missing");
    let deliveries = [
        ("orders", 0),
        ("orders", 0),
        ("sized", KEPT),
        ("orders", 0),
        ("orders", 0),
    ];
    let spent = publish_sizes(frame, &deliveries).await;
    assert_eq!(spent.len(), 4, "the publish of `sized` fails in the layer");
    assert!(
        spent[2] > spent[1],
        "the large storage is still the thread's"
    );
    assert_eq!(spent[3], spent[1]);
}
