#![doc = include_str!("README.md")]
#![forbid(unsafe_code)]

mod attention;
mod batch;
#[cfg(feature = "asyncapi")]
mod bindings;
mod broker;
mod convert;
mod distribution;
mod eos;
mod error;
#[cfg(feature = "testing")]
mod in_process;
mod message;
mod properties;
mod publisher;
mod pulse;
mod record;
mod redelivery;
mod seek;
mod startup;
mod subscriber;
mod subscription;
#[cfg(feature = "testing")]
mod testable;
mod tracker;

#[cfg(feature = "avro")]
pub mod avro;
pub mod context;
pub mod prelude;
#[cfg(feature = "protobuf")]
pub mod protobuf;
#[cfg(any(feature = "schema-registry", feature = "schema-check"))]
pub mod schema;
#[cfg(feature = "schema-registry")]
pub mod schema_registry;

pub use broker::{ClosedKafkaBroker, ConnectedKafkaBroker, KafkaBroker};
pub use distribution::RoundRobin;
pub use eos::{EosOptions, EosPipeline, EosPublishSteps, EosReplies, KafkaEosPublish};
pub use error::KafkaError;
pub use message::{KafkaMessage, PARTITION_KEY_HEADER};
#[cfg(feature = "protobuf")]
pub use protobuf::{KafkaFramedPublish, KafkaFramedPublisher, ProtobufFrame};
pub use publisher::{
    KafkaOptions, KafkaPartitionedPublish, KafkaPublish, KafkaPublishSteps, KafkaPublisher,
    KafkaTransactionalPublish, KafkaTransactionalPublisher, PartitionLanes,
    TransactionalPartitions,
};
pub use redelivery::ToSourceTopic;
#[cfg(feature = "schema-registry")]
pub use schema_registry::{
    HttpRegistryClient, MemorySchemaCache, MissingSubject, RegisteredSchema, RegistryClient,
    SchemaCache, SchemaCachePolicy, SchemaFrame, SchemaFramed, SchemaPrefetch, SchemaRegistry,
    SchemaType, SubjectStrategy,
};
pub use seek::{KafkaPosition, KafkaSeeker, RecordPosition};

pub use subscriber::KafkaSubscriber;
pub use subscription::{
    Assignment, Commit, KafkaPartitions, KafkaTopic, KafkaTopicPattern, KafkaTopics, LaneKey,
    StartOffset,
};
