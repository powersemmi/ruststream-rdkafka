//! The broker ladder: the unconnected handle, the connected form, and the terminal witness.

// Without the `testing` feature a transport enum has one variant, so a `match` on it has a single
// arm; the matches stay so the in-process arm has its place when the feature is on.
#![cfg_attr(
    not(feature = "testing"),
    allow(clippy::infallible_destructuring_match)
)]

use std::collections::HashMap;
use std::fmt;
use std::future::Future;
#[cfg(all(feature = "testing", not(feature = "schema-registry")))]
use std::future::ready;
use std::mem;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use futures::FutureExt as _;
use rdkafka::consumer::{Consumer as _, StreamConsumer};
use rdkafka::producer::{BaseProducer, FutureProducer, Producer as _};
use rdkafka::{ClientConfig, Offset, TopicPartitionList};
#[cfg(feature = "testing")]
use ruststream::testing::InProcess;
use ruststream::{
    AddressedCopies, Broker, ConnectedBroker, DescribeServer, ServerSpec, Str, Subscribe,
    SubscriptionSource,
};
use thiserror::Error;
use tokio::runtime::Handle;
use tokio::sync::{Mutex as AsyncMutex, Notify, oneshot};
use tokio::task::{self, JoinHandle};
use tracing::warn;

use crate::eos::letter::{Followed, Turns};
use crate::eos::{EosSource, PipelineLink};
use crate::error::KafkaError;
#[cfg(feature = "testing")]
use crate::in_process::{Cluster, MemberSpec, ProducerSettings};
use crate::properties::Properties;
use crate::publisher::{self, KafkaPublish, KafkaPublisher};
use crate::pulse::{Pulse, max_poll_interval};
#[cfg(feature = "schema-registry")]
use crate::schema_registry::{SchemaPrefetch, SchemaRegistry};
use crate::startup::{self, Opened, Reset, StartDeadlines, Startup, TopicWatch};
use crate::subscriber::{DeliveredTopic, KafkaSubscriber};
use crate::subscription::{
    Commit, GroupSettings, KafkaTopic, Reader, StartOffset, SubscriptionPlan, refuse_illegal_topics,
};
#[cfg(feature = "testing")]
use crate::testable::Routes;
use crate::tracker::{CommitTracker, TrackedConsumer, TrackingContext};

/// The live client state behind [`ConnectedKafkaBroker`]: the shared producer every publisher
/// clones from, the resolved configurations subscriptions and transactional producers derive
/// from, and the registry of exactly-once sources.
pub(crate) struct ConnState {
    /// What the connection speaks over.
    transport: Transport,
    producer_config: ClientConfig,
    base_config: ClientConfig,
    default_group: Option<String>,
    flush_timeout: Duration,
    /// The user's limit on the start of a subscription, `None` for the default.
    assignment_timeout: Option<Duration>,
    /// Subscriptions in `Commit::Transactional` mode, keyed by their pipeline id (the
    /// transactional id of the `EosPipeline` that commits their offsets).
    eos_sources: Mutex<HashMap<String, Vec<EosSource>>>,
    /// Where each pipeline id's subscriptions find their pipeline once it pairs.
    eos_pipelines: Mutex<HashMap<String, Arc<PipelineLink>>>,
    /// The transactional ids this connection has taken over from their earlier producers, each
    /// behind the lock its takeover runs under.
    taken_ids: Mutex<HashMap<String, Arc<AsyncMutex<bool>>>>,
    /// Flipped by `shutdown`. The ladder makes owner-side misuse a compile error, but handles
    /// that alias the connection (publishers paired earlier, clones of the connected form) are
    /// still reachable, so their liveness is the one part of the contract that stays dynamic.
    closed: AtomicBool,
    /// Woken once, when `closed` is set.
    closing: Notify,
    /// Set once a pipeline refused a record that names no source. Which subscription that record
    /// came from is unknown, so no pipeline of this connection commits without a publish again.
    refused_unsourced: AtomicBool,
    /// The dead letters their workers stopped waiting for while the client still had them.
    followed: Followed,
    /// What the letters to each dead-letter topic take turns by.
    turns: Turns,
    /// The last commits of subscriptions that were dropped, awaited by `shutdown`.
    farewells: Mutex<Vec<Farewell>>,
    /// The runtime `connect` ran on. Every task the broker starts runs here, such as an
    /// exactly-once pipeline's commit window, whichever thread's publish opens it.
    runtime: Handle,
    #[cfg(feature = "schema-registry")]
    schema_registry: Option<SchemaRegistry>,
    #[cfg(feature = "schema-registry")]
    schema_prefetch: Option<SchemaPrefetch>,
    /// What every subscription of this connection reads, which is how the test harness answers
    /// where a publish is delivered.
    #[cfg(feature = "testing")]
    pub(crate) routes: Routes,
}

/// The error of a librdkafka operation reached on a connection to the in-process cluster, which
/// every such operation routes around.
#[cfg(feature = "testing")]
fn in_process_has_no_client() -> KafkaError {
    KafkaError::InvalidOptions(
        "the in-process connection has no librdkafka client; this operation belongs to a \
         connection made with `connect`"
            .to_owned(),
    )
}

/// What a connection speaks over: the cluster through librdkafka, or, under the `testing`
/// feature, the in-process cluster the test harness connected instead.
///
/// Without the feature there is one variant, so the type is the producer cell itself and every
/// `match` on it is irrefutable: a production build carries no second transport and no branch to
/// it.
pub(crate) enum Transport {
    /// The shared producer, opened by the first publish. A service that only consumes leaves it
    /// empty and runs no producer client at all.
    Kafka(OnceLock<FutureProducer>),
    #[cfg(feature = "testing")]
    InProcess(Arc<Cluster>),
}

// The zero-cost promise of the in-process mode, held by the compiler: a build without it gives
// the transport exactly the size of the producer cell it wraps.
#[cfg(not(feature = "testing"))]
const _: () = assert!(size_of::<Transport>() == size_of::<OnceLock<FutureProducer>>());

impl ConnState {
    /// The runtime the broker connected on.
    pub(crate) const fn runtime(&self) -> &Handle {
        &self.runtime
    }

    /// The shared producer, opening it on the first ask.
    ///
    /// # Errors
    ///
    /// Returns [`KafkaError::Publish`] when librdkafka refuses to open the producer. The
    /// configuration itself was accepted at connect, so what is left here is a resource the
    /// client could not take.
    pub(crate) fn producer(&self) -> Result<&FutureProducer, KafkaError> {
        let cell = match &self.transport {
            Transport::Kafka(cell) => cell,
            #[cfg(feature = "testing")]
            Transport::InProcess(_) => return Err(in_process_has_no_client()),
        };
        if let Some(producer) = cell.get() {
            return Ok(producer);
        }
        let opened: FutureProducer = self
            .producer_config
            .create()
            .map_err(|err| KafkaError::Publish(Box::new(err)))?;
        // A concurrent first publish may have won the cell; its producer is the one everything
        // uses from here, and the loser's is dropped unused.
        let _ = cell.set(opened);
        Ok(cell.get().expect("the cell holds a producer"))
    }

    /// The in-process cluster this connection speaks to, when the harness connected it.
    #[cfg(feature = "testing")]
    pub(crate) fn in_process(&self) -> Option<&Arc<Cluster>> {
        match &self.transport {
            Transport::Kafka(_) => None,
            Transport::InProcess(cluster) => Some(cluster),
        }
    }

    pub(crate) fn producer_config(&self) -> &ClientConfig {
        &self.producer_config
    }

    /// Resolves once the broker has shut down.
    pub(crate) async fn closed(&self) {
        // Created ahead of the check, so a shutdown landing in between still wakes it.
        let closing = self.closing.notified();
        if !self.closed.load(Ordering::Acquire) {
            closing.await;
        }
    }

    pub(crate) fn refuse_unsourced(&self) {
        self.refused_unsourced.store(true, Ordering::SeqCst);
    }

    pub(crate) fn refused_unsourced(&self) -> bool {
        self.refused_unsourced.load(Ordering::SeqCst)
    }

    pub(crate) const fn followed(&self) -> &Followed {
        &self.followed
    }

    pub(crate) const fn turns(&self) -> &Turns {
        &self.turns
    }

    pub(crate) fn add_farewell(&self, added: Farewell) {
        let mut farewells = self.farewells.lock().expect("farewells mutex poisoned");
        farewells.retain_mut(|farewell| {
            if !farewell.task.is_finished() {
                return true;
            }
            match (&mut farewell.task).now_or_never() {
                Some(Err(err)) => farewell.say_unconfirmed(&err),
                Some(Ok(())) => {}
                None => return true,
            }
            false
        });
        farewells.push(added);
    }

    /// Errors once the connection this handle aliases has been shut down, naming the topic the
    /// operation could not reach.
    pub(crate) fn ensure_open(&self, topic: &str) -> Result<(), KafkaError> {
        if self.closed.load(Ordering::Acquire) {
            return Err(KafkaError::Closed {
                topic: topic.to_owned(),
            });
        }
        Ok(())
    }

    /// The link between `pipeline` and its subscriptions, whichever side asks first.
    pub(crate) fn pipeline_link(&self, pipeline: &str) -> Arc<PipelineLink> {
        let mut links = self
            .eos_pipelines
            .lock()
            .expect("eos pipeline registry mutex poisoned");
        Arc::clone(links.entry(pipeline.to_owned()).or_default())
    }

    /// How long the start of a subscription may take.
    fn assignment_timeout(&self) -> Duration {
        self.assignment_timeout
            .unwrap_or(DEFAULT_ASSIGNMENT_TIMEOUT)
    }

    /// The deadlines of a subscription in `commit` mode that starts now.
    fn start_deadlines(&self, commit: &Commit) -> Result<StartDeadlines, KafkaError> {
        let started = Instant::now();
        let offsets =
            unanswered_offsets_limit(self.assignment_timeout, commit, &self.producer_config)?;
        Ok(StartDeadlines {
            any: started + self.assignment_timeout(),
            unanswered_offsets: started + offsets,
        })
    }

    /// Whether this connection has taken the transactional `id` over. The lock is held while a
    /// producer of the id is initialized, so a second takeover never fences the first one's
    /// producer.
    pub(crate) fn taken_id(&self, id: &str) -> Arc<AsyncMutex<bool>> {
        let mut ids = self.taken_ids.lock().expect("taken ids mutex poisoned");
        Arc::clone(ids.entry(id.to_owned()).or_default())
    }

    fn register_eos(&self, pipeline: &str, tracker: &CommitTracker, source: EosSource) {
        let mut sources = self
            .eos_sources
            .lock()
            .expect("eos source registry mutex poisoned");
        sources
            .entry(pipeline.to_owned())
            .or_default()
            .push(source.clone());
        drop(sources);
        // Once the registry has it, so a window opening right now finds it in one of the two.
        tracker
            .pipeline
            .get_or_init(|| self.pipeline_link(pipeline))
            .adopt(source);
    }

    /// The subscription `subscription` and the pipeline id it commits by, for a delivery of it
    /// that another pipeline refuses.
    pub(crate) fn eos_owner(&self, subscription: u64) -> Option<(String, EosSource)> {
        self.eos_sources
            .lock()
            .expect("eos source registry mutex poisoned")
            .iter()
            .find_map(|(pipeline, sources)| {
                let source = sources.iter().find(|source| source.reads(subscription))?;
                Some((pipeline.clone(), source.clone()))
            })
    }

    /// The tracker of the subscription `subscription`, for a publish on behalf of a delivery of
    /// it.
    pub(crate) fn eos_tracker(&self, subscription: u64) -> Option<Arc<CommitTracker>> {
        self.eos_sources
            .lock()
            .expect("eos source registry mutex poisoned")
            .values()
            .flatten()
            .find(|source| source.reads(subscription))?
            .subscription()
            .map(|(tracker, _origin)| tracker)
    }

    pub(crate) fn eos_sources(&self, pipeline: &str) -> Vec<EosSource> {
        let mut sources = self
            .eos_sources
            .lock()
            .expect("eos source registry mutex poisoned");
        // Prune entries whose subscriber is gone, so the registry does not grow with
        // re-subscriptions.
        sources
            .get_mut(pipeline)
            .map_or_else(Vec::new, |registered| {
                registered.retain(EosSource::alive);
                registered.clone()
            })
    }
}

impl fmt::Debug for ConnState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ConnState")
            .field("closed", &self.closed.load(Ordering::Relaxed))
            .finish_non_exhaustive()
    }
}

/// How long `shutdown` waits for the last commits of the closed subscriptions.
const FAREWELL_LIMIT: Duration = Duration::from_secs(2);

/// Why a subscription did not start: the transaction its pipeline left behind stays open.
#[derive(Debug, Error)]
#[error(
    "subscription {subscription:?} could not end the transaction its pipeline {pipeline:?} left \
     behind: {source}"
)]
struct TakeoverFailed {
    subscription: String,
    pipeline: String,
    source: KafkaError,
}

/// The last commit of a subscription that was dropped, and what names it in the log.
pub(crate) struct Farewell {
    pub(crate) pipeline: String,
    pub(crate) topic: String,
    pub(crate) task: JoinHandle<()>,
}

impl Farewell {
    fn say_unconfirmed(&self, reason: &dyn fmt::Display) {
        say_unconfirmed(&self.pipeline, &self.topic, reason);
    }
}

/// Says that nothing saw the last commit of a closed subscription through.
pub(crate) fn say_unconfirmed(pipeline: &str, topic: &str, reason: &dyn fmt::Display) {
    warn!(
        target: "ruststream_rdkafka",
        pipeline = %pipeline,
        topic = %topic,
        reason = %reason,
        "the last offsets of a closing subscription are not known to be committed; if they are \
         not, its records are read again after a restart",
    );
}

const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(30);
const DEFAULT_FLUSH_TIMEOUT: Duration = Duration::from_secs(30);
/// Covers a group that has to wait out a member that left without saying so: its session
/// (librdkafka's `session.timeout.ms`, 45 seconds by default) expires before the group
/// rebalances, and a new group waits the coordinator's initial rebalance delay (three seconds
/// by default) before its first one.
const DEFAULT_ASSIGNMENT_TIMEOUT: Duration = Duration::from_mins(1);
/// What the cluster is given past a transaction's time to end it, the stock interval of its
/// cleanup (10 seconds) included.
const ENDS_PAST_ITS_TIME: Duration = Duration::from_secs(15);

/// The default limit on waiting for offsets an open transaction may hold: a pipeline's earlier
/// producer under an id this process does not know leaves one until `transaction_time` has passed.
fn unanswered_offsets_limit(
    set: Option<Duration>,
    commit: &Commit,
    producer_config: &ClientConfig,
) -> Result<Duration, KafkaError> {
    Ok(match (set, commit) {
        (Some(timeout), _) => timeout,
        (None, Commit::Transactional(_)) => DEFAULT_ASSIGNMENT_TIMEOUT
            .max(publisher::transaction_time(producer_config)?.saturating_add(ENDS_PAST_ITS_TIME)),
        (None, _) => DEFAULT_ASSIGNMENT_TIMEOUT,
    })
}

/// An Apache Kafka broker backed by [`rdkafka`](https://docs.rs/rdkafka) / librdkafka.
///
/// This is the unconnected form: [`new`](Self::new) is synchronous and does no I/O, so a service
/// composes with the synchronous `#[ruststream::app]` builder. All network work happens in
/// [`Broker::connect`], which consumes this handle and yields the
/// [`ConnectedKafkaBroker`] witness - subscriptions and publishers exist only from there.
///
/// Configuration philosophy: options not set here mean the librdkafka defaults - this crate does
/// not impose its own. Anything not surfaced as a typed option is reachable through the raw
/// [`config`](Self::config) / [`producer_config`](Self::producer_config) /
/// [`KafkaTopic::config`](crate::KafkaTopic::config) passthroughs.
///
/// # Examples
///
/// ```
/// use ruststream_rdkafka::prelude::*;
/// # #[derive(serde::Deserialize)]
/// # struct Order { id: u64 }
///
/// #[subscriber("orders")]
/// async fn place(order: &Order) -> HandlerOutcome {
///     tracing::info!(order.id, "accepted");
///     HandlerOutcome::ack()
/// }
///
/// fn app() -> RustStream {
///     let broker = KafkaBroker::new(["localhost:9092"])
///         .default_group("orders-svc")
///         .config("client.id", "orders-svc");
///     RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(broker, |b| {
///         b.include(place)
///     })
/// }
/// # let _ = app;
/// ```
///
/// A test runs the app `main` runs. With the `testing` feature, `TestApp::start` connects this
/// broker to an in-process Kafka cluster, and the test addresses it by its production type:
///
/// ```
/// # #[cfg(all(feature = "json", feature = "testing"))]
/// # mod demo {
/// use std::error::Error;
///
/// use ruststream::testing::TestApp;
/// use ruststream_rdkafka::prelude::*;
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Debug, Serialize, Deserialize, PartialEq, Outgoing)]
/// #[outgoing(name = "payments")]
/// pub struct Payment {
///     pub amount: u64,
/// }
///
/// #[subscriber(KafkaTopic::new("payments").commit(Commit::Tracked))]
/// async fn accept(payment: &Payment) -> HandlerOutcome {
///     if payment.amount == 0 {
///         return HandlerOutcome::drop();
///     }
///     HandlerOutcome::ack()
/// }
///
/// /// The app `main` runs.
/// pub fn app() -> RustStream {
///     RustStream::new(AppInfo::new("payments", "0.1.0")).with_broker(
///         KafkaBroker::new(["kafka:9092"]).default_group("payments-svc"),
///         |b| {
///             b.include(accept)
///         },
///     )
/// }
///
/// pub async fn zero_amounts_are_dropped() -> Result<(), Box<dyn Error>> {
///     let tb = TestApp::start(app()).await?;
///
///     // The publish returns once the handler it woke has settled.
///     tb.broker::<KafkaBroker>()
///         .message(&Payment { amount: 0 })
///         .publish()
///         .await?;
///
///     tb.broker::<KafkaBroker>()
///         .subscriber("payments")
///         .assert_called(1)
///         .with(&Payment { amount: 0 })
///         .settled(HandlerOutcome::drop());
///
///     tb.shutdown().await?;
///     Ok(())
/// }
/// # }
/// # #[cfg(all(feature = "json", feature = "testing"))]
/// # #[tokio::main(flavor = "multi_thread", worker_threads = 2)]
/// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
/// #     demo::zero_amounts_are_dropped().await
/// # }
/// # #[cfg(not(all(feature = "json", feature = "testing")))]
/// # fn main() {}
/// ```
#[derive(Debug, Clone)]
pub struct KafkaBroker {
    servers: Vec<String>,
    default_group: Option<String>,
    client_config: Properties,
    producer_config: Properties,
    connect_timeout: Duration,
    flush_timeout: Duration,
    assignment_timeout: Option<Duration>,
    #[cfg(feature = "schema-registry")]
    schema_registry: Option<SchemaRegistry>,
    #[cfg(feature = "schema-registry")]
    schema_prefetch: Option<SchemaPrefetch>,
}

impl KafkaBroker {
    /// Records the bootstrap servers; no I/O happens until [`Broker::connect`].
    ///
    /// Each entry is a `host` or `host:port` seed the client bootstraps from.
    #[must_use]
    pub fn new<I, S>(servers: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        Self {
            servers: servers.into_iter().map(Into::into).collect(),
            default_group: None,
            client_config: Properties::default(),
            producer_config: Properties::default(),
            connect_timeout: DEFAULT_CONNECT_TIMEOUT,
            flush_timeout: DEFAULT_FLUSH_TIMEOUT,
            assignment_timeout: None,
            #[cfg(feature = "schema-registry")]
            schema_registry: None,
            #[cfg(feature = "schema-registry")]
            schema_prefetch: None,
        }
    }

    /// The consumer group used by subscriptions that do not set one themselves
    /// ([`KafkaTopic::group`](crate::KafkaTopic::group) overrides it per subscription).
    ///
    /// Joining a group is what the bare-string `#[subscriber("orders")]` form does, so it needs
    /// this; a subscription that ends up with no group at all is a startup error. A subscription
    /// that names its partitions with [`KafkaPartitions`](crate::KafkaPartitions) joins no group
    /// and needs none.
    #[must_use]
    pub fn default_group(mut self, group: impl Into<String>) -> Self {
        self.default_group = Some(group.into());
        self
    }

    /// Raw librdkafka property passthrough applied to every client this broker creates
    /// (consumers and the producer). Keys that only apply to one side are ignored by the other,
    /// exactly as librdkafka does. The broker's `Debug` output names every key and hides the
    /// values librdkafka marks sensitive (`sasl.password`, `ssl.key.pem` and the like).
    #[must_use]
    pub fn config(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.client_config.set(key.into(), value.into());
        self
    }

    /// Raw librdkafka property passthrough applied to the producer only, on top of
    /// [`config`](Self::config) (for example `acks` or `message.timeout.ms`).
    #[must_use]
    pub fn producer_config(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.producer_config.set(key.into(), value.into());
        self
    }

    /// How long [`Broker::connect`] waits for the cluster-reachability probe (a metadata fetch)
    /// before failing startup. Defaults to 30 seconds. This is this crate's own fail-fast
    /// window, not a librdkafka property.
    #[must_use]
    pub fn connect_timeout(mut self, timeout: Duration) -> Self {
        self.connect_timeout = timeout;
        self
    }

    /// How long [`ConnectedBroker::shutdown`] waits for in-flight publishes to flush before
    /// reporting failure. Defaults to 30 seconds.
    #[must_use]
    pub fn flush_timeout(mut self, timeout: Duration) -> Self {
        self.flush_timeout = timeout;
        self
    }

    /// How long subscribing through a consumer group waits for the group to assign this member
    /// its partitions before failing startup. Defaults to 60 seconds.
    ///
    /// A group subscription is open once the group has assigned its partitions and the offset
    /// each one starts from is known, so everything published after `subscribe` returns reaches
    /// it. The group has to agree on the assignment first: a new group waits the coordinator's
    /// initial rebalance delay (`group.initial.rebalance.delay.ms`, three seconds by default),
    /// and a group holding a member that left without saying so waits until that member's
    /// session expires (`session.timeout.ms`, 45 seconds by default). The default covers both.
    /// A subscription that names its partitions with [`KafkaPartitions`](crate::KafkaPartitions)
    /// joins no group and does not wait for one.
    ///
    /// While a partition's leader moves (a fresh topic electing its leaders, a broker restarting
    /// or handing its partitions over), the cluster refuses to say where the partition starts.
    /// Opening a subscription, of either kind, repeats that read until the leader answers, within
    /// this same bound.
    ///
    /// The group's committed offsets stay unread while an open transaction holds some of them.
    /// A [`Commit::Transactional`] subscription of a broker with no timeout set here therefore
    /// waits for them for the transaction's time and 15 seconds more, when that is longer than
    /// the default: the time is the `transaction.timeout.ms` of the broker's producer
    /// configuration, a minute unless set. A timeout set here is kept as it is, so a short one
    /// fails early, and a later start reads the offsets once the cluster has ended the
    /// transaction. A transaction given a longer time than the broker's by
    /// [`transaction_timeout`](crate::KafkaEosPublish::transaction_timeout), or a cluster that
    /// looks for transactions past their time less often than every 10 seconds, needs a timeout
    /// set here.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::time::Duration;
    ///
    /// use ruststream_rdkafka::prelude::*;
    /// # #[derive(serde::Deserialize)]
    /// # struct Order { id: u64 }
    ///
    /// #[subscriber("orders")]
    /// async fn place(order: &Order) -> HandlerOutcome {
    ///     tracing::info!(order.id, "accepted");
    ///     HandlerOutcome::ack()
    /// }
    ///
    /// fn app() -> RustStream {
    ///     // Members of this group run with a short session, so a departed one is gone sooner
    ///     // and startup waits less for the group to assign its partitions.
    ///     let broker = KafkaBroker::new(["localhost:9092"])
    ///         .default_group("orders-svc")
    ///         .config("session.timeout.ms", "10000")
    ///         .assignment_timeout(Duration::from_secs(20));
    ///     RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(broker, |b| {
    ///         b.include(place)
    ///     })
    /// }
    /// # let _ = app;
    /// ```
    #[must_use]
    pub fn assignment_timeout(mut self, timeout: Duration) -> Self {
        self.assignment_timeout = Some(timeout);
        self
    }

    /// Attaches a [`SchemaRegistry`](SchemaRegistry) client to the
    /// consume edge: every subscription transcodes Confluent-framed deliveries to plain JSON
    /// on its (async) delivery path, before they reach the synchronous codec - so handlers
    /// stay ordinary serde types on the default `json` codec, streams and batches alike.
    /// Non-framed payloads pass through untouched. The client is shared; clones see one
    /// cache. The publish-side counterpart is the
    /// [`SchemaFrame`](crate::schema_registry::SchemaFrame) publish middleware, added
    /// app-wide with `RustStream::publish_layer`.
    #[cfg(feature = "schema-registry")]
    #[must_use]
    pub fn schema_registry(mut self, registry: SchemaRegistry) -> Self {
        self.schema_registry = Some(registry);
        self
    }

    /// Attaches a [`SchemaPrefetch`](SchemaPrefetch), the async half of
    /// a registry-backed codec: [`connect`](ruststream::Broker::connect) resolves the subjects
    /// its codecs publish under, and every subscription resolves the writer schema an arriving
    /// envelope names - both before the synchronous codec runs, which is the only way a sync
    /// `encode` / `decode` can reach an async registry without blocking a runtime worker.
    ///
    /// Deliveries are not touched: this attachment fills a cache and nothing else. It is
    /// therefore the opposite of [`schema_registry`](Self::schema_registry), which rewrites
    /// framed deliveries into JSON for the transcoding compatibility path. The two are
    /// alternatives, not layers: with both attached the transcode would hand a JSON document to
    /// a codec expecting the wire format, so the prefetch runs first and still sees the
    /// envelope, but the pairing is a configuration mistake either way.
    #[cfg(feature = "schema-registry")]
    #[must_use]
    pub fn schema_prefetch(mut self, prefetch: SchemaPrefetch) -> Self {
        self.schema_prefetch = Some(prefetch);
        self
    }

    fn base_config(&self) -> ClientConfig {
        let mut config = ClientConfig::new();
        config.set("bootstrap.servers", self.servers.join(","));
        for (key, value) in &self.client_config {
            config.set(key, value);
        }
        config
    }
}

impl Broker for KafkaBroker {
    type Error = KafkaError;
    type Connected = ConnectedKafkaBroker;

    /// Creates the shared producer and probes the cluster with a metadata fetch, so an
    /// unreachable or misconfigured cluster fails startup instead of the first publish.
    ///
    /// # Errors
    ///
    /// Returns [`KafkaError::InvalidOptions`] when no bootstrap server was given and
    /// [`KafkaError::Connect`] when the client cannot be created or the probe fails within
    /// [`connect_timeout`](Self::connect_timeout).
    async fn connect(self) -> Result<Self::Connected, Self::Error> {
        if self.servers.is_empty() {
            return Err(KafkaError::InvalidOptions(
                "at least one bootstrap server is required".to_owned(),
            ));
        }
        let base_config = self.base_config();
        let mut producer_config = base_config.clone();
        for (key, value) in &self.producer_config {
            producer_config.set(key, value);
        }
        // The probe is a client of its own, built from the producer's configuration and dropped
        // with this call: it answers whether the cluster is reachable and, on the way, whether
        // librdkafka accepts the publish settings, so a refused property still fails here rather
        // than at some publish later in the service's life. What a consume-only service must not
        // do is keep a producer open for the life of the connection; that one is opened by the
        // first publish.
        let probe: BaseProducer = producer_config.create().map_err(KafkaError::connect)?;

        // fetch_metadata blocks, so it runs on the blocking pool.
        let timeout = self.connect_timeout;
        task::spawn_blocking(move || {
            let reached = probe.client().fetch_metadata(None, timeout);
            drop(probe);
            reached
        })
        .await
        .map_err(|err| KafkaError::Connect(Box::new(err)))?
        .map_err(KafkaError::connect)?;

        // Every subject a registry codec publishes under, resolved here rather than on the first
        // publish: the codec's own encode is synchronous, and a subject that does not exist
        // should stop the app coming up rather than surface as one failed message later.
        #[cfg(feature = "schema-registry")]
        if let Some(prefetch) = &self.schema_prefetch {
            prefetch.warm_subjects().await?;
        }

        let state = Arc::new(ConnState {
            transport: Transport::Kafka(OnceLock::new()),
            producer_config,
            base_config,
            default_group: self.default_group,
            flush_timeout: self.flush_timeout,
            assignment_timeout: self.assignment_timeout,
            eos_sources: Mutex::new(HashMap::new()),
            eos_pipelines: Mutex::new(HashMap::new()),
            taken_ids: Mutex::new(HashMap::new()),
            closed: AtomicBool::new(false),
            closing: Notify::new(),
            refused_unsourced: AtomicBool::new(false),
            followed: Followed::new(Handle::current()),
            turns: Turns::default(),
            farewells: Mutex::new(Vec::new()),
            runtime: Handle::current(),
            #[cfg(feature = "schema-registry")]
            schema_registry: self.schema_registry,
            #[cfg(feature = "schema-registry")]
            schema_prefetch: self.schema_prefetch,
            #[cfg(feature = "testing")]
            routes: Routes::default(),
        });
        Ok(ConnectedKafkaBroker { state })
    }
}

/// The in-process mode: the connected form a test runs the production app against, speaking to
/// an in-process cluster instead of librdkafka and carrying every setting of this broker.
///
/// It refuses what [`connect`](Broker::connect) refuses before it reaches the network: no
/// bootstrap server, a producer configuration librdkafka refuses to create a client from, and a
/// registry subject a schema prefetch cannot resolve.
#[cfg(feature = "testing")]
impl InProcess for KafkaBroker {
    fn connect_in_process(self) -> impl Future<Output = Result<Self::Connected, Self::Error>> {
        // The schema prefetch is the one step that awaits, and it exists only with the
        // `schema-registry` feature; without it the transition resolves at once.
        #[cfg(feature = "schema-registry")]
        let prefetch = self.schema_prefetch.clone();
        let connected = self.into_in_process();
        #[cfg(feature = "schema-registry")]
        return async move {
            if let Some(prefetch) = &prefetch {
                prefetch.warm_subjects().await?;
            }
            connected
        };
        #[cfg(not(feature = "schema-registry"))]
        ready(connected)
    }
}

#[cfg(feature = "testing")]
impl KafkaBroker {
    /// The connected form over a fresh in-process cluster, refusing what `connect` refuses
    /// before it reaches the network.
    fn into_in_process(self) -> Result<ConnectedKafkaBroker, KafkaError> {
        if self.servers.is_empty() {
            return Err(KafkaError::InvalidOptions(
                "at least one bootstrap server is required".to_owned(),
            ));
        }
        let base_config = self.base_config();
        let mut producer_config = base_config.clone();
        for (key, value) in &self.producer_config {
            producer_config.set(key, value);
        }
        let settings = ProducerSettings::read(&producer_config).map_err(KafkaError::connect)?;
        let state = Arc::new(ConnState {
            transport: Transport::InProcess(Cluster::new(settings)),
            producer_config,
            base_config,
            default_group: self.default_group,
            flush_timeout: self.flush_timeout,
            assignment_timeout: self.assignment_timeout,
            eos_sources: Mutex::new(HashMap::new()),
            eos_pipelines: Mutex::new(HashMap::new()),
            taken_ids: Mutex::new(HashMap::new()),
            closed: AtomicBool::new(false),
            closing: Notify::new(),
            refused_unsourced: AtomicBool::new(false),
            followed: Followed::new(Handle::current()),
            turns: Turns::default(),
            farewells: Mutex::new(Vec::new()),
            // Taken when the transition is called, which is on the runtime that awaits it.
            runtime: Handle::current(),
            #[cfg(feature = "schema-registry")]
            schema_registry: self.schema_registry,
            #[cfg(feature = "schema-registry")]
            schema_prefetch: self.schema_prefetch,
            routes: Routes::default(),
        });
        Ok(ConnectedKafkaBroker { state })
    }
}

#[cfg(feature = "testing")]
ruststream::register_testable_broker!(KafkaBroker);

impl DescribeServer for KafkaBroker {
    /// The bootstrap coordinate clients connect to, one `host:port` per configured address.
    ///
    /// Each address goes through [`ServerSpec::host_from_url`], so a `PLAINTEXT://` or
    /// `SASL_SSL://` prefix, and any userinfo an address carries, stay out of the generated
    /// document: it is published, and a credential that reaches it has left the service.
    fn describe_server(&self) -> ServerSpec {
        let hosts: Vec<String> = self
            .servers
            .iter()
            .map(|server| ServerSpec::host_from_url(server))
            .collect();
        let spec = ServerSpec::new(hosts.join(","), "kafka");
        // `protocol_version` stays unset: the Kafka protocol negotiates its version per API key
        // between the client and the cluster, so no one number describes what clients speak here.
        #[cfg(feature = "asyncapi")]
        let spec = spec.bindings(crate::bindings::server(self.registry_url()));
        spec
    }
}

#[cfg(feature = "asyncapi")]
impl KafkaBroker {
    /// The schema registry's coordinate, for the server binding. `None` without a registry, and
    /// without the feature that speaks to one.
    fn registry_url(&self) -> Option<&str> {
        #[cfg(feature = "schema-registry")]
        {
            self.schema_registry
                .as_ref()
                .and_then(SchemaRegistry::base_url)
        }
        #[cfg(not(feature = "schema-registry"))]
        {
            None
        }
    }
}

/// The connected form of [`KafkaBroker`]: the typed witness that [`Broker::connect`] succeeded.
///
/// Everything connection-bound hangs off this handle - subscriptions
/// ([`KafkaTopic`](crate::KafkaTopic), the [`Subscribe`] capability) and live publishers (paired
/// from a [`KafkaPublish`] policy).
///
/// [`ConnectedBroker::shutdown`] consumes the handle, so publishing or subscribing afterwards is
/// a compile error for its owner; handles that alias the connection (publishers paired earlier,
/// subscribers still open) report [`KafkaError::Closed`] instead of succeeding against a dead
/// connection.
///
/// # Examples
///
/// A backfill tool that runs outside the runtime: connect, publish, shut down, and report what
/// the producer could not flush.
///
/// ```no_run
/// use std::error::Error;
///
/// use ruststream::{Broker, ConnectedBroker};
/// use ruststream_rdkafka::prelude::*;
/// use serde::Serialize;
///
/// #[derive(Serialize, Outgoing)]
/// #[outgoing(name = "orders")]
/// struct Order {
///     id: u64,
/// }
///
/// async fn backfill(ids: &[u64]) -> Result<(), Box<dyn Error + Send + Sync>> {
///     let connected = KafkaBroker::new(["localhost:9092"]).connect().await?;
///     let publisher = connected.publisher(Publish::default());
///     for &id in ids {
///         publisher.message(&Order { id }).publish().await?;
///     }
///     let closed = connected.shutdown().await?;
///     if closed.unflushed_records() > 0 {
///         tracing::warn!(unflushed = closed.unflushed_records(), "records were not flushed");
///     }
///     Ok(())
/// }
/// # let _ = backfill;
/// ```
#[derive(Debug)]
pub struct ConnectedKafkaBroker {
    state: Arc<ConnState>,
}

impl ConnectedKafkaBroker {
    /// A live publisher on the shared producer, configured by `policy`.
    ///
    /// The declaration-side counterpart of `policy.pair(&connected)`; use the policy form at
    /// include sites and `after_startup` hooks, this one when you already hold the connected
    /// broker.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use std::error::Error;
    /// use std::time::Duration;
    ///
    /// use ruststream::Broker;
    /// use ruststream_rdkafka::prelude::*;
    /// use serde::Serialize;
    ///
    /// #[derive(Serialize, Outgoing)]
    /// #[outgoing(name = "prices")]
    /// struct Price {
    ///     sku: String,
    ///     cents: u64,
    /// }
    ///
    /// async fn publish_prices(prices: &[Price]) -> Result<(), Box<dyn Error + Send + Sync>> {
    ///     let connected = KafkaBroker::new(["localhost:9092"]).connect().await?;
    ///     let policy = Publish::default().queue_timeout(Duration::from_secs(5));
    ///     let publisher = connected.publisher(policy);
    ///     for price in prices {
    ///         publisher.message(price).publish().await?;
    ///     }
    ///     Ok(())
    /// }
    /// # let _ = publish_prices;
    /// ```
    #[must_use]
    pub fn publisher(&self, policy: KafkaPublish) -> KafkaPublisher {
        KafkaPublisher::new(Arc::clone(&self.state), policy.queue_timeout_setting())
    }

    pub(crate) fn state(&self) -> &Arc<ConnState> {
        &self.state
    }

    /// Checks the topics a subscription opted into schema checking against the registry this
    /// broker carries; see [`crate::schema::check_topic`]. Runs while the subscription opens,
    /// once per topic.
    #[cfg(feature = "schema-registry")]
    pub(crate) async fn check_schemas<'topic>(
        &self,
        subscription: &str,
        topics: impl IntoIterator<Item = (&'topic str, &'topic crate::schema::Schema)>,
    ) -> Result<(), KafkaError> {
        self.state.ensure_open(subscription)?;
        let mut topics = topics.into_iter().peekable();
        let Some((first, _)) = topics.peek() else {
            return Ok(());
        };
        let registry = self.check_registry(&format!("topic `{first}`"))?;
        for (topic, schema) in topics {
            crate::schema::check_topic(registry, topic, schema).await?;
        }
        Ok(())
    }

    /// The registry a schema check reads: the prefetch's, or the transcode's when only that one
    /// is attached. `opted` names what opted in, for the error a broker without one returns.
    #[cfg(feature = "schema-registry")]
    pub(crate) fn check_registry(&self, opted: &str) -> Result<&SchemaRegistry, KafkaError> {
        self.state
            .schema_prefetch
            .as_ref()
            .map(SchemaPrefetch::registry)
            .or(self.state.schema_registry.as_ref())
            .ok_or_else(|| {
                KafkaError::InvalidOptions(format!(
                    "{opted} opts into schema checking with `.schema(..)`, and the broker carries \
                     no schema registry to check it against; attach one with \
                     `KafkaBroker::schema_prefetch`"
                ))
            })
    }

    /// The topics the cluster holds now, which a pattern subscription's schema sets are checked
    /// against when it opens. Asked once, off the delivery path.
    #[cfg(feature = "schema-registry")]
    pub(crate) async fn known_topics(
        &self,
        subscriber: &KafkaSubscriber,
    ) -> Result<Vec<String>, KafkaError> {
        #[cfg(feature = "testing")]
        if let Some(cluster) = self.state.in_process() {
            return Ok(cluster.topic_names());
        }
        let cart = subscriber.cart();
        let bound = self.state.assignment_timeout();
        task::spawn_blocking(move || {
            cart.consumer.fetch_metadata(None, bound).map(|metadata| {
                metadata
                    .topics()
                    .iter()
                    .map(|topic| topic.name().to_owned())
                    .collect()
            })
        })
        .await
        .map_err(|err| KafkaError::Subscribe(Box::new(err)))?
        .map_err(KafkaError::subscribe)
    }

    /// Opens a subscription for `def`, whichever of this crate's descriptors it is.
    ///
    /// # Errors
    ///
    /// Returns [`KafkaError::Closed`] once the connection this handle aliases has been shut
    /// down, [`KafkaError::InvalidOptions`] when neither the descriptor nor the broker names a
    /// consumer group (or the descriptor's own options do not hold together), and
    /// [`KafkaError::Subscribe`] when a topic name is not one Kafka accepts, the consumer cannot
    /// be created, the subscription is rejected, or the group refuses this member or does not
    /// assign it its partitions within [`KafkaBroker::assignment_timeout`].
    ///
    /// # Examples
    ///
    /// An audit tool that tails a topic outside the runtime, acknowledging each record once it
    /// is written down:
    ///
    /// ```no_run
    /// use std::error::Error;
    /// use std::pin::pin;
    ///
    /// use futures::StreamExt;
    /// use ruststream::{Broker, IncomingMessage, Settle, Subscriber};
    /// use ruststream_rdkafka::{KafkaBroker, KafkaTopic};
    ///
    /// async fn tail() -> Result<(), Box<dyn Error + Send + Sync>> {
    ///     let connected = KafkaBroker::new(["localhost:9092"]).connect().await?;
    ///     let mut orders = connected
    ///         .subscribe_with(KafkaTopic::new("orders").group("orders-audit"))
    ///         .await?;
    ///     let mut records = pin!(orders.stream());
    ///     while let Some(record) = records.next().await {
    ///         let record = record?;
    ///         let (partition, offset) = (record.partition(), record.offset());
    ///         tracing::info!(%partition, %offset, bytes = record.payload().len(), "read");
    ///         record.ack().await?;
    ///     }
    ///     Ok(())
    /// }
    /// # let _ = tail;
    /// ```
    pub fn subscribe_with<Source>(
        &self,
        def: Source,
    ) -> impl Future<Output = Result<KafkaSubscriber, KafkaError>>
    where
        Source: SubscriptionSource<Self, Subscriber = KafkaSubscriber>,
    {
        def.subscribe(self)
    }

    /// Opens the consumer a resolved descriptor asks for. The descriptors validate themselves
    /// before they get here, so what is left is what needs the broker: the default group, the
    /// base config, and the combinations manual assignment cannot honor.
    ///
    /// A group subscription returns once the group assigned this member its partitions and the
    /// start of each is known, bounded by [`KafkaBroker::assignment_timeout`]; see `startup`.
    pub(crate) async fn open(&self, plan: SubscriptionPlan) -> Result<KafkaSubscriber, KafkaError> {
        self.open_watched(plan, TopicWatch::default()).await
    }

    /// [`open`](Self::open), telling `watch` the topics of every assignment.
    pub(crate) async fn open_watched(
        &self,
        plan: SubscriptionPlan,
        watch: TopicWatch,
    ) -> Result<KafkaSubscriber, KafkaError> {
        self.state.ensure_open(&plan.name)?;
        refuse_illegal_topics(&plan.reader)?;
        let manual = matches!(plan.reader, Reader::Assigned { .. });
        let group = plan
            .settings
            .group
            .clone()
            .or_else(|| self.state.default_group.clone());
        let group = match group {
            Some(group) => Some(group),
            // Manual assignment needs no group membership; everything else does.
            None if manual => None,
            None => {
                return Err(KafkaError::InvalidOptions(format!(
                    "subscription to {:?} has no consumer group: name one on the descriptor or \
                     set `KafkaBroker::default_group`",
                    plan.name,
                )));
            }
        };
        if manual {
            validate_manual_assignment(&plan, group.as_deref())?;
        }

        let config = self.consumer_config(&plan.settings, group.as_deref());
        #[cfg(feature = "testing")]
        self.state.routes.record(&plan, group.as_deref());
        #[cfg(feature = "testing")]
        if let Some(cluster) = self.state.in_process() {
            return self.open_in_process(cluster, plan, group, &config);
        }

        // Everything from here on, the takeover of a pipeline's id included, is bounded as one
        // start.
        let deadlines = self.state.start_deadlines(&plan.settings.commit)?;
        let deadline = deadlines.any;
        self.take_pipeline_id(&plan, deadline).await?;

        let reset = Reset::of(&config);
        let tracker = Arc::new(CommitTracker::bounded(max_poll_interval(&config)));
        let (startup, opened) = match &plan.reader {
            Reader::Subscribed(names) => {
                let (startup, opened) = Startup::kept(names, reset, watch, deadlines);
                (startup, Some(opened))
            }
            Reader::Assigned { .. } => (Startup::released(), None),
        };
        let context = TrackingContext::new(Arc::clone(&tracker), &plan.name, startup);
        let consumer: StreamConsumer<TrackingContext> = config
            .create_with_context(context)
            .map_err(KafkaError::subscribe)?;
        let consumer = Arc::new(TrackedConsumer::new(consumer));
        // Decided here, where the reader still says what was subscribed: a delivery of a
        // subscription that reads one literal topic needs no name off the record.
        let delivered_topic = match &plan.reader {
            Reader::Assigned { topic, partitions } => {
                let assigning = Arc::clone(&consumer);
                let (topic_name, partitions) = (topic.clone(), partitions.clone());
                let start = plan.settings.start;
                // Resolving the starts asks the cluster, so it runs on the blocking pool.
                task::spawn_blocking(move || {
                    assign_partitions(&assigning, &topic_name, &partitions, start, reset, deadline)
                })
                .await
                .map_err(|err| KafkaError::Subscribe(Box::new(err)))??;
                DeliveredTopic::One(Str::from(topic.as_str()))
            }
            Reader::Subscribed(names) => {
                let literal = match names.as_slice() {
                    [only] if !only.starts_with('^') => Some(Str::from(only.as_str())),
                    _ => None,
                };
                let borrowed: Vec<&str> = names.iter().map(String::as_str).collect();
                consumer
                    .subscribe(&borrowed)
                    .map_err(KafkaError::subscribe)?;
                literal.map_or(DeliveredTopic::PerRecord(None), DeliveredTopic::One)
            }
        };
        tracker.declare_retry(&plan.settings, self.state.turns());
        if let Commit::Transactional(pipeline) = &plan.settings.commit {
            self.state.register_eos(
                pipeline,
                &tracker,
                EosSource::new(&tracker, &consumer, origin(&plan.name, group.as_deref())),
            );
        }
        let settings = plan.settings;
        let subscriber = KafkaSubscriber::new(
            consumer,
            plan.name,
            delivered_topic,
            settings.commit,
            tracker,
            settings.lane_key,
            Arc::clone(&self.state),
        );
        let subscriber = subscriber.with_pulse(Pulse::from_config(&config));
        #[cfg(feature = "schema-registry")]
        let subscriber = subscriber
            .with_schema_registry(self.state.schema_registry.clone())
            .with_schema_prefetch(self.state.schema_prefetch.clone());
        if let Some(opened) = opened {
            self.await_assignment(&subscriber, opened, group.as_deref(), deadlines)
                .await?;
        }
        Ok(subscriber)
    }

    /// Takes over the id of the pipeline that commits for `plan`, when one does. A producer
    /// killed between sending its offsets and committing them leaves the group's offsets unread
    /// until its transaction ends, and the pipeline whose start would end it pairs only after its
    /// subscriptions have opened. A running instance under the same id is fenced by this start,
    /// as it is when the pipeline pairs.
    async fn take_pipeline_id(
        &self,
        plan: &SubscriptionPlan,
        deadline: Instant,
    ) -> Result<(), KafkaError> {
        let Commit::Transactional(pipeline) = &plan.settings.commit else {
            return Ok(());
        };
        publisher::end_left_behind(&self.state, pipeline, deadline)
            .await
            .map_err(|source| {
                KafkaError::Subscribe(Box::new(TakeoverFailed {
                    subscription: plan.name.clone(),
                    pipeline: pipeline.clone(),
                    source,
                }))
            })
    }

    /// Keeps a group subscription's consumer polled and waits for its first assignment: the
    /// subscription is open once the group assigned its partitions and their starts are known.
    async fn await_assignment(
        &self,
        subscriber: &KafkaSubscriber,
        opened: oneshot::Receiver<Opened>,
        group: Option<&str>,
        deadlines: StartDeadlines,
    ) -> Result<(), KafkaError> {
        let cart = subscriber.cart();
        let consumer = &cart.consumer;
        let subscription = subscriber.topic();
        let keeper = Arc::clone(&cart);
        self.state
            .runtime()
            .spawn_blocking(move || startup::keep(&keeper));
        let mut bound = self.state.assignment_timeout();
        let group = group.unwrap_or_default();
        let mut opened = opened;
        let mut waited = tokio::time::timeout_at(deadlines.any.into(), &mut opened).await;
        // Offsets that go unanswered may be held by a transaction that has not ended yet, so
        // they are waited for until their own deadline.
        if waited.is_err()
            && deadlines.unanswered_offsets > deadlines.any
            && consumer.context().startup.offsets_unanswered()
        {
            bound += deadlines.unanswered_offsets - deadlines.any;
            waited =
                tokio::time::timeout_at(deadlines.unanswered_offsets.into(), &mut opened).await;
        }
        let outcome = match waited {
            Ok(Ok(Ok(()))) => Ok(()),
            Ok(Ok(Err(reason))) => Err(format!(
                "subscription {subscription:?} in consumer group {group:?} could not be opened: \
                 {reason}"
            )),
            // The sender lives as long as the consumer this call holds, so only the bound ends
            // the wait without an answer.
            Ok(Err(_)) | Err(_) => {
                let cause = consumer
                    .context()
                    .startup
                    .last_error()
                    .map(|err| format!("; the consumer last reported: {err}"))
                    .unwrap_or_default();
                Err(format!(
                    "subscription {subscription:?} in consumer group {group:?} was not assigned \
                     its partitions within {bound:?}{cause}"
                ))
            }
        };
        // A failed or dropped wait drops the subscriber too, which stops the keeper: the member
        // leaves the group instead of staying in it with nobody reading.
        outcome.map_err(|mut message| {
            if consumer.context().startup.offsets_unanswered() {
                message.push_str(
                    "; the group's committed offsets went unanswered, as they do while an open \
                     transaction holds offsets of the group: raise `assignment_timeout` above that \
                     transaction's time, or start again once the cluster has ended it",
                );
            }
            KafkaError::Subscribe(message.into())
        })
    }

    /// The consumer configuration a subscription with `def` settings in `group` reads with: the
    /// broker's base configuration, the typed options, and the descriptor's passthrough last.
    fn consumer_config(&self, def: &GroupSettings, group: Option<&str>) -> ClientConfig {
        let mut config = self.state.base_config.clone();
        if let Some(group) = group {
            config.set("group.id", group);
        } else {
            // librdkafka requires a group.id even for assign(); an assign-only consumer
            // never joins the group protocol and, with auto-commit off, never commits, so
            // this placeholder id stays inert broker-side.
            config.set("group.id", "ruststream.standalone");
            config.set("enable.auto.commit", "false");
        }
        match def.start {
            StartOffset::Committed => {}
            StartOffset::Earliest => {
                config.set("auto.offset.reset", "earliest");
            }
            StartOffset::Latest => {
                config.set("auto.offset.reset", "latest");
            }
        }
        if let Some(assignment) = def.assignment {
            config.set(
                "partition.assignment.strategy",
                assignment.as_config_value(),
            );
        }
        match &def.commit {
            Commit::Auto => {}
            Commit::Tracked => {
                config.set("enable.auto.offset.store", "false");
            }
            Commit::Transactional(_) => {
                // The pipeline's producer transaction owns the offsets: the consumer must
                // neither store nor commit them on its own.
                config.set("enable.auto.offset.store", "false");
                config.set("enable.auto.commit", "false");
            }
        }
        // The raw passthrough is applied last on purpose: it wins over the typed options.
        for (key, value) in &def.config {
            config.set(key, value);
        }
        config
    }
}

#[cfg(feature = "testing")]
impl ConnectedKafkaBroker {
    /// Opens the member of the in-process cluster a resolved descriptor asks for, with the
    /// consumer configuration the live path would have created its consumer from.
    fn open_in_process(
        &self,
        cluster: &Arc<Cluster>,
        plan: SubscriptionPlan,
        group: Option<String>,
        config: &ClientConfig,
    ) -> Result<KafkaSubscriber, KafkaError> {
        let tracker = Arc::new(CommitTracker::bounded(max_poll_interval(config)));
        let delivered_topic = match &plan.reader {
            Reader::Assigned { topic, .. } => DeliveredTopic::One(Str::from(topic.as_str())),
            Reader::Subscribed(names) => match names.as_slice() {
                [only] if !only.starts_with('^') => DeliveredTopic::One(Str::from(only.as_str())),
                _ => DeliveredTopic::PerRecord(None),
            },
        };
        let (names, assigned) = match &plan.reader {
            Reader::Subscribed(names) => (Some(names.as_slice()), None),
            Reader::Assigned { topic, partitions } => {
                (None, Some((topic.clone(), partitions.clone())))
            }
        };
        let origin = origin(&plan.name, group.as_deref());
        let spec = MemberSpec::read(
            plan.name.clone(),
            group,
            names,
            assigned,
            plan.settings.start,
            config,
            Arc::clone(&tracker),
        )?;
        let member = cluster.join(spec);
        tracker.declare_retry(&plan.settings, self.state.turns());
        if let Commit::Transactional(pipeline) = &plan.settings.commit {
            self.state.register_eos(
                pipeline,
                &tracker,
                EosSource::in_process(&tracker, &member, origin),
            );
        }
        let settings = plan.settings;
        let subscriber = KafkaSubscriber::in_process(
            member,
            plan.name,
            delivered_topic,
            settings.commit,
            tracker,
            settings.lane_key,
            Arc::clone(&self.state),
        );
        #[cfg(feature = "schema-registry")]
        let subscriber = subscriber
            .with_schema_registry(self.state.schema_registry.clone())
            .with_schema_prefetch(self.state.schema_prefetch.clone());
        Ok(subscriber)
    }
}

impl ConnectedBroker for ConnectedKafkaBroker {
    type Error = KafkaError;
    type Closed = ClosedKafkaBroker;

    /// Flushes in-flight publishes and closes the connection; consumers close when their
    /// subscribers drop.
    ///
    /// Before it closes the connection, it waits at most two seconds for the exactly-once
    /// subscriptions that were dropped to commit what they settled last. A warning names the
    /// pipeline and the topic of each one whose commit it did not see through.
    ///
    /// A dead letter of an exactly-once subscription that its worker stopped waiting for, and
    /// that the cluster has not answered by the end of the flush, is logged as lost.
    ///
    /// Consuming `self` makes any further use of this handle a compile error. Handles that
    /// alias the connection report [`KafkaError::Closed`] from here on.
    ///
    /// # Errors
    ///
    /// Returns [`KafkaError::Publish`] when in-flight records were not delivered within
    /// [`KafkaBroker::flush_timeout`].
    async fn shutdown(self) -> Result<Self::Closed, Self::Error> {
        // While the connection still commits: what the dropped subscriptions settled last.
        let farewells = mem::take(
            &mut *self
                .state
                .farewells
                .lock()
                .expect("farewells mutex poisoned"),
        );
        // One limit for them all: a commit the cluster does not answer must not hold the
        // shutdown. A commit that outlives it goes on until the connection closes under it.
        let deadline = tokio::time::Instant::now() + FAREWELL_LIMIT;
        for mut farewell in farewells {
            // A commit that panicked, or one still running, has nothing left to be waited for.
            match tokio::time::timeout_at(deadline, &mut farewell.task).await {
                Ok(Ok(())) => {}
                Ok(Err(err)) => farewell.say_unconfirmed(&err),
                Err(_) => farewell.say_unconfirmed(&format_args!(
                    "no answer within {FAREWELL_LIMIT:?} of the shutdown"
                )),
            }
        }
        // Closed before the flush: a publish racing the teardown must not enter a queue nobody
        // will drain afterwards.
        self.state.closed.store(true, Ordering::Release);
        self.state.closing.notify_waiters();
        let cell = match &self.state.transport {
            Transport::Kafka(cell) => cell,
            // The in-process cluster takes a record as it is produced, so nothing is in flight.
            #[cfg(feature = "testing")]
            Transport::InProcess(_) => return Ok(ClosedKafkaBroker { unflushed: 0 }),
        };
        // Nothing published through this connection, so there is nothing to flush.
        let Some(producer) = cell.get().cloned() else {
            return Ok(ClosedKafkaBroker { unflushed: 0 });
        };
        let timeout = self.state.flush_timeout;
        // flush blocks (it polls the producer), so it runs on the blocking pool.
        let flushed = task::spawn_blocking(move || {
            producer.flush(timeout)?;
            Ok::<_, rdkafka::error::KafkaError>(producer.in_flight_count())
        })
        .await;
        // Whatever the flush said: nothing waits for these letters after this.
        self.state.followed.stop();
        let unflushed = flushed
            .map_err(|err| KafkaError::Publish(Box::new(err)))?
            .map_err(KafkaError::publish)?;
        Ok(ClosedKafkaBroker { unflushed })
    }
}

/// The terminal witness returned by [`ConnectedBroker::shutdown`].
///
/// Has no publish or subscribe surface; it carries the teardown diagnostics as plain data.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClosedKafkaBroker {
    unflushed: i32,
}

impl ClosedKafkaBroker {
    /// How many records librdkafka still held when the connection closed. Zero after a clean
    /// flush; a non-zero count means the producer queue outlived the flush call.
    #[must_use]
    pub fn unflushed_records(&self) -> i32 {
        self.unflushed
    }
}

impl Subscribe for ConnectedKafkaBroker {
    type Subscriber = KafkaSubscriber;

    /// A bare name is one topic, and a record produced to a topic reaches every group reading
    /// it, so `#[subscriber("orders")]` addresses its own deferred `retry_after` copies. A
    /// `^`-anchored name is a librdkafka topic regex and is refused here; subscribe to a pattern
    /// with [`KafkaTopicPattern`](crate::KafkaTopicPattern).
    type Copies = AddressedCopies;

    /// Subscribes to the topic `name` with descriptor defaults; requires
    /// [`KafkaBroker::default_group`].
    async fn subscribe(&self, name: &str) -> Result<Self::Subscriber, Self::Error> {
        self.subscribe_with(KafkaTopic::new(name)).await
    }
}

/// The option combinations manual assignment cannot honor, failed at subscribe time.
fn validate_manual_assignment(
    plan: &SubscriptionPlan,
    group: Option<&str>,
) -> Result<(), KafkaError> {
    let def = &plan.settings;
    if matches!(def.commit, Commit::Transactional(_)) {
        return Err(KafkaError::InvalidOptions(
            "manual partition assignment does not compose with `Commit::Transactional`: an \
             EOS pipeline commits through the consumer group protocol"
                .to_owned(),
        ));
    }
    if group.is_none() {
        if def.commit == Commit::Tracked {
            return Err(KafkaError::InvalidOptions(
                "`Commit::Tracked` needs a group to commit into; name one with \
                 `KafkaPartitions::group` or drop the commit mode for a group-less reader"
                    .to_owned(),
            ));
        }
        if def.start == StartOffset::Committed {
            return Err(KafkaError::InvalidOptions(
                "a group-less manual assignment has no committed offsets to start from; set \
                 `start(StartOffset::Earliest)` or `Latest`, or name a group"
                    .to_owned(),
            ));
        }
    }
    Ok(())
}

/// `assign()`s the descriptor's exact partitions with their start offsets: `Committed` resumes
/// from the group's committed positions, falling back to `auto.offset.reset`; `Earliest`/`Latest`
/// are the explicit group-less starts. Every start is resolved before the assignment, so what is
/// published once the subscription is open reaches it.
fn assign_partitions(
    consumer: &TrackedConsumer,
    topic: &str,
    partitions: &[i32],
    start: StartOffset,
    reset: Reset,
    deadline: Instant,
) -> Result<(), KafkaError> {
    let offset = match start {
        StartOffset::Committed => Offset::Stored,
        StartOffset::Earliest => Offset::Beginning,
        StartOffset::Latest => Offset::End,
    };
    let mut assignment = TopicPartitionList::new();
    for partition in partitions {
        assignment
            .add_partition_offset(topic, *partition, offset)
            .map_err(KafkaError::subscribe)?;
    }
    startup::resolve_starts(
        &**consumer,
        &mut assignment,
        &HashMap::new(),
        reset,
        StartDeadlines::single(deadline),
    )
    .map_err(KafkaError::subscribe)?;
    consumer.assign(&assignment).map_err(KafkaError::subscribe)
}

/// How the logs name an exactly-once subscription.
fn origin(name: &str, group: Option<&str>) -> Arc<str> {
    format!(
        "subscription {name:?}, consumer group {:?}",
        group.unwrap_or_default()
    )
    .into()
}

#[cfg(test)]
impl ConnectedKafkaBroker {
    /// The connection's state with a plain producer librdkafka refuses to open.
    pub(crate) fn refusing_a_producer(self) -> Arc<ConnState> {
        let mut state = Arc::into_inner(self.state).expect("nothing else holds the connection");
        state
            .producer_config
            .set("enable.idempotence", "true")
            .set("acks", "1");
        Arc::new(state)
    }
}

#[cfg(test)]
mod tests {
    use ruststream::FromFramework;
    use std::error::Error as StdError;
    use std::iter::successors;

    use rdkafka::error::KafkaError as ClientError;
    use rdkafka::mocking::MockCluster;
    use rdkafka::types::{RDKafkaApiKey, RDKafkaErrorCode, RDKafkaRespErr};
    use ruststream::{OutgoingMessage, Publisher as _};

    use super::*;
    #[cfg(feature = "testing")]
    use crate::eos::capture::capture;

    /// A last commit that panicked is said when the next one is registered, and otherwise at
    /// shutdown; one that finished says nothing.
    #[cfg(feature = "testing")]
    #[tokio::test(start_paused = true)]
    async fn a_panicked_farewell_is_said() {
        let (log, _guard) = capture();
        let broker = KafkaBroker::new(["localhost:9092"])
            .connect_in_process()
            .await
            .expect("connect in process");
        let farewell = |topic: &str, panics: bool| Farewell {
            pipeline: "orders".to_owned(),
            topic: topic.to_owned(),
            task: task::spawn(async move { assert!(!panics, "the commit broke") }),
        };
        let said = || {
            let mut lines = log.of("WARN");
            lines.retain(|line| line.contains("not known to be committed"));
            lines
        };

        broker.state().add_farewell(farewell("early", true));
        task::yield_now().await;
        broker.state().add_farewell(farewell("done", false));
        let early = said();
        assert!(
            matches!(&early[..], [line]
                if line.contains("topic=early") && line.contains("the commit broke")),
            "{early:?}"
        );
        broker.state().add_farewell(farewell("late", true));
        broker.shutdown().await.expect("shutdown");

        let lines = said();
        assert!(
            matches!(&lines[..], [_, line]
                if line.contains("topic=late") && line.contains("pipeline=orders")),
            "{lines:?}"
        );
    }

    #[test]
    fn only_the_default_limit_of_an_exactly_once_start_grows_with_the_transaction_time() {
        let limits = |set: Option<u64>, transaction_millis: &str| {
            let mut config = ClientConfig::new();
            config.set("transaction.timeout.ms", transaction_millis);
            let of = |commit: Commit| {
                unanswered_offsets_limit(set.map(Duration::from_secs), &commit, &config)
                    .expect("a limit")
                    .as_secs()
            };
            (
                of(Commit::Transactional("p".to_owned())),
                of(Commit::Tracked),
            )
        };

        assert_eq!(limits(None, "60000"), (75, 60));
        assert_eq!(limits(None, "300000"), (315, 60));
        assert_eq!(limits(None, "10000"), (60, 60));
        assert_eq!(limits(Some(5), "300000"), (5, 5));
    }

    #[test]
    fn construction_is_synchronous_and_io_free() {
        let broker = KafkaBroker::new(["a:9092", "b:9092"]).default_group("g");
        assert_eq!(
            broker.describe_server().host.as_deref(),
            Some("a:9092,b:9092")
        );
        assert_eq!(broker.describe_server().protocol, "kafka");
    }

    /// The stand's address, or `None` to skip - the gate the live suites in `tests/` use, in the
    /// three lines it takes here: `just test-brokers` sets both variables, and a job that stood a
    /// cluster up and then lost its address would otherwise report a skip as a pass.
    fn live_url() -> Option<String> {
        match std::env::var("KAFKA_TEST_URL") {
            Ok(url) if !url.is_empty() => Some(url),
            _ => {
                assert!(
                    !std::env::var("RUSTSTREAM_REQUIRE_LIVE").is_ok_and(|flag| !flag.is_empty()),
                    "RUSTSTREAM_REQUIRE_LIVE is set, so this test must run, but KAFKA_TEST_URL \
                     is unset or empty",
                );
                None
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_connection_opens_no_producer_until_something_publishes() {
        let Some(url) = live_url() else { return };
        let broker = KafkaBroker::new([url]).connect().await.expect("connect");
        assert!(
            matches!(&broker.state.transport, Transport::Kafka(cell) if cell.get().is_none()),
            "connecting must open no producer: a service that only consumes never publishes, and \
             a producer is a client, its threads and a connection to the cluster",
        );

        let publisher = broker.publisher(KafkaPublish::default());
        publisher
            .send(
                OutgoingMessage::new("ruststream-lazy-producer", b"one".as_slice()),
                None,
                FromFramework::__VALUE,
            )
            .await
            .expect("publish");
        assert!(
            matches!(&broker.state.transport, Transport::Kafka(cell) if cell.get().is_some()),
            "the first publish opens the producer",
        );

        broker.shutdown().await.expect("shutdown");
    }

    #[tokio::test]
    async fn connect_with_no_servers_fails_fast() {
        let err = KafkaBroker::new(Vec::<String>::new())
            .connect()
            .await
            .unwrap_err();
        assert!(matches!(err, KafkaError::InvalidOptions(_)));
    }

    /// A subscription that cannot end the transaction its pipeline left behind keeps the
    /// client's error among its sources.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_refused_takeover_keeps_the_clients_error() {
        let cluster = MockCluster::new(1).expect("mock cluster");
        let broker = KafkaBroker::new([cluster.bootstrap_servers()])
            .connect()
            .await
            .expect("connect");
        cluster.request_errors(
            RDKafkaApiKey::InitProducerId,
            &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_TRANSACTIONAL_ID_AUTHORIZATION_FAILED],
        );

        let err = KafkaTopic::new("taken")
            .group("readers")
            .commit(Commit::Transactional("orders".to_owned()))
            .subscribe(&broker)
            .await
            .map(drop)
            .expect_err("the takeover is refused");

        let text = err.to_string();
        assert!(
            text.starts_with(
                "kafka subscribe error: subscription \"taken\" could not end the transaction its \
                 pipeline \"orders\" left behind: kafka publish error: "
            ),
            "{text}"
        );
        let client = successors(Some(&err as &(dyn StdError + 'static)), |&err| err.source())
            .find_map(|err| err.downcast_ref::<ClientError>())
            .expect("the client's error is a source");
        assert_eq!(
            client.rdkafka_error_code(),
            Some(RDKafkaErrorCode::TransactionalIdAuthorizationFailed),
            "{client}"
        );
    }
}
