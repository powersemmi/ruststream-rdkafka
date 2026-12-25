//! Replies into an exactly-once pipeline while its coordinator does not answer for longer than a
//! transaction lives, to a commit or to the replacement of a fenced producer: a publish that gives
//! up waiting never gets into a window, and every input still has its result exactly once.
//!
//! ```text
//! just brokers-up
//! KAFKA_TEST_URL=127.0.0.1:9092 cargo test --test suite live_eos_outage:: -- --test-threads=1
//! ```

use std::future::{Future, ready};
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use rdkafka::consumer::BaseConsumer;
use rdkafka::{Message as _, Offset};
use ruststream::diagnostics::TracingLogger;
use ruststream::runtime::{
    App, AppInfo, Context, Handle, HandlerOutcome, RustStream, SubscriberSettings as _, subscriber,
};
use ruststream::schemars::JsonSchema;
use ruststream::{Outgoing, nonzero};
use ruststream_rdkafka::context::KafkaBatchContext;
use ruststream_rdkafka::{
    Commit, EosReplies, KafkaBroker, KafkaEosPublish, KafkaTopic, StartOffset,
};
use serde::{Deserialize, Serialize};
use tokio::task;

use crate::live;
use crate::live_eos_commit::{
    Fault, Proxy, committed_input, create_topic, output_reader, seed, unique,
};
use crate::live_eos_replies::global_log;

/// How long a transaction lives, and with it how long a publish waits behind a commit that has no
/// answer.
const TRANSACTION: Duration = Duration::from_secs(5);
/// How long the coordinator's answer to the first commit is held back.
const OUTAGE: Duration = Duration::from_secs(15);
/// How long the coordinator keeps the replacement's initialization, longer than it is waited for.
const UNINITIALIZED: Duration = Duration::from_secs(7);
/// The inputs written before the service starts, and then again once the first commit is held.
const HALF: u64 = 3;
/// How long the output is watched after its last record.
const QUIET: Duration = Duration::from_secs(8);
/// How long a run may take at most.
const LIMIT: Duration = Duration::from_secs(80);

/// An input, and the result it gets.
#[derive(Debug, Serialize, Deserialize, JsonSchema, Outgoing)]
#[schemars(crate = "ruststream::schemars")]
struct Numbered {
    id: u64,
}

struct Single;

impl Handle<Numbered, Numbered> for Single {
    fn handle(
        &self,
        chunk: &Numbered,
        _outs: &(),
        _ctx: &mut Context<'_>,
    ) -> impl Future<Output = Result<Numbered, HandlerOutcome>> {
        ready(Ok(Numbered { id: chunk.id }))
    }
}

struct Batched;

impl Handle<[Numbered], Vec<Numbered>, (), KafkaBatchContext> for Batched {
    fn handle(
        &self,
        chunks: &[Numbered],
        _outs: &(),
        _ctx: &mut Context<'_, KafkaBatchContext>,
    ) -> impl Future<Output = Result<Vec<Numbered>, Vec<HandlerOutcome>>> {
        ready(Ok(chunks
            .iter()
            .map(|chunk| Numbered { id: chunk.id })
            .collect()))
    }
}

/// What the coordinator does not answer.
#[derive(Clone, Copy)]
enum Outage {
    /// The first commit, for [`OUTAGE`].
    Commit,
    /// The initialization of the producer that replaces a fenced one, for [`UNINITIALIZED`].
    Replacement,
}

/// Reads the output until every input has its result and nothing more has come for [`QUIET`].
///
/// The second half of the inputs is written once the outage has begun: the first commit is held,
/// or, after the first half has its results, the producer is fenced.
fn read_results(
    reader: &BaseConsumer,
    proxy: &Proxy,
    url: &str,
    input: &str,
    outage: Outage,
) -> Vec<u64> {
    let mut begun = false;
    let mut held_since = None;
    let mut ids = Vec::new();
    let start = Instant::now();
    let mut last = Instant::now();
    while start.elapsed() < LIMIT {
        let due = match outage {
            Outage::Commit => proxy.commits.load(Ordering::SeqCst) > 0,
            Outage::Replacement => ids.len() as u64 >= HALF,
        };
        if !begun && due {
            begun = true;
            if matches!(outage, Outage::Replacement) {
                proxy.fence();
            }
            seed(url, input, HALF..2 * HALF);
        }
        if held_since.is_none() && proxy.held.load(Ordering::SeqCst) > 0 {
            held_since = Some(Instant::now());
        }
        if held_since.is_some_and(|since: Instant| since.elapsed() > UNINITIALIZED) {
            proxy.release();
        }
        if ids.len() >= 6 && last.elapsed() > QUIET {
            break;
        }
        if let Some(record) = reader.poll(Duration::from_millis(100)) {
            let record = record.expect("the output is readable");
            let chunk: Numbered = serde_json::from_slice(record.payload().expect("payload"))
                .expect("an output decodes");
            ids.push(chunk.id);
            last = Instant::now();
        }
    }
    assert!(begun, "the outage never began");
    if matches!(outage, Outage::Replacement) {
        assert!(held_since.is_some(), "no initialization was held");
    }
    ids.sort_unstable();
    ids
}

#[derive(Clone, Copy)]
enum Mount {
    Single,
    Batch,
}

// The future stays on the thread of the test that drives it.
#[allow(clippy::future_not_send)]
async fn every_input_has_one_result_after_the_outage(mount: Mount, outage: Outage) {
    let Some(url) = live::url("KAFKA_TEST_URL") else {
        return;
    };
    let (input, output) = (unique("outage-in"), unique("outage-out"));
    let (group, pipeline) = (unique("outage-group"), unique("outage-pipeline"));
    create_topic(&url, &input).await;
    create_topic(&url, &output).await;
    seed(&url, &input, 0..HALF);

    let log = global_log();
    log.clear();
    let fault = match outage {
        Outage::Commit => Fault::Hold(OUTAGE),
        Outage::Replacement => Fault::GateReplacement,
    };
    let (proxy, address) = Proxy::start(&url, fault, &pipeline);
    let source = KafkaTopic::new(&input)
        .group(&group)
        .start(StartOffset::Earliest)
        .commit(Commit::Transactional(pipeline.clone()));
    let policy = KafkaEosPublish::new(pipeline).transaction_timeout(TRANSACTION);
    let (name, reply_to) = (input.clone(), output.clone());
    let service = RustStream::new(AppInfo::new("outage", "0.0.0")).logger(TracingLogger);
    let broker = KafkaBroker::new([address]);
    let app = match mount {
        Mount::Single => service.with_broker(broker, |b| {
            b.include(
                subscriber(name, Single)
                    .map_source(|_| source)
                    .reply()
                    .to(reply_to)
                    .build(),
            )
            .out_reply(policy)
            .transform(EosReplies)
            .build()
        }),
        Mount::Batch => service.with_broker(broker, |b| {
            b.include(
                subscriber(name, Batched)
                    .map_source(|_| source)
                    .reply()
                    .to(reply_to)
                    .batch(nonzero!(16))
                    .build(),
            )
            .out_reply(policy)
            .batch_transform(EosReplies)
            .build()
        }),
    };

    let reader = output_reader(&url, &output);
    let (cluster, inputs) = (url.clone(), input.clone());
    let mut ids = Vec::new();
    let watch = async {
        ids =
            task::spawn_blocking(move || read_results(&reader, &proxy, &cluster, &inputs, outage))
                .await
                .expect("the reader");
    };
    App::run_until(app, watch).await.expect("run");

    // The outage reached a publish: the runtime reports one that gave up.
    let reason = match outage {
        Outage::Commit => "sent but not answered",
        Outage::Replacement => "Timed out waiting for operation to finish",
    };
    let gave_up = log
        .counted()
        .iter()
        .any(|(_, line)| line.starts_with("WARN ruststream::dispatch ") && line.contains(reason));
    assert!(gave_up, "no publish gave up: {:#?}", log.counted());
    assert_eq!(ids, [0, 1, 2, 3, 4, 5]);
    assert_eq!(committed_input(&url, &group, &input), Offset::Offset(6));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn single_replies_survive_a_coordinator_outage() {
    every_input_has_one_result_after_the_outage(Mount::Single, Outage::Commit).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn batch_replies_survive_a_coordinator_outage() {
    every_input_has_one_result_after_the_outage(Mount::Batch, Outage::Commit).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn single_replies_survive_a_slow_replacement_of_a_fenced_producer() {
    every_input_has_one_result_after_the_outage(Mount::Single, Outage::Replacement).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn batch_replies_survive_a_slow_replacement_of_a_fenced_producer() {
    every_input_has_one_result_after_the_outage(Mount::Batch, Outage::Replacement).await;
}
