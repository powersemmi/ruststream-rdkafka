//! One exactly-once pipeline id named in several places of one service, against a real cluster:
//! every input's output is committed exactly once, whichever place aborts a window.
//!
//! ```text
//! just brokers-up
//! KAFKA_TEST_URL=127.0.0.1:9092 cargo test --test suite live_eos_shared:: -- --test-threads=1
//! ```

use std::collections::HashSet;
use std::convert::Infallible;
use std::process;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::StreamExt;
use ruststream::runtime::{
    App, AppInfo, Ctx, HandlerOutcome, Out, PublishExt as _, RustStream, SubscriberSettings as _,
};
use ruststream::{
    Broker, ConnectedBroker, IncomingMessage, OutSlot, Outgoing, PublishPolicy, Publisher, Settle,
    Subscriber, subscriber,
};
use ruststream_rdkafka::context::KafkaContext;
use ruststream_rdkafka::context::keys::Position;
use ruststream_rdkafka::{
    Commit, ConnectedKafkaBroker, EosOptions, EosPublishSteps as _, EosReplies, KafkaBroker,
    KafkaEosPublish, KafkaPublish, KafkaTopic, StartOffset,
};
use serde::{Deserialize, Serialize};
use tokio::time::{sleep, timeout};

use crate::live::{self, create_topic, recreate_topic};

/// How long a run may take, the start of its groups included.
const PROMPT: Duration = Duration::from_secs(30);

/// How long the output is watched for a duplicate once it is complete.
const QUIET: Duration = Duration::from_secs(4);

/// Long enough that the steps of a run fall into one window or the next as written.
const INTERVAL: Duration = Duration::from_secs(1);

/// The reply topics are macro literals, so they are recreated for each run.
const REPLIES: &str = "eos-shared-replies";
const RECEIPTS: &str = "eos-shared-receipts";

/// Per-run unique names, so a rerun never meets another run's topics or transactions.
fn unique(base: &str) -> String {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    format!(
        "{base}-{}-{}",
        process::id(),
        COUNTER.fetch_add(1, Ordering::Relaxed)
    )
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, Outgoing)]
struct Chunk {
    id: u64,
    /// How long the handling takes.
    work_ms: u64,
    /// Whether the first try fails its window: a reply Kafka refuses, or a slot publish followed
    /// by `retry()`.
    fails: bool,
}

const fn chunk(id: u64, work_ms: u64, fails: bool) -> Chunk {
    Chunk { id, work_ms, fails }
}

#[derive(Debug, Serialize, Deserialize, Outgoing)]
struct Answer {
    id: u64,
    padding: String,
}

#[derive(Debug, Serialize, Deserialize, Outgoing)]
struct Converted {
    id: u64,
}

#[derive(OutSlot)]
#[publishes(Converted)]
struct Conversions;

/// The chunks already tried once, and where the slot publishes.
#[derive(Clone, Default)]
struct State {
    tried: Arc<Mutex<HashSet<u64>>>,
    converted: String,
}

impl State {
    fn first(&self, id: u64) -> bool {
        self.tried.lock().expect("tries mutex poisoned").insert(id)
    }
}

async fn answer(chunk: &Chunk, state: &State) -> Answer {
    let first = state.first(chunk.id);
    sleep(Duration::from_millis(chunk.work_ms)).await;
    let padding = if first && chunk.fails {
        // Past `message.max.bytes`, so the publish of the reply fails.
        "x".repeat(2_000_000)
    } else {
        String::new()
    };
    Answer {
        id: chunk.id,
        padding,
    }
}

#[subscriber(KafkaTopic, reply("eos-shared-replies"))]
async fn left(chunk: &Chunk, ctx: &mut Context<'_, KafkaContext, State>) -> Answer {
    answer(chunk, ctx.state()).await
}

#[subscriber(KafkaTopic, reply("eos-shared-replies"))]
async fn right(chunk: &Chunk, ctx: &mut Context<'_, KafkaContext, State>) -> Answer {
    answer(chunk, ctx.state()).await
}

#[subscriber(KafkaTopic, reply("eos-shared-receipts"))]
async fn convert_and_answer(
    chunk: &Chunk,
    ctx: &mut Context<'_, KafkaContext, State>,
    Ctx(position): Ctx<Position>,
    Out(conversions): Out<impl Publisher<Options = EosOptions>, Conversions>,
) -> Result<Converted, HandlerOutcome> {
    let first = ctx.state().first(chunk.id);
    sleep(Duration::from_millis(chunk.work_ms)).await;
    let sent = conversions
        .message(&Converted { id: chunk.id })
        .to(ctx.state().converted.as_str())
        .source(position)
        .publish()
        .await;
    if sent.is_err() || (first && chunk.fails) {
        return Err(HandlerOutcome::retry());
    }
    Ok(Converted { id: chunk.id })
}

fn source(input: &str, group: &str, pipeline: &str) -> KafkaTopic {
    KafkaTopic::new(input)
        .group(group)
        .start(StartOffset::Earliest)
        .commit(Commit::Transactional(pipeline.to_owned()))
}

fn pipeline(id: &str) -> KafkaEosPublish {
    KafkaEosPublish::new(id).commit_interval(INTERVAL)
}

/// The ids committed to one topic, as a `read_committed` reader sees them.
struct Output {
    reader: ruststream_rdkafka::KafkaSubscriber,
}

impl Output {
    async fn new(broker: &ConnectedKafkaBroker, topic: &str) -> Self {
        let reader = broker
            .subscribe_with(
                KafkaTopic::new(topic)
                    .group(unique("shared-reader"))
                    .start(StartOffset::Earliest)
                    .commit(Commit::Tracked),
            )
            .await
            .expect("subscribe the output");
        Self { reader }
    }

    /// Reads until `count` records arrived, then until the topic stays quiet, and returns their
    /// ids, sorted.
    async fn ids(&mut self, count: usize, quiet: Duration) -> Vec<u64> {
        let mut stream = Box::pin(self.reader.stream());
        let mut ids = Vec::new();
        let mut read = async |ids: &mut Vec<u64>| {
            let delivery = stream
                .next()
                .await
                .expect("the stream does not end")
                .expect("the output is readable");
            let Converted { id } =
                serde_json::from_slice(delivery.payload()).expect("an output decodes");
            delivery.ack().await.expect("ack the output");
            ids.push(id);
        };
        let _ = timeout(PROMPT, async {
            while ids.len() < count {
                read(&mut ids).await;
            }
        })
        .await;
        let _ = timeout(quiet, async {
            loop {
                read(&mut ids).await;
            }
        })
        .await;
        ids.sort_unstable();
        ids
    }
}

async fn seed(broker: &ConnectedKafkaBroker, topic: &str, chunks: &[Chunk]) {
    let seeder = KafkaPublish::default().pair(broker).await.expect("pair");
    for chunk in chunks {
        seeder
            .message(chunk)
            .to(topic)
            .publish()
            .await
            .map_err(|err| err.to_string())
            .expect("seed the input");
    }
}

/// Two handlers replying through one id: a window the second one's publish fails is aborted after
/// the outputs of an earlier one have been committed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_handlers_replying_through_one_id_commit_every_output_once() {
    let Some(url) = live::url("KAFKA_TEST_URL") else {
        return;
    };
    let (lefts, rights, id) = (
        unique("shared-left"),
        unique("shared-right"),
        unique("shared-pipeline"),
    );
    create_topic(&url, &lefts, 1).await;
    create_topic(&url, &rights, 1).await;
    recreate_topic(&url, REPLIES, 1).await;

    let broker = KafkaBroker::new([url.clone()])
        .connect()
        .await
        .expect("connect");
    let mut output = Output::new(&broker, REPLIES).await;
    let left_source = source(&lefts, &unique("shared-group"), &id);
    let right_source = source(&rights, &unique("shared-group"), &id);
    let app = RustStream::new(AppInfo::new("shared", "0.0.0"))
        .on_startup(|()| async { Ok::<_, Infallible>(State::default()) })
        .with_broker(KafkaBroker::new([url.clone()]), |b| {
            b.include(left.map_source(|_| left_source))
                .out_reply(pipeline(&id))
                .transform(EosReplies)
                .include(right.map_source(|_| right_source))
                .out_reply(pipeline(&id))
                .transform(EosReplies)
        });

    let mut ids = Vec::new();
    let watch = async {
        // Both places have published before the run that is timed.
        seed(&broker, &lefts, &[chunk(1, 0, false)]).await;
        seed(&broker, &rights, &[chunk(2, 0, false)]).await;
        ids = output.ids(2, Duration::ZERO).await;
        // One window takes 10 and 11 and commits a second after it opens; 12 publishes after that
        // and fails the next one.
        seed(&broker, &lefts, &[chunk(10, 0, false)]).await;
        seed(
            &broker,
            &rights,
            &[chunk(11, 500, false), chunk(12, 800, true)],
        )
        .await;
        ids.extend(output.ids(3, QUIET).await);
        ids.sort_unstable();
    };
    App::run_until(app, watch).await.expect("run");

    assert_eq!(ids, [1, 2, 10, 11, 12]);
    drop(output);
    broker.shutdown().await.expect("shutdown");
}

/// A slot and the reply of one handler on one id, with a try that fails after the slot publish.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_slot_and_a_reply_of_one_handler_commit_every_output_once() {
    let Some(url) = live::url("KAFKA_TEST_URL") else {
        return;
    };
    let (input, converted, id) = (
        unique("shared-orders"),
        unique("shared-converted"),
        unique("shared-pipeline"),
    );
    create_topic(&url, &input, 1).await;
    create_topic(&url, &converted, 1).await;
    recreate_topic(&url, RECEIPTS, 1).await;

    let broker = KafkaBroker::new([url.clone()])
        .connect()
        .await
        .expect("connect");
    let mut slot = Output::new(&broker, &converted).await;
    let mut receipts = Output::new(&broker, RECEIPTS).await;
    let source = source(&input, &unique("shared-group"), &id);
    let state = State {
        converted: converted.clone(),
        ..State::default()
    };
    let app = RustStream::new(AppInfo::new("shared", "0.0.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(state))
        .with_broker(KafkaBroker::new([url.clone()]), |b| {
            b.include(convert_and_answer.map_source(|_| source))
                .out(Conversions, pipeline(&id))
                .out_reply(pipeline(&id))
                .transform(EosReplies)
                .build()
        });

    let (mut slot_ids, mut receipt_ids) = (Vec::new(), Vec::new());
    let watch = async {
        seed(&broker, &input, &[chunk(1, 0, false)]).await;
        slot_ids = slot.ids(1, Duration::ZERO).await;
        receipt_ids = receipts.ids(1, Duration::ZERO).await;
        seed(&broker, &input, &[chunk(10, 0, true)]).await;
        slot_ids.extend(slot.ids(1, QUIET).await);
        receipt_ids.extend(receipts.ids(1, QUIET).await);
    };
    App::run_until(app, watch).await.expect("run");

    assert_eq!(slot_ids, [1, 10], "the slot");
    assert_eq!(receipt_ids, [1, 10], "the reply");
    drop((slot, receipts));
    broker.shutdown().await.expect("shutdown");
}

/// Two places naming one id with different settings stop the start, which names the id and the
/// setting.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_id_under_different_settings_is_refused_by_the_start() {
    let Some(url) = live::url("KAFKA_TEST_URL") else {
        return;
    };
    let (lefts, rights, id) = (
        unique("refused-left"),
        unique("refused-right"),
        unique("refused-pipeline"),
    );
    create_topic(&url, &lefts, 1).await;
    create_topic(&url, &rights, 1).await;

    let left_source = source(&lefts, &unique("refused-group"), &id);
    let right_source = source(&rights, &unique("refused-group"), &id);
    let app = RustStream::new(AppInfo::new("shared", "0.0.0"))
        .on_startup(|()| async { Ok::<_, Infallible>(State::default()) })
        .with_broker(KafkaBroker::new([url.clone()]), |b| {
            b.include(left.map_source(|_| left_source))
                .out_reply(pipeline(&id))
                .transform(EosReplies)
                .include(right.map_source(|_| right_source))
                .out_reply(pipeline(&id).commit_interval(Duration::from_millis(5)))
                .transform(EosReplies)
        });

    let refused = timeout(PROMPT, App::run_until(app, async {}))
        .await
        .expect("the start ends")
        .expect_err("two settings for one id");
    let refused = format!("{refused:?}");
    assert!(
        refused.contains(&id) && refused.contains("commit_interval"),
        "{refused}"
    );
}
