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
use rdkafka::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer as _};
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
    KafkaEosPublish, KafkaPublish, KafkaPublishSteps as _, KafkaTopic, StartOffset,
};
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;
use tokio::time::{sleep, timeout};

use crate::live::{self, create_topic, recreate_topic};
use crate::live_eos_retry::assert_fully_committed;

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
    /// Where the slot of the lagging group publishes.
    lagging: String,
    /// Told once the lagging group has published a chunk it goes on working on.
    published: Arc<Notify>,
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

#[subscriber(KafkaTopic)]
async fn keeping_up(
    chunk: &Chunk,
    ctx: &mut Context<'_, KafkaContext, State>,
    Ctx(position): Ctx<Position>,
    Out(conversions): Out<impl Publisher<Options = EosOptions>, Conversions>,
) -> HandlerOutcome {
    let sent = conversions
        .message(&Converted { id: chunk.id })
        .to(ctx.state().converted.as_str())
        .source(position)
        .publish()
        .await;
    if sent.is_err() {
        return HandlerOutcome::retry();
    }
    HandlerOutcome::ack()
}

#[subscriber(KafkaTopic)]
async fn lagging_behind(
    chunk: &Chunk,
    ctx: &mut Context<'_, KafkaContext, State>,
    Ctx(position): Ctx<Position>,
    Out(conversions): Out<impl Publisher<Options = EosOptions>, Conversions>,
) -> HandlerOutcome {
    let first = ctx.state().first(chunk.id);
    let sent = conversions
        .message(&Converted { id: chunk.id })
        .to(ctx.state().lagging.as_str())
        .source(position)
        .publish()
        .await;
    if chunk.work_ms > 0 && first {
        ctx.state().published.notify_one();
    }
    sleep(Duration::from_millis(chunk.work_ms)).await;
    if sent.is_err() || (first && chunk.fails) {
        return HandlerOutcome::retry();
    }
    HandlerOutcome::ack()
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
    seed_across(broker, topic, 1, chunks).await;
}

/// Deals the chunks out over the partitions in turn: the partitioner may leave one empty, and a
/// partition with no record never has an offset committed.
async fn seed_across(
    broker: &ConnectedKafkaBroker,
    topic: &str,
    partitions: i32,
    chunks: &[Chunk],
) {
    let seeder = KafkaPublish::default().pair(broker).await.expect("pair");
    for (chunk, partition) in chunks.iter().zip((0..partitions).cycle()) {
        seeder
            .message(chunk)
            .to(topic)
            .partition(partition)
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

/// Two groups read one topic on one id, one behind the other after a run without it. The lagging
/// one hands a chunk back while the other one settles past it: each group commits its own output
/// once, and its own offset.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn groups_at_different_offsets_each_commit_their_own_output_once() {
    let Some(url) = live::url("KAFKA_TEST_URL") else {
        return;
    };
    let (input, ahead_out, behind_out, id) = (
        unique("shared-grouped"),
        unique("shared-ahead-out"),
        unique("shared-behind-out"),
        unique("shared-pipeline"),
    );
    let (ahead_group, behind_group) = (unique("shared-ahead"), unique("shared-behind"));
    create_topic(&url, &input, 1).await;
    create_topic(&url, &ahead_out, 1).await;
    create_topic(&url, &behind_out, 1).await;

    let broker = KafkaBroker::new([url.clone()])
        .connect()
        .await
        .expect("connect");
    let mut ahead = Output::new(&broker, &ahead_out).await;
    let mut behind = Output::new(&broker, &behind_out).await;
    let state = State {
        converted: ahead_out.clone(),
        lagging: behind_out.clone(),
        ..State::default()
    };

    // The first run has the group that keeps up alone.
    let first_source = source(&input, &ahead_group, &id);
    let first_state = state.clone();
    let app = RustStream::new(AppInfo::new("shared", "0.0.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(first_state))
        .with_broker(KafkaBroker::new([url.clone()]), |b| {
            b.include(keeping_up.map_source(|_| first_source))
                .out(Conversions, pipeline(&id))
                .build()
        });
    let mut ahead_ids = Vec::new();
    let watch = async {
        // The first chunk holds the lagging group and fails its first try there.
        seed(
            &broker,
            &input,
            &[
                chunk(1, 2_500, true),
                chunk(2, 0, false),
                chunk(3, 0, false),
            ],
        )
        .await;
        ahead_ids = ahead.ids(3, Duration::ZERO).await;
    };
    App::run_until(app, watch).await.expect("the first run");

    let ahead_source = source(&input, &ahead_group, &id);
    let behind_source = source(&input, &behind_group, &id);
    let published = Arc::clone(&state.published);
    let app = RustStream::new(AppInfo::new("shared", "0.0.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(state))
        .with_broker(KafkaBroker::new([url.clone()]), |b| {
            b.include(keeping_up.map_source(|_| ahead_source))
                .out(Conversions, pipeline(&id))
                .build()
                .include(lagging_behind.map_source(|_| behind_source))
                .out(Conversions, pipeline(&id))
                .build()
        });
    let mut behind_ids = Vec::new();
    let watch = async {
        timeout(PROMPT, published.notified())
            .await
            .expect("the lagging group publishes");
        seed(&broker, &input, &[chunk(4, 0, false), chunk(5, 0, false)]).await;
        behind_ids = behind.ids(5, QUIET).await;
        ahead_ids.extend(ahead.ids(2, QUIET).await);
    };
    App::run_until(app, watch).await.expect("the second run");

    assert_eq!(ahead_ids, [1, 2, 3, 4, 5], "the group that keeps up");
    assert_eq!(behind_ids, [1, 2, 3, 4, 5], "the lagging group");
    assert_fully_committed(&url, &ahead_group, &input, 1);
    assert_fully_committed(&url, &behind_group, &input, 1);
    drop((ahead, behind));
    broker.shutdown().await.expect("shutdown");
}

/// One handler mounted twice in one group: the group's partitions are split between the two
/// subscriptions, and a third member that comes and goes moves them from one to the other while
/// windows are open.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_handler_mounted_twice_in_a_group_commits_every_output_once() {
    let Some(url) = live::url("KAFKA_TEST_URL") else {
        return;
    };
    let (input, output, id, group) = (
        unique("shared-split"),
        unique("shared-split-out"),
        unique("shared-pipeline"),
        unique("shared-split-group"),
    );
    create_topic(&url, &input, 3).await;
    create_topic(&url, &output, 1).await;

    let broker = KafkaBroker::new([url.clone()])
        .connect()
        .await
        .expect("connect");
    let mut read = Output::new(&broker, &output).await;
    let state = State {
        converted: output.clone(),
        lagging: output.clone(),
        ..State::default()
    };
    let published = Arc::clone(&state.published);
    let (first, second) = (source(&input, &group, &id), source(&input, &group, &id));
    let app = RustStream::new(AppInfo::new("shared", "0.0.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(state))
        .with_broker(KafkaBroker::new([url.clone()]), |b| {
            b.include(lagging_behind.map_source(|_| first))
                .out(Conversions, pipeline(&id))
                .build()
                .include(lagging_behind.map_source(|_| second))
                .out(Conversions, pipeline(&id))
                .build()
        });

    let chunks: Vec<_> = (1..=30).map(|id| chunk(id, 200, false)).collect();
    let mut ids = Vec::new();
    let watch = async {
        seed_across(&broker, &input, 3, &chunks).await;
        // Both subscriptions are in, and a window holds what they published.
        for _ in 0..2 {
            timeout(PROMPT, published.notified())
                .await
                .expect("a chunk is published");
        }
        // Sorts after the two subscriptions, so the range assignment hands it the last
        // partition and moves one from the first subscription to the second.
        let visitor: BaseConsumer = ClientConfig::new()
            .set("bootstrap.servers", &url)
            .set("group.id", &group)
            .set("client.id", "zzz-visitor")
            .set("enable.auto.commit", "false")
            .create()
            .expect("visitor");
        visitor.subscribe(&[&input]).expect("join the group");
        timeout(PROMPT, async {
            while visitor.assignment().expect("assignment").count() == 0 {
                drop(visitor.poll(Duration::ZERO));
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the visitor is assigned");
        drop(visitor);
        ids = read.ids(30, QUIET).await;
    };
    App::run_until(app, watch).await.expect("run");

    assert_eq!(ids, (1..=30).collect::<Vec<_>>());
    assert_fully_committed(&url, &group, &input, 3);
    drop(read);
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
