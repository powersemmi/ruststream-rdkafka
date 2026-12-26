//! A batch's result inside an exactly-once pipeline, against a real cluster: the window it was
//! published into aborts, and every input of the batch is converted again, whichever of them the
//! publish named.
//!
//! ```text
//! just brokers-up
//! KAFKA_TEST_URL=127.0.0.1:9092 cargo test --test suite live_eos_batch:: -- --test-threads=1
//! ```

use std::convert::Infallible;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::StreamExt;
use ruststream::runtime::{
    App, AppInfo, Ctx, HandlerOutcome, Out, PublishExt as _, RustStream, SubscriberSettings as _,
};
use ruststream::{
    Broker, ConnectedBroker, IncomingMessage, OutSlot, Outgoing, PublishPolicy, Publisher, Settle,
    Subscriber, nonzero, subscriber,
};
use ruststream_rdkafka::context::keys::Position;
use ruststream_rdkafka::context::{KafkaBatchContext, KafkaContext};
use ruststream_rdkafka::{
    Commit, EosOptions, EosPublishSteps as _, KafkaBroker, KafkaEosPublish, KafkaPublish,
    KafkaPublishSteps as _, KafkaSubscriber, KafkaTopic, StartOffset,
};
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;
use tokio::time::{sleep, timeout};

use crate::live::{self, create_topic};
use crate::live_eos_commit::unique;
use crate::live_eos_retry::assert_fully_committed;

/// How long a run may take, start of the group included.
const PROMPT: Duration = Duration::from_secs(30);

/// How long the output is watched for a duplicate once it is complete.
const QUIET: Duration = Duration::from_secs(5);

/// Long enough for the delivery that aborts to publish into the batch's window.
const INTERVAL: Duration = Duration::from_secs(2);

/// How long the first record's handler keeps its subscription, so the consumer has fetched
/// everything seeded meanwhile by the time it is asked for the next batch.
const FETCHED: Duration = Duration::from_secs(3);

/// The record that keeps the subscription busy, which publishes nothing.
const GATE: u64 = 0;

/// One input, naming its partition.
#[derive(Debug, Serialize, Deserialize, Outgoing)]
struct Input {
    id: u64,
    partition: i32,
}

#[derive(Debug, Serialize, Deserialize, Outgoing)]
struct Merged {
    ids: Vec<u64>,
}

#[derive(OutSlot)]
#[publishes(Merged)]
struct Merges;

#[derive(Clone)]
struct Meeting {
    input: String,
    output: String,
    group: String,
    batches: Arc<Mutex<Vec<Vec<i32>>>>,
    gate_running: Arc<Notify>,
    published: Arc<Notify>,
    poison_tries: Arc<AtomicU32>,
}

#[subscriber(KafkaTopic)]
async fn merge(
    inputs: &[Input],
    ctx: &mut Context<'_, KafkaBatchContext, Meeting>,
    Out(merges): Out<impl Publisher<Options = EosOptions>, Merges>,
) -> HandlerOutcome {
    // An aborted window can deliver the gate again, at the head of a batch of the others.
    if inputs.iter().all(|input| input.id == GATE) {
        ctx.state().gate_running.notify_one();
        sleep(FETCHED).await;
        return HandlerOutcome::ack();
    }
    ctx.state()
        .batches
        .lock()
        .expect("batches mutex poisoned")
        .push(inputs.iter().map(|input| input.partition).collect());
    let merged = Merged {
        ids: inputs
            .iter()
            .map(|input| input.id)
            .filter(|&id| id != GATE)
            .collect(),
    };
    let sent = merges
        .message(&merged)
        .to(ctx.state().output.as_str())
        .source(ctx.context(Position))
        .publish()
        .await;
    if sent.is_err() {
        return HandlerOutcome::retry();
    }
    ctx.state().published.notify_one();
    HandlerOutcome::ack()
}

/// Publishes into the batch's window after the batch did, and asks to come back.
#[subscriber(KafkaTopic)]
async fn poison(
    input: &Input,
    ctx: &mut Context<'_, KafkaContext, Meeting>,
    Ctx(position): Ctx<Position>,
    Out(merges): Out<impl Publisher<Options = EosOptions>, Merges>,
) -> HandlerOutcome {
    let earlier = ctx.state().poison_tries.fetch_add(1, Ordering::SeqCst);
    if earlier == 0 {
        ctx.state().published.notified().await;
        // The batch settles right after its publish, well within this.
        sleep(Duration::from_millis(200)).await;
    }
    let sent = merges
        .message(&Merged {
            ids: vec![input.id],
        })
        .to(format!("{}-side", ctx.state().output))
        .source(position)
        .publish()
        .await;
    if earlier == 0 || sent.is_err() {
        return HandlerOutcome::retry();
    }
    HandlerOutcome::ack()
}

/// Reads the merged results until every input is in one, then a while longer for a duplicate.
async fn read_merged(reader: &mut KafkaSubscriber, ids: &mut Vec<u64>) {
    let mut stream = Box::pin(reader.stream());
    let mut read = async || {
        let delivery = stream
            .next()
            .await
            .expect("the stream does not end")
            .expect("the output is readable");
        let merged: Merged = serde_json::from_slice(delivery.payload()).expect("an output decodes");
        delivery.ack().await.expect("ack the output");
        ids.extend(merged.ids);
        ids.len()
    };
    // A run that loses an input never gets here: the comparison names what is missing.
    let _ = timeout(PROMPT, async { while read().await < 4 {} }).await;
    let _ = timeout(QUIET, async {
        loop {
            read().await;
        }
    })
    .await;
}

/// The two subscriptions of one pipeline: the batched one over `input`, the poison over `side`.
fn merger_app(url: &str, side: &str, meeting: Meeting) -> impl App {
    let pipeline = unique("batch-pipeline");
    let subscription = |topic: &str, group: String| {
        KafkaTopic::new(topic)
            .group(group)
            .start(StartOffset::Earliest)
            .commit(Commit::Transactional(pipeline.clone()))
    };
    let batched = subscription(&meeting.input, meeting.group.clone());
    let poisoned = subscription(side, unique("batch-side-group"));
    let policy = KafkaEosPublish::new(pipeline).commit_interval(INTERVAL);
    RustStream::new(AppInfo::new("merger", "0.0.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(meeting))
        .with_broker(KafkaBroker::new([url.to_owned()]), |b| {
            b.include(merge.map_source(|_| batched).batch(nonzero!(16)))
                .out(Merges, policy.clone())
                .build()
                .include(poison.map_source(|_| poisoned))
                .out(Merges, policy)
                .build()
        })
}

/// The batch publishes on behalf of one partition's record and settles both; the window then
/// aborts, and the other partition's records are converted again too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_aborted_window_converts_every_partition_of_a_batch_again() {
    let Some(url) = live::url("KAFKA_TEST_URL") else {
        return;
    };
    let (input, side, output) = (
        unique("batch-in"),
        unique("batch-side"),
        unique("batch-out"),
    );
    let group = unique("batch-group");
    create_topic(&url, &input, 2).await;
    create_topic(&url, &side, 1).await;
    create_topic(&url, &output, 1).await;
    create_topic(&url, &format!("{output}-side"), 1).await;

    let broker = KafkaBroker::new([url.clone()])
        .connect()
        .await
        .expect("connect");
    let seeder = KafkaPublish::default().pair(&broker).await.expect("pair");
    let seed = async |topic: &str, id: u64, partition: i32| {
        seeder
            .message(&Input { id, partition })
            .to(topic)
            .partition(partition)
            .publish()
            .await
            .map_err(|err| err.to_string())
            .expect("seed the input");
    };
    seed(&input, GATE, 0).await;
    seed(&side, 100, 0).await;
    let mut reader = broker
        .subscribe_with(
            KafkaTopic::new(&output)
                .group(unique("batch-reader"))
                .start(StartOffset::Earliest)
                .commit(Commit::Tracked),
        )
        .await
        .expect("subscribe the output");

    let meeting = Meeting {
        input: input.clone(),
        output: output.clone(),
        group: group.clone(),
        batches: Arc::default(),
        gate_running: Arc::default(),
        published: Arc::default(),
        poison_tries: Arc::default(),
    };
    let app = merger_app(&url, &side, meeting.clone());

    let mut ids: Vec<u64> = Vec::new();
    let watch = async {
        timeout(PROMPT, meeting.gate_running.notified())
            .await
            .expect("the first record arrives");
        for (id, partition) in [(1, 0), (2, 1), (3, 0), (4, 1)] {
            seed(&input, id, partition).await;
        }
        read_merged(&mut reader, &mut ids).await;
    };
    App::run_until(app, watch).await.expect("run");

    assert!(
        meeting.poison_tries.load(Ordering::SeqCst) >= 2,
        "the poison aborted the window and was tried again"
    );
    let batches = meeting
        .batches
        .lock()
        .expect("batches mutex poisoned")
        .clone();
    assert!(batches.len() > 1, "a second batch came: {batches:?}");
    let first = &batches[0];
    assert!(
        first.contains(&0) && first.contains(&1),
        "one batch of both partitions: {first:?}"
    );
    ids.sort_unstable();
    assert_eq!(ids, [1, 2, 3, 4], "every input is converted exactly once");
    assert_fully_committed(&url, &group, &input, 2);
    drop(reader);
    broker.shutdown().await.expect("shutdown");
}
