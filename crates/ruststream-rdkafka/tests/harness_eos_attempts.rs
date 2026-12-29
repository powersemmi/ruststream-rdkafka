//! What `retry()` does to a record of an exactly-once subscription, under `TestApp`: the record
//! itself comes back with its attempt counted, no copy is made, and each input has one result.

#![cfg(feature = "testing")]

use std::collections::HashMap;
use std::convert::Infallible;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ruststream::Buffered;
use ruststream::runtime::{
    AppInfo, Ctx, HandlerOutcome, Out, RETRY_COUNT_HEADER, RustStream, SubscriberSettings as _,
};
use ruststream::testing::TestApp;
use ruststream::{OutSlot, Outgoing, Publisher, nonzero, subscriber};
use ruststream_rdkafka::context::keys::Position;
use ruststream_rdkafka::context::{KafkaBatchContext, KafkaContext};
use ruststream_rdkafka::{
    Commit, EosOptions, EosPublishSteps as _, EosReplies, KafkaBroker, KafkaEosPublish, KafkaTopic,
};
use serde::{Deserialize, Serialize};
use tokio::time::{sleep, timeout};

const PIPELINE: &str = "attempts-1";
const INPUT: &str = "attempts-in";
const OUTPUT: &str = "attempts-out";
const DEAD: &str = "attempts-dead";

fn broker() -> KafkaBroker {
    KafkaBroker::new(["kafka:9092"]).default_group("svc")
}

fn eos() -> KafkaEosPublish {
    KafkaEosPublish::new(PIPELINE)
}

/// What one try of a record answers.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
enum Answer {
    #[default]
    Ack,
    Retry,
    Later,
    Drop,
}

/// A record and what each try of it does; the last entry repeats.
#[derive(Debug, Clone, Default, Serialize, Deserialize, Outgoing)]
struct Chunk {
    id: u64,
    tries: Vec<Try>,
    /// Bytes that make the record, and so its dead letter, large.
    #[serde(default)]
    pad: String,
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize)]
struct Try {
    publish: Publish,
    answer: Answer,
    /// How long the handler takes before its publish.
    work_ms: u64,
    /// How long the handler takes between its publish and its answer.
    think_ms: u64,
    /// Publishes once more before answering.
    again: bool,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
enum Publish {
    #[default]
    No,
    Yes,
    /// Too large for the cluster, so the publish fails.
    Refused,
}

const fn attempt(publish: Publish, answer: Answer) -> Try {
    Try {
        publish,
        answer,
        work_ms: 0,
        think_ms: 0,
        again: false,
    }
}

#[derive(Debug, Serialize, Deserialize, Outgoing)]
struct Converted {
    id: u64,
    pad: String,
}

#[derive(OutSlot)]
#[publishes(Converted)]
struct Conversions;

/// The attempt header each call saw, by input.
#[derive(Clone, Default)]
struct Calls(
    Arc<Mutex<HashMap<u64, Vec<String>>>>,
    /// The inputs whose second publish was refused as superseded.
    Arc<Mutex<Vec<u64>>>,
);

/// A run that never ends is cut here: past it a record is acknowledged.
const CALLS_LIMIT: usize = 12;

impl Calls {
    /// Notes a call and says which try of the record it is.
    fn note(&self, id: u64, header: Option<&str>) -> usize {
        let header = header.unwrap_or("").to_owned();
        let mut calls = self.0.lock().expect("calls mutex poisoned");
        let of = calls.entry(id).or_default();
        of.push(header);
        let nth = of.len() - 1;
        drop(calls);
        nth
    }

    fn of(&self, id: u64) -> Vec<String> {
        let calls = self.0.lock().expect("calls mutex poisoned");
        calls.get(&id).cloned().unwrap_or_default()
    }
}

fn answer(answer: Answer) -> HandlerOutcome {
    match answer {
        Answer::Ack => HandlerOutcome::ack(),
        Answer::Retry => HandlerOutcome::retry(),
        Answer::Later => HandlerOutcome::retry_after(Duration::from_secs(1)),
        Answer::Drop => HandlerOutcome::drop(),
    }
}

/// Publishes what the try says, then answers it; a refused publish is retried.
#[subscriber(KafkaTopic::new(INPUT).commit(Commit::Transactional(PIPELINE.to_owned())))]
async fn convert(
    chunk: &Chunk,
    ctx: &mut Context<'_, KafkaContext, Calls>,
    Ctx(position): Ctx<Position>,
    Out(conversions): Out<impl Publisher<Options = EosOptions>, Conversions>,
) -> HandlerOutcome {
    let header = ctx.headers().get_str(RETRY_COUNT_HEADER);
    let n = ctx.state().note(chunk.id, header);
    if n >= CALLS_LIMIT {
        return HandlerOutcome::ack();
    }
    let this = chunk.tries.get(n).or_else(|| chunk.tries.last()).copied();
    let this = this.unwrap_or_default();
    sleep(Duration::from_millis(this.work_ms)).await;
    let failed = if this.publish == Publish::No {
        false
    } else {
        let pad = if this.publish == Publish::Refused {
            "x".repeat(2_000_000)
        } else {
            String::new()
        };
        conversions
            .message(&Converted { id: chunk.id, pad })
            .to(OUTPUT)
            .source(position.clone())
            .publish()
            .await
            .is_err()
    };
    sleep(Duration::from_millis(this.think_ms)).await;
    if this.again {
        let second = conversions
            .message(&Converted {
                id: chunk.id,
                pad: String::new(),
            })
            .to(OUTPUT)
            .source(position)
            .publish()
            .await;
        if second.is_err_and(|err| err.to_string().contains("superseded by its replay")) {
            let superseded = &ctx.state().1;
            superseded
                .lock()
                .expect("calls mutex poisoned")
                .push(chunk.id);
        }
    }
    if failed && this.answer != Answer::Drop {
        return HandlerOutcome::retry();
    }
    answer(this.answer)
}

macro_rules! service {
    ($calls:ident, |$b:ident| $mount:expr) => {{
        let state = $calls.clone();
        let app = RustStream::new(AppInfo::new("svc", "0.1.0"))
            .on_startup(move |()| async move { Ok::<_, Infallible>(state) })
            .with_broker(broker(), |$b| $mount);
        TestApp::start(app).await.expect("start")
    }};
}

/// Publishes the seeds, lets the service run, and says nothing hung.
macro_rules! seed {
    ($tb:ident, $($chunk:expr),+) => {{
        let kafka = $tb.broker::<KafkaBroker>();
        let chunks = [$($chunk),+];
        let seeded = futures::future::join_all(
            chunks
                .iter()
                .map(|chunk| kafka.message(chunk).to(INPUT).publish()),
        );
        for sent in timeout(Duration::from_secs(300), seeded)
            .await
            .expect("the run settles")
        {
            sent.expect("publish");
        }
        $tb.advance(Duration::from_secs(10)).await.expect("advance");
    }};
}

fn chunk(id: u64, tries: &[Try]) -> Chunk {
    Chunk {
        id,
        tries: tries.to_vec(),
        pad: String::new(),
    }
}

/// The ids of the committed results.
macro_rules! results {
    ($tb:ident) => {{
        let mut ids: Vec<u64> = $tb
            .broker::<KafkaBroker>()
            .published::<Converted>(OUTPUT)
            .decoded()
            .iter()
            .map(|converted| converted.id)
            .collect();
        ids.sort_unstable();
        ids
    }};
}

/// How many records the input topic holds: the seeds and every copy.
macro_rules! input_records {
    ($tb:ident) => {
        $tb.broker::<KafkaBroker>()
            .published::<Chunk>(INPUT)
            .decoded()
            .len()
    };
}

macro_rules! dead_letters {
    ($tb:ident) => {
        $tb.broker::<KafkaBroker>()
            .published::<Chunk>(DEAD)
            .decoded()
            .len()
    };
}

const PLAIN_RETRY: [Try; 2] = [
    attempt(Publish::Yes, Answer::Retry),
    attempt(Publish::Yes, Answer::Ack),
];

#[tokio::test(start_paused = true)]
async fn a_retry_with_nothing_declared_brings_the_record_back_with_its_count() {
    let calls = Calls::default();
    let tb = service!(calls, |b| b
        .include(convert)
        .out(Conversions, eos())
        .build());
    seed!(tb, chunk(1, &PLAIN_RETRY));
    assert_eq!(calls.of(1), ["", "1"]);
    assert_eq!(results!(tb), [1]);
    assert_eq!(input_records!(tb), 1);
    tb.shutdown().await.expect("shutdown");
}

#[tokio::test(start_paused = true)]
async fn a_capped_retry_after_a_publish_has_one_result() {
    let calls = Calls::default();
    let tb = service!(calls, |b| b
        .include(convert)
        .out(Conversions, eos())
        .max_attempts(nonzero!(3u32))
        .build());
    seed!(tb, chunk(1, &PLAIN_RETRY));
    assert_eq!(calls.of(1), ["", "1"]);
    assert_eq!(results!(tb), [1]);
    assert_eq!(input_records!(tb), 1);
    tb.shutdown().await.expect("shutdown");
}

/// A delayed retry is a copy published outside the window, so the first result stays.
#[tokio::test(start_paused = true)]
async fn a_delayed_retry_after_a_publish_doubles_the_result() {
    let calls = Calls::default();
    let tb = service!(calls, |b| b
        .include(convert)
        .out(Conversions, eos())
        .build());
    seed!(
        tb,
        chunk(
            1,
            &[
                attempt(Publish::Yes, Answer::Later),
                attempt(Publish::Yes, Answer::Ack)
            ]
        )
    );
    assert_eq!(calls.of(1), ["", "1"]);
    assert_eq!(results!(tb), [1, 1]);
    assert_eq!(input_records!(tb), 2);
    tb.shutdown().await.expect("shutdown");
}

#[tokio::test(start_paused = true)]
async fn a_publish_that_fails_once_under_a_cap_has_one_result() {
    let calls = Calls::default();
    let tb = service!(calls, |b| b
        .include(convert)
        .out(Conversions, eos())
        .max_attempts(nonzero!(3u32))
        .build());
    seed!(
        tb,
        chunk(
            1,
            &[
                attempt(Publish::Refused, Answer::Ack),
                attempt(Publish::Yes, Answer::Ack)
            ]
        )
    );
    assert_eq!(calls.of(1), ["", "1"]);
    assert_eq!(results!(tb), [1]);
    assert_eq!(input_records!(tb), 1);
    tb.shutdown().await.expect("shutdown");
}

/// The handler answers after the window has already taken the partition back.
#[tokio::test(start_paused = true)]
async fn a_retry_answered_after_the_rewind_is_counted() {
    let calls = Calls::default();
    let tb = service!(calls, |b| b
        .include(convert)
        .out(Conversions, eos())
        .max_attempts(nonzero!(3u32))
        .build());
    let refused = Try {
        think_ms: 1_000,
        ..attempt(Publish::Refused, Answer::Ack)
    };
    seed!(tb, chunk(1, &[refused, attempt(Publish::Yes, Answer::Ack)]));
    assert_eq!(calls.of(1), ["", "1"]);
    assert_eq!(results!(tb), [1]);
    assert_eq!(input_records!(tb), 1);
    tb.shutdown().await.expect("shutdown");
}

/// At the cap with nowhere to send it, a record whose publish failed is given up: its window
/// aborts, and the replay passes over it.
#[tokio::test(start_paused = true)]
async fn a_publish_that_always_fails_is_given_up_at_the_cap() {
    let calls = Calls::default();
    let tb = service!(calls, |b| b
        .include(convert)
        .out(Conversions, eos())
        .max_attempts(nonzero!(3u32))
        .build());
    seed!(tb, chunk(1, &[attempt(Publish::Refused, Answer::Ack)]));
    assert_eq!(calls.of(1), ["", "1", "2"]);
    assert_eq!(results!(tb), Vec::<u64>::new());
    assert_eq!(input_records!(tb), 1);
    tb.shutdown().await.expect("shutdown");
}

const FAILED_DROP: Try = attempt(Publish::Refused, Answer::Drop);

/// `drop()` after a refused publish gives the record up, and the records behind it go on.
#[tokio::test(start_paused = true)]
async fn a_drop_after_a_failed_publish_is_not_read_again() {
    let calls = Calls::default();
    let tb = service!(calls, |b| b
        .include(convert)
        .out(Conversions, eos())
        .build());
    seed!(
        tb,
        chunk(1, &[FAILED_DROP]),
        chunk(2, &[attempt(Publish::Yes, Answer::Ack)])
    );
    assert_eq!(calls.of(1), [""]);
    assert_eq!(results!(tb), [2]);
    assert_eq!(input_records!(tb), 2);
    tb.shutdown().await.expect("shutdown");
}

/// The answer comes long after the abort took the partition back.
#[tokio::test(start_paused = true)]
async fn a_drop_answered_after_the_rewind_is_not_read_again() {
    let calls = Calls::default();
    let tb = service!(calls, |b| b
        .include(convert)
        .out(Conversions, eos())
        .build());
    let late = Try {
        think_ms: 1_000,
        ..FAILED_DROP
    };
    seed!(tb, chunk(1, &[late]));
    assert_eq!(calls.of(1), [""]);
    assert_eq!(results!(tb), Vec::<u64>::new());
    tb.shutdown().await.expect("shutdown");
}

/// A neighbour in the window whose publish went well has one result, however the window of the
/// given-up record ended.
#[tokio::test(start_paused = true)]
async fn workers_give_one_record_up_and_keep_the_other() {
    let calls = Calls::default();
    let tb = service!(calls, |b| b
        .include(convert.workers(nonzero!(4)))
        .out(Conversions, eos())
        .build());
    seed!(
        tb,
        chunk(1, &[attempt(Publish::Yes, Answer::Ack)]),
        chunk(
            2,
            &[Try {
                work_ms: 5,
                ..FAILED_DROP
            }]
        )
    );
    assert_eq!(calls.of(2), [""]);
    assert_eq!(results!(tb), [1]);
    tb.shutdown().await.expect("shutdown");
}

/// A neighbour's later abort voids the window that passed over the given-up record, so it may
/// run again. It ends given up again.
#[tokio::test(start_paused = true)]
async fn a_later_abort_may_run_a_given_up_record_again() {
    let calls = Calls::default();
    let tb = service!(calls, |b| b
        .include(convert)
        .out(Conversions, eos())
        .build());
    let failing_once = [
        attempt(Publish::Yes, Answer::Ack),
        attempt(Publish::Refused, Answer::Ack),
        attempt(Publish::Yes, Answer::Ack),
    ];
    seed!(tb, chunk(1, &[FAILED_DROP]), chunk(2, &failing_once));
    let given_up = calls.of(1);
    assert_eq!(given_up, ["", ""], "{:?}", calls.of(2));
    assert_eq!(results!(tb), [2]);
    tb.shutdown().await.expect("shutdown");
}

/// With every publish good a `drop()` keeps its output, and the window keeps the record.
#[tokio::test(start_paused = true)]
async fn a_drop_after_a_good_publish_keeps_its_output() {
    let calls = Calls::default();
    let tb = service!(calls, |b| b
        .include(convert)
        .out(Conversions, eos())
        .build());
    seed!(tb, chunk(1, &[attempt(Publish::Yes, Answer::Drop)]));
    assert_eq!(calls.of(1), [""]);
    assert_eq!(results!(tb), [1]);
    tb.shutdown().await.expect("shutdown");
}

/// A publish refused only because a neighbour's abort superseded the delivery gives nothing up:
/// the replay brings the record.
#[tokio::test(start_paused = true)]
async fn a_drop_after_a_superseded_refusal_reads_the_record_again() {
    let calls = Calls::default();
    let tb = service!(calls, |b| b
        .include(convert.workers(nonzero!(2)))
        .out(Conversions, eos())
        .build());
    let superseded = Try {
        work_ms: 20,
        ..attempt(Publish::Yes, Answer::Drop)
    };
    seed!(
        tb,
        chunk(1, &[superseded, attempt(Publish::Yes, Answer::Ack)]),
        chunk(
            2,
            &[
                // Keeps its worker past the answer of record 1, so the replay waits for it.
                Try {
                    work_ms: 5,
                    think_ms: 100,
                    ..attempt(Publish::Refused, Answer::Ack)
                },
                attempt(Publish::Yes, Answer::Ack)
            ]
        )
    );
    assert_eq!(calls.of(1), ["", ""]);
    assert_eq!(results!(tb), [1, 2]);
    tb.shutdown().await.expect("shutdown");
}

#[tokio::test(start_paused = true)]
async fn a_neighbours_failure_raises_nobodys_count() {
    let calls = Calls::default();
    let tb = service!(calls, |b| b
        .include(convert)
        .out(Conversions, eos())
        .max_attempts(nonzero!(3u32))
        .build());
    seed!(
        tb,
        chunk(1, &[attempt(Publish::Yes, Answer::Ack)]),
        chunk(
            2,
            &[
                attempt(Publish::Refused, Answer::Ack),
                attempt(Publish::Yes, Answer::Ack)
            ]
        )
    );
    assert!(
        calls.of(1).iter().all(String::is_empty),
        "{:?}",
        calls.of(1)
    );
    assert_eq!(calls.of(2), ["", "1"]);
    assert_eq!(results!(tb), [1, 2]);
    assert_eq!(input_records!(tb), 2);
    tb.shutdown().await.expect("shutdown");
}

#[tokio::test(start_paused = true)]
async fn a_delayed_retry_after_a_retry_keeps_the_count() {
    let calls = Calls::default();
    let tb = service!(calls, |b| b
        .include(convert)
        .out(Conversions, eos())
        .max_attempts(nonzero!(5u32))
        .build());
    seed!(
        tb,
        chunk(
            1,
            &[
                attempt(Publish::No, Answer::Retry),
                attempt(Publish::No, Answer::Later),
                attempt(Publish::Yes, Answer::Ack)
            ]
        )
    );
    assert_eq!(calls.of(1), ["", "1", "2"]);
    assert_eq!(results!(tb), [1]);
    assert_eq!(input_records!(tb), 2);
    tb.shutdown().await.expect("shutdown");
}

#[tokio::test(start_paused = true)]
async fn workers_count_each_record_of_their_own() {
    let calls = Calls::default();
    let tb = service!(calls, |b| b
        .include(convert.workers(nonzero!(2)))
        .out(Conversions, eos())
        .max_attempts(nonzero!(3u32))
        .build());
    // Neither publishes on its first try, so neither has a window to abort under the other.
    let tries = [attempt(Publish::No, Answer::Retry), PLAIN_RETRY[1]];
    seed!(tb, chunk(1, &tries), chunk(2, &tries));
    assert_eq!(calls.of(1), ["", "1"]);
    assert_eq!(calls.of(2), ["", "1"]);
    assert_eq!(results!(tb), [1, 2]);
    assert_eq!(input_records!(tb), 2);
    tb.shutdown().await.expect("shutdown");
}

/// A destination without a cap takes a retried record at once.
#[tokio::test(start_paused = true)]
async fn a_dead_letter_without_a_cap_takes_the_first_retry() {
    let calls = Calls::default();
    let tb = service!(calls, |b| b
        .include(convert)
        .out(Conversions, eos())
        .dead_letter(DEAD)
        .build());
    seed!(tb, chunk(1, &PLAIN_RETRY));
    assert_eq!(calls.of(1), [""]);
    assert_eq!(results!(tb), [1]);
    assert_eq!(dead_letters!(tb), 1);
    assert_eq!(input_records!(tb), 1);
    tb.shutdown().await.expect("shutdown");
}

/// The ids of each batch the handler was called with.
#[derive(Clone, Default)]
struct Batches(Arc<Mutex<Vec<Vec<u64>>>>);

impl Batches {
    /// Notes a call and says which one it is.
    fn note(&self, inputs: &[Chunk]) -> usize {
        let ids = inputs.iter().map(|chunk| chunk.id).collect();
        let mut batches = self.0.lock().expect("batches mutex poisoned");
        batches.push(ids);
        let nth = batches.len() - 1;
        drop(batches);
        nth
    }

    fn calls(&self) -> Vec<Vec<u64>> {
        self.0.lock().expect("batches mutex poisoned").clone()
    }
}

/// Publishes one result per record, and on its first call retries the records of even id.
#[subscriber(KafkaTopic::new(INPUT).commit(Commit::Transactional(PIPELINE.to_owned())))]
async fn merge_mixed(
    inputs: &[Chunk],
    ctx: &mut Context<'_, KafkaBatchContext, Batches>,
    Out(conversions): Out<impl Publisher<Options = EosOptions>, Conversions>,
) -> Vec<HandlerOutcome> {
    let call = ctx.state().note(inputs);
    let position = ctx.context(Position);
    for chunk in inputs {
        conversions
            .message(&Converted {
                id: chunk.id,
                pad: String::new(),
            })
            .to(OUTPUT)
            .source(position.clone())
            .publish()
            .await
            .expect("publish");
    }
    inputs
        .iter()
        .map(|chunk| {
            if call == 0 && chunk.id % 2 == 0 {
                HandlerOutcome::retry()
            } else {
                HandlerOutcome::ack()
            }
        })
        .collect()
}

/// Publishes one result per record, and on its first call retries the whole batch.
#[subscriber(KafkaTopic::new(INPUT).commit(Commit::Transactional(PIPELINE.to_owned())))]
async fn merge_retried(
    inputs: &[Chunk],
    ctx: &mut Context<'_, KafkaBatchContext, Batches>,
    Out(conversions): Out<impl Publisher<Options = EosOptions>, Conversions>,
) -> HandlerOutcome {
    let call = ctx.state().note(inputs);
    let position = ctx.context(Position);
    for chunk in inputs {
        let sent = conversions
            .message(&Converted {
                id: chunk.id,
                pad: String::new(),
            })
            .to(OUTPUT)
            .source(position.clone())
            .publish()
            .await;
        if sent.is_err() {
            return HandlerOutcome::retry();
        }
    }
    if call == 0 {
        return HandlerOutcome::retry();
    }
    HandlerOutcome::ack()
}

/// Publishes once more than the cluster takes on its first call, then answers `drop()` for the
/// records whose first try says so and `retry()` for the rest; later calls publish and
/// acknowledge.
#[subscriber(KafkaTopic::new(INPUT).commit(Commit::Transactional(PIPELINE.to_owned())))]
async fn merge_dropping(
    inputs: &[Chunk],
    ctx: &mut Context<'_, KafkaBatchContext, Batches>,
    Out(conversions): Out<impl Publisher<Options = EosOptions>, Conversions>,
) -> Vec<HandlerOutcome> {
    let call = ctx.state().note(inputs);
    let position = ctx.context(Position);
    if call == 0 {
        let too_large = Converted {
            id: 0,
            pad: "x".repeat(2_000_000),
        };
        let sent = conversions
            .message(&too_large)
            .to(OUTPUT)
            .source(position.clone())
            .publish()
            .await;
        assert!(sent.is_err(), "the cluster takes no record this large");
        return inputs
            .iter()
            .map(|chunk| match chunk.tries.first() {
                Some(first) if first.answer == Answer::Drop => HandlerOutcome::drop(),
                _ => HandlerOutcome::retry(),
            })
            .collect();
    }
    for chunk in inputs {
        conversions
            .message(&Converted {
                id: chunk.id,
                pad: String::new(),
            })
            .to(OUTPUT)
            .source(position.clone())
            .publish()
            .await
            .expect("publish");
    }
    inputs.iter().map(|_| HandlerOutcome::ack()).collect()
}

/// Runs [`merge_dropping`] over `chunks`, answering with the calls and the results.
macro_rules! dropping_batches {
    ($($chunk:expr),+) => {{
        let batches = Batches::default();
        let tb = service!(batches, |b| b
            .include(merge_dropping.batch(nonzero!(8)))
            .out(Conversions, eos())
            .build());
        seed!(tb, $($chunk),+);
        let results = results!(tb);
        tb.shutdown().await.expect("shutdown");
        (batches.calls(), results)
    }};
}

/// The replay's batch passes over the record given up, at its head and between others, and hands
/// the rest.
#[tokio::test(start_paused = true)]
async fn a_batch_replay_passes_over_the_records_given_up() {
    let kept = |id| chunk(id, &[attempt(Publish::No, Answer::Retry)]);
    let dropped = |id| chunk(id, &[FAILED_DROP]);
    let (calls, results) = dropping_batches!(dropped(1), kept(2), dropped(3), kept(4));
    assert_eq!(calls, [vec![1, 2, 3, 4], vec![2, 4]]);
    assert_eq!(results, [2, 4]);
}

/// A batch given up whole is no empty batch: the handler is not called again.
#[tokio::test(start_paused = true)]
async fn a_batch_given_up_whole_is_not_handed_again() {
    let dropped = |id| chunk(id, &[FAILED_DROP]);
    let (calls, results) = dropping_batches!(dropped(1), dropped(2));
    assert_eq!(calls, [vec![1, 2]]);
    assert_eq!(results, Vec::<u64>::new());
}

macro_rules! batch_of_eight {
    ($mount:expr) => {{
        let batches = Batches::default();
        let tb = service!(batches, |b| b
            .include($mount)
            .out(Conversions, eos())
            .max_attempts(nonzero!(3u32))
            .build());
        let chunks: [Chunk; 8] = std::array::from_fn(|i| chunk(i as u64 + 1, &[]));
        let [a, b, c, d, e, f, g, h] = chunks;
        seed!(tb, a, b, c, d, e, f, g, h);
        (tb, batches)
    }};
}

#[tokio::test(start_paused = true)]
async fn a_retried_capped_batch_makes_no_copy() {
    let (tb, batches) = batch_of_eight!(merge_retried.batch(nonzero!(8)));
    assert_eq!(
        results!(tb),
        [1, 2, 3, 4, 5, 6, 7, 8],
        "{:?}",
        batches.calls()
    );
    assert_eq!(input_records!(tb), 8);
    tb.shutdown().await.expect("shutdown");
}

#[tokio::test(start_paused = true)]
async fn a_retried_record_of_a_capped_batch_makes_no_copy() {
    let (tb, batches) = batch_of_eight!(merge_mixed.batch(nonzero!(8)));
    assert_eq!(
        results!(tb),
        [1, 2, 3, 4, 5, 6, 7, 8],
        "{:?}",
        batches.calls()
    );
    assert_eq!(input_records!(tb), 8);
    tb.shutdown().await.expect("shutdown");
}

#[tokio::test(start_paused = true)]
async fn a_retried_record_of_a_buffered_batch_makes_no_copy() {
    let (tb, batches) = batch_of_eight!(merge_retried.map_source(Buffered::new).batch(nonzero!(8)));
    assert_eq!(
        results!(tb),
        [1, 2, 3, 4, 5, 6, 7, 8],
        "{:?}",
        batches.calls()
    );
    assert_eq!(input_records!(tb), 8);
    tb.shutdown().await.expect("shutdown");
}

/// How often the reply handler ran, with the header each call saw.
#[subscriber(
    KafkaTopic::new(INPUT).commit(Commit::Transactional(PIPELINE.to_owned())),
    reply(OUTPUT)
)]
async fn convert_reply(
    chunk: &Chunk,
    ctx: &mut Context<'_, KafkaContext, Calls>,
) -> Result<Converted, HandlerOutcome> {
    let header = ctx.headers().get_str(RETRY_COUNT_HEADER);
    let n = ctx.state().note(chunk.id, header);
    if n == 0 {
        return Err(HandlerOutcome::retry());
    }
    Ok(Converted {
        id: chunk.id,
        pad: String::new(),
    })
}

#[tokio::test(start_paused = true)]
async fn a_reply_handler_that_retries_has_one_reply() {
    let calls = Calls::default();
    let tb = service!(calls, |b| b
        .include(convert_reply)
        .out_reply(eos())
        .transform(EosReplies)
        .max_attempts(nonzero!(3u32))
        .build());
    seed!(tb, chunk(1, &[]));
    assert_eq!(calls.of(1), ["", "1"]);
    assert_eq!(results!(tb), [1]);
    assert_eq!(input_records!(tb), 1);
    tb.shutdown().await.expect("shutdown");
}

/// The ids of the dead letters.
macro_rules! dead_ids {
    ($tb:ident) => {
        $tb.broker::<KafkaBroker>()
            .published::<Chunk>(DEAD)
            .decoded()
            .iter()
            .map(|chunk| chunk.id)
            .collect::<Vec<_>>()
    };
}

/// Record 1 is still at work when the publish of record 2 aborts the window both are in.
const AT_WORK: Try = Try {
    work_ms: 20,
    ..attempt(Publish::Yes, Answer::Ack)
};

/// Record 2 fails while record 1 works, every time it runs.
const POISON: Try = Try {
    work_ms: 5,
    ..attempt(Publish::Refused, Answer::Ack)
};

#[tokio::test(start_paused = true)]
async fn a_neighbours_abort_is_no_attempt_of_a_record_at_work() {
    let calls = Calls::default();
    let tb = service!(calls, |b| b
        .include(convert.workers(nonzero!(4)))
        .out(Conversions, eos())
        .max_attempts(nonzero!(3u32))
        .dead_letter(DEAD)
        .build());
    seed!(tb, chunk(1, &[AT_WORK]), chunk(2, &[POISON]));
    assert!(calls.of(1).len() > 3, "{:?}", calls.of(1));
    assert!(
        calls.of(1).iter().all(String::is_empty),
        "{:?}",
        calls.of(1)
    );
    assert!(
        dead_ids!(tb).iter().all(|id| *id == 2),
        "{:?}",
        dead_ids!(tb)
    );
    tb.shutdown().await.expect("shutdown");
}

/// Publishes a batch of one as [`convert`] does a record.
#[subscriber(KafkaTopic::new(INPUT).commit(Commit::Transactional(PIPELINE.to_owned())))]
async fn convert_batch_of_one(
    inputs: &[Chunk],
    ctx: &mut Context<'_, KafkaBatchContext, Calls>,
    Out(conversions): Out<impl Publisher<Options = EosOptions>, Conversions>,
) -> HandlerOutcome {
    let chunk = &inputs[0];
    let n = ctx.state().note(chunk.id, None);
    if n >= CALLS_LIMIT {
        return HandlerOutcome::ack();
    }
    let this = chunk.tries.get(n).or_else(|| chunk.tries.last()).copied();
    let this = this.unwrap_or_default();
    sleep(Duration::from_millis(this.work_ms)).await;
    let pad = if this.publish == Publish::Refused {
        "x".repeat(2_000_000)
    } else {
        String::new()
    };
    let sent = conversions
        .message(&Converted { id: chunk.id, pad })
        .to(OUTPUT)
        .source(ctx.context(Position))
        .publish()
        .await;
    if sent.is_err() {
        return HandlerOutcome::retry();
    }
    HandlerOutcome::ack()
}

#[tokio::test(start_paused = true)]
async fn a_neighbours_abort_is_no_attempt_of_a_batch_at_work() {
    let calls = Calls::default();
    let tb = service!(calls, |b| b
        .include(convert_batch_of_one.batch(nonzero!(1)).workers(nonzero!(4)))
        .out(Conversions, eos())
        .max_attempts(nonzero!(3u32))
        .dead_letter(DEAD)
        .build());
    seed!(tb, chunk(1, &[AT_WORK]), chunk(2, &[POISON]));
    assert!(calls.of(1).len() > 3, "{:?}", calls.of(1));
    assert!(
        dead_ids!(tb).iter().all(|id| *id == 2),
        "{:?}",
        dead_ids!(tb)
    );
    tb.shutdown().await.expect("shutdown");
}

/// The first publish fails on its own, the second finds the window that failure aborted.
#[tokio::test(start_paused = true)]
async fn an_own_failure_counts_when_a_superseded_refusal_follows_it() {
    let calls = Calls::default();
    let tb = service!(calls, |b| b
        .include(convert)
        .out(Conversions, eos())
        .max_attempts(nonzero!(3u32))
        .build());
    let twice = Try {
        think_ms: 1_000,
        again: true,
        ..attempt(Publish::Refused, Answer::Ack)
    };
    seed!(tb, chunk(1, &[twice, attempt(Publish::Yes, Answer::Ack)]));
    assert_eq!(*calls.1.lock().expect("calls mutex poisoned"), [1]);
    assert_eq!(calls.of(1), ["", "1"]);
    assert_eq!(results!(tb), [1]);
    tb.shutdown().await.expect("shutdown");
}

const SIDE: &str = "attempts-side";

/// Fails its first publish, late enough for [`convert`] to be at work, and then succeeds.
#[subscriber(KafkaTopic::new(SIDE).commit(Commit::Transactional(PIPELINE.to_owned())))]
async fn convert_side(
    chunk: &Chunk,
    ctx: &mut Context<'_, KafkaContext, Calls>,
    Ctx(position): Ctx<Position>,
    Out(conversions): Out<impl Publisher<Options = EosOptions>, Conversions>,
) -> HandlerOutcome {
    let n = ctx.state().note(chunk.id, None);
    sleep(Duration::from_millis(5)).await;
    let pad = if n == 0 {
        "x".repeat(2_000_000)
    } else {
        String::new()
    };
    let sent = conversions
        .message(&Converted { id: chunk.id, pad })
        .to(OUTPUT)
        .source(position)
        .publish()
        .await;
    if sent.is_err() {
        return HandlerOutcome::retry();
    }
    HandlerOutcome::ack()
}

#[tokio::test(start_paused = true)]
async fn a_handlers_own_retry_counts_after_a_neighbours_abort() {
    let calls = Calls::default();
    let tb = service!(calls, |b| b
        .include(convert)
        .out(Conversions, eos())
        .max_attempts(nonzero!(3u32))
        .build()
        .include(convert_side)
        .out(Conversions, eos())
        .build());
    let retries = Try {
        work_ms: 20,
        ..attempt(Publish::No, Answer::Retry)
    };
    let kafka = tb.broker::<KafkaBroker>();
    let first = chunk(1, &[attempt(Publish::Yes, Answer::Ack)]);
    let second = chunk(2, &[retries, attempt(Publish::Yes, Answer::Ack)]);
    let side = chunk(9, &[]);
    let (first, second, side) = futures::join!(
        kafka.message(&first).to(INPUT).publish(),
        kafka.message(&second).to(INPUT).publish(),
        kafka.message(&side).to(SIDE).publish(),
    );
    first.and(second).and(side).expect("publish");
    tb.advance(Duration::from_secs(10)).await.expect("advance");
    // Record 1 ran again, so the neighbour aborted the window the two were in.
    assert_eq!(calls.of(1), ["", ""]);
    assert_eq!(calls.of(2), ["", "1"]);
    assert_eq!(results!(tb), [1, 2, 9]);
    tb.shutdown().await.expect("shutdown");
}

mod copies;
mod letter;
