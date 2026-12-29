//! An `ack()` after the delivery's own publish failed counts as an attempt, so a reply the
//! cluster never takes ends at `max_attempts` as a `retry()` does.

use super::letter::{Log, capture, oversized};
use super::*;

const POISON_REPLY: [Try; 1] = [attempt(Publish::Refused, Answer::Ack)];
const GOOD: [Try; 1] = [attempt(Publish::Yes, Answer::Ack)];

/// The publish and the work of the next try of `chunk`, or `None` past the limit of calls.
async fn next_try(chunk: &Chunk, header: Option<&str>, calls: &Calls) -> Option<Try> {
    let n = calls.note(chunk.id, header);
    if n >= CALLS_LIMIT {
        return None;
    }
    let this = chunk.tries.get(n).or_else(|| chunk.tries.last()).copied();
    let this = this.unwrap_or_default();
    sleep(Duration::from_millis(this.work_ms)).await;
    Some(this)
}

fn result(id: u64, publish: Publish) -> Converted {
    let pad = if publish == Publish::Refused {
        "x".repeat(2_000_000)
    } else {
        String::new()
    };
    Converted { id, pad }
}

#[subscriber(
    KafkaTopic::new(INPUT).commit(Commit::Transactional(PIPELINE.to_owned())),
    reply(OUTPUT)
)]
async fn answer_padded(
    chunk: &Chunk,
    ctx: &mut Context<'_, KafkaContext, Calls>,
) -> Result<Converted, HandlerOutcome> {
    let header = ctx.headers().get_str(RETRY_COUNT_HEADER);
    next_try(chunk, header, ctx.state())
        .await
        .map(|this| result(chunk.id, this.publish))
        .ok_or_else(HandlerOutcome::ack)
}

/// Publishes through the slot and answers what the try says, whether the publish failed or not.
#[subscriber(KafkaTopic::new(INPUT).commit(Commit::Transactional(PIPELINE.to_owned())))]
async fn publish_and_answer(
    chunk: &Chunk,
    ctx: &mut Context<'_, KafkaContext, Calls>,
    Ctx(position): Ctx<Position>,
    Out(conversions): Out<impl Publisher<Options = EosOptions>, Conversions>,
) -> HandlerOutcome {
    let header = ctx.headers().get_str(RETRY_COUNT_HEADER);
    let Some(this) = next_try(chunk, header, ctx.state()).await else {
        return HandlerOutcome::ack();
    };
    let _refused = conversions
        .message(&result(chunk.id, this.publish))
        .to(OUTPUT)
        .source(position)
        .publish()
        .await;
    answer(this.answer)
}

/// Records 1 and 3 get one result each, and record 2, whose every publish fails, is run
/// `cap` times (at most once more per further worker) and then dropped with one error.
macro_rules! poison_ends_at_the_cap {
    ($service:expr, $cap:expr, $workers:expr) => {{
        let (log, _guard) = capture();
        let calls = Calls::default();
        let tb = $service(&calls).await;
        seed!(
            tb,
            chunk(1, &GOOD),
            chunk(2, &POISON_REPLY),
            chunk(3, &GOOD)
        );
        assert_eq!(results!(tb), [1, 3], "{calls:?}");
        let ran = calls.of(2);
        let most: usize = $cap + $workers;
        assert!(($cap..most).contains(&ran.len()), "record 2 ran {ran:?}");
        assert_eq!(ran[0], "", "{ran:?}");
        dropped_once(&log, 1, $cap);
        tb.shutdown().await.expect("shutdown");
    }};
}

/// One error for the record at `offset`, saying it was dropped at attempt `attempts`.
fn dropped_once(log: &Log, offset: i64, attempts: usize) {
    let lines = log.0.lock().expect("log mutex poisoned").clone();
    let errors: Vec<&String> = lines
        .iter()
        .filter(|line| line.starts_with("ERROR") && line.contains("dropped"))
        .collect();
    assert_eq!(errors.len(), 1, "{lines:?}");
    for part in [
        format!("topic={INPUT}"),
        "partition=0".to_owned(),
        format!("offset={offset}"),
        format!("attempts={attempts}"),
        "MessageSizeTooLarge".to_owned(),
    ] {
        assert!(errors[0].contains(&part), "{part} in {}", errors[0]);
    }
}

macro_rules! reply_case {
    ($name:ident, $cap:literal, $workers:literal) => {
        #[tokio::test(start_paused = true)]
        async fn $name() {
            poison_ends_at_the_cap!(
                async |calls: &Calls| service!(calls, |b| b
                    .include(answer_padded.workers(nonzero!($workers)))
                    .out_reply(eos())
                    .transform(EosReplies)
                    .max_attempts(nonzero!($cap))
                    .build()),
                $cap,
                $workers
            );
        }
    };
}

macro_rules! slot_case {
    ($name:ident, $cap:literal, $workers:literal) => {
        #[tokio::test(start_paused = true)]
        async fn $name() {
            poison_ends_at_the_cap!(
                async |calls: &Calls| service!(calls, |b| b
                    .include(publish_and_answer.workers(nonzero!($workers)))
                    .out(Conversions, eos())
                    .max_attempts(nonzero!($cap))
                    .build()),
                $cap,
                $workers
            );
        }
    };
}

reply_case!(a_refused_reply_is_given_up_at_a_cap_of_one, 1, 1);
reply_case!(a_refused_reply_is_given_up_at_the_cap, 3, 1);
reply_case!(a_refused_reply_is_given_up_at_a_cap_of_one_by_workers, 1, 4);
reply_case!(a_refused_reply_is_given_up_at_the_cap_by_workers, 3, 4);
slot_case!(an_acked_refusal_is_given_up_at_a_cap_of_one, 1, 1);
slot_case!(an_acked_refusal_is_given_up_at_the_cap, 3, 1);
slot_case!(
    an_acked_refusal_is_given_up_at_a_cap_of_one_by_workers,
    1,
    4
);
slot_case!(an_acked_refusal_is_given_up_at_the_cap_by_workers, 3, 4);

/// The ids of the dead letters, sorted.
macro_rules! lettered_ids {
    ($tb:ident) => {{
        let mut ids = dead_ids!($tb);
        ids.sort_unstable();
        ids
    }};
}

/// The warning that the crate's own letter passes by what `.out_retry(..)` binds.
fn bypass_warnings(log: &Log) -> Vec<String> {
    let lines = log.0.lock().expect("log mutex poisoned");
    lines
        .iter()
        .filter(|line| line.starts_with("WARN") && line.contains(".out_retry(..)"))
        .cloned()
        .collect()
}

/// The errors of records: every one but those of the windows the refused publishes abort.
fn errors(log: &Log) -> Vec<String> {
    let lines = log.0.lock().expect("log mutex poisoned");
    lines
        .iter()
        .filter(|line| line.starts_with("ERROR") && !line.contains("EOS window aborted"))
        .cloned()
        .collect()
}

/// The dead letters as they were written: their headers and payload.
macro_rules! written_letters {
    ($tb:ident) => {
        $tb.broker::<KafkaBroker>()
            .published::<Chunk>(DEAD)
            .messages()
            .iter()
            .map(|letter| (letter.headers().clone(), letter.payload().to_vec()))
            .collect::<Vec<_>>()
    };
}

/// Records 1 and 3 get one result each, and record 2, whose every publish fails, is run `cap`
/// times (at most once more per further worker) and then sent to the dead letter once, with one
/// warning of the path it takes and no error.
macro_rules! poison_is_dead_lettered_at_the_cap {
    ($service:expr, $cap:expr, $workers:expr) => {{
        let (log, _guard) = capture();
        let calls = Calls::default();
        let tb = $service(&calls).await;
        seed!(
            tb,
            chunk(1, &GOOD),
            chunk(2, &POISON_REPLY),
            chunk(3, &GOOD)
        );
        assert_eq!(results!(tb), [1, 3], "{calls:?}");
        assert_eq!(lettered_ids!(tb), [2], "{calls:?}");
        let ran = calls.of(2);
        let most: usize = $cap + $workers;
        assert!(($cap..most).contains(&ran.len()), "record 2 ran {ran:?}");
        assert_eq!(
            bypass_warnings(&log).len(),
            1,
            "{:?}",
            bypass_warnings(&log)
        );
        assert_eq!(errors(&log), Vec::<String>::new());
        tb.shutdown().await.expect("shutdown");
    }};
}

macro_rules! lettered_reply_case {
    ($name:ident, $cap:literal, $workers:literal) => {
        #[tokio::test(start_paused = true)]
        async fn $name() {
            poison_is_dead_lettered_at_the_cap!(
                async |calls: &Calls| service!(calls, |b| b
                    .include(answer_padded.workers(nonzero!($workers)))
                    .out_reply(eos())
                    .transform(EosReplies)
                    .max_attempts(nonzero!($cap))
                    .dead_letter(DEAD)
                    .build()),
                $cap,
                $workers
            );
        }
    };
}

macro_rules! lettered_slot_case {
    ($name:ident, $cap:literal, $workers:literal) => {
        #[tokio::test(start_paused = true)]
        async fn $name() {
            poison_is_dead_lettered_at_the_cap!(
                async |calls: &Calls| service!(calls, |b| b
                    .include(publish_and_answer.workers(nonzero!($workers)))
                    .out(Conversions, eos())
                    .max_attempts(nonzero!($cap))
                    .dead_letter(DEAD)
                    .build()),
                $cap,
                $workers
            );
        }
    };
}

lettered_reply_case!(a_refused_reply_is_dead_lettered_at_a_cap_of_one, 1, 1);
lettered_reply_case!(a_refused_reply_is_dead_lettered_at_the_cap, 3, 1);
lettered_reply_case!(a_refused_reply_is_dead_lettered_at_the_cap_by_workers, 3, 4);
lettered_slot_case!(an_acked_refusal_is_dead_lettered_at_a_cap_of_one, 1, 1);
lettered_slot_case!(an_acked_refusal_is_dead_lettered_at_the_cap, 3, 1);
lettered_slot_case!(
    an_acked_refusal_is_dead_lettered_at_the_cap_by_workers,
    3,
    4
);

/// Record 1's letter is the crate's, for an `ack()`; record 2's is the runtime's, for a
/// `retry()`. Past the id the two are written alike: payload, headers and the retry count.
#[tokio::test(start_paused = true)]
async fn the_letter_of_an_acked_record_is_written_as_the_runtimes_is() {
    let calls = Calls::default();
    let tb = service!(calls, |b| b
        .include(publish_and_answer)
        .out(Conversions, eos())
        .max_attempts(nonzero!(3))
        .dead_letter(DEAD)
        .build());
    let retried = [attempt(Publish::Refused, Answer::Retry)];
    seed!(tb, chunk(1, &POISON_REPLY));
    seed!(tb, chunk(2, &retried));
    let letters = written_letters!(tb);
    assert_eq!(letters.len(), 2, "{letters:?}");
    let (acked, runtimes) = (&letters[0], &letters[1]);
    assert_eq!(acked.0, runtimes.0, "the headers");
    assert_eq!(acked.0.get_str(RETRY_COUNT_HEADER), Some("3"));
    assert_eq!(
        acked.1,
        serde_json::to_vec(&chunk(1, &POISON_REPLY)).expect("a chunk serializes"),
        "the record's own payload"
    );
    tb.shutdown().await.expect("shutdown");
}

/// The letter has left when the publish that seeded the record returns.
#[tokio::test(start_paused = true)]
async fn the_app_settles_only_after_the_letter_of_an_acked_record() {
    let calls = Calls::default();
    let tb = service!(calls, |b| b
        .include(answer_padded)
        .out_reply(eos())
        .transform(EosReplies)
        .max_attempts(nonzero!(1))
        .dead_letter(DEAD)
        .build());
    let kafka = tb.broker::<KafkaBroker>();
    kafka
        .message(&chunk(1, &POISON_REPLY))
        .to(INPUT)
        .publish()
        .await
        .expect("publish");
    assert_eq!(lettered_ids!(tb), [1], "{calls:?}");
    tb.shutdown().await.expect("shutdown");
}

#[tokio::test(start_paused = true)]
async fn two_acked_records_are_warned_of_once() {
    let (log, _guard) = capture();
    let calls = Calls::default();
    let tb = service!(calls, |b| b
        .include(answer_padded)
        .out_reply(eos())
        .transform(EosReplies)
        .max_attempts(nonzero!(1))
        .dead_letter(DEAD)
        .build());
    seed!(tb, chunk(1, &POISON_REPLY));
    seed!(tb, chunk(2, &POISON_REPLY));
    assert_eq!(lettered_ids!(tb), [1, 2], "{calls:?}");
    let warned = bypass_warnings(&log);
    assert_eq!(warned.len(), 1, "{warned:?}");
    let sentence = "message=a record whose acknowledged publish failed at its last attempt is \
                    sent to the dead letter by the broker, past the transforms and publish layers \
                    of .out_retry(..) ";
    assert!(warned[0].contains(sentence), "{warned:?}");
    tb.shutdown().await.expect("shutdown");
}

/// The `retry()` letter is the runtime's: one of it, and no warning of the crate's path.
#[tokio::test(start_paused = true)]
async fn a_retried_record_at_the_cap_has_the_runtimes_letter_alone() {
    let (log, _guard) = capture();
    let calls = Calls::default();
    let tb = service!(calls, |b| b
        .include(publish_and_answer)
        .out(Conversions, eos())
        .max_attempts(nonzero!(2))
        .dead_letter(DEAD)
        .build());
    seed!(tb, chunk(1, &[attempt(Publish::Refused, Answer::Retry)]));
    assert_eq!(lettered_ids!(tb), [1], "{calls:?}");
    assert_eq!(bypass_warnings(&log), Vec::<String>::new());
    tb.shutdown().await.expect("shutdown");
}

#[tokio::test(start_paused = true)]
async fn the_letter_of_an_acked_record_the_cluster_refuses_is_reported_once() {
    let (log, _guard) = capture();
    let calls = Calls::default();
    let tb = service!(calls, |b| b
        .include(publish_and_answer)
        .out(Conversions, eos())
        .max_attempts(nonzero!(1))
        .dead_letter(DEAD)
        .build());
    seed!(tb, oversized(1, &POISON_REPLY), chunk(2, &GOOD));
    assert_eq!(lettered_ids!(tb), Vec::<u64>::new(), "{calls:?}");
    assert_eq!(results!(tb), [2], "{calls:?}");
    let errors = errors(&log);
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert!(
        errors[0].contains("a dead letter was given up"),
        "{errors:?}"
    );
    assert!(errors[0].contains("offset=0"), "{errors:?}");
    tb.shutdown().await.expect("shutdown");
}

/// With no dead letter declared the record is dropped, and the error says nothing of one.
#[tokio::test(start_paused = true)]
async fn an_acked_record_with_no_dead_letter_is_dropped_with_one_error() {
    let (log, _guard) = capture();
    let calls = Calls::default();
    let tb = service!(calls, |b| b
        .include(answer_padded)
        .out_reply(eos())
        .transform(EosReplies)
        .max_attempts(nonzero!(2))
        .build());
    seed!(tb, chunk(1, &POISON_REPLY), chunk(2, &GOOD));
    assert_eq!(results!(tb), [2], "{calls:?}");
    assert_eq!(dead_letters!(tb), 0);
    dropped_once(&log, 0, 2);
    assert_eq!(bypass_warnings(&log), Vec::<String>::new());
    tb.shutdown().await.expect("shutdown");
}

#[tokio::test(start_paused = true)]
async fn a_reply_refused_twice_under_a_cap_has_one_result() {
    let calls = Calls::default();
    let tb = service!(calls, |b| b
        .include(answer_padded)
        .out_reply(eos())
        .transform(EosReplies)
        .max_attempts(nonzero!(3))
        .build());
    let twice = [
        attempt(Publish::Refused, Answer::Ack),
        attempt(Publish::Refused, Answer::Ack),
        attempt(Publish::Yes, Answer::Ack),
    ];
    seed!(tb, chunk(1, &twice));
    assert_eq!(results!(tb), [1], "{calls:?}");
    assert_eq!(calls.of(1), ["", "1", "2"], "{calls:?}");
    tb.shutdown().await.expect("shutdown");
}

/// The neighbour is at work while the poison record aborts the window, so its publish is refused
/// as superseded and acknowledged. Under a cap of one a counted refusal would drop it.
#[tokio::test(start_paused = true)]
async fn an_acked_superseded_refusal_raises_no_count() {
    let calls = Calls::default();
    let tb = service!(calls, |b| b
        .include(publish_and_answer.workers(nonzero!(4)))
        .out(Conversions, eos())
        .max_attempts(nonzero!(1))
        .build());
    let at_work = [
        Try {
            work_ms: 500,
            ..attempt(Publish::Yes, Answer::Ack)
        },
        attempt(Publish::Yes, Answer::Ack),
    ];
    seed!(tb, chunk(1, &at_work), chunk(2, &POISON_REPLY));
    assert_eq!(results!(tb), [1], "{calls:?}");
    assert_eq!(calls.of(1), ["", ""], "{calls:?}");
    tb.shutdown().await.expect("shutdown");
}

#[tokio::test(start_paused = true)]
async fn an_acked_refusal_without_a_cap_brings_the_record_back_as_before() {
    let calls = Calls::default();
    let tb = service!(calls, |b| b
        .include(answer_padded)
        .out_reply(eos())
        .transform(EosReplies)
        .build());
    seed!(tb, chunk(1, &POISON_REPLY));
    let ran = calls.of(1);
    assert_eq!(ran.len(), CALLS_LIMIT + 1, "{ran:?}");
    tb.shutdown().await.expect("shutdown");
}

/// One reply too large refuses the publish of its whole batch.
#[subscriber(
    KafkaTopic::new(INPUT).commit(Commit::Transactional(PIPELINE.to_owned())),
    reply(OUTPUT)
)]
async fn answer_batch(
    inputs: &[Chunk],
    ctx: &mut Context<'_, KafkaBatchContext, Calls>,
) -> Vec<Converted> {
    let mut results = Vec::new();
    for chunk in inputs {
        let this = next_try(chunk, None, ctx.state()).await;
        let publish = this.map_or(Publish::Yes, |this| this.publish);
        results.push(result(chunk.id, publish));
    }
    results
}

#[tokio::test(start_paused = true)]
async fn a_refused_batch_reply_is_given_up_at_the_cap() {
    let (log, _guard) = capture();
    let calls = Calls::default();
    let tb = service!(calls, |b| b
        .include(answer_batch.batch(nonzero!(8)))
        .out_reply(eos())
        .batch_transform(EosReplies)
        .max_attempts(nonzero!(3))
        .build());
    seed!(tb, chunk(1, &POISON_REPLY));
    seed!(tb, chunk(2, &GOOD));
    assert_eq!(calls.of(1).len(), 3, "{calls:?}");
    assert_eq!(results!(tb), [2], "{calls:?}");
    dropped_once(&log, 0, 3);
    tb.shutdown().await.expect("shutdown");
}

/// The batch's publish is noted on every record of the batch, so a reply too large spends the
/// attempts of the good records beside it too: all three are dropped at the cap, one error each,
/// no result, and a record that comes after them has its result.
#[tokio::test(start_paused = true)]
async fn one_reply_too_large_drops_its_whole_batch_at_the_cap() {
    let (log, _guard) = capture();
    let calls = Calls::default();
    let tb = service!(calls, |b| b
        .include(answer_batch.batch(nonzero!(8)))
        .out_reply(eos())
        .batch_transform(EosReplies)
        .max_attempts(nonzero!(3))
        .build());
    seed!(
        tb,
        chunk(1, &GOOD),
        chunk(2, &POISON_REPLY),
        chunk(3, &GOOD)
    );
    for id in 1..=3 {
        assert_eq!(calls.of(id).len(), 3, "{calls:?}");
    }
    assert_eq!(results!(tb), Vec::<u64>::new(), "{calls:?}");
    let dropped: Vec<String> = log
        .0
        .lock()
        .expect("log mutex poisoned")
        .iter()
        .filter(|line| line.starts_with("ERROR") && line.contains("dropped"))
        .cloned()
        .collect();
    assert_eq!(dropped.len(), 3, "{dropped:?}");
    for (offset, line) in dropped.iter().enumerate() {
        let at = format!("partition=0 offset={offset} attempts=3");
        assert!(line.contains(&at), "{at} in {line}");
    }
    seed!(tb, chunk(4, &GOOD));
    assert_eq!(results!(tb), [4], "{calls:?}");
    tb.shutdown().await.expect("shutdown");
}

/// As the batch above with a dead letter declared: every record of the batch is in it once, no
/// error, and a record that comes after them has its result.
#[tokio::test(start_paused = true)]
async fn one_reply_too_large_dead_letters_its_whole_batch_at_the_cap() {
    let (log, _guard) = capture();
    let calls = Calls::default();
    let tb = service!(calls, |b| b
        .include(answer_batch.batch(nonzero!(8)))
        .out_reply(eos())
        .batch_transform(EosReplies)
        .max_attempts(nonzero!(3))
        .dead_letter(DEAD)
        .build());
    seed!(
        tb,
        chunk(1, &GOOD),
        chunk(2, &POISON_REPLY),
        chunk(3, &GOOD)
    );
    assert_eq!(lettered_ids!(tb), [1, 2, 3], "{calls:?}");
    assert_eq!(results!(tb), Vec::<u64>::new(), "{calls:?}");
    assert_eq!(errors(&log), Vec::<String>::new());
    assert_eq!(bypass_warnings(&log).len(), 1);
    seed!(tb, chunk(4, &GOOD));
    assert_eq!(results!(tb), [4], "{calls:?}");
    assert_eq!(lettered_ids!(tb), [1, 2, 3], "{calls:?}");
    tb.shutdown().await.expect("shutdown");
}
