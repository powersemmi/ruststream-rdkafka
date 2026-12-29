//! Whether the dead letter of a record leaves, with nothing written at the mount for the copies:
//! each input ends in one result or one letter.

use std::fmt::{Debug, Write as _};

use ruststream_rdkafka::prelude::Publish as PlainPublish;
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Dispatch, Event, Metadata, Subscriber};

use super::*;

/// The ids of the dead letters, sorted.
macro_rules! letters {
    ($tb:ident) => {{
        let mut ids = dead_ids!($tb);
        ids.sort_unstable();
        ids
    }};
}

/// Record 2 fails while record 1 is at work, and record 1's publish is then refused.
macro_rules! a_neighbours_abort {
    ($calls:ident, $($step:ident($arg:expr)),*) => {{
        let tb = service!($calls, |b| b
            .include(convert.workers(nonzero!(4)))
            .out(Conversions, eos())
            $(.$step($arg))*
            .build());
        seed!(tb, chunk(1, &[AT_WORK]), chunk(2, &[POISON]));
        tb
    }};
}

#[tokio::test(start_paused = true)]
async fn a_neighbours_abort_sends_no_letter_at_a_cap_of_one() {
    let calls = Calls::default();
    let tb = a_neighbours_abort!(calls, max_attempts(nonzero!(1u32)), dead_letter(DEAD));
    assert_eq!(letters!(tb), [2], "{:?}", calls.of(1));
    assert_eq!(results!(tb), [1], "{:?}", calls.of(1));
    tb.shutdown().await.expect("shutdown");
}

#[tokio::test(start_paused = true)]
async fn a_neighbours_abort_sends_no_letter_without_a_cap() {
    let calls = Calls::default();
    let tb = a_neighbours_abort!(calls, dead_letter(DEAD));
    assert_eq!(letters!(tb), [2], "{:?}", calls.of(1));
    assert_eq!(results!(tb), [1], "{:?}", calls.of(1));
    tb.shutdown().await.expect("shutdown");
}

#[tokio::test(start_paused = true)]
async fn an_own_failure_at_the_cap_sends_one_letter() {
    for workers in [nonzero!(1), nonzero!(4)] {
        let calls = Calls::default();
        let tb = service!(calls, |b| b
            .include(convert.workers(workers))
            .out(Conversions, eos())
            .max_attempts(nonzero!(3u32))
            .dead_letter(DEAD)
            .build());
        seed!(
            tb,
            chunk(1, &[attempt(Publish::Refused, Answer::Ack)]),
            chunk(2, &[attempt(Publish::Yes, Answer::Ack)])
        );
        assert_eq!(letters!(tb), [1], "{workers} workers, {:?}", calls.of(1));
        assert_eq!(results!(tb), [2], "{workers} workers, {:?}", calls.of(1));
        assert_eq!(input_records!(tb), 2);
        tb.shutdown().await.expect("shutdown");
    }
}

/// Record 1 goes to the dead letter before record 2 aborts the window that would commit it.
#[tokio::test(start_paused = true)]
async fn a_record_sent_to_the_dead_letter_is_not_run_again() {
    let calls = Calls::default();
    let tb = service!(calls, |b| b
        .include(convert)
        .out(Conversions, eos())
        .max_attempts(nonzero!(1u32))
        .dead_letter(DEAD)
        .build());
    seed!(
        tb,
        chunk(1, &[attempt(Publish::No, Answer::Retry)]),
        chunk(2, &[POISON])
    );
    assert_eq!(calls.of(1), [""]);
    assert_eq!(letters!(tb), [1, 2]);
    assert_eq!(results!(tb), Vec::<u64>::new());
    tb.shutdown().await.expect("shutdown");
}

/// Publishes a result of each record of a batch, or one too large where its first try says so,
/// and retries the whole batch after a refusal.
#[subscriber(KafkaTopic::new(INPUT).commit(Commit::Transactional(PIPELINE.to_owned())))]
pub(super) async fn merge_poisoned(
    inputs: &[Chunk],
    ctx: &mut Context<'_, KafkaBatchContext, Batches>,
    Out(conversions): Out<impl Publisher<Options = EosOptions>, Conversions>,
) -> HandlerOutcome {
    ctx.state().note(inputs);
    let position = ctx.context(Position);
    for chunk in inputs {
        let refused = chunk.tries.first().map(|this| this.publish) == Some(Publish::Refused);
        let pad = if refused {
            "x".repeat(2_000_000)
        } else {
            String::new()
        };
        let sent = conversions
            .message(&Converted { id: chunk.id, pad })
            .to(OUTPUT)
            .source(position.clone())
            .publish()
            .await;
        if sent.is_err() {
            return HandlerOutcome::retry();
        }
    }
    HandlerOutcome::ack()
}

#[tokio::test(start_paused = true)]
async fn a_batch_at_its_cap_sends_one_letter_per_record() {
    let batches = Batches::default();
    let tb = service!(batches, |b| b
        .include(merge_poisoned.batch(nonzero!(4)))
        .out(Conversions, eos())
        .max_attempts(nonzero!(1u32))
        .dead_letter(DEAD)
        .build());
    let poison = [attempt(Publish::Refused, Answer::Ack)];
    seed!(tb, chunk(1, &poison), chunk(2, &poison), chunk(3, &poison));
    assert_eq!(letters!(tb), [1, 2, 3], "{:?}", batches.calls());
    assert_eq!(results!(tb), Vec::<u64>::new(), "{:?}", batches.calls());
    assert_eq!(input_records!(tb), 3);
    tb.shutdown().await.expect("shutdown");
}

#[tokio::test(start_paused = true)]
async fn a_neighbours_abort_sends_no_letter_for_a_batch() {
    let calls = Calls::default();
    let tb = service!(calls, |b| b
        .include(convert_batch_of_one.batch(nonzero!(1)).workers(nonzero!(4)))
        .out(Conversions, eos())
        .max_attempts(nonzero!(1u32))
        .dead_letter(DEAD)
        .build());
    seed!(tb, chunk(1, &[AT_WORK]), chunk(2, &[POISON]));
    assert_eq!(letters!(tb), [2], "{:?}", calls.of(1));
    assert_eq!(results!(tb), [1], "{:?}", calls.of(1));
    tb.shutdown().await.expect("shutdown");
}

/// Replies as the record's first try says.
#[subscriber(
    KafkaTopic::new(INPUT).commit(Commit::Transactional(PIPELINE.to_owned())),
    reply(OUTPUT)
)]
pub(super) async fn reply_as_told(
    chunk: &Chunk,
    ctx: &mut Context<'_, KafkaContext, Calls>,
) -> Result<Converted, HandlerOutcome> {
    let header = ctx.headers().get_str(RETRY_COUNT_HEADER);
    let n = ctx.state().note(chunk.id, header);
    let this = chunk.tries.get(n).or_else(|| chunk.tries.last()).copied();
    let this = this.unwrap_or_default();
    sleep(Duration::from_millis(this.work_ms)).await;
    if this.answer == Answer::Retry {
        return Err(HandlerOutcome::retry());
    }
    let pad = if this.publish == Publish::Refused {
        "x".repeat(2_000_000)
    } else {
        String::new()
    };
    Ok(Converted { id: chunk.id, pad })
}

/// The abort that record 2's refused reply causes does not run the dead-lettered record again.
/// Record 2 spends its only attempt on that reply, and its letter leaves for the acknowledgement.
#[tokio::test(start_paused = true)]
async fn a_reply_handler_has_one_reply_or_one_letter() {
    let calls = Calls::default();
    let tb = service!(calls, |b| b
        .include(reply_as_told)
        .out_reply(eos())
        .transform(EosReplies)
        .max_attempts(nonzero!(1u32))
        .dead_letter(DEAD)
        .build());
    seed!(
        tb,
        chunk(1, &[attempt(Publish::No, Answer::Retry)]),
        chunk(2, &[POISON, attempt(Publish::Yes, Answer::Ack)])
    );
    assert_eq!(calls.of(1), [""]);
    assert_eq!(letters!(tb), [1, 2]);
    assert_eq!(calls.of(2), [""]);
    assert_eq!(results!(tb), Vec::<u64>::new());
    tb.shutdown().await.expect("shutdown");
}

#[derive(OutSlot)]
#[publishes(Chunk)]
struct Forwards;

/// Sends each record to the dead-letter topic itself, with the delivery's headers, then answers
/// it as its try says.
#[subscriber(KafkaTopic::new(INPUT).commit(Commit::Transactional(PIPELINE.to_owned())))]
async fn forward(
    chunk: &Chunk,
    ctx: &mut Context<'_, KafkaContext, Calls>,
    Out(forwards): Out<impl Publisher, Forwards>,
) -> HandlerOutcome {
    let n = ctx.state().note(chunk.id, None);
    let this = chunk.tries.get(n).or_else(|| chunk.tries.last()).copied();
    let this = this.unwrap_or_default();
    let headers = ctx.headers().clone();
    let sent = forwards
        .message(chunk)
        .to(DEAD)
        .with_headers(headers)
        .publish()
        .await;
    sent.expect("the handler's own publish leaves");
    answer(this.answer)
}

#[tokio::test(start_paused = true)]
async fn a_handlers_own_publish_to_the_dead_letter_leaves_as_written() {
    let calls = Calls::default();
    let tb = service!(calls, |b| b
        .include(forward)
        .out(Forwards, PlainPublish::default())
        .max_attempts(nonzero!(3u32))
        .dead_letter(DEAD)
        .build());
    seed!(tb, chunk(1, &[attempt(Publish::No, Answer::Ack)]));
    assert_eq!(letters!(tb), [1]);
    tb.shutdown().await.expect("shutdown");
}

/// The handler's own publish and the runtime's letter are two messages.
#[tokio::test(start_paused = true)]
async fn a_handlers_own_publish_leaves_where_the_record_is_dead_lettered_too() {
    let calls = Calls::default();
    let tb = service!(calls, |b| b
        .include(forward)
        .out(Forwards, PlainPublish::default())
        .max_attempts(nonzero!(1u32))
        .dead_letter(DEAD)
        .build());
    seed!(tb, chunk(1, &[attempt(Publish::No, Answer::Retry)]));
    assert_eq!(letters!(tb), [1, 1]);
    assert_eq!(calls.of(1).len(), 1);
    tb.shutdown().await.expect("shutdown");
}

#[tokio::test(start_paused = true)]
async fn a_delayed_retry_copy_leaves_as_written() {
    let calls = Calls::default();
    let tb = service!(calls, |b| b
        .include(convert)
        .out(Conversions, eos())
        .max_attempts(nonzero!(3u32))
        .dead_letter(DEAD)
        .build());
    seed!(
        tb,
        chunk(
            1,
            &[
                attempt(Publish::No, Answer::Later),
                attempt(Publish::Yes, Answer::Ack)
            ]
        )
    );
    assert_eq!(input_records!(tb), 2);
    assert_eq!(results!(tb), [1]);
    assert_eq!(letters!(tb), Vec::<u64>::new());
    tb.shutdown().await.expect("shutdown");
}

/// Only the dead letter answers for the record: after a delayed copy, a neighbour's abort runs
/// the record again as it would with no dead letter.
#[tokio::test(start_paused = true)]
async fn a_delayed_retry_copy_does_not_take_its_record_over() {
    let calls = Calls::default();
    let tb = service!(calls, |b| b
        .include(convert)
        .out(Conversions, eos())
        .max_attempts(nonzero!(3u32))
        .dead_letter(DEAD)
        .build());
    let first = [
        attempt(Publish::No, Answer::Later),
        attempt(Publish::Yes, Answer::Ack),
    ];
    seed!(
        tb,
        chunk(1, &first),
        chunk(2, &[POISON, attempt(Publish::Yes, Answer::Ack)])
    );
    tb.advance(Duration::from_secs(1))
        .await
        .expect("the copy leaves");
    assert_eq!(calls.of(1).len(), 3, "{:?}", calls.of(1));
    tb.shutdown().await.expect("shutdown");
}

#[tokio::test(start_paused = true)]
async fn a_capped_record_with_no_failed_publish_is_dead_lettered() {
    let calls = Calls::default();
    let tb = service!(calls, |b| b
        .include(convert)
        .out(Conversions, eos())
        .max_attempts(nonzero!(3u32))
        .dead_letter(DEAD)
        .build());
    seed!(tb, chunk(1, &[attempt(Publish::No, Answer::Retry)]));
    assert_eq!(calls.of(1), ["", "1", "2"]);
    assert_eq!(letters!(tb), [1]);
    tb.shutdown().await.expect("shutdown");
}

/// A published record answered with `retry()` at the cap has both a result and a letter.
#[tokio::test(start_paused = true)]
async fn a_published_record_retried_at_the_cap_has_a_result_and_a_letter() {
    let calls = Calls::default();
    let tb = service!(calls, |b| b
        .include(convert)
        .out(Conversions, eos())
        .max_attempts(nonzero!(1u32))
        .dead_letter(DEAD)
        .build());
    seed!(tb, chunk(1, &[attempt(Publish::Yes, Answer::Retry)]));
    assert_eq!(calls.of(1), [""]);
    assert_eq!(results!(tb), [1]);
    assert_eq!(letters!(tb), [1]);
    tb.shutdown().await.expect("shutdown");
}

/// Publishes a result and, when that is refused, retries with a reaction to a lost copy that
/// notes the record.
#[subscriber(KafkaTopic::new(INPUT).commit(Commit::Transactional(PIPELINE.to_owned())))]
async fn convert_or_note_the_loss(
    chunk: &Chunk,
    ctx: &mut Context<'_, KafkaContext, Calls>,
    Ctx(position): Ctx<Position>,
    Out(conversions): Out<impl Publisher<Options = EosOptions>, Conversions>,
) -> HandlerOutcome {
    let n = ctx.state().note(chunk.id, None);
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
        .source(position)
        .publish()
        .await;
    if sent.is_ok() {
        return HandlerOutcome::ack();
    }
    let lost = Arc::clone(&ctx.state().1);
    let id = chunk.id;
    HandlerOutcome::retry().error(move |_| async move {
        lost.lock().expect("calls mutex poisoned").push(id);
    })
}

/// A letter that stays home because its record is read again is no lost message.
#[tokio::test(start_paused = true)]
async fn a_letter_kept_back_for_a_replay_reports_no_loss() {
    let calls = Calls::default();
    let tb = service!(calls, |b| b
        .include(convert_or_note_the_loss.workers(nonzero!(4)))
        .out(Conversions, eos())
        .max_attempts(nonzero!(1u32))
        .dead_letter(DEAD)
        .build());
    seed!(tb, chunk(1, &[AT_WORK]), chunk(2, &[POISON]));
    assert_eq!(
        *calls.1.lock().expect("calls mutex poisoned"),
        Vec::<u64>::new()
    );
    assert_eq!(results!(tb), [1], "{:?}", calls.of(1));
    assert_eq!(letters!(tb), [2], "{:?}", calls.of(1));
    tb.shutdown().await.expect("shutdown");
}

/// The warnings and errors of the crate, one line each: level, message and fields.
#[derive(Clone, Default)]
pub(super) struct Log(pub(super) Arc<Mutex<Vec<String>>>);

impl Log {
    fn of(&self, level: &str) -> Vec<String> {
        let lines = self.0.lock().expect("log mutex poisoned");
        lines
            .iter()
            .filter(|line| line.starts_with(level) && line.contains("dead letter"))
            .cloned()
            .collect()
    }
}

impl Subscriber for Log {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        metadata.target().starts_with("ruststream_rdkafka")
    }

    fn new_span(&self, _: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }

    fn record(&self, _: &Id, _: &Record<'_>) {}

    fn record_follows_from(&self, _: &Id, _: &Id) {}

    fn event(&self, event: &Event<'_>) {
        struct Line(String);
        impl Visit for Line {
            fn record_debug(&mut self, field: &Field, value: &dyn Debug) {
                write!(self.0, " {}={value:?}", field.name()).expect("write to a string");
            }
        }
        if !self.enabled(event.metadata()) {
            return;
        }
        let mut line = Line(event.metadata().level().to_string());
        event.record(&mut line);
        self.0.lock().expect("log mutex poisoned").push(line.0);
    }

    fn enter(&self, _: &Id) {}

    fn exit(&self, _: &Id) {}
}

pub(super) fn capture() -> (Log, tracing::subscriber::DefaultGuard) {
    let log = Log::default();
    // A second dispatcher keeps the interest of the callsites from being cached per thread.
    let _second = Dispatch::new(log.clone());
    let guard = tracing::subscriber::set_default(log.clone());
    (log, guard)
}

/// A record the cluster takes and whose dead letter, with its added headers, it refuses as too
/// large.
pub(super) fn oversized(id: u64, tries: &[Try]) -> Chunk {
    let mut chunk = chunk(id, tries);
    let bare = serde_json::to_vec(&chunk)
        .expect("a chunk serializes")
        .len();
    // The default `message.max.bytes`, less the framing of the input record and ten bytes: fewer
    // than the header a dead letter adds.
    chunk.pad = "x".repeat(1_000_000 - 36 - 10 - bare);
    chunk
}

const GIVEN_UP_AT_ONCE: Try = attempt(Publish::No, Answer::Retry);

#[tokio::test(start_paused = true)]
async fn a_letter_too_large_gets_three_tries_and_is_given_up_once() {
    let (log, _guard) = capture();
    let calls = Calls::default();
    let tb = service!(calls, |b| b
        .include(convert)
        .out(Conversions, eos())
        .max_attempts(nonzero!(1u32))
        .dead_letter(DEAD)
        .build());
    let neighbour = [attempt(Publish::Yes, Answer::Ack)];
    seed!(tb, oversized(1, &[GIVEN_UP_AT_ONCE]), chunk(2, &neighbour));
    assert_eq!(calls.of(1), [""]);
    assert_eq!(letters!(tb), Vec::<u64>::new());
    assert_eq!(results!(tb), [2]);
    seed!(tb, chunk(3, &neighbour));
    assert_eq!(results!(tb), [2, 3], "the subscription goes on");
    let (warnings, errors) = (log.of("WARN"), log.of("ERROR"));
    assert_eq!(warnings.len(), 1, "{warnings:?}");
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert!(errors[0].contains(" tries=3"), "{errors:?}");
    assert!(errors[0].contains(" offset=0"), "{errors:?}");
    tb.shutdown().await.expect("shutdown");
}

/// Starts a letter that will be refused and returns while its tries are still going.
macro_rules! between_tries {
    ($tb:ident) => {{
        let kafka = $tb.broker::<KafkaBroker>();
        let record = oversized(1, &[GIVEN_UP_AT_ONCE]);
        let publish = kafka.message(&record).to(INPUT).publish();
        let settled = timeout(Duration::from_millis(50), publish).await;
        assert!(settled.is_err(), "the letter is still being tried");
    }};
}

#[tokio::test(start_paused = true)]
async fn a_shutdown_between_tries_waits_for_the_letter_and_reports_it_once() {
    let (log, _guard) = capture();
    let calls = Calls::default();
    let tb = service!(calls, |b| b
        .include(convert)
        .out(Conversions, eos())
        .max_attempts(nonzero!(1u32))
        .dead_letter(DEAD)
        .build());
    between_tries!(tb);
    timeout(Duration::from_secs(5), tb.shutdown())
        .await
        .expect("the shutdown ends in time")
        .expect("shutdown");
    let errors = log.of("ERROR");
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert!(errors[0].contains(" tries=3"), "{errors:?}");
}

#[tokio::test(start_paused = true)]
async fn a_shutdown_timeout_between_tries_reports_the_letter_once() {
    let (log, _guard) = capture();
    let calls = Calls::default();
    let state = calls.clone();
    let app = RustStream::new(AppInfo::new("svc", "0.1.0"))
        .on_startup(move |()| async move { Ok::<_, Infallible>(state) })
        .shutdown_timeout(Duration::from_millis(10))
        .with_broker(broker(), |b| {
            b.include(convert)
                .out(Conversions, eos())
                .max_attempts(nonzero!(1u32))
                .dead_letter(DEAD)
                .build()
        });
    let tb = TestApp::start(app).await.expect("start");
    between_tries!(tb);
    let stopped = timeout(Duration::from_millis(100), tb.shutdown()).await;
    assert!(stopped.is_ok(), "the shutdown ends by its timeout");
    let errors = log.of("ERROR");
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert!(errors[0].contains(" tries=1"), "{errors:?}");
    assert!(errors[0].contains("its record is lost"), "{errors:?}");
}

/// A neighbour's refused publish aborts the window while the letter is between its tries.
#[tokio::test(start_paused = true)]
async fn an_abort_between_tries_does_not_run_the_record_again() {
    let calls = Calls::default();
    let tb = service!(calls, |b| b
        .include(convert.workers(nonzero!(4)))
        .out(Conversions, eos())
        .max_attempts(nonzero!(1u32))
        .dead_letter(DEAD)
        .build());
    let poison = Try {
        work_ms: 50,
        ..attempt(Publish::Refused, Answer::Ack)
    };
    seed!(tb, oversized(1, &[GIVEN_UP_AT_ONCE]), chunk(2, &[poison]));
    assert_eq!(calls.of(1), [""], "{:?}", calls.of(2));
    assert_eq!(letters!(tb), [2]);
    tb.shutdown().await.expect("shutdown");
}
