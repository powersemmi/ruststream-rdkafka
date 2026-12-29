//! The copies the runtime publishes for a delivery, the dead letter and the `retry_after` copy,
//! through every publisher of the crate the retry slot is bound to: none joins a window.

use ruststream::runtime::{ForReply, PublishContext, PublishTransform, Reads};
use ruststream_rdkafka::prelude::Publish as PlainPublish;

use super::letter::{merge_poisoned, reply_as_told};
use super::*;

/// Cap one, a dead letter, and the copies bound as `$retry` says.
macro_rules! copies {
    ($calls:ident, $cap:expr, |$mount:ident| $retry:expr) => {
        service!($calls, |b| {
            let $mount = b
                .include(convert.workers(nonzero!(4)))
                .out(Conversions, eos())
                .max_attempts($cap)
                .dead_letter(DEAD);
            $retry.build()
        })
    };
}

/// The same on a batch subscription, whose records settle one by one.
macro_rules! batch_copies {
    ($batches:ident, $handler:ident, $cap:expr, |$mount:ident| $retry:expr) => {
        service!($batches, |b| {
            let $mount = b
                .include($handler.batch(nonzero!(4)))
                .out(Conversions, eos())
                .max_attempts($cap)
                .dead_letter(DEAD);
            $retry.build()
        })
    };
}

/// Retries its first batch after a second, then publishes a result of each record.
#[subscriber(KafkaTopic::new(INPUT).commit(Commit::Transactional(PIPELINE.to_owned())))]
async fn merge_later(
    inputs: &[Chunk],
    ctx: &mut Context<'_, KafkaBatchContext, Batches>,
    Out(conversions): Out<impl Publisher<Options = EosOptions>, Conversions>,
) -> HandlerOutcome {
    if ctx.state().note(inputs) == 0 {
        return HandlerOutcome::retry_after(Duration::from_secs(1));
    }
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
    HandlerOutcome::ack()
}

macro_rules! sorted_letters {
    ($tb:ident) => {{
        let mut ids = dead_ids!($tb);
        ids.sort_unstable();
        ids
    }};
}

/// The four ways a copy leaves, on the mount `$retry` writes.
macro_rules! copies_suite {
    ($name:ident, |$mount:ident| $retry:expr) => {
        mod $name {
            use super::*;

            #[tokio::test(start_paused = true)]
            async fn an_own_failure_at_the_cap_sends_one_letter() {
                for workers in [nonzero!(1), nonzero!(4)] {
                    let calls = Calls::default();
                    let tb = service!(calls, |b| {
                        let $mount = b
                            .include(convert.workers(workers))
                            .out(Conversions, eos())
                            .max_attempts(nonzero!(1u32))
                            .dead_letter(DEAD);
                        $retry.build()
                    });
                    seed!(
                        tb,
                        chunk(1, &[attempt(Publish::Refused, Answer::Ack)]),
                        chunk(2, &[attempt(Publish::Yes, Answer::Ack)])
                    );
                    assert_eq!(sorted_letters!(tb), [1], "{workers}, {:?}", calls.of(1));
                    assert_eq!(results!(tb), [2], "{workers}, {:?}", calls.of(1));
                    tb.shutdown().await.expect("shutdown");
                }
            }

            #[tokio::test(start_paused = true)]
            async fn a_batch_at_its_cap_sends_one_letter_per_record() {
                let batches = Batches::default();
                let tb = batch_copies!(batches, merge_poisoned, nonzero!(1u32), |$mount| $retry);
                let poison = [attempt(Publish::Refused, Answer::Ack)];
                seed!(tb, chunk(1, &poison), chunk(2, &poison), chunk(3, &poison));
                assert_eq!(sorted_letters!(tb), [1, 2, 3], "{:?}", batches.calls());
                assert_eq!(results!(tb), Vec::<u64>::new());
                tb.shutdown().await.expect("shutdown");
            }

            #[tokio::test(start_paused = true)]
            async fn a_batch_retried_later_comes_back_whole() {
                let batches = Batches::default();
                let tb = batch_copies!(batches, merge_later, nonzero!(3u32), |$mount| $retry);
                seed!(tb, chunk(1, &[]), chunk(2, &[]), chunk(3, &[]));
                tb.advance(Duration::from_secs(5))
                    .await
                    .expect("the copies leave");
                assert_eq!(results!(tb), [1, 2, 3], "{:?}", batches.calls());
                assert_eq!(sorted_letters!(tb), Vec::<u64>::new());
                assert_eq!(input_records!(tb), 6);
                tb.shutdown().await.expect("shutdown");
            }

            #[tokio::test(start_paused = true)]
            async fn a_neighbours_abort_at_a_cap_of_one_sends_only_its_own_letter() {
                let calls = Calls::default();
                let tb = copies!(calls, nonzero!(1u32), |$mount| $retry);
                seed!(tb, chunk(1, &[AT_WORK]), chunk(2, &[POISON]));
                assert_eq!(sorted_letters!(tb), [2], "{:?}", calls.of(1));
                assert_eq!(results!(tb), [1], "{:?}", calls.of(1));
                tb.shutdown().await.expect("shutdown");
            }

            /// The plain cap, with a neighbour that aborts the window the letter would lie in.
            #[tokio::test(start_paused = true)]
            async fn a_plain_cap_sends_one_letter_past_a_neighbours_abort() {
                let calls = Calls::default();
                let tb = copies!(calls, nonzero!(1u32), |$mount| $retry);
                seed!(
                    tb,
                    chunk(1, &[attempt(Publish::No, Answer::Retry)]),
                    chunk(2, &[POISON])
                );
                assert_eq!(sorted_letters!(tb), [1, 2], "{:?}", calls.of(1));
                assert_eq!(results!(tb), Vec::<u64>::new(), "{:?}", calls.of(1));
                tb.shutdown().await.expect("shutdown");
            }

            /// The record is committed during the delay, and a neighbour aborts the window the
            /// copy would lie in.
            #[tokio::test(start_paused = true)]
            async fn a_delayed_copy_has_its_record_run_after_the_delay() {
                let calls = Calls::default();
                let tb = copies!(calls, nonzero!(3u32), |$mount| $retry);
                let later = [
                    attempt(Publish::No, Answer::Later),
                    attempt(Publish::Yes, Answer::Ack),
                ];
                let slow = Try {
                    work_ms: 1_005,
                    ..POISON
                };
                seed!(
                    tb,
                    chunk(1, &later),
                    chunk(2, &[slow, attempt(Publish::Yes, Answer::Ack)])
                );
                tb.advance(Duration::from_secs(5))
                    .await
                    .expect("the copy leaves");
                assert_eq!(results!(tb), [1, 2], "{:?}", calls.of(1));
                assert_eq!(sorted_letters!(tb), Vec::<u64>::new());
                assert_eq!(input_records!(tb), 3);
                tb.shutdown().await.expect("shutdown");
            }
        }
    };
}

copies_suite!(through_an_exactly_once_pipeline, |mount| mount
    .out_retry(eos()));
copies_suite!(through_a_pipeline_with_eos_replies, |mount| mount
    .out_retry(eos())
    .transform(EosReplies));
copies_suite!(through_a_transactional_publisher, |mount| mount
    .out_retry(PlainPublish::default().transactional_id("copies")));

/// Copies every header of the delivery into the reply, as a tracing setup does.
#[derive(Clone, Copy)]
struct ForwardHeaders;

impl<C, Options> PublishTransform<ForReply<C>, Options> for ForwardHeaders {
    type Destination = Reads;

    fn apply(
        &self,
        out: &mut ruststream::runtime::Outgoing<'_>,
        _options: &mut Option<Options>,
        cx: &PublishContext<'_, C>,
    ) {
        for (name, value) in cx.headers().iter() {
            out.headers_mut().insert(name.to_owned(), value.to_vec());
        }
    }
}

/// A reply with the delivery's headers is a reply: it lies in the window, goes with its abort and
/// comes with the replay, on the first delivery and on a repeated one.
#[tokio::test(start_paused = true)]
async fn a_reply_with_forwarded_headers_stays_in_its_window() {
    let answers = [
        vec![attempt(Publish::Yes, Answer::Ack)],
        vec![
            attempt(Publish::No, Answer::Retry),
            attempt(Publish::Yes, Answer::Ack),
        ],
    ];
    for (deliveries, first) in [2, 3].into_iter().zip(answers) {
        let calls = Calls::default();
        let tb = service!(calls, |b| b
            .include(reply_as_told.workers(nonzero!(4)))
            .out_reply(eos())
            .transform(ForwardHeaders)
            .transform(EosReplies)
            .build());
        let slow = Try {
            work_ms: 20,
            ..POISON
        };
        seed!(
            tb,
            chunk(1, &first),
            chunk(2, &[slow, attempt(Publish::Yes, Answer::Ack)])
        );
        assert_eq!(calls.of(1).len(), deliveries, "{:?}", calls.of(1));
        assert_eq!(results!(tb), [1, 2], "{:?}", calls.of(1));
        tb.shutdown().await.expect("shutdown");
    }
}

/// Publishes a result with every header of the delivery, and retries a refused publish.
#[subscriber(KafkaTopic::new(INPUT).commit(Commit::Transactional(PIPELINE.to_owned())))]
async fn convert_forwarding(
    chunk: &Chunk,
    ctx: &mut Context<'_, KafkaContext, Calls>,
    Ctx(position): Ctx<Position>,
    Out(conversions): Out<impl Publisher<Options = EosOptions>, Conversions>,
) -> HandlerOutcome {
    let n = ctx
        .state()
        .note(chunk.id, ctx.headers().get_str(RETRY_COUNT_HEADER));
    let this = chunk.tries.get(n).or_else(|| chunk.tries.last()).copied();
    let this = this.unwrap_or_default();
    if this.answer == Answer::Retry {
        return HandlerOutcome::retry();
    }
    sleep(Duration::from_millis(this.work_ms)).await;
    let pad = if this.publish == Publish::Refused {
        "x".repeat(2_000_000)
    } else {
        String::new()
    };
    let headers = ctx.headers().clone();
    let sent = conversions
        .message(&Converted { id: chunk.id, pad })
        .to(OUTPUT)
        .with_headers(headers)
        .source(position)
        .publish()
        .await;
    if sent.is_err() {
        return HandlerOutcome::retry();
    }
    HandlerOutcome::ack()
}

/// The same for a slot publish that names its source.
#[tokio::test(start_paused = true)]
async fn a_slot_publish_with_forwarded_headers_stays_in_its_window() {
    let answers = [
        vec![attempt(Publish::Yes, Answer::Ack)],
        vec![
            attempt(Publish::No, Answer::Retry),
            attempt(Publish::Yes, Answer::Ack),
        ],
    ];
    for (deliveries, first) in [2, 3].into_iter().zip(answers) {
        let calls = Calls::default();
        let tb = service!(calls, |b| b
            .include(convert_forwarding.workers(nonzero!(4)))
            .out(Conversions, eos())
            .build());
        let slow = Try {
            work_ms: 20,
            ..POISON
        };
        seed!(
            tb,
            chunk(1, &first),
            chunk(2, &[slow, attempt(Publish::Yes, Answer::Ack)])
        );
        assert_eq!(calls.of(1).len(), deliveries, "{:?}", calls.of(1));
        assert_eq!(results!(tb), [1, 2], "{:?}", calls.of(1));
        tb.shutdown().await.expect("shutdown");
    }
}

/// Publishes with every header of the delivery and names no source, then keeps what was refused.
#[subscriber(KafkaTopic::new(INPUT).commit(Commit::Transactional(PIPELINE.to_owned())))]
async fn forward_unsourced(
    chunk: &Chunk,
    ctx: &mut Context<'_, KafkaContext, Calls>,
    Out(conversions): Out<impl Publisher<Options = EosOptions>, Conversions>,
) -> HandlerOutcome {
    let headers = ctx.headers().clone();
    let sent = conversions
        .message(&Converted {
            id: chunk.id,
            pad: String::new(),
        })
        .to(OUTPUT)
        .with_headers(headers)
        .publish()
        .await;
    let named_no_source = sent.is_err_and(|err| err.to_string().contains("names no source"));
    if named_no_source {
        let refused = &ctx.state().1;
        refused.lock().expect("calls mutex poisoned").push(chunk.id);
    }
    HandlerOutcome::ack()
}

/// A handler's own publish of a record at work is refused, forwarded headers or not.
#[tokio::test(start_paused = true)]
async fn an_unsourced_publish_of_a_record_at_work_is_refused() {
    let calls = Calls::default();
    let tb = service!(calls, |b| b
        .include(forward_unsourced)
        .out(Conversions, eos())
        .build());
    seed!(tb, chunk(1, &[]));
    assert_eq!(*calls.1.lock().expect("calls mutex poisoned"), [1]);
    assert_eq!(results!(tb), Vec::<u64>::new());
    tb.shutdown().await.expect("shutdown");
}
