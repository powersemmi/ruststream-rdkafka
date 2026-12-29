//! A record given up by `drop()`, or at the cap with no dead letter, after its own publish failed
//! is not run again, whatever else aborts the window.

use super::*;

const BAD: [Try; 1] = [FAILED_DROP];
const GOOD: [Try; 1] = [attempt(Publish::Yes, Answer::Ack)];

/// Good records 1, 3 and 5 around bad records 2 and 4, then the bad record 6 where `$third`. Each
/// bad record runs at least once and at most as often as `$most` says, in their order.
macro_rules! bad_among_good {
    ($convert:expr, $third:expr, $most:expr) => {{
        let calls = Calls::default();
        let tb = service!(calls, |b| b
            .include($convert)
            .out(Conversions, eos())
            .build());
        if $third {
            seed!(
                tb,
                chunk(1, &GOOD),
                chunk(2, &BAD),
                chunk(3, &GOOD),
                chunk(4, &BAD),
                chunk(5, &GOOD),
                chunk(6, &BAD)
            );
        } else {
            seed!(
                tb,
                chunk(1, &GOOD),
                chunk(2, &BAD),
                chunk(3, &GOOD),
                chunk(4, &BAD),
                chunk(5, &GOOD)
            );
        }
        assert_eq!(results!(tb), [1, 3, 5], "{:?}", calls);
        let bad: &[u64] = if $third { &[2, 4, 6] } else { &[2, 4] };
        for (&id, most) in bad.iter().zip($most) {
            let ran = calls.of(id).len();
            assert!(
                (1..=most).contains(&ran),
                "record {id} ran {ran} times: {calls:?}"
            );
        }
        tb.shutdown().await.expect("shutdown");
    }};
}

#[tokio::test(start_paused = true)]
async fn two_records_given_up_stay_given_up() {
    bad_among_good!(convert, false, [1, 1]);
}

#[tokio::test(start_paused = true)]
async fn three_records_given_up_stay_given_up() {
    bad_among_good!(convert, true, [1, 1, 1]);
}

/// Workers have a later record at work when an earlier one fails: its publish is refused as
/// superseded, which gives nothing up, and it runs once more.
#[tokio::test(start_paused = true)]
async fn two_records_given_up_by_workers_stay_given_up() {
    bad_among_good!(convert.workers(nonzero!(4)), false, [1, 2]);
}

#[tokio::test(start_paused = true)]
async fn three_records_given_up_by_workers_stay_given_up() {
    bad_among_good!(convert.workers(nonzero!(4)), true, [1, 2, 3]);
}

#[tokio::test(start_paused = true)]
async fn two_records_given_up_at_a_cap_with_no_dead_letter_stay_given_up() {
    let calls = Calls::default();
    let tb = service!(calls, |b| b
        .include(convert)
        .out(Conversions, eos())
        .max_attempts(nonzero!(2u32))
        .build());
    let bad = [attempt(Publish::Refused, Answer::Retry)];
    seed!(
        tb,
        chunk(1, &GOOD),
        chunk(2, &bad),
        chunk(3, &GOOD),
        chunk(4, &bad),
        chunk(5, &GOOD)
    );
    assert_eq!(results!(tb), [1, 3, 5], "{calls:?}");
    assert_eq!(calls.of(2), ["", "1"], "{calls:?}");
    assert_eq!(calls.of(4), ["", "1"], "{calls:?}");
    tb.shutdown().await.expect("shutdown");
}

/// Publishes a result of each record of a batch, or one too large where its first try says so. The
/// record whose publish the cluster refused is dropped, one refused behind it is retried.
#[subscriber(KafkaTopic::new(INPUT).commit(Commit::Transactional(PIPELINE.to_owned())))]
async fn merge_each(
    inputs: &[Chunk],
    ctx: &mut Context<'_, KafkaBatchContext, Batches>,
    Out(conversions): Out<impl Publisher<Options = EosOptions>, Conversions>,
) -> Vec<HandlerOutcome> {
    ctx.state().note(inputs);
    let position = ctx.context(Position);
    let mut outcomes = Vec::new();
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
        outcomes.push(match sent {
            Ok(()) => HandlerOutcome::ack(),
            Err(err) if refused && !err.to_string().contains("superseded by its replay") => {
                HandlerOutcome::drop()
            }
            Err(_) => HandlerOutcome::retry(),
        });
    }
    outcomes
}

/// The second bad record is refused only behind the first one in the first batch, so its drop
/// comes one window later.
#[tokio::test(start_paused = true)]
async fn two_records_given_up_in_batches_stay_given_up() {
    let batches = Batches::default();
    let tb = service!(batches, |b| b
        .include(merge_each.batch(nonzero!(8)))
        .out(Conversions, eos())
        .build());
    seed!(
        tb,
        chunk(1, &GOOD),
        chunk(2, &BAD),
        chunk(3, &GOOD),
        chunk(4, &BAD),
        chunk(5, &GOOD)
    );
    assert_eq!(results!(tb), [1, 3, 5], "{:?}", batches.calls());
    assert_eq!(
        batches.calls(),
        [vec![1, 2, 3, 4, 5], vec![1, 3, 4, 5], vec![1, 3, 5]]
    );
    tb.shutdown().await.expect("shutdown");
}

/// A neighbour's abort does not run a record given up before it.
#[tokio::test(start_paused = true)]
async fn a_neighbours_abort_does_not_run_a_given_up_record_again() {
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
    seed!(tb, chunk(1, &BAD), chunk(2, &failing_once));
    assert_eq!(calls.of(1), [""], "{:?}", calls.of(2));
    assert_eq!(results!(tb), [2]);
    tb.shutdown().await.expect("shutdown");
}

/// Only a delivery whose own publish failed is given up for good: one dropped after a good publish,
/// or with none, goes with its window and runs again after a neighbour's abort.
#[tokio::test(start_paused = true)]
async fn a_drop_with_no_failed_publish_runs_again_after_a_neighbours_abort() {
    for publish in [Publish::Yes, Publish::No] {
        let calls = Calls::default();
        let tb = service!(calls, |b| b
            .include(convert)
            .out(Conversions, eos())
            .build());
        let failing_once = [
            attempt(Publish::Refused, Answer::Ack),
            attempt(Publish::Yes, Answer::Ack),
        ];
        seed!(
            tb,
            chunk(1, &[attempt(publish, Answer::Drop)]),
            chunk(2, &failing_once)
        );
        assert_eq!(calls.of(1), ["", ""], "{publish:?}: {:?}", calls.of(2));
        let expected: &[u64] = if publish == Publish::Yes {
            &[1, 2]
        } else {
            &[2]
        };
        assert_eq!(results!(tb), expected, "{publish:?}");
        tb.shutdown().await.expect("shutdown");
    }
}
