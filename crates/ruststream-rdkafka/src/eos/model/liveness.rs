//! The partition goes on: with any number of records that always fail and are given up, every
//! committed offset reaches the end of its records, with nothing repaired on the way.
//!
//! Left out: a `retry()` with no cap, which is the service's own wish.

use proptest::array::{uniform2, uniform6};

use super::*;

/// What one record does every time it is handled.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Fate {
    /// Publishes and acknowledges, or answers `retry()` under the cap where it was refused.
    Good,
    /// Its publish fails, and it answers `drop()`.
    Drop,
    /// Its publish fails, and it answers `retry()` up to the cap.
    Cap,
    /// Its publish fails, and it acknowledges all the same.
    Ack,
    /// The cluster takes no batch with its record, so the publishes in flight beside it are
    /// refused too; it answers `retry()` up to the cap.
    Oversized,
}

/// The fates of the records of one subscription, and what it declares for the ones at the cap.
#[derive(Debug, Clone, Copy)]
pub(super) struct Standing {
    fates: [Fate; 6],
    letter: bool,
}

impl Standing {
    pub(super) fn fate(self, (_, partition, offset): Input) -> Fate {
        let at = i64::from(partition) * RECORDS + offset;
        self.fates[usize::try_from(at).expect("a small index")]
    }

    /// The dead letter the subscription declares for its records at the cap.
    pub(super) fn dead_letter(self) -> Option<&'static str> {
        self.letter.then_some(DEAD)
    }

    /// Where a delivery of `inputs` publishes: a destination the cluster refuses, where one of
    /// them always fails.
    pub(super) fn destination(self, inputs: &[Input]) -> &'static str {
        if inputs
            .iter()
            .any(|&input| self.fate(input) == Fate::Oversized)
        {
            OVERSIZED
        } else if inputs.iter().all(|&input| self.fate(input) == Fate::Good) {
            "out"
        } else {
            "no such topic"
        }
    }

    /// Settles one record of a delivery whose publish went as `outcome` says.
    pub(super) async fn settle(
        self,
        pipelines: &Pipelines,
        record: KafkaMessage,
        input: Input,
        outcome: Outcome,
        notes: &Shared,
    ) {
        match self.fate(input) {
            Fate::Good if outcome.published => {
                acknowledge(pipelines, record, input, outcome, notes).await;
            }
            Fate::Ack => acknowledge(pipelines, record, input, outcome, notes).await,
            Fate::Drop => {
                if outcome.failed {
                    note_given_up(&record, input, notes);
                }
                record.nack(false).await.expect("reject");
            }
            Fate::Good | Fate::Cap | Fate::Oversized => {
                retry(pipelines, record, input, false, outcome, notes).await;
            }
        }
    }
}

/// Handles every delivery by its record until all the offsets are at the end.
async fn goes_on(letter: bool, fates: [[Fate; 6]; 2]) -> Result<(), String> {
    let world = World::start_with(letter).await;
    let stuck = async {
        for _ in 0..600 {
            for (subscription, fates) in world.subscriptions.iter().zip(fates) {
                let standing = Standing { fates, letter };
                subscription.worker.ask(Action::Standing(standing));
            }
            sleep(Duration::from_millis(200)).await;
            world.check_offsets()?;
            if partitions().all(|(at, partition)| world.committed(at, partition) == RECORDS) {
                // What a batch refused in company left to do ends with its records' commit, with
                // nothing published after it.
                let inner = &world.pipelines.own.inner;
                let mut window = inner.window.lock().expect("window mutex poisoned");
                let owed = window
                    .careful
                    .is_on()
                    .then(|| format!("{:?}", window.careful));
                drop(window);
                return owed.map_or(Ok(()), |owed| Err(format!("still careful: {owed}")));
            }
        }
        let stands = partitions()
            .map(|(at, partition)| {
                let committed = world.committed(at, partition);
                format!("{}{partition} at {committed}", TOPICS[at])
            })
            .collect::<Vec<_>>();
        Err(format!("no end of {RECORDS}: {}", stands.join(", ")))
    };
    stuck.await.map_err(|failure: String| {
        let log = lock(&world.notes).log.join("\n");
        format!("{failure}\n{log}")
    })
}

#[test]
fn a_partition_reaches_its_end_whatever_records_are_given_up() {
    let fate = || {
        prop_oneof![
            Just(Fate::Good),
            Just(Fate::Drop),
            Just(Fate::Cap),
            Just(Fate::Ack),
            Just(Fate::Oversized)
        ]
    };
    let cases = env::var("KAFKA_EOS_MODEL_CASES")
        .ok()
        .and_then(|cases| cases.parse().ok())
        .unwrap_or(200);
    let mut runner = TestRunner::new(Config {
        cases,
        source_file: Some(file!()),
        ..Config::default()
    });
    let records = (any::<bool>(), uniform2(uniform6(fate())));
    let outcome = runner.run(&records, |(letter, fates)| {
        let runtime = runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .expect("a runtime");
        runtime
            .block_on(goes_on(letter, fates))
            .map_err(TestCaseError::fail)
    });
    if let Err(failure) = outcome {
        panic!("{failure}");
    }
}

/// Each partition's last record is one no batch is taken with, so nothing is published after it
/// is given up: the pipeline is careful no longer once it is committed past, letter or not.
#[test]
fn a_quiet_partition_whose_last_record_is_refused_ends_the_careful_publishing() {
    use Fate::{Good, Oversized};
    let fates = [[Good, Good, Oversized, Good, Good, Oversized]; 2];
    for letter in [true, false] {
        let runtime = runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .expect("a runtime");
        if let Err(failure) = runtime.block_on(goes_on(letter, fates)) {
            panic!("{failure}");
        }
    }
}
