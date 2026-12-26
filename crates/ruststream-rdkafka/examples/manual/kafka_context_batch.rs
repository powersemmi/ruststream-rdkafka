//! The service of `examples/kafka_context_batch.rs` written without `#[subscriber]`: a batch body
//! typed over `KafkaBatchContext` reaches the subscription's seek handle by its key.
//!
//! ```text
//! cargo test --example manual_kafka_context_batch --features testing
//! cargo run --example manual_kafka_context_batch --features testing,ruststream/logging -- run
//! ```

use std::process::ExitCode;

use ruststream::runtime::cli::run_main;
use ruststream::schemars::JsonSchema;
use ruststream_rdkafka::context::KafkaBatchContext;
use ruststream_rdkafka::prelude::*;
use serde::{Deserialize, Serialize};

#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing, JsonSchema)]
#[schemars(crate = "ruststream::schemars")]
#[outgoing(name = "jobs")]
struct Job {
    id: u64,
    /// The partition and offset to go on from, set by a producer that knows the jobs before them
    /// are unprocessable.
    resume_at: Option<(i32, i64)>,
}

// --8<-- [start:batch]
/// Skips runs of jobs known to fail: every job that names a place moves its partition there, and of
/// two that name one partition the later wins. The offset lies past the job that carries it: an
/// earlier one would read that job again. The skip is a hint: a seek this member cannot make, a
/// partition another one holds, is logged and the batch is acknowledged.
struct Drain;

impl Handle<[Job], (), (), KafkaBatchContext> for Drain {
    async fn handle(
        &self,
        jobs: &[Job],
        _outs: &(),
        ctx: &mut Context<'_, KafkaBatchContext>,
    ) -> Result<(), Vec<HandlerOutcome>> {
        tracing::info!(jobs = jobs.len(), "draining jobs");
        for (partition, offset) in jobs.iter().filter_map(|job| job.resume_at) {
            let target = KafkaPosition::offset(partition, offset);
            if let Err(error) = ctx.context(SeekHandle).seek(target).await {
                tracing::warn!(subscription = ctx.name(), partition, offset, %error, "not skipped");
            }
        }
        Ok(())
    }
}

fn jobs() -> KafkaTopic {
    KafkaTopic::new("jobs")
        .group("jobs-svc")
        .commit(Commit::Tracked)
}
// --8<-- [end:batch]

fn app() -> impl App<State = ()> {
    RustStream::new(AppInfo::new("jobs", "0.1.0")).with_broker(
        KafkaBroker::new(["localhost:9092"]),
        |b| {
            let drain = subscriber("jobs", Drain).map_source(|_| jobs());
            b.include(drain.batch(nonzero!(128usize)).build())
        },
    )
}

fn main() -> ExitCode {
    run_main(app)
}

#[cfg(test)]
mod tests {
    use std::error::Error;

    use futures::future::join_all;
    use ruststream::testing::TestApp;
    use ruststream_rdkafka::prelude::*;

    use super::{Job, app};

    fn job(id: u64, resume_at: Option<(i32, i64)>) -> Job {
        Job { id, resume_at }
    }

    /// The ids of every batch the handler received.
    fn drained(tb: &TestApp<()>) -> Vec<Vec<u64>> {
        tb.broker::<KafkaBroker>()
            .subscriber("jobs")
            .batches::<Job>()
            .iter()
            .map(|batch| batch.iter().map(|job| job.id).collect())
            .collect()
    }

    #[tokio::test]
    async fn the_jobs_before_resume_at_are_skipped() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app()).await?;
        // Job 0 says the jobs up to offset 150 cannot be processed; all 200 wait in the queue.
        let jobs: Vec<Job> = (0..200)
            .map(|id| job(id, (id == 0).then_some((0, 150))))
            .collect();
        let broker = tb.broker::<KafkaBroker>();
        for published in join_all(jobs.iter().map(|job| broker.message(job).publish())).await {
            published?;
        }

        // The first batch was full when its seek moved the partition past jobs 128 to 149.
        let first: Vec<u64> = (0..128).collect();
        let rest: Vec<u64> = (150..200).collect();
        assert_eq!(drained(&tb), [first, rest]);
        Ok(())
    }

    #[tokio::test]
    async fn the_later_of_two_targets_wins() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app()).await?;
        let jobs = [
            job(0, Some((0, 3))),
            job(1, Some((0, 5))),
            job(2, None),
            job(3, None),
            job(4, None),
            job(5, None),
        ];
        // Published together on one thread, so the six wait as one batch.
        let broker = tb.broker::<KafkaBroker>();
        for published in join_all(jobs.iter().map(|job| broker.message(job).publish())).await {
            published?;
        }

        assert_eq!(drained(&tb), [vec![0, 1, 2, 3, 4, 5], vec![5]]);
        Ok(())
    }

    #[tokio::test]
    async fn a_target_the_member_does_not_hold_is_skipped() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app()).await?;
        // `jobs` has one partition, so partition 7 is another member's.
        let jobs = [
            job(0, Some((7, 0))),
            job(1, Some((0, 3))),
            job(2, None),
            job(3, None),
        ];
        let broker = tb.broker::<KafkaBroker>();
        for published in join_all(jobs.iter().map(|job| broker.message(job).publish())).await {
            published?;
        }

        // The other target still applies, and no job comes back for the refused one.
        assert_eq!(drained(&tb), [vec![0, 1, 2, 3], vec![3]]);
        Ok(())
    }
}
