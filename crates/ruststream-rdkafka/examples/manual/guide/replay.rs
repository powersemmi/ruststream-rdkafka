//! The service of the Replay and seeking guide, written without the macros: each handler is a
//! type with an `impl Handle` that declares the Kafka context and the app's state, the start
//! positions are steps of the mount chain, and `main` is written by hand.
//!
//! ```text
//! just brokers-up
//! cargo run --example manual_guide_replay --features testing,ruststream/logging -- run
//! ```

// A test drives the app on its own task; the app's cold path carries no Send.
#![allow(clippy::future_not_send)]

use std::collections::HashMap;
use std::convert::Infallible;
use std::future::{Future, ready};
use std::process::ExitCode;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use ruststream::runtime::cli::run_main;
use ruststream::schemars::JsonSchema;
use ruststream_rdkafka::context::{KafkaBatchContext, KafkaContext};
use ruststream_rdkafka::prelude::*;
use serde::Deserialize;

#[cfg(test)]
#[path = "../../../tests/live/mod.rs"]
mod live;

// --8<-- [start:projection]
/// One posting of the ledger. `revision` is the ledger's revision: a correction of past
/// postings is published as a new revision, and a read model meeting one rebuilds itself.
#[derive(Debug, PartialEq, Deserialize, JsonSchema)]
#[schemars(crate = "ruststream::schemars")]
struct Entry {
    id: u64,
    account: String,
    amount_cents: i64,
    revision: u32,
}

/// A read model kept in memory: the balance of every account.
#[derive(Debug, Default)]
struct Projection {
    revision: u32,
    balances: HashMap<String, i64>,
}

impl Projection {
    /// Applies `entry`, or leaves the model as it is and answers `false` when the entry belongs
    /// to a newer revision, which the model has to be rebuilt for from the start of the log.
    fn apply(&mut self, entry: &Entry) -> bool {
        if entry.revision > self.revision {
            return false;
        }
        *self.balances.entry(entry.account.clone()).or_default() += entry.amount_cents;
        true
    }

    /// Applies a whole batch, or none of it: the newer revision one of its entries belongs to is
    /// answered instead.
    fn apply_batch(&mut self, entries: &[Entry]) -> Option<u32> {
        let newer = entries
            .iter()
            .map(|entry| entry.revision)
            .find(|revision| *revision > self.revision);
        if newer.is_none() {
            for entry in entries {
                self.apply(entry);
            }
        }
        newer
    }

    /// Clears the model for `revision`. Called once the seek that reads the log again is
    /// accepted, so a refused seek leaves the rebuild to be asked for again.
    fn rebuild(&mut self, revision: u32) {
        self.revision = revision;
        self.balances.clear();
    }
}

/// The service's state: one read model per subscription that builds one.
#[derive(Clone, Default)]
struct Projections {
    balances: Arc<Mutex<Projection>>,
    spend: Arc<Mutex<Projection>>,
}
// --8<-- [end:projection]

// --8<-- [start:balance]
/// Declaring `KafkaContext` is what puts the seek handle in the context.
struct ProjectBalance;

impl Handle<Entry, (), (), KafkaContext, Projections> for ProjectBalance {
    async fn handle(
        &self,
        entry: &Entry,
        _outs: &(),
        ctx: &mut Context<'_, KafkaContext, Projections>,
    ) -> Result<(), HandlerOutcome> {
        let applied = ctx
            .state()
            .balances
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .apply(entry);
        if applied {
            tracing::info!(entry.id, "balance updated");
            return Ok(());
        }
        tracing::info!(
            entry.id,
            entry.revision,
            "new revision, rebuilding the balances"
        );
        if ctx
            .context(SeekHandle)
            .seek(KafkaPosition::earliest())
            .await
            .is_err()
        {
            return Err(HandlerOutcome::retry());
        }
        ctx.state()
            .balances
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .rebuild(entry.revision);
        Ok(())
    }
}
// --8<-- [end:balance]

// --8<-- [start:batch]
/// A batch body declares `KafkaBatchContext`, which carries the same seek handle.
struct ProjectSpend;

impl Handle<[Entry], (), (), KafkaBatchContext, Projections> for ProjectSpend {
    async fn handle(
        &self,
        entries: &[Entry],
        _outs: &(),
        ctx: &mut Context<'_, KafkaBatchContext, Projections>,
    ) -> Result<(), Vec<HandlerOutcome>> {
        let newer = ctx
            .state()
            .spend
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .apply_batch(entries);
        let Some(revision) = newer else {
            tracing::info!(entries = entries.len(), "card spend updated");
            return Ok(());
        };
        tracing::info!(revision, "new revision, rebuilding the card spend");
        if ctx
            .context(SeekHandle)
            .seek(KafkaPosition::earliest())
            .await
            .is_err()
        {
            return Err(entries.iter().map(|_| HandlerOutcome::retry()).collect());
        }
        ctx.state()
            .spend
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .rebuild(revision);
        Ok(())
    }
}
// --8<-- [end:batch]

// --8<-- [start:payouts]
/// A payout as the payments service publishes it.
#[derive(Debug, PartialEq, Deserialize, JsonSchema)]
#[schemars(crate = "ruststream::schemars")]
struct Payout {
    id: u64,
    amount_cents: i64,
}

/// The body reads no context, but runs in an app whose state is `Projections`.
struct ReviewPayout;

impl Handle<Payout, (), (), (), Projections> for ReviewPayout {
    fn handle(
        &self,
        payout: &Payout,
        _outs: &(),
        _ctx: &mut Context<'_, (), Projections>,
    ) -> impl Future<Output = Result<(), HandlerOutcome>> {
        tracing::info!(payout.id, payout.amount_cents, "payout reviewed");
        ready(Ok(()))
    }
}
// --8<-- [end:payouts]

// --8<-- [start:service]
/// Milliseconds since the epoch, the unit Kafka stamps records with.
fn epoch_millis(at: SystemTime) -> i64 {
    at.duration_since(UNIX_EPOCH).map_or(0, |since| {
        i64::try_from(since.as_millis()).unwrap_or(i64::MAX)
    })
}

fn service(broker: KafkaBroker, review_from: SystemTime) -> impl App<State = Projections> {
    RustStream::new(AppInfo::new("ledger", "0.1.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(Projections::default()))
        .with_broker(broker, |b| {
            b.include(
                subscriber("ledger", ProjectBalance)
                    .map_source(|_| {
                        KafkaTopic::new("ledger")
                            .group("balances")
                            .commit(Commit::Tracked)
                    })
                    .start_at(KafkaPosition::earliest())
                    .build(),
            )
            .include(
                subscriber("card-entries", ProjectSpend)
                    .map_source(|_| {
                        KafkaTopic::new("card-entries")
                            .group("card-spend")
                            .commit(Commit::Tracked)
                    })
                    .start_at(KafkaPosition::earliest())
                    .batch(nonzero!(500usize))
                    .build(),
            )
            .include(
                subscriber("payouts", ReviewPayout)
                    .map_source(|_| {
                        KafkaTopic::new("payouts")
                            .group("payout-review")
                            .commit(Commit::Tracked)
                    })
                    .start_at(KafkaPosition::timestamp(epoch_millis(review_from)))
                    .build(),
            )
        })
}

/// The review reads the payouts of the last seven days on every start.
const REVIEW_WINDOW: Duration = Duration::from_hours(7 * 24);

fn app() -> impl App<State = Projections> {
    let review_from = SystemTime::now() - REVIEW_WINDOW;
    service(KafkaBroker::new(["localhost:9092"]), review_from)
}

fn main() -> ExitCode {
    run_main(app)
}
// --8<-- [end:service]

#[cfg(test)]
mod tests {
    use std::error::Error;
    use std::time::{Duration, SystemTime};

    use ruststream::testing::TestApp;
    use ruststream_rdkafka::prelude::*;
    use serde::{Deserialize, Serialize};

    use super::{Entry, Projection, Projections, REVIEW_WINDOW, app, live, service};

    /// A posting as the ledger publishes it; the call names the topic.
    #[derive(Serialize)]
    struct Posted {
        id: u64,
        account: &'static str,
        amount_cents: i64,
        revision: u32,
    }

    impl OutgoingDestination for Posted {
        type Form = CallerName;
    }

    impl MessageHeaders for Posted {
        type Contract = NoHeaders;
    }

    impl MessageInfo for Posted {
        const NAME: &'static str = "Posted";
        const DESCRIPTION: Option<&'static str> = None;
    }

    fn posted(id: u64, revision: u32) -> Posted {
        Posted {
            id,
            account: "acc-1",
            amount_cents: 100,
            revision,
        }
    }

    /// A payout as the payments service publishes it.
    #[derive(Serialize)]
    struct PaidOut {
        id: u64,
        amount_cents: i64,
    }

    impl OutgoingDestination for PaidOut {
        type Form = FixedName;

        const DESTINATION: &'static str = "payouts";
    }

    impl MessageHeaders for PaidOut {
        type Contract = NoHeaders;
    }

    impl MessageInfo for PaidOut {
        const NAME: &'static str = "PaidOut";
        const DESCRIPTION: Option<&'static str> = None;
    }

    /// The ids `topic`'s handler received, in order.
    fn ids(tb: &TestApp<Projections>, topic: &str) -> Vec<u64> {
        #[derive(Deserialize)]
        struct Id {
            id: u64,
        }
        tb.broker::<KafkaBroker>()
            .subscriber(topic)
            .received::<Id>()
            .into_iter()
            .map(|entry| entry.id)
            .collect()
    }

    /// An in-process seek to the start of the log is never refused, so the model is asked
    /// directly: until it is rebuilt, the redelivered posting asks again.
    #[test]
    fn a_rebuild_is_asked_for_until_it_has_started() {
        let corrected = Entry {
            id: 3,
            account: "acc-1".to_owned(),
            amount_cents: 100,
            revision: 1,
        };
        let mut balances = Projection::default();

        assert!(!balances.apply(&corrected));
        assert!(!balances.apply(&corrected), "the redelivery asks again");
        balances.rebuild(1);
        assert!(balances.apply(&corrected));
    }

    #[test]
    fn a_batch_with_a_newer_posting_is_applied_whole_after_the_rebuild() {
        let entry = |id, revision| Entry {
            id,
            account: "acc-1".to_owned(),
            amount_cents: 100,
            revision,
        };
        let batch = [entry(1, 0), entry(2, 1)];
        let mut spend = Projection::default();

        assert_eq!(spend.apply_batch(&batch), Some(1));
        assert!(
            spend.balances.is_empty(),
            "none of the batch is applied yet"
        );
        assert_eq!(
            spend.apply_batch(&batch),
            Some(1),
            "the redelivery asks again"
        );
        spend.rebuild(1);
        assert_eq!(spend.apply_batch(&batch), None);
        assert_eq!(spend.balances["acc-1"], 200);
    }

    #[tokio::test]
    async fn a_new_revision_rebuilds_the_balances_from_the_start() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app()).await?;

        for (id, revision) in [(1, 0), (2, 0), (3, 1)] {
            tb.broker::<KafkaBroker>()
                .message(&posted(id, revision))
                .to("ledger")
                .publish()
                .await?;
        }

        assert_eq!(ids(&tb, "ledger"), [1, 2, 3, 1, 2, 3]);
        tb.shutdown().await?;
        Ok(())
    }

    #[tokio::test]
    async fn a_batch_with_a_new_revision_rebuilds_the_spend() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app()).await?;

        for (id, revision) in [(1, 0), (2, 1)] {
            tb.broker::<KafkaBroker>()
                .message(&posted(id, revision))
                .to("card-entries")
                .publish()
                .await?;
        }

        assert_eq!(ids(&tb, "card-entries"), [1, 2, 1, 2]);
        tb.broker::<KafkaBroker>()
            .subscriber("card-entries")
            .assert_batch_sizes(&[1, 1, 2]);
        tb.shutdown().await?;
        Ok(())
    }

    #[tokio::test]
    async fn the_review_reads_the_payouts_published_after_its_moment() -> Result<(), Box<dyn Error>>
    {
        let review_from = SystemTime::now();
        let tb = TestApp::start(service(KafkaBroker::new(["kafka:9092"]), review_from)).await?;

        tb.broker::<KafkaBroker>()
            .message(&PaidOut {
                id: 1,
                amount_cents: 500,
            })
            .publish()
            .await?;

        assert_eq!(ids(&tb, "payouts"), [1]);
        tb.shutdown().await?;
        Ok(())
    }

    /// Starts the service on the stand.
    async fn start_live(url: &str, review_from: SystemTime) -> TestApp<Projections> {
        let broker = KafkaBroker::new([url]);
        TestApp::start_live_within(service(broker, review_from), Duration::from_secs(30))
            .await
            .expect("start live")
    }

    /// Both replays on the stand, in the groups the descriptors name. One test holds both: each
    /// starts the whole service, so two at once would share its partitions. The topics are
    /// recreated, so no earlier run's records or commits apply.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn live_the_start_positions_replay_across_restarts() {
        let Some(url) = live::url("KAFKA_TEST_URL") else {
            return;
        };
        // The manual twin of this example runs the same service.
        let _stand = live::exclusive("guide-replay");
        live::recreate_topic(&url, "payouts", 1).await;
        the_balances_replay_the_whole_log(&url).await;
        the_spend_replays_the_whole_log(&url).await;
        the_review_starts_at_its_moment(&url).await;
    }

    /// Two starts: the second replays what the first one handled and committed.
    async fn the_balances_replay_the_whole_log(url: &str) {
        live::recreate_topic(url, "ledger", 1).await;
        let window = SystemTime::now() - REVIEW_WINDOW;

        let tb = start_live(url, window).await;
        post(&tb, 1).await;
        tb.shutdown().await.expect("shutdown");

        let tb = start_live(url, window).await;
        post(&tb, 2).await;
        // The harness waits for one delivery per publish; on one partition, what the start
        // position replays arrives ahead of the record published now.
        assert_eq!(ids(&tb, "ledger")[0], 1);
        tb.shutdown().await.expect("shutdown");
    }

    /// The spend lives in memory as the balances do, so the second start replays its log too.
    async fn the_spend_replays_the_whole_log(url: &str) {
        // Every start replays the ledger, so it is emptied to leave the card entries alone.
        live::recreate_topic(url, "ledger", 1).await;
        live::recreate_topic(url, "card-entries", 1).await;
        let window = SystemTime::now() - REVIEW_WINDOW;

        let tb = start_live(url, window).await;
        spend(&tb, 1).await;
        tb.shutdown().await.expect("shutdown");

        let tb = start_live(url, window).await;
        spend(&tb, 2).await;
        assert_eq!(ids(&tb, "card-entries")[0], 1);
        tb.shutdown().await.expect("shutdown");
    }

    /// Three starts. The third starts the review between payout 1 and payout 2, so it replays
    /// payout 2, which the group has committed, and skips payout 1.
    async fn the_review_starts_at_its_moment(url: &str) {
        // Both logs are replayed on every start, so they are emptied to leave the payouts alone.
        live::recreate_topic(url, "ledger", 1).await;
        live::recreate_topic(url, "card-entries", 1).await;
        let window = SystemTime::now() - REVIEW_WINDOW;

        let tb = start_live(url, window).await;
        pay_out(&tb, 1).await;
        tb.shutdown().await.expect("shutdown");

        // Payout 1 is stamped before this moment, payout 2 after it.
        let review_from = SystemTime::now();
        let tb = start_live(url, window).await;
        pay_out(&tb, 2).await;
        tb.shutdown().await.expect("shutdown");

        let tb = start_live(url, review_from).await;
        pay_out(&tb, 3).await;
        assert_eq!(ids(&tb, "payouts")[0], 2);
        tb.shutdown().await.expect("shutdown");
    }

    async fn post(tb: &TestApp<Projections>, id: u64) {
        tb.broker::<KafkaBroker>()
            .message(&posted(id, 0))
            .to("ledger")
            .publish()
            .await
            .expect("publish the posting");
    }

    async fn spend(tb: &TestApp<Projections>, id: u64) {
        tb.broker::<KafkaBroker>()
            .message(&posted(id, 0))
            .to("card-entries")
            .publish()
            .await
            .expect("publish the card posting");
    }

    async fn pay_out(tb: &TestApp<Projections>, id: u64) {
        tb.broker::<KafkaBroker>()
            .message(&PaidOut {
                id,
                amount_cents: 500,
            })
            .publish()
            .await
            .expect("publish the payout");
    }
}
