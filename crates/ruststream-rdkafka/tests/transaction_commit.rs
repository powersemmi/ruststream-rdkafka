//! What a transactional publisher does when a commit or an abort is not answered in time, or is
//! refused, against librdkafka's mock cluster: the cluster delays its answers or answers a
//! request with an error, as a real one does when its coordinator stalls or rejects a call.

// A test holds its turn at the client's log to its end, past the last line it reads.
#![allow(clippy::significant_drop_tightening)]

use ruststream::FromFramework;
use std::fmt::Debug;
use std::pin::{Pin, pin};
use std::time::{Duration, Instant};

use rdkafka::mocking::MockCluster;
use rdkafka::producer::DefaultProducerContext;
use rdkafka::types::{RDKafkaApiKey, RDKafkaRespErr};
use ruststream::{Broker, ConnectedBroker, OutgoingMessage, Publisher, TransactionalPublisher};
use ruststream_rdkafka::{
    ConnectedKafkaBroker, KafkaBroker, KafkaError, KafkaPublish, KafkaTransactionalPublisher,
};
use tokio::runtime::Builder;
use tokio::sync::{Mutex, MutexGuard, watch};
use tokio::time::{sleep, timeout};

use crate::live_eos_replies::{PRODUCER_GONE, client_lines};

type Cluster = MockCluster<'static, DefaultProducerContext>;

const TOPIC: &str = "transactions";

/// The client's lines about a call into its transactional API.
const COMMIT_CALLED: &str = "Transactional API called: commit_transaction";
const INIT_CALLED: &str = "Transactional API called: init_transactions";
/// The line of a flush, which wakes the broker threads (under `debug=queue`).
const FLUSHING: &str = "in state >= UP: flushing";

/// The tests that read what their own client logs take turns: a line does not name the client
/// that wrote it, and only these tests ask a client for its debug lines.
static TURN: Mutex<()> = Mutex::const_new(());

/// One test's turn at what its client says it does.
struct ClientLog {
    lines: watch::Receiver<Vec<String>>,
    /// The lines before this one are not looked at.
    from: usize,
    _turn: MutexGuard<'static, ()>,
}

impl ClientLog {
    async fn take_turn() -> Self {
        let turn = TURN.lock().await;
        let mut log = Self {
            lines: client_lines(),
            from: 0,
            _turn: turn,
        };
        log.forget();
        log
    }

    /// Looks only at what is said from now on. A client's lines come in order, so once its latest
    /// one is here none of its earlier ones can follow.
    fn forget(&mut self) {
        self.from = self.lines.borrow().len();
    }

    /// Waits for `count` lines that hold `mark`.
    async fn said(&mut self, mark: &str, count: usize) {
        let from = self.from;
        let said = self.lines.wait_for(|lines| {
            lines[from..]
                .iter()
                .filter(|line| line.contains(mark))
                .count()
                >= count
        });
        let came = timeout(Duration::from_secs(30), said).await.is_ok();
        assert!(came, "the client never said {count} times {mark:?}");
    }

    /// Runs `call` until the client has said `mark` `count` times, the call still not over.
    async fn during<Call>(&mut self, call: Pin<&mut Call>, mark: &str, count: usize)
    where
        Call: Future,
        Call::Output: Debug,
    {
        tokio::select! {
            biased;
            outcome = call => panic!("over before {count} times {mark:?}: {outcome:?}"),
            () = self.said(mark, count) => {}
        }
    }
}

/// A broker whose producers say what they do, under one of librdkafka's `debug` contexts.
// A test runs on one task, and the mock cluster is not `Sync`.
#[allow(clippy::future_not_send)]
async fn telling(cluster: &Cluster, context: &str) -> ConnectedKafkaBroker {
    KafkaBroker::new([cluster.bootstrap_servers()])
        .producer_config("debug", context)
        .connect()
        .await
        .expect("connect")
}

fn cluster() -> Cluster {
    let cluster = Cluster::new(1).expect("mock cluster");
    cluster.create_topic(TOPIC, 1, 1).expect("topic");
    cluster
}

/// The coordinator answers every request `after` it was sent.
fn stall(cluster: &Cluster, after: Duration) {
    cluster.broker_round_trip_time(1, after).expect("delay");
}

fn recover(cluster: &Cluster) {
    stall(cluster, Duration::ZERO);
}

/// A broker whose producer queue holds one record, which stays in it for `linger`.
// A test runs on one task, and the mock cluster is not `Sync`.
#[allow(clippy::future_not_send)]
async fn with_one_record_queue(cluster: &Cluster, linger: &str) -> ConnectedKafkaBroker {
    KafkaBroker::new([cluster.bootstrap_servers()])
        .producer_config("queue.buffering.max.messages", "1")
        .producer_config("linger.ms", linger)
        .connect()
        .await
        .expect("connect")
}

/// A publisher that waits `queue_timeout` for room in the producer queue.
async fn waiting_publisher(
    broker: &ConnectedKafkaBroker,
    id: &str,
    queue_timeout: Duration,
) -> KafkaTransactionalPublisher {
    broker
        .transactional_publisher(
            KafkaPublish::default()
                .queue_timeout(queue_timeout)
                .transactional_id(id)
                .transaction_timeout(Duration::from_secs(10)),
        )
        .await
        .expect("transactional publisher")
}

fn record(payload: &[u8]) -> OutgoingMessage<'_> {
    OutgoingMessage::new(TOPIC, payload)
}

async fn connected(bootstrap: String) -> ConnectedKafkaBroker {
    KafkaBroker::new([bootstrap])
        .connect()
        .await
        .expect("connect")
}

/// A publisher whose transactions live `transaction_time`, which is also how long each call about
/// one may block.
async fn publisher(
    broker: &ConnectedKafkaBroker,
    id: &str,
    transaction_time: Duration,
) -> KafkaTransactionalPublisher {
    broker
        .transactional_publisher(
            KafkaPublish::default()
                .transactional_id(id)
                .transaction_timeout(transaction_time),
        )
        .await
        .expect("transactional publisher")
}

async fn publish(publisher: &KafkaTransactionalPublisher) -> Result<(), KafkaError> {
    publisher
        .send(
            OutgoingMessage::new(TOPIC, b"record".as_slice()),
            None,
            FromFramework::__VALUE,
        )
        .await
        .map_err(ruststream::PublishMessageError::into_error)
}

async fn begin_and_publish(publisher: &KafkaTransactionalPublisher) {
    publisher.begin_transaction().await.expect("begin");
    publish(publisher).await.expect("publish");
}

/// The next transaction of a publisher that settled the last one.
async fn runs_another_transaction(publisher: &KafkaTransactionalPublisher) {
    begin_and_publish(publisher).await;
    publisher.commit().await.expect("commit of the next one");
}

/// A commit whose answer takes longer than one call still succeeds.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_commit_answered_late_is_committed() {
    let cluster = cluster();
    let broker = connected(cluster.bootstrap_servers()).await;
    let publisher = publisher(&broker, "late", Duration::from_secs(20)).await;
    begin_and_publish(&publisher).await;

    stall(&cluster, Duration::from_secs(4));
    publisher.commit().await.expect("answered in the end");
    recover(&cluster);

    runs_another_transaction(&publisher).await;
}

/// A commit not answered within the transaction's time reports that the outcome is unknown, and
/// the next begin settles it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_commit_outlasting_the_transaction_is_unknown_until_the_next_begin() {
    let cluster = cluster();
    let broker = connected(cluster.bootstrap_servers()).await;
    let publisher = publisher(&broker, "unknown", Duration::from_secs(3)).await;
    begin_and_publish(&publisher).await;

    stall(&cluster, Duration::from_secs(5));
    let outcome = publisher.commit().await;
    assert!(
        matches!(outcome, Err(KafkaError::TransactionOutcomeUnknown { .. })),
        "{outcome:?}"
    );
    let refused = publish(&publisher).await;
    assert!(
        matches!(refused, Err(KafkaError::TransactionOutcomeUnknown { .. })),
        "{refused:?}"
    );
    recover(&cluster);

    runs_another_transaction(&publisher).await;
}

/// Asking to abort a commit that was sent and went through says so.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_abort_after_an_unknown_commit_that_went_through_says_so() {
    let cluster = cluster();
    let broker = connected(cluster.bootstrap_servers()).await;
    let publisher = publisher(&broker, "settled", Duration::from_secs(3)).await;
    begin_and_publish(&publisher).await;

    stall(&cluster, Duration::from_secs(5));
    publisher.commit().await.expect_err("not answered in time");
    recover(&cluster);
    let aborted = publisher
        .abort()
        .await
        .expect_err("there is nothing to abort");
    assert!(aborted.to_string().contains("went through"), "{aborted}");

    runs_another_transaction(&publisher).await;
}

/// A publisher that dies on a sent commit cannot say it was undone: the cluster may have applied
/// it before it fenced the producer. Neither the abort that settles the commit nor one that waited
/// for that says so.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_abort_after_a_commit_the_publisher_died_on_does_not_succeed() {
    let cluster = cluster();
    let broker = connected(cluster.bootstrap_servers()).await;
    let publisher = publisher(&broker, "in-doubt", Duration::from_secs(3)).await;
    begin_and_publish(&publisher).await;

    // The coordinator fences the producer, and says so after the commit gave up. It says so every
    // time: the client may send the commit again when the first answer is late.
    cluster.request_errors(
        RDKafkaApiKey::EndTxn,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_PRODUCER_FENCED; 20],
    );
    stall(&cluster, Duration::from_secs(5));
    let outcome = publisher.commit().await;
    assert!(
        matches!(outcome, Err(KafkaError::TransactionOutcomeUnknown { .. })),
        "{outcome:?}"
    );
    let clone = publisher.clone();
    // The answer is held until both aborts are asked for: one asked for after the other has
    // settled the commit finds no transaction.
    let mut first = pin!(publisher.abort());
    let mut second = pin!(clone.abort());
    assert!(timeout(Duration::ZERO, first.as_mut()).await.is_err());
    assert!(timeout(Duration::ZERO, second.as_mut()).await.is_err());
    recover(&cluster);
    let aborts = tokio::join!(first, second);
    cluster.clear_request_errors(RDKafkaApiKey::EndTxn);

    for aborted in <[_; 2]>::from(aborts) {
        let refused = aborted.expect_err("the commit may have gone through");
        assert!(refused.to_string().contains("may have gone"), "{refused}");
    }
    runs_another_transaction(&publisher).await;
}

/// A commit whose future is dropped finishes anyway, and the next begin waits for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dropped_commit_leaves_the_publisher_usable() {
    let cluster = cluster();
    let broker = connected(cluster.bootstrap_servers()).await;
    let publisher = publisher(&broker, "dropped", Duration::from_secs(10)).await;
    begin_and_publish(&publisher).await;

    stall(&cluster, Duration::from_secs(3));
    timeout(Duration::from_millis(300), publisher.commit())
        .await
        .expect_err("the answer takes longer than the caller waits");
    recover(&cluster);

    runs_another_transaction(&publisher).await;
}

/// An abort that is not answered in time is resumed by the next begin.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unanswered_abort_is_resumed() {
    let cluster = cluster();
    let broker = connected(cluster.bootstrap_servers()).await;
    let publisher = publisher(&broker, "abort", Duration::from_secs(2)).await;
    begin_and_publish(&publisher).await;

    stall(&cluster, Duration::from_secs(3));
    publisher.abort().await.expect_err("not answered in time");
    recover(&cluster);

    runs_another_transaction(&publisher).await;
}

/// A commit the client says must be aborted is aborted at once, so the next transaction opens.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_commit_that_requires_an_abort_closes_the_transaction() {
    let cluster = cluster();
    let broker = connected(cluster.bootstrap_servers()).await;
    let publisher = publisher(&broker, "abortable", Duration::from_secs(10)).await;
    publisher.begin_transaction().await.expect("begin");
    cluster.request_errors(
        RDKafkaApiKey::Produce,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_INVALID_RECORD],
    );
    publish(&publisher)
        .await
        .expect_err("the record is refused");

    publisher.commit().await.expect_err("nothing to commit");

    publisher
        .begin_transaction()
        .await
        .expect("the failed transaction is closed");
}

/// Records that have not left nine tenths of the transaction's time after its begin are aborted
/// there, while the coordinator still holds the transaction.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_flush_outlasting_the_work_time_is_aborted_before_the_transaction_ends() {
    let cluster = cluster();
    let broker = connected(cluster.bootstrap_servers()).await;
    let publisher = publisher(&broker, "flush-cut", Duration::from_secs(10)).await;
    let began = Instant::now();
    publisher.begin_transaction().await.expect("begin");
    cluster.request_errors(
        RDKafkaApiKey::Produce,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_REQUEST_TIMED_OUT; 200],
    );
    // A good part of the work time is spent: a wait counted from the commit would end at 13 s.
    sleep(Duration::from_secs(4)).await;
    let mut queued = pin!(publish(&publisher));
    timeout(Duration::from_millis(100), queued.as_mut())
        .await
        .expect_err("the record stays queued");

    publisher.commit().await.expect_err("the flush ran out");
    let took = began.elapsed();

    assert!(
        (Duration::from_secs(9)..Duration::from_secs(11)).contains(&took),
        "took {took:?}"
    );
    // The record had time of its own left, so only the abort can have ended it.
    let purged = timeout(Duration::from_secs(30), queued)
        .await
        .expect("answered")
        .expect_err("aborted");
    assert!(purged.to_string().contains("Purge"), "{purged}");
    publisher
        .begin_transaction()
        .await
        .expect("the failed transaction is closed");
}

/// A commit the client cannot recover from closes the transaction, and every later begin reports
/// why.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fatal_commit_leaves_the_publisher_dead_until_a_replacement_works() {
    let cluster = cluster();
    let broker = connected(cluster.bootstrap_servers()).await;
    let publisher = publisher(&broker, "fatal", Duration::from_secs(10)).await;
    begin_and_publish(&publisher).await;
    cluster.request_errors(
        RDKafkaApiKey::EndTxn,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_TRANSACTIONAL_ID_AUTHORIZATION_FAILED],
    );

    publisher.commit().await.expect_err("refused for good");
    refuse_replacements(&cluster, 2);

    let again = publisher.commit().await;
    assert!(
        matches!(again, Err(KafkaError::NoTransaction { .. })),
        "{again:?}"
    );
    for _ in 0..2 {
        let begun = publisher.begin_transaction().await.expect_err("dead");
        assert!(begun.to_string().contains("authorization"), "{begun}");
    }
    let refused = publish(&publisher).await;
    assert!(
        matches!(refused, Err(KafkaError::NoTransaction { .. })),
        "{refused:?}"
    );
    publisher.begin_transaction().await.expect("replaced");
    publisher.commit().await.expect("commit");
}

/// Makes the cluster refuse the next `count` producers that replace a dead one.
fn refuse_replacements(cluster: &Cluster, count: usize) {
    cluster.request_errors(
        RDKafkaApiKey::InitProducerId,
        &vec![RDKafkaRespErr::RD_KAFKA_RESP_ERR_TRANSACTIONAL_ID_AUTHORIZATION_FAILED; count],
    );
}

/// A publisher whose commit was refused for good, and which no replacement follows.
// The test awaits it on its own task, and the mock cluster's handle is not `Sync`.
#[allow(clippy::future_not_send)]
async fn dead(broker: &ConnectedKafkaBroker, cluster: &Cluster) -> KafkaTransactionalPublisher {
    let publisher = publisher(broker, "dead", Duration::from_secs(10)).await;
    begin_and_publish(&publisher).await;
    cluster.request_errors(
        RDKafkaApiKey::EndTxn,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_TRANSACTIONAL_ID_AUTHORIZATION_FAILED],
    );
    publisher.commit().await.expect_err("refused for good");
    refuse_replacements(cluster, 8);
    publisher
}

/// A dead publisher answers `begin_transaction` after a pause, so that a handler that retries does
/// not spin. The pause holds nothing a publish needs.
// Its runtime is built here for the thread name, which tells its dropped producer from those of
// the tests beside it.
#[test]
fn a_dead_publisher_answers_a_begin_after_a_pause() {
    const THREADS: &str = "a-dead-publisher";
    let runtime = Builder::new_multi_thread()
        .worker_threads(2)
        .thread_name(THREADS)
        .enable_all()
        .build()
        .expect("runtime");
    runtime.block_on(async {
        let mut log = ClientLog::take_turn().await;
        let cluster = cluster();
        let broker = connected(cluster.bootstrap_servers()).await;
        let publisher = dead(&broker, &cluster).await;
        log.forget();

        let mut begin = pin!(publisher.begin_transaction());
        // A refused replacement is dropped ahead of the pause. Its own lines can be lost with it.
        let refused = format!("{PRODUCER_GONE} {THREADS}");
        log.during(begin.as_mut(), &refused, 1).await;
        timeout(Duration::from_millis(300), &mut begin)
            .await
            .expect_err("the answer is held back");
        timeout(Duration::from_millis(100), publish(&publisher))
            .await
            .expect("a publish does not wait for the pause")
            .expect_err("dead");
        // No time limit: what is left of the pause takes as long as the machine lets it.
        begin.await.expect_err("dead");
    });
}

/// Shutdown ends a commit that is still waiting for its records to leave: nothing was sent, so
/// there is nothing to wait for.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_ends_a_commit_that_is_flushing() {
    let mut log = ClientLog::take_turn().await;
    let cluster = cluster();
    let broker = telling(&cluster, "queue").await;
    let publisher = publisher(&broker, "flushing", Duration::from_secs(20)).await;
    publisher.begin_transaction().await.expect("begin");

    stall(&cluster, Duration::from_secs(30));
    timeout(Duration::from_millis(100), publish(&publisher))
        .await
        .expect_err("the record stays queued");
    let mut commit = pin!(publisher.commit());
    log.during(commit.as_mut(), FLUSHING, 1).await;
    let outcome = shut_down_during_commit(broker, commit).await;
    assert!(
        matches!(outcome, Err(KafkaError::Closed { .. })),
        "{outcome:?}"
    );
    recover(&cluster);
}

/// Shutdown ends a commit that is being resumed call after call.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_ends_a_commit_that_is_being_resumed() {
    let mut log = ClientLog::take_turn().await;
    let cluster = cluster();
    let broker = telling(&cluster, "eos").await;
    let publisher = publisher(&broker, "resumed", Duration::from_secs(10)).await;
    begin_and_publish(&publisher).await;

    stall(&cluster, Duration::from_secs(30));
    let mut commit = pin!(publisher.commit());
    log.during(commit.as_mut(), COMMIT_CALLED, 2).await;
    let outcome = shut_down_during_commit(broker, commit).await;
    assert!(
        matches!(outcome, Err(KafkaError::TransactionOutcomeUnknown { .. })),
        "{outcome:?}"
    );
    recover(&cluster);
}

/// A replacement answered later than one call waits goes on in the next call.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_replacement_answered_late_goes_through() {
    let cluster = cluster();
    let broker = connected(cluster.bootstrap_servers()).await;
    let publisher = publisher(&broker, "slow-replacement", Duration::from_secs(20)).await;
    begin_and_publish(&publisher).await;
    cluster.request_errors(
        RDKafkaApiKey::EndTxn,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_TRANSACTIONAL_ID_AUTHORIZATION_FAILED],
    );
    publisher.commit().await.expect_err("refused for good");

    stall(&cluster, Duration::from_millis(1500));
    publisher.begin_transaction().await.expect("replaced");
    recover(&cluster);
    publisher.commit().await.expect("commit");
}

/// Shutdown ends a replacement the cluster does not answer.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_ends_a_replacement() {
    let mut log = ClientLog::take_turn().await;
    let cluster = cluster();
    let broker = telling(&cluster, "eos").await;
    let publisher = publisher(&broker, "replacing", Duration::from_secs(10)).await;
    begin_and_publish(&publisher).await;
    cluster.request_errors(
        RDKafkaApiKey::EndTxn,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_TRANSACTIONAL_ID_AUTHORIZATION_FAILED],
    );
    publisher.commit().await.expect_err("refused for good");
    log.said(COMMIT_CALLED, 1).await;
    log.forget();

    stall(&cluster, Duration::from_secs(30));
    let mut begin = pin!(publisher.begin_transaction());
    log.during(begin.as_mut(), INIT_CALLED, 1).await;
    broker.shutdown().await.expect("shutdown");
    let outcome = timeout(Duration::from_secs(2), begin)
        .await
        .expect("the replacement ends with the shutdown");
    assert!(
        matches!(outcome, Err(KafkaError::Closed { .. })),
        "{outcome:?}"
    );
    recover(&cluster);
}

/// Shuts the broker down with `commit` under way, and returns what it answered, which has to
/// happen soon after the shutdown.
async fn shut_down_during_commit(
    broker: ConnectedKafkaBroker,
    commit: Pin<&mut impl Future<Output = Result<(), KafkaError>>>,
) -> Result<(), KafkaError> {
    broker.shutdown().await.expect("shutdown");
    timeout(Duration::from_secs(2), commit)
        .await
        .expect("the commit ends with the shutdown")
}

/// A record that finds the producer queue full is queued once there is room.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_full_queue_is_waited_for() {
    let cluster = cluster();
    let broker = with_one_record_queue(&cluster, "300").await;
    let publisher = waiting_publisher(&broker, "waited", Duration::from_secs(10)).await;
    publisher.begin_transaction().await.expect("begin");

    let mut first = pin!(publisher.send(record(b"first"), None, FromFramework::__VALUE));
    assert!(timeout(Duration::ZERO, first.as_mut()).await.is_err());
    publisher
        .send(record(b"second"), None, FromFramework::__VALUE)
        .await
        .expect("queued after the first one left");

    first.await.expect("delivered");
    publisher.commit().await.expect("commit");
}

/// A queue that stays full for the whole `queue_timeout` hands the record back.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_queue_full_past_the_queue_timeout_refuses_the_record() {
    let cluster = cluster();
    let broker = with_one_record_queue(&cluster, "5000").await;
    let publisher = waiting_publisher(&broker, "full", Duration::from_millis(300)).await;
    publisher.begin_transaction().await.expect("begin");

    let mut first = pin!(publisher.send(record(b"first"), None, FromFramework::__VALUE));
    assert!(timeout(Duration::ZERO, first.as_mut()).await.is_err());
    let asked = Instant::now();
    let refused = publisher
        .send(record(b"second"), None, FromFramework::__VALUE)
        .await
        .expect_err("no room");
    assert!(
        asked.elapsed() >= Duration::from_millis(300),
        "{:?}",
        asked.elapsed()
    );
    let (error, returned) = refused.into_parts();
    assert!(error.to_string().contains("QueueFull"), "{error}");
    assert_eq!(returned.expect("handed back").payload(), b"second");
}

/// A record still waiting for room when its transaction ends goes into no other one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_record_waiting_for_room_does_not_join_the_next_transaction() {
    let cluster = cluster();
    let broker = with_one_record_queue(&cluster, "5000").await;
    let publisher = waiting_publisher(&broker, "ended", Duration::from_secs(10)).await;
    publisher.begin_transaction().await.expect("begin");
    let mut first = pin!(publisher.send(record(b"first"), None, FromFramework::__VALUE));
    assert!(timeout(Duration::ZERO, first.as_mut()).await.is_err());
    let mut waiting = pin!(publisher.send(record(b"waiting"), None, FromFramework::__VALUE));
    assert!(timeout(Duration::ZERO, waiting.as_mut()).await.is_err());

    publisher.abort().await.expect("abort");
    publisher.begin_transaction().await.expect("begin the next");
    first.await.expect_err("aborted with its transaction");
    let refused = timeout(Duration::from_secs(15), waiting)
        .await
        .expect("answered")
        .expect_err("its transaction is over");
    let (error, returned) = refused.into_parts();
    assert!(
        matches!(error, KafkaError::NoTransaction { .. }),
        "{error:?}"
    );
    assert_eq!(returned.expect("handed back").payload(), b"waiting");
    publisher.abort().await.expect("abort the next");
}
