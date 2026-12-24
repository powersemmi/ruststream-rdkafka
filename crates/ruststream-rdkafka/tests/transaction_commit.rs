//! What a transactional publisher does when a commit or an abort is not answered in time, or is
//! refused, against librdkafka's mock cluster: the cluster delays its answers or answers a
//! request with an error, as a real one does when its coordinator stalls or rejects a call.

use std::pin::pin;
use std::time::{Duration, Instant};

use rdkafka::mocking::MockCluster;
use rdkafka::producer::DefaultProducerContext;
use rdkafka::types::{RDKafkaApiKey, RDKafkaRespErr};
use ruststream::{Broker, ConnectedBroker, OutgoingMessage, Publisher, TransactionalPublisher};
use ruststream_rdkafka::{
    ConnectedKafkaBroker, KafkaBroker, KafkaError, KafkaPublish, KafkaTransactionalPublisher,
};
use tokio::time::timeout;

type Cluster = MockCluster<'static, DefaultProducerContext>;

const TOPIC: &str = "transactions";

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
        .publish(OutgoingMessage::new(TOPIC, b"record".as_slice()), None)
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
    timeout(Duration::from_millis(100), publish(&publisher))
        .await
        .expect_err("the record stays queued");

    publisher.commit().await.expect_err("the flush ran out");
    let took = began.elapsed();

    assert!(
        (Duration::from_secs(9)..Duration::from_millis(9800)).contains(&took),
        "took {took:?}"
    );
    publisher
        .begin_transaction()
        .await
        .expect("the failed transaction is closed");
}

/// A commit the client cannot recover from closes the transaction, and every later begin reports
/// why.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fatal_commit_leaves_a_dead_publisher() {
    let cluster = cluster();
    let broker = connected(cluster.bootstrap_servers()).await;
    let publisher = publisher(&broker, "fatal", Duration::from_secs(10)).await;
    begin_and_publish(&publisher).await;
    cluster.request_errors(
        RDKafkaApiKey::EndTxn,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_TRANSACTIONAL_ID_AUTHORIZATION_FAILED],
    );

    publisher.commit().await.expect_err("refused for good");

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
}

/// A publisher whose commit was refused for good.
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
    publisher
}

/// A dead publisher answers `begin_transaction` after a pause, so that a handler that retries does
/// not spin. The pause holds nothing a publish needs.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dead_publisher_answers_a_begin_after_a_pause() {
    let cluster = cluster();
    let broker = connected(cluster.bootstrap_servers()).await;
    let publisher = dead(&broker, &cluster).await;

    let mut begin = pin!(publisher.begin_transaction());
    timeout(Duration::from_millis(700), &mut begin)
        .await
        .expect_err("the answer is held back");
    timeout(Duration::from_millis(100), publish(&publisher))
        .await
        .expect("a publish does not wait for the pause")
        .expect_err("dead");
    timeout(Duration::from_secs(1), begin)
        .await
        .expect("the pause ends")
        .expect_err("dead");
}

/// Closing the broker ends a dead publisher's pause.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_pause_of_a_dead_publisher_ends_with_the_broker() {
    let cluster = cluster();
    let broker = connected(cluster.bootstrap_servers()).await;
    let publisher = dead(&broker, &cluster).await;

    let mut begin = pin!(publisher.begin_transaction());
    timeout(Duration::from_millis(100), &mut begin)
        .await
        .expect_err("the answer is held back");
    broker.shutdown().await.expect("shutdown");
    timeout(Duration::from_millis(300), begin)
        .await
        .expect("the closed broker ends the pause")
        .expect_err("dead");
}

/// Shutdown ends a commit that is still waiting for its records to leave: nothing was sent, so
/// there is nothing to wait for.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_ends_a_commit_that_is_flushing() {
    let cluster = cluster();
    let broker = connected(cluster.bootstrap_servers()).await;
    let publisher = publisher(&broker, "flushing", Duration::from_secs(20)).await;
    publisher.begin_transaction().await.expect("begin");

    stall(&cluster, Duration::from_secs(30));
    timeout(Duration::from_millis(100), publish(&publisher))
        .await
        .expect_err("the record stays queued");
    let outcome = shut_down_during_commit(broker, &publisher, Duration::from_millis(500)).await;
    assert!(
        matches!(outcome, Err(KafkaError::Closed { .. })),
        "{outcome:?}"
    );
    recover(&cluster);
}

/// Shutdown ends a commit that is being resumed call after call.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_ends_a_commit_that_is_being_resumed() {
    let cluster = cluster();
    let broker = connected(cluster.bootstrap_servers()).await;
    let publisher = publisher(&broker, "resumed", Duration::from_secs(10)).await;
    begin_and_publish(&publisher).await;

    stall(&cluster, Duration::from_secs(30));
    let outcome = shut_down_during_commit(broker, &publisher, Duration::from_millis(2500)).await;
    assert!(
        matches!(outcome, Err(KafkaError::TransactionOutcomeUnknown { .. })),
        "{outcome:?}"
    );
    recover(&cluster);
}

/// Commits, shuts the broker down `after` the commit started, and returns what the commit
/// answered, which has to happen soon after the shutdown.
async fn shut_down_during_commit(
    broker: ConnectedKafkaBroker,
    publisher: &KafkaTransactionalPublisher,
    after: Duration,
) -> Result<(), KafkaError> {
    let mut commit = pin!(publisher.commit());
    timeout(after, &mut commit)
        .await
        .expect_err("the cluster does not answer");
    broker.shutdown().await.expect("shutdown");
    timeout(Duration::from_secs(2), commit)
        .await
        .expect("the commit ends with the shutdown")
}
