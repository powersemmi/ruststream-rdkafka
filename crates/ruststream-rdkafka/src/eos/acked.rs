//! The letter of a record given up at its acknowledgement, which the broker sends itself.

#[cfg(feature = "testing")]
use std::future::ready;
use std::time::Duration;

use rdkafka::producer::FutureProducer;
use ruststream::runtime::RETRY_COUNT_HEADER;
use ruststream::{AckError, IncomingMessage as _, OutgoingMessage, Str};
use tracing::warn;

use super::letter::{self, Passage};
use crate::broker::ConnState;
use crate::error::KafkaError;
#[cfg(feature = "testing")]
use crate::in_process::Cluster;
use crate::message::KafkaMessage;
#[cfg(feature = "testing")]
use crate::publisher::produce_in_process;
use crate::publisher::{answered, queue_letter, send_letter};
use crate::tracker::Spent;

/// Sends the dead letter of a record given up at its acknowledgement: the copy the runtime
/// publishes of a rejected delivery, its payload and headers with the retry count one higher,
/// handed to the pipeline's plain producer as that copy is. The runtime saw an `ack()`, so it
/// publishes none and runs no `.error`: a letter that does not leave is logged by [`Spent`]
/// until [`letter::send`] takes it, and by that from there on.
///
/// # Cancel safety
///
/// Not cancel safe: dropping the future gives the letter up.
pub(crate) async fn send_acked(delivery: KafkaMessage, spent: Box<Spent>) -> Result<(), AckError> {
    let tracker = delivery.tracker();
    let dead_letter = tracker.dead_letter();
    let publisher = tracker
        .pipeline
        .get()
        .and_then(|link| link.get())
        .map(|pipeline| pipeline.publisher.clone());
    let (Some(name), Some(publisher)) = (dead_letter, publisher) else {
        return Ok(());
    };
    if tracker.first_acked_letter() {
        warn!(
            target: "ruststream_rdkafka",
            topic = %delivery.topic(),
            dead_letter = %name,
            "a record whose acknowledged publish failed at its last attempt is sent to the \
             dead letter by the broker, past the transforms and publish layers of \
             .out_retry(..)",
        );
    }
    let mut headers = delivery.headers().clone();
    let attempts = delivery.retry_count() + 1;
    headers.insert(Str::from_static(RETRY_COUNT_HEADER), attempts.to_string());
    let copy = OutgoingMessage::new(name, delivery.payload()).with_headers(headers);
    deliver(publisher.state(), publisher.queue_timeout(), copy, spent).await;
    Ok(())
}

/// Sends `copy`, the letter of the record `spent`, as the plain publish of the runtime's copy
/// does, and disarms `spent` only where the letter has left or its loss is someone else's to say.
///
/// Nothing is awaited before [`letter::send`] takes a dead letter over, so no drop of this future
/// falls between the two reports.
///
/// # Cancel safety
///
/// Not cancel safe: dropping the future gives the letter up.
async fn deliver(
    state: &ConnState,
    queue_timeout: Option<Duration>,
    copy: OutgoingMessage<'_>,
    spent: Box<Spent>,
) {
    if let Err(error) = state.ensure_open(copy.name()) {
        return spent.unsent(&error);
    }
    // Opened ahead of the claim, as a publish does.
    let client = match Client::of(state) {
        Ok(client) => client,
        Err(error) => return spent.unsent(&error),
    };
    match letter::passage(state, copy.name(), copy.headers()) {
        Passage::Send(Some(letter)) => {
            spent.said();
            // Its refusal is logged by the sending itself.
            match client {
                Client::Kafka(producer) => {
                    let _said =
                        send_letter(state, letter, producer, queue_timeout, copy, None).await;
                }
                #[cfg(feature = "testing")]
                Client::InProcess(cluster) => {
                    let once = || {
                        let answer = produce_in_process(cluster, &copy, None, None);
                        ready(Ok(ready(answer)))
                    };
                    let (closed, followed) = (state.closed(), state.followed());
                    let _said = letter::send(&letter, copy.name(), closed, followed, once).await;
                }
            }
        }
        // The tracker holds no rejection of the record, so this is an ordinary record, and its
        // refusal is said here or nowhere.
        Passage::Send(None) => {
            let written = match client {
                // Written as a letter's try is, so an ordinary publish keeps its path to itself.
                Client::Kafka(producer) => {
                    match queue_letter(producer, queue_timeout, &copy, None).await {
                        Ok(delivery) => answered(delivery).await,
                        Err(error) => Err(error),
                    }
                }
                #[cfg(feature = "testing")]
                Client::InProcess(cluster) => produce_in_process(cluster, &copy, None, None),
            };
            match written {
                Ok(()) => spent.said(),
                Err(error) => spent.unsent(&error),
            }
        }
        // The passage has said why, or the record's letter has left already.
        Passage::Answered => spent.said(),
        Passage::Refused(error) => spent.unsent(&error),
    }
}

/// What a letter is written through.
enum Client<'a> {
    Kafka(&'a FutureProducer),
    #[cfg(feature = "testing")]
    InProcess(&'a Cluster),
}

impl<'a> Client<'a> {
    fn of(state: &'a ConnState) -> Result<Self, KafkaError> {
        #[cfg(feature = "testing")]
        if let Some(cluster) = state.in_process() {
            return Ok(Self::InProcess(cluster));
        }
        state.producer().map(Self::Kafka)
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU32;
    use std::sync::Arc;

    use rdkafka::mocking::MockCluster;
    use ruststream::{Broker as _, Str};

    use super::super::capture::{Log, capture};
    use super::super::letter::Turns;
    use super::*;
    use crate::KafkaBroker;
    use crate::tracker::{CommitTracker, Refused};

    /// The record at `in[2]` offset 7, given up at its acknowledgement under the dead letter
    /// `dead`.
    // Boxed as the tracker hands it to the letter.
    #[allow(clippy::unnecessary_box_returns)]
    fn spent() -> Box<Spent> {
        let tracker = CommitTracker::default();
        tracker.declare_dead_letter("dead", &Turns::default());
        tracker.declare_cap(NonZeroU32::new(1));
        let slot = tracker.delivered(&Str::from_static("in"), 2, 7);
        tracker.note_refused(0, 0, 7, 7, Refused::Own);
        tracker
            .settle_published(slot, 7, || 1)
            .expect("the record is given up")
    }

    /// One error, which names the record, its dead letter and that the letter was not sent.
    fn assert_reported_unsent(log: &Log) {
        let errors = log.of("ERROR");
        assert_eq!(errors.len(), 1, "{errors:?}");
        for part in [
            "was NOT sent to the dead letter dead",
            "topic=in",
            "partition=2",
            "offset=7",
        ] {
            assert!(errors[0].contains(part), "no {part:?} in {errors:?}");
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_letter_the_producer_cannot_be_opened_for_is_reported_once() {
        let cluster = MockCluster::new(1).expect("a mock cluster");
        let broker = KafkaBroker::new([cluster.bootstrap_servers()])
            .connect()
            .await
            .expect("connect");
        let state = broker.refusing_a_producer();
        assert!(state.producer().is_err(), "the producer does not open");
        let (log, _guard) = capture();
        deliver(
            &state,
            None,
            OutgoingMessage::new("dead", b"letter"),
            spent(),
        )
        .await;
        assert_reported_unsent(&log);
    }

    /// The letter goes through the client itself, to a mock cluster.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_letter_the_client_writes_reports_no_loss_and_a_refused_one_reports_it_once() {
        let cluster = MockCluster::new(1).expect("a mock cluster");
        let broker = KafkaBroker::new([cluster.bootstrap_servers()])
            .connect()
            .await
            .expect("connect");
        let (log, _guard) = capture();
        let copy = OutgoingMessage::new("dead", b"letter");
        deliver(broker.state(), None, copy, spent()).await;
        assert_eq!(log.of("ERROR"), Vec::<String>::new());
        let letter = vec![0; 2_000_000];
        let copy = OutgoingMessage::new("dead", letter.as_slice());
        deliver(broker.state(), None, copy, spent()).await;
        assert_reported_unsent(&log);
    }

    #[cfg(feature = "testing")]
    mod in_process {
        use ruststream::FromFramework;
        use std::future::poll_fn;
        use std::pin::pin;

        use futures::{FutureExt as _, Stream as _};
        use ruststream::testing::InProcess as _;
        use ruststream::{
            ConnectedBroker as _, PublishPolicy as _, Publisher as _, Settle as _, Subscriber as _,
            SubscriptionSource as _,
        };

        use super::*;
        use crate::broker::ConnectedKafkaBroker;
        use crate::{Commit, KafkaPublish, KafkaTopic, StartOffset};

        async fn broker() -> ConnectedKafkaBroker {
            KafkaBroker::new(["localhost:9092"])
                .connect_in_process()
                .await
                .expect("connect in process")
        }

        /// A delivery whose acknowledgement gives its record up, the dead letter `dead`
        /// declared and no pipeline paired.
        async fn at_its_last_attempt(broker: &ConnectedKafkaBroker) -> KafkaMessage {
            KafkaPublish::default()
                .pair(broker)
                .await
                .expect("pair a publisher")
                .send(
                    OutgoingMessage::new("in", b"input"),
                    None,
                    FromFramework::__VALUE,
                )
                .await
                .expect("publish the input");
            let mut subscriber = KafkaTopic::new("in")
                .group("acked")
                .start(StartOffset::Earliest)
                .commit(Commit::Transactional("acked".to_owned()))
                .subscribe(broker)
                .await
                .expect("subscribe");
            let delivery = {
                let mut stream = pin!(subscriber.stream());
                poll_fn(|cx| stream.as_mut().poll_next(cx))
                    .await
                    .expect("a delivery")
                    .expect("readable")
            };
            let tracker = delivery.tracker();
            tracker.declare_dead_letter("dead", &Turns::default());
            tracker.declare_cap(NonZeroU32::new(1));
            tracker.note_refused(0, 0, 0, 0, Refused::Own);
            delivery
        }

        fn assert_the_record_is_reported_unsent(log: &Log) {
            let errors = log.of("ERROR");
            assert_eq!(errors.len(), 1, "{errors:?}");
            for part in [
                "was NOT sent to the dead letter dead",
                "topic=in",
                "partition=0",
                "offset=0",
            ] {
                assert!(errors[0].contains(part), "no {part:?} in {errors:?}");
            }
        }

        #[tokio::test]
        async fn an_acknowledgement_dropped_before_its_first_poll_reports_the_loss_once() {
            let broker = broker().await;
            let delivery = at_its_last_attempt(&broker).await;
            let (log, _guard) = capture();
            drop(delivery.ack());
            assert_the_record_is_reported_unsent(&log);
        }

        #[tokio::test]
        async fn a_letter_with_no_pipeline_to_send_it_is_reported_once() {
            let broker = broker().await;
            let delivery = at_its_last_attempt(&broker).await;
            let (log, _guard) = capture();
            delivery.ack().await.expect("ack");
            assert_the_record_is_reported_unsent(&log);
        }

        #[tokio::test]
        async fn a_letter_of_a_closed_broker_is_reported_once() {
            let broker = broker().await;
            let state = Arc::clone(broker.state());
            broker.shutdown().await.expect("shutdown");
            let (log, _guard) = capture();
            deliver(
                &state,
                None,
                OutgoingMessage::new("dead", b"letter"),
                spent(),
            )
            .await;
            assert_reported_unsent(&log);
        }

        /// A letter the tracker no longer knows leaves as an ordinary record: its refusal is
        /// said here or nowhere.
        #[tokio::test]
        async fn a_refused_letter_no_tracker_holds_is_reported_once() {
            let broker = broker().await;
            let (log, _guard) = capture();
            let letter = vec![0; 2_000_000];
            let copy = OutgoingMessage::new("dead", letter.as_slice());
            deliver(broker.state(), None, copy, spent()).await;
            assert_reported_unsent(&log);
        }

        /// The delivery's record given up, and the copy the broker would send of it, under the
        /// source the delivery publishes under.
        fn given_up<'a>(
            delivery: &KafkaMessage,
            payload: &'a [u8],
        ) -> (OutgoingMessage<'a>, Box<Spent>) {
            let (slot, offset) = delivery.transactional_record().expect("transactional");
            let spent = delivery
                .tracker()
                .settle_published(slot, offset, || 1)
                .expect("the record is given up");
            let copy = OutgoingMessage::new("dead", payload);
            (copy.with_headers(delivery.headers().clone()), spent)
        }

        /// The claim of the letter says the loss itself, and the record is not reported twice.
        #[tokio::test]
        async fn a_letter_of_a_moved_partition_is_reported_once() {
            let broker = broker().await;
            let delivery = at_its_last_attempt(&broker).await;
            let (copy, spent) = given_up(&delivery, b"letter");
            delivery.tracker().reposition(&Str::from_static("in"), 0);
            let (log, _guard) = capture();
            deliver(broker.state(), None, copy, spent).await;
            let (warnings, errors) = (log.of("WARN"), log.of("ERROR"));
            assert_eq!(
                (warnings.len(), errors.len()),
                (1, 0),
                "{warnings:?} {errors:?}"
            );
            for part in [
                "was not sent: a seek or a revoke moved its partition",
                "topic=in",
                "partition=0",
                "offset=0",
                "dead_letter=dead",
            ] {
                assert!(warnings[0].contains(part), "no {part:?} in {warnings:?}");
            }
        }

        /// From the claim on, the sending of the letter reports it, and nothing else does.
        #[tokio::test(start_paused = true)]
        async fn a_letter_dropped_between_its_tries_is_reported_once() {
            let broker = broker().await;
            let delivery = at_its_last_attempt(&broker).await;
            let letter = vec![0; 2_000_000];
            let (copy, spent) = given_up(&delivery, &letter);
            let (log, _guard) = capture();
            assert!(
                deliver(broker.state(), None, copy, spent)
                    .now_or_never()
                    .is_none(),
                "the letter is between two tries"
            );
            let errors = log.of("ERROR");
            assert_eq!(errors.len(), 1, "{errors:?}");
            for part in ["a dead letter was given up", "offset=0", "tries=1"] {
                assert!(errors[0].contains(part), "no {part:?} in {errors:?}");
            }
        }

        #[tokio::test]
        async fn a_letter_that_left_reports_no_loss() {
            let broker = broker().await;
            let (log, _guard) = capture();
            let copy = OutgoingMessage::new("dead", b"letter");
            deliver(broker.state(), None, copy, spent()).await;
            assert_eq!(log.of("ERROR"), Vec::<String>::new());
        }
    }
}
