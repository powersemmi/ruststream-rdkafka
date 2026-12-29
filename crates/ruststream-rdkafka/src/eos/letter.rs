//! Whether a publish on behalf of a delivery to the dead-letter topic of its subscription
//! leaves.

use std::collections::HashMap;
use std::future::{Future, poll_fn};
use std::mem;
use std::pin::pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use futures::FutureExt;
use rdkafka::error::{KafkaError as ClientError, RDKafkaErrorCode};
use ruststream::runtime::RETRY_COUNT_HEADER;
use ruststream::{AckError, HeaderMap, IncomingMessage as _, OutgoingMessage, Str};
use tokio::runtime::Handle;
use tokio::task::AbortHandle;
use tokio::time::{Instant, timeout_at};
use tracing::{error, info, warn};

use super::{EOS_SOURCE_HEADER, decode_source};
use crate::broker::ConnState;
use crate::error::KafkaError;
use crate::message::KafkaMessage;
use crate::tracker::{Letter, Spent};

/// What becomes of a publish that carries a delivery's source.
pub(crate) enum Passage {
    /// The record goes out. A dead letter names what it is the letter of.
    Send(Option<Box<DeadLetter>>),
    /// Nothing is sent and the publish succeeds: the record's letter has gone out already, or
    /// its replay answers for it.
    Answered,
    /// Nothing is sent.
    Refused(KafkaError),
}

/// The record a dead letter on its way out answers for.
pub(crate) struct DeadLetter {
    topic: String,
    partition: i32,
    offset: i64,
    /// When the wait for this letter ends.
    deadline: Instant,
}

/// Decides the publish of `headers` to `name`. Only the dead letter of a delivery rejected here
/// is anything but an ordinary publish.
pub(crate) fn passage(state: &ConnState, name: &str, headers: &HeaderMap) -> Passage {
    let Some(source) = headers.get_str(EOS_SOURCE_HEADER).and_then(decode_source) else {
        return Passage::Send(None);
    };
    let Some(read) = source.read() else {
        return Passage::Send(None);
    };
    let Some(tracker) = state.eos_tracker(read.tracker()) else {
        return Passage::Send(None);
    };
    if !tracker.is_dead_letter(name) {
        return Passage::Send(None);
    }
    let (topic, partition, offset) = (source.topic(), source.partition(), source.offset());
    // Looked at before any wait of this publish: two commits could pass in one, and the
    // tracker would have forgotten the rejection.
    match tracker.claim_letter(read.slot(), offset) {
        Letter::NotOurs => Passage::Send(None),
        Letter::Send => Passage::Send(Some(Box::new(DeadLetter {
            topic: topic.to_owned(),
            partition,
            offset,
            deadline: tracker.letter_deadline(),
        }))),
        Letter::Duplicate => Passage::Answered,
        // An error here would have the runtime report a lost message and run the handler's
        // `.error`, which may store a record that then gets its result too.
        Letter::Superseded => {
            info!(
                target: "ruststream_rdkafka",
                topic,
                partition,
                offset,
                dead_letter = %name,
                "the record is read again after an aborted EOS window, so its dead letter was \
                 not sent",
            );
            Passage::Answered
        }
        // The delivery was acknowledged, so the runtime reports nothing: the loss is said here.
        Letter::AckedRepositioned => {
            warn!(
                target: "ruststream_rdkafka",
                topic = %topic,
                partition,
                offset,
                dead_letter = %name,
                "the dead letter of a record given up at its acknowledgement was not sent: a \
                 seek or a revoke moved its partition, and the record is left to the new read \
                 position, which after a seek ahead may pass it",
            );
            Passage::Answered
        }
        Letter::Repositioned => Passage::Refused(KafkaError::Publish(
            format!(
                "the dead letter of {topic}[{partition}] offset {offset} was not sent to \
                 {name:?}: a seek or a revoke moved its partition, and the record is left to the \
                 new read position, which after a seek ahead may pass it"
            )
            .into(),
        )),
    }
}

/// Whether `headers` are those of a delivery settled here, as the copy the runtime publishes of
/// one carries them. A publish of a delivery still at work answers no.
pub(crate) fn of_settled_delivery(state: &ConnState, headers: &HeaderMap) -> bool {
    let Some(source) = headers.get_str(EOS_SOURCE_HEADER).and_then(decode_source) else {
        return false;
    };
    let Some(read) = source.read() else {
        return false;
    };
    state
        .eos_tracker(read.tracker())
        .is_some_and(|tracker| tracker.is_settled(read.slot(), source.offset()))
}

/// Warns, once per subscription, of the dead letter of a rejected record that joins a
/// transaction open on a transactional publisher, and so does not come to [`passage`].
pub(crate) fn warn_bypass(state: &ConnState, name: &str, headers: &HeaderMap) {
    let Some(source) = headers.get_str(EOS_SOURCE_HEADER).and_then(decode_source) else {
        return;
    };
    let Some(read) = source.read() else {
        return;
    };
    let Some(tracker) = state.eos_tracker(read.tracker()) else {
        return;
    };
    if !tracker.is_dead_letter(name) || !tracker.first_bypass(read.slot(), source.offset()) {
        return;
    }
    warn!(
        target: "ruststream_rdkafka",
        topic = %source.topic(),
        dead_letter = %name,
        "the dead letter of an exactly-once subscription joins the open transaction of the \
         publisher bound with .out_retry(..), so it is not held to one per record nor tried \
         again; bind .out_retry(KafkaPublish::default()), or leave the slot unbound",
    );
}

/// The pauses before the second and the third try of a refused letter. Short: the letter only has
/// to leave its batch, or the cluster a moment of trouble.
const PAUSES: [Duration; 2] = [Duration::from_millis(100), Duration::from_millis(500)];

/// Whether no further try can change what the cluster said: it refused the record itself, or its
/// topic. Too large is not one of these, since a whole batch gets it, small records included.
fn lasting(error: &KafkaError) -> bool {
    use RDKafkaErrorCode as Code;
    let KafkaError::Publish(source) = error else {
        return false;
    };
    matches!(
        source
            .downcast_ref::<ClientError>()
            .and_then(ClientError::rdkafka_error_code),
        Some(
            Code::InvalidRecord
                | Code::InvalidTimestamp
                | Code::PolicyViolation
                | Code::InvalidTopic
                | Code::UnknownPartition
                | Code::UnknownTopicOrPartition
                | Code::UnknownTopic
                | Code::TopicAuthorizationFailed
        )
    )
}

/// A letter still on its way. Dropped before it is settled, it reports its record lost, so a try
/// or a pause cut short is reported like a refusal.
struct OnItsWay<'a> {
    letter: &'a DeadLetter,
    name: &'a str,
    tries: usize,
    /// What the last answered try said.
    refusal: Option<KafkaError>,
    /// A try is made and not answered.
    unanswered: bool,
    /// The letter left, or its loss is reported.
    settled: bool,
}

impl OnItsWay<'_> {
    fn give_up(&mut self) {
        self.settled = true;
        let fate = if self.unanswered {
            "a dead letter was given up, and its record is lost unless the unanswered try \
             delivers it"
        } else {
            "a dead letter was given up, and its record is lost"
        };
        error!(
            target: "ruststream_rdkafka",
            topic = %self.letter.topic,
            partition = self.letter.partition,
            offset = self.letter.offset,
            dead_letter = %self.name,
            error = self.refusal.as_ref().map(display),
            tries = self.tries,
            "{fate}",
        );
    }
}

impl Drop for OnItsWay<'_> {
    fn drop(&mut self) {
        if !self.settled {
            self.give_up();
        }
    }
}

/// The wait for the cluster's answer to a try its worker no longer waits for.
type Unanswered = Box<dyn Future<Output = Result<(), KafkaError>> + Send + Unpin>;

/// A letter whose worker went on while the client still had it.
struct Late {
    topic: String,
    partition: i32,
    offset: i64,
    name: String,
    answer: Unanswered,
}

impl Late {
    fn ended(&self, outcome: Result<(), KafkaError>) {
        match outcome {
            Ok(()) => info!(
                target: "ruststream_rdkafka",
                topic = %self.topic,
                partition = self.partition,
                offset = self.offset,
                dead_letter = %self.name,
                "a dead letter its worker stopped waiting for has arrived",
            ),
            Err(error) => error!(
                target: "ruststream_rdkafka",
                topic = %self.topic,
                partition = self.partition,
                offset = self.offset,
                dead_letter = %self.name,
                error = %error,
                "a dead letter its worker stopped waiting for was not delivered, and its \
                 record is lost",
            ),
        }
    }

    /// Reports the letter as the service stops: by its answer where one has come.
    fn cut(mut self) {
        if let Some(outcome) = (&mut self.answer).now_or_never() {
            self.ended(outcome);
            return;
        }
        error!(
            target: "ruststream_rdkafka",
            topic = %self.topic,
            partition = self.partition,
            offset = self.offset,
            dead_letter = %self.name,
            "the service stopped before the cluster took a dead letter, and its record is lost \
             unless the request already made still delivers it",
        );
    }
}

/// The letters their workers stopped waiting for, each watched by a task of its own until the
/// cluster answers or the broker shuts down, and reported once by whichever comes first.
///
/// An entry is two names, a boxed wait and a task, and lasts no longer than its record stays in
/// the producer's queue, which `queue.buffering.max.messages` bounds.
pub(crate) struct Followed {
    runtime: Handle,
    letters: Arc<Mutex<Letters>>,
}

#[derive(Default)]
struct Letters {
    stopped: bool,
    last: u64,
    left: HashMap<u64, (Late, AbortHandle)>,
}

impl Followed {
    pub(crate) fn new(runtime: Handle) -> Self {
        Self {
            runtime,
            letters: Arc::default(),
        }
    }

    fn follow(&self, letter: &DeadLetter, name: &str, answer: Unanswered) {
        let late = Late {
            topic: letter.topic.clone(),
            partition: letter.partition,
            offset: letter.offset,
            name: name.to_owned(),
            answer,
        };
        let mut letters = self
            .letters
            .lock()
            .expect("followed letters mutex poisoned");
        if letters.stopped {
            drop(letters);
            late.cut();
            return;
        }
        letters.last += 1;
        let id = letters.last;
        let shared = Arc::clone(&self.letters);
        // Spawned under the lock, so the task finds its entry.
        let task = self
            .runtime
            .spawn(poll_fn(move |cx| watch(&shared, id, cx)))
            .abort_handle();
        letters.left.insert(id, (late, task));
    }

    /// Reports every letter still unanswered. A letter left to it from here on is reported at
    /// once.
    pub(crate) fn stop(&self) {
        let left = {
            let mut letters = self
                .letters
                .lock()
                .expect("followed letters mutex poisoned");
            letters.stopped = true;
            mem::take(&mut letters.left)
        };
        for (late, task) in left.into_values() {
            task.abort();
            late.cut();
        }
    }
}

/// Polls the letter `id` under the lock, so it is reported either here or by [`Followed::stop`].
fn watch(letters: &Mutex<Letters>, id: u64, cx: &mut Context<'_>) -> Poll<()> {
    let mut letters = letters.lock().expect("followed letters mutex poisoned");
    let Some((late, _)) = letters.left.get_mut(&id) else {
        return Poll::Ready(());
    };
    let Poll::Ready(outcome) = late.answer.poll_unpin(cx) else {
        return Poll::Pending;
    };
    let answered = letters.left.remove(&id);
    drop(letters);
    if let Some((late, _)) = answered {
        late.ended(outcome);
    }
    Poll::Ready(())
}

/// Sends the dead letter of a record given up at its acknowledgement: the copy the runtime
/// publishes of a rejected delivery, its payload and headers with the retry count one higher,
/// handed to the pipeline's plain producer as that copy is. The runtime saw an `ack()`, so it
/// publishes none and runs no `.error`; what becomes of the letter is logged here and by
/// [`send`].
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
        spent.report(dead_letter);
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
    // A refusal of the cluster is a `Publish` error and `send` has logged it. Any other, a closed
    // broker among them, came before the letter's first try.
    if let Err(refusal) = publisher.send_outside(copy, None).await
        && !matches!(refusal.error(), KafkaError::Publish(_))
    {
        spent.report(dead_letter);
    }
    Ok(())
}

/// Publishes a dead letter: once where the refusal is lasting, else up to three times. `queue`
/// makes one try as far as the client's queue and yields the wait for the cluster's answer.
/// `closed` resolves when the broker closes, and ends the pauses. Nothing else brings the record
/// back, so a letter given up is reported lost.
///
/// The worker is held until then, and no later than the letter's deadline: the letters of one
/// subscription hold it for at most half of `max.poll.interval.ms` between two hand-outs of its
/// stream, so the member keeps its place in the group. A letter past that deadline is handed to
/// the client once and not waited for. A try the client already has is not withdrawn: it is
/// left to `followed`, which reports how it ends.
///
/// # Cancel safety
///
/// Not cancel safe: dropping the future gives the letter up.
pub(crate) async fn send<Queue, Queued, Answer>(
    letter: &DeadLetter,
    name: &str,
    closed: impl Future<Output = ()>,
    followed: &Followed,
    mut queue: Queue,
) -> Result<(), KafkaError>
where
    Queue: FnMut() -> Queued,
    Queued: Future<Output = Result<Answer, KafkaError>>,
    Answer: Future<Output = Result<(), KafkaError>> + Send + Unpin + 'static,
{
    let mut closed = pin!(closed);
    let mut pauses = PAUSES.into_iter();
    let mut way = OnItsWay {
        letter,
        name,
        tries: 0,
        refusal: None,
        unanswered: false,
        settled: false,
    };
    loop {
        // Polled once even past the deadline, which is what hands the record to the client.
        let Ok(queued) = timeout_at(letter.deadline, queue()).await else {
            break;
        };
        way.tries += 1;
        let outcome = match queued {
            Ok(mut answer) => {
                way.unanswered = true;
                let Ok(outcome) = timeout_at(letter.deadline, &mut answer).await else {
                    way.settled = true;
                    warn!(
                        target: "ruststream_rdkafka",
                        topic = %letter.topic,
                        partition = letter.partition,
                        offset = letter.offset,
                        dead_letter = %name,
                        error = way.refusal.as_ref().map(display),
                        tries = way.tries,
                        "a dead letter was not answered in the time its worker could wait; the \
                         client goes on with it, and how it ends is logged",
                    );
                    followed.follow(letter, name, Box::new(answer));
                    return Err(waited_out(letter, name, true));
                };
                way.unanswered = false;
                outcome
            }
            Err(error) => Err(error),
        };
        let Err(error) = outcome else {
            way.settled = true;
            return Ok(());
        };
        let pause = if lasting(&error) { None } else { pauses.next() };
        let refusal = way.refusal.insert(error);
        let Some(pause) = pause else { break };
        let resume = Instant::now() + pause;
        // Elapsed is the ordinary end: the broker is still open.
        if timeout_at(resume.min(letter.deadline), &mut closed)
            .await
            .is_ok()
            || Instant::now() >= letter.deadline
        {
            break;
        }
        if way.tries == 1 {
            warn!(
                target: "ruststream_rdkafka",
                topic = %letter.topic,
                partition = letter.partition,
                offset = letter.offset,
                dead_letter = %name,
                error = %refusal,
                "the cluster refused a dead letter, which is tried again",
            );
        }
    }
    way.give_up();
    Err(way
        .refusal
        .take()
        .unwrap_or_else(|| waited_out(letter, name, false)))
}

/// The error of a letter whose deadline passed with the cluster's answer, or the room in the
/// client's queue, still to come.
fn waited_out(letter: &DeadLetter, name: &str, unanswered: bool) -> KafkaError {
    let fate = if unanswered {
        "was not answered in the time its worker could wait; the client goes on with it, and \
         the log says how it ends"
    } else {
        "found no room in the client's queue in the time its worker could wait, and its \
         record is lost"
    };
    KafkaError::Publish(
        format!(
            "the dead letter of {}[{}] offset {} to {name:?} {fate}",
            letter.topic, letter.partition, letter.offset,
        )
        .into(),
    )
}

#[cfg(test)]
mod tests {
    use std::future::{Ready, pending, ready};

    use futures::FutureExt;
    use tokio::sync::oneshot;
    use tokio::time::{sleep, timeout};

    use ruststream::Str;

    use super::super::capture::capture;
    use super::*;
    use crate::tracker::CommitTracker;

    fn letter() -> DeadLetter {
        DeadLetter {
            topic: "in".to_owned(),
            partition: 2,
            offset: 7,
            deadline: Instant::now() + BOUND,
        }
    }

    /// The wait the tests' letters have.
    const BOUND: Duration = Duration::from_secs(150);

    fn refusal(code: RDKafkaErrorCode) -> KafkaError {
        KafkaError::publish(ClientError::MessageProduction(code))
    }

    /// A try the client's queue has taken, answered by `answer`.
    fn queued<Answer>(answer: Answer) -> Ready<Result<Answer, KafkaError>> {
        ready(Ok(answer))
    }

    /// Sends a letter to a cluster that answers `code` to the first `refusals` tries, and says
    /// how many were made and whether the letter left.
    async fn sent(code: RDKafkaErrorCode, refusals: usize) -> (usize, bool) {
        let mut tries = 0;
        let left = send(&letter(), "dead", pending(), &followed(), || {
            tries += 1;
            queued(ready(if tries > refusals {
                Ok(())
            } else {
                Err(refusal(code))
            }))
        })
        .await;
        (tries, left.is_ok())
    }

    #[test]
    fn a_refusal_no_further_try_can_change_is_lasting() {
        use RDKafkaErrorCode as Code;
        for code in [
            Code::InvalidRecord,
            Code::InvalidTimestamp,
            Code::PolicyViolation,
            Code::InvalidTopic,
            Code::UnknownPartition,
            Code::UnknownTopicOrPartition,
            Code::UnknownTopic,
            Code::TopicAuthorizationFailed,
        ] {
            assert!(lasting(&refusal(code)), "{code:?}");
        }
        for code in [
            Code::MessageSizeTooLarge,
            Code::MessageTimedOut,
            Code::RequestTimedOut,
            Code::QueueFull,
            Code::NotEnoughReplicas,
            Code::BrokerTransportFailure,
        ] {
            assert!(!lasting(&refusal(code)), "{code:?}");
        }
        assert!(!lasting(&KafkaError::Publish("no client".into())));
    }

    #[tokio::test(start_paused = true)]
    async fn a_lasting_refusal_is_given_up_at_once() {
        let (log, _guard) = capture();
        let started = Instant::now();
        let outcome = sent(RDKafkaErrorCode::PolicyViolation, usize::MAX).await;
        assert_eq!(outcome, (1, false));
        assert_eq!(started.elapsed(), Duration::ZERO);
        assert_eq!((log.count("WARN"), log.count("ERROR")), (0, 1));
        assert!(log.has("its record is lost"));
        assert!(log.has(" tries=1"));
    }

    #[tokio::test(start_paused = true)]
    async fn another_refusal_gets_three_tries_with_growing_pauses() {
        let (log, _guard) = capture();
        let started = Instant::now();
        let outcome = sent(RDKafkaErrorCode::MessageTimedOut, usize::MAX).await;
        assert_eq!(outcome, (3, false));
        assert_eq!(started.elapsed(), Duration::from_millis(600));
        assert_eq!((log.count("WARN"), log.count("ERROR")), (1, 1));
        for part in [
            " topic=in",
            " partition=2",
            " offset=7",
            " dead_letter=dead",
            " tries=3",
        ] {
            assert!(log.has(part), "{part}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_letter_accepted_at_the_second_try_reports_no_loss() {
        let (log, _guard) = capture();
        let outcome = sent(RDKafkaErrorCode::MessageTimedOut, 1).await;
        assert_eq!(outcome, (2, true));
        assert_eq!((log.count("WARN"), log.count("ERROR")), (1, 0));
        assert!(!log.has("lost"));
    }

    #[tokio::test(start_paused = true)]
    async fn a_letter_that_left_logs_nothing() {
        let (log, _guard) = capture();
        assert_eq!(sent(RDKafkaErrorCode::MessageTimedOut, 0).await, (1, true));
        assert_eq!((log.count("WARN"), log.count("ERROR")), (0, 0));
    }

    /// The tracker of a subscription with a dead letter, whose consumer may go unpolled for
    /// twice [`BOUND`].
    fn subscription() -> CommitTracker {
        let tracker = CommitTracker::bounded(2 * BOUND);
        tracker.declare_dead_letter("dead");
        tracker
    }

    /// The letter of a delivery rejected now.
    fn letter_of(tracker: &CommitTracker) -> DeadLetter {
        DeadLetter {
            deadline: tracker.letter_deadline(),
            ..letter()
        }
    }

    fn followed() -> Followed {
        Followed::new(Handle::current())
    }

    /// A try answered `after` a while: the record arrives, or is refused with a code.
    fn late(
        after: Duration,
        refused: Option<RDKafkaErrorCode>,
    ) -> impl Future<Output = Result<(), KafkaError>> + Send + Unpin + 'static {
        Box::pin(async move {
            sleep(after).await;
            refused.map_or(Ok(()), |code| Err(refusal(code)))
        })
    }

    /// Sends `letter` to a cluster that answers each try `after` with a timeout.
    async fn refused_slowly(letter: &DeadLetter, after: Duration) -> (usize, KafkaError) {
        let mut tries = 0;
        let left = send(letter, "dead", pending(), &followed(), || {
            tries += 1;
            queued(late(after, Some(RDKafkaErrorCode::MessageTimedOut)))
        })
        .await;
        (tries, left.expect_err("the cluster refuses every try"))
    }

    #[tokio::test(start_paused = true)]
    async fn a_try_longer_than_the_bound_ends_at_it_and_is_followed() {
        let (log, _guard) = capture();
        let started = Instant::now();
        let (tries, error) = refused_slowly(&letter_of(&subscription()), 2 * BOUND).await;
        assert_eq!((tries, started.elapsed()), (1, BOUND));
        assert_eq!((log.count("WARN"), log.count("ERROR")), (1, 0));
        assert!(log.has("the client goes on with it"));
        assert!(!log.has("lost"));
        assert!(
            error.to_string().contains("the client goes on with it"),
            "{error}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_pause_ends_at_the_bound_and_no_try_follows_it() {
        let (log, _guard) = capture();
        let started = Instant::now();
        // Thirty milliseconds short of the bound, less than the first pause.
        let after = Duration::from_millis(149_970);
        let (tries, _) = refused_slowly(&letter_of(&subscription()), after).await;
        assert_eq!((tries, started.elapsed()), (1, BOUND));
        assert_eq!(log.count("ERROR"), 1);
        assert!(log.has("its record is lost"));
        assert!(!log.has("unanswered"));
    }

    #[tokio::test(start_paused = true)]
    async fn the_next_letter_of_one_stretch_gets_what_is_left_of_the_bound() {
        let tracker = subscription();
        let started = Instant::now();
        refused_slowly(&letter_of(&tracker), BOUND / 5).await;
        let first = started.elapsed();
        let (tries, _) = refused_slowly(&letter_of(&tracker), 2 * BOUND).await;
        assert!(first < BOUND, "{first:?}");
        assert_eq!((tries, started.elapsed()), (1, BOUND));
    }

    #[tokio::test(start_paused = true)]
    async fn a_hand_out_gives_the_next_letter_a_full_bound() {
        let tracker = subscription();
        refused_slowly(&letter_of(&tracker), 2 * BOUND).await;
        tracker.delivered_retried(&Str::from("in"), 0, 0);
        let started = Instant::now();
        refused_slowly(&letter_of(&tracker), 2 * BOUND).await;
        assert_eq!(started.elapsed(), BOUND);
    }

    #[tokio::test(start_paused = true)]
    async fn a_letter_past_the_bound_is_handed_to_the_client_once_and_left() {
        let tracker = subscription();
        refused_slowly(&letter_of(&tracker), 2 * BOUND).await;
        let (log, _guard) = capture();
        let started = Instant::now();
        let (tries, _) = refused_slowly(&letter_of(&tracker), 2 * BOUND).await;
        assert_eq!(tries, 1);
        assert!(started.elapsed() < Duration::from_millis(5));
        assert_eq!((log.count("WARN"), log.count("ERROR")), (1, 0));
        assert!(log.has("the client goes on with it"));
    }

    #[tokio::test(start_paused = true)]
    async fn a_letter_the_queue_has_no_room_for_promises_no_try() {
        let (log, _guard) = capture();
        let started = Instant::now();
        let left = send(
            &letter_of(&subscription()),
            "dead",
            pending(),
            &followed(),
            pending::<Result<Ready<Result<(), KafkaError>>, KafkaError>>,
        )
        .await;
        let error = left.expect_err("the letter was never queued");
        assert_eq!(started.elapsed(), BOUND);
        assert!(log.has("its record is lost"));
        assert!(!log.has("unanswered"));
        assert!(log.has(" tries=0"));
        assert!(!error.to_string().contains("delivers it"), "{error}");
    }

    #[tokio::test(start_paused = true)]
    async fn a_closing_broker_ends_the_pause() {
        let (log, _guard) = capture();
        let started = Instant::now();
        let mut tries = 0;
        let closed = sleep(Duration::from_millis(30));
        let left = send(&letter(), "dead", closed, &followed(), || {
            tries += 1;
            queued(ready(Err(refusal(RDKafkaErrorCode::MessageTimedOut))))
        })
        .await;
        assert!(left.is_err());
        assert_eq!((tries, started.elapsed()), (1, Duration::from_millis(30)));
        assert_eq!((log.count("WARN"), log.count("ERROR")), (0, 1));
        assert!(log.has("its record is lost"));
    }

    #[tokio::test(start_paused = true)]
    async fn a_letter_dropped_between_tries_is_reported_lost_once() {
        let (log, _guard) = capture();
        let dropped = timeout(
            Duration::from_millis(50),
            sent(RDKafkaErrorCode::MessageTimedOut, usize::MAX),
        )
        .await;
        assert!(dropped.is_err());
        assert_eq!(log.count("ERROR"), 1);
        assert!(log.has("its record is lost"));
        assert!(log.has(" tries=1"));
    }

    #[tokio::test(start_paused = true)]
    async fn a_letter_dropped_in_a_try_may_still_arrive() {
        let (log, _guard) = capture();
        let dropped = timeout(
            Duration::from_millis(50),
            send(&letter(), "dead", pending(), &followed(), || {
                queued(pending::<Result<(), KafkaError>>())
            }),
        )
        .await;
        assert!(dropped.is_err());
        assert_eq!((log.count("WARN"), log.count("ERROR")), (0, 1));
        assert!(log.has("its record is lost unless the unanswered try delivers it"));
    }

    /// Sends a letter whose only try ends as `refused` after three bounds, and leaves it to
    /// `followed` when the bound has run out.
    async fn left_behind(followed: &Followed, refused: Option<RDKafkaErrorCode>) {
        let left = send(&letter(), "dead", pending(), followed, || {
            queued(late(3 * BOUND, refused))
        })
        .await;
        assert!(left.is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn a_followed_letter_that_arrives_is_reported_once_as_arrived() {
        let (log, _guard) = capture();
        let followed = followed();
        left_behind(&followed, None).await;
        sleep(3 * BOUND).await;
        followed.stop();
        assert_eq!((log.count("INFO"), log.count("ERROR")), (1, 0));
        for part in [
            "has arrived",
            " topic=in",
            " partition=2",
            " offset=7",
            " dead_letter=dead",
        ] {
            assert!(log.has(part), "{part}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_followed_letter_that_is_refused_is_reported_lost_once() {
        let (log, _guard) = capture();
        let followed = followed();
        left_behind(&followed, Some(RDKafkaErrorCode::MessageTimedOut)).await;
        sleep(3 * BOUND).await;
        followed.stop();
        assert_eq!((log.count("INFO"), log.count("ERROR")), (0, 1));
        for part in [
            "its record is lost",
            " offset=7",
            " dead_letter=dead",
            "timed out",
        ] {
            assert!(log.has(part), "{part}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_shutdown_reports_each_letter_still_followed_and_only_once() {
        let (log, _guard) = capture();
        let followed = followed();
        left_behind(&followed, None).await;
        followed.stop();
        assert_eq!((log.count("INFO"), log.count("ERROR")), (0, 1));
        for part in [
            "the service stopped before the cluster took",
            " topic=in",
            " partition=2",
            " offset=7",
            " dead_letter=dead",
        ] {
            assert!(log.has(part), "{part}");
        }
        sleep(3 * BOUND).await;
        followed.stop();
        assert_eq!((log.count("INFO"), log.count("ERROR")), (0, 1));
    }

    #[tokio::test(start_paused = true)]
    async fn a_shutdown_reports_an_answer_the_follower_has_not_seen_as_it_is() {
        let (log, _guard) = capture();
        let followed = followed();
        let (answer, answered) = oneshot::channel::<()>();
        let mut answered = Some(answered);
        let left = send(&letter(), "dead", pending(), &followed, || {
            let answered = answered.take().expect("one try");
            queued(answered.map(|_| Ok(())))
        })
        .await;
        assert!(left.is_err());
        // Answered with no turn in between, so the follower has not run.
        answer.send(()).expect("the try is still waited for");
        followed.stop();
        assert_eq!((log.count("INFO"), log.count("ERROR")), (1, 0));
    }

    #[tokio::test(start_paused = true)]
    async fn a_letter_left_after_the_shutdown_is_reported_at_once() {
        let (log, _guard) = capture();
        let followed = followed();
        followed.stop();
        left_behind(&followed, None).await;
        assert_eq!(log.count("ERROR"), 1);
        assert!(log.has("the service stopped before the cluster took"));
        sleep(3 * BOUND).await;
        assert_eq!((log.count("INFO"), log.count("ERROR")), (0, 1));
    }
}
