//! Whether a publish on behalf of a delivery to the dead-letter topic of its subscription
//! leaves.

use std::collections::HashMap;
use std::future::{Future, poll_fn};
use std::mem;
use std::pin::{Pin, pin};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use futures::FutureExt;
use futures::future::{Either, select};
use rdkafka::error::{KafkaError as ClientError, RDKafkaErrorCode};
use ruststream::HeaderMap;
use tokio::runtime::Handle;
use tokio::sync::{RwLock, RwLockReadGuard, RwLockWriteGuard};
use tokio::task::AbortHandle;
use tokio::time::{Instant, timeout_at};
use tracing::{error, info, warn};

use super::{EOS_SOURCE_HEADER, decode_source, refuses_a_batch};
use crate::broker::ConnState;
use crate::error::KafkaError;
use crate::tracker::Letter;

/// The turn of one dead-letter topic on one connection. The letters on their way to the topic
/// share it, and a try after a refusal a whole batch can get holds it alone: a batch then holds no
/// other letter of the topic, so what is refused is the letter's own.
pub(crate) type Turn = Arc<RwLock<()>>;

/// The turns of a connection's dead-letter topics, one per topic, whichever subscriptions send to
/// it.
#[derive(Default)]
pub(crate) struct Turns(Mutex<HashMap<String, Turn>>);

impl Turns {
    pub(crate) fn of(&self, topic: &str) -> Turn {
        let mut turns = self.0.lock().expect("letter turns mutex poisoned");
        Arc::clone(turns.entry(topic.to_owned()).or_default())
    }
}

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
    /// The turn of the topic it goes to.
    turn: Turn,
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
    let Some(turn) = tracker.turn_of_dead_letter(name) else {
        return Passage::Send(None);
    };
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
            turn: Arc::clone(turn),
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

/// The pauses before the second and the third try of a refused letter. Short: they give the
/// cluster a moment of trouble to pass. A letter refused for what its batch held needs no longer
/// one, since its next try is alone among the letters of its topic.
const PAUSES: [Duration; 2] = [Duration::from_millis(100), Duration::from_millis(500)];

/// Whether no further try can change what the cluster said: it refused the topic. A refusal of a
/// record is not one of these, since a whole batch gets it, the good records included.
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
            Code::InvalidTopic
                | Code::UnknownPartition
                | Code::UnknownTopicOrPartition
                | Code::UnknownTopic
                | Code::TopicAuthorizationFailed
        )
    )
}

/// A topic's turn as one try holds it: with the other letters, or alone.
type Held<'a> = (
    Option<RwLockReadGuard<'a, ()>>,
    Option<RwLockWriteGuard<'a, ()>>,
);

async fn take(turn: &RwLock<()>, alone: bool) -> Held<'_> {
    if alone {
        (None, Some(turn.write().await))
    } else {
        (Some(turn.read().await), None)
    }
}

/// The turn the next try of `letter` is made under: nothing where its deadline passed first, so
/// that the try is made all the same, and `None` where the broker closed while it waited.
async fn wait_turn<'a>(
    letter: &'a DeadLetter,
    alone: bool,
    closed: Pin<&mut impl Future<Output = ()>>,
) -> Option<Held<'a>> {
    let turn = pin!(take(&letter.turn, alone));
    // The turn is polled first, so a free one is taken without a look at `closed`.
    let waited = select(turn, closed);
    match timeout_at(letter.deadline, waited).await {
        Ok(Either::Left((held, _))) => Some(held),
        Ok(Either::Right(_)) => None,
        Err(_) => Some((None, None)),
    }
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

/// Publishes a dead letter: once where the refusal is lasting, else up to three times. A try holds
/// the letter's [`Turn`] from before it is queued until it is answered, alone once a try before it
/// got a refusal a whole batch can get. A pause holds nothing, and neither does a try no longer
/// waited for. `queue` makes one try as far as the client's queue and yields the wait for the
/// cluster's answer. `closed` resolves when the broker closes, and ends the pauses and the waits
/// for a turn. Nothing else brings the record back, so a letter given up is reported lost.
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
    let mut alone = false;
    let mut shut = false;
    loop {
        let Some(held) = wait_turn(letter, alone, closed.as_mut()).await else {
            shut = true;
            break;
        };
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
        drop(held);
        let Err(error) = outcome else {
            way.settled = true;
            return Ok(());
        };
        let pause = if lasting(&error) { None } else { pauses.next() };
        // For good: a later refusal of another kind leaves the last try as open to a neighbour.
        alone |= refuses_a_batch(&error);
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
    Err(way.refusal.take().unwrap_or_else(|| {
        if shut {
            closed_out(letter, name)
        } else {
            waited_out(letter, name, false)
        }
    }))
}

/// The error of a letter still waiting for its turn when the broker closed.
fn closed_out(letter: &DeadLetter, name: &str) -> KafkaError {
    KafkaError::Publish(
        format!(
            "the dead letter of {}[{}] offset {} to {name:?} was not sent: the broker shut down \
             while it waited for its turn, and its record is lost",
            letter.topic, letter.partition, letter.offset,
        )
        .into(),
    )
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
    use futures::future::join;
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
            turn: Turn::default(),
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
    fn only_a_refusal_of_the_topic_is_lasting_and_none_a_batch_can_get() {
        use RDKafkaErrorCode as Code;
        for code in [
            Code::InvalidTopic,
            Code::UnknownPartition,
            Code::UnknownTopicOrPartition,
            Code::UnknownTopic,
            Code::TopicAuthorizationFailed,
        ] {
            let error = refusal(code);
            assert!(lasting(&error) && !refuses_a_batch(&error), "{code:?}");
        }
        for code in [
            Code::InvalidMessage,
            Code::MessageSizeTooLarge,
            Code::MessageBatchTooLarge,
            Code::InvalidTimestamp,
            Code::PolicyViolation,
            Code::InvalidRecord,
            Code::InvalidDifferentRecord,
        ] {
            let error = refusal(code);
            assert!(!lasting(&error) && refuses_a_batch(&error), "{code:?}");
        }
        for code in [
            Code::MessageTimedOut,
            Code::RequestTimedOut,
            Code::QueueFull,
            Code::NotEnoughReplicas,
            Code::BrokerTransportFailure,
        ] {
            let error = refusal(code);
            assert!(!lasting(&error) && !refuses_a_batch(&error), "{code:?}");
        }
        assert!(!lasting(&KafkaError::Publish("no client".into())));
    }

    #[tokio::test(start_paused = true)]
    async fn a_lasting_refusal_is_given_up_at_once() {
        let (log, _guard) = capture();
        let started = Instant::now();
        let outcome = sent(RDKafkaErrorCode::TopicAuthorizationFailed, usize::MAX).await;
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

    #[tokio::test(start_paused = true)]
    async fn only_a_try_after_a_batchs_refusal_waits_for_the_other_letters() {
        let followed = followed();
        for (code, second) in [
            (
                RDKafkaErrorCode::RequestTimedOut,
                Duration::from_millis(100),
            ),
            (RDKafkaErrorCode::InvalidRecord, Duration::from_secs(1)),
        ] {
            let letter = letter();
            let started = Instant::now();
            let mut tried = Vec::new();
            let sending = send(&letter, "dead", pending(), &followed, || {
                tried.push(started.elapsed());
                queued(ready(if tried.len() == 1 {
                    Err(refusal(code))
                } else {
                    Ok(())
                }))
            });
            // Another letter is on its way from before the second try to the end of a second.
            let beside = async {
                sleep(Duration::from_millis(50)).await;
                let other = letter.turn.read().await;
                sleep(Duration::from_millis(950)).await;
                drop(other);
            };
            let (left, ()) = join(sending, beside).await;
            assert!(left.is_ok(), "{code:?}");
            assert_eq!(tried, [Duration::ZERO, second], "{code:?}");
        }
    }

    /// The refusal in between says nothing of the batch, and the last try is the one the letter
    /// cannot lose to a neighbour.
    #[tokio::test(start_paused = true)]
    async fn a_letter_refused_with_its_batch_stays_alone_after_another_refusal() {
        let letter = letter();
        let mut alone = Vec::new();
        let left = send(&letter, "dead", pending(), &followed(), || {
            alone.push(letter.turn.try_read().is_err());
            queued(ready(match alone.len() {
                1 => Err(refusal(RDKafkaErrorCode::InvalidRecord)),
                2 => Err(refusal(RDKafkaErrorCode::RequestTimedOut)),
                _ => Ok(()),
            }))
        })
        .await;
        assert!(left.is_ok());
        assert_eq!(alone, [false, true, true]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_letter_past_the_bound_while_it_waits_for_its_turn_is_handed_over_once() {
        let (log, _guard) = capture();
        let letter = letter();
        let other = letter.turn.write().await;
        let started = Instant::now();
        let mut tries = 0;
        let left = send(&letter, "dead", pending(), &followed(), || {
            tries += 1;
            queued(late(2 * BOUND, None))
        })
        .await;
        assert_eq!((tries, started.elapsed()), (1, BOUND));
        assert!(left.is_err());
        assert!(log.has("the client goes on with it"));
        drop(other);
        assert!(letter.turn.try_write().is_ok(), "the letter holds no turn");
    }

    #[tokio::test(start_paused = true)]
    async fn a_letter_dropped_while_it_waits_for_its_turn_is_reported_lost() {
        let followed = followed();
        let (log, _guard) = capture();
        let letter = letter();
        let other = letter.turn.write().await;
        let mut tries = 0;
        let sending = send(&letter, "dead", pending(), &followed, || {
            tries += 1;
            queued(ready(Ok(())))
        });
        assert!(timeout(Duration::from_secs(1), sending).await.is_err());
        assert_eq!(tries, 0);
        assert_eq!(log.count("ERROR"), 1);
        assert!(log.has("its record is lost") && log.has(" tries=0"));
        drop(other);
        let next = send(&letter, "dead", pending(), &followed, || {
            queued(ready(Ok(())))
        });
        assert!(next.await.is_ok());
        assert!(letter.turn.try_write().is_ok());
    }

    #[tokio::test(start_paused = true)]
    async fn a_closing_broker_ends_the_wait_for_a_turn() {
        let (log, _guard) = capture();
        let letter = letter();
        let _other = letter.turn.write().await;
        let started = Instant::now();
        let mut tries = 0;
        let left = send(
            &letter,
            "dead",
            sleep(Duration::from_secs(1)),
            &followed(),
            || {
                tries += 1;
                queued(ready(Ok(())))
            },
        )
        .await;
        assert_eq!((tries, started.elapsed()), (0, Duration::from_secs(1)));
        let error = left.expect_err("the letter never left").to_string();
        assert!(error.contains("the broker shut down"), "{error}");
        assert_eq!(log.count("ERROR"), 1);
    }

    /// The tracker of a subscription with a dead letter, whose consumer may go unpolled for
    /// twice [`BOUND`].
    fn subscription() -> CommitTracker {
        let tracker = CommitTracker::bounded(2 * BOUND);
        tracker.declare_dead_letter("dead", &Turns::default());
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
