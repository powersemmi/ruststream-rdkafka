//! The poll a subscription makes while handed-back deliveries are what its stream serves.
//!
//! A delivery handed back with `nack(true)` is served ahead of the fetch queue, so a handler that
//! keeps retrying it would leave the consumer unpolled, and after `max.poll.interval.ms` the
//! member leaves its group while it still handles the record. Two polls stand in:
//!
//! * [`Pulse::read`] is the fetch path's own poll. The record it brings is kept by
//!   [`Attention`](crate::attention::Attention) as the one read ahead, and goes out after every
//!   handed-back delivery and before anything new is fetched.
//! * [`Pulse::poll_paused`] is for the time one record is read ahead already and no other may be
//!   taken: the whole assignment is paused for the poll, and a paused partition's fetched records
//!   are discarded there and fetched again after the resume.
//!
//! Both go on until the consumer's queue is empty, a record came, an error came (the next look
//! goes on) or the call's time ran out, because one poll serves one event: a rebalance behind
//! statistics, commit results or errors must not wait a period for each of them.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Wake, Waker};
use std::time::{Duration, Instant};

use rdkafka::consumer::Consumer;
use rdkafka::error::KafkaError;
use rdkafka::{ClientConfig, Offset, TopicPartitionList};
use tracing::{debug, warn};

use crate::record::{Cart, HeldRecord};
use crate::subscriber::SEEK_BACK_TIMEOUT;
use crate::tracker::TrackedConsumer;

/// The longest a paused poll is put off: a rebalance waits for this member's poll, and the whole
/// group waits with it.
const LONGEST: Duration = Duration::from_secs(5);

/// How long one call may go on serving events before it gives the stream back; the next look
/// polls again at once.
const BUDGET: Duration = Duration::from_millis(10);

/// librdkafka's default `max.poll.interval.ms`.
pub(crate) const DEFAULT_MAX_POLL_INTERVAL: Duration = Duration::from_secs(300);

/// The `max.poll.interval.ms` of a consumer configured by `config`.
pub(crate) fn max_poll_interval(config: &ClientConfig) -> Duration {
    config
        .get("max.poll.interval.ms")
        .and_then(|ms| ms.parse().ok())
        .map_or(DEFAULT_MAX_POLL_INTERVAL, Duration::from_millis)
}

/// Heard by the waker of a poll that served an event.
#[derive(Default)]
struct Served(AtomicBool);

impl Wake for Served {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.store(true, Ordering::Release);
    }
}

/// What one poll of the consumer's queue came to.
enum Turn {
    Record(HeldRecord),
    Failed(KafkaError),
    /// An event was served, so there may be more.
    Event,
    Empty,
}

/// The polls of one subscription's consumer while it serves handed-back deliveries.
pub(crate) struct Pulse {
    /// The smaller of [`LONGEST`] and a third of `max.poll.interval.ms`: how long the consumer
    /// may go without a poll before a record read ahead has to be polled around.
    every: Duration,
    /// When the consumer was last polled by this pulse. Exact while a record is read ahead:
    /// nothing else polls then.
    polled: Instant,
    /// Whether the last call ended before it found the queue empty: on an error, or out of its
    /// budget.
    owed: bool,
    served: Arc<Served>,
    waker: Waker,
}

impl Pulse {
    /// The pulse of a consumer configured by `config`.
    pub(crate) fn from_config(config: &ClientConfig) -> Self {
        Self::new(max_poll_interval(config), Instant::now())
    }

    fn new(max_poll_interval: Duration, now: Instant) -> Self {
        let served = Arc::new(Served::default());
        Self {
            every: LONGEST.min(max_poll_interval / 3),
            polled: now,
            owed: false,
            waker: Waker::from(Arc::clone(&served)),
            served,
        }
    }

    /// Whether a paused poll has to be made. With it asked once per handler run, the consumer
    /// goes unpolled for at most `every` plus one run.
    pub(crate) fn due(&self, now: Instant) -> bool {
        self.owed || now.duration_since(self.polled) >= self.every
    }

    fn begin(&mut self) -> Instant {
        let now = Instant::now();
        self.polled = now;
        self.owed = false;
        now
    }

    fn turn(&self, cart: &Cart) -> Turn {
        self.served.0.store(false, Ordering::Release);
        match HeldRecord::ready_with(cart, &self.waker) {
            Some(Ok(record)) => Turn::Record(record),
            Some(Err(err)) => Turn::Failed(err),
            None if self.served.0.load(Ordering::Acquire) => Turn::Event,
            None => Turn::Empty,
        }
    }

    /// Polls until the queue is empty, a record comes, an error comes (the next look goes on) or
    /// [`BUDGET`] runs out. An error `passed_over` takes is not one the poll ends on.
    pub(crate) fn read(
        &mut self,
        cart: &Cart,
        passed_over: impl FnMut(&KafkaError) -> bool,
    ) -> Result<Option<HeldRecord>, KafkaError> {
        self.drain(|pulse| pulse.turn(cart), passed_over)
    }

    /// As [`read`](Self::read), taking no record.
    ///
    /// The assignment is paused again before every round, so the partitions an event has just
    /// assigned are paused before a record of theirs can come out. Nothing else pauses a
    /// partition of a subscription whose stream runs (the pause of `startup` ends as the stream
    /// takes over), so resuming what was paused releases nothing that someone else holds.
    pub(crate) fn poll_paused(
        &mut self,
        cart: &Cart,
        passed_over: impl FnMut(&KafkaError) -> bool,
    ) -> Result<(), KafkaError> {
        let consumer: &TrackedConsumer = &cart.consumer;
        let mut paused = Paused {
            consumer,
            rounds: Vec::new(),
        };
        let round = |pulse: &Self| {
            let assignment = match consumer.assignment() {
                Ok(assignment) => assignment,
                Err(err) => return Turn::Failed(err),
            };
            paused.rounds.push(assignment);
            if let Some(round) = paused.rounds.last()
                && let Err(err) = consumer.pause(round)
            {
                return Turn::Failed(err);
            }
            match pulse.turn(cart) {
                Turn::Record(record) => {
                    seek_back_to(consumer, &record);
                    Turn::Event
                }
                turn => turn,
            }
        };
        self.drain(round, passed_over).map(drop)
    }

    /// The rounds of one poll: `next` makes one and says what it came to.
    fn drain(
        &mut self,
        mut next: impl FnMut(&Self) -> Turn,
        mut passed_over: impl FnMut(&KafkaError) -> bool,
    ) -> Result<Option<HeldRecord>, KafkaError> {
        let started = self.begin();
        loop {
            match next(self) {
                Turn::Record(record) => return Ok(Some(record)),
                Turn::Failed(err) => {
                    if !passed_over(&err) {
                        // The queue was not found empty: what stands behind the error must not
                        // wait a period for each one in front of it.
                        self.owed = true;
                        return Err(err);
                    }
                }
                Turn::Empty => return Ok(None),
                Turn::Event => {}
            }
            if started.elapsed() >= BUDGET {
                self.owed = true;
                return Ok(None);
            }
        }
    }
}

/// The last line under a paused poll: a record that comes out all the same is read again.
fn seek_back_to(consumer: &TrackedConsumer, record: &HeldRecord) {
    let (topic, partition, offset) = (record.topic(), record.partition(), record.offset());
    debug!(
        topic,
        partition, offset, "a record taken by a poll is sought back to"
    );
    // Not an error of the stream: a seek that times out still applies, and one that is refused
    // names a partition that is gone, whose next owner reads the record.
    if let Err(err) = consumer.seek(topic, partition, Offset::Offset(offset), SEEK_BACK_TIMEOUT) {
        warn!(
            topic,
            partition,
            offset,
            error = %err,
            "a record taken by a poll could not be sought back to",
        );
    }
}

/// What a paused poll paused, resumed on every way out. A partition revoked during the poll is
/// resumed like the others: librdkafka keeps a pause past the assignment.
struct Paused<'a> {
    consumer: &'a TrackedConsumer,
    rounds: Vec<TopicPartitionList>,
}

impl Drop for Paused<'_> {
    fn drop(&mut self) {
        for round in &self.rounds {
            if let Err(err) = self.consumer.resume(round) {
                warn!(error = %err, "a subscription could not resume its partitions after a poll");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use rdkafka::types::RDKafkaErrorCode;

    use super::*;

    /// The longest time without a poll over handler runs of these lengths, where a paused poll is
    /// asked for after each and made when due.
    fn longest_gap(interval: Duration, runs: &[Duration]) -> Duration {
        let start = Instant::now();
        let mut pulse = Pulse::new(interval, start);
        let (mut now, mut longest) = (start, Duration::ZERO);
        for &run in runs {
            now += run;
            if pulse.due(now) {
                longest = longest.max(now.duration_since(pulse.polled));
                pulse.polled = now;
            }
        }
        longest.max(now.duration_since(pulse.polled))
    }

    fn transport_failure() -> Turn {
        Turn::Failed(KafkaError::MessageConsumption(
            RDKafkaErrorCode::BrokerTransportFailure,
        ))
    }

    fn secs(seconds: u64) -> Duration {
        Duration::from_secs(seconds)
    }

    #[test]
    fn runs_of_different_lengths_leave_at_most_a_period_and_a_run_without_a_poll() {
        assert_eq!(
            longest_gap(DEFAULT_MAX_POLL_INTERVAL, &[secs(90), secs(250)]),
            secs(250)
        );
        // The longest a period can be put off: a run a tick short of it, then another run.
        let short = Duration::from_millis(4_999);
        assert_eq!(
            longest_gap(DEFAULT_MAX_POLL_INTERVAL, &[short, secs(250)]),
            short + secs(250)
        );
    }

    #[test]
    fn a_hot_loop_of_retries_is_polled_once_a_period() {
        let runs = vec![Duration::from_millis(100); 600];
        assert_eq!(longest_gap(DEFAULT_MAX_POLL_INTERVAL, &runs), LONGEST);
        let pulse = Pulse::new(DEFAULT_MAX_POLL_INTERVAL, Instant::now());
        assert!(!pulse.due(pulse.polled + Duration::from_millis(4_999)));
        assert!(pulse.due(pulse.polled + LONGEST));
    }

    #[test]
    fn a_poll_cut_short_by_its_budget_is_owed_at_once() {
        let mut pulse = Pulse::new(DEFAULT_MAX_POLL_INTERVAL, Instant::now());
        pulse.owed = true;
        assert!(pulse.due(pulse.polled));
    }

    #[test]
    fn a_failed_poll_is_owed_at_once() {
        let mut pulse = Pulse::new(DEFAULT_MAX_POLL_INTERVAL, Instant::now());
        let polled = pulse.drain(|_| transport_failure(), |_| false);
        assert!(polled.is_err());
        assert!(pulse.due(pulse.polled));
    }

    #[test]
    fn errors_passed_over_end_with_the_budget() {
        let mut pulse = Pulse::new(DEFAULT_MAX_POLL_INTERVAL, Instant::now());
        // Errors for far longer than a budget, then an empty queue.
        let outage = Instant::now();
        let next = |_: &Pulse| {
            if outage.elapsed() < BUDGET * 50 {
                transport_failure()
            } else {
                Turn::Empty
            }
        };
        assert!(matches!(pulse.drain(next, |_| true), Ok(None)));
        assert!(pulse.due(pulse.polled), "the queue was not found empty");
    }

    #[test]
    fn the_period_is_a_third_of_a_short_interval_and_never_above_five_seconds() {
        let now = Instant::now();
        assert_eq!(
            Pulse::new(Duration::from_millis(900), now).every,
            Duration::from_millis(300)
        );
        assert_eq!(Pulse::new(DEFAULT_MAX_POLL_INTERVAL, now).every, LONGEST);
        let mut config = ClientConfig::new();
        assert_eq!(Pulse::from_config(&config).every, LONGEST);
        config.set("max.poll.interval.ms", "6000");
        assert_eq!(Pulse::from_config(&config).every, secs(2));
    }
}
