//! A cluster that refuses a producer batch whole, for the exactly-once model: publishes in flight
//! together lie in one batch, and a record for [`OVERSIZED`] has all of it refused.

use std::collections::BTreeSet;
use std::sync::{Mutex, MutexGuard};

use rdkafka::error::{KafkaError as ClientError, RDKafkaErrorCode};
use tokio::time::{Duration, Instant, sleep};

use crate::KafkaError;

/// The destination whose records no batch is taken with.
pub(crate) const OVERSIZED: &str = "oversized";

/// How long a record stays in flight.
const LINGER: Duration = Duration::from_millis(10);

#[derive(Debug, Default)]
struct State {
    /// Off until [`Batches::turn_on`]: the in-process producer answers every record on its own.
    on: bool,
    in_flight: usize,
    /// Every record that ever joined: one that reads the same number when it is answered was
    /// joined by no other.
    joined: u64,
    /// Whether an [`OVERSIZED`] record is among those in flight together.
    oversized: bool,
    /// The payloads last refused in a batch with others.
    company: BTreeSet<Vec<u8>>,
    /// The transaction of the last refusal, until a later one publishes: the abort started no new
    /// epoch, so the client purges that publish for the gap the refused records left.
    gap: Option<Instant>,
}

#[derive(Debug, Default)]
pub(crate) struct Batches(Mutex<State>);

/// A record in flight, until it is answered or its publish dropped.
struct InFlight<'a>(&'a Batches);

impl Drop for InFlight<'_> {
    fn drop(&mut self) {
        self.0.state().in_flight -= 1;
    }
}

impl Batches {
    fn state(&self) -> MutexGuard<'_, State> {
        self.0.lock().expect("batches mutex poisoned")
    }

    pub(crate) fn turn_on(&self) {
        self.state().on = true;
    }

    /// Whether the last refusal of `payload` came in a batch with other records.
    pub(crate) fn refused_in_company(&self, payload: &str) -> bool {
        self.state().company.contains(payload.as_bytes())
    }

    /// Stays in flight for a while, and answers the refusal of the batch the record is in where
    /// the cluster refuses it, or the purge of the first publish after one.
    pub(super) async fn join(
        &self,
        destination: &str,
        payload: &[u8],
        queued_in: Option<Instant>,
    ) -> Option<KafkaError> {
        let (ticket, _in_flight) = {
            let mut state = self.state();
            if !state.on {
                return None;
            }
            if state.in_flight == 0 {
                state.oversized = false;
            }
            state.oversized |= destination == OVERSIZED;
            state.joined += 1;
            state.in_flight += 1;
            // A number never reached where another is in flight already.
            let ticket = if state.in_flight == 1 {
                state.joined
            } else {
                0
            };
            (ticket, InFlight(self))
        };
        sleep(LINGER).await;
        let mut state = self.state();
        if queued_in.is_some() && state.gap.is_some_and(|gap| Some(gap) != queued_in) {
            // Its own abort starts a new epoch, which closes the gap.
            state.gap = None;
            return Some(purged());
        }
        if !state.oversized {
            return None;
        }
        if ticket == state.joined {
            state.company.remove(payload);
        } else {
            state.company.insert(payload.to_vec());
        }
        state.gap = queued_in;
        drop(state);
        Some(KafkaError::publish(ClientError::MessageProduction(
            RDKafkaErrorCode::MessageSizeTooLarge,
        )))
    }
}

/// What the client answers a record it purged from its queue with.
pub(super) fn purged() -> KafkaError {
    KafkaError::publish(ClientError::MessageProduction(RDKafkaErrorCode::PurgeQueue))
}
