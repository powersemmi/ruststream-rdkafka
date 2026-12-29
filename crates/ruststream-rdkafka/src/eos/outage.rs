//! What the log says while the pipeline's transactions do not open: the failure at once, again
//! every [`REPEAT`] while it lasts, at once when its cause changes, and the end once.

use std::error::Error;
use std::mem::{self, Discriminant};
use std::time::Duration;

use rdkafka::error::KafkaError as ClientError;
use rdkafka::types::RDKafkaErrorCode;
use tokio::time::Instant;
use tracing::{error, info};

use crate::error::KafkaError;

/// How long a lasting cause goes unsaid.
const REPEAT: Duration = Duration::from_secs(60);

/// What tells one cause from another: the kind of the error and the client's code, not the text,
/// which may carry a different number each time.
type CauseKey = (Discriminant<KafkaError>, Option<RDKafkaErrorCode>);

/// The outage in progress, if any. Lives beside the pipeline's window, so the success of a begin
/// takes no lock of its own.
#[derive(Debug, Default)]
pub(super) struct Outage(Option<Lasting>);

#[derive(Debug)]
struct Lasting {
    since: Instant,
    said: Instant,
    cause: CauseKey,
}

impl Outage {
    /// Whether an outage is in progress, so the producer's own lines about it stay unsaid.
    pub(super) const fn is_on(&self) -> bool {
        self.0.is_some()
    }

    /// Takes a begin that failed with `error`, and answers how long the outage has lasted where it
    /// is due to be said. A closed broker is no outage.
    pub(super) fn failed(&mut self, error: &KafkaError) -> Option<Duration> {
        if matches!(error, KafkaError::Closed { .. }) {
            return None;
        }
        let now = Instant::now();
        let cause = cause_of(error);
        match &mut self.0 {
            Some(lasting) if lasting.cause == cause && now - lasting.said < REPEAT => None,
            Some(lasting) => {
                lasting.cause = cause;
                lasting.said = now;
                Some(now - lasting.since)
            }
            None => {
                self.0 = Some(Lasting {
                    since: now,
                    said: now,
                    cause,
                });
                Some(Duration::ZERO)
            }
        }
    }

    /// Takes a begin that succeeded, and answers how long the outage it ends has lasted.
    pub(super) fn opened(&mut self) -> Option<Duration> {
        self.0.take().map(|lasting| lasting.since.elapsed())
    }
}

fn cause_of(error: &KafkaError) -> CauseKey {
    let code = error
        .source()
        .and_then(|source| source.downcast_ref::<ClientError>())
        .and_then(ClientError::rdkafka_error_code);
    (mem::discriminant(error), code)
}

/// Says the failure [`Outage::failed`] answered for.
pub(super) fn say_failed(pipeline: &str, error: &KafkaError, lasted: Duration) {
    error!(
        target: "ruststream_rdkafka",
        pipeline = %pipeline,
        error = %error,
        lasted_secs = lasted.as_secs(),
        "a transaction of the exactly-once pipeline does not open; its records wait and are \
         tried again",
    );
}

/// Says the end [`Outage::opened`] answered for.
pub(super) fn say_opened(pipeline: &str, lasted: Duration) {
    info!(
        target: "ruststream_rdkafka",
        pipeline = %pipeline,
        lasted_secs = lasted.as_secs(),
        "a transaction of the exactly-once pipeline opens again",
    );
}
