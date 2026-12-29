//! Whether a publish on behalf of a delivery to the dead-letter topic of its subscription
//! leaves.

use ruststream::HeaderMap;
use tracing::error;

use super::{EOS_SOURCE_HEADER, decode_source};
use crate::broker::ConnState;
use crate::error::KafkaError;
use crate::tracker::Letter;

/// What becomes of a publish that carries a delivery's source.
pub(crate) enum Passage {
    /// The record goes out. A dead letter names what it is the letter of.
    Send(Option<Box<DeadLetter>>),
    /// The record's letter has gone out already.
    Answered,
    /// Nothing is sent.
    Refused(KafkaError),
}

/// The record a dead letter on its way out answers for.
pub(crate) struct DeadLetter {
    topic: String,
    partition: i32,
    offset: i64,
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
    let why = match tracker.claim_letter(read.slot(), offset) {
        Letter::NotOurs => return Passage::Send(None),
        Letter::Send => {
            return Passage::Send(Some(Box::new(DeadLetter {
                topic: topic.to_owned(),
                partition,
                offset,
            })));
        }
        Letter::Duplicate => return Passage::Answered,
        Letter::Superseded => {
            "the record is being read again after an aborted EOS window and comes back, so it is \
             not lost"
        }
        Letter::Repositioned => {
            "a seek or a revoke moved its partition, so the record is left to the new read \
             position"
        }
    };
    Passage::Refused(KafkaError::Publish(
        format!(
            "the dead letter of {topic}[{partition}] offset {offset} was not sent to {name:?}: \
             {why}"
        )
        .into(),
    ))
}

/// Decides what follows a dead letter the cluster refused: it is logged and let go.
pub(crate) fn refused(letter: &DeadLetter, name: &str, error: KafkaError) -> KafkaError {
    error!(
        target: "ruststream_rdkafka",
        topic = %letter.topic,
        partition = letter.partition,
        offset = letter.offset,
        dead_letter = %name,
        error = %error,
        "the cluster refused a dead letter",
    );
    error
}
