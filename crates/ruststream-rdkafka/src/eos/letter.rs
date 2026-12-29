//! Whether a publish on behalf of a delivery to the dead-letter topic of its subscription
//! leaves.

use ruststream::HeaderMap;
use tracing::{error, info};

use super::{EOS_SOURCE_HEADER, decode_source};
use crate::broker::ConnState;
use crate::error::KafkaError;
use crate::tracker::Letter;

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
