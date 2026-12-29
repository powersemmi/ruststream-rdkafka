//! Conversions between rdkafka message data and `RustStream` types.

use bytes::Bytes;
use rdkafka::message::{Header, OwnedHeaders};
use ruststream::{HeaderMap, Str};

use crate::eos::EOS_SOURCE_HEADER;
use crate::message::PARTITION_KEY_HEADER;
use crate::record::HeldRecord;

/// Collects a delivery's native headers, plus its native record key surfaced as
/// [`PARTITION_KEY_HEADER`], into `RustStream` headers.
///
/// The key header always mirrors the native record key: a same-named wire header from a
/// foreign producer is skipped even when the record is keyless, so `key()` never reports a key
/// Kafka did not partition by. Null-valued wire headers arrive with an empty value (presence
/// preserved; core headers have no null representation).
pub(crate) fn headers_from_message(record: &HeldRecord) -> HeaderMap {
    let mut headers = HeaderMap::new();
    if let Some(native) = record.headers() {
        for header in native.iter() {
            if header.key.eq_ignore_ascii_case(PARTITION_KEY_HEADER) {
                continue;
            }
            let value = header.value.map_or_else(Bytes::new, Bytes::copy_from_slice);
            headers.insert(header.key, value);
        }
    }
    if let Some(key) = record.key() {
        headers.insert(
            Str::from_static(PARTITION_KEY_HEADER),
            Bytes::copy_from_slice(key),
        );
    }
    headers
}

/// The outgoing record parts split from `RustStream` headers: the native wire headers and the
/// record key.
/// Whether a header of the framework's map travels as a Kafka wire header: the partition key
/// becomes the record's own key instead, and the exactly-once source coordinates never leave the
/// process.
#[inline]
pub(crate) fn rides_the_wire(name: &str) -> bool {
    !name.eq_ignore_ascii_case(PARTITION_KEY_HEADER)
        && !name.eq_ignore_ascii_case(EOS_SOURCE_HEADER)
}

#[derive(Debug)]
pub(crate) struct PublishParts {
    pub(crate) headers: Option<OwnedHeaders>,
    pub(crate) key: Option<Bytes>,
    /// Whether the headers carry a delivery's source
    /// ([`EOS_SOURCE_HEADER`](crate::eos::EOS_SOURCE_HEADER)).
    pub(crate) source: bool,
}

/// Splits outgoing headers into native Kafka headers and the record key.
///
/// [`PARTITION_KEY_HEADER`] becomes the native record key (so Kafka partitions by it) and is not
/// duplicated as a wire header. Consuming through this crate reconstructs the key header from the
/// record. Where the record goes when it carries no key is a per-record setting
/// ([`KafkaOptions`](crate::KafkaOptions)), not a header.
pub(crate) fn headers_for_publish(headers: &HeaderMap) -> PublishParts {
    // The map owns its values by reference count, so the key travels out of it rather than
    // being copied out.
    let key = headers.get_shared(PARTITION_KEY_HEADER);
    // The native list is opened on the first wire header: librdkafka allocates it, so a record
    // with no wire header (every reply, unless a transform stamps one) allocates none.
    let mut native: Option<OwnedHeaders> = None;
    let mut source = false;
    for (name, value) in headers.iter() {
        if !rides_the_wire(name) {
            source |= name.eq_ignore_ascii_case(EOS_SOURCE_HEADER);
            continue;
        }
        let list = native
            .take()
            .unwrap_or_else(|| OwnedHeaders::new_with_capacity(headers.len()));
        native = Some(list.insert(Header {
            key: name,
            value: Some(value),
        }));
    }
    PublishParts {
        headers: native,
        key,
        source,
    }
}

#[cfg(test)]
mod tests {
    use rdkafka::message::Headers as _;

    use super::*;

    #[test]
    fn publish_split_maps_key_and_skips_its_header() {
        let mut headers = HeaderMap::new();
        headers.insert("content-type", "application/json");
        headers.insert(PARTITION_KEY_HEADER, "order-1");

        let parts = headers_for_publish(&headers);
        assert_eq!(parts.key.as_deref(), Some(b"order-1".as_slice()));
        let native = parts.headers.expect("one wire header expected");
        assert_eq!(native.count(), 1);
        assert_eq!(native.get(0).key, "content-type");
    }

    #[test]
    fn publish_split_without_headers_is_empty() {
        let parts = headers_for_publish(&HeaderMap::new());
        assert!(parts.headers.is_none());
        assert!(parts.key.is_none());
    }
}
