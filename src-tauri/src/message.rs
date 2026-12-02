use schemars::JsonSchema;
use serde::Serialize;

use crate::correlator::FetchMetadata;
use crate::decode::DecodedValue;

#[derive(Debug, Serialize, Clone, JsonSchema)]
pub struct KafkaHeader {
    pub key: String,
    pub value: String,
}

#[derive(Debug, Serialize, Clone, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct CapturedMessage {
    pub id: String,
    /// ISO-8601 timestamp.
    pub timestamp: String,
    pub topic: String,
    /// KIP-516 topic UUID. `None` on legacy wire formats (Produce/Fetch
    /// v0-12) or when the source frame did not carry one.
    pub topic_id: Option<String>,
    pub partition: i32,
    pub offset: i64,
    pub key: Option<String>,
    pub schema_name: Option<String>,
    /// Legacy magic-byte schema reference (`0x00 | u32_be id | …`).
    /// Present when the producer encoded with the payload-prefix
    /// wire format. Mutually exclusive with `schema_guid` in
    /// practice.
    pub schema_id: Option<u32>,
    /// Header-based schema reference (Confluent CP 8.1.1+). 16-byte
    /// GUID (UUID 8-4-4-4-12 hex) extracted from the
    /// `__value_schema_id` Kafka record header. Resolved via the
    /// registry's `GET /schemas/guids/{guid}` endpoint.
    pub schema_guid: Option<String>,
    /// Confluent schema kind label ("AVRO" / "JSON" / "PROTOBUF").
    /// `None` until the resolver task has answered (or when no
    /// registry is configured).
    pub schema_kind: Option<String>,
    /// Total of `key_size` + `value_size`. The label "size" historically
    /// meant just the value bytes; we keep the field name for backward
    /// compatibility with downstream consumers (filter DSL, MCP) but
    /// redefine it here to "what the user thinks of as message size" =
    /// key + value. Wire framing (varints, attrs, header k/v lengths)
    /// is not included — useful but rarely actionable in debug.
    pub size_bytes: usize,
    /// Raw bytes in the record key (0 when null/absent).
    pub key_size: usize,
    /// Raw bytes in the record value (0 when null/absent).
    pub value_size: usize,
    pub headers: Vec<KafkaHeader>,
    pub payload: DecodedValue,
    /// Raw bytes rendered as space-separated hex.
    pub raw_hex: String,
    /// Authoritative value bytes retained once in the backend ring.
    /// Hex mirrors are materialized only on detail/MCP inspection.
    #[serde(skip)]
    #[schemars(skip)]
    pub raw_bytes: Vec<u8>,
    /// Approximate Fetch response that brought this message — populated
    /// when the consumer was created against the Kapture-patched
    /// librdkafka and the proto correlator is wired in.
    pub fetch: Option<FetchMetadata>,
    /// Opaque identifier for the protocol channel that carried this
    /// record. In proxy mode it's the per-TCP-connection id (truncated
    /// to i32). In client (rdkafka) mode it's the librdkafka `broker_id`
    /// resolved via the `FetchMetadata` correlator. `None` when neither
    /// path could supply a value.
    pub connection_id: Option<i32>,
}

impl CapturedMessage {
    pub fn materialize_detail(&mut self) {
        if self.raw_hex.is_empty() && !self.raw_bytes.is_empty() {
            self.raw_hex = crate::decode::render_hex(&self.raw_bytes);
        }
        if let DecodedValue::Bytes { hex, .. } = &mut self.payload {
            if hex.is_empty() && !self.raw_bytes.is_empty() {
                *hex = hex::encode(&self.raw_bytes);
            }
        }
    }

    /// Approximate retained heap footprint, including the expanded hex
    /// strings and decoded tree. This deliberately uses allocation
    /// capacities, not just Kafka payload bytes: the ring's memory cap
    /// should describe what Kapture keeps alive.
    #[must_use]
    pub fn estimated_storage_bytes(&self) -> usize {
        let string_bytes = self
            .id
            .capacity()
            .saturating_add(self.timestamp.capacity())
            .saturating_add(self.topic.capacity())
            .saturating_add(self.topic_id.as_ref().map_or(0, String::capacity))
            .saturating_add(self.key.as_ref().map_or(0, String::capacity))
            .saturating_add(self.schema_name.as_ref().map_or(0, String::capacity))
            .saturating_add(self.schema_guid.as_ref().map_or(0, String::capacity))
            .saturating_add(self.schema_kind.as_ref().map_or(0, String::capacity))
            .saturating_add(self.raw_hex.capacity())
            .saturating_add(self.raw_bytes.capacity())
            .saturating_add(
                self.fetch
                    .as_ref()
                    .map_or(0, |fetch| fetch.api_name.capacity()),
            );
        let headers_bytes = self
            .headers
            .capacity()
            .saturating_mul(std::mem::size_of::<KafkaHeader>())
            .saturating_add(self.headers.iter().fold(0usize, |total, header| {
                total
                    .saturating_add(header.key.capacity())
                    .saturating_add(header.value.capacity())
            }));
        std::mem::size_of::<Self>()
            .saturating_add(string_bytes)
            .saturating_add(headers_bytes)
            .saturating_add(self.payload.estimated_heap_bytes())
            // Synthetic/test messages may not materialize their payload.
            // Never account less than the raw Kafka bytes they represent.
            .max(self.size_bytes)
    }
}

/// Lightweight projection of `CapturedMessage` that goes over the live
/// `kapture:messages` event. Strips `payload`, `raw_hex`, and
/// `headers` — those carry the bulk of the bytes and the UI doesn't
/// need them to render the list row. The full message is fetched on
/// demand via `inspect_message_by_id` when the user selects a row, so
/// the live IPC path stays small even at 10 k+ msg/s.
///
/// Measured: a 4 KiB wire payload produces a 41 KiB `CapturedMessage`
/// JSON; the same as a summary lands at ~500 B. ~80× reduction.
#[derive(Debug, Serialize, Clone, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct MessageSummary {
    pub id: String,
    pub timestamp: String,
    pub topic: String,
    pub topic_id: Option<String>,
    pub partition: i32,
    pub offset: i64,
    /// Stringified key, truncated to a UI-friendly preview length.
    /// Full key is on the `CapturedMessage` (`inspect_message_by_id`).
    pub key: Option<String>,
    /// `true` when `key` is a cut preview of a longer key. A consumer
    /// must not compare the preview against `envelope.key`: it is not
    /// the key, and no equality built from it can match.
    pub key_truncated: bool,
    pub schema_name: Option<String>,
    pub schema_id: Option<u32>,
    pub schema_guid: Option<String>,
    pub schema_kind: Option<String>,
    pub size_bytes: usize,
    pub key_size: usize,
    pub value_size: usize,
    /// Number of headers; the keys + values come back via inspect.
    pub headers_count: usize,
    pub fetch: Option<FetchMetadata>,
    pub connection_id: Option<i32>,
}

impl MessageSummary {
    /// UI-friendly cap on the key preview. Long keys (UUIDs are fine
    /// at 36; binary keys can be much longer) are trimmed; the full
    /// value is one `inspect_message_by_id` away.
    const KEY_PREVIEW_MAX: usize = 128;

    #[must_use]
    pub fn from_full(m: &CapturedMessage) -> Self {
        let key_truncated = m
            .key
            .as_ref()
            .is_some_and(|k| k.len() > Self::KEY_PREVIEW_MAX);
        let key = m.key.as_ref().map(|k| {
            if k.len() <= Self::KEY_PREVIEW_MAX {
                k.clone()
            } else {
                let mut cut = Self::KEY_PREVIEW_MAX;
                while cut > 0 && !k.is_char_boundary(cut) {
                    cut -= 1;
                }
                format!("{}…", &k[..cut])
            }
        });
        Self {
            id: m.id.clone(),
            timestamp: m.timestamp.clone(),
            topic: m.topic.clone(),
            topic_id: m.topic_id.clone(),
            partition: m.partition,
            offset: m.offset,
            key,
            key_truncated,
            schema_name: m.schema_name.clone(),
            schema_id: m.schema_id,
            schema_guid: m.schema_guid.clone(),
            schema_kind: m.schema_kind.clone(),
            size_bytes: m.size_bytes,
            key_size: m.key_size,
            value_size: m.value_size,
            headers_count: m.headers.len(),
            fetch: m.fetch.clone(),
            connection_id: m.connection_id,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::decode::PrimitiveType;

    fn message_with_key(key: Option<&str>) -> CapturedMessage {
        CapturedMessage {
            id: "id".to_owned(),
            timestamp: "2026-05-05T12:00:00Z".to_owned(),
            topic: "orders".to_owned(),
            topic_id: None,
            partition: 0,
            offset: 0,
            key: key.map(ToOwned::to_owned),
            schema_name: None,
            schema_id: None,
            schema_guid: None,
            schema_kind: None,
            size_bytes: 0,
            key_size: key.map_or(0, str::len),
            value_size: 0,
            headers: Vec::new(),
            payload: DecodedValue::Primitive {
                ty: PrimitiveType::Null,
                value: String::new(),
            },
            raw_hex: String::new(),
            raw_bytes: Vec::new(),
            fetch: None,
            connection_id: None,
        }
    }

    #[test]
    fn summary_keeps_a_short_key_whole() {
        let key = "k".repeat(MessageSummary::KEY_PREVIEW_MAX);
        let summary = MessageSummary::from_full(&message_with_key(Some(&key)));
        assert_eq!(summary.key.as_deref(), Some(key.as_str()));
        assert!(!summary.key_truncated);
    }

    #[test]
    fn summary_flags_a_truncated_key() {
        let key = "k".repeat(MessageSummary::KEY_PREVIEW_MAX + 1);
        let summary = MessageSummary::from_full(&message_with_key(Some(&key)));
        let preview = format!("{}…", "k".repeat(MessageSummary::KEY_PREVIEW_MAX));
        assert_eq!(summary.key.as_deref(), Some(preview.as_str()));
        assert!(summary.key_truncated);
    }

    #[test]
    fn summary_of_a_null_key_is_not_truncated() {
        let summary = MessageSummary::from_full(&message_with_key(None));
        assert_eq!(summary.key, None);
        assert!(!summary.key_truncated);
    }

    #[test]
    fn summary_serializes_the_flag_in_camel_case() {
        let key = "k".repeat(MessageSummary::KEY_PREVIEW_MAX + 1);
        let summary = MessageSummary::from_full(&message_with_key(Some(&key)));
        let json = serde_json::to_value(&summary).unwrap_or_default();
        assert_eq!(
            json.get("keyTruncated"),
            Some(&serde_json::Value::Bool(true))
        );
    }
}
