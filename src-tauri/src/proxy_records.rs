//! Extract Kafka records out of Produce request bodies and Fetch
//! response bodies tapped by the proxy pump, and turn them into
//! `CapturedMessage` instances suitable for the Messages tab.
//!
//! Phase 1.5 of proxy mode: Wireshark-style capture only — never
//! mutates the wire bytes, never blocks the pump on parse errors. A
//! frame whose envelope can't be decoded yields nothing. Inside a
//! decoded frame, record batches are read one at a time: an unreadable
//! batch is skipped and counted, the batches around it are kept. The
//! forwarded frame is always the original.
//!
//! The `frame` slices fed to these functions are the codec's per-frame
//! output: i.e. the body bytes WITHOUT the 4-byte length prefix the
//! length-delimited codec already stripped on the read side. The
//! request/response header is still in the slice and gets decoded out
//! before reaching the typed message body.

use std::collections::HashMap;

use bytes::Bytes;
use chrono::{TimeZone, Utc};
use kafka_protocol::messages::{
    ApiKey, FetchResponse, ProduceRequest, ProduceResponse, RequestHeader, ResponseHeader,
};
use kafka_protocol::protocol::{Decodable, HeaderVersion};
use kafka_protocol::records::{Record, RecordBatchDecoder};
use uuid::Uuid;

use crate::correlator::FetchMetadata;
use crate::decode::decode_payload_lazy_bytes;
use crate::message::{CapturedMessage, KafkaHeader};
use crate::proto_event::{ProtoDirection, ProtoEvent};
use crate::proto_summary::produce_request_head;
use crate::proxy_topic_ids::TopicIdMap;
use crate::schema_registry::ConfluentEnvelope;

/// One Kafka record extracted from a Produce request or a Fetch
/// response. Topic + partition come from the surrounding wire envelope;
/// `offset` / `timestamp_ms` come from the record batch itself when
/// available (Fetch responses always have real offsets; Produce
/// requests always have `-1` because the broker hasn't assigned one
/// yet).
#[derive(Debug, Clone)]
pub struct ExtractedRecord {
    pub topic: String,
    /// KIP-516 topic UUID. `None` on v0-12 wire formats that didn't
    /// carry one, or when the wire field was nil. Surfaced in the UI
    /// envelope so users can correlate Produce/Fetch frames against the
    /// `topic_id` `KRaft` uses internally.
    pub topic_id: Option<String>,
    pub partition: i32,
    /// `-1` for Produce-side records — the broker assigns it.
    pub offset: i64,
    /// `0` if the record carries no timestamp (legacy / unset).
    pub timestamp_ms: i64,
    pub key: Option<Bytes>,
    pub value: Option<Bytes>,
    pub headers: Vec<(String, Option<Bytes>)>,
    /// Fetch response API version that brought this record. `None` for
    /// Produce-side records (sent by the client — no Fetch frame to
    /// link back to).
    pub fetch_api_version: Option<i16>,
    /// Correlation id of the originating Fetch response. `None` for
    /// Produce-side records.
    pub fetch_corr_id: Option<i32>,
    /// Per-TCP-connection id (truncated u64 → i32, mirrors the
    /// `ProtoFrame.connection_id` field) of the originating Fetch
    /// response. `None` for Produce-side records.
    pub fetch_connection_id: Option<i32>,
}

impl ExtractedRecord {
    #[must_use]
    pub fn retained_payload_bytes(&self) -> usize {
        self.key.as_ref().map_or(0, Bytes::len)
            + self.value.as_ref().map_or(0, Bytes::len)
            + self
                .headers
                .iter()
                .map(|(key, value)| key.len() + value.as_ref().map_or(0, Bytes::len))
                .sum::<usize>()
    }
}

#[derive(Debug)]
pub struct ExtractedProduceRequest {
    pub acks: i16,
    pub records: Vec<ExtractedRecord>,
    /// Records held by batches that could not be decoded. An
    /// observation loss: the caller reports it.
    pub unreadable_records: usize,
}

/// Records of one Fetch response, and what could not be read from it.
#[derive(Debug, Default)]
pub struct ExtractedFetchResponse {
    pub records: Vec<ExtractedRecord>,
    /// Same meaning as [`ExtractedProduceRequest::unreadable_records`].
    pub unreadable_records: usize,
}

/// Decode the Produce request body sitting in `frame` and pull every
/// record out. Returns an empty `Vec` when the request itself can't be
/// decoded — we never want a malformed Produce frame to bubble up and
/// kill the proxy pump.
///
/// `topic_ids` is consulted on Produce v13+ where the wire field shifted
/// from `Name` (string) to `TopicId` (UUID) per KIP-516 phase 2.
#[must_use]
#[cfg(test)]
pub fn extract_from_produce_request(
    version: i16,
    frame: &[u8],
    topic_ids: &TopicIdMap,
) -> Vec<ExtractedRecord> {
    extract_produce_request_bytes(version, Bytes::copy_from_slice(frame), topic_ids)
        .map_or_else(Vec::new, |request| request.records)
}

#[must_use]
pub fn extract_produce_request_bytes(
    version: i16,
    mut frame: Bytes,
    topic_ids: &TopicIdMap,
) -> Option<ExtractedProduceRequest> {
    let header_version = ProduceRequest::header_version(version);
    let _hdr = RequestHeader::decode(&mut frame, header_version).ok()?;
    let req = ProduceRequest::decode(&mut frame, version).ok()?;

    let mut out = Vec::new();
    let mut unreadable_records = 0usize;
    for topic in &req.topic_data {
        let topic_name = resolve_topic_name(
            version,
            &topic.name.0.to_string(),
            topic.topic_id,
            topic_ids,
        );
        let topic_id_str = uuid_or_none(topic.topic_id);
        for partition in &topic.partition_data {
            let Some(records_bytes) = &partition.records else {
                continue;
            };
            unreadable_records = unreadable_records.saturating_add(push_records(
                &topic_name,
                topic_id_str.as_deref(),
                partition.index,
                records_bytes.clone(),
                &mut out,
            ));
        }
    }
    Some(ExtractedProduceRequest {
        acks: req.acks,
        records: out,
        unreadable_records,
    })
}

/// `acks` of the Produce request sitting in `frame`, read from its
/// front: the request header, the nullable `transactional_id` (v3+),
/// then the field. Topics and records are never looked at, so the answer
/// does not depend on the rest of the body decoding.
#[must_use]
pub fn produce_request_acks(version: i16, mut frame: &[u8]) -> Option<i16> {
    RequestHeader::decode(&mut frame, ProduceRequest::header_version(version)).ok()?;
    produce_request_head(version, frame).map(|(_transactional, acks)| acks)
}

/// Decode the Fetch response body sitting in `frame` and pull every
/// record out. Same error semantics as `extract_from_produce_request`.
///
/// `topic_ids` is the cluster-wide `topic_id → name` map populated
/// from `MetadataResponse` traffic. Only consulted on Fetch v13+ where
/// the wire dropped the topic name in favour of a UUID.
///
/// `fetch_corr_id` and `fetch_connection_id` are stamped onto every
/// returned `ExtractedRecord` so the Messages tab can backlink each
/// record to the originating `ProtoFrame` (same `(connection_id,
/// corr_id)` pair as the response frame in the proto correlator's ring
/// buffer). Pass them straight from the `ProtoEvent` raised on the
/// pump's response side.
#[must_use]
#[cfg(test)]
pub fn extract_from_fetch_response(
    version: i16,
    frame: &[u8],
    topic_ids: &TopicIdMap,
    fetch_corr_id: i32,
    fetch_connection_id: i32,
) -> Vec<ExtractedRecord> {
    extract_from_fetch_response_bytes(
        version,
        Bytes::copy_from_slice(frame),
        topic_ids,
        fetch_corr_id,
        fetch_connection_id,
    )
    .map_or_else(Vec::new, |response| response.records)
}

#[must_use]
pub fn extract_from_fetch_response_bytes(
    version: i16,
    mut frame: Bytes,
    topic_ids: &TopicIdMap,
    fetch_corr_id: i32,
    fetch_connection_id: i32,
) -> Option<ExtractedFetchResponse> {
    // Fetch v0-v11: header v0 (no tagged fields). v12+: header v1.
    let header_version = ApiKey::Fetch.response_header_version(version);
    let _hdr = ResponseHeader::decode(&mut frame, header_version).ok()?;
    let resp = FetchResponse::decode(&mut frame, version).ok()?;

    let mut out = ExtractedFetchResponse::default();
    for topic in &resp.responses {
        let topic_name = resolve_topic_name(
            version,
            &topic.topic.0.to_string(),
            topic.topic_id,
            topic_ids,
        );
        let topic_id_str = uuid_or_none(topic.topic_id);
        for partition in &topic.partitions {
            let Some(records_bytes) = &partition.records else {
                continue;
            };
            if records_bytes.is_empty() {
                continue;
            }
            let unreadable = push_records_fetch(
                &topic_name,
                topic_id_str.as_deref(),
                partition.partition_index,
                records_bytes.clone(),
                version,
                fetch_corr_id,
                fetch_connection_id,
                &mut out.records,
            );
            out.unreadable_records = out.unreadable_records.saturating_add(unreadable);
        }
    }
    Some(out)
}

/// Parse a Produce response and return a map keyed by `(topic_name,
/// partition)` → `base_offset`. Used to back-fill the offsets on
/// records we extracted from the matching Produce *request*: there
/// the producer hasn't been told its assigned offset yet (it always
/// sends `base_offset = 0` on the wire), so the captured records
/// would otherwise show offset 0 in the UI. The broker's response
/// carries the truth — we correlate by `(connection, corr_id)`
/// upstream in `proxy.rs` and stamp the offset before pushing to the
/// ring buffer.
///
/// Failed partitions (`error_code != 0` or sentinel `-1` base offset)
/// are omitted; the caller leaves the record's offset at its
/// pre-existing value (0). On v13+ the wire carries `topic_id` only,
/// resolved via `topic_ids` the same way Fetch does.
#[must_use]
#[allow(dead_code)] // slice convenience retained for external/unit callers
pub fn extract_produce_offsets(
    version: i16,
    frame: &[u8],
    topic_ids: &TopicIdMap,
) -> HashMap<(String, i32), i64> {
    extract_produce_offsets_bytes(version, Bytes::copy_from_slice(frame), topic_ids)
        .unwrap_or_default()
}

#[must_use]
pub fn extract_produce_offsets_bytes(
    version: i16,
    mut frame: Bytes,
    topic_ids: &TopicIdMap,
) -> Option<HashMap<(String, i32), i64>> {
    let header_version = ApiKey::Produce.response_header_version(version);
    let _hdr = ResponseHeader::decode(&mut frame, header_version).ok()?;
    let resp = ProduceResponse::decode(&mut frame, version).ok()?;
    let mut out = HashMap::new();
    for topic in &resp.responses {
        let topic_name = resolve_topic_name(
            version,
            &topic.name.0.to_string(),
            topic.topic_id,
            topic_ids,
        );
        for partition in &topic.partition_responses {
            if partition.error_code == 0 && partition.base_offset >= 0 {
                out.insert((topic_name.clone(), partition.index), partition.base_offset);
            }
        }
    }
    Some(out)
}

/// Pick the best name we can: on v0..=v12 the wire carries it; on v13+
/// we consult `topic_ids`; if the lookup misses, we surface a visually
/// distinct placeholder so the Messages tab still groups by topic.
fn resolve_topic_name(
    version: i16,
    wire_name: &str,
    topic_id: Uuid,
    topic_ids: &TopicIdMap,
) -> String {
    if !wire_name.is_empty() {
        return wire_name.to_owned();
    }
    if let Some(name) = topic_ids.lookup(topic_id) {
        return name;
    }
    if topic_id.is_nil() {
        // Truly nothing to go on (very early Fetch versions, or a
        // malformed response). Empty string preserves prior behaviour.
        return String::new();
    }
    let _ = version; // version is kept in the signature for future hooks.
    format!("[topic-id {topic_id}]")
}

/// Confluent header-based schema reference (CP 8.1.1+).
/// `__value_schema_id` carries `version_byte | 16-byte GUID`; we
/// surface the GUID as a UUID 8-4-4-4-12 hex string. Returns `None`
/// when the header is absent or malformed (wrong length / no value
/// bytes). Key path (`__key_schema_id`) isn't surfaced today —
/// schema decoding targets the value here.
const HEADER_VALUE_SCHEMA_ID: &str = "__value_schema_id";
const HEADER_VALUE_LEN: usize = 17; // 1 byte version + 16 bytes GUID

fn extract_header_schema_guid(headers: &[(String, Option<Bytes>)]) -> Option<String> {
    let entry = headers.iter().find(|(k, _)| k == HEADER_VALUE_SCHEMA_ID)?;
    let bytes = entry.1.as_deref()?;
    if bytes.len() < HEADER_VALUE_LEN {
        return None;
    }
    // bytes[0] is the wire-format version byte; we ignore it for now
    // (CP currently emits 0). bytes[1..17] is the 16-byte GUID.
    let guid_bytes: &[u8; 16] = bytes[1..17].try_into().ok()?;
    Some(format_guid(guid_bytes))
}

fn format_guid(b: &[u8; 16]) -> String {
    format!(
        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7], b[8], b[9], b[10], b[11], b[12], b[13], b[14], b[15]
    )
}

/// Render a UUID for the UI envelope. `None` for the nil UUID
/// (placeholder used by v0-12 wire formats that don't carry one), so
/// the `LayerTree` can hide the field instead of showing all-zeros.
fn uuid_or_none(topic_id: Uuid) -> Option<String> {
    if topic_id.is_nil() {
        None
    } else {
        Some(topic_id.to_string())
    }
}

/// Size of the `baseOffset: i64 | batchLength: i32` prefix that opens a
/// record batch. A legacy (magic 0/1) message-set entry opens the same
/// way, so the prefix frames both.
const BATCH_PREFIX_LEN: usize = 12;
const BATCH_LENGTH_OFFSET: usize = 8;
const BATCH_MAGIC_OFFSET: usize = 16;
const BATCH_RECORD_COUNT_OFFSET: usize = 57;
/// Smallest `batchLength` an entry can declare: a legacy message with
/// neither key nor value, and a v2 batch reduced to its header.
const MIN_LEGACY_ENTRY_LENGTH: usize = 14;
const MIN_V2_BATCH_LENGTH: usize = 49;

/// Walk the record batches of one partition and hand every decoded
/// record to `push`. Returns how many records were lost to batches that
/// could not be decoded.
///
/// Batches are framed and decoded one at a time, so one bad batch does
/// not take its neighbours with it:
///  * a v2 batch that fails to decode (CRC mismatch, unknown codec) is
///    skipped and counted; the walk goes on with the next one;
///  * a legacy (magic 0/1) or unknown-format entry is skipped without
///    being decoded, and counted as one record;
///  * a tail shorter than the batch it announces is not a loss. A broker
///    bounds a partition's slice in bytes, so a Fetch response usually
///    ends inside a batch that the client ignores and fetches again;
///  * a length no entry can have (negative, or below the smallest entry
///    of its format) leaves nothing to frame on: the walk stops and one
///    loss is counted. Stepping over it would mean one bogus "entry"
///    every 12 bytes of whatever follows.
fn decode_batches(mut record_set: Bytes, mut push: impl FnMut(Record)) -> usize {
    let mut unreadable = 0usize;
    while record_set.len() >= BATCH_PREFIX_LEN {
        let declared = i32::from_be_bytes([
            record_set[BATCH_LENGTH_OFFSET],
            record_set[BATCH_LENGTH_OFFSET + 1],
            record_set[BATCH_LENGTH_OFFSET + 2],
            record_set[BATCH_LENGTH_OFFSET + 3],
        ]);
        let Some(batch_length) = usize::try_from(declared)
            .ok()
            .filter(|length| *length >= MIN_LEGACY_ENTRY_LENGTH)
        else {
            return unreadable.saturating_add(1);
        };
        let frame_len = BATCH_PREFIX_LEN.saturating_add(batch_length);
        if record_set.len() < frame_len {
            break;
        }
        let mut batch = record_set.split_to(frame_len);
        if batch[BATCH_MAGIC_OFFSET] != 2 {
            unreadable = unreadable.saturating_add(1);
            continue;
        }
        if batch_length < MIN_V2_BATCH_LENGTH {
            return unreadable.saturating_add(1);
        }
        let held = declared_record_count(&batch);
        match RecordBatchDecoder::decode(&mut batch) {
            Ok(set) => set.records.into_iter().for_each(&mut push),
            Err(_) => unreadable = unreadable.saturating_add(held),
        }
    }
    unreadable
}

/// How many records an unreadable v2 batch stood for: the `recordCount`
/// of its header, at least one. Capped by the batch size so a corrupt
/// count cannot inflate the loss counter.
fn declared_record_count(batch: &[u8]) -> usize {
    let declared = batch
        .get(BATCH_RECORD_COUNT_OFFSET..BATCH_RECORD_COUNT_OFFSET + 4)
        .and_then(|count| <[u8; 4]>::try_from(count).ok())
        .and_then(|count| usize::try_from(i32::from_be_bytes(count)).ok())
        .unwrap_or(1);
    declared.min(batch.len()).max(1)
}

/// Push the records of one Produce partition onto `out`; returns the
/// number of records lost to unreadable batches (see [`decode_batches`]).
/// `fetch_*` fields are all `None` because there is no Fetch frame to
/// backlink to.
fn push_records(
    topic: &str,
    topic_id: Option<&str>,
    partition: i32,
    records_bytes: Bytes,
    out: &mut Vec<ExtractedRecord>,
) -> usize {
    decode_batches(records_bytes, |rec| {
        let headers = rec
            .headers
            .into_iter()
            .map(|(k, v)| (k.to_string(), v))
            .collect();
        out.push(ExtractedRecord {
            topic: topic.to_owned(),
            topic_id: topic_id.map(ToOwned::to_owned),
            partition,
            offset: rec.offset,
            timestamp_ms: rec.timestamp,
            key: rec.key,
            value: rec.value,
            headers,
            fetch_api_version: None,
            fetch_corr_id: None,
            fetch_connection_id: None,
        });
    })
}

/// Fetch-side variant: stamps the originating Fetch frame's coordinates
/// onto every record so the UI can backlink Messages → Protocol.
#[allow(clippy::too_many_arguments)]
fn push_records_fetch(
    topic: &str,
    topic_id: Option<&str>,
    partition: i32,
    records_bytes: Bytes,
    fetch_api_version: i16,
    fetch_corr_id: i32,
    fetch_connection_id: i32,
    out: &mut Vec<ExtractedRecord>,
) -> usize {
    decode_batches(records_bytes, |rec| {
        let headers = rec
            .headers
            .into_iter()
            .map(|(k, v)| (k.to_string(), v))
            .collect();
        out.push(ExtractedRecord {
            topic: topic.to_owned(),
            topic_id: topic_id.map(ToOwned::to_owned),
            partition,
            offset: rec.offset,
            timestamp_ms: rec.timestamp,
            key: rec.key,
            value: rec.value,
            headers,
            fetch_api_version: Some(fetch_api_version),
            fetch_corr_id: Some(fetch_corr_id),
            fetch_connection_id: Some(fetch_connection_id),
        });
    })
}

/// Build a `CapturedMessage` from one `ExtractedRecord`. The `conn_id`
/// is forwarded into `CapturedMessage::connection_id` so the Messages
/// tab can group records by which proxy TCP connection carried them.
/// The id is a fresh v4 UUID.
#[must_use]
pub fn extracted_to_captured(rec: ExtractedRecord, conn_id: u64) -> CapturedMessage {
    let value_bytes: Option<&[u8]> = rec.value.as_deref();
    let key = rec
        .key
        .as_deref()
        .and_then(|bytes| std::str::from_utf8(bytes).ok().map(ToOwned::to_owned));
    let raw_bytes = value_bytes.map_or_else(Vec::new, <[u8]>::to_vec);
    let key_size = rec.key.as_deref().map_or(0, <[u8]>::len);
    let value_size = value_bytes.map_or(0, <[u8]>::len);
    let size_bytes = key_size + value_size;
    // Confluent Schema Registry, two wire formats:
    //   - Header-based (CP 8.1.1+): `__value_schema_id` header
    //     carries `version_byte | 16-byte GUID`. Detect first; the
    //     header path leaves the value bytes untouched (no envelope
    //     to strip on decode).
    //   - Legacy magic-byte: `0x00 | u32_be schema_id | payload`.
    //     Fall back when no header is present.
    // We surface the reference (id or guid) so the inspector shows
    // it even when the registry isn't connected. Name resolution is
    // wired through `schema_resolver`.
    let schema_guid = extract_header_schema_guid(&rec.headers);
    let schema_id = if schema_guid.is_some() {
        None
    } else {
        value_bytes
            .and_then(ConfluentEnvelope::try_parse)
            .map(|env| env.schema_id)
    };
    let timestamp = if rec.timestamp_ms > 0 {
        Utc.timestamp_millis_opt(rec.timestamp_ms)
            .single()
            .map_or_else(
                || Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
                |dt| dt.to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
            )
    } else {
        Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
    };

    let headers = rec
        .headers
        .into_iter()
        .map(|(k, v)| KafkaHeader {
            key: k,
            value: v
                .as_deref()
                .and_then(|bytes| std::str::from_utf8(bytes).ok().map(ToOwned::to_owned))
                .unwrap_or_default(),
        })
        .collect();

    // Truncate u64 → i32 the same way `build_proto_event` does so the
    // `connection_id` on the ProtoFrame and on the CapturedMessage
    // line up for the same TCP connection. The mask bounds the result
    // to 0..=i32::MAX, so the try_from cannot fail in practice.
    let connection_id = i32::try_from(conn_id & 0x7FFF_FFFF).unwrap_or(i32::MAX);

    // Fetch-side records carry a backlink to the originating Fetch
    // protocol frame so the Messages tab can switch to the Protocol
    // tab and select that frame. We populate the existing
    // `FetchMetadata` field used by the (now-removed-soon) rdkafka
    // path so the UI doesn't need a parallel field. `response_size`
    // and `rtt_ms` aren't measured here — the proto frame itself has
    // them; setting `0` / `0.0` keeps the row compact and the
    // backlink is the only thing the UI actually consumes from this.
    let fetch = match (
        rec.fetch_api_version,
        rec.fetch_corr_id,
        rec.fetch_connection_id,
    ) {
        (Some(api_version), Some(corr_id), Some(fetch_conn_id)) => Some(FetchMetadata {
            api_key: 1,
            // FetchMetadata is only ever stamped from Fetch *responses* —
            // the correlator skips Send frames in `record_event`.
            api_name: ProtoEvent::api_name_with_direction(1, ProtoDirection::Recv),
            api_version: i32::from(api_version),
            connection_id: fetch_conn_id,
            corr_id,
            response_size: 0,
            rtt_ms: 0.0,
        }),
        _ => None,
    };

    CapturedMessage {
        id: Uuid::new_v4().to_string(),
        timestamp,
        topic: rec.topic,
        topic_id: rec.topic_id,
        partition: rec.partition,
        offset: rec.offset,
        key,
        schema_name: None,
        schema_id,
        schema_guid,
        schema_kind: None,
        size_bytes,
        key_size,
        value_size,
        headers,
        payload: decode_payload_lazy_bytes(value_bytes),
        raw_hex: String::new(),
        raw_bytes,
        fetch,
        connection_id: Some(connection_id),
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    use bytes::BytesMut;
    use kafka_protocol::indexmap::IndexMap;
    use kafka_protocol::messages::fetch_response::{FetchableTopicResponse, PartitionData};
    use kafka_protocol::messages::produce_request::{PartitionProduceData, TopicProduceData};
    use kafka_protocol::messages::{
        ApiKey, FetchResponse, ProduceRequest, RequestHeader, ResponseHeader, TopicName,
        TransactionalId,
    };
    use kafka_protocol::protocol::{Encodable, HeaderVersion, StrBytes};
    use kafka_protocol::records::{
        Compression, Record, RecordBatchEncoder, RecordEncodeOptions, TimestampType,
    };

    fn make_record(offset: i64, key: &[u8], value: &[u8]) -> Record {
        Record {
            transactional: false,
            control: false,
            partition_leader_epoch: 0,
            producer_id: -1,
            producer_epoch: -1,
            timestamp_type: TimestampType::Creation,
            offset,
            sequence: i32::try_from(offset).unwrap_or(0),
            timestamp: 1_700_000_000_000,
            key: Some(Bytes::copy_from_slice(key)),
            value: Some(Bytes::copy_from_slice(value)),
            headers: IndexMap::new(),
        }
    }

    fn encode_record_batch(records: &[Record]) -> Bytes {
        let mut buf = BytesMut::new();
        let opts = RecordEncodeOptions {
            version: 2,
            compression: Compression::None,
        };
        RecordBatchEncoder::encode(&mut buf, records.iter(), &opts).unwrap();
        buf.freeze()
    }

    fn build_produce_request_bytes(
        version: i16,
        topic: &str,
        partition_records: &[(i32, Vec<Record>)],
    ) -> Vec<u8> {
        let mut req = ProduceRequest::default();
        req.transactional_id = None;
        req.acks = -1;
        req.timeout_ms = 30_000;
        let mut topic_data = TopicProduceData::default();
        topic_data.name = TopicName(StrBytes::from_string(topic.to_owned()));
        topic_data.partition_data = partition_records
            .iter()
            .map(|(idx, records)| {
                let mut p = PartitionProduceData::default();
                p.index = *idx;
                p.records = Some(encode_record_batch(records));
                p
            })
            .collect();
        req.topic_data = vec![topic_data];

        let mut out = BytesMut::new();
        let header_version = ProduceRequest::header_version(version);
        let mut header = RequestHeader::default();
        header.request_api_key = ApiKey::Produce as i16;
        header.request_api_version = version;
        header.correlation_id = 7;
        header.client_id = Some(StrBytes::from_static_str("test"));
        header.encode(&mut out, header_version).unwrap();
        req.encode(&mut out, version).unwrap();
        out.to_vec()
    }

    fn build_fetch_response_bytes_v13(
        version: i16,
        topic_id: Uuid,
        partition: i32,
        records: &[Record],
    ) -> Vec<u8> {
        let mut resp = FetchResponse::default();
        resp.throttle_time_ms = 0;
        resp.error_code = 0;
        resp.session_id = 0;
        let mut topic_resp = FetchableTopicResponse::default();
        // v13+ leaves `topic` empty on the wire; only topic_id is sent.
        topic_resp.topic = TopicName(StrBytes::from_static_str(""));
        topic_resp.topic_id = topic_id;
        let mut p = PartitionData::default();
        p.partition_index = partition;
        p.error_code = 0;
        p.high_watermark = i64::try_from(records.len()).unwrap_or(0);
        p.last_stable_offset = p.high_watermark;
        p.log_start_offset = 0;
        p.records = Some(encode_record_batch(records));
        topic_resp.partitions = vec![p];
        resp.responses = vec![topic_resp];

        let header_version = ApiKey::Fetch.response_header_version(version);
        let mut out = BytesMut::new();
        ResponseHeader::default()
            .encode(&mut out, header_version)
            .unwrap();
        resp.encode(&mut out, version).unwrap();
        out.to_vec()
    }

    fn build_fetch_response_bytes(
        version: i16,
        topic: &str,
        partition: i32,
        records: &[Record],
    ) -> Vec<u8> {
        let mut resp = FetchResponse::default();
        resp.throttle_time_ms = 0;
        resp.error_code = 0;
        resp.session_id = 0;
        let mut topic_resp = FetchableTopicResponse::default();
        topic_resp.topic = TopicName(StrBytes::from_string(topic.to_owned()));
        let mut p = PartitionData::default();
        p.partition_index = partition;
        p.error_code = 0;
        p.high_watermark = i64::try_from(records.len()).unwrap_or(0);
        p.last_stable_offset = p.high_watermark;
        p.log_start_offset = 0;
        p.records = Some(encode_record_batch(records));
        topic_resp.partitions = vec![p];
        resp.responses = vec![topic_resp];

        let header_version = ApiKey::Fetch.response_header_version(version);
        let mut out = BytesMut::new();
        ResponseHeader::default()
            .encode(&mut out, header_version)
            .unwrap();
        resp.encode(&mut out, version).unwrap();
        out.to_vec()
    }

    #[test]
    fn extract_from_produce_request_returns_records_per_topic_partition() {
        let p0_records = vec![
            make_record(0, b"k0", b"v0"),
            make_record(1, b"k1", b"v1"),
            make_record(2, b"k2", b"v2"),
        ];
        let p1_records = vec![
            make_record(0, b"k3", b"v3"),
            make_record(1, b"k4", b"v4"),
            make_record(2, b"k5", b"v5"),
        ];
        let bytes =
            build_produce_request_bytes(9, "records-test", &[(0, p0_records), (1, p1_records)]);

        let topic_ids = TopicIdMap::new();
        let extracted = extract_from_produce_request(9, &bytes, &topic_ids);
        assert_eq!(extracted.len(), 6);
        let p0: Vec<_> = extracted.iter().filter(|r| r.partition == 0).collect();
        let p1: Vec<_> = extracted.iter().filter(|r| r.partition == 1).collect();
        assert_eq!(p0.len(), 3);
        assert_eq!(p1.len(), 3);
        assert_eq!(p0[0].topic, "records-test");
        assert_eq!(p0[0].key.as_deref(), Some(&b"k0"[..]));
        assert_eq!(p0[0].value.as_deref(), Some(&b"v0"[..]));
        assert_eq!(p1[2].key.as_deref(), Some(&b"k5"[..]));
    }

    #[test]
    fn extract_from_fetch_response_returns_records() {
        let records: Vec<_> = (0u8..5)
            .map(|i| make_record(i64::from(i), &[b'k', b'0' + i], &[b'v', b'0' + i]))
            .collect();
        // Fetch v13+ replaces the topic-name field with topic_id (UUID)
        // so the topic-name surfaced from a v13 response would be empty.
        // We use v12 here: last version where the topic name is on the
        // wire. The proxy still works on v13 — it just emits records
        // with an empty topic field.
        let bytes = build_fetch_response_bytes(12, "records-test", 0, &records);
        // v12 carries the topic name on the wire; the topic_id_map is
        // unused on this path. Pass an empty one to prove that.
        let topic_ids = TopicIdMap::new();
        let extracted = extract_from_fetch_response(12, &bytes, &topic_ids, 555, 7);
        assert_eq!(extracted.len(), 5);
        for (i, rec) in extracted.iter().enumerate() {
            assert_eq!(rec.topic, "records-test");
            assert_eq!(rec.partition, 0);
            assert_eq!(rec.offset, i64::try_from(i).unwrap());
            assert_eq!(rec.fetch_corr_id, Some(555));
            assert_eq!(rec.fetch_connection_id, Some(7));
            assert_eq!(rec.fetch_api_version, Some(12));
        }
    }

    #[test]
    fn extract_from_fetch_response_v13_resolves_topic_name_from_map() {
        // Fetch v13 omits the topic name; the extractor must consult the
        // topic_id_map to surface the actual name.
        let records: Vec<_> = (0u8..3)
            .map(|i| make_record(i64::from(i), &[b'k', b'0' + i], &[b'v', b'0' + i]))
            .collect();
        let id = Uuid::from_u128(0x1111_2222_3333_4444_5555_6666_7777_8888);
        let bytes = build_fetch_response_bytes_v13(13, id, 0, &records);

        let topic_ids = TopicIdMap::new();
        topic_ids.record(id, "records-test".to_owned());

        let extracted = extract_from_fetch_response(13, &bytes, &topic_ids, 0, 0);
        assert_eq!(extracted.len(), 3);
        for rec in &extracted {
            assert_eq!(rec.topic, "records-test");
            assert_eq!(rec.partition, 0);
        }
    }

    #[test]
    fn extract_from_fetch_response_v13_unresolved_topic_id_uses_placeholder() {
        let records = vec![make_record(0, b"k", b"v")];
        let id = Uuid::from_u128(0xAAAA_BBBB_CCCC_DDDD_EEEE_FFFF_0000_1111);
        let bytes = build_fetch_response_bytes_v13(13, id, 0, &records);

        // Empty map — id was never observed.
        let topic_ids = TopicIdMap::new();
        let extracted = extract_from_fetch_response(13, &bytes, &topic_ids, 0, 0);
        assert_eq!(extracted.len(), 1);
        let expected = format!("[topic-id {id}]");
        assert_eq!(extracted[0].topic, expected);
    }

    #[test]
    fn extract_from_produce_request_handles_missing_records() {
        // ProduceRequest with one topic-partition whose records field is None.
        let mut req = ProduceRequest::default();
        req.transactional_id = None;
        req.acks = -1;
        req.timeout_ms = 30_000;
        let mut t = TopicProduceData::default();
        t.name = TopicName(StrBytes::from_string("missing".to_owned()));
        let mut p = PartitionProduceData::default();
        p.index = 0;
        p.records = None;
        t.partition_data = vec![p];
        req.topic_data = vec![t];

        let version = 9_i16;
        let mut out = BytesMut::new();
        let header_version = ProduceRequest::header_version(version);
        let mut header = RequestHeader::default();
        header.request_api_key = ApiKey::Produce as i16;
        header.request_api_version = version;
        header.correlation_id = 1;
        header.client_id = Some(StrBytes::from_static_str("t"));
        header.encode(&mut out, header_version).unwrap();
        req.encode(&mut out, version).unwrap();

        let topic_ids = TopicIdMap::new();
        let extracted = extract_from_produce_request(version, &out, &topic_ids);
        assert!(extracted.is_empty());
    }

    #[test]
    fn extract_garbage_returns_empty() {
        // Must not panic on bogus input.
        let topic_ids = TopicIdMap::new();
        assert!(extract_from_produce_request(9, &[0u8; 4], &topic_ids).is_empty());
        assert!(extract_from_fetch_response(13, &[0u8; 4], &topic_ids, 0, 0).is_empty());
        assert!(extract_from_produce_request(9, &[], &topic_ids).is_empty());
        assert!(extract_from_fetch_response(13, &[], &topic_ids, 0, 0).is_empty());
    }

    #[test]
    fn extracted_to_captured_preserves_offset_and_headers() {
        let headers = vec![
            ("h1".to_owned(), Some(Bytes::from_static(b"v1"))),
            ("h2".to_owned(), None),
        ];
        let rec = ExtractedRecord {
            topic: "t".to_owned(),
            topic_id: None,
            partition: 7,
            offset: 42,
            timestamp_ms: 1_700_000_000_000,
            key: Some(Bytes::from_static(b"my-key")),
            value: Some(Bytes::from_static(b"\"hello\"")),
            headers,
            fetch_api_version: None,
            fetch_corr_id: None,
            fetch_connection_id: None,
        };
        let captured = extracted_to_captured(rec, 99);
        assert_eq!(captured.topic, "t");
        assert_eq!(captured.partition, 7);
        assert_eq!(captured.offset, 42);
        assert_eq!(captured.key.as_deref(), Some("my-key"));
        // size_bytes = key_size + value_size; "my-key" (6) + value (7) = 13.
        assert_eq!(captured.key_size, 6);
        assert_eq!(captured.value_size, 7);
        assert_eq!(captured.size_bytes, 13);
        assert_eq!(captured.headers.len(), 2);
        assert_eq!(captured.headers[0].key, "h1");
        assert_eq!(captured.headers[0].value, "v1");
        assert_eq!(captured.headers[1].key, "h2");
        assert_eq!(captured.headers[1].value, "");
        assert!(captured.fetch.is_none());
        assert!(!captured.id.is_empty());
        assert!(!captured.timestamp.is_empty());
    }

    #[test]
    fn extracted_to_captured_populates_fetch_backlink() {
        let rec = ExtractedRecord {
            topic: "t".to_owned(),
            topic_id: None,
            partition: 0,
            offset: 1,
            timestamp_ms: 0,
            key: None,
            value: Some(Bytes::from_static(b"hi")),
            headers: vec![],
            fetch_api_version: Some(16),
            fetch_corr_id: Some(123),
            fetch_connection_id: Some(42),
        };
        let captured = extracted_to_captured(rec, 42);
        let fetch = captured.fetch.unwrap();
        assert_eq!(fetch.api_key, 1);
        assert_eq!(fetch.api_name, "FetchResponse");
        assert_eq!(fetch.api_version, 16);
        assert_eq!(fetch.corr_id, 123);
        assert_eq!(fetch.connection_id, 42);
        // CapturedMessage.connection_id always reflects the proxy
        // connection regardless of fetch backlink.
        assert_eq!(captured.connection_id, Some(42));
    }

    /// End-to-end pump test: drive a real `ProduceRequest v9` (with one
    /// topic, one partition, two records) through `run_pump_with_rewrite`
    /// and assert the `record_sink` received both records.
    #[tokio::test]
    async fn pump_extracts_records_from_produce_request_to_sink() {
        use std::sync::Arc;

        use bytes::Bytes;
        use futures::{SinkExt, StreamExt};
        use parking_lot::Mutex as PMutex;
        use tokio::io::AsyncWriteExt;
        use tokio::net::{TcpListener, TcpStream};

        use crate::proxy::{
            framed_kafka, run_pump_with_rewrite, BrokerMap, ConnectionId, CorrelationMap,
        };
        use crate::proxy_handle::RecordSink;
        use crate::proxy_provisioner::BrokerProvisioner;

        // Fake upstream: drains one frame and replies with a stub
        // (4-byte corr_id, then a single zero byte) so the pump's
        // response side has something to forward.
        let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_addr = upstream.local_addr().unwrap();
        let upstream_task = tokio::spawn(async move {
            let (sock, _) = upstream.accept().await.unwrap();
            let mut framed = framed_kafka(sock);
            let _req = framed.next().await.unwrap().unwrap();
            let mut reply = BytesMut::new();
            reply.extend_from_slice(&7i32.to_be_bytes());
            reply.extend_from_slice(&[0u8]);
            framed.send(reply.freeze()).await.unwrap();
        });

        let client_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client_addr = client_listener.local_addr().unwrap();
        let upstream_target = upstream_addr.to_string();

        let correlator = Arc::new(crate::correlator::ProtoCorrelator::new());
        let corr_map = Arc::new(CorrelationMap::default());
        let broker_map = Arc::new(BrokerMap::new());
        let provisioner: Arc<dyn BrokerProvisioner> = broker_map;

        let captured: Arc<PMutex<Vec<CapturedMessage>>> = Arc::new(PMutex::new(Vec::new()));
        let captured_for_sink = Arc::clone(&captured);
        let sink: RecordSink = Arc::new(move |msg: CapturedMessage| {
            captured_for_sink.lock().push(msg);
        });

        let topic_id_map = Arc::new(TopicIdMap::new());
        let pump_task = tokio::spawn(async move {
            let (client_sock, _) = client_listener.accept().await.unwrap();
            let upstream_sock = TcpStream::connect(upstream_target).await.unwrap();
            run_pump_with_rewrite(
                ConnectionId(42),
                0,
                framed_kafka(client_sock),
                upstream_sock,
                correlator,
                corr_map,
                provisioner,
                sink,
                topic_id_map,
            )
            .await
            .unwrap();
        });

        // Build a Produce v9 request with one topic / one partition /
        // two records.
        let records = vec![
            Record {
                transactional: false,
                control: false,
                partition_leader_epoch: 0,
                producer_id: -1,
                producer_epoch: -1,
                timestamp_type: TimestampType::Creation,
                offset: 0,
                sequence: 0,
                timestamp: 1_700_000_000_000,
                key: Some(Bytes::from_static(b"k0")),
                value: Some(Bytes::from_static(b"v0")),
                headers: IndexMap::new(),
            },
            Record {
                transactional: false,
                control: false,
                partition_leader_epoch: 0,
                producer_id: -1,
                producer_epoch: -1,
                timestamp_type: TimestampType::Creation,
                offset: 1,
                sequence: 1,
                timestamp: 1_700_000_000_001,
                key: Some(Bytes::from_static(b"k1")),
                value: Some(Bytes::from_static(b"v1")),
                headers: IndexMap::new(),
            },
        ];
        let frame_body = build_produce_request_bytes(9, "pump-test", &[(0, records)]);

        let mut client = TcpStream::connect(client_addr).await.unwrap();
        let len = u32::try_from(frame_body.len()).unwrap();
        client.write_all(&len.to_be_bytes()).await.unwrap();
        client.write_all(&frame_body).await.unwrap();

        upstream_task.await.unwrap();
        // Drain the upstream reply so the pump's response-side select
        // arm observes the frame and (for non-Fetch) just forwards it.
        let mut framed_client = framed_kafka(client);
        let _ = framed_client.next().await;

        // Give the sink a tick to flush.
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;

        let snap = captured.lock().clone();
        assert_eq!(snap.len(), 2, "expected 2 records, got {snap:?}");
        for (i, msg) in snap.iter().enumerate() {
            assert_eq!(msg.topic, "pump-test");
            assert_eq!(msg.partition, 0);
            assert_eq!(msg.key.as_deref(), Some(if i == 0 { "k0" } else { "k1" }));
        }

        pump_task.abort();
    }

    /// Produce v9 request body (header included, no length prefix)
    /// carrying one record set per `(topic, record_set)` entry, all on
    /// partition 0.
    fn build_multi_topic_produce_request(corr_id: i32, topics: &[(&str, Bytes)]) -> Vec<u8> {
        let mut req = ProduceRequest::default();
        req.acks = -1;
        req.timeout_ms = 30_000;
        req.topic_data = topics
            .iter()
            .map(|(topic, record_set)| {
                let mut p = PartitionProduceData::default();
                p.index = 0;
                p.records = Some(record_set.clone());
                let mut t = TopicProduceData::default();
                t.name = TopicName(StrBytes::from_string((*topic).to_owned()));
                t.partition_data = vec![p];
                t
            })
            .collect();
        let mut out = BytesMut::new();
        let mut header = RequestHeader::default();
        header.request_api_key = ApiKey::Produce as i16;
        header.request_api_version = 9;
        header.correlation_id = corr_id;
        header.client_id = Some(StrBytes::from_static_str("test"));
        header
            .encode(&mut out, ProduceRequest::header_version(9))
            .unwrap();
        req.encode(&mut out, 9).unwrap();
        out.to_vec()
    }

    /// Produce v9 response body (header included) acknowledging partition
    /// 0 of each topic at the given base offset.
    fn build_produce_response(corr_id: i32, base_offsets: &[(&str, i64)]) -> Bytes {
        use kafka_protocol::messages::produce_response::{
            PartitionProduceResponse, TopicProduceResponse,
        };

        let mut resp = ProduceResponse::default();
        resp.responses = base_offsets
            .iter()
            .map(|(topic, base_offset)| {
                let mut p = PartitionProduceResponse::default();
                p.index = 0;
                p.base_offset = *base_offset;
                let mut t = TopicProduceResponse::default();
                t.name = TopicName(StrBytes::from_string((*topic).to_owned()));
                t.partition_responses = vec![p];
                t
            })
            .collect();
        let mut out = BytesMut::new();
        let mut header = ResponseHeader::default();
        header.correlation_id = corr_id;
        header
            .encode(&mut out, ApiKey::Produce.response_header_version(9))
            .unwrap();
        resp.encode(&mut out, 9).unwrap();
        out.freeze()
    }

    /// Send `request` through `run_pump_with_rewrite` to a fake broker
    /// that answers with `reply`; return the sink's content once it
    /// holds `expected` records.
    async fn exchange_through_pump(
        correlator: std::sync::Arc<crate::correlator::ProtoCorrelator>,
        request: Vec<u8>,
        reply: Bytes,
        expected: usize,
    ) -> Vec<CapturedMessage> {
        use std::sync::Arc;

        use futures::{SinkExt, StreamExt};
        use parking_lot::Mutex as PMutex;
        use tokio::io::AsyncWriteExt;
        use tokio::net::{TcpListener, TcpStream};

        use crate::proxy::{
            framed_kafka, run_pump_with_rewrite, BrokerMap, ConnectionId, CorrelationMap,
        };
        use crate::proxy_handle::RecordSink;
        use crate::proxy_provisioner::BrokerProvisioner;

        let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_addr = upstream.local_addr().unwrap();
        let upstream_task = tokio::spawn(async move {
            let (sock, _) = upstream.accept().await.unwrap();
            let mut framed = framed_kafka(sock);
            let _req = framed.next().await.unwrap().unwrap();
            framed.send(reply).await.unwrap();
        });

        let client_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client_addr = client_listener.local_addr().unwrap();
        let captured: Arc<PMutex<Vec<CapturedMessage>>> = Arc::new(PMutex::new(Vec::new()));
        let captured_for_sink = Arc::clone(&captured);
        let sink: RecordSink = Arc::new(move |msg: CapturedMessage| {
            captured_for_sink.lock().push(msg);
        });
        let provisioner: Arc<dyn BrokerProvisioner> = Arc::new(BrokerMap::new());
        let pump_task = tokio::spawn(async move {
            let (client_sock, _) = client_listener.accept().await.unwrap();
            let upstream_sock = TcpStream::connect(upstream_addr).await.unwrap();
            let _ = run_pump_with_rewrite(
                ConnectionId(42),
                0,
                framed_kafka(client_sock),
                upstream_sock,
                correlator,
                Arc::new(CorrelationMap::default()),
                provisioner,
                sink,
                Arc::new(TopicIdMap::new()),
            )
            .await;
        });

        let mut client = TcpStream::connect(client_addr).await.unwrap();
        let len = u32::try_from(request.len()).unwrap();
        client.write_all(&len.to_be_bytes()).await.unwrap();
        client.write_all(&request).await.unwrap();
        upstream_task.await.unwrap();
        // Records are emitted right after the response is forwarded.
        let mut framed_client = framed_kafka(client);
        let _ = framed_client.next().await;
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while captured.lock().len() < expected {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        pump_task.abort();
        let records = captured.lock().clone();
        records
    }

    /// Fetch v12 response body (header included) whose single partition
    /// carries `record_set` verbatim.
    fn build_fetch_response_with_record_set(record_set: Bytes) -> Vec<u8> {
        let mut p = PartitionData::default();
        p.partition_index = 0;
        p.high_watermark = 100;
        p.last_stable_offset = 100;
        p.records = Some(record_set);
        let mut topic_resp = FetchableTopicResponse::default();
        topic_resp.topic = TopicName(StrBytes::from_static_str("backlog"));
        topic_resp.partitions = vec![p];
        let mut resp = FetchResponse::default();
        resp.responses = vec![topic_resp];
        let mut out = BytesMut::new();
        ResponseHeader::default()
            .encode(&mut out, ApiKey::Fetch.response_header_version(12))
            .unwrap();
        resp.encode(&mut out, 12).unwrap();
        out.to_vec()
    }

    fn concat(parts: &[&[u8]]) -> Bytes {
        Bytes::from(parts.concat())
    }

    /// Offsets extracted from a Fetch response carrying `record_set`,
    /// and the number of records reported unreadable.
    fn fetched(record_set: Bytes) -> (Vec<i64>, usize) {
        let bytes = build_fetch_response_with_record_set(record_set);
        let response =
            extract_from_fetch_response_bytes(12, Bytes::from(bytes), &TopicIdMap::new(), 1, 1)
                .unwrap();
        let offsets = response.records.iter().map(|r| r.offset).collect();
        (offsets, response.unreadable_records)
    }

    /// One v2 batch of two records (offsets 1 and 2) that fails its CRC.
    fn corrupt_batch() -> Vec<u8> {
        let mut batch =
            encode_record_batch(&[make_record(1, b"k1", b"v1"), make_record(2, b"k2", b"v2")])
                .to_vec();
        *batch.last_mut().unwrap() ^= 0xFF;
        batch
    }

    /// A broker bounds a partition's record set in bytes, not in batches:
    /// the slice usually ends inside a batch, which clients ignore and
    /// fetch again. The complete batches in front of it are extracted,
    /// and the cut tail is not a loss.
    #[test]
    fn fetch_keeps_the_complete_batches_in_front_of_a_cut_one() {
        let first =
            encode_record_batch(&[make_record(0, b"k0", b"v0"), make_record(1, b"k1", b"v1")]);
        let second = encode_record_batch(&[make_record(2, b"k2", b"v2")]);
        let cut = encode_record_batch(&[make_record(3, b"k3", b"v3")]);

        // Control: without the cut tail both batches come out.
        assert_eq!(fetched(concat(&[&first, &second])), (vec![0, 1, 2], 0));
        for kept in [cut.len() / 2, 11, 1] {
            assert_eq!(
                fetched(concat(&[&first, &second, &cut[..kept]])),
                (vec![0, 1, 2], 0),
                "tail of {kept} byte(s)"
            );
        }
    }

    /// A batch that fails its CRC is skipped and its records counted;
    /// the batches around it are still extracted.
    #[test]
    fn fetch_keeps_the_batches_around_an_unreadable_one() {
        let first = encode_record_batch(&[make_record(0, b"k0", b"v0")]);
        let last = encode_record_batch(&[make_record(3, b"k3", b"v3")]);

        assert_eq!(
            fetched(concat(&[&first, &corrupt_batch(), &last])),
            (vec![0, 3], 2)
        );
    }

    /// A legacy (magic 1) message-set entry is not decoded: it counts as
    /// one lost record and the v2 batches around it are kept.
    #[test]
    fn fetch_skips_a_legacy_message_set_entry() {
        let first = encode_record_batch(&[make_record(0, b"k0", b"v0")]);
        let mut legacy = Vec::new();
        legacy.extend_from_slice(&1i64.to_be_bytes()); // offset
        legacy.extend_from_slice(&24i32.to_be_bytes()); // message size
        legacy.extend_from_slice(&0u32.to_be_bytes()); // crc
        legacy.extend_from_slice(&[1, 0]); // magic 1, attributes
        legacy.extend_from_slice(&1_700_000_000_000i64.to_be_bytes()); // timestamp
        legacy.extend_from_slice(&(-1i32).to_be_bytes()); // null key
        legacy.extend_from_slice(&2i32.to_be_bytes());
        legacy.extend_from_slice(b"v1");
        let last = encode_record_batch(&[make_record(2, b"k2", b"v2")]);

        assert_eq!(fetched(concat(&[&first, &legacy, &last])), (vec![0, 2], 1));
    }

    /// With a negative batch length there is no next batch to find: the
    /// walk stops there, keeps what it had, and counts one loss.
    #[test]
    fn fetch_stops_at_a_negative_batch_length() {
        let first = encode_record_batch(&[make_record(0, b"k0", b"v0")]);
        let mut broken = encode_record_batch(&[make_record(1, b"k1", b"v1")]).to_vec();
        broken[8..12].copy_from_slice(&(-1i32).to_be_bytes());
        let last = encode_record_batch(&[make_record(2, b"k2", b"v2")]);

        assert_eq!(fetched(concat(&[&first, &broken, &last])), (vec![0], 1));
    }

    /// A zero-filled entry declaring `batch_length` bytes after its
    /// 12-byte prefix, with `magic` where an entry that long keeps it.
    fn stub_entry(batch_length: usize, magic: u8) -> Vec<u8> {
        let mut entry = vec![0u8; 12 + batch_length];
        entry[8..12].copy_from_slice(&i32::try_from(batch_length).unwrap().to_be_bytes());
        if let Some(byte) = entry.get_mut(16) {
            *byte = magic;
        }
        entry
    }

    /// A record set of zeros declares a batch of length 0, over and
    /// over. It is one unreadable thing, not one per 12 bytes.
    #[test]
    fn zeroed_record_set_is_a_single_loss() {
        for len in [12, 300, 1024 * 1024] {
            assert_eq!(
                fetched(Bytes::from(vec![0u8; len])),
                (vec![], 1),
                "{len} zero bytes"
            );
        }
    }

    /// No entry is shorter than a legacy message without key or value
    /// (14 bytes after the prefix). A smaller length is not a frame to
    /// step over: the walk stops there, like on a negative one. From 14
    /// on, a legacy entry is stepped over and the next batch is read.
    #[test]
    fn walk_stops_at_a_length_below_the_smallest_entry() {
        let first = encode_record_batch(&[make_record(0, b"k0", b"v0")]);
        let last = encode_record_batch(&[make_record(2, b"k2", b"v2")]);
        for batch_length in 0..=40 {
            let expected = if batch_length < 14 {
                (vec![0], 1)
            } else {
                (vec![0, 2], 1)
            };
            assert_eq!(
                fetched(concat(&[&first, &stub_entry(batch_length, 0), &last])),
                expected,
                "legacy entry of length {batch_length}"
            );
        }
    }

    /// A v2 batch is never shorter than its header (49 bytes after the
    /// prefix): below that the walk stops; from there on the batch is
    /// decoded, found unreadable, and stepped over.
    #[test]
    fn walk_stops_at_a_v2_batch_shorter_than_its_header() {
        let first = encode_record_batch(&[make_record(0, b"k0", b"v0")]);
        let last = encode_record_batch(&[make_record(2, b"k2", b"v2")]);
        let valid_len = last.len() - 12;
        for batch_length in 14..=valid_len {
            let expected = if batch_length < 49 {
                (vec![0], 1)
            } else {
                (vec![0, 2], 1)
            };
            assert_eq!(
                fetched(concat(&[&first, &stub_entry(batch_length, 2), &last])),
                expected,
                "v2 batch of length {batch_length}"
            );
        }
    }

    /// An entry of a format this decoder does not know is stepped over
    /// like a legacy one.
    #[test]
    fn walk_steps_over_an_entry_of_unknown_magic() {
        let first = encode_record_batch(&[make_record(0, b"k0", b"v0")]);
        let last = encode_record_batch(&[make_record(2, b"k2", b"v2")]);
        assert_eq!(
            fetched(concat(&[&first, &stub_entry(30, 9), &last])),
            (vec![0, 2], 1)
        );
    }

    /// The loss of an unreadable batch is its header's record count, but
    /// never more than the batch could hold.
    #[test]
    fn unreadable_batch_with_an_absurd_record_count_is_capped() {
        let mut batch = corrupt_batch();
        batch[57..61].copy_from_slice(&i32::MAX.to_be_bytes());
        let batch_len = batch.len();

        let (offsets, unreadable) = fetched(Bytes::from(batch));
        assert!(offsets.is_empty());
        assert_eq!(unreadable, batch_len);
    }

    /// Produce side, same rule: the unreadable batch of one partition is
    /// counted, the other partition's records are kept.
    #[test]
    fn produce_keeps_the_readable_partitions_and_counts_the_unreadable_batch() {
        let good = encode_record_batch(&[make_record(0, b"k0", b"v0")]);
        let bytes = build_multi_topic_produce_request(
            7,
            &[("orders", Bytes::from(corrupt_batch())), ("payments", good)],
        );

        let request =
            extract_produce_request_bytes(9, Bytes::from(bytes), &TopicIdMap::new()).unwrap();
        let topics: Vec<&str> = request.records.iter().map(|r| r.topic.as_str()).collect();
        assert_eq!(topics, vec!["payments"]);
        assert_eq!(request.unreadable_records, 2);
    }

    /// The pump reports unreadable batches as record-extraction drops,
    /// for a Fetch response and for a Produce request.
    #[tokio::test]
    async fn pump_counts_unreadable_batches_as_extraction_drops() {
        use std::sync::Arc;

        use crate::correlator::ProtoCorrelator;

        // Fetch v12 request, corr_id 0, null client id.
        let mut fetch_request = Vec::new();
        fetch_request.extend_from_slice(&1i16.to_be_bytes());
        fetch_request.extend_from_slice(&12i16.to_be_bytes());
        fetch_request.extend_from_slice(&0i32.to_be_bytes());
        fetch_request.extend_from_slice(&(-1i16).to_be_bytes());
        let first = encode_record_batch(&[make_record(0, b"k0", b"v0")]);
        let fetch_reply = build_fetch_response_with_record_set(concat(&[&first, &corrupt_batch()]));
        let correlator = Arc::new(ProtoCorrelator::new());
        let captured = exchange_through_pump(
            Arc::clone(&correlator),
            fetch_request,
            Bytes::from(fetch_reply),
            1,
        )
        .await;
        assert_eq!(captured.len(), 1);
        assert_eq!(correlator.record_extraction_drops(), 2);

        let produce_request = build_multi_topic_produce_request(
            7,
            &[
                ("orders", Bytes::from(corrupt_batch())),
                ("payments", first),
            ],
        );
        let produce_reply = build_produce_response(7, &[("orders", 100), ("payments", 500)]);
        let correlator = Arc::new(ProtoCorrelator::new());
        let captured =
            exchange_through_pump(Arc::clone(&correlator), produce_request, produce_reply, 1).await;
        assert_eq!(captured.len(), 1);
        assert_eq!(correlator.record_extraction_drops(), 2);
    }

    /// `acks` is read the same for every Produce version the vendored
    /// crate encodes, with and without a transactional id.
    #[test]
    fn produce_request_acks_reads_every_encodable_version() {
        for version in 3..=13 {
            for transactional_id in [None, Some("txn-1")] {
                for acks in [0, 1, -1] {
                    let mut req = ProduceRequest::default();
                    req.transactional_id =
                        transactional_id.map(|id| TransactionalId(StrBytes::from_static_str(id)));
                    req.acks = acks;
                    req.timeout_ms = 30_000;
                    let mut header = RequestHeader::default();
                    header.request_api_key = ApiKey::Produce as i16;
                    header.request_api_version = version;
                    header.correlation_id = 7;
                    header.client_id = Some(StrBytes::from_static_str("test"));
                    let mut out = BytesMut::new();
                    header
                        .encode(&mut out, ProduceRequest::header_version(version))
                        .unwrap();
                    req.encode(&mut out, version).unwrap();

                    assert_eq!(
                        produce_request_acks(version, &out),
                        Some(acks),
                        "Produce v{version} transactional_id={transactional_id:?}"
                    );
                }
            }
        }
    }

    /// A frame that ends before `acks` has no answer.
    #[test]
    fn produce_request_acks_is_none_for_a_frame_cut_before_the_field() {
        let mut req = ProduceRequest::default();
        req.transactional_id = Some(TransactionalId(StrBytes::from_static_str("txn-1")));
        let mut header = RequestHeader::default();
        header.request_api_key = ApiKey::Produce as i16;
        header.request_api_version = 9;
        header.client_id = Some(StrBytes::from_static_str("test"));
        let mut out = BytesMut::new();
        header
            .encode(&mut out, ProduceRequest::header_version(9))
            .unwrap();
        let header_len = out.len();
        req.encode(&mut out, 9).unwrap();

        // Header, then the 6 bytes of the compact transactional id.
        let acks_end = header_len + 6 + 2;
        assert_eq!(produce_request_acks(9, &out[..acks_end]), Some(0));
        for cut in 0..acks_end {
            assert_eq!(produce_request_acks(9, &out[..cut]), None, "cut at {cut}");
        }
    }

    /// One Produce request, two topics, both on partition 0: each topic's
    /// records are numbered from that topic's own base offset.
    #[tokio::test]
    async fn pump_backfills_produce_offsets_per_topic_partition() {
        let batch = |count: u8| -> Bytes {
            let records: Vec<Record> = (0..count)
                .map(|i| make_record(i64::from(i), &[b'k', b'0' + i], b"v"))
                .collect();
            encode_record_batch(&records)
        };
        let request =
            build_multi_topic_produce_request(7, &[("orders", batch(3)), ("payments", batch(2))]);
        let reply = build_produce_response(7, &[("orders", 100), ("payments", 500)]);

        let correlator = std::sync::Arc::new(crate::correlator::ProtoCorrelator::new());
        let captured = exchange_through_pump(correlator, request, reply, 5).await;
        let offsets_of = |topic: &str| -> Vec<i64> {
            captured
                .iter()
                .filter(|m| m.topic == topic)
                .map(|m| m.offset)
                .collect()
        };
        assert_eq!(offsets_of("orders"), vec![100, 101, 102]);
        assert_eq!(offsets_of("payments"), vec![500, 501]);
    }
}
