//! Correlate raw `ProtoEvent`s emitted by the patched librdkafka with
//! the application-level messages they bring.
//!
//! The current implementation keeps the latest `Fetch` response seen on
//! each broker and a single "global latest" pointer. When a
//! `CapturedMessage` is built, we look up the global latest as an
//! approximation — sufficient for single-broker dev clusters and a
//! useful first pass for multi-broker production. Sharper
//! partition→broker mapping (via `Metadata` responses or rdkafka's
//! metadata API) is future work.
//!
//! Thread model: the trampoline in `proto_hook` runs on the librdkafka
//! broker thread and calls [`ProtoCorrelator::record_event`]
//! **synchronously** before returning. Because the same broker thread
//! then continues parsing the Fetch response and dispatching messages
//! to the consumer queue, by the time `consumer.recv()` returns a
//! message the correlator has already absorbed the corresponding RECV
//! event — there is no async race.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

use parking_lot::{Mutex, RwLock};
use schemars::JsonSchema;
use serde::Serialize;
use uuid::Uuid;

use crate::anti_patterns::{AntiPatternsFold, AntiPatternsSnapshot, DetectorConfig};
use crate::proto_decode;
use crate::proto_event::{ProtoDirection, ProtoEvent};
use crate::proto_summary::{self, FrameSummary};
use crate::proxy_topic_ids::TopicIdMap;
use crate::session_stats::{SessionFold, SessionStats};

const FETCH_API_KEY: i32 = 1;
/// Count and retained-heap caps for protocol history. The byte cap is
/// essential: even though captured payloads are retained only once and
/// expanded lazily, decoded summaries and per-frame metadata still have
/// a real retained cost.
const PROTO_FRAMES_CAPACITY: usize = 5000;
const PROTO_FRAMES_BYTE_CAPACITY: usize = 128 * 1024 * 1024;
const ANALYZER_QUEUE_CAPACITY: usize = 1024;

#[derive(Debug, Clone, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct FetchMetadata {
    /// API key — always `1` (Fetch) today, kept for forward-compat.
    pub api_key: i32,
    pub api_name: String,
    pub api_version: i32,
    pub connection_id: i32,
    pub corr_id: i32,
    pub response_size: usize,
    pub rtt_ms: f64,
}

/// Lightweight projection of `ProtoFrame`.
///
/// Everything needed to draw the Protocol list row, plus the typed
/// `summary` projection used by the Session Activity tab. Excludes
/// `payload_hex` and `decoded` so the 1 Hz poll doesn't ship MB of
/// data to the renderer when the ring buffer is full of large Fetch
/// responses. The summary is bounded (a few hundred bytes worst case
/// — list of topic names) and well worth shipping eagerly: it's what
/// lets the frontend aggregate session-level stats without a second
/// round-trip per frame.
#[derive(Debug, Clone, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ProtoFrameSummary {
    pub id: String,
    pub timestamp: String,
    pub direction: ProtoDirection,
    pub api_key: i32,
    pub api_name: String,
    pub api_version: i32,
    pub connection_id: i32,
    /// Local listener port that owned the pump emitting this frame.
    /// Lets the frontend aggregate send/recv counters per broker.
    pub local_port: u16,
    pub corr_id: i32,
    /// `client.id` from the request header; requests only.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub client_id: Option<String>,
    pub size: usize,
    pub captured: usize,
    pub rtt_ms: f64,
    pub capture_lag_ms: f64,
    /// Observation-to-analyzer delay, including external-agent queueing.
    pub analysis_lag_ms: f64,
    /// Typed structured projection of the decoded body for the APIs
    /// the Session Activity tab cares about. `None` when the api isn't
    /// projected, when the bytes were truncated past the body, or when
    /// the body decode failed.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub summary: Option<FrameSummary>,
    /// Set when the proxy accepted the client TCP but couldn't reach
    /// upstream when the frame arrived. The frame is forwarded only if
    /// upstream comes back while the client is still connected; its
    /// response then follows as usual. UI renders the row in error state.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub frame_error: Option<String>,
}

#[derive(Debug, Clone, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ProtoFramesDelta {
    pub frames: Vec<ProtoFrameSummary>,
    /// True when the cursor was absent/evicted and the frontend must
    /// replace its list rather than append.
    pub reset: bool,
    /// Last frame returned (or the unchanged input cursor when there
    /// was no delta). Feed this into the next poll.
    pub next_cursor: Option<String>,
}

#[derive(Debug, Clone, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct DecodedBodyResult {
    pub id: String,
    pub decoded_json: Option<serde_json::Value>,
}

impl From<&ProtoFrame> for ProtoFrameSummary {
    fn from(f: &ProtoFrame) -> Self {
        Self {
            id: f.id.clone(),
            timestamp: f.timestamp.clone(),
            direction: f.direction,
            api_key: f.api_key,
            api_name: f.api_name.clone(),
            api_version: f.api_version,
            connection_id: f.connection_id,
            local_port: f.local_port,
            corr_id: f.corr_id,
            client_id: f.client_id.clone(),
            size: f.size,
            captured: f.captured,
            rtt_ms: f.rtt_ms,
            capture_lag_ms: f.capture_lag_ms,
            analysis_lag_ms: f.analysis_lag_ms,
            summary: f.summary.clone(),
            frame_error: f.frame_error.clone(),
        }
    }
}

/// One observed Kafka protocol frame. Either a request (Send) or a
/// response (Recv); pairing happens at view time on the frontend
/// (group by `corrId`+`connectionId`). RTT is broker-side measurement,
/// only meaningful on Recv.
#[derive(Debug, Clone, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ProtoFrame {
    pub id: String,
    /// RFC 3339 / ISO 8601 (UTC). Microsecond precision.
    pub timestamp: String,
    pub direction: ProtoDirection,
    pub api_key: i32,
    pub api_name: String,
    pub api_version: i32,
    pub connection_id: i32,
    /// Local TCP listener port that owned the pump that recorded this
    /// frame. Stamped at emission time so that closed-connection
    /// frames retain their broker attribution in the ring buffer.
    pub local_port: u16,
    pub corr_id: i32,
    /// `client.id` from the request header. Requests only: responses
    /// don't carry it on the wire.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub client_id: Option<String>,
    /// True wire size (request size on Send, response size on Recv).
    pub size: usize,
    /// Bytes captured for inspection — this is `≤ size` because the
    /// proto-hook caps the per-frame capture at 64 KiB to bound memory
    /// pressure on the broker thread.
    pub captured: usize,
    /// Round-trip time in milliseconds. Only meaningful on `Recv`.
    pub rtt_ms: f64,
    /// Capture-to-Rust delay. Zero for the in-process proxy path.
    pub capture_lag_ms: f64,
    /// Capture-to-analysis delay. Includes bounded analyzer queueing and,
    /// for external taps, the agent-writer delay above.
    pub analysis_lag_ms: f64,
    /// Set when the proxy accepted the client TCP but couldn't reach
    /// upstream when the frame was read off the client side. The frame
    /// is forwarded only if upstream comes back while the client is
    /// still connected. The string is the upstream-connect error reason
    /// (`Connection refused`, `dns lookup failed`, …). The frontend
    /// renders the row + detail in error state so the user can still
    /// see what the client was trying to send and how it retried.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub frame_error: Option<String>,
    /// Lowercase hex of the captured prefix. Empty when `captured == 0`.
    /// Materialized only on detail/MCP inspection.
    pub payload_hex: String,
    /// Authoritative captured prefix retained once in the backend ring.
    /// It is deliberately excluded from IPC; `payload_hex` is the
    /// serialized detail representation.
    #[serde(skip)]
    #[schemars(skip)]
    pub raw_payload: Vec<u8>,
    /// Typed JSON of the decoded request/response body. The Kapture
    /// fork of `kafka-protocol` derives `serde::Serialize` on every
    /// message struct; this is the result of `serde_json::to_value`.
    /// Newtype wrappers like `GroupId` and `TopicName` flatten
    /// transparently to strings; `unknown_tagged_fields` surface as
    /// JSON objects keyed by tag id. `None` for APIs we don't decode
    /// yet, when the bytes are truncated past the body, or when the
    /// header parse fails.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub decoded_json: Option<serde_json::Value>,
    /// Narrow typed projection driving the Session Activity tab —
    /// see [`crate::proto_summary`]. Subset of `decoded_json` for the
    /// few APIs we aggregate; lets the frontend fold without walking
    /// the full body.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub summary: Option<FrameSummary>,
}

impl ProtoFrame {
    /// Materialize the heavyweight inspector fields on a detached
    /// frame. The ring itself keeps only `raw_payload` + the bounded
    /// typed summary, so polling and long captures never retain both
    /// bytes, hex and a full decoded tree for every frame.
    pub fn materialize_detail(&mut self) {
        if self.payload_hex.is_empty() && !self.raw_payload.is_empty() {
            self.payload_hex = hex::encode(&self.raw_payload);
        }
        if self.decoded_json.is_none() && !self.raw_payload.is_empty() {
            let api_version = i16::try_from(self.api_version).unwrap_or(0);
            self.decoded_json = proto_decode::decode_frame(
                self.api_key,
                api_version,
                self.direction,
                &self.raw_payload,
            );
        }
    }

    pub(crate) fn decoded_body(&self) -> Option<serde_json::Value> {
        if self.raw_payload.is_empty() {
            return None;
        }
        let api_version = i16::try_from(self.api_version).unwrap_or(0);
        proto_decode::decode_frame(self.api_key, api_version, self.direction, &self.raw_payload)
    }

    #[must_use]
    pub fn estimated_storage_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
            .saturating_add(self.id.capacity())
            .saturating_add(self.timestamp.capacity())
            .saturating_add(self.api_name.capacity())
            .saturating_add(self.frame_error.as_ref().map_or(0, String::capacity))
            .saturating_add(self.payload_hex.capacity())
            .saturating_add(self.raw_payload.capacity())
            .saturating_add(
                self.decoded_json
                    .as_ref()
                    .map_or(0, estimated_json_heap_bytes),
            )
            .saturating_add(self.summary.as_ref().map_or(0, serialized_size))
    }
}

fn estimated_json_heap_bytes(value: &serde_json::Value) -> usize {
    match value {
        serde_json::Value::Null | serde_json::Value::Bool(_) | serde_json::Value::Number(_) => 0,
        serde_json::Value::String(value) => value.capacity(),
        serde_json::Value::Array(values) => values
            .capacity()
            .saturating_mul(std::mem::size_of::<serde_json::Value>())
            .saturating_add(values.iter().fold(0usize, |total, value| {
                total.saturating_add(estimated_json_heap_bytes(value))
            })),
        serde_json::Value::Object(values) => values.iter().fold(0usize, |total, (key, value)| {
            total
                .saturating_add(std::mem::size_of::<String>())
                .saturating_add(std::mem::size_of::<serde_json::Value>())
                .saturating_add(key.capacity())
                .saturating_add(estimated_json_heap_bytes(value))
        }),
    }
}

fn serialized_size<T: Serialize>(value: &T) -> usize {
    struct Counter(usize);
    impl std::io::Write for Counter {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0 = self.0.saturating_add(bytes.len());
            Ok(bytes.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    let mut counter = Counter(0);
    let _ = serde_json::to_writer(&mut counter, value);
    counter.0
}

#[derive(Debug, Default)]
struct FrameRing {
    items: VecDeque<ProtoFrame>,
    bytes: usize,
    evictions: u64,
    oversized_drops: u64,
}

impl FrameRing {
    fn push(&mut self, frame: ProtoFrame) {
        let incoming = frame.estimated_storage_bytes();
        if incoming > PROTO_FRAMES_BYTE_CAPACITY {
            self.oversized_drops = self.oversized_drops.saturating_add(1);
            return;
        }
        while self.items.len() >= PROTO_FRAMES_CAPACITY
            || self.bytes.saturating_add(incoming) > PROTO_FRAMES_BYTE_CAPACITY
        {
            let Some(victim) = self.items.pop_front() else {
                break;
            };
            self.bytes = self.bytes.saturating_sub(victim.estimated_storage_bytes());
            self.evictions = self.evictions.saturating_add(1);
        }
        self.bytes = self.bytes.saturating_add(incoming);
        self.items.push_back(frame);
    }

    fn clear(&mut self) {
        self.items.clear();
        self.bytes = 0;
    }
}

#[derive(Debug, Default)]
pub struct ProtoCorrelator {
    state: RwLock<CorrelatorState>,
    /// Separately locked so the wire-frame ring buffer doesn't contend
    /// with the (much hotter) `FetchMetadata` correlator state.
    frames: Mutex<FrameRing>,
    /// Incremental session aggregate. Folded once per event so it
    /// survives ring eviction — the user gets a stable view of "this
    /// client is librdkafka 2.3.0; topics seen are X, Y; groups
    /// active are A, B" even after the originating frames scrolled
    /// out of `frames`.
    session: Mutex<SessionFold>,
    /// Anti-pattern detectors — folded next to `session` and
    /// surfaced to the Expert tab. Same eviction-survival logic.
    anti_patterns: Mutex<AntiPatternsFold>,
    /// Lazily created single-consumer analyzer queue. Proxy/JVM I/O
    /// tasks only copy the bounded prefix and `try_send`; JSON decode,
    /// summary extraction, hex rendering, and folds happen here.
    analyzer_tx: OnceLock<tokio::sync::mpsc::Sender<ProtoEvent>>,
    analyzer_drops: AtomicU64,
    analyzer_pending: AtomicU64,
    /// Protocol frames fully folded by the analyzer. Unlike the bounded
    /// frame ring length, this remains a cumulative capture-health counter.
    analyzed_frames: AtomicU64,
    record_extraction_drops: AtomicU64,
    agent_drops: AtomicU64,
    /// `topic_id → name` learned from Metadata responses, for the
    /// summaries of requests that carry the id alone (Fetch / Produce
    /// v13+). Cluster knowledge rather than capture history: `clear`
    /// keeps it, since clients go on using ids they resolved earlier.
    ///
    /// Shared with the proxy (`topic_names`), which records into it from
    /// whole Metadata responses: the summaries this correlator learns
    /// from stop at the capture cap, and a large cluster's response is
    /// past it.
    topic_names: Arc<TopicIdMap>,
}

#[derive(Debug, Default)]
struct CorrelatorState {
    by_connection: HashMap<i32, FetchMetadata>,
    latest: Option<FetchMetadata>,
}

impl ProtoCorrelator {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Build a correlator whose detector fold uses explicit thresholds.
    /// Everything else (frame ring, session fold, fetch-metadata state)
    /// is default.
    #[must_use]
    pub fn with_config(config: DetectorConfig) -> Self {
        Self {
            anti_patterns: Mutex::new(AntiPatternsFold::new(config)),
            ..Self::default()
        }
    }

    /// The `topic_id → name` table this correlator resolves with.
    #[must_use]
    pub fn topic_names(&self) -> Arc<TopicIdMap> {
        Arc::clone(&self.topic_names)
    }

    /// Enqueue analysis without ever blocking Kafka forwarding. The
    /// queue is bounded; overload is explicit through `analyzer_drops`.
    pub fn enqueue_event(self: &Arc<Self>, event: ProtoEvent) {
        let tx = self.analyzer_tx.get_or_init(|| {
            let (tx, mut rx) = tokio::sync::mpsc::channel(ANALYZER_QUEUE_CAPACITY);
            let correlator = Arc::downgrade(self);
            tauri::async_runtime::spawn(async move {
                while let Some(event) = rx.recv().await {
                    let Some(correlator) = correlator.upgrade() else {
                        break;
                    };
                    correlator.record_event_owned(event);
                    correlator.analyzer_pending.fetch_sub(1, Ordering::Release);
                }
            });
            tx
        });
        self.analyzer_pending.fetch_add(1, Ordering::AcqRel);
        if tx.try_send(event).is_err() {
            self.analyzer_pending.fetch_sub(1, Ordering::Release);
            self.analyzer_drops.fetch_add(1, Ordering::Relaxed);
        }
    }

    #[must_use]
    pub fn analyzer_drops(&self) -> u64 {
        self.analyzer_drops.load(Ordering::Relaxed)
    }

    /// Protocol frames queued but not yet fully analyzed.
    #[must_use]
    pub fn analyzer_pending(&self) -> u64 {
        self.analyzer_pending.load(Ordering::Acquire)
    }

    /// Cumulative protocol frames processed by the analyzer.
    #[must_use]
    pub fn analyzed_frames(&self) -> u64 {
        self.analyzed_frames.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    pub async fn flush_analysis(&self) {
        while self.analyzer_pending.load(Ordering::Acquire) != 0 {
            tokio::task::yield_now().await;
        }
    }

    pub fn record_extraction_drop(&self, count: usize) {
        self.record_extraction_drops
            .fetch_add(u64::try_from(count).unwrap_or(u64::MAX), Ordering::Relaxed);
    }

    #[must_use]
    pub fn record_extraction_drops(&self) -> u64 {
        self.record_extraction_drops.load(Ordering::Relaxed)
    }

    pub fn record_agent_drops(&self, count: u64) {
        self.agent_drops.fetch_add(count, Ordering::Relaxed);
    }

    #[must_use]
    pub fn agent_drops(&self) -> u64 {
        self.agent_drops.load(Ordering::Relaxed)
    }

    /// Record a protocol event. Called synchronously from the
    /// librdkafka broker thread (via the proto-hook trampoline).
    ///
    /// Two side effects:
    ///  1. Update the `FetchMetadata` correlator (latest Fetch RECV per
    ///     broker) — used to enrich the next captured message.
    ///  2. Append a `ProtoFrame` to the ring buffer — used by the
    ///     "Protocol" view in the GUI.
    pub fn record_event(&self, event: &ProtoEvent) {
        self.record_event_inner(event, event.payload.clone());
    }

    fn record_event_owned(&self, mut event: ProtoEvent) {
        let raw_payload = std::mem::take(&mut event.payload);
        self.record_event_inner(&event, raw_payload);
    }

    fn record_event_inner(&self, event: &ProtoEvent, raw_payload: Vec<u8>) {
        // (1) Frames ring buffer: every event, both directions.
        {
            let captured = raw_payload.len();
            // The compact summary drives incremental folds and must be
            // available now. Full JSON and hex are intentionally left
            // lazy until a detail/batch inspection asks for them.
            let api_version = i16::try_from(event.api_version).unwrap_or(0);
            let summary = if raw_payload.is_empty() {
                None
            } else {
                proto_summary::extract_summary_resolving(
                    event.api_key,
                    api_version,
                    event.direction,
                    &raw_payload,
                    &|topic_id| self.topic_names.lookup(topic_id),
                )
            };
            if let Some(FrameSummary::MetadataResponse { topic_ids, .. }) = &summary {
                for (id, name) in topic_ids {
                    if let Ok(id) = Uuid::parse_str(id) {
                        self.topic_names.record(id, name.clone());
                    }
                }
            }
            let client_id = match event.direction {
                ProtoDirection::Send => {
                    proto_summary::request_client_id(event.api_key, api_version, &raw_payload)
                }
                ProtoDirection::Recv => None,
            };
            let frame = ProtoFrame {
                id: Uuid::new_v4().simple().to_string(),
                timestamp: event.observed_at.clone(),
                direction: event.direction,
                api_key: event.api_key,
                api_name: ProtoEvent::api_name_with_direction(event.api_key, event.direction),
                api_version: event.api_version,
                connection_id: event.connection_id,
                local_port: event.local_port,
                corr_id: event.corr_id,
                client_id,
                size: event.payload_size,
                captured,
                rtt_ms: event.rtt_ms,
                capture_lag_ms: event.capture_lag_ms,
                analysis_lag_ms: event
                    .queued_at
                    .elapsed()
                    .as_secs_f64()
                    .mul_add(1_000.0, event.capture_lag_ms),
                frame_error: event.frame_error.clone(),
                payload_hex: String::new(),
                raw_payload,
                decoded_json: None,
                summary,
            };
            // Fold into the persistent session aggregate before
            // pushing — the frame may evict before the user opens
            // the Session Activity tab, but the aggregate persists.
            self.session.lock().absorb(&frame, frame.summary.as_ref());
            {
                let mut detectors = self.anti_patterns.lock();
                detectors.absorb(&frame, frame.summary.as_ref());
                // The fold names the topics of its findings from Metadata
                // summaries, which stop at the capture cap; the table has
                // what the proxy read in whole responses. A no-op unless
                // the fold is showing an id it could not name.
                detectors.learn_topic_names(&self.topic_names);
            }
            self.frames.lock().push(frame);
            self.analyzed_frames.fetch_add(1, Ordering::Relaxed);
        }

        // (2) FetchMetadata correlator: only Fetch RECV is meaningful.
        if event.api_key != FETCH_API_KEY {
            return;
        }
        if !matches!(event.direction, ProtoDirection::Recv) {
            return;
        }
        let meta = FetchMetadata {
            api_key: event.api_key,
            api_name: ProtoEvent::api_name_with_direction(event.api_key, event.direction),
            api_version: event.api_version,
            connection_id: event.connection_id,
            corr_id: event.corr_id,
            response_size: event.payload_size,
            rtt_ms: event.rtt_ms,
        };
        let mut state = self.state.write();
        state
            .by_connection
            .insert(event.connection_id, meta.clone());
        state.latest = Some(meta);
    }

    /// Snapshot of the most recent `limit` frames (clamped to the
    /// buffer cap), oldest first, projected to summaries (no payload
    /// bytes, no decoded body — they're heavy and the list view doesn't
    /// need them). Use `frame_detail` for the full frame on selection.
    #[must_use]
    pub fn summaries(&self, limit: usize) -> Vec<ProtoFrameSummary> {
        let frames = self.frames.lock();
        let n = limit.min(frames.items.len());
        frames
            .items
            .iter()
            .skip(frames.items.len() - n)
            .map(ProtoFrameSummary::from)
            .collect()
    }

    /// Return only summaries newer than `after_id`. If the cursor has
    /// aged out, return a bounded replacement snapshot with `reset`.
    #[must_use]
    pub fn summaries_delta(&self, after_id: Option<&str>, limit: usize) -> ProtoFramesDelta {
        let frames = self.frames.lock();
        let limit = limit.min(PROTO_FRAMES_CAPACITY);
        let cursor_index = after_id.and_then(|id| frames.items.iter().rposition(|f| f.id == id));
        let reset = after_id.is_none() || cursor_index.is_none();
        let start = if reset {
            frames.items.len().saturating_sub(limit)
        } else {
            cursor_index.unwrap_or(0).saturating_add(1)
        };
        let summaries: Vec<ProtoFrameSummary> = frames
            .items
            .iter()
            .skip(start)
            .take(limit)
            .map(ProtoFrameSummary::from)
            .collect();
        drop(frames);
        let next_cursor = summaries
            .last()
            .map(|frame| frame.id.clone())
            .or_else(|| after_id.map(ToOwned::to_owned));
        ProtoFramesDelta {
            frames: summaries,
            reset,
            next_cursor,
        }
    }

    /// Fetch decoded bodies for many ids under one lock. A result is
    /// returned for every id, including `decoded_json: null`; callers
    /// use that as a negative cache entry.
    #[must_use]
    pub fn decoded_bodies(&self, ids: &[String]) -> Vec<DecodedBodyResult> {
        let wanted: HashMap<&str, usize> = ids
            .iter()
            .enumerate()
            .map(|(index, id)| (id.as_str(), index))
            .collect();
        let mut output: Vec<DecodedBodyResult> = ids
            .iter()
            .map(|id| DecodedBodyResult {
                id: id.clone(),
                decoded_json: None,
            })
            .collect();
        let mut remaining = wanted.len();
        let frames = self.frames.lock();
        for frame in frames.items.iter().rev() {
            if remaining == 0 {
                break;
            }
            let Some(&index) = wanted.get(frame.id.as_str()) else {
                continue;
            };
            if output[index].decoded_json.is_none() {
                output[index].decoded_json = frame.decoded_body();
                // Even an undecodable frame is now resolved; ids are
                // unique so no older duplicate needs to be visited.
                remaining -= 1;
            }
        }
        drop(frames);
        output
    }

    /// Full `ProtoFrame` by id — including the captured bytes and
    /// decoded debug string. Returns `None` if the frame has aged out
    /// of the ring buffer or never existed.
    #[must_use]
    pub fn frame_detail(&self, id: &str) -> Option<ProtoFrame> {
        let mut frame = self
            .frames
            .lock()
            .items
            .iter()
            .rev()
            .find(|f| f.id == id)
            .cloned()?;
        frame.materialize_detail();
        Some(frame)
    }

    /// Total number of frames currently in the ring buffer.
    #[must_use]
    #[allow(dead_code)] // surfaced via stats in a follow-up
    pub fn frame_count(&self) -> usize {
        self.frames.lock().items.len()
    }

    /// Clone recent frames for pause-pinning within an explicit retained
    /// payload budget. Newest frames win; an individual frame that does
    /// not fit is skipped without preventing smaller older frames from
    /// being retained.
    #[must_use]
    pub fn frames_snapshot_with_budget(&self, limit: usize, byte_budget: usize) -> Vec<ProtoFrame> {
        let frames = self.frames.lock();
        let mut retained = 0usize;
        let mut output = Vec::with_capacity(limit.min(frames.items.len()));
        for frame in frames.items.iter().rev() {
            if output.len() >= limit {
                break;
            }
            let incoming = frame.estimated_storage_bytes();
            if incoming > byte_budget.saturating_sub(retained) {
                continue;
            }
            retained = retained.saturating_add(incoming);
            output.push(frame.clone());
        }
        drop(frames);
        output.reverse();
        output
    }

    /// Drain the entire frame ring buffer + reset the per-connection
    /// fetch-metadata map. Used by the GUI's "Clear" button so the
    /// user can start a fresh capture session for a new test scenario
    /// without restarting the proxy.
    pub fn clear(&self) {
        self.frames.lock().clear();
        self.session.lock().clear();
        self.anti_patterns.lock().clear();
        let mut state = self.state.write();
        state.by_connection.clear();
        state.latest = None;
    }

    /// Snapshot of the persistent session aggregate. Cheap clone of
    /// the fold state, returned to the GUI by the `session_stats`
    /// Tauri command.
    #[must_use]
    pub fn session_stats(&self) -> SessionStats {
        self.session.lock().snapshot()
    }

    /// Snapshot of the anti-pattern detector fold. Returned to the
    /// GUI by the `anti_patterns` Tauri command, polled by the
    /// Expert tab.
    #[must_use]
    pub fn anti_patterns(&self) -> AntiPatternsSnapshot {
        self.anti_patterns.lock().snapshot()
    }

    /// Approximation: returns the most-recent `Fetch` response across
    /// all brokers. The (topic, partition) inputs are accepted for
    /// future per-leader correlation but are unused today.
    #[must_use]
    pub fn lookup(&self, _topic: &str, _partition: i32) -> Option<FetchMetadata> {
        self.state.read().latest.clone()
    }

    /// Snapshot of the per-connection map. Useful for diagnostics; not yet
    /// surfaced to the UI.
    #[must_use]
    #[allow(dead_code)]
    pub fn per_connection(&self) -> HashMap<i32, FetchMetadata> {
        self.state.read().by_connection.clone()
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::proto_event::ProtoDirection;

    fn ev(direction: ProtoDirection, api_key: i32, connection_id: i32, rtt_ms: f64) -> ProtoEvent {
        ProtoEvent {
            observed_at: chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Micros, true),
            queued_at: std::time::Instant::now(),
            direction,
            api_key,
            api_version: 11,
            corr_id: 42,
            connection_id,
            local_port: 0,
            payload_size: 1024,
            rtt_ms,
            capture_lag_ms: 0.0,
            payload: Vec::new(),
            frame_error: None,
        }
    }

    #[test]
    fn records_fetch_recv_only() {
        let c = ProtoCorrelator::new();
        c.record_event(&ev(ProtoDirection::Send, 1, 0, 0.0));
        assert!(c.lookup("orders.raw", 0).is_none());

        c.record_event(&ev(ProtoDirection::Recv, 3, 0, 1.0)); // Metadata, not Fetch
        assert!(c.lookup("orders.raw", 0).is_none());

        c.record_event(&ev(ProtoDirection::Recv, 1, 0, 2.5));
        let meta = c.lookup("orders.raw", 0).unwrap();
        assert_eq!(meta.connection_id, 0);
        assert!((meta.rtt_ms - 2.5).abs() < f64::EPSILON);
    }

    #[test]
    fn updates_per_connection_and_latest() {
        let c = ProtoCorrelator::new();
        c.record_event(&ev(ProtoDirection::Recv, 1, 0, 1.0));
        c.record_event(&ev(ProtoDirection::Recv, 1, 1, 2.0));
        let map = c.per_connection();
        assert_eq!(map.len(), 2);
        let latest = c.lookup("any", 0).unwrap();
        assert_eq!(latest.connection_id, 1);
    }

    #[test]
    fn request_frames_carry_client_id_responses_do_not() {
        let c = ProtoCorrelator::new();
        let mut req = ev(ProtoDirection::Send, 18, 3, 0.0);
        req.api_version = 3;
        req.payload = [
            0i32.to_be_bytes().as_slice(),
            &18i16.to_be_bytes(),
            &3i16.to_be_bytes(),
            &42i32.to_be_bytes(),
            &6i16.to_be_bytes(),
            b"orders",
            &[0],
        ]
        .concat();
        c.record_event(&req);
        let mut resp = ev(ProtoDirection::Recv, 18, 3, 1.0);
        resp.api_version = 3;
        c.record_event(&resp);
        let frames = c.summaries(2);
        assert_eq!(frames[0].client_id.as_deref(), Some("orders"));
        assert_eq!(frames[1].client_id, None);
    }

    #[test]
    fn protocol_hex_is_materialized_only_for_detail() {
        let c = ProtoCorrelator::new();
        let mut event = ev(ProtoDirection::Send, 99, 0, 0.0);
        event.payload = vec![0xde, 0xad, 0xbe, 0xef];
        event.payload_size = event.payload.len();
        c.record_event(&event);

        let id = c.summaries(1)[0].id.clone();
        let stored_payload = c.frames.lock().items.back().unwrap().raw_payload.clone();
        assert_eq!(stored_payload, event.payload);
        assert!(c.frames.lock().items.back().unwrap().payload_hex.is_empty());
        assert!(c.frames.lock().items.back().unwrap().decoded_json.is_none());

        let detail = c.frame_detail(&id).unwrap();
        assert_eq!(detail.payload_hex, "deadbeef");
        // Materializing the detached detail must not expand the ring.
        assert!(c.frames.lock().items.back().unwrap().payload_hex.is_empty());
    }

    #[test]
    fn protocol_pause_snapshot_respects_byte_budget() {
        let c = ProtoCorrelator::new();
        c.record_event(&ev(ProtoDirection::Send, 99, 0, 0.0));
        c.record_event(&ev(ProtoDirection::Send, 99, 0, 0.0));
        c.record_event(&ev(ProtoDirection::Send, 99, 0, 0.0));

        let one_row_budget = c
            .frames
            .lock()
            .items
            .back()
            .unwrap()
            .estimated_storage_bytes();
        let latest_id = c.summaries(1)[0].id.clone();
        let snapshot = c.frames_snapshot_with_budget(10, one_row_budget);
        assert_eq!(snapshot.len(), 1);
        assert_eq!(snapshot[0].id, latest_id);
    }

    #[test]
    fn analyzed_frame_count_is_cumulative_across_ring_clear() {
        let c = ProtoCorrelator::new();
        c.record_event(&ev(ProtoDirection::Send, 99, 0, 0.0));
        c.record_event(&ev(ProtoDirection::Recv, 99, 0, 0.0));
        assert_eq!(c.analyzed_frames(), 2);
        assert_eq!(c.analyzer_pending(), 0);

        c.clear();
        assert_eq!(c.frame_count(), 0);
        assert_eq!(c.analyzed_frames(), 2);
    }

    const ORDERS_ID: uuid::Uuid = uuid::Uuid::from_u128(0x1111_2222_3333_4444_5555_6666_7777_8888);

    /// Event carrying `[size][header][body]`, the way a tap hands it over.
    fn wire_event(
        direction: ProtoDirection,
        api_key: i32,
        api_version: i32,
        header_and_body: &[u8],
    ) -> ProtoEvent {
        let mut payload = i32::try_from(header_and_body.len())
            .unwrap()
            .to_be_bytes()
            .to_vec();
        payload.extend_from_slice(header_and_body);
        let mut event = ev(direction, api_key, 1, 0.0);
        event.api_version = api_version;
        event.payload_size = payload.len();
        event.payload = payload;
        event
    }

    /// Metadata v12 response naming topic `orders` with [`ORDERS_ID`].
    fn metadata_response_naming_orders() -> ProtoEvent {
        use bytes::BytesMut;
        use kafka_protocol::messages::metadata_response::MetadataResponseTopic;
        use kafka_protocol::messages::{ApiKey, MetadataResponse, ResponseHeader, TopicName};
        use kafka_protocol::protocol::{Encodable, StrBytes};

        let mut topic = MetadataResponseTopic::default();
        topic.name = Some(TopicName(StrBytes::from_static_str("orders")));
        topic.topic_id = ORDERS_ID;
        let mut resp = MetadataResponse::default();
        resp.topics = vec![topic];
        let mut out = BytesMut::new();
        ResponseHeader::default()
            .encode(&mut out, ApiKey::Metadata.response_header_version(12))
            .unwrap();
        resp.encode(&mut out, 12).unwrap();
        wire_event(ProtoDirection::Recv, 3, 12, &out)
    }

    /// Fetch request for partition 0 of one topic, named the way
    /// `version` does it: by name up to v12, by id from v13 (KIP-516).
    fn fetch_request_for_orders(version: i16) -> ProtoEvent {
        use bytes::BytesMut;
        use kafka_protocol::messages::fetch_request::{FetchPartition, FetchTopic};
        use kafka_protocol::messages::{ApiKey, FetchRequest, RequestHeader, TopicName};
        use kafka_protocol::protocol::{Encodable, HeaderVersion, StrBytes};

        let mut topic = FetchTopic::default();
        topic.topic = TopicName(StrBytes::from_static_str("orders"));
        topic.topic_id = ORDERS_ID;
        topic.partitions = vec![FetchPartition::default()];
        let mut req = FetchRequest::default();
        req.topics = vec![topic];
        let mut header = RequestHeader::default();
        header.request_api_key = ApiKey::Fetch as i16;
        header.request_api_version = version;
        header.client_id = Some(StrBytes::from_static_str("consumer-1"));
        let mut out = BytesMut::new();
        header
            .encode(&mut out, FetchRequest::header_version(version))
            .unwrap();
        req.encode(&mut out, version).unwrap();
        wire_event(ProtoDirection::Send, 1, i32::from(version), &out)
    }

    /// Same for a Produce request (v13 is the first to name by id).
    fn produce_request_for_orders(version: i16) -> ProtoEvent {
        use bytes::BytesMut;
        use kafka_protocol::messages::produce_request::{PartitionProduceData, TopicProduceData};
        use kafka_protocol::messages::{ApiKey, ProduceRequest, RequestHeader, TopicName};
        use kafka_protocol::protocol::{Encodable, HeaderVersion, StrBytes};

        let mut topic = TopicProduceData::default();
        topic.name = TopicName(StrBytes::from_static_str("orders"));
        topic.topic_id = ORDERS_ID;
        topic.partition_data = vec![PartitionProduceData::default()];
        let mut req = ProduceRequest::default();
        req.acks = -1;
        req.topic_data = vec![topic];
        let mut header = RequestHeader::default();
        header.request_api_key = ApiKey::Produce as i16;
        header.request_api_version = version;
        header.client_id = Some(StrBytes::from_static_str("producer-1"));
        let mut out = BytesMut::new();
        header
            .encode(&mut out, ProduceRequest::header_version(version))
            .unwrap();
        req.encode(&mut out, version).unwrap();
        wire_event(ProtoDirection::Send, 0, i32::from(version), &out)
    }

    /// `(produced, consumed)` of topic `orders` in the session aggregate.
    fn orders_flags(c: &ProtoCorrelator) -> Option<(bool, bool)> {
        c.session_stats()
            .topics
            .iter()
            .find(|t| t.name == "orders")
            .map(|t| (t.produced, t.consumed))
    }

    /// Control: up to v12 the request names its topic, and the session
    /// marks it.
    #[test]
    fn session_marks_topics_named_on_the_wire() {
        let c = ProtoCorrelator::new();
        c.record_event(&fetch_request_for_orders(12));
        assert_eq!(orders_flags(&c), Some((false, true)));
        c.record_event(&produce_request_for_orders(12));
        assert_eq!(orders_flags(&c), Some((true, true)));
    }

    /// From v13 a Fetch request carries the topic id only. Once a
    /// Metadata response has named that id, the session marks the topic
    /// as consumed.
    #[test]
    fn session_marks_topic_consumed_for_fetch_by_topic_id() {
        let c = ProtoCorrelator::new();
        c.record_event(&metadata_response_naming_orders());
        c.record_event(&fetch_request_for_orders(13));
        assert_eq!(orders_flags(&c), Some((false, true)));
    }

    /// Same for a Produce request, which dropped the name in v13.
    #[test]
    fn session_marks_topic_produced_for_produce_by_topic_id() {
        let c = ProtoCorrelator::new();
        c.record_event(&metadata_response_naming_orders());
        c.record_event(&produce_request_for_orders(13));
        assert_eq!(orders_flags(&c), Some((true, false)));
    }

    /// An id no Metadata response has named cannot be shown as a topic:
    /// the request adds nothing to the session, as before.
    #[test]
    fn session_ignores_a_topic_id_nothing_has_named() {
        let c = ProtoCorrelator::new();
        c.record_event(&fetch_request_for_orders(13));
        c.record_event(&produce_request_for_orders(13));
        assert!(c.session_stats().topics.is_empty());
    }

    /// `clear` drops the history, not what Metadata taught about topic
    /// ids: a client keeps fetching by an id it resolved before the
    /// clear, and no new Metadata response comes to name it again.
    #[test]
    fn topic_ids_stay_resolved_across_clear() {
        let c = ProtoCorrelator::new();
        c.record_event(&metadata_response_naming_orders());
        c.clear();
        assert_eq!(orders_flags(&c), None);

        c.record_event(&fetch_request_for_orders(13));
        assert_eq!(orders_flags(&c), Some((false, true)));
    }

    /// The frame summaries themselves carry the resolved name, so every
    /// consumer of a summary sees the same topic as with v12.
    #[test]
    fn request_summaries_name_topics_sent_by_id() {
        let c = ProtoCorrelator::new();
        c.record_event(&metadata_response_naming_orders());
        c.record_event(&fetch_request_for_orders(13));
        c.record_event(&produce_request_for_orders(13));

        let frames = c.summaries(2);
        let Some(FrameSummary::FetchRequest { topics, .. }) = &frames[0].summary else {
            unreachable!("frame 0 is the Fetch request: {:?}", frames[0].summary);
        };
        assert_eq!(topics, &["orders"]);
        let Some(FrameSummary::ProduceRequest {
            topics, partitions, ..
        }) = &frames[1].summary
        else {
            unreachable!("frame 1 is the Produce request: {:?}", frames[1].summary);
        };
        assert_eq!(topics, &["orders"]);
        // Per-partition entries keep the identity the wire gave them.
        assert_eq!(partitions[0].topic, ORDERS_ID.to_string());
    }

    const PAYMENTS_ID: uuid::Uuid =
        uuid::Uuid::from_u128(0x9999_aaaa_bbbb_cccc_dddd_eeee_ffff_0000);

    fn request_event<R>(api: kafka_protocol::messages::ApiKey, version: i16, req: &R) -> ProtoEvent
    where
        R: kafka_protocol::protocol::Encodable + kafka_protocol::protocol::HeaderVersion,
    {
        use kafka_protocol::messages::RequestHeader;
        use kafka_protocol::protocol::{Encodable, StrBytes};

        let mut header = RequestHeader::default();
        header.request_api_key = api as i16;
        header.request_api_version = version;
        header.client_id = Some(StrBytes::from_static_str("client-1"));
        let mut out = bytes::BytesMut::new();
        header.encode(&mut out, R::header_version(version)).unwrap();
        req.encode(&mut out, version).unwrap();
        wire_event(
            ProtoDirection::Send,
            i32::from(api as i16),
            i32::from(version),
            &out,
        )
    }

    fn response_event<R>(
        api: kafka_protocol::messages::ApiKey,
        version: i16,
        resp: &R,
    ) -> ProtoEvent
    where
        R: kafka_protocol::protocol::Encodable,
    {
        use kafka_protocol::messages::ResponseHeader;
        use kafka_protocol::protocol::Encodable;

        let mut out = bytes::BytesMut::new();
        ResponseHeader::default()
            .encode(&mut out, api.response_header_version(version))
            .unwrap();
        resp.encode(&mut out, version).unwrap();
        wire_event(
            ProtoDirection::Recv,
            i32::from(api as i16),
            i32::from(version),
            &out,
        )
    }

    /// Produce request writing 8 bytes to partition 0 of `orders` and of
    /// `payments`, each named the way `version` does it.
    fn produce_request_for_two_topics(version: i16) -> ProtoEvent {
        use kafka_protocol::messages::produce_request::{PartitionProduceData, TopicProduceData};
        use kafka_protocol::messages::{ApiKey, ProduceRequest, TopicName};
        use kafka_protocol::protocol::StrBytes;

        let mut req = ProduceRequest::default();
        req.acks = -1;
        req.topic_data = [("orders", ORDERS_ID), ("payments", PAYMENTS_ID)]
            .into_iter()
            .map(|(name, id)| {
                let mut partition = PartitionProduceData::default();
                partition.records = Some(bytes::Bytes::from_static(&[0; 8]));
                let mut topic = TopicProduceData::default();
                topic.name = TopicName(StrBytes::from_static_str(name));
                topic.topic_id = id;
                topic.partition_data = vec![partition];
                topic
            })
            .collect();
        request_event(ApiKey::Produce, version, &req)
    }

    /// Produce response rejecting partition 0 of `orders` with `MESSAGE_TOO_LARGE`.
    fn produce_response_rejecting_orders(version: i16) -> ProtoEvent {
        use kafka_protocol::messages::produce_response::{
            PartitionProduceResponse, TopicProduceResponse,
        };
        use kafka_protocol::messages::{ApiKey, ProduceResponse, TopicName};
        use kafka_protocol::protocol::StrBytes;

        let mut partition = PartitionProduceResponse::default();
        partition.error_code = 10;
        let mut topic = TopicProduceResponse::default();
        topic.name = TopicName(StrBytes::from_static_str("orders"));
        topic.topic_id = ORDERS_ID;
        topic.partition_responses = vec![partition];
        let mut resp = ProduceResponse::default();
        resp.responses = vec![topic];
        response_event(ApiKey::Produce, version, &resp)
    }

    fn offset_commit_request_for_orders(version: i16) -> ProtoEvent {
        use kafka_protocol::messages::offset_commit_request::{
            OffsetCommitRequestPartition, OffsetCommitRequestTopic,
        };
        use kafka_protocol::messages::{ApiKey, GroupId, OffsetCommitRequest, TopicName};
        use kafka_protocol::protocol::StrBytes;

        let mut topic = OffsetCommitRequestTopic::default();
        topic.name = TopicName(StrBytes::from_static_str("orders"));
        topic.topic_id = ORDERS_ID;
        topic.partitions = vec![OffsetCommitRequestPartition::default()];
        let mut req = OffsetCommitRequest::default();
        req.group_id = GroupId(StrBytes::from_static_str("billing"));
        req.topics = vec![topic];
        request_event(ApiKey::OffsetCommit, version, &req)
    }

    /// `OffsetCommit` response failing partition 0 of `orders` with
    /// `REBALANCE_IN_PROGRESS`.
    fn offset_commit_response_failing_orders(version: i16) -> ProtoEvent {
        use kafka_protocol::messages::offset_commit_response::{
            OffsetCommitResponsePartition, OffsetCommitResponseTopic,
        };
        use kafka_protocol::messages::{ApiKey, OffsetCommitResponse, TopicName};
        use kafka_protocol::protocol::StrBytes;

        let mut partition = OffsetCommitResponsePartition::default();
        partition.error_code = 27;
        let mut topic = OffsetCommitResponseTopic::default();
        topic.name = TopicName(StrBytes::from_static_str("orders"));
        topic.topic_id = ORDERS_ID;
        topic.partitions = vec![partition];
        let mut resp = OffsetCommitResponse::default();
        resp.topics = vec![topic];
        response_event(ApiKey::OffsetCommit, version, &resp)
    }

    /// Summary of the frame `event` becomes, with nothing known about
    /// topic ids.
    fn summary_of(event: &ProtoEvent) -> Option<FrameSummary> {
        let c = ProtoCorrelator::new();
        c.record_event(event);
        c.summaries(1).pop().and_then(|frame| frame.summary)
    }

    /// Two topics sent by id in one Produce v13 stay two topics in the
    /// per-partition entries, named or not: each is keyed by its id.
    /// With the name on the wire (v12) the key is the name.
    #[test]
    fn produce_partitions_are_keyed_by_topic_id_when_the_wire_has_no_name() {
        let keys = |version: i16| -> (Vec<String>, Vec<String>) {
            let Some(FrameSummary::ProduceRequest {
                partitions,
                partition_bytes,
                ..
            }) = summary_of(&produce_request_for_two_topics(version))
            else {
                unreachable!("Produce v{version} has a summary");
            };
            (
                partitions.into_iter().map(|p| p.topic).collect(),
                partition_bytes.into_iter().map(|p| p.topic).collect(),
            )
        };
        let ids = vec![ORDERS_ID.to_string(), PAYMENTS_ID.to_string()];
        assert_eq!(keys(13), (ids.clone(), ids));
        let names = vec!["orders".to_owned(), "payments".to_owned()];
        assert_eq!(keys(12), (names.clone(), names));
    }

    /// Same for the partition errors of a Produce response.
    #[test]
    fn produce_response_errors_are_keyed_by_topic_id_when_the_wire_has_no_name() {
        let key = |version: i16| -> String {
            let Some(FrameSummary::ProduceResponse { mut errors, .. }) =
                summary_of(&produce_response_rejecting_orders(version))
            else {
                unreachable!("ProduceResponse v{version} has a summary");
            };
            assert_eq!((errors[0].partition, errors[0].error_code), (0, 10));
            errors.remove(0).topic
        };
        assert_eq!(key(13), ORDERS_ID.to_string());
        assert_eq!(key(12), "orders");
    }

    /// `OffsetCommit` names topics by id from v10: the response errors
    /// are keyed by that id, and the request's topic list carries the
    /// name once Metadata has given one.
    #[test]
    fn offset_commit_by_topic_id_is_keyed_and_named() {
        let key = |version: i16| -> String {
            let Some(FrameSummary::OffsetCommitResponse { mut errors, .. }) =
                summary_of(&offset_commit_response_failing_orders(version))
            else {
                unreachable!("OffsetCommitResponse v{version} has a summary");
            };
            assert_eq!((errors[0].partition, errors[0].error_code), (0, 27));
            errors.remove(0).topic
        };
        assert_eq!(key(10), ORDERS_ID.to_string());
        assert_eq!(key(9), "orders");

        let topics = |c: &ProtoCorrelator, version: i16| -> Vec<String> {
            c.record_event(&offset_commit_request_for_orders(version));
            let Some(FrameSummary::OffsetCommitRequest { topics, .. }) =
                c.summaries(1).pop().and_then(|frame| frame.summary)
            else {
                unreachable!("OffsetCommitRequest v{version} has a summary");
            };
            topics
        };
        let c = ProtoCorrelator::new();
        assert_eq!(topics(&c, 9), ["orders"]);
        assert!(topics(&c, 10).is_empty(), "nothing has named the id yet");
        c.record_event(&metadata_response_naming_orders());
        assert_eq!(topics(&c, 10), ["orders"]);
    }

    /// Produce v9 request for partition 0 of `logs`: one v2 batch holding
    /// one record of `value_len` bytes, not idempotent (`producer_id` -1).
    fn produce_frame(corr_id: i32, acks: i16, value_len: usize) -> Vec<u8> {
        use kafka_protocol::indexmap::IndexMap;
        use kafka_protocol::messages::produce_request::{PartitionProduceData, TopicProduceData};
        use kafka_protocol::messages::{ApiKey, ProduceRequest, RequestHeader, TopicName};
        use kafka_protocol::protocol::{Encodable, HeaderVersion, StrBytes};
        use kafka_protocol::records::{
            Compression, Record, RecordBatchEncoder, RecordEncodeOptions, TimestampType,
        };

        let record = Record {
            transactional: false,
            control: false,
            partition_leader_epoch: 0,
            producer_id: -1,
            producer_epoch: -1,
            timestamp_type: TimestampType::Creation,
            offset: 0,
            sequence: 0,
            timestamp: 1_700_000_000_000,
            key: None,
            value: Some(bytes::Bytes::from(vec![b'x'; value_len])),
            headers: IndexMap::new(),
        };
        let mut batch = bytes::BytesMut::new();
        let options = RecordEncodeOptions {
            version: 2,
            compression: Compression::None,
        };
        RecordBatchEncoder::encode(&mut batch, [&record], &options).unwrap();

        let mut partition = PartitionProduceData::default();
        partition.records = Some(batch.freeze());
        let mut topic = TopicProduceData::default();
        topic.name = TopicName(StrBytes::from_static_str("logs"));
        topic.partition_data = vec![partition];
        let mut req = ProduceRequest::default();
        req.acks = acks;
        req.timeout_ms = 30_000;
        req.topic_data = vec![topic];
        let mut header = RequestHeader::default();
        header.request_api_key = ApiKey::Produce as i16;
        header.request_api_version = 9;
        header.correlation_id = corr_id;
        header.client_id = Some(StrBytes::from_static_str("log-shipper"));
        let mut out = bytes::BytesMut::new();
        header
            .encode(&mut out, ProduceRequest::header_version(9))
            .unwrap();
        req.encode(&mut out, 9).unwrap();
        out.to_vec()
    }

    /// Record that Produce the way the proxy does: `build_proto_event`
    /// keeps `PROTO_PAYLOAD_CAP` bytes of it.
    fn record_produce(c: &ProtoCorrelator, corr_id: i32, acks: i16, value_len: usize) {
        use crate::proxy::{build_proto_event, ConnectionId, CorrelationMap, ProxyDirection};

        let event = build_proto_event(
            ProxyDirection::ClientToUpstream,
            ConnectionId(7),
            9092,
            &produce_frame(corr_id, acks, value_len),
            &CorrelationMap::default(),
        )
        .unwrap();
        c.record_event(&event);
    }

    /// A Produce larger than the capture cap (100 kB of records here)
    /// had no summary at all. It is now summarized by its head: known as
    /// a Produce, with its own `acks`. Under the cap nothing changes.
    #[test]
    fn produce_past_the_capture_cap_is_summarized_by_its_head() {
        let summary = |acks: i16, value_len: usize| {
            let c = ProtoCorrelator::new();
            record_produce(&c, 1, acks, value_len);
            c.summaries(1).pop().and_then(|frame| frame.summary)
        };
        for acks in [0, 1, -1] {
            let under = summary(acks, 100);
            assert!(
                matches!(under, Some(FrameSummary::ProduceRequest { acks: read, .. }) if read == acks),
                "{under:?}"
            );
            let past = summary(acks, 100_000);
            assert!(
                matches!(
                    past,
                    Some(FrameSummary::TruncatedProduceRequest {
                        transactional: false,
                        acks: read,
                    }) if read == acks
                ),
                "{past:?}"
            );
        }
    }
}
