//! Kapture proxy mode. A TCP intermediary that accepts Kafka client
//! connections, forwards every byte to a real upstream broker, and
//! taps each frame to the `ProtoCorrelator` so the Protocol tab shows
//! the wire-level traffic of the *client*, not of Kapture itself.
//! The listener fleet grows on demand
//! — the response rewriter calls `BrokerProvisioner::ensure` whenever
//! it sees a new broker in `Metadata` / `FindCoordinator` /
//! `DescribeCluster` responses, binding a local listener and spawning
//! its accept loop. Bootstrap broker is pre-seeded into `BrokerMap`
//! so its listener is reused on rewrite (no double-bind).

use std::collections::HashMap;
use std::io;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Instant;

#[cfg(test)]
use bytes::Bytes;
use chrono::Utc;
use futures::{SinkExt, StreamExt};
use kafka_protocol::messages::ApiKey;
use parking_lot::Mutex;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;
use tokio_util::codec::{Framed, LengthDelimitedCodec};
use tracing::warn;

use crate::correlator::ProtoCorrelator;
use crate::proto_event::{ProtoDirection, ProtoEvent};
use crate::proxy_handle::RecordSink;
use crate::proxy_provisioner::BrokerProvisioner;
use crate::proxy_records::{
    extract_from_fetch_response_bytes, extract_produce_offsets_bytes,
    extract_produce_request_bytes, extracted_to_captured, produce_request_acks, ExtractedRecord,
};
use crate::proxy_redact::{
    redact_sasl_authenticate_body, redact_sasl_authenticate_response, redacted_sasl_token,
    API_KEY_SASL_AUTHENTICATE,
};
use crate::proxy_topic_ids::TopicIdMap;

/// Cap on `payload` we copy into the `ProtoEvent`. Bounds the
/// Protocol tab's hex view + decoded body across modes.
pub const PROTO_PAYLOAD_CAP: usize = 64 * 1024;

/// Max in-flight requests per TCP connection. Exceeding this closes
/// the offending proxy connection instead of growing the correlation
/// map unboundedly.
pub const MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION: usize = 8192;
const API_KEY_PRODUCE: i16 = 0;
const API_KEY_SASL_HANDSHAKE: i16 = 17;
const MAX_PENDING_PRODUCE_RECORDS: usize = 100_000;
const MAX_PENDING_PRODUCE_BYTES: usize = 64 * 1024 * 1024;

#[derive(Debug, Clone)]
pub struct ProxyConfig {
    /// `host:port` of the upstream Kafka broker we forward to.
    pub upstream: String,
    /// TCP port we bind for clients.
    pub listen_port: u16,
    /// Bind IP. Default `127.0.0.1`. `0.0.0.0` only for bounded smokes.
    pub bind: IpAddr,
    /// Optional TLS config for the upstream connection. `None` means
    /// plaintext upstream. Same config is reused for every broker in
    /// the cluster (Kafka deployments share TLS server certs across
    /// brokers in normal setups).
    pub upstream_tls: Option<UpstreamTlsConfig>,
    /// Optional SASL credentials for the upstream connection. `None`
    /// means no SASL handshake. Same credentials are reused for every
    /// broker in the cluster.
    pub upstream_sasl: Option<UpstreamSaslConfig>,
}

impl ProxyConfig {
    #[must_use]
    pub const fn new(upstream: String, listen_port: u16) -> Self {
        Self {
            upstream,
            listen_port,
            bind: IpAddr::V4(Ipv4Addr::LOCALHOST),
            upstream_tls: None,
            upstream_sasl: None,
        }
    }
    /// Builder-style: attach TLS config for the upstream.
    #[must_use]
    pub fn with_tls(mut self, tls: UpstreamTlsConfig) -> Self {
        self.upstream_tls = Some(tls);
        self
    }
    /// Builder-style: attach SASL credentials for the upstream.
    #[must_use]
    pub fn with_sasl(mut self, sasl: UpstreamSaslConfig) -> Self {
        self.upstream_sasl = Some(sasl);
        self
    }
    /// Builder-style: override the bind IP (default `127.0.0.1`).
    #[must_use]
    pub const fn with_bind(mut self, bind: IpAddr) -> Self {
        self.bind = bind;
        self
    }
    #[must_use]
    pub const fn listen_addr(&self) -> SocketAddr {
        SocketAddr::new(self.bind, self.listen_port)
    }
}

/// Wrap a `TcpStream` in the Kafka wire-frame codec: 4-byte big-endian
/// length prefix followed by `length` body bytes. The codec hands us
/// one `Bytes` per frame on the read side, and accepts a `Bytes` per
/// frame on the write side (it prepends the length itself).
///
/// Max frame is 100 MiB — Kafka's default `socket.request.max.bytes`
/// and the effective wire ceiling. Bounds memory against malicious
/// peers sending a 4 GiB `len` field.
pub fn framed_kafka<S: AsyncRead + AsyncWrite + Unpin>(
    socket: S,
) -> Framed<S, LengthDelimitedCodec> {
    let codec = LengthDelimitedCodec::builder()
        .length_field_offset(0)
        .length_field_length(4)
        .max_frame_length(100 * 1024 * 1024)
        .big_endian()
        .new_codec();
    Framed::new(socket, codec)
}

/// Minimum bytes needed to peek the (`api_key`, `api_version`, `corr_id`)
/// triple at the start of every Kafka request, regardless of header
/// version. The remainder of the header (`client_id`, tagged fields)
/// varies by version and we don't need it for routing / correlation.
const REQUEST_HEADER_PREFIX_LEN: usize = 8;

#[derive(Debug, Clone, Copy)]
pub struct RequestHeaderPeek {
    pub api_key: i16,
    pub api_version: i16,
    pub corr_id: i32,
}

/// Read the fixed-shape request header prefix without consuming the
/// buffer. Returns `None` if the buffer is too short.
#[must_use]
pub fn peek_request_header(frame: &[u8]) -> Option<RequestHeaderPeek> {
    if frame.len() < REQUEST_HEADER_PREFIX_LEN {
        return None;
    }
    let api_key = i16::from_be_bytes([frame[0], frame[1]]);
    let api_version = i16::from_be_bytes([frame[2], frame[3]]);
    let corr_id = i32::from_be_bytes([frame[4], frame[5], frame[6], frame[7]]);
    Some(RequestHeaderPeek {
        api_key,
        api_version,
        corr_id,
    })
}

/// One in-flight request awaiting its matching response on the same
/// TCP connection. The `sent_at` timestamp powers RTT measurement —
/// strictly per-connection, not per-broker, since `corr_id` uniqueness
/// is only guaranteed within one TCP connection (Kafka spec).
#[derive(Debug, Clone, Copy)]
pub struct PendingRequest {
    pub header: RequestHeaderPeek,
    pub sent_at: Instant,
    pub observed_nanos: Option<u64>,
}

impl PendingRequest {
    #[must_use]
    pub fn rtt_at(&self, now: Instant, observed_nanos: Option<u64>) -> f64 {
        if let (Some(request), Some(response)) = (self.observed_nanos, observed_nanos) {
            if response >= request {
                return (response - request) as f64 / 1_000_000.0;
            }
        }
        let elapsed = now.saturating_duration_since(self.sent_at);
        // ms with fractional precision, like the proto-hook path.
        elapsed.as_secs_f64() * 1000.0
    }
}

/// Per-connection map `corr_id → in-flight request`.
///
/// Bounded explicitly per TCP connection so a malicious local client
/// cannot send unlimited unique correlation IDs without reading
/// responses. If a connection drops mid-flight any leftovers are
/// released when the owning task exits and drops the map.
#[derive(Debug, Default)]
pub struct CorrelationMap {
    inner: Mutex<HashMap<i32, PendingRequest>>,
    /// `Some` while this connection is inside a pre-KIP-152 SASL
    /// exchange. One fixed-size value, gone with the connection.
    legacy_sasl: Mutex<Option<LegacySaslExchange>>,
    /// `corr_id → (api_key, api_version)` of every request in flight,
    /// for the pump and for it alone: what it rewrites a response as.
    ///
    /// `inner` pairs for the inspector and steps aside inside a SASL
    /// exchange, where a frame is shown as a token whatever it reads
    /// as. What is forwarded must not depend on what is shown: a
    /// `Metadata` response left as the broker sent it walks the client
    /// around Kapture. So this map takes every frame of the connection
    /// by the one rule `inner` follows outside an exchange, and never
    /// looks at `legacy_sasl`. Same bound as `inner`.
    on_the_wire: Mutex<HashMap<i32, (i16, i16)>>,
}

/// SASL mechanism named by a `SaslHandshake` v0, reduced to what tells
/// where its exchange of bare tokens ends.
///
/// A token can be, byte for byte, a valid Kafka request header, so the
/// end is never read off the look of a frame where the mechanism gives
/// something firmer:
///
///  * `Plain` (RFC 4616 §2) is a single client message. Kafka answers
///    success with an empty frame and failure by closing
///    (`PlainSaslServer`, `SaslServerAuthenticator::handleSaslToken`).
///  * `Scram` (RFC 5802 §3) is two round trips, the broker's second
///    message "concluding the authentication exchange".
///  * `OAuthBearer` (RFC 7628 §3.2): success is an empty answer. An
///    error is a JSON document the client answers with a lone 0x01,
///    after which the broker fails the exchange.
///  * `Gssapi` (RFC 4752 §3.1) runs for as many tokens as Kerberos
///    asks and ends on a client message, with nothing from the broker
///    to mark it. Its tokens start with 0x60 (context tokens, RFC 4121
///    §4.1) or with a two-byte id such as 05 04 (wrap tokens, RFC 4121
///    §4.2.6; 02 01 in RFC 1964), or are empty: never with the 0x00
///    every Kafka API key starts with. Only here does the first frame
///    that reads as a Kafka request end the exchange.
///  * `Other`: no way to tell. The connection stays redacted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LegacySaslMechanism {
    Plain,
    Scram,
    OAuthBearer,
    Gssapi,
    Other,
}

impl LegacySaslMechanism {
    fn named_in(handshake: &[u8]) -> Self {
        match sasl_handshake_mechanism(handshake) {
            Some(b"PLAIN") => Self::Plain,
            Some(b"SCRAM-SHA-256" | b"SCRAM-SHA-512") => Self::Scram,
            Some(b"OAUTHBEARER") => Self::OAuthBearer,
            Some(b"GSSAPI") => Self::Gssapi,
            _ => Self::Other,
        }
    }
}

/// The mechanism string of a `SaslHandshake` v0 request: after the
/// header prefix come the nullable `client_id` and the mechanism, each
/// behind a two-byte length.
fn sasl_handshake_mechanism(frame: &[u8]) -> Option<&[u8]> {
    frame.get(sasl_handshake_mechanism_range(frame)?)
}

fn sasl_handshake_mechanism_range(frame: &[u8]) -> Option<std::ops::Range<usize>> {
    let client_id_len = i16::from_be_bytes(*frame.get(8..)?.first_chunk()?);
    let mechanism_at = 10 + usize::try_from(client_id_len.max(0)).ok()?;
    let mechanism_len = i16::from_be_bytes(*frame.get(mechanism_at..)?.first_chunk()?);
    let start = mechanism_at + 2;
    Some(start..start + usize::try_from(mechanism_len).ok()?)
}

/// Whether a frame that has the header of a `SaslHandshake` v0 request
/// is one to its last byte: a mechanism name that ends where the frame
/// ends.
///
/// Inside an exchange this decides whether the frame is shown. The
/// header alone would let a token that begins `00 11 00 00` through
/// with all that follows it.
fn is_whole_sasl_handshake_v0(frame: &[u8]) -> bool {
    sasl_handshake_mechanism_range(frame).is_some_and(|name| name.end == frame.len())
}

/// Whether a `SaslHandshake` v0 response carries an error code other
/// than 0: it comes right after the correlation id.
///
/// No token follows a refusal. The Java client fails on any code but 0
/// (`SaslClientAuthenticator::handleSaslHandshakeResponse`); a listener
/// that does not do SASL answers 34 and carries on in plain Kafka
/// (`KafkaApis::handleSaslHandshakeRequest`). A response too short to
/// hold a code refuses nothing: the exchange stays open.
fn sasl_handshake_was_refused(response: &[u8]) -> bool {
    response
        .get(4..)
        .and_then(<[u8]>::first_chunk::<2>)
        .is_some_and(|code| i16::from_be_bytes(*code) != 0)
}

/// A pre-KIP-152 SASL exchange in progress: `SaslHandshake` v0 was
/// sent and not refused, and what follows on the connection are tokens
/// with a size prefix and no Kafka header. A new `SaslHandshake` v0
/// replaces it with a fresh one.
#[derive(Debug, Clone, Copy)]
struct LegacySaslExchange {
    mechanism: LegacySaslMechanism,
    handshake_corr_id: i32,
    /// Until the handshake's own response has passed, frames from the
    /// broker answer requests sent up to and including it.
    handshake_answered: bool,
    client_tokens: u8,
    broker_tokens: u8,
}

impl LegacySaslExchange {
    /// Whether the broker frame just counted was the last of the
    /// exchange. See [`LegacySaslMechanism`].
    const fn ends_with(self, broker_frame: &[u8]) -> bool {
        match self.mechanism {
            LegacySaslMechanism::Plain | LegacySaslMechanism::OAuthBearer => {
                self.client_tokens >= 1 && broker_frame.is_empty()
            }
            LegacySaslMechanism::Scram => self.client_tokens >= 2 && self.broker_tokens >= 2,
            LegacySaslMechanism::Gssapi | LegacySaslMechanism::Other => false,
        }
    }
}

/// What a frame from the broker is, on a given connection.
enum BrokerFrame {
    /// A Kafka response, with the request it answers when one is waiting.
    Response(Option<PendingRequest>),
    /// A bare SASL token.
    SaslToken,
}

fn in_flight_limit_reached() -> io::Error {
    io::Error::other(format!(
        "proxy correlation map limit reached ({MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION})"
    ))
}

/// Whether the header prefix is that of a request this build has a
/// schema for.
fn is_kafka_request(header: RequestHeaderPeek) -> bool {
    ApiKey::try_from(header.api_key)
        .is_ok_and(|api| (0..=api.valid_versions().max).contains(&header.api_version))
}

impl CorrelationMap {
    #[cfg(test)]
    pub fn record_request(&self, corr_id: i32, header: RequestHeaderPeek) -> io::Result<()> {
        self.record_request_at(corr_id, header, None)
    }

    pub fn record_request_at(
        &self,
        corr_id: i32,
        header: RequestHeaderPeek,
        observed_nanos: Option<u64>,
    ) -> io::Result<()> {
        self.await_on_the_wire(corr_id, header)?;
        let mut inner = self.inner.lock();
        if !inner.contains_key(&corr_id) && inner.len() >= MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION {
            return Err(in_flight_limit_reached());
        }
        inner.insert(
            corr_id,
            PendingRequest {
                header,
                sent_at: Instant::now(),
                observed_nanos,
            },
        );
        drop(inner);
        Ok(())
    }

    pub fn take_response(&self, corr_id: i32) -> Option<PendingRequest> {
        self.inner.lock().remove(&corr_id)
    }

    /// Note for the pump that a response to `header` is due. See
    /// `on_the_wire`.
    fn await_on_the_wire(&self, corr_id: i32, header: RequestHeaderPeek) -> io::Result<()> {
        let mut on_the_wire = self.on_the_wire.lock();
        if !on_the_wire.contains_key(&corr_id)
            && on_the_wire.len() >= MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION
        {
            return Err(in_flight_limit_reached());
        }
        on_the_wire.insert(corr_id, (header.api_key, header.api_version));
        drop(on_the_wire);
        Ok(())
    }

    /// `(api_key, api_version)` of the request a frame from the broker
    /// answers, going by its first four bytes and nothing else.
    fn answered_on_the_wire(&self, corr_id: i32) -> Option<(i16, i16)> {
        self.on_the_wire.lock().remove(&corr_id)
    }

    /// Whether a frame from the client is a bare SASL token rather than
    /// a Kafka request. Opens the exchange on a `SaslHandshake` v0, and
    /// opens a new one on a `SaslHandshake` v0 sent inside it.
    ///
    /// On a connection that never sends one, this is a lock and two
    /// comparisons per frame.
    fn client_frame_is_sasl_token(&self, header: Option<RequestHeaderPeek>, frame: &[u8]) -> bool {
        let handshake =
            header.filter(|h| h.api_key == API_KEY_SASL_HANDSHAKE && h.api_version == 0);
        let mut exchange = self.legacy_sasl.lock();
        let is_token = match exchange.as_mut() {
            None => false,
            Some(open)
                if open.mechanism == LegacySaslMechanism::Gssapi
                    && header.is_some_and(is_kafka_request) =>
            {
                false
            }
            // A new handshake starts the exchange over (below). Counted
            // as a token it would shift the count, and the exchange
            // would end a frame early. The header is enough for that:
            // starting over can only prolong the redaction. Being
            // shown takes more, the frame has to be a handshake whole.
            Some(_) if handshake.is_some() => !is_whole_sasl_handshake_v0(frame),
            Some(open) => {
                open.client_tokens = open.client_tokens.saturating_add(1);
                true
            }
        };
        if !is_token || handshake.is_some() {
            *exchange = handshake.map(|h| LegacySaslExchange {
                mechanism: LegacySaslMechanism::named_in(frame),
                handshake_corr_id: h.corr_id,
                handshake_answered: false,
                client_tokens: 0,
                broker_tokens: 0,
            });
        }
        is_token
    }

    /// Pair a frame from the broker with its request, unless the
    /// connection is inside a SASL exchange and the frame is one of its
    /// tokens. Closes the exchange on the token that ends it, or at
    /// once if the broker refuses the handshake.
    fn classify_broker_frame(&self, corr_id: i32, frame: &[u8]) -> BrokerFrame {
        let mut exchange = self.legacy_sasl.lock();
        let Some(open) = exchange.as_mut() else {
            return BrokerFrame::Response(self.take_response(corr_id));
        };
        if !open.handshake_answered {
            let Some(pending) = self.take_response(corr_id) else {
                return BrokerFrame::SaslToken;
            };
            if corr_id == open.handshake_corr_id && pending.header.api_key == API_KEY_SASL_HANDSHAKE
            {
                if sasl_handshake_was_refused(frame) {
                    *exchange = None;
                } else {
                    open.handshake_answered = true;
                }
            }
            return BrokerFrame::Response(Some(pending));
        }
        // No look-up from here on: the first four bytes of a token are
        // not a correlation id, and must not consume an entry they
        // happen to spell.
        open.broker_tokens = open.broker_tokens.saturating_add(1);
        if open.ends_with(frame) {
            *exchange = None;
        }
        BrokerFrame::SaslToken
    }
}

/// Monotonic, never-zero connection identifier. Used as the pairing
/// key for `(corr_id, connection_id)` in the inspector — same field
/// as the rdkafka-client mode's `connection_id` (which forwards the
/// librdkafka `broker_id`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ConnectionId(pub u64);

/// Direction of a tapped frame, from the proxy's point of view.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProxyDirection {
    /// Frame came in from the connecting Kafka client → going to upstream.
    ClientToUpstream,
    /// Frame came back from upstream → going to the connecting client.
    UpstreamToClient,
}

/// Atomic monotonic generator for `ConnectionId`. One global counter
/// is fine — these are session-scoped and never persisted.
static NEXT_CONNECTION_ID: AtomicU64 = AtomicU64::new(1);

#[must_use]
pub fn next_connection_id() -> ConnectionId {
    ConnectionId(NEXT_CONNECTION_ID.fetch_add(1, Ordering::Relaxed))
}

/// Drive both directions of one client/upstream pair. Returns when
/// either side closes its half. Errors short-circuit and propagate to
/// the caller — the spawn site logs and drops the pump.
///
/// `tap` is invoked synchronously per frame, *before* forwarding, so
/// the inspector observes frames in arrival order. The callback must
/// not block: in production it just pushes into the correlator's
/// ring-buffer mutex (~µs).
///
/// Test-only: production runs `run_pump_with_rewrite`, which also
/// drives `ProtoCorrelator` + per-API rewriting. This minimal pump is
/// retained as a wire-loop sanity fixture in `proxy_tests`.
#[cfg(test)]
pub async fn run_pump<U, F>(
    conn_id: ConnectionId,
    client: TcpStream,
    upstream: U,
    tap: F,
) -> io::Result<()>
where
    U: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    F: Fn(ProxyDirection, ConnectionId, &Bytes) + Send + Sync + 'static,
{
    let mut client_framed = framed_kafka(client);
    let mut upstream_framed = framed_kafka(upstream);

    loop {
        tokio::select! {
            // Client → upstream
            frame = client_framed.next() => {
                let Some(frame) = frame else { break; };
                let frame = frame?;
                let bytes = frame.freeze();
                tap(ProxyDirection::ClientToUpstream, conn_id, &bytes);
                upstream_framed.send(bytes).await?;
            }
            // Upstream → client
            frame = upstream_framed.next() => {
                let Some(frame) = frame else { break; };
                let frame = frame?;
                let bytes = frame.freeze();
                tap(ProxyDirection::UpstreamToClient, conn_id, &bytes);
                client_framed.send(bytes).await?;
            }
        }
    }
    Ok(())
}

/// Per-frame pump variant that records every event in the
/// `ProtoCorrelator` AND rewrites response payloads carrying broker /
/// coordinator addresses (`Metadata`, `FindCoordinator`,
/// `DescribeCluster`) so the client's follow-up connections come back
/// through Kapture's local listeners instead of bypassing us.
/// Correlator sees the **original** bytes (Wireshark-style); only
/// forwarded bytes are rewritten. On rewrite failure the original
/// frame is forwarded verbatim and logged at `warn!` — frames are
/// never silently dropped.
///
/// # Errors
/// Bubbles up `io::Error` from the underlying TCP read/write.
#[allow(
    clippy::too_many_arguments,
    clippy::too_many_lines,
    clippy::cognitive_complexity
)]
pub async fn run_pump_with_rewrite<U>(
    conn_id: ConnectionId,
    local_port: u16,
    mut client_framed: Framed<TcpStream, LengthDelimitedCodec>,
    upstream: U,
    correlator: Arc<ProtoCorrelator>,
    corr_map: Arc<CorrelationMap>,
    provisioner: Arc<dyn BrokerProvisioner>,
    record_sink: RecordSink,
    topic_ids: Arc<TopicIdMap>,
) -> io::Result<()>
where
    U: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let mut upstream_framed = framed_kafka(upstream);

    // Per-session map of in-flight Produce requests keyed by corr_id.
    // The producer always wires `base_offset = 0` on outgoing records
    // (the broker assigns the real offset and replies in the
    // ProduceResponse). Defer emission of Produce-side records until
    // the matching response lands so the Messages tab shows the offset
    // the broker actually assigned, instead of a confusing 0.
    //
    // The bucket holds (record, partition, index_within_partition);
    // final offset = base_offset_for_(topic, partition) + index.
    //
    // `acks=0` is emitted immediately (offset unknown): no response can
    // arrive, and `build_proto_event` never put the request in the
    // correlation map for the same reason. Acked requests
    // are held as raw `Bytes`-backed records under explicit count + byte
    // budgets; expensive hex/JSON materialization waits for the response.
    let mut pending_produce: HashMap<i32, Vec<(ExtractedRecord, i32, usize)>> = HashMap::new();
    let mut pending_produce_records = 0usize;
    let mut pending_produce_bytes = 0usize;

    loop {
        tokio::select! {
            // Client → upstream
            frame = client_framed.next() => {
                let Some(frame) = frame else { break; };
                let frame = frame?;
                let bytes = frame.freeze();
                let event = build_proto_event(
                    ProxyDirection::ClientToUpstream,
                    conn_id,
                    local_port,
                    &bytes,
                    &corr_map,
                )?;
                let req_api_key = i16::try_from(event.api_key).unwrap_or(-1);
                let req_api_version = i16::try_from(event.api_version).unwrap_or(-1);
                let corr_id = event.corr_id;
                // Forward first. Analysis and record extraction are
                // observability work and must not inflate broker-facing
                // request latency.
                upstream_framed.send(bytes.clone()).await?;
                correlator.enqueue_event(event);
                if req_api_key == 0 {
                    // Produce request — extract records before forwarding.
                    // v13+ replaced the topic-name field with topic_id
                    // (KIP-516 phase 2), so the extractor needs the
                    // cluster-wide topic-id map to surface a name.
                    //
                    // Hold the records in `pending_produce` instead of
                    // emitting; the matching response side fills in the
                    // broker-assigned offset and pushes them downstream.
                    if let Some(request) =
                        extract_produce_request_bytes(req_api_version, bytes.clone(), &topic_ids)
                    {
                        correlator.record_extraction_drop(request.unreadable_records);
                        let records_bytes = request.records.iter().fold(0usize, |total, record| {
                            total.saturating_add(record.retained_payload_bytes())
                        });
                        if request.acks == 0 {
                            for mut record in request.records {
                                record.offset = -1;
                                record_sink(extracted_to_captured(record, conn_id.0));
                            }
                            continue;
                        }
                        if pending_produce_records.saturating_add(request.records.len())
                            > MAX_PENDING_PRODUCE_RECORDS
                            || pending_produce_bytes.saturating_add(records_bytes)
                                > MAX_PENDING_PRODUCE_BYTES
                        {
                            correlator.record_extraction_drop(request.records.len());
                            continue;
                        }
                        let mut bucket: Vec<(ExtractedRecord, i32, usize)> =
                            Vec::with_capacity(request.records.len());
                        // Track a counter per (topic, partition) so we can
                        // compute each record's index within its partition:
                        // final offset = base_offset(topic, partition) + index.
                        // Two topics routinely share a partition number in
                        // one request, so the number alone is not a key.
                        let mut idx_per_partition: HashMap<(String, i32), usize> = HashMap::new();
                        for rec in request.records {
                            let partition = rec.partition;
                            let idx = idx_per_partition
                                .entry((rec.topic.clone(), partition))
                                .or_insert(0);
                            bucket.push((rec, partition, *idx));
                            *idx += 1;
                        }
                        pending_produce_records = pending_produce_records.saturating_add(bucket.len());
                        pending_produce_bytes = pending_produce_bytes.saturating_add(records_bytes);
                        if let Some(replaced) = pending_produce.insert(corr_id, bucket) {
                            pending_produce_records = pending_produce_records.saturating_sub(replaced.len());
                            pending_produce_bytes = pending_produce_bytes.saturating_sub(
                                replaced.iter().fold(0usize, |total, (record, _, _)| {
                                    total.saturating_add(record.retained_payload_bytes())
                                }),
                            );
                            correlator.record_extraction_drop(replaced.len());
                        }
                    }
                }
            }
            // Upstream → client (with rewrite)
            frame = upstream_framed.next() => {
                let Some(frame) = frame else { break; };
                let frame = frame?;
                let bytes = frame.freeze();
                let Tapped { event, answers } = tap_frame(
                    ProxyDirection::UpstreamToClient,
                    conn_id,
                    local_port,
                    &bytes,
                    &corr_map,
                    None,
                    0.0,
                )?;
                let api_key = i16::try_from(event.api_key).unwrap_or(-1);
                let api_version = i16::try_from(event.api_version).unwrap_or(-1);
                let corr_id = event.corr_id;
                let event_connection_id = event.connection_id;
                // By what the frame answers on the wire, never by the
                // event: a redacted event names no API, and the client
                // would be handed the brokers' own addresses.
                let forward = if let Some((request_api_key, request_api_version)) = answers {
                    match crate::proxy_rewrite::rewrite_response_bytes(
                        request_api_key,
                        request_api_version,
                        &bytes,
                        provisioner.as_ref(),
                        &topic_ids,
                    )
                    .await
                    {
                        Ok(Some(rewritten)) => rewritten,
                        Ok(None) => bytes.clone(),
                        Err(err) => {
                            warn!(error = %err, "rewrite failed; forwarding verbatim");
                            bytes.clone()
                        }
                    }
                } else {
                    bytes.clone()
                };
                client_framed.send(forward).await?;
                correlator.enqueue_event(event);
                if api_key == 0 {
                    // Produce response — back-fill broker-assigned
                    // offsets onto the records we held from the matching
                    // request, then emit. If no pending bucket exists
                    // (e.g. extraction failed earlier), this is a no-op.
                    if let Some(bucket) = pending_produce.remove(&corr_id) {
                        pending_produce_records = pending_produce_records.saturating_sub(bucket.len());
                        pending_produce_bytes = pending_produce_bytes.saturating_sub(
                            bucket.iter().fold(0usize, |total, (record, _, _)| {
                                total.saturating_add(record.retained_payload_bytes())
                            }),
                        );
                        let offsets =
                            extract_produce_offsets_bytes(api_version, bytes.clone(), &topic_ids)
                                .unwrap_or_default();
                        for (mut record, partition, idx) in bucket {
                            if let Some(&base) = offsets.get(&(record.topic.clone(), partition)) {
                                // base + idx fits in i64 for any realistic
                                // batch — Kafka offsets are i64 and the
                                // index is bounded by the request batch
                                // size (well below i64::MAX). try_from
                                // pacifies the (theoretical) usize→i64
                                // wrap on 64-bit targets without
                                // changing observable behaviour.
                                let idx_i64 = i64::try_from(idx).unwrap_or(i64::MAX);
                                record.offset = base.saturating_add(idx_i64);
                            }
                            record_sink(extracted_to_captured(record, conn_id.0));
                        }
                    }
                }
                if api_key == 1 {
                    // Fetch response — extract records before forwarding.
                    // `bytes` is the codec output (no wire size prefix);
                    // it starts at the ResponseHeader, which is what
                    // `extract_from_fetch_response` expects. Stamp the
                    // (corr_id, connection_id) of this very response
                    // frame onto each record so the Messages tab can
                    // jump back to it.
                    if let Some(fetched) = extract_from_fetch_response_bytes(
                        api_version,
                        bytes.clone(),
                        &topic_ids,
                        corr_id,
                        event_connection_id,
                    ) {
                        correlator.record_extraction_drop(fetched.unreadable_records);
                        for rec in fetched.records {
                            record_sink(extracted_to_captured(rec, conn_id.0));
                        }
                    }
                }
            }
        }
    }
    Ok(())
}

fn is_produce_without_response(header: RequestHeaderPeek, frame: &[u8]) -> bool {
    header.api_key == API_KEY_PRODUCE && produce_request_acks(header.api_version, frame) == Some(0)
}

/// Build the `ProtoEvent` for one tapped frame. On the request path,
/// peek the header and stash it in `corr_map`; on the response path,
/// look up the matching request to recover `(api_key, api_version)`
/// and RTT. `payload` re-prepends the 4-byte BE size prefix so the
/// existing `proto_decode::decode_frame` parser keeps working
/// unchanged; `payload_size` is the WIRE size including that prefix.
/// `connection_id` is the proxy's per-TCP-connection id (u64
/// truncated to i32). `local_port` is the proxy listener port that
/// owned the pump that produced this frame — stamped on the event so
/// downstream views can aggregate per-broker without a connection→
/// listener side-table.
///
/// A frame that is a bare SASL token (the connection sent a
/// `SaslHandshake` v0 the broker did not refuse and its exchange is
/// not over, see [`LegacySaslMechanism`]) gives the event nothing: the
/// event is a placeholder. What the pump forwards and rewrites does
/// not follow from the event, see `CorrelationMap::on_the_wire`.
pub fn build_proto_event(
    dir: ProxyDirection,
    conn_id: ConnectionId,
    local_port: u16,
    frame: &[u8],
    corr_map: &CorrelationMap,
) -> io::Result<ProtoEvent> {
    build_proto_event_at(dir, conn_id, local_port, frame, corr_map, None, 0.0)
}

#[allow(clippy::too_many_arguments)]
pub fn build_proto_event_at(
    dir: ProxyDirection,
    conn_id: ConnectionId,
    local_port: u16,
    frame: &[u8],
    corr_map: &CorrelationMap,
    observed_nanos: Option<u64>,
    capture_lag_ms: f64,
) -> io::Result<ProtoEvent> {
    tap_frame(
        dir,
        conn_id,
        local_port,
        frame,
        corr_map,
        observed_nanos,
        capture_lag_ms,
    )
    .map(|tapped| tapped.event)
}

/// One frame, seen twice: what the inspector is shown of it, and what
/// it is on the wire.
struct Tapped {
    event: ProtoEvent,
    /// For a frame from the broker, `(api_key, api_version)` of the
    /// request it answers. Read off the wire alone, whatever `event`
    /// says: inside a SASL exchange `event` is a placeholder.
    answers: Option<(i16, i16)>,
}

fn tap_frame(
    dir: ProxyDirection,
    conn_id: ConnectionId,
    local_port: u16,
    frame: &[u8],
    corr_map: &CorrelationMap,
    observed_nanos: Option<u64>,
    capture_lag_ms: f64,
) -> io::Result<Tapped> {
    let payload_size = frame.len() + 4;
    // Mask to the positive i32 range (0..=i32::MAX) so the truncation
    // is lossless within that range and `try_from` cannot fail. The
    // `unwrap_or(i32::MAX)` is unreachable but satisfies clippy's
    // `unwrap_used` deny without a panic path.
    let connection_id = i32::try_from(conn_id.0 & 0x7FFF_FFFF).unwrap_or(i32::MAX);

    let mut answers = None;
    let event = match dir {
        ProxyDirection::ClientToUpstream => {
            let header = peek_request_header(frame);
            // A Produce sent with `acks=0` is the one request that gets no
            // response. Tracked, it would sit in the map until the cap is
            // reached and the connection or tap session is ended for it.
            let awaited = header.filter(|h| !is_produce_without_response(*h, frame));
            if corr_map.client_frame_is_sasl_token(header, frame) {
                // Hidden from the inspector, not from the pump: if this
                // is a request after all, its response is rewritten as
                // it would be outside the exchange.
                if let Some(h) = awaited {
                    corr_map.await_on_the_wire(h.corr_id, h)?;
                }
                return Ok(Tapped {
                    event: sasl_token_event(
                        ProtoDirection::Send,
                        connection_id,
                        local_port,
                        payload_size,
                        capture_lag_ms,
                    ),
                    answers,
                });
            }
            let payload = inspector_copy(frame);
            if let Some(h) = awaited {
                corr_map.record_request_at(h.corr_id, h, observed_nanos)?;
            }
            let api_key_i32 = header.map_or(-1, |h| i32::from(h.api_key));
            // Redact SaslAuthenticate request bodies BEFORE we hand the
            // payload off to the inspector. The forwarded `Bytes` in the
            // pump is a separate buffer — it's untouched, so the broker
            // still sees the real credentials. Only the in-process
            // ring-buffer copy gets the placeholder.
            let inspector_payload = if api_key_i32 == API_KEY_SASL_AUTHENTICATE {
                redact_sasl_authenticate_body(payload)
            } else {
                payload
            };
            ProtoEvent {
                observed_at: Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Micros, true),
                queued_at: Instant::now(),
                direction: ProtoDirection::Send,
                api_key: api_key_i32,
                api_version: header.map_or(-1, |h| i32::from(h.api_version)),
                corr_id: header.map_or(0, |h| h.corr_id),
                connection_id,
                local_port,
                payload_size,
                rtt_ms: 0.0,
                capture_lag_ms,
                payload: inspector_payload,
                frame_error: None,
            }
        }
        ProxyDirection::UpstreamToClient => {
            // Response wire prefix is just the 4-byte correlation id.
            let corr_id = if frame.len() >= 4 {
                i32::from_be_bytes([frame[0], frame[1], frame[2], frame[3]])
            } else {
                0
            };
            answers = corr_map.answered_on_the_wire(corr_id);
            let pending = match corr_map.classify_broker_frame(corr_id, frame) {
                BrokerFrame::Response(pending) => pending,
                BrokerFrame::SaslToken => {
                    return Ok(Tapped {
                        event: sasl_token_event(
                            ProtoDirection::Recv,
                            connection_id,
                            local_port,
                            payload_size,
                            capture_lag_ms,
                        ),
                        answers,
                    });
                }
            };
            let payload = inspector_copy(frame);
            let rtt_ms = pending.map_or(0.0, |p| p.rtt_at(Instant::now(), observed_nanos));
            let api_key = pending.map_or(-1, |p| i32::from(p.header.api_key));
            let api_version = pending.map_or(-1, |p| p.header.api_version);
            // The SCRAM server messages are credential material as well;
            // the inspector copy keeps every field but `auth_bytes`.
            let inspector_payload = if api_key == API_KEY_SASL_AUTHENTICATE {
                redact_sasl_authenticate_response(payload, api_version)
            } else {
                payload
            };
            ProtoEvent {
                observed_at: Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Micros, true),
                queued_at: Instant::now(),
                direction: ProtoDirection::Recv,
                api_key,
                api_version: i32::from(api_version),
                corr_id,
                connection_id,
                local_port,
                payload_size,
                rtt_ms,
                capture_lag_ms,
                payload: inspector_payload,
                frame_error: None,
            }
        }
    };
    Ok(Tapped { event, answers })
}

/// The frame as the inspector keeps it: the 4-byte size prefix back in
/// front, the body capped at `PROTO_PAYLOAD_CAP`.
fn inspector_copy(frame: &[u8]) -> Vec<u8> {
    let body_len_i32 = i32::try_from(frame.len()).unwrap_or(i32::MAX);
    let body_take = frame.len().min(PROTO_PAYLOAD_CAP - 4);
    let mut payload = Vec::with_capacity(body_take + 4);
    payload.extend_from_slice(&body_len_i32.to_be_bytes());
    payload.extend_from_slice(&frame[..body_take]);
    payload
}

/// The event for a bare SASL token. Nothing of the frame goes in: not
/// its bytes, and not an `api_key`, `api_version` or `corr_id` read out
/// of its first eight, which would be the start of a user name, or of
/// a password after a short one.
///
/// It is shown as `SaslAuthenticate`, the API that has carried this
/// same exchange since KIP-152, so that whatever already treats that
/// key as credentials does so here.
fn sasl_token_event(
    direction: ProtoDirection,
    connection_id: i32,
    local_port: u16,
    payload_size: usize,
    capture_lag_ms: f64,
) -> ProtoEvent {
    ProtoEvent {
        observed_at: Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Micros, true),
        queued_at: Instant::now(),
        direction,
        api_key: API_KEY_SASL_AUTHENTICATE,
        api_version: 0,
        corr_id: 0,
        connection_id,
        local_port,
        payload_size,
        rtt_ms: 0.0,
        capture_lag_ms,
        payload: redacted_sasl_token(),
        frame_error: None,
    }
}

pub use crate::proxy_broker_map::BrokerMap;
pub use crate::proxy_handle::ProxyHandle;
pub use crate::proxy_upstream::{UpstreamSaslConfig, UpstreamSaslMechanism, UpstreamTlsConfig};

#[cfg(test)]
#[allow(clippy::unwrap_used)]
#[path = "proxy_tests.rs"]
mod tests;
