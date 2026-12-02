use std::sync::Arc;
use std::time::Duration;

use serde::Serialize;
use tauri::{AppHandle, Emitter, Manager, State};
use tracing::info;

use serde::Deserialize;

use crate::anti_patterns::{AntiPatternsSnapshot, DetectorConfig};
use crate::correlator::{
    DecodedBodyResult, ProtoCorrelator, ProtoFrame, ProtoFrameSummary, ProtoFramesDelta,
};
use crate::error::{KaptureError, Result};
use crate::filter::CompiledFilter;
use crate::mcp::McpServerStatus;
use crate::message::{CapturedMessage, MessageSummary};
use crate::proxy_upstream::{
    test_upstream, UpstreamSaslConfig, UpstreamSaslMechanism, UpstreamTlsConfig,
};
use crate::ring_buffer::CaptureStats;
use crate::session_stats::SessionStats;
use crate::state::AppState;

#[derive(Debug, Serialize)]
pub struct AppInfo {
    pub name: &'static str,
    pub version: &'static str,
    pub status: &'static str,
    /// Host OS (`std::env::consts::OS`: "macos", "linux", "windows", …).
    /// The frontend uses this to hide Unix-only features (JVM tap) on
    /// Windows.
    pub os: &'static str,
}

#[tauri::command]
pub const fn app_info() -> AppInfo {
    AppInfo {
        name: env!("CARGO_PKG_NAME"),
        version: env!("CARGO_PKG_VERSION"),
        status: "ok",
        os: std::env::consts::OS,
    }
}

/// What the MCP modal shows. Only `Listening` carries a URL and a
/// token: when nothing of ours holds the port, an agent configured from
/// the modal would send the bearer token to whatever does.
#[derive(Debug, Serialize)]
#[serde(
    tag = "status",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum McpInfo {
    Listening {
        url: String,
        port: u16,
        token: String,
        token_path: String,
    },
    Starting,
    Failed {
        port: u16,
        reason: String,
        port_in_use: bool,
        /// Present when the port is held by another program and an
        /// earlier run issued a token: the file to delete to have
        /// another issued. Never the token.
        #[serde(skip_serializing_if = "Option::is_none")]
        issued_token_path: Option<String>,
    },
}

impl McpInfo {
    /// The token is the one the running server checks requests
    /// against, carried by the status since start. The file is not
    /// read again: it may have changed, and what it holds now is not
    /// what a client has to send.
    #[must_use]
    pub fn from_status(status: McpServerStatus) -> Self {
        match status {
            McpServerStatus::Starting => Self::Starting,
            McpServerStatus::Failed {
                port,
                reason,
                port_in_use,
                issued_token_path,
            } => Self::Failed {
                port,
                reason,
                port_in_use,
                issued_token_path: issued_token_path
                    .map(|path| path.to_string_lossy().into_owned()),
            },
            McpServerStatus::Listening {
                port,
                token,
                token_path,
            } => Self::Listening {
                url: format!("http://127.0.0.1:{port}/mcp"),
                port,
                token: token.expose().to_owned(),
                token_path: token_path.to_string_lossy().into_owned(),
            },
        }
    }
}

/// Return what the UI needs to render a copy-paste-ready config
/// snippet — or, when the server is not serving, why there is none.
#[tauri::command]
pub fn mcp_info(state: State<'_, AppState>) -> McpInfo {
    McpInfo::from_status(state.mcp_server_status())
}

fn empty_to_none(value: Option<String>) -> Option<String> {
    value.and_then(|s| if s.trim().is_empty() { None } else { Some(s) })
}

/// IPC batching cadence + chunk size. 50 ms is short enough to feel
/// live in the UI (the rAF batcher flushes in <16 ms anyway) and long
/// enough to coalesce a high-rate stream into ~1 emit per render
/// frame. 256 is the max chunk; any longer and the JSON payload
/// itself becomes the bottleneck.
const MESSAGE_BATCH_FLUSH_INTERVAL: Duration = Duration::from_millis(50);
const MESSAGE_BATCH_FLUSH_LEN: usize = 256;

/// Apply the active filter, drain `pending`, and emit one batch of
/// message summaries. The full `CapturedMessage` stays in the ring
/// buffer; the GUI fetches it lazily via `inspect_message_by_id`
/// when the user selects a row. Measured: 4 KiB payload yields a
/// 41 KiB `CapturedMessage` JSON vs ~500 B as a summary — at 3 k msg/s
/// that's the difference between 130 MB/s and 1.5 MB/s of IPC.
///
/// The vec is left empty (capacity preserved) so the caller can keep
/// reusing it.
fn emit_message_batch(
    app: &AppHandle,
    buffer: &crate::ring_buffer::RingBuffer,
    filter: &Arc<parking_lot::RwLock<Option<crate::filter::CompiledFilter>>>,
    pending: &mut Vec<String>,
) {
    if pending.is_empty() {
        return;
    }
    let summaries: Vec<MessageSummary> = {
        // Brief read-lock on the filter; clone the optional Arc once
        // to avoid holding the lock while we walk the batch.
        let guard = filter.read();
        let f = guard.as_ref().cloned();
        drop(guard);
        let summaries = buffer.project_recent_ids(pending, |message| {
            f.as_ref()
                .is_none_or(|filter| filter.matches(message))
                .then(|| MessageSummary::from_full(message))
        });
        pending.clear();
        summaries
    };
    if !summaries.is_empty() {
        let _ = app.emit("kapture:messages", &summaries);
    }
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProbeResult {
    pub bootstrap_servers: Option<String>,
    pub schema_registry_url: Option<String>,
    pub flavour: Option<String>,
}

/// Probe well-known localhost ports for a running Kafka + Schema Registry
/// pair. Returns the first reachable broker and the matching SR if the
/// flavour is recognised. Pure TCP probe — no Kafka protocol exchange — so
/// this never authenticates and is safe to run with no user input.
#[tauri::command]
pub async fn probe_localhost_brokers() -> ProbeResult {
    use tokio::net::TcpStream;
    use tokio::time::timeout;

    // (port, flavour-label, paired-SR-port). SR is also probed
    // independently in case it's the only piece running.
    const CANDIDATES: &[(u16, &str, u16)] = &[
        (19092, "Redpanda", 18081),
        (29092, "Apache Kafka", 28081),
        (9092, "Apache Kafka", 8081),
    ];
    const PROBE_TIMEOUT: Duration = Duration::from_millis(200);

    let mut bootstrap = None;
    let mut sr = None;
    let mut flavour = None;
    for (port, label, sr_port) in CANDIDATES {
        let broker_ok = timeout(
            PROBE_TIMEOUT,
            TcpStream::connect(format!("127.0.0.1:{port}")),
        )
        .await
        .ok()
        .and_then(std::result::Result::ok)
        .is_some();
        if broker_ok && bootstrap.is_none() {
            bootstrap = Some(format!("localhost:{port}"));
            flavour = Some((*label).to_owned());
        }
        let sr_ok = timeout(
            PROBE_TIMEOUT,
            TcpStream::connect(format!("127.0.0.1:{sr_port}")),
        )
        .await
        .ok()
        .and_then(std::result::Result::ok)
        .is_some();
        if sr_ok && sr.is_none() {
            sr = Some(format!("http://localhost:{sr_port}"));
        }
    }
    ProbeResult {
        bootstrap_servers: bootstrap,
        schema_registry_url: sr,
        flavour,
    }
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProxyStatus {
    pub listen_addr: String,
    pub upstream: String,
}

/// TLS args for the upstream connection. Mirrors `UpstreamTlsConfig`
/// with serde-friendly types so the GUI can pass it through `invoke`.
#[derive(Default, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProxyTlsArgs {
    /// SNI / cert hostname. Defaults to the bootstrap host parsed from
    /// `upstream` when the GUI leaves this empty (caller decides — the
    /// command takes the value as-is).
    pub server_name: String,
    pub ca_path: Option<String>,
    #[serde(default)]
    pub skip_hostname_verification: bool,
}

impl ProxyTlsArgs {
    /// Where a TLS configuration submitted by the GUI or by an MCP tool
    /// becomes one the proxy uses, or is turned down in words.
    ///
    /// # Errors
    /// What [`UpstreamTlsConfig::validate`] refuses.
    pub fn into_config(self) -> Result<UpstreamTlsConfig> {
        let config = UpstreamTlsConfig {
            server_name: self.server_name,
            ca_path: empty_to_none(self.ca_path).map(std::path::PathBuf::from),
            skip_hostname_verification: self.skip_hostname_verification,
        };
        config.validate().map_err(KaptureError::Config)?;
        Ok(config)
    }
}

/// SASL credentials for the upstream connection. Supports `PLAIN`,
/// `SCRAM-SHA-256`, and `SCRAM-SHA-512` (case-insensitive).
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProxySaslArgs {
    /// One of `"PLAIN"`, `"SCRAM-SHA-256"`, `"SCRAM-SHA-512"`. Case-insensitive.
    pub mechanism: String,
    pub username: String,
    pub password: String,
}

impl std::fmt::Debug for ProxySaslArgs {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProxySaslArgs")
            .field("mechanism", &self.mechanism)
            .field("username", &self.username)
            .field("password", &"<redacted>")
            .finish()
    }
}

impl ProxySaslArgs {
    fn into_config(self) -> Result<UpstreamSaslConfig> {
        let mechanism = match self.mechanism.to_uppercase().as_str() {
            "PLAIN" => UpstreamSaslMechanism::Plain,
            "SCRAM-SHA-256" => UpstreamSaslMechanism::ScramSha256,
            "SCRAM-SHA-512" => UpstreamSaslMechanism::ScramSha512,
            other => {
                return Err(KaptureError::Config(format!(
                    "unsupported upstream SASL mechanism `{other}` (supported: PLAIN, SCRAM-SHA-256, SCRAM-SHA-512)"
                )));
            }
        };
        if self.username.is_empty() || self.password.is_empty() {
            return Err(KaptureError::Config(
                "upstream SASL username and password must be non-empty".to_owned(),
            ));
        }
        Ok(UpstreamSaslConfig {
            mechanism,
            username: self.username,
            password: self.password,
        })
    }
}

/// Start the proxy listener. Bound to `127.0.0.1:listen_port`. The
/// previous capture (if any) is stopped first so client mode and
/// proxy mode are mutually exclusive — exactly one Protocol tab at
/// a time.
#[tauri::command]
pub async fn start_proxy(
    state: State<'_, AppState>,
    app: AppHandle,
    upstream: String,
    listen_port: u16,
    upstream_tls: Option<ProxyTlsArgs>,
    upstream_sasl: Option<ProxySaslArgs>,
    schema_registry_url: Option<String>,
) -> Result<ProxyStatus> {
    let tls = upstream_tls.map(ProxyTlsArgs::into_config).transpose()?;
    let sasl = upstream_sasl.map(ProxySaslArgs::into_config).transpose()?;
    let registry = schema_registry_url
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty());
    start_proxy_impl(
        &app,
        &state,
        upstream,
        listen_port,
        tls,
        sasl,
        registry,
        false,
    )
    .await
}

/// Implementation shared between the Tauri command and the MCP
/// `kapture_set_proxy_target` tool. The argument layering mirrors
/// `start_capture_from_profile` in `mcp.rs`.
///
/// `mcp_authorized` MUST be `true` for the MCP path. When true, this
/// function re-checks `mcp_connect_allowed` immediately before claiming
/// the capture slot so a revoke that lands during the prior awaits
/// (`take_capture`, `take_proxy`) cannot be bypassed. The Tauri
/// command path passes `false` because the user clicking Connect IS
/// the explicit consent.
#[allow(
    clippy::too_many_arguments,
    clippy::too_many_lines,
    clippy::items_after_statements
)]
pub async fn start_proxy_impl(
    app: &AppHandle,
    state: &AppState,
    upstream: String,
    listen_port: u16,
    tls: Option<UpstreamTlsConfig>,
    sasl: Option<UpstreamSaslConfig>,
    schema_registry_url: Option<String>,
    mcp_authorized: bool,
) -> Result<ProxyStatus> {
    if let Some(handle) = state.take_proxy() {
        handle.stop().await;
    }
    // Re-check the MCP gate after the awaits above. A revocation that
    // lands while we were stopping the previous proxy must take
    // effect before we open new sockets. No awaits between this check
    // and `try_claim_proxy_slot` below.
    if mcp_authorized && !state.mcp_connect_allowed() {
        return Err(KaptureError::Config(
            "MCP-initiated proxy revoked before slot claim".to_owned(),
        ));
    }
    if !state.try_claim_proxy_slot() {
        return Err(KaptureError::AlreadyProxying);
    }
    // Fresh session: drop live ring + pinned snapshots from any
    // prior stop_proxy so the new session starts empty.
    state.buffer.clear();
    state.set_pinned_messages(None);
    state.set_pinned_proto_frames(None);
    // Schema Registry client lives for the proxy session — installed
    // here, cleared in `stop_proxy`. Per-session lifetime so a
    // profile change re-instantiates with a fresh LRU cache (schema
    // ids are scoped per registry).
    state.set_schema_registry(
        schema_registry_url
            .map(|url| Arc::new(crate::schema_registry::SchemaRegistryClient::new(url))),
    );

    let trimmed_upstream = upstream.trim().to_owned();
    if trimmed_upstream.is_empty() {
        state.release_proxy_slot();
        return Err(KaptureError::Config(
            "upstream must be non-empty".to_owned(),
        ));
    }

    let correlator = Arc::new(ProtoCorrelator::with_config(state.detector_config()));
    let mut cfg = crate::proxy::ProxyConfig::new(trimmed_upstream.clone(), listen_port);
    cfg.upstream_tls = tls;
    cfg.upstream_sasl = sasl;
    let buffer = Arc::clone(&state.buffer);
    let filter = Arc::clone(&state.filter);
    // IPC batching: per-event `emit` saturated the Tauri channel under
    // load (>5k msg/s caused producer-side latency to balloon to >5s).
    // Sink pushes only ids into a bounded mpsc; a batcher task resolves
    // summaries from the authoritative ring and drains on
    // a 50 ms timer or when the buffer hits MESSAGE_BATCH_FLUSH_LEN —
    // whichever first — and emits a single `kapture:messages` event
    // with a Vec. Full payloads exist only in the byte-bounded ring,
    // never in a second IPC backlog.
    let (msg_tx, mut msg_rx) = tokio::sync::mpsc::channel::<String>(2048);
    // Schema-resolver wiring: when the session has an SR client,
    // spawn a task that drains `(message_id, schema_id)` enqueued by
    // the sink, fetches the schema, and patches the ring-buffer
    // record. `try_send` is fire-and-forget so the proxy pump
    // never blocks on a full resolver queue (1024 outstanding is
    // generous; the LRU cache absorbs repeats).
    type SchemaResolverSender =
        tokio::sync::mpsc::Sender<(String, crate::schema_resolver::SchemaRef)>;
    let resolver_tx: Option<SchemaResolverSender> = if let Some(client) = state.schema_registry() {
        let (tx, rx) =
            tokio::sync::mpsc::channel::<(String, crate::schema_resolver::SchemaRef)>(1024);
        crate::schema_resolver::spawn(client, Arc::clone(&state.buffer), app.clone(), rx);
        Some(tx)
    } else {
        None
    };
    let sink: crate::proxy_handle::RecordSink = Arc::new(move |mut message| {
        // Stamp `schema_kind = NO_REGISTRY` synchronously when the
        // record has a schema reference but the session has no
        // registry — otherwise the UI would render "resolving…"
        // forever for a resolver that's never going to fire.
        let has_ref = message.schema_id.is_some() || message.schema_guid.is_some();
        if has_ref && resolver_tx.is_none() {
            message.schema_kind = Some("NO_REGISTRY".to_owned());
        }
        let message_id = message.id.clone();
        // Enqueue resolution. Header GUID path takes precedence over
        // legacy id path (mirrors `decode_on_inspect`); both paths
        // cannot coexist on a single record per the producer
        // contract (CP 8.1.1+ DualSchemaIdDeserializer).
        let schema_ref = message
            .schema_guid
            .as_deref()
            .map(|g| crate::schema_resolver::SchemaRef::Guid(g.to_owned()))
            .or_else(|| message.schema_id.map(crate::schema_resolver::SchemaRef::Id));
        buffer.push(message);
        if let (Some(tx), Some(schema_ref)) = (resolver_tx.as_ref(), schema_ref) {
            let _ = tx.try_send((message_id.clone(), schema_ref));
        }
        match msg_tx.try_send(message_id) {
            Ok(()) | Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => {}
            Err(tokio::sync::mpsc::error::TrySendError::Full(_)) => {
                buffer.record_ui_summary_drop();
            }
        }
    });
    let app_for_batcher = app.clone();
    let filter_for_batcher = Arc::clone(&filter);
    let buffer_for_batcher = Arc::clone(&state.buffer);
    tauri::async_runtime::spawn(async move {
        let mut pending: Vec<String> = Vec::with_capacity(MESSAGE_BATCH_FLUSH_LEN);
        let mut flush_timer = tokio::time::interval(MESSAGE_BATCH_FLUSH_INTERVAL);
        flush_timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                biased;
                // Drain whatever is on the channel right now into
                // `pending`. `recv_many` is bounded by capacity; we
                // top up to BATCH_FLUSH_LEN so the agent / UI never
                // sees an unbounded vector.
                n = msg_rx.recv_many(&mut pending, MESSAGE_BATCH_FLUSH_LEN) => {
                    if n == 0 {
                        // channel closed — stop_proxy dropped the sender.
                        if !pending.is_empty() {
                            emit_message_batch(&app_for_batcher, &buffer_for_batcher, &filter_for_batcher, &mut pending);
                        }
                        break;
                    }
                    if pending.len() >= MESSAGE_BATCH_FLUSH_LEN {
                        emit_message_batch(&app_for_batcher, &buffer_for_batcher, &filter_for_batcher, &mut pending);
                    }
                }
                _ = flush_timer.tick() => {
                    if !pending.is_empty() {
                        emit_message_batch(&app_for_batcher, &buffer_for_batcher, &filter_for_batcher, &mut pending);
                    }
                }
            }
        }
    });
    let handle = match crate::proxy::ProxyHandle::start(cfg, Arc::clone(&correlator), sink).await {
        Ok(h) => h,
        Err(err) => {
            state.release_proxy_slot();
            return Err(KaptureError::Proxy(err.to_string()));
        }
    };
    let listen_addr = handle.local_addr().to_string();
    state.install_proxy(handle, correlator);
    spawn_stats_emitter(app);
    info!(listen = %listen_addr, upstream = %trimmed_upstream, "proxy started");

    Ok(ProxyStatus {
        listen_addr,
        upstream: trimmed_upstream,
    })
}

/// Result of [`test_proxy_upstream`]. Reported back to the dialog
/// so the user gets a one-line OK/FAIL with handshake latency before
/// committing to a full `start_proxy`.
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TestUpstreamResult {
    pub ok: bool,
    pub latency_ms: f64,
    pub message: String,
    /// `Some(n)` when the broker replied to `ApiVersions` with `error_code == 0`.
    /// `None` on any failure (connect, TLS, SASL, decode).
    pub api_versions_count: Option<usize>,
}

/// Connect + handshake timeout for the Test button. A hung TLS or SASL
/// handshake against an unreachable broker must not lock up the UI;
/// 5s is generous for a healthy broker on the same continent.
const TEST_UPSTREAM_TIMEOUT: Duration = Duration::from_secs(5);

/// Probe the upstream the same way [`start_proxy`] would: open TCP,
/// optionally TLS-wrap, optionally run SASL, then exchange one
/// `ApiVersionsRequest` v3 and close. Fully ephemeral — does **not**
/// claim the proxy slot, opens no listening sockets, mutates no
/// `AppState`.
#[tauri::command]
pub async fn test_proxy_upstream(
    upstream: String,
    upstream_tls: Option<ProxyTlsArgs>,
    upstream_sasl: Option<ProxySaslArgs>,
) -> TestUpstreamResult {
    let trimmed = upstream.trim().to_owned();
    if trimmed.is_empty() {
        return TestUpstreamResult {
            ok: false,
            latency_ms: 0.0,
            message: "upstream must be non-empty".to_owned(),
            api_versions_count: None,
        };
    }
    let (host, port) = match split_host_port(&trimmed) {
        Ok(parts) => parts,
        Err(message) => {
            return TestUpstreamResult {
                ok: false,
                latency_ms: 0.0,
                message,
                api_versions_count: None,
            };
        }
    };
    // Apply the same `server_name` fallback the proxy uses so the
    // probe behaves identically when the user leaves SNI blank.
    let tls_cfg = match upstream_tls.map(ProxyTlsArgs::into_config).transpose() {
        Ok(cfg) => cfg.map(|cfg| crate::proxy_upstream::resolve_server_name(&host, &cfg)),
        Err(err) => {
            return TestUpstreamResult {
                ok: false,
                latency_ms: 0.0,
                message: err.to_string(),
                api_versions_count: None,
            };
        }
    };
    let sasl_cfg = match upstream_sasl.map(ProxySaslArgs::into_config).transpose() {
        Ok(c) => c,
        Err(err) => {
            return TestUpstreamResult {
                ok: false,
                latency_ms: 0.0,
                message: err.to_string(),
                api_versions_count: None,
            };
        }
    };
    let started = std::time::Instant::now();
    let probe = tokio::time::timeout(
        TEST_UPSTREAM_TIMEOUT,
        test_upstream(&host, port, tls_cfg.as_ref(), sasl_cfg.as_ref()),
    )
    .await;
    let elapsed_ms = started.elapsed().as_secs_f64() * 1000.0;
    match probe {
        Ok(Ok(outcome)) => TestUpstreamResult {
            ok: true,
            latency_ms: elapsed_ms,
            message: format!("ApiVersions v{} OK", outcome.api_versions_version),
            api_versions_count: Some(outcome.api_versions_count),
        },
        Ok(Err(err)) => TestUpstreamResult {
            ok: false,
            latency_ms: elapsed_ms,
            message: err.to_string(),
            api_versions_count: None,
        },
        Err(_) => TestUpstreamResult {
            ok: false,
            latency_ms: elapsed_ms,
            message: format!("timed out after {}s", TEST_UPSTREAM_TIMEOUT.as_secs()),
            api_versions_count: None,
        },
    }
}

/// Split `host:port`. Accepts bare IPv4 / DNS names; rejects IPv6
/// literals (the proxy does not ship IPv6 support — same constraint
/// as `start_proxy`'s upstream parser, but the proxy never explicitly
/// validated this either, so any IPv6 input falls through here).
fn split_host_port(addr: &str) -> std::result::Result<(String, u16), String> {
    let (host, port) = addr
        .rsplit_once(':')
        .ok_or_else(|| format!("upstream `{addr}` missing :port"))?;
    let port: u16 = port
        .parse()
        .map_err(|_| format!("upstream `{addr}` has invalid port"))?;
    let host = host.trim();
    if host.is_empty() {
        return Err(format!("upstream `{addr}` missing host"));
    }
    Ok((host.to_owned(), port))
}

#[tauri::command]
pub async fn stop_proxy(state: State<'_, AppState>) -> Result<()> {
    // Pin BEFORE `take_proxy` drops the correlator — detail clicks
    // on still-visible rows then resolve via the pinned maps.
    pin_capture_snapshot(&state);
    let Some(handle) = state.take_proxy() else {
        return Err(KaptureError::NotProxying);
    };
    handle.stop().await;
    state.set_schema_registry(None);
    info!("proxy stopped");
    Ok(())
}

const PINNED_ROW_LIMIT: usize = 5_000;
// Pause may add at most 128 MiB of cloned capture payloads in total.
// Hash-map buckets and duplicated short id keys add a small documented
// allocator/index overhead on top of these retained-payload estimates.
const PINNED_MESSAGE_BYTE_BUDGET: usize = 64 * 1024 * 1024;
const PINNED_PROTO_BYTE_BUDGET: usize = 64 * 1024 * 1024;

/// Snapshot both rings into the `AppState` pinned maps. Shared by
/// pause and `stop_proxy` so detail lookups keep resolving after
/// the live rings either evict the row or vanish entirely.
pub fn pin_capture_snapshot(state: &AppState) {
    let filter = state.filter.read().clone();
    let messages: std::collections::HashMap<String, CapturedMessage> = state
        .buffer
        .recent_filtered_with_budget(PINNED_ROW_LIMIT, PINNED_MESSAGE_BYTE_BUDGET, |message| {
            filter.as_ref().is_none_or(|filter| filter.matches(message))
        })
        .into_iter()
        .map(|m| (m.id.clone(), m))
        .collect();
    state.set_pinned_messages(Some(messages));
    let frames: std::collections::HashMap<String, ProtoFrame> = state
        .correlator()
        .map(|c| {
            c.frames_snapshot_with_budget(PINNED_ROW_LIMIT, PINNED_PROTO_BYTE_BUDGET)
                .into_iter()
                .map(|f| (f.id.clone(), f))
                .collect()
        })
        .unwrap_or_default();
    state.set_pinned_proto_frames(Some(frames));
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProxyStatusSummary {
    pub listening: bool,
    pub listen_addr: Option<String>,
    pub upstream: Option<String>,
    pub active_connections: usize,
    /// `((upstream_host, upstream_port), local_port)` mapping for the
    /// `SidePanel` summary. Sorted by `local_port` so the order is
    /// stable across polls.
    pub broker_mappings: Vec<((String, u16), u16)>,
}

/// Snapshot of the running proxy. `listening: false` (with all other
/// fields zeroed / empty) when no proxy is active. Polled by the
/// `SidePanel` once per second to render the proxy summary.
#[tauri::command]
pub fn proxy_status(state: State<'_, AppState>) -> ProxyStatusSummary {
    state.proxy_summary().map_or(
        ProxyStatusSummary {
            listening: false,
            listen_addr: None,
            upstream: None,
            active_connections: 0,
            broker_mappings: Vec::new(),
        },
        |s| ProxyStatusSummary {
            listening: true,
            listen_addr: Some(s.listen_addr),
            upstream: Some(s.upstream),
            active_connections: s.active_connections,
            broker_mappings: s.broker_mappings,
        },
    )
}

/// Snapshot of recent observed Kafka protocol frames as **summaries**
/// (no payload bytes, no decoded body — those are megabyte-scale on
/// busy clusters and don't belong in the 1 Hz polling path). Returns
/// up to `limit` (cap 5000) entries, oldest first. Empty when no
/// capture is running. Cap aligned with `UI_MAX_MESSAGES` so both
/// tabs show the same recent-history depth.
#[tauri::command]
pub fn proto_frames(state: State<'_, AppState>, limit: Option<u32>) -> Vec<ProtoFrameSummary> {
    let cap = limit.map_or(5000_usize, |n| (n as usize).min(5000));
    state
        .correlator()
        .map(|c| c.summaries(cap))
        .unwrap_or_default()
}

#[tauri::command]
pub fn proto_frames_delta(
    state: State<'_, AppState>,
    after_id: Option<String>,
    limit: Option<u32>,
) -> ProtoFramesDelta {
    let cap = limit.map_or(5000_usize, |n| (n as usize).min(5000));
    if let Some(correlator) = state.correlator() {
        correlator.summaries_delta(after_id.as_deref(), cap)
    } else {
        ProtoFramesDelta {
            frames: Vec::new(),
            reset: after_id.is_none(),
            next_cursor: after_id,
        }
    }
}

/// Persistent session aggregate (client lib, topics, groups,
/// errors). Folded incrementally so it survives ring eviction.
#[tauri::command]
pub fn session_stats(state: State<'_, AppState>) -> SessionStats {
    state
        .correlator()
        .map(|c| c.session_stats())
        .unwrap_or_default()
}

/// Detector output for the Expert tab. Same fold lifetime as
/// `session_stats` — each detection is keyed by `(kind, scope)` and
/// updated in place as new contributing frames arrive.
#[tauri::command]
pub fn anti_patterns(state: State<'_, AppState>) -> AntiPatternsSnapshot {
    state
        .correlator()
        .map(|c| c.anti_patterns())
        .unwrap_or_default()
}

/// Full frame for one id (heavy fields, fetched lazily on row
/// selection). Consults the pinned snapshot first (set on pause or
/// `stop_proxy`) so still-visible rows resolve after the live ring
/// evicts them or the correlator is dropped.
#[tauri::command]
pub fn proto_frame_detail(state: State<'_, AppState>, id: String) -> Option<ProtoFrame> {
    let mut frame = state
        .pinned_proto_frame(&id)
        .or_else(|| state.correlator().and_then(|c| c.frame_detail(&id)))?;
    // Live details are already materialized by the correlator; pinned
    // snapshots intentionally retain only raw bytes and need the same
    // lazy expansion here.
    frame.materialize_detail();
    Some(frame)
}

#[tauri::command]
pub fn proto_frame_decoded_batch(
    state: State<'_, AppState>,
    mut ids: Vec<String>,
) -> Vec<DecodedBodyResult> {
    ids.truncate(256);
    let mut results = state.correlator().map_or_else(
        || {
            ids.iter()
                .map(|id| DecodedBodyResult {
                    id: id.clone(),
                    decoded_json: None,
                })
                .collect()
        },
        |correlator| correlator.decoded_bodies(&ids),
    );
    for result in &mut results {
        if let Some(frame) = state.pinned_proto_frame(&result.id) {
            result.decoded_json = frame.decoded_body();
        }
    }
    results
}

#[tauri::command]
pub fn snapshot(state: State<'_, AppState>) -> Vec<MessageSummary> {
    let filter = state.filter.read().clone();
    state
        .buffer
        .recent_filtered(5_000, |m| filter.as_ref().is_none_or(|f| f.matches(m)))
        .into_iter()
        .map(|m| MessageSummary::from_full(&m))
        .collect()
}

/// Return the full `CapturedMessage` for one id (payload, `raw_hex`,
/// headers — everything the live event omits). Returns `None` if the
/// message has aged out of the ring buffer. Called by the UI when
/// the user selects a row, so `LayerTree` / `HexDump` can render the
/// heavy fields lazily.
///
/// The pinned-messages map (populated on pause or `stop_proxy`) is
/// consulted first so rows the user can still see resolve even after
/// the live ring evicts them or the proxy was stopped.
#[tauri::command]
pub async fn inspect_message_by_id(
    state: State<'_, AppState>,
    id: String,
) -> std::result::Result<Option<CapturedMessage>, String> {
    let message = state
        .pinned_message(&id)
        .or_else(|| state.buffer.find_by_id(&id));
    Ok(crate::schema_resolver::decode_on_inspect(state.inner(), message).await)
}

#[tauri::command]
pub fn stats(state: State<'_, AppState>) -> CaptureStats {
    let elapsed = state.elapsed_secs().max(0.001);
    let total = state.buffer.stats(0.0).total_received;
    let throughput = if elapsed > 0.0 {
        total as f64 / elapsed
    } else {
        0.0
    };
    capture_stats(&state, throughput, 0.0)
}

pub fn capture_stats(
    state: &AppState,
    throughput_per_sec: f64,
    drops_per_sec: f64,
) -> CaptureStats {
    let mut stats = state
        .buffer
        .stats_with_drops_rate(throughput_per_sec, drops_per_sec);
    if let Some(correlator) = state.correlator() {
        stats.analyzer_drops = correlator.analyzer_drops();
        stats.record_extraction_drops = correlator.record_extraction_drops();
        stats.agent_drops = correlator.agent_drops();
    }
    stats.drops = stats
        .drops
        .saturating_add(stats.analyzer_drops)
        .saturating_add(stats.record_extraction_drops)
        .saturating_add(stats.agent_drops);
    stats
}

#[tauri::command]
pub fn clear_buffer(state: State<'_, AppState>) {
    state.buffer.clear();
}

/// Wipe BOTH the captured-message ring buffer AND the protocol frame
/// ring buffer. Used by the GUI's "Clear" button so the user can
/// reset to an empty list before testing a new scenario without
/// restarting the proxy. The proxy keeps running; only the
/// observation history is dropped.
#[tauri::command]
pub fn clear_capture(state: State<'_, AppState>) {
    state.buffer.clear();
    if let Some(correlator) = state.correlator() {
        correlator.clear();
    }
}

#[tauri::command]
pub fn set_filter(state: State<'_, AppState>, expression: String) -> Result<()> {
    let trimmed = expression.trim();
    if trimmed.is_empty() {
        *state.filter.write() = None;
        info!("filter cleared");
        return Ok(());
    }
    let compiled = CompiledFilter::compile(trimmed).map_err(KaptureError::Filter)?;
    *state.filter.write() = Some(compiled);
    info!(expr = trimmed, "filter installed");
    Ok(())
}

/// Allow or revoke MCP-initiated `kafka_connect_profile`. Defaults
/// to revoked at startup; the GUI exposes a toggle so the user must
/// explicitly arm agent-driven captures.
#[tauri::command]
pub fn set_mcp_connect_allowed(state: State<'_, AppState>, allowed: bool) {
    state.set_mcp_connect_allowed(allowed);
}

#[tauri::command]
pub fn mcp_connect_allowed(state: State<'_, AppState>) -> bool {
    state.mcp_connect_allowed()
}

/// Current detector thresholds (defaults until the user changes them).
#[tauri::command]
pub fn get_detector_config(state: State<'_, AppState>) -> DetectorConfig {
    state.detector_config()
}

/// Replace the detector thresholds and persist them. Applies to the
/// next capture session; the running correlator is not rebuilt.
#[tauri::command]
pub fn set_detector_config(state: State<'_, AppState>, config: DetectorConfig) -> Result<()> {
    state
        .set_detector_config(config)
        .map_err(|err| KaptureError::Config(format!("persist detector config: {err}")))?;
    info!("detector config updated");
    Ok(())
}

/// Toggle the user-driven UI pause. On `true`, snapshot both ring
/// buffers (messages + proto frames) into pinned maps so detail
/// lookups for rows the user is staring at keep resolving even after
/// the live ring evicts them. On `false`, drop the snapshots — back
/// to live mode, the rings are again the source of truth.
#[tauri::command]
pub fn set_capture_paused(state: State<'_, AppState>, paused: bool) {
    if paused {
        pin_capture_snapshot(&state);
    } else {
        state.set_pinned_messages(None);
        state.set_pinned_proto_frames(None);
    }
    state.set_paused(paused);
}

/// Mirror of `mcp_connect_allowed` for the pause flag — lets the GUI
/// reconcile its local toggle with backend truth on reload.
#[tauri::command]
pub fn capture_paused(state: State<'_, AppState>) -> bool {
    state.is_paused()
}

fn spawn_stats_emitter(app: &AppHandle) {
    let app = app.clone();
    tauri::async_runtime::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(1));
        // Rolling baseline so we can derive both rates as deltas
        // between consecutive ticks. Earlier the throughput was a
        // since-start average (total / elapsed), which lied when
        // traffic stopped — the bar would still show ~300 msg/s
        // long after the producer terminated. Both rates now decay
        // to 0 within one tick when nothing arrives.
        let mut last_total: u64 = 0;
        let mut last_drops: u64 = 0;
        let mut last_tick = std::time::Instant::now();
        loop {
            interval.tick().await;
            let Some(state) = app.try_state::<AppState>() else {
                break;
            };
            if !state.is_capturing() {
                break;
            }
            let snapshot = capture_stats(&state, 0.0, 0.0);
            let now = std::time::Instant::now();
            let dt = now.duration_since(last_tick).as_secs_f64().max(0.001);
            let total_delta = snapshot.total_received.saturating_sub(last_total);
            let drops_delta = snapshot.drops.saturating_sub(last_drops);
            #[allow(clippy::cast_precision_loss)]
            let throughput = total_delta as f64 / dt;
            #[allow(clippy::cast_precision_loss)]
            let drops_per_sec = drops_delta as f64 / dt;
            last_total = snapshot.total_received;
            last_drops = snapshot.drops;
            last_tick = now;
            let stats = capture_stats(&state, throughput, drops_per_sec);
            let _ = app.emit("kapture:stats", &stats);
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tls_args(ca_path: Option<&str>, skip_hostname_verification: bool) -> ProxyTlsArgs {
        ProxyTlsArgs {
            server_name: String::new(),
            ca_path: ca_path.map(str::to_owned),
            skip_hostname_verification,
        }
    }

    /// An empty or blank path is no path: the GUI sends the field as typed.
    #[test]
    fn tls_arguments_waiving_the_name_without_a_ca_path_are_refused() {
        for no_path in [None, Some(""), Some("   ")] {
            let refusal = tls_args(no_path, true)
                .into_config()
                .map(|_| ())
                .map_err(|err| err.to_string());
            assert!(
                refusal
                    .as_ref()
                    .is_err_and(|message| message.contains("needs a CA certificate path")),
                "{no_path:?}: {refusal:?}"
            );
        }
        assert!(tls_args(Some("/ca.pem"), true).into_config().is_ok());
        assert!(tls_args(None, false).into_config().is_ok());
    }

    /// The Test button and `kapture_test_upstream` share this function:
    /// the refusal comes back as its message, and nothing was dialled.
    #[tokio::test]
    async fn test_upstream_refuses_the_name_waiver_without_a_ca_path_before_connecting(
    ) -> std::io::Result<()> {
        let broker = std::net::TcpListener::bind("127.0.0.1:0")?;
        broker.set_nonblocking(true)?;
        let address = broker.local_addr()?.to_string();

        let result = test_proxy_upstream(address, Some(tls_args(None, true)), None).await;

        assert!(!result.ok);
        assert!(
            result.message.contains("needs a CA certificate path"),
            "{}",
            result.message
        );
        assert_eq!(
            broker.accept().err().map(|err| err.kind()),
            Some(std::io::ErrorKind::WouldBlock),
            "a connection was opened for a configuration that is refused"
        );
        Ok(())
    }
}
