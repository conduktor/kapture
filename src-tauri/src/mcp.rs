//! MCP (Model Context Protocol) server: lets AI agents inspect and
//! steer the running Kapture capture via standardised tools.
//!
//! Mounted as a `tower::Service` under `/mcp` on a localhost-bound
//! axum router. Bound to `127.0.0.1` only, with the strict
//! `allowed_hosts` defaults from rmcp (loopback + DNS-rebinding
//! protection). Designed to share the same `AppState` as the GUI
//! so an agent and a human see the same capture in real time.
//!
//! ### Authentication
//!
//! Every request must carry `Authorization: Bearer <token>`. The
//! token is generated on first launch (UUID v4 hex), persisted to
//! `<config_dir>/mcp-token` (created with mode `0600` on Unix), and
//! stays stable across restarts. Rotate by deleting the file. This
//! blocks same-machine cross-user access through the loopback listener.
//!
//! ### MCP-initiated proxy consent
//!
//! `kapture_set_proxy_target` opens listening sockets and connects
//! upstream with credentials the caller supplies. The user must
//! explicitly arm MCP-initiated captures via the GUI
//! (`AppState::set_mcp_connect_allowed`) before the tool is allowed
//! to run. Default is OFF.
//!
//! ### Tool surface
//!
//!  * `kafka_stats` — current ring-buffer + throughput stats
//!  * `kafka_snapshot` — recent messages (filter applied, limit cap)
//!  * `kafka_set_filter` / `kafka_clear_filter` — Wireshark-style DSL
//!  * `kafka_follow_key` — quick-set `envelope.key == "<key>"`
//!  * `kafka_list_profiles` — saved profile metadata, no secrets
//!  * `kafka_inspect_message` — full layer details for a single id
//!  * `kafka_connect_profile` / `kafka_disconnect` — capture lifecycle
//!  * `kafka_proto_frames` — recent Kafka API protocol frames
//!    (Metadata / Fetch / Heartbeat / …) as lightweight summaries
//!  * `kafka_inspect_frame` — full `ProtoFrame` for one id (captured
//!    bytes + decoded body via the `kafka-protocol` crate)
//!  * `kapture_set_proxy_target` / `kapture_stop_proxy` /
//!    `kapture_proxy_status` — start/stop the TCP proxy and observe
//!    its listener fleet. `set_proxy_target` is gated behind
//!    `mcp_connect_allowed` (network sockets ⇒ explicit consent);
//!    `stop_proxy` and `proxy_status` are administrative and always
//!    allowed.
//!  * `kapture_test_upstream` — read-only probe of an upstream broker
//!    (TCP / TLS / SASL handshake + `ApiVersionsRequest` v3, then close).
//!    Not gated; opens no listening sockets, mutates no state.
//!
//! ### Resource surface (read-only views)
//!
//!  * `kapture://stats/current`    — same payload as `kafka_stats`
//!  * `kapture://messages/recent`  — same payload as `kafka_snapshot` capped
//!    at the server hard limit, filter applied
//!  * `kapture://protocol/recent`  — same payload as `kafka_proto_frames`
//!    capped at the server hard limit
//!
//! Resources mirror tools intentionally: agents that subscribe (clients that
//! cache or poll resources) get the same view as agents that call tools, so a
//! human and an agent never disagree about what the capture currently shows.

#![allow(clippy::too_many_lines)]

use std::path::PathBuf;
use std::sync::Arc;

use axum::body::Body;
use axum::extract::State;
use axum::http::header::AUTHORIZATION;
use axum::http::{Request, StatusCode};
use axum::middleware::{self, Next};
use axum::response::Response;
use kafka_protocol::messages::ApiKey;
use rmcp::handler::server::wrapper::Parameters;
use rmcp::handler::server::ServerHandler;
use rmcp::model::{
    ErrorData, Implementation, ListResourcesResult, PaginatedRequestParams,
    ReadResourceRequestParams, ReadResourceResponse, ReadResourceResult, Resource,
    ResourceContents, ServerCapabilities, ServerConfig,
};
use rmcp::service::{RequestContext, RoleServer};
use rmcp::transport::streamable_http_server::session::local::LocalSessionManager;
use rmcp::transport::streamable_http_server::tower::{
    StreamableHttpServerConfig, StreamableHttpService,
};
use rmcp::{tool, tool_handler, tool_router, Json};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use subtle::ConstantTimeEq;
use tauri::Manager;
use tokio::net::TcpListener;
use tracing::{info, warn};
use uuid::Uuid;

use crate::correlator::{ProtoFrame, ProtoFrameSummary};
use crate::filter::CompiledFilter;
use crate::message::CapturedMessage;
use crate::profiles::ProfileMetadata;
use crate::proto_event::{ProtoDirection, ProtoEvent};
use crate::ring_buffer::CaptureStats;
use crate::state::AppState;

const DEFAULT_PORT: u16 = 7878;
const TOKEN_FILE: &str = "mcp-token";

/// The bearer token the server checks requests against, as loaded at
/// start. `Debug` leaves it out: the status that carries it sits in
/// `AppState`, one `{:?}` away from a log line.
#[derive(Clone, PartialEq, Eq)]
pub struct BearerToken(String);

impl BearerToken {
    #[must_use]
    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Debug for BearerToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("BearerToken(..)")
    }
}

/// Outcome of the server's single bind attempt, kept in `AppState` so
/// the GUI can tell a serving endpoint from one that never came up.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum McpServerStatus {
    /// `spawn` has not reported yet.
    Starting,
    /// Bound and serving. `token` is the one requests are checked
    /// against, loaded once at start from `token_path`: the modal
    /// shows that one, not what the file holds when it opens.
    Listening {
        port: u16,
        token: BearerToken,
        token_path: PathBuf,
    },
    /// Nothing of ours listens on `port`. Handing out its URL with a
    /// token would send that token to whatever does hold the port.
    Failed {
        port: u16,
        reason: String,
        port_in_use: bool,
        /// With `port_in_use`, the file of a token an earlier run
        /// issued: clients configured with it kept calling the port
        /// and sent it to whatever holds it. Deleting the file makes
        /// the next start issue another. `None` when there is none.
        issued_token_path: Option<PathBuf>,
    },
}
const SNAPSHOT_HARD_LIMIT: usize = 500;
/// Reject filter expressions longer than this. Tight bound — a
/// healthy expression is well under 1 KB; anything longer is almost
/// certainly an attack on the parser or a typo.
const FILTER_EXPR_MAX_LEN: usize = 8 * 1024;

#[derive(Clone)]
pub struct KaptureMcp {
    app_handle: tauri::AppHandle,
}

impl KaptureMcp {
    pub const fn new(app_handle: tauri::AppHandle) -> Self {
        Self { app_handle }
    }

    fn state(&self) -> Result<tauri::State<'_, AppState>, ErrorData> {
        self.app_handle
            .try_state::<AppState>()
            .ok_or_else(|| ErrorData::internal_error("AppState not initialised", None))
    }
}

#[derive(Deserialize, JsonSchema, Default)]
struct EmptyParams {}

#[derive(Deserialize, JsonSchema)]
struct SnapshotParams {
    /// Maximum number of messages to return. Server caps at 500.
    #[serde(default)]
    limit: Option<u32>,
}

#[derive(Deserialize, JsonSchema)]
struct InspectParams {
    /// Message id (UUID) to look up.
    id: String,
}

#[derive(Deserialize, JsonSchema)]
struct SetFilterParams {
    /// Wireshark-style filter expression (see Kapture's filter DSL).
    expression: String,
}

#[derive(Deserialize, JsonSchema)]
struct FollowKeyParams {
    /// Kafka record key to track across topics. Translated to the DSL
    /// expression `envelope.key == "<key>"`.
    key: String,
}

#[derive(Serialize, JsonSchema)]
struct SnapshotResponse {
    total: usize,
    returned: usize,
    messages: Vec<CapturedMessage>,
}

#[derive(Serialize, JsonSchema)]
struct ProfilesResponse {
    profiles: Vec<ProfileMetadata>,
}

#[derive(Serialize, JsonSchema)]
struct StatsResponse {
    capturing: bool,
    stats: CaptureStats,
}

#[derive(Serialize, JsonSchema)]
struct InspectResponse {
    found: bool,
    message: Option<CapturedMessage>,
}

#[derive(Deserialize, JsonSchema)]
struct ProtoFramesParams {
    /// Maximum number of frames to return. Server caps at 500.
    #[serde(default)]
    limit: Option<u32>,
}

#[derive(Serialize, JsonSchema)]
struct ProtoFramesResponse {
    returned: usize,
    frames: Vec<ProtoFrameSummary>,
}

#[derive(Deserialize, JsonSchema)]
struct InspectFrameParams {
    /// Frame id (UUID) to look up. Matches the `id` field of any item
    /// previously returned by `kafka_proto_frames`.
    id: String,
}

#[derive(Serialize, JsonSchema)]
struct InspectFrameResponse {
    found: bool,
    frame: Option<ProtoFrame>,
}

#[derive(Serialize, JsonSchema)]
struct AckResponse {
    ok: bool,
    detail: String,
}

#[derive(Deserialize, JsonSchema)]
struct SetProxyTargetParams {
    /// Upstream Kafka bootstrap as `host:port`.
    upstream: String,
    /// Local port to listen on. Use 0 for an ephemeral port.
    listen_port: u16,
    /// Optional TLS config for the upstream connection. When omitted
    /// the proxy connects in plaintext.
    #[serde(default)]
    upstream_tls: Option<McpProxyTlsArgs>,
    /// Optional SASL credentials (`PLAIN`, `SCRAM-SHA-256`, or
    /// `SCRAM-SHA-512`). When omitted no SASL handshake is performed
    /// against the upstream.
    #[serde(default)]
    upstream_sasl: Option<McpProxySaslArgs>,
    /// Optional Confluent-style Schema Registry HTTP(S) endpoint
    /// (e.g. `http://localhost:8081`). When set, captured records'
    /// schema id is resolved to a name asynchronously.
    #[serde(default)]
    schema_registry_url: Option<String>,
}

#[derive(Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
struct McpProxyTlsArgs {
    server_name: String,
    #[serde(default)]
    ca_path: Option<String>,
    #[serde(default)]
    skip_hostname_verification: bool,
}

/// Both proxy tools hand their TLS arguments to the conversion the GUI
/// uses, so a configuration is refused by one rule wherever it comes
/// from.
impl From<McpProxyTlsArgs> for crate::commands::ProxyTlsArgs {
    fn from(args: McpProxyTlsArgs) -> Self {
        Self {
            server_name: args.server_name,
            ca_path: args.ca_path,
            skip_hostname_verification: args.skip_hostname_verification,
        }
    }
}

#[derive(Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
struct McpProxySaslArgs {
    /// One of `"PLAIN"`, `"SCRAM-SHA-256"`, `"SCRAM-SHA-512"`. Case-insensitive.
    mechanism: String,
    username: String,
    password: String,
}

#[derive(Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
struct TestUpstreamParams {
    /// Upstream Kafka bootstrap as `host:port`.
    upstream: String,
    #[serde(default)]
    upstream_tls: Option<McpProxyTlsArgs>,
    #[serde(default)]
    upstream_sasl: Option<McpProxySaslArgs>,
}

#[derive(Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
struct TestUpstreamResponse {
    ok: bool,
    latency_ms: f64,
    message: String,
    api_versions_count: Option<usize>,
}

#[derive(Serialize, JsonSchema)]
struct ProxyStatusResponse {
    listening: bool,
    listen_addr: Option<String>,
    upstream: Option<String>,
    active_connections: usize,
    /// `((upstream_host, upstream_port), local_port)` mapping. Sorted
    /// by `local_port` so the order is stable across calls.
    broker_mappings: Vec<((String, u16), u16)>,
}

// Resource URIs. Kept as constants so the list_resources entries and the
// read_resource match arms can never drift out of sync.
const RESOURCE_STATS_URI: &str = "kapture://stats/current";
const RESOURCE_MESSAGES_URI: &str = "kapture://messages/recent";
const RESOURCE_PROTOCOL_URI: &str = "kapture://protocol/recent";
/// Every resource body is the JSON payload of the matching tool. One
/// constant so `resources/list` and `resources/read` cannot disagree.
const RESOURCE_MIME_TYPE: &str = "application/json";
/// Cap on protocol frames returned via the MCP surface. Same intent as
/// `SNAPSHOT_HARD_LIMIT` for messages: keep replies bounded against
/// hostile or buggy callers.
const PROTO_FRAMES_HARD_LIMIT: usize = 500;
/// Cap on the `decoded` Debug string returned via `kafka_inspect_frame`.
/// `Debug`-pretty-printing a Fetch response can balloon to MBs;
/// truncate at the MCP boundary so a single tool call can't blow up
/// JSON memory. The GUI path is unaffected.
const PROTO_DECODED_HARD_LIMIT: usize = 32 * 1024;
/// Stands in for the content of a frame that is not a request or
/// response this build has a schema for. What cannot be identified
/// cannot be checked for credentials, so it does not cross the MCP
/// boundary: pre-KIP-152 SASL tokens travel as bare frames and read as
/// exactly that.
const UNKNOWN_API_PLACEHOLDER: &str = "[withheld: not a Kafka API this build knows]";

/// Per-message hex preview cap in `kafka_snapshot`. Stress-test made it
/// obvious that 4 KB messages × N rows blow the agent's token budget
/// before the agent can even read the response. We trim every hex /
/// long-string field to a bounded preview here; the full payload stays
/// reachable via `kafka_inspect_message`. The original byte length is
/// preserved on every truncated `Bytes { length }` so the agent can
/// tell what was elided. 256 hex chars = 128 raw bytes — enough to
/// recognise schemas / magic bytes / key shape, cheap on tokens.
const SNAPSHOT_HEX_PREVIEW_LIMIT: usize = 256;
/// Same idea for primitive-string fields (e.g. JSON payloads decoded
/// into a single `Primitive { type: "string" }`). 1 KiB is plenty for
/// the agent to spot the schema / make a filtering decision.
const SNAPSHOT_STRING_PREVIEW_LIMIT: usize = 1024;
/// Cap on the `raw_hex` mirror string. 192 chars ≈ 64 raw bytes shown
/// as `"AB CD EF ..."` — matches the `LayerTree`'s preview row.
const SNAPSHOT_RAW_HEX_PREVIEW_LIMIT: usize = 192;

#[tool_router]
impl KaptureMcp {
    #[tool(description = "Return ring-buffer + throughput stats for the active capture.")]
    fn kafka_stats(&self, _: Parameters<EmptyParams>) -> Result<Json<StatsResponse>, ErrorData> {
        let state = self.state()?;
        let elapsed = state.elapsed_secs().max(0.001);
        let total = state.buffer.stats(0.0).total_received;
        #[allow(clippy::cast_precision_loss)]
        let throughput = total as f64 / elapsed;
        Ok(Json(StatsResponse {
            capturing: state.is_capturing(),
            stats: crate::commands::capture_stats(&state, throughput, 0.0),
        }))
    }

    #[tool(
        description = "Return up to `limit` (cap 500) recent captured messages, with the active filter applied. Iterates the ring buffer newest-first and short-circuits when the limit is reached. Payload previews are trimmed (hex ≤ 256 chars, strings ≤ 1 KiB, raw_hex ≤ 192 chars) so a single response cannot starve the agent's token budget — call `kafka_inspect_message` with an id to get the untrimmed body. Original byte length is preserved on every Bytes field."
    )]
    fn kafka_snapshot(
        &self,
        Parameters(SnapshotParams { limit }): Parameters<SnapshotParams>,
    ) -> Result<Json<SnapshotResponse>, ErrorData> {
        let state = self.state()?;
        let cap = limit.map_or(SNAPSHOT_HARD_LIMIT, |n| {
            (n as usize).min(SNAPSHOT_HARD_LIMIT)
        });
        // Clone the compiled filter (cheap Arc bump) so the read lock
        // is released before we iterate the ring buffer.
        let filter = state.filter.read().clone();
        let messages = state
            .buffer
            .recent_filtered(cap, |m| filter.as_ref().is_none_or(|f| f.matches(m)));
        let returned = messages.len();
        // Trim each message's payload preview before serialisation so a
        // 4 KB × 500 row response cannot blow past the agent's token
        // budget. Full payloads remain available via
        // `kafka_inspect_message`.
        let messages: Vec<CapturedMessage> = messages
            .into_iter()
            .map(trim_message_for_snapshot)
            .collect();
        // Total under filter is best-effort: report what we gathered;
        // computing the true total would require scanning the buffer
        // a second time. The agent can call again with a higher limit
        // to confirm.
        Ok(Json(SnapshotResponse {
            total: returned,
            returned,
            messages,
        }))
    }

    #[tool(
        description = "Install a filter (Wireshark-style DSL). Empty string clears the filter. Expressions are capped at 8 KB."
    )]
    fn kafka_set_filter(
        &self,
        Parameters(SetFilterParams { expression }): Parameters<SetFilterParams>,
    ) -> Result<Json<AckResponse>, ErrorData> {
        let state = self.state()?;
        if expression.len() > FILTER_EXPR_MAX_LEN {
            return Err(ErrorData::invalid_params(
                format!(
                    "filter expression too long ({} bytes, cap {FILTER_EXPR_MAX_LEN})",
                    expression.len()
                ),
                None,
            ));
        }
        let trimmed = expression.trim();
        if trimmed.is_empty() {
            *state.filter.write() = None;
            return Ok(Json(AckResponse {
                ok: true,
                detail: "filter cleared".into(),
            }));
        }
        let compiled = CompiledFilter::compile(trimmed)
            .map_err(|err| ErrorData::invalid_params(err.to_string(), None))?;
        *state.filter.write() = Some(compiled);
        Ok(Json(AckResponse {
            ok: true,
            detail: format!("filter installed: {trimmed}"),
        }))
    }

    #[tool(description = "Clear the active filter.")]
    fn kafka_clear_filter(
        &self,
        _: Parameters<EmptyParams>,
    ) -> Result<Json<AckResponse>, ErrorData> {
        let state = self.state()?;
        *state.filter.write() = None;
        Ok(Json(AckResponse {
            ok: true,
            detail: "filter cleared".into(),
        }))
    }

    #[tool(description = "List saved connection profiles. Secrets are NEVER returned.")]
    fn kafka_list_profiles(
        &self,
        _: Parameters<EmptyParams>,
    ) -> Result<Json<ProfilesResponse>, ErrorData> {
        let state = self.state()?;
        Ok(Json(ProfilesResponse {
            profiles: state.profiles.list(),
        }))
    }

    #[tool(description = "Look up a single captured message by id.")]
    fn kafka_inspect_message(
        &self,
        Parameters(InspectParams { id }): Parameters<InspectParams>,
    ) -> Result<Json<InspectResponse>, ErrorData> {
        let state = self.state()?;
        let message = state.buffer.find_by_id(&id).map(|mut message| {
            message.materialize_detail();
            message
        });
        Ok(Json(InspectResponse {
            found: message.is_some(),
            message,
        }))
    }

    #[tool(
        description = "Return up to `limit` (cap 500) recent Kafka API protocol frames as lightweight summaries (no payload bytes, no decoded body). Use `kafka_inspect_frame` to fetch the full payload + decoded fields for one id."
    )]
    fn kafka_proto_frames(
        &self,
        Parameters(ProtoFramesParams { limit }): Parameters<ProtoFramesParams>,
    ) -> Result<Json<ProtoFramesResponse>, ErrorData> {
        Ok(Json(proto_frames_for_mcp(&*self.state()?, limit)))
    }

    #[tool(
        description = "Return the full ProtoFrame for one id — captured wire bytes (lowercase hex, capped at 64 KiB) plus a pretty-printed Debug of the decoded request/response body via the kafka-protocol crate when the api is supported. Frames that carry credentials (SASL exchange, SCRAM credential changes, delegation token HMACs) are redacted, and frames that are not a Kafka API this build knows are withheld; the decoded string is truncated at 32 KiB."
    )]
    fn kafka_inspect_frame(
        &self,
        Parameters(InspectFrameParams { id }): Parameters<InspectFrameParams>,
    ) -> Result<Json<InspectFrameResponse>, ErrorData> {
        Ok(Json(inspect_frame_for_mcp(&*self.state()?, &id)))
    }

    #[tool(
        description = "Follow a Kafka record key across all subscribed topics. Installs `envelope.key == \"<key>\"` as the active filter."
    )]
    fn kafka_follow_key(
        &self,
        Parameters(FollowKeyParams { key }): Parameters<FollowKeyParams>,
    ) -> Result<Json<AckResponse>, ErrorData> {
        if key.len() > FILTER_EXPR_MAX_LEN / 2 {
            return Err(ErrorData::invalid_params(
                "key too long for follow_key",
                None,
            ));
        }
        let state = self.state()?;
        let escaped = key.replace('\\', "\\\\").replace('"', "\\\"");
        let expr = format!("envelope.key == \"{escaped}\"");
        let compiled = CompiledFilter::compile(&expr)
            .map_err(|err| ErrorData::invalid_params(err.to_string(), None))?;
        *state.filter.write() = Some(compiled);
        Ok(Json(AckResponse {
            ok: true,
            detail: format!("filter installed: {expr}"),
        }))
    }

    #[tool(
        description = "Start the TCP proxy targeting `upstream` (host:port) on `listen_port` (0 for an ephemeral port). Stops any previous proxy first. Requires the user to have armed MCP connect from the GUI — proxy mode opens listening sockets, so an explicit-consent gate applies."
    )]
    async fn kapture_set_proxy_target(
        &self,
        Parameters(SetProxyTargetParams {
            upstream,
            listen_port,
            upstream_tls,
            upstream_sasl,
            schema_registry_url,
        }): Parameters<SetProxyTargetParams>,
    ) -> Result<Json<ProxyStatusResponse>, ErrorData> {
        {
            let state = self.state()?;
            if !state.mcp_connect_allowed() {
                return Err(ErrorData::invalid_request(
                    "MCP-initiated proxy is not allowed; arm MCP connect from the GUI first",
                    None,
                ));
            }
        }
        let tls_cfg = upstream_tls_for_mcp(upstream_tls)?;
        let sasl_cfg = match upstream_sasl {
            Some(s) => {
                let mech = match s.mechanism.to_uppercase().as_str() {
                    "PLAIN" => crate::proxy::UpstreamSaslMechanism::Plain,
                    "SCRAM-SHA-256" => crate::proxy::UpstreamSaslMechanism::ScramSha256,
                    "SCRAM-SHA-512" => crate::proxy::UpstreamSaslMechanism::ScramSha512,
                    other => {
                        return Err(ErrorData::invalid_request(
                            format!(
                                "unsupported upstream SASL mechanism `{other}` (supported: PLAIN, SCRAM-SHA-256, SCRAM-SHA-512)"
                            ),
                            None,
                        ));
                    }
                };
                if s.username.is_empty() || s.password.is_empty() {
                    return Err(ErrorData::invalid_request(
                        "upstream SASL username and password must be non-empty",
                        None,
                    ));
                }
                Some(crate::proxy::UpstreamSaslConfig {
                    mechanism: mech,
                    username: s.username,
                    password: s.password,
                })
            }
            None => None,
        };
        // The Tauri State<'_, AppState> wrapper is only needed by the
        // command-layer entry point; the shared impl takes &AppState
        // directly so MCP can call it without faking a State.
        let state_ref = self
            .app_handle
            .try_state::<AppState>()
            .ok_or_else(|| ErrorData::internal_error("AppState not initialised", None))?;
        let registry = schema_registry_url
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty());
        crate::commands::start_proxy_impl(
            &self.app_handle,
            &state_ref,
            upstream,
            listen_port,
            tls_cfg,
            sasl_cfg,
            registry,
            true, // MCP path: re-check gate before slot claim (race fix)
        )
        .await
        .map_err(|err| ErrorData::internal_error(err.to_string(), None))?;
        // Read the freshly-installed proxy summary so the agent gets a
        // proper status object (listen address etc.) on the same call.
        Ok(Json(proxy_status_response(&state_ref)))
    }

    #[tool(
        description = "Stop the active TCP proxy. Idempotent — succeeds when no proxy is running. Always allowed regardless of the MCP connect arm state (administrative)."
    )]
    async fn kapture_stop_proxy(
        &self,
        _: Parameters<EmptyParams>,
    ) -> Result<Json<AckResponse>, ErrorData> {
        let handle = {
            let state = self.state()?;
            state.take_proxy()
        };
        match handle {
            Some(h) => {
                h.stop().await;
                Ok(Json(AckResponse {
                    ok: true,
                    detail: "proxy stopped".into(),
                }))
            }
            None => Ok(Json(AckResponse {
                ok: true,
                detail: "no active proxy".into(),
            })),
        }
    }

    #[tool(
        description = "Probe an upstream Kafka broker without starting the proxy. Opens a fresh TCP connection (TLS / SASL if configured), exchanges a single ApiVersionsRequest v3, and closes. Reports OK + latency + count of supported APIs, or FAIL + error. Read-only — no listening sockets, no AppState mutation; not gated behind `mcp_connect_allowed`."
    )]
    async fn kapture_test_upstream(
        &self,
        Parameters(TestUpstreamParams {
            upstream,
            upstream_tls,
            upstream_sasl,
        }): Parameters<TestUpstreamParams>,
    ) -> Result<Json<TestUpstreamResponse>, ErrorData> {
        // Translate the MCP arg shapes into the Tauri-command arg
        // shapes so we can call the same probe path the GUI uses.
        let tls_args = upstream_tls.map(crate::commands::ProxyTlsArgs::from);
        let sasl_args = upstream_sasl.map(|s| crate::commands::ProxySaslArgs {
            mechanism: s.mechanism,
            username: s.username,
            password: s.password,
        });
        let result = crate::commands::test_proxy_upstream(upstream, tls_args, sasl_args).await;
        Ok(Json(TestUpstreamResponse {
            ok: result.ok,
            latency_ms: result.latency_ms,
            message: result.message,
            api_versions_count: result.api_versions_count,
        }))
    }

    #[tool(
        description = "Snapshot of the running TCP proxy: listen address, upstream, count of currently-active client→broker connection pumps, and the (upstream_host:port, local_port) broker map inferred from observed Metadata responses. Returns `listening: false` (and zeroed/empty fields) when no proxy is active. Always allowed (administrative)."
    )]
    fn kapture_proxy_status(
        &self,
        _: Parameters<EmptyParams>,
    ) -> Result<Json<ProxyStatusResponse>, ErrorData> {
        let state = self.state()?;
        Ok(Json(proxy_status_response(&state)))
    }
}

// The tools above cannot be called from a test: `KaptureMcp` holds a
// `tauri::AppHandle`. Each one that hands frames or a TLS configuration
// across the boundary is therefore a single call to one of the
// functions below, which take what a test can build, so that the tests
// run what the tools run, redaction included.

/// `kafka_proto_frames`, whole.
fn proto_frames_for_mcp(state: &AppState, limit: Option<u32>) -> ProtoFramesResponse {
    listed_for_mcp(state.correlator().as_deref(), limit)
}

/// The frame list out of the live ring, each summary redacted.
fn listed_for_mcp(
    correlator: Option<&crate::correlator::ProtoCorrelator>,
    limit: Option<u32>,
) -> ProtoFramesResponse {
    let cap = limit.map_or(PROTO_FRAMES_HARD_LIMIT, |n| {
        (n as usize).min(PROTO_FRAMES_HARD_LIMIT)
    });
    let frames = correlator
        .map(|c| c.summaries(cap))
        .unwrap_or_default()
        .into_iter()
        .map(redact_summary_for_mcp)
        .collect::<Vec<_>>();
    ProtoFramesResponse {
        returned: frames.len(),
        frames,
    }
}

/// `kafka_inspect_frame`, whole: the snapshot pinned while the GUI is
/// paused first, the live ring after.
fn inspect_frame_for_mcp(state: &AppState, id: &str) -> InspectFrameResponse {
    frame_for_mcp(
        state.pinned_proto_frame(id),
        state.correlator().as_deref(),
        id,
    )
}

/// One frame, redacted whichever of the two it comes from: a pinned
/// frame is a copy of a ring frame and holds the same secrets.
fn frame_for_mcp(
    pinned: Option<ProtoFrame>,
    correlator: Option<&crate::correlator::ProtoCorrelator>,
    id: &str,
) -> InspectFrameResponse {
    let frame = pinned
        .or_else(|| correlator.and_then(|c| c.frame_detail(id)))
        .map(|mut frame| {
            frame.materialize_detail();
            redact_frame_for_mcp(frame)
        });
    InspectFrameResponse {
        found: frame.is_some(),
        frame,
    }
}

/// The TLS arguments of a proxy tool as the configuration the GUI
/// builds from the same values, refused by the same rule.
fn upstream_tls_for_mcp(
    args: Option<McpProxyTlsArgs>,
) -> Result<Option<crate::proxy::UpstreamTlsConfig>, ErrorData> {
    args.map(|tls| crate::commands::ProxyTlsArgs::from(tls).into_config())
        .transpose()
        .map_err(|err| ErrorData::invalid_params(err.to_string(), None))
}

fn proxy_status_response(state: &AppState) -> ProxyStatusResponse {
    state.proxy_summary().map_or(
        ProxyStatusResponse {
            listening: false,
            listen_addr: None,
            upstream: None,
            active_connections: 0,
            broker_mappings: Vec::new(),
        },
        |s| ProxyStatusResponse {
            listening: true,
            listen_addr: Some(s.listen_addr),
            upstream: Some(s.upstream),
            active_connections: s.active_connections,
            broker_mappings: s.broker_mappings,
        },
    )
}

#[tool_handler]
impl ServerHandler for KaptureMcp {
    fn get_info(&self) -> ServerConfig {
        server_config()
    }

    async fn list_resources(
        &self,
        _params: Option<PaginatedRequestParams>,
        _ctx: RequestContext<RoleServer>,
    ) -> Result<ListResourcesResult, ErrorData> {
        // No pagination: three resources, fit in a single page.
        Ok(ListResourcesResult::with_all_items(resource_catalog()))
    }

    async fn read_resource(
        &self,
        params: ReadResourceRequestParams,
        _ctx: RequestContext<RoleServer>,
    ) -> Result<ReadResourceResponse, ErrorData> {
        // Reuse the exact tool implementations so resources and tools cannot
        // drift. The tools take Parameters wrappers; we feed them the same
        // empty / default params an agent would use.
        let body = match params.uri.as_str() {
            RESOURCE_STATS_URI => {
                let Json(payload) = self.kafka_stats(Parameters(EmptyParams::default()))?;
                serde_json::to_string(&payload)
                    .map_err(|err| ErrorData::internal_error(err.to_string(), None))?
            }
            RESOURCE_MESSAGES_URI => {
                let Json(payload) =
                    self.kafka_snapshot(Parameters(SnapshotParams { limit: None }))?;
                serde_json::to_string(&payload)
                    .map_err(|err| ErrorData::internal_error(err.to_string(), None))?
            }
            RESOURCE_PROTOCOL_URI => {
                let Json(payload) =
                    self.kafka_proto_frames(Parameters(ProtoFramesParams { limit: None }))?;
                serde_json::to_string(&payload)
                    .map_err(|err| ErrorData::internal_error(err.to_string(), None))?
            }
            _ => {
                // Codex review: don't echo the caller-supplied URI back —
                // it ends up in JSON-RPC error logs and could carry
                // attacker-controlled junk.
                return Err(ErrorData::invalid_params("unknown resource URI", None));
            }
        };
        Ok(ReadResourceResult::new(vec![resource_contents(body, &params.uri)]).into())
    }
}

fn server_config() -> ServerConfig {
    // Deliberately bare `enable_resources()` — we DO NOT advertise
    // `subscribe` (no push channel implemented) nor `listChanged` (the
    // resource list is static; only the *content* changes as messages
    // flow). Agents poll read_resource at their own cadence; the bearer
    // token middleware is the rate gate.
    ServerConfig::new(
        ServerCapabilities::builder()
            .enable_tools()
            .enable_resources()
            .build(),
    )
    // Without this rmcp announces its own crate name and version.
    .with_server_info(Implementation::new(
        env!("CARGO_PKG_NAME"),
        env!("CARGO_PKG_VERSION"),
    ))
    .with_instructions(
        "Kapture — Wireshark-for-Kafka. Tools steer the live capture; \
         resources expose read-only views of the same data.",
    )
}

fn resource_catalog() -> Vec<Resource> {
    let stats = Resource::new(RESOURCE_STATS_URI, "Capture stats")
        .with_description(
            "Current ring-buffer stats + throughput. Same payload as \
             the kafka_stats tool.",
        )
        .with_mime_type(RESOURCE_MIME_TYPE);
    let messages = Resource::new(RESOURCE_MESSAGES_URI, "Recent messages")
        .with_description(
            "Up to the server hard limit of recent messages with the \
             active filter applied. Same payload as kafka_snapshot \
             called without an explicit limit.",
        )
        .with_mime_type(RESOURCE_MIME_TYPE);
    let protocol = Resource::new(RESOURCE_PROTOCOL_URI, "Recent protocol frames")
        .with_description(
            "Up to the server hard limit of recent Kafka API protocol \
             frames as lightweight summaries (no payload bytes, no \
             decoded body). Same payload as kafka_proto_frames called \
             without an explicit limit. Use kafka_inspect_frame to \
             fetch the full payload + decoded fields for one id.",
        )
        .with_mime_type(RESOURCE_MIME_TYPE);
    vec![stats, messages, protocol]
}

fn resource_contents(body: String, uri: &str) -> ResourceContents {
    ResourceContents::text(body, uri).with_mime_type(RESOURCE_MIME_TYPE)
}

/// Trim a `CapturedMessage` so a `kafka_snapshot` response can carry
/// many rows without nuking the agent's token budget. The original
/// byte sizes are preserved on `Bytes { length }` and on
/// `size_bytes`, so the agent can decide whether to reach for
/// `kafka_inspect_message` on a specific id. Truncated string/hex
/// fields are suffixed with `…[+N more]` so the agent sees the
/// elision was deliberate and not corruption.
fn trim_message_for_snapshot(mut m: CapturedMessage) -> CapturedMessage {
    m.materialize_detail();
    m.raw_hex = trim_string(&m.raw_hex, SNAPSHOT_RAW_HEX_PREVIEW_LIMIT);
    m.payload = trim_decoded(m.payload);
    if let Some(k) = m.key.as_mut() {
        if k.len() > SNAPSHOT_STRING_PREVIEW_LIMIT {
            *k = trim_string(k, SNAPSHOT_STRING_PREVIEW_LIMIT);
        }
    }
    for h in &mut m.headers {
        if h.value.len() > SNAPSHOT_STRING_PREVIEW_LIMIT {
            h.value = trim_string(&h.value, SNAPSHOT_STRING_PREVIEW_LIMIT);
        }
    }
    m
}

fn trim_decoded(v: crate::decode::DecodedValue) -> crate::decode::DecodedValue {
    use crate::decode::DecodedValue;
    match v {
        DecodedValue::Bytes { hex, length } => {
            let trimmed = if hex.len() > SNAPSHOT_HEX_PREVIEW_LIMIT {
                use std::fmt::Write as _;
                let mut s = hex[..SNAPSHOT_HEX_PREVIEW_LIMIT].to_owned();
                let _ = write!(
                    &mut s,
                    "…[+{} more chars]",
                    hex.len() - SNAPSHOT_HEX_PREVIEW_LIMIT
                );
                s
            } else {
                hex
            };
            DecodedValue::Bytes {
                hex: trimmed,
                length,
            }
        }
        DecodedValue::Primitive { ty, value } => DecodedValue::Primitive {
            ty,
            value: trim_string(&value, SNAPSHOT_STRING_PREVIEW_LIMIT),
        },
        DecodedValue::Object { fields } => DecodedValue::Object {
            fields: fields
                .into_iter()
                .map(|f| crate::decode::DecodedField {
                    name: f.name,
                    value: trim_decoded(f.value),
                })
                .collect(),
        },
        DecodedValue::Array { items } => DecodedValue::Array {
            items: items.into_iter().map(trim_decoded).collect(),
        },
    }
}

fn trim_string(s: &str, max: usize) -> String {
    use std::fmt::Write as _;
    if s.len() <= max {
        return s.to_owned();
    }
    // Cut on a UTF-8 boundary at or before `max` so we never split a
    // multi-byte char. `floor_char_boundary` is unstable, so do it by
    // hand: walk back until we find a char boundary.
    let mut cut = max;
    while cut > 0 && !s.is_char_boundary(cut) {
        cut -= 1;
    }
    let mut out = s[..cut].to_owned();
    let _ = write!(&mut out, "…[+{} more chars]", s.len() - cut);
    out
}

/// The API a frame belongs to, when this build has a schema for the
/// version it claims.
///
/// `ApiVersions` is exempt from the version bound: it is what a client
/// newer than this build sends first, and `proto_decode` has fallbacks
/// for it.
fn known_api(api_key: i32, api_version: i32) -> Option<ApiKey> {
    let api = ApiKey::try_from(i16::try_from(api_key).ok()?).ok()?;
    let newest = i32::from(api.valid_versions().max);
    let version_known =
        api_version >= 0 && (api_version <= newest || matches!(api, ApiKey::ApiVersions));
    version_known.then_some(api)
}

/// What stands in for a frame whose content carries a credential.
///
/// Even on a localhost-bound, bearer-authenticated channel: the GUI
/// shows these to the user inspecting their own traffic, while an agent
/// driving Kapture could echo them into a chat log.
///
/// Field by field against the Kafka message definitions
/// (`clients/src/main/resources/common/message/*.json`), the secret
/// sits in one direction only for the admin APIs:
///
///  * `SaslHandshake` (17), `SaslAuthenticate` (36) — the SASL exchange,
///    both ways.
///  * `CreateDelegationToken` (38) response, `DescribeDelegationToken`
///    (41) response, `RenewDelegationToken` (39) request,
///    `ExpireDelegationToken` (40) request — `Hmac`, which a client
///    presents as its SCRAM password when authenticating with the token.
///  * `AlterUserScramCredentials` (51) request — `Salt` and
///    `SaltedPassword`, the verifier a broker stores.
///
/// The opposite direction of the admin APIs holds an error code and
/// timestamps, and stays readable.
const fn credential_placeholder(api: ApiKey, direction: ProtoDirection) -> Option<&'static str> {
    match (api, direction) {
        (ApiKey::SaslHandshake | ApiKey::SaslAuthenticate, _) => {
            Some("[redacted: SASL credentials]")
        }
        (ApiKey::AlterUserScramCredentials, ProtoDirection::Send) => {
            Some("[redacted: SCRAM credentials]")
        }
        (ApiKey::RenewDelegationToken | ApiKey::ExpireDelegationToken, ProtoDirection::Send)
        | (ApiKey::CreateDelegationToken | ApiKey::DescribeDelegationToken, ProtoDirection::Recv) => {
            Some("[redacted: delegation token]")
        }
        _ => None,
    }
}

/// Redact / truncate a `ProtoFrame` before it crosses the MCP boundary.
///
/// Three protections:
///  1. **Credentials**. See [`credential_placeholder`].
///  2. **Unidentified frames**. See [`UNKNOWN_API_PLACEHOLDER`]. The
///     header fields, the `client_id` and the summary go too: they
///     were read out of bytes that are not what the parser took them
///     for, and `api_key`, `api_version` and `corr_id` alone are the
///     frame's first eight.
///  3. **Decoded-body bomb**. A typed JSON of a Fetch response with
///     hundreds of records can balloon to MBs. Truncate the JSON
///     serialisation at `PROTO_DECODED_HARD_LIMIT` so a single
///     `inspect_frame` call can't blow up the response. We replace
///     the structured value with a `String` placeholder when we
///     truncate — preferring "obviously-truncated" over "looks
///     well-formed but is silently incomplete".
fn redact_frame_for_mcp(mut f: ProtoFrame) -> ProtoFrame {
    let placeholder = if let Some(api) = known_api(f.api_key, f.api_version) {
        credential_placeholder(api, f.direction)
    } else {
        f.api_key = -1;
        f.api_version = -1;
        f.corr_id = 0;
        f.api_name = ProtoEvent::api_name_with_direction(-1, f.direction);
        f.client_id = None;
        f.summary = None;
        Some(UNKNOWN_API_PLACEHOLDER)
    };
    if let Some(placeholder) = placeholder {
        f.payload_hex = String::new();
        f.raw_payload.clear();
        f.captured = 0;
        f.decoded_json = Some(serde_json::Value::String(placeholder.to_owned()));
        return f;
    }
    if let Some(json) = f.decoded_json.as_ref() {
        if let Ok(serialised) = serde_json::to_string(json) {
            if serialised.len() > PROTO_DECODED_HARD_LIMIT {
                let mut truncated = serialised;
                truncated.truncate(PROTO_DECODED_HARD_LIMIT);
                truncated.push_str("... [truncated by MCP boundary]");
                f.decoded_json = Some(serde_json::Value::String(truncated));
            }
        }
    }
    f
}

/// The list view of the same rule: a summary carries no payload, but
/// its header fields, `client_id` and typed projection were read out of
/// the frame.
fn redact_summary_for_mcp(mut summary: ProtoFrameSummary) -> ProtoFrameSummary {
    if known_api(summary.api_key, summary.api_version).is_none() {
        summary.api_key = -1;
        summary.api_version = -1;
        summary.corr_id = 0;
        summary.api_name = ProtoEvent::api_name_with_direction(-1, summary.direction);
        summary.client_id = None;
        summary.summary = None;
    }
    summary
}

// ─────────────────────────── auth + bootstrap ───────────────────────────

#[derive(Clone)]
struct AuthState {
    token: Arc<String>,
}

async fn require_bearer(
    State(auth): State<AuthState>,
    request: Request<Body>,
    next: Next,
) -> Response {
    let provided = request
        .headers()
        .get(AUTHORIZATION)
        .and_then(|h| h.to_str().ok())
        .and_then(|s| s.strip_prefix("Bearer "));
    match provided {
        Some(t) if bool::from(t.as_bytes().ct_eq(auth.token.as_bytes())) => next.run(request).await,
        _ => {
            let mut resp = Response::new(Body::from("missing or invalid bearer token"));
            *resp.status_mut() = StatusCode::UNAUTHORIZED;
            resp
        }
    }
}

/// Read the persisted token from `<config_dir>/mcp-token`, generating
/// a fresh one if there is none to keep. On Unix the file is created
/// `0600` in a `0700` directory; on Windows we rely on the per-user
/// `app_config_dir` ACLs.
fn ensure_token(config_dir: &std::path::Path) -> std::io::Result<String> {
    let path = config_dir.join(TOKEN_FILE);
    if let Some(issued) = issued_token(&path) {
        // Agents are configured with this token, so it is kept.
        return Ok(issued);
    }
    let token = Uuid::new_v4().simple().to_string();
    crate::profiles::private_dir(config_dir)?;
    if std::fs::symlink_metadata(&path).is_ok() {
        warn!(
            token_path = %path.display(),
            "what is at the token path is not a token file of this user; issuing a new token, configured agents need it"
        );
    }
    // Whatever sits at the path is removed, not opened: the token only
    // ever lands in a file this process created.
    let mut file = crate::profiles::replace_owner_only(&path)?;
    std::io::Write::write_all(&mut file, token.as_bytes())?;
    Ok(token)
}

/// The token an earlier run left at `path`, when the file is one to
/// serve on: a regular file, reached without following a link, that
/// belongs to this user. Anything else is `None`, and replaced.
///
/// A link is not followed because what it points to was not written by
/// Kapture: its content is not a secret, and narrowing "the token
/// file" would change the mode of a file that is someone else's.
///
/// Belonging is asked of the kernel, by narrowing the file to `0600`
/// through the open descriptor: `fchmod` is refused to anyone but the
/// owner and root. So a file that stays readable by others is never
/// served on, and as root a token of the invoking user is kept rather
/// than replaced under them.
#[cfg(unix)]
fn issued_token(path: &std::path::Path) -> Option<String> {
    let named = std::fs::symlink_metadata(path).ok()?;
    if !named.file_type().is_file() {
        return None;
    }
    token_of(&named, std::fs::File::open(path).ok()?)
}

/// The token in `file`, which `open` returned for the path where
/// `lstat` had just seen `named`. Between the two calls the path may
/// have been swapped for a link: unless `file` is the very file that
/// was looked at, it is neither narrowed nor read.
#[cfg(unix)]
fn token_of(named: &std::fs::Metadata, mut file: std::fs::File) -> Option<String> {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};

    let opened = file.metadata().ok()?;
    if (opened.dev(), opened.ino()) != (named.dev(), named.ino()) {
        return None;
    }
    file.set_permissions(std::fs::Permissions::from_mode(0o600))
        .ok()?;
    token_in(&mut file)
}

/// Without Unix ownership to ask about: a regular file, not a link.
#[cfg(not(unix))]
fn issued_token(path: &std::path::Path) -> Option<String> {
    if !std::fs::symlink_metadata(path).ok()?.file_type().is_file() {
        return None;
    }
    token_in(&mut std::fs::File::open(path).ok()?)
}

fn token_in(file: &mut std::fs::File) -> Option<String> {
    let mut content = String::new();
    std::io::Read::read_to_string(file, &mut content).ok()?;
    let token = content.trim();
    (!token.is_empty()).then(|| token.to_owned())
}

/// A bound listener and the token its requests must carry.
struct Started {
    listener: TcpListener,
    port: u16,
    token: String,
}

/// Bind first, token second: a port another program holds must not
/// leave a token behind for the GUI to hand out.
async fn bind_then_load_token(port: u16, config_dir: &std::path::Path) -> std::io::Result<Started> {
    let listener = TcpListener::bind(("127.0.0.1", port)).await?;
    let port = listener.local_addr()?.port();
    let token = ensure_token(config_dir).map_err(|err| {
        std::io::Error::new(
            err.kind(),
            format!(
                "bearer token at {}: {err}",
                config_dir.join(TOKEN_FILE).display()
            ),
        )
    })?;
    Ok(Started {
        listener,
        port,
        token,
    })
}

/// Everything `spawn` does short of serving, with the outcome recorded
/// on `state` for `mcp_info`.
async fn start(
    state: &AppState,
    port: u16,
    config_dir: &std::path::Path,
) -> std::io::Result<Started> {
    let outcome = bind_then_load_token(port, config_dir).await;
    state.set_mcp_server_status(match &outcome {
        Ok(started) => McpServerStatus::Listening {
            port: started.port,
            token: BearerToken(started.token.clone()),
            token_path: config_dir.join(TOKEN_FILE),
        },
        Err(err) => {
            let port_in_use = err.kind() == std::io::ErrorKind::AddrInUse;
            McpServerStatus::Failed {
                port,
                reason: err.to_string(),
                port_in_use,
                issued_token_path: issued_token_path(config_dir, port_in_use),
            }
        }
    });
    outcome
}

/// The token file an earlier run left, when the port is held by
/// another program. Looked at only: not read, not followed if it is a
/// link, and no token is created for the occasion.
fn issued_token_path(config_dir: &std::path::Path, port_in_use: bool) -> Option<PathBuf> {
    let path = config_dir.join(TOKEN_FILE);
    let issued = port_in_use && std::fs::symlink_metadata(&path).is_ok_and(|meta| meta.is_file());
    issued.then_some(path)
}

/// Spawn the MCP server bound to `127.0.0.1:<port>`. Persists / loads
/// the bearer token from `config_dir/mcp-token`. Returns the chosen
/// port (in case 0 is requested for ephemeral binding).
pub async fn spawn(
    app_handle: tauri::AppHandle,
    port: u16,
    config_dir: PathBuf,
) -> std::io::Result<u16> {
    let Started {
        listener,
        port: bound,
        token,
    } = {
        let state = app_handle
            .try_state::<AppState>()
            .ok_or_else(|| std::io::Error::other("AppState not initialised"))?;
        start(&state, port, &config_dir).await?
    };
    info!(
        port = bound,
        token_path = %config_dir.join(TOKEN_FILE).display(),
        "mcp server listening on http://127.0.0.1:{bound}/mcp"
    );

    let factory_handle = app_handle.clone();
    let service = StreamableHttpService::new(
        move || Ok(KaptureMcp::new(factory_handle.clone())),
        Arc::new(LocalSessionManager::default()),
        StreamableHttpServerConfig::default(),
    );
    let auth = AuthState {
        token: Arc::new(token),
    };
    let router = axum::Router::new()
        .nest_service("/mcp", service)
        .layer(middleware::from_fn_with_state(auth, require_bearer));

    tokio::spawn(async move {
        if let Err(err) = axum::serve(listener, router).await {
            warn!(error = %err, "mcp server stopped");
        }
    });
    Ok(bound)
}

/// Default localhost port used by Kapture's MCP server.
#[must_use]
pub const fn default_port() -> u16 {
    DEFAULT_PORT
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn server_announces_kapture_not_the_mcp_library() {
        let info = server_config().server_info;
        assert_eq!(info.name, "kapture");
        assert_eq!(info.version, env!("CARGO_PKG_VERSION"));
    }

    #[test]
    fn resource_bodies_carry_the_mime_type_the_listing_advertises() {
        let catalog = resource_catalog();
        assert_eq!(catalog.len(), 3);
        for resource in catalog {
            assert_eq!(resource.mime_type.as_deref(), Some("application/json"));
            let ResourceContents::TextResourceContents { uri, mime_type, .. } =
                resource_contents("{}".to_owned(), &resource.uri)
            else {
                unreachable!("resource bodies are text");
            };
            assert_eq!(uri, resource.uri);
            assert_eq!(mime_type, resource.mime_type, "{uri}");
        }
    }

    // ── Bearer token at rest ─────────────────────────────────────────

    #[cfg(unix)]
    fn mode_of(path: &std::path::Path) -> std::io::Result<u32> {
        use std::os::unix::fs::PermissionsExt;
        Ok(std::fs::metadata(path)?.permissions().mode() & 0o777)
    }

    /// Agents are configured with the existing token, so it is kept;
    /// its file is narrowed.
    #[cfg(unix)]
    #[test]
    fn existing_token_with_lax_permissions_is_kept_and_tightened() -> std::io::Result<()> {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir()?;
        let path = dir.path().join("mcp-token");
        std::fs::write(&path, "preexistingtoken\n")?;
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644))?;

        assert_eq!(ensure_token(dir.path())?, "preexistingtoken");
        assert_eq!(mode_of(&path)?, 0o600);
        Ok(())
    }

    /// The token must land in a file this process created, never in
    /// whatever a link at that path points to.
    #[cfg(unix)]
    #[test]
    fn token_is_not_written_through_a_planted_symlink() -> std::io::Result<()> {
        let dir = tempfile::tempdir()?;
        let elsewhere = dir.path().join("elsewhere");
        let path = dir.path().join("mcp-token");
        std::os::unix::fs::symlink(&elsewhere, &path)?;

        let token = ensure_token(dir.path())?;

        assert!(!elsewhere.exists(), "the token followed the symlink");
        assert!(std::fs::symlink_metadata(&path)?.file_type().is_file());
        assert_eq!(std::fs::read_to_string(&path)?, token);
        assert_eq!(mode_of(&path)?, 0o600);
        Ok(())
    }

    /// The reviewer's run: `mcp-token` is a link to a file that exists
    /// and can be read. What that file holds is not a token of ours,
    /// and the file is not ours to narrow.
    #[cfg(unix)]
    #[test]
    fn token_path_left_as_a_link_to_a_readable_file_is_not_followed() -> std::io::Result<()> {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir()?;
        let outside = tempfile::tempdir()?;
        let target = outside.path().join("readable-by-all");
        std::fs::write(&target, "planted-token")?;
        std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o644))?;
        let path = dir.path().join(TOKEN_FILE);
        std::os::unix::fs::symlink(&target, &path)?;

        let token = ensure_token(dir.path())?;

        assert_ne!(
            token, "planted-token",
            "what the link points to became the bearer token"
        );
        assert_eq!(std::fs::read_to_string(&target)?, "planted-token");
        assert_eq!(mode_of(&target)?, 0o644, "the link's target was narrowed");
        assert!(std::fs::symlink_metadata(&path)?.file_type().is_file());
        assert_eq!(std::fs::read_to_string(&path)?, token);
        assert_eq!(mode_of(&path)?, 0o600);
        Ok(())
    }

    /// Only a regular file is opened. A directory at the token path
    /// is a failed start, and is left as it was: narrowing "the token
    /// file" must not reach it.
    #[cfg(unix)]
    #[test]
    fn what_is_not_a_regular_file_at_the_token_path_is_left_as_it_is() -> std::io::Result<()> {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir()?;
        let path = dir.path().join(TOKEN_FILE);
        std::fs::create_dir(&path)?;
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755))?;

        let outcome = ensure_token(dir.path());

        assert!(outcome.is_err(), "{outcome:?}");
        assert_eq!(mode_of(&path)?, 0o755);
        Ok(())
    }

    /// What `open` returns is trusted only if it is the file `lstat`
    /// saw. The swap between the two calls cannot be staged, so the
    /// test hands over its outcome: one file looked at, another opened.
    #[cfg(unix)]
    #[test]
    fn a_file_other_than_the_one_looked_at_is_neither_read_nor_narrowed() -> std::io::Result<()> {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir()?;
        let looked_at = dir.path().join("looked-at");
        let swapped_in = dir.path().join("swapped-in");
        for path in [&looked_at, &swapped_in] {
            std::fs::write(path, "a-token")?;
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o644))?;
        }
        let named = std::fs::symlink_metadata(&looked_at)?;

        let through_a_swap = token_of(&named, std::fs::File::open(&swapped_in)?);
        assert_eq!(through_a_swap, None);
        assert_eq!(mode_of(&swapped_in)?, 0o644);

        let same_file = token_of(&named, std::fs::File::open(&looked_at)?);
        assert_eq!(same_file.as_deref(), Some("a-token"));
        Ok(())
    }

    /// A file this process is refused the `chmod` of is not served on.
    /// That refusal is how a file of another user shows; planting one
    /// takes privileges, so the test gets the same refusal from the
    /// user-immutable flag, which macOS has.
    #[cfg(target_os = "macos")]
    #[test]
    fn token_file_this_process_may_not_chmod_is_not_served_on() -> std::io::Result<()> {
        let flag = |value: &str, path: &std::path::Path| {
            std::process::Command::new("/usr/bin/chflags")
                .arg(value)
                .arg(path)
                .status()
        };
        let dir = tempfile::tempdir()?;
        let path = dir.path().join(TOKEN_FILE);
        std::fs::write(&path, "token-in-a-file-we-may-not-chmod")?;
        assert!(flag("uchg", &path)?.success());

        let outcome = ensure_token(dir.path());

        let content = std::fs::read_to_string(&path);
        assert!(flag("nouchg", &path)?.success());
        assert!(outcome.is_err(), "{outcome:?}");
        assert_eq!(content?, "token-in-a-file-we-may-not-chmod");
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn token_directory_is_created_private() -> std::io::Result<()> {
        let root = tempfile::tempdir()?;
        let dir = root.path().join("fresh").join("io.kapture.app");

        ensure_token(&dir)?;

        assert_eq!(mode_of(&dir)?, 0o700);
        assert_eq!(mode_of(&dir.join("mcp-token"))?, 0o600);
        Ok(())
    }

    // ── Start-up outcome ─────────────────────────────────────────────

    fn fresh_state(config_dir: &std::path::Path) -> Result<AppState, Box<dyn std::error::Error>> {
        let profiles = crate::profiles::ProfileStore::open(config_dir.to_path_buf())?;
        Ok(AppState::new(Arc::new(profiles)))
    }

    /// What the MCP modal receives for the state's current status.
    fn modal_payload(state: &AppState) -> Result<serde_json::Value, Box<dyn std::error::Error>> {
        let info = crate::commands::McpInfo::from_status(state.mcp_server_status());
        Ok(serde_json::to_value(&info)?)
    }

    /// Port 7878 already held by another program: nothing of ours
    /// would answer, so neither a token nor a URL may be on offer.
    #[tokio::test]
    async fn busy_port_creates_no_token_and_offers_none() -> Result<(), Box<dyn std::error::Error>>
    {
        let squatter = std::net::TcpListener::bind("127.0.0.1:0")?;
        let port = squatter.local_addr()?.port();
        let dir = tempfile::tempdir()?;
        let state = fresh_state(dir.path())?;

        let outcome = start(&state, port, dir.path()).await;

        assert_eq!(
            outcome.err().map(|err| err.kind()),
            Some(std::io::ErrorKind::AddrInUse)
        );
        assert!(
            !dir.path().join(TOKEN_FILE).exists(),
            "a token was created although nothing of ours listens"
        );
        let payload = modal_payload(&state)?;
        assert_eq!(payload["status"], "failed");
        assert_eq!(payload["port"], port);
        assert_eq!(payload["portInUse"], true);
        for withheld in ["url", "token", "tokenPath"] {
            assert!(
                payload.get(withheld).is_none(),
                "{withheld} offered: {payload}"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn free_port_reports_the_bound_port_and_the_token_it_enforces(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let state = fresh_state(dir.path())?;

        let started = start(&state, 0, dir.path()).await?;

        let payload = modal_payload(&state)?;
        assert_eq!(payload["status"], "listening");
        assert_eq!(payload["port"], started.port);
        assert_eq!(
            payload["url"],
            format!("http://127.0.0.1:{}/mcp", started.port)
        );
        assert_eq!(payload["token"], started.token);
        assert_eq!(
            payload["tokenPath"],
            dir.path().join(TOKEN_FILE).to_string_lossy().as_ref()
        );
        Ok(())
    }

    #[test]
    fn nothing_is_offered_before_the_server_has_reported() -> Result<(), Box<dyn std::error::Error>>
    {
        let dir = tempfile::tempdir()?;
        let state = fresh_state(dir.path())?;

        let payload = modal_payload(&state)?;

        assert_eq!(payload, serde_json::json!({ "status": "starting" }));
        Ok(())
    }

    /// The other way a start fails: the port is free, the token is not
    /// usable. The reason names the file, and the port is released.
    #[tokio::test]
    async fn unusable_token_file_is_a_failed_start_that_names_the_file(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let state = fresh_state(dir.path())?;
        let token_path = dir.path().join(TOKEN_FILE);
        std::fs::create_dir(&token_path)?;

        let outcome = start(&state, 0, dir.path()).await;

        assert!(outcome.is_err());
        let payload = modal_payload(&state)?;
        assert_eq!(payload["status"], "failed");
        assert_eq!(payload["portInUse"], false);
        let reason = payload["reason"].as_str().unwrap_or_default();
        assert!(
            reason.contains(&token_path.display().to_string()),
            "{reason}"
        );
        assert!(payload.get("token").is_none(), "token offered: {payload}");
        Ok(())
    }

    /// The modal shows the token requests are checked against, not what
    /// the file holds by the time the modal opens.
    #[tokio::test]
    async fn modal_shows_the_token_the_server_enforces_whatever_became_of_the_file(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let state = fresh_state(dir.path())?;
        let started = start(&state, 0, dir.path()).await?;
        let token_path = dir.path().join(TOKEN_FILE);

        std::fs::write(&token_path, "another-token-written-since")?;
        assert_eq!(modal_payload(&state)?["token"], started.token);

        std::fs::remove_file(&token_path)?;
        let payload = modal_payload(&state)?;
        assert_eq!(payload["status"], "listening");
        assert_eq!(payload["token"], started.token);
        Ok(())
    }

    /// The status sits in `AppState`: printing it must not print the
    /// token it carries.
    #[tokio::test]
    async fn status_does_not_print_the_token_it_carries() -> Result<(), Box<dyn std::error::Error>>
    {
        let dir = tempfile::tempdir()?;
        let state = fresh_state(dir.path())?;
        let started = start(&state, 0, dir.path()).await?;

        let printed = format!("{:?}", state.mcp_server_status());

        assert!(printed.contains("Listening"), "{printed}");
        assert!(!printed.contains(&started.token), "{printed}");
        Ok(())
    }

    /// Port held by another program, and a token issued by an earlier
    /// run: the clients configured with it kept calling that port. The
    /// modal is told which file to delete to have another issued, and
    /// is still given neither the token nor a URL.
    #[tokio::test]
    async fn busy_port_names_the_file_of_a_token_issued_earlier_and_offers_none(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let squatter = std::net::TcpListener::bind("127.0.0.1:0")?;
        let port = squatter.local_addr()?.port();
        let dir = tempfile::tempdir()?;
        let issued = ensure_token(dir.path())?;
        let state = fresh_state(dir.path())?;

        let outcome = start(&state, port, dir.path()).await;

        assert!(outcome.is_err());
        let payload = modal_payload(&state)?;
        assert_eq!(payload["status"], "failed");
        assert_eq!(payload["portInUse"], true);
        assert_eq!(
            payload["issuedTokenPath"],
            dir.path().join(TOKEN_FILE).to_string_lossy().as_ref()
        );
        assert!(
            !payload.to_string().contains(&issued),
            "the token itself is offered: {payload}"
        );
        assert!(payload.get("url").is_none(), "url offered: {payload}");
        assert_eq!(
            std::fs::read_to_string(dir.path().join(TOKEN_FILE))?,
            issued
        );
        Ok(())
    }

    /// No token was ever issued: no client could send one, and there
    /// is nothing to replace.
    #[tokio::test]
    async fn busy_port_names_no_token_file_when_none_was_issued(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let squatter = std::net::TcpListener::bind("127.0.0.1:0")?;
        let port = squatter.local_addr()?.port();
        let dir = tempfile::tempdir()?;
        let state = fresh_state(dir.path())?;

        let outcome = start(&state, port, dir.path()).await;

        assert!(outcome.is_err());
        let payload = modal_payload(&state)?;
        assert_eq!(payload["portInUse"], true);
        assert!(
            payload.get("issuedTokenPath").is_none(),
            "a token file is named although none exists: {payload}"
        );
        Ok(())
    }

    /// Only a port held by another program sends tokens astray, and
    /// only a regular file is a token an earlier run issued.
    #[cfg(unix)]
    #[test]
    fn issued_token_file_is_named_only_for_a_busy_port_and_a_regular_file() -> std::io::Result<()> {
        let dir = tempfile::tempdir()?;
        ensure_token(dir.path())?;
        let linked = tempfile::tempdir()?;
        std::os::unix::fs::symlink(dir.path().join(TOKEN_FILE), linked.path().join(TOKEN_FILE))?;

        assert_eq!(
            issued_token_path(dir.path(), true),
            Some(dir.path().join(TOKEN_FILE))
        );
        assert_eq!(issued_token_path(dir.path(), false), None);
        assert_eq!(issued_token_path(linked.path(), true), None);
        Ok(())
    }

    // ── Redaction at the MCP boundary ────────────────────────────────
    // Frames go through the proxy's own tap (`build_proto_event`) into
    // a correlator, then through what the two frame tools serialise.

    use bytes::{Bytes, BytesMut};
    use kafka_protocol::messages::{RequestHeader, ResponseHeader};
    use kafka_protocol::protocol::{Encodable, StrBytes};

    use crate::correlator::ProtoCorrelator;
    use crate::proxy::{build_proto_event, ConnectionId, CorrelationMap, ProxyDirection};

    type TestResult = Result<(), Box<dyn std::error::Error>>;

    const FROM_CLIENT: ProxyDirection = ProxyDirection::ClientToUpstream;
    const FROM_BROKER: ProxyDirection = ProxyDirection::UpstreamToClient;

    fn request_frame<B: Encodable>(
        api: ApiKey,
        version: i16,
        corr_id: i32,
        body: &B,
    ) -> Result<Vec<u8>, Box<dyn std::error::Error>> {
        let mut header = RequestHeader::default();
        header.request_api_key = api as i16;
        header.request_api_version = version;
        header.correlation_id = corr_id;
        header.client_id = Some(StrBytes::from_static_str("adminclient-1"));
        let mut out = BytesMut::new();
        header.encode(&mut out, api.request_header_version(version))?;
        body.encode(&mut out, version)?;
        Ok(out.to_vec())
    }

    fn response_frame<B: Encodable>(
        api: ApiKey,
        version: i16,
        corr_id: i32,
        body: &B,
    ) -> Result<Vec<u8>, Box<dyn std::error::Error>> {
        let mut header = ResponseHeader::default();
        header.correlation_id = corr_id;
        let mut out = BytesMut::new();
        header.encode(&mut out, api.response_header_version(version))?;
        body.encode(&mut out, version)?;
        Ok(out.to_vec())
    }

    /// The frames of one connection, in order, as the proxy captures them.
    fn captured(frames: &[(ProxyDirection, Vec<u8>)]) -> std::io::Result<ProtoCorrelator> {
        let correlator = ProtoCorrelator::new();
        let corr_map = CorrelationMap::default();
        for (direction, frame) in frames {
            let event = build_proto_event(*direction, ConnectionId(1), 9092, frame, &corr_map)?;
            correlator.record_event(&event);
        }
        Ok(correlator)
    }

    /// What `kafka_inspect_frame` returns for each captured frame, oldest first.
    fn inspected(correlator: &ProtoCorrelator) -> Vec<ProtoFrame> {
        listed_for_mcp(Some(correlator), None)
            .frames
            .iter()
            .filter_map(|summary| frame_for_mcp(None, Some(correlator), &summary.id).frame)
            .collect()
    }

    /// Everything an authenticated MCP client can read about protocol
    /// frames: the `kafka_proto_frames` list and `kafka_inspect_frame`
    /// for every id in it.
    fn everything_mcp_can_read(correlator: &ProtoCorrelator) -> serde_json::Result<String> {
        let listed = listed_for_mcp(Some(correlator), None).frames;
        Ok(format!(
            "{}\n{}",
            serde_json::to_string(&listed)?,
            serde_json::to_string(&inspected(correlator))?
        ))
    }

    /// A secret may show as hex of the wire bytes, as the byte array of
    /// the decoded body, or as text.
    fn assert_absent(visible: &str, secret: &[u8], what: &str) {
        let as_decoded_bytes = secret
            .iter()
            .map(u8::to_string)
            .collect::<Vec<_>>()
            .join(",");
        for form in [
            hex::encode(secret),
            as_decoded_bytes,
            String::from_utf8_lossy(secret).into_owned(),
        ] {
            assert!(
                !visible.contains(&form),
                "{what} crossed the MCP boundary:\n{visible}"
            );
        }
    }

    const HMAC: &[u8] = b"fixture-delegation-token-hmac-0123456789";
    const SALTED_PASSWORD: &[u8] = b"fixture-salted-password-0123456789abcdef";

    /// A request the ring keeps whole and only the MCP boundary redacts.
    fn scram_upsert_request(corr_id: i32) -> Result<Vec<u8>, Box<dyn std::error::Error>> {
        use kafka_protocol::messages::alter_user_scram_credentials_request::ScramCredentialUpsertion;
        use kafka_protocol::messages::AlterUserScramCredentialsRequest;

        let mut upsertion = ScramCredentialUpsertion::default();
        upsertion.name = StrBytes::from_static_str("svc-orders");
        upsertion.mechanism = 1;
        upsertion.iterations = 4096;
        upsertion.salt = Bytes::from_static(b"fixture-salt-0123456789");
        upsertion.salted_password = Bytes::from_static(SALTED_PASSWORD);
        let mut request = AlterUserScramCredentialsRequest::default();
        request.upsertions = vec![upsertion];
        request_frame(ApiKey::AlterUserScramCredentials, 0, corr_id, &request)
    }

    /// While the GUI is paused `kafka_inspect_frame` answers from the
    /// pinned snapshot, whose frames are copies of the ring's and hold
    /// what the ring holds. That branch redacts like the other.
    #[test]
    fn inspect_tool_redacts_a_frame_served_from_the_pinned_snapshot() -> TestResult {
        let correlator = captured(&[(FROM_CLIENT, scram_upsert_request(7)?)])?;
        let id = correlator
            .summaries(1)
            .first()
            .map(|summary| summary.id.clone())
            .ok_or("no frame captured")?;
        let pinned = correlator.frame_detail(&id).ok_or("no frame detail")?;
        assert!(
            pinned.payload_hex.contains(&hex::encode(SALTED_PASSWORD)),
            "the fixture no longer holds the secret: the test would prove nothing"
        );
        let dir = tempfile::tempdir()?;
        let state = fresh_state(dir.path())?;
        state.set_pinned_proto_frames(Some(std::iter::once((id.clone(), pinned)).collect()));

        let answer = inspect_frame_for_mcp(&state, &id);

        assert!(answer.found);
        let visible = serde_json::to_string(&answer)?;
        assert_absent(&visible, SALTED_PASSWORD, "the SCRAM salted password");
        assert!(!inspect_frame_for_mcp(&state, "not-a-pinned-id").found);
        Ok(())
    }

    /// Both frame tools against a state that holds a running capture,
    /// which is what they are given in the app.
    #[tokio::test]
    async fn frame_tools_redact_what_a_running_capture_holds() -> TestResult {
        let correlator = Arc::new(ProtoCorrelator::new());
        let corr_map = CorrelationMap::default();
        for (direction, frame) in [
            (FROM_CLIENT, scram_upsert_request(7)?),
            (FROM_CLIENT, b"\0A\0fixture-Passw0rd".to_vec()),
        ] {
            let event = build_proto_event(direction, ConnectionId(1), 9092, &frame, &corr_map)?;
            correlator.record_event(&event);
        }
        let dir = tempfile::tempdir()?;
        let state = fresh_state(dir.path())?;
        let no_op_sink: crate::proxy_handle::RecordSink = Arc::new(|_msg| {});
        let proxy = crate::proxy::ProxyHandle::start(
            crate::proxy::ProxyConfig::new("127.0.0.1:9".to_owned(), 0),
            Arc::clone(&correlator),
            no_op_sink,
        )
        .await?;
        state.install_proxy(proxy, Arc::clone(&correlator));

        let listed = proto_frames_for_mcp(&state, None);
        let inspected: Vec<InspectFrameResponse> = listed
            .frames
            .iter()
            .map(|summary| inspect_frame_for_mcp(&state, &summary.id))
            .collect();
        if let Some(proxy) = state.take_proxy() {
            proxy.stop().await;
        }

        assert_eq!(listed.returned, 2);
        assert!(inspected.iter().all(|answer| answer.found));
        let visible = format!(
            "{}\n{}",
            serde_json::to_string(&listed)?,
            serde_json::to_string(&inspected)?
        );
        assert_absent(&visible, SALTED_PASSWORD, "the SCRAM salted password");
        assert_absent(&visible, b"fixture-Passw0rd", "an unknown frame's content");
        // The unknown frame's header fields are content too.
        assert_eq!(
            listed
                .frames
                .iter()
                .map(|f| (f.api_key, f.api_name.as_str()))
                .collect::<Vec<_>>(),
            [
                (51, "AlterUserScramCredentialsRequest"),
                (-1, "UnknownRequest")
            ]
        );
        Ok(())
    }

    /// The proxy tools refuse a TLS configuration by the rule the GUI
    /// applies, and lose none of its three values on the way.
    #[test]
    fn proxy_tools_build_the_tls_configuration_the_gui_would() -> TestResult {
        let waived_without_a_ca = upstream_tls_for_mcp(Some(McpProxyTlsArgs {
            server_name: "broker.internal".to_owned(),
            ca_path: None,
            skip_hostname_verification: true,
        }));
        let refusal = waived_without_a_ca.err().ok_or("accepted")?;
        assert!(
            refusal.message.contains("needs a CA certificate path"),
            "{}",
            refusal.message
        );

        let pinned = upstream_tls_for_mcp(Some(McpProxyTlsArgs {
            server_name: "broker.internal".to_owned(),
            ca_path: Some("/etc/kapture/broker-ca.pem".to_owned()),
            skip_hostname_verification: true,
        }))
        .map_err(|err| err.message.into_owned())?
        .ok_or("no configuration")?;
        assert_eq!(pinned.server_name, "broker.internal");
        assert_eq!(
            pinned.ca_path.as_deref(),
            Some(std::path::Path::new("/etc/kapture/broker-ca.pem"))
        );
        assert!(pinned.skip_hostname_verification);

        assert!(upstream_tls_for_mcp(None)
            .map_err(|err| err.message.into_owned())?
            .is_none());
        Ok(())
    }

    #[test]
    fn scram_credential_upsert_request_is_redacted() -> TestResult {
        use kafka_protocol::messages::alter_user_scram_credentials_request::ScramCredentialUpsertion;
        use kafka_protocol::messages::AlterUserScramCredentialsRequest;

        const SALT: &[u8] = b"fixture-salt-0123456789";
        const SALTED_PASSWORD: &[u8] = b"fixture-salted-password-0123456789abcdef";
        let mut upsertion = ScramCredentialUpsertion::default();
        upsertion.name = StrBytes::from_static_str("svc-orders");
        upsertion.mechanism = 1;
        upsertion.iterations = 4096;
        upsertion.salt = Bytes::from_static(SALT);
        upsertion.salted_password = Bytes::from_static(SALTED_PASSWORD);
        let mut request = AlterUserScramCredentialsRequest::default();
        request.upsertions = vec![upsertion];
        let correlator = captured(&[(
            FROM_CLIENT,
            request_frame(ApiKey::AlterUserScramCredentials, 0, 7, &request)?,
        )])?;

        let visible = everything_mcp_can_read(&correlator)?;

        assert_absent(&visible, SALTED_PASSWORD, "the SCRAM salted password");
        assert_absent(&visible, SALT, "the SCRAM salt");
        Ok(())
    }

    #[test]
    fn create_delegation_token_response_is_redacted() -> TestResult {
        use kafka_protocol::messages::{
            CreateDelegationTokenRequest, CreateDelegationTokenResponse,
        };

        let mut response = CreateDelegationTokenResponse::default();
        response.token_id = StrBytes::from_static_str("token-id-1");
        response.hmac = Bytes::from_static(HMAC);
        let correlator = captured(&[
            (
                FROM_CLIENT,
                request_frame(
                    ApiKey::CreateDelegationToken,
                    2,
                    7,
                    &CreateDelegationTokenRequest::default(),
                )?,
            ),
            (
                FROM_BROKER,
                response_frame(ApiKey::CreateDelegationToken, 2, 7, &response)?,
            ),
        ])?;

        let visible = everything_mcp_can_read(&correlator)?;

        assert_absent(&visible, HMAC, "the delegation token HMAC");
        Ok(())
    }

    #[test]
    fn renew_delegation_token_request_is_redacted() -> TestResult {
        use kafka_protocol::messages::RenewDelegationTokenRequest;

        let mut request = RenewDelegationTokenRequest::default();
        request.hmac = Bytes::from_static(HMAC);
        let correlator = captured(&[(
            FROM_CLIENT,
            request_frame(ApiKey::RenewDelegationToken, 2, 7, &request)?,
        )])?;

        let visible = everything_mcp_can_read(&correlator)?;

        assert_absent(&visible, HMAC, "the delegation token HMAC");
        Ok(())
    }

    #[test]
    fn expire_delegation_token_request_is_redacted() -> TestResult {
        use kafka_protocol::messages::ExpireDelegationTokenRequest;

        let mut request = ExpireDelegationTokenRequest::default();
        request.hmac = Bytes::from_static(HMAC);
        let correlator = captured(&[(
            FROM_CLIENT,
            request_frame(ApiKey::ExpireDelegationToken, 2, 7, &request)?,
        )])?;

        let visible = everything_mcp_can_read(&correlator)?;

        assert_absent(&visible, HMAC, "the delegation token HMAC");
        Ok(())
    }

    #[test]
    fn describe_delegation_token_response_is_redacted() -> TestResult {
        use kafka_protocol::messages::describe_delegation_token_response::DescribedDelegationToken;
        use kafka_protocol::messages::{
            DescribeDelegationTokenRequest, DescribeDelegationTokenResponse,
        };

        let mut token = DescribedDelegationToken::default();
        token.token_id = StrBytes::from_static_str("token-id-1");
        token.hmac = Bytes::from_static(HMAC);
        let mut response = DescribeDelegationTokenResponse::default();
        response.tokens = vec![token];
        let correlator = captured(&[
            (
                FROM_CLIENT,
                request_frame(
                    ApiKey::DescribeDelegationToken,
                    2,
                    7,
                    &DescribeDelegationTokenRequest::default(),
                )?,
            ),
            (
                FROM_BROKER,
                response_frame(ApiKey::DescribeDelegationToken, 2, 7, &response)?,
            ),
        ])?;

        let visible = everything_mcp_can_read(&correlator)?;

        assert_absent(&visible, HMAC, "the delegation token HMAC");
        Ok(())
    }

    /// Pre-KIP-152 SASL: after `SaslHandshake` v0 the token travels as a
    /// bare size-prefixed frame. Read as a request header, its first two
    /// bytes are an API key no Kafka version has (kafka-python <= 2.0.2
    /// sends `user \0 user \0 password`).
    #[test]
    fn frame_whose_api_is_unknown_is_withheld() -> TestResult {
        const PASSWORD: &str = "fixture-Passw0rd-do-not-leak";
        let token = format!("svc-orders\0svc-orders\0{PASSWORD}").into_bytes();
        // The broker's PLAIN ack is an empty frame: no correlation id,
        // so no request to pair it with.
        let correlator = captured(&[(FROM_CLIENT, token.clone()), (FROM_BROKER, Vec::new())])?;

        let visible = everything_mcp_can_read(&correlator)?;

        assert_absent(&visible, PASSWORD.as_bytes(), "the SASL/PLAIN password");
        assert_absent(&visible, &token, "the SASL/PLAIN token");
        for frame in inspected(&correlator) {
            assert_eq!(frame.payload_hex, "");
            assert_eq!(
                frame.decoded_json,
                Some(serde_json::Value::String(
                    UNKNOWN_API_PLACEHOLDER.to_owned()
                ))
            );
        }
        Ok(())
    }

    /// Same framing with an empty authzid (`\0 user \0 password`, what
    /// the Java and librdkafka PLAIN clients send): the first two bytes
    /// are `0x00` and the user name's first character, which for a
    /// capital letter or a digit is a real API key. The version that
    /// follows is not one that API has.
    #[test]
    fn frame_claiming_a_version_its_api_does_not_have_is_withheld() -> TestResult {
        const PASSWORD: &str = "fixture-Passw0rd-do-not-leak";
        // 7-character user name, password led by a digit: read as a
        // request header, `client_id` then resolves to password bytes.
        let token = format!("\0Admin01\0{}", "0".repeat(60) + PASSWORD).into_bytes();
        assert_eq!(i16::from_be_bytes([token[0], token[1]]), 65);
        let correlator = captured(&[(FROM_CLIENT, token.clone())])?;

        let visible = everything_mcp_can_read(&correlator)?;

        assert_absent(&visible, PASSWORD.as_bytes(), "the SASL/PLAIN password");
        assert_absent(
            &visible,
            &token[10..40],
            "password bytes read as a client id",
        );
        Ok(())
    }

    /// `apiKey`, `apiVersion` and `corrId` are the first eight bytes of
    /// a frame read as a request header (the first four as a response).
    /// For a frame that is not a known API they are content like the
    /// rest: after a one-letter user name, five characters of password.
    #[test]
    fn header_fields_of_an_unknown_frame_are_not_read_out_of_its_bytes() -> TestResult {
        let token = b"\0A\0fixture-Passw0rd".to_vec();
        let broker_token = b"r=fixturenonce,s=Zml4dHVyZS1zYWx0,i=4096".to_vec();
        let correlator = captured(&[(FROM_CLIENT, token), (FROM_BROKER, broker_token)])?;

        let listed = listed_for_mcp(Some(&correlator), None).frames;
        let detailed = inspected(&correlator);

        let seen = listed
            .iter()
            .map(|f| (f.api_key, f.api_version, f.corr_id, f.api_name.as_str()))
            .chain(
                detailed
                    .iter()
                    .map(|f| (f.api_key, f.api_version, f.corr_id, f.api_name.as_str())),
            )
            .collect::<Vec<_>>();
        assert_eq!(
            seen,
            [
                (-1, -1, 0, "UnknownRequest"),
                (-1, -1, 0, "UnknownResponse"),
                (-1, -1, 0, "UnknownRequest"),
                (-1, -1, 0, "UnknownResponse"),
            ]
        );
        Ok(())
    }

    /// Since the proxy follows the pre-KIP-152 exchange itself, a token
    /// that comes after a `SaslHandshake` v0 reaches this boundary
    /// already replaced, filed under `SaslAuthenticate`.
    #[test]
    fn legacy_sasl_exchange_crosses_as_redacted_sasl_frames() -> TestResult {
        const PASSWORD: &str = "fixture-Passw0rd-do-not-leak";
        // `SaslHandshake` v0 request (header v1, `client_id` "c") and response.
        let handshake = [&[0, 17, 0, 0, 0, 0, 0, 1, 0, 1, b'c', 0, 5][..], b"PLAIN"].concat();
        let handshake_response = [&[0, 0, 0, 1, 0, 0, 0, 0, 0, 1, 0, 5][..], b"PLAIN"].concat();
        let token = format!("\0Admin01\0{PASSWORD}").into_bytes();
        let correlator = captured(&[
            (FROM_CLIENT, handshake),
            (FROM_BROKER, handshake_response),
            (FROM_CLIENT, token),
            (FROM_BROKER, Vec::new()),
        ])?;

        let visible = everything_mcp_can_read(&correlator)?;
        let frames = inspected(&correlator);

        assert_absent(&visible, PASSWORD.as_bytes(), "the SASL/PLAIN password");
        assert_absent(&visible, b"Admin01", "the SASL/PLAIN user name");
        for frame in &frames[2..] {
            assert_eq!(
                (frame.api_key, frame.api_version, frame.corr_id),
                (36, 0, 0)
            );
            assert_eq!(
                frame.decoded_json,
                Some(serde_json::Value::String(
                    "[redacted: SASL credentials]".to_owned()
                ))
            );
        }
        Ok(())
    }

    /// The answers to the redacted requests carry an error code and no
    /// secret; an agent diagnosing a failed credential change needs them.
    #[test]
    fn frames_without_a_secret_keep_their_content() -> TestResult {
        use kafka_protocol::messages::alter_user_scram_credentials_response::AlterUserScramCredentialsResult;
        use kafka_protocol::messages::{
            AlterUserScramCredentialsRequest, AlterUserScramCredentialsResponse, MetadataRequest,
        };

        let mut result = AlterUserScramCredentialsResult::default();
        result.user = StrBytes::from_static_str("svc-orders");
        result.error_code = 58;
        let mut scram_response = AlterUserScramCredentialsResponse::default();
        scram_response.results = vec![result];
        let correlator = captured(&[
            (
                FROM_CLIENT,
                request_frame(ApiKey::Metadata, 12, 6, &MetadataRequest::default())?,
            ),
            (
                FROM_CLIENT,
                request_frame(
                    ApiKey::AlterUserScramCredentials,
                    0,
                    7,
                    &AlterUserScramCredentialsRequest::default(),
                )?,
            ),
            (
                FROM_BROKER,
                response_frame(ApiKey::AlterUserScramCredentials, 0, 7, &scram_response)?,
            ),
        ])?;

        let frames = inspected(&correlator);

        let [metadata, _scram_request, scram_answer] = frames.as_slice() else {
            unreachable!("three frames were captured");
        };
        assert!(!metadata.payload_hex.is_empty());
        assert_eq!(metadata.client_id.as_deref(), Some("adminclient-1"));
        assert!(metadata
            .decoded_json
            .as_ref()
            .is_some_and(serde_json::Value::is_object));
        assert!(!scram_answer.payload_hex.is_empty());
        assert_eq!(
            scram_answer
                .decoded_json
                .as_ref()
                .map(|body| &body["results"][0]["error_code"]),
            Some(&serde_json::json!(58))
        );
        Ok(())
    }

    /// Clients negotiate with `ApiVersions` before anything else and may
    /// be newer than this build; `proto_decode` has fallbacks for it, so
    /// a version ahead of ours is not a reason to hide the frame.
    #[test]
    fn api_versions_request_newer_than_this_build_keeps_its_content() -> TestResult {
        use kafka_protocol::messages::ApiVersionsRequest;

        let known = ApiKey::ApiVersions.valid_versions().max;
        let mut frame = request_frame(
            ApiKey::ApiVersions,
            known,
            1,
            &ApiVersionsRequest::default(),
        )?;
        frame[2..4].copy_from_slice(&(known + 3).to_be_bytes());
        let correlator = captured(&[(FROM_CLIENT, frame)])?;

        let frames = inspected(&correlator);

        assert!(frames.iter().all(|frame| !frame.payload_hex.is_empty()));
        Ok(())
    }
}
