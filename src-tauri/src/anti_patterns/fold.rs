#![allow(clippy::doc_markdown)]
//! `AntiPatternsFold` — the incremental detector. One per
//! `ProtoCorrelator`. `absorb` dispatches each typed `FrameSummary`
//! variant to the relevant detector method (in `detectors.rs`).

use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};

use crate::anti_patterns::state::{
    severity_rank, ConnectionCounters, DetectionKey, DetectionState, FetchPollState, FetchShape,
    GenerationWindow, HandshakeState, InFlightRequest, PartitionTraffic, PendingJoin,
    PendingOffsetReset, ProduceCodecStats, ProduceShape, RollingWindow, SaslState, TxnState,
    CONNECTION_IDLE_EXPIRY, GC_SWEEP_EVERY, MAX_DETECTIONS, MAX_DETECTION_CLIENT_IDS, RATE_WINDOW,
};
use crate::anti_patterns::{
    AntiPatternKind, AntiPatternsSnapshot, Detection, DetectorConfig, Severity,
};
use crate::correlator::ProtoFrame;
use crate::proto_summary::FrameSummary;
use crate::proxy_topic_ids::{TopicIdMap, MAX_TOPIC_ID_ENTRIES};

/// `Metadata` API key: its responses are where topic names come from.
const API_KEY_METADATA: i32 = 3;

/// Incremental detector fold. One per `ProtoCorrelator`.
#[derive(Debug, Default)]
pub struct AntiPatternsFold {
    /// User-tunable thresholds. Defaults reproduce the historical
    /// constants, so a default-built fold behaves as before.
    pub(super) config: DetectorConfig,
    /// One row per `(kind, scope)`, at most `MAX_DETECTIONS` of them.
    pub(super) detections: HashMap<DetectionKey, DetectionState>,
    /// Counts `upsert` calls; stamps each row so the one raised or
    /// refreshed longest ago can be found.
    pub(super) detection_seq: u64,
    /// Per-group commit timestamps in the rolling window.
    pub(super) commits_per_group: HashMap<String, RollingWindow>,
    /// Per-(connection, group) join timestamps. A member is its
    /// coordinator connection: one rebalance makes every member send a
    /// `JoinGroup`, so a per-group count would grow with the size of
    /// the group instead of the number of rebalances.
    pub(super) joins_per_member: HashMap<(i32, String), RollingWindow>,
    /// Per-group distinct generations, from successful `JoinGroup`
    /// answers. Counts rebalances whatever connection each member comes
    /// back on: a consumer that restarts in a loop never sends two
    /// `JoinGroup` on the same one.
    pub(super) generations_per_group: HashMap<String, GenerationWindow>,
    /// Connection → its `JoinGroup` waiting for an answer. The answer
    /// carries the generation but not the group.
    pub(super) join_requests: HashMap<i32, PendingJoin>,
    /// Per-connection `InitProducerId` + Produce counters
    /// (producer-per-record detector).
    pub(super) per_connection: HashMap<i32, ConnectionCounters>,
    /// Per-connection `ProduceRequest` shape (tiny-batches detector).
    pub(super) produce_shape: HashMap<i32, ProduceShape>,
    /// Per-`(local_port, api_key)` last-seen `max_version`.
    pub(super) api_versions: HashMap<(u16, i16), i16>,
    /// Per-connection SASL re-auth state.
    pub(super) sasl_state: HashMap<i32, SaslState>,
    /// Per-`local_port` failed SASL authentications. A failing client
    /// opens a new connection per attempt, so a per-connection count
    /// never grows past one.
    pub(super) sasl_failures: HashMap<u16, RollingWindow>,
    /// Per-connection Produce codec + idempotence stats.
    pub(super) produce_codec: HashMap<i32, ProduceCodecStats>,
    /// Per-`local_port` rolling-window of leak-handshake completions.
    pub(super) leak_handshakes: HashMap<u16, RollingWindow>,
    /// Per-connection partial handshake tracking.
    pub(super) in_flight_handshakes: HashMap<i32, HandshakeState>,
    /// Per-connection in-flight transactional state.
    pub(super) txn_state: HashMap<i32, TxnState>,
    /// Per-group OffsetCommit inter-arrival timestamps.
    pub(super) autocommit_intervals: HashMap<String, Vec<Instant>>,
    /// Per-connection fetch response shape + rate.
    pub(super) fetch_shape: HashMap<i32, FetchShape>,
    /// Per-connection `FetchRequest` cadence (slow-poll-stall detector).
    pub(super) fetch_poll: HashMap<i32, FetchPollState>,
    /// Per-connection fetch-session error window.
    pub(super) fetch_session_errors: HashMap<i32, RollingWindow>,
    /// Per-connection MetadataRequest timestamps.
    pub(super) metadata_requests: HashMap<i32, RollingWindow>,
    /// Ports where the broker advertised KIP-848 (api_key=68).
    pub(super) kip848_ports: HashSet<u16>,
    /// Ports where the broker advertised KIP-1071, the Streams group
    /// protocol (api_key=88).
    pub(super) kip1071_ports: HashSet<u16>,
    /// Per-(connection, key) `FindCoordinator` request timestamps
    /// (coordinator churn). Every member of a group looks its
    /// coordinator up once when it starts.
    pub(super) coordinator_requests: HashMap<(i32, String), RollingWindow>,
    /// Per-(connection, topic, partition) timestamps of
    /// `UNKNOWN_TOPIC_OR_PARTITION` fetch errors (UTOP poll loop).
    pub(super) utop_per_partition: HashMap<(i32, String, i32), RollingWindow>,
    /// Per-scope (principal stand-in: `conn=N`) ACL deny timestamps.
    pub(super) acl_deny_window: HashMap<i32, RollingWindow>,
    /// Per-(connection, group) `JoinGroup` events that preferred
    /// `cooperative-sticky`.
    pub(super) cooperative_sticky_joins: HashMap<(i32, String), RollingWindow>,
    /// Per-(connection, topic, partition) timestamps of
    /// `OFFSET_OUT_OF_RANGE` fetch errors. A consumer is its connection:
    /// whether its reset takes hold is judged on its own repeats. The
    /// row of the partition adds up every consumer's.
    pub(super) oor_per_partition: HashMap<(i32, String, i32), RollingWindow>,
    /// Per-connection last seen `OffsetCommitRequest.group_id`. Lets
    /// the commit-during-rebalance detector attribute its scope to a
    /// group (the response itself doesn't carry the id).
    pub(super) last_commit_group: HashMap<i32, String>,
    /// Generic request lifecycle, keyed exactly like Kafka correlation.
    pub(super) in_flight_requests: HashMap<(i32, i32), InFlightRequest>,
    pub(super) transactional_ports: HashSet<u16>,
    pub(super) read_uncommitted_ports: HashSet<u16>,
    pub(super) retry_windows: HashMap<(i32, i32), RollingWindow>,
    pub(super) partition_traffic: HashMap<String, PartitionTraffic>,
    /// Topic id → name, from Metadata v10+. Fetch and Produce v13+ and
    /// OffsetCommit v10+ name topics by id. Bounded like the correlator's
    /// table and, like it, kept across `clear`.
    pub(super) topic_names: HashMap<String, String>,
    /// Topic ids this fold has had to show as such: no Metadata summary
    /// named them. `learn_topic_names` asks the correlator's table for
    /// them. At most `MAX_TOPIC_ID_ENTRIES`.
    pub(super) unnamed_topics: HashSet<String>,
    /// There may be a name to learn: an id just joined `unnamed_topics`,
    /// or a Metadata response went by while some were waiting. Keeps
    /// `learn_topic_names` from touching the shared table on every frame.
    pub(super) ask_topic_names: bool,
    /// `(connection, topic, partition)` → an out-of-range fetch whose
    /// reset is not seen yet. The topic is part of the key: one consumer
    /// can be out of range on the same partition number of several.
    pub(super) pending_resets: HashMap<(i32, String, i32), PendingOffsetReset>,
    /// Connection → group of a v4+ JoinGroup sent without a member id. The
    /// member's next JoinGroup is the second half of the same join.
    pub(super) join_handshakes: HashMap<i32, String>,
    /// Per-connection peak of requests still in flight when a throttled
    /// response came back (the throttled-client-keeps-sending finding).
    pub(super) throttled_queue_peak: HashMap<i32, usize>,
    /// Per-connection `client.id`, read from request headers. Lets a
    /// detection fired on a response still name the client.
    pub(super) client_ids: HashMap<i32, String>,
    /// Per-connection last-touched timestamp. Drives GC of stale
    /// per-connection maps so memory doesn't grow unboundedly with
    /// short-lived TCP connections — the exact shape of the
    /// producer-instance leak this crate is meant to detect.
    pub(super) last_seen: HashMap<i32, Instant>,
    /// Frame counter for the GC sweep cadence.
    pub(super) frames_absorbed: u64,
}

impl AntiPatternsFold {
    /// Build a fold with explicit detector thresholds. Use
    /// `AntiPatternsFold::default()` for the historical defaults.
    #[must_use]
    pub fn new(config: DetectorConfig) -> Self {
        Self {
            config,
            ..Self::default()
        }
    }

    /// Absorb one frame. Mirrors `SessionFold::absorb`. Side-effect:
    /// may upsert one or more detections.
    pub fn absorb(&mut self, frame: &ProtoFrame, summary: Option<&FrameSummary>) {
        let now = Instant::now();
        if let Some(id) = &frame.client_id {
            if self.client_ids.get(&frame.connection_id) != Some(id) {
                self.client_ids.insert(frame.connection_id, id.clone());
            }
        }
        self.track_in_flight(frame, summary, now);
        // A Metadata response is when the shared table learns names,
        // whether or not the capture kept enough of it for a summary.
        if frame.api_key == API_KEY_METADATA
            && matches!(frame.direction, crate::proto_event::ProtoDirection::Recv)
            && !self.unnamed_topics.is_empty()
        {
            self.ask_topic_names = true;
        }
        let Some(s) = summary else { return };
        // Touch the per-connection last-seen so the GC knows this
        // connection is still active. Done before dispatch so even
        // frames that fall through the dispatch (variants we ignore)
        // keep the connection alive.
        self.last_seen.insert(frame.connection_id, now);
        self.frames_absorbed = self.frames_absorbed.wrapping_add(1);
        if self.frames_absorbed.is_multiple_of(GC_SWEEP_EVERY) {
            self.gc_idle_connections(now);
        }
        self.dispatch(frame, s, now);
    }

    /// Drop per-connection state for connections that haven't been
    /// touched in `CONNECTION_IDLE_EXPIRY`, and every rolling window
    /// left without a sample. Caps memory so the producer-instance-leak
    /// shape can't make Kapture itself leak.
    pub(super) fn gc_idle_connections(&mut self, now: Instant) {
        let mut stale: Vec<i32> = Vec::new();
        for (conn, last) in &self.last_seen {
            if now.duration_since(*last) > CONNECTION_IDLE_EXPIRY {
                stale.push(*conn);
            }
        }
        for conn in &stale {
            self.last_seen.remove(conn);
            self.per_connection.remove(conn);
            self.produce_codec.remove(conn);
            self.produce_shape.remove(conn);
            self.in_flight_handshakes.remove(conn);
            self.txn_state.remove(conn);
            self.sasl_state.remove(conn);
            self.fetch_shape.remove(conn);
            self.fetch_poll.remove(conn);
            self.fetch_session_errors.remove(conn);
            self.metadata_requests.remove(conn);
            self.acl_deny_window.remove(conn);
            self.throttled_queue_peak.remove(conn);
            self.last_commit_group.remove(conn);
            self.client_ids.remove(conn);
            self.join_handshakes.remove(conn);
            self.join_requests.remove(conn);
            self.pending_resets.retain(|(c, _, _), _| c != conn);
            self.in_flight_requests.retain(|(c, _), _| c != conn);
            self.retry_windows.retain(|(c, _), _| c != conn);
        }
        // utop_per_partition is keyed on (conn, topic, partition), the
        // member windows on (conn, group or key) — drop any entry whose
        // conn just expired.
        if !stale.is_empty() {
            let drop_set: std::collections::HashSet<i32> = stale.into_iter().collect();
            self.utop_per_partition
                .retain(|(c, _, _), _| !drop_set.contains(c));
            self.oor_per_partition
                .retain(|(c, _, _), _| !drop_set.contains(c));
            self.joins_per_member
                .retain(|(c, _), _| !drop_set.contains(c));
            self.cooperative_sticky_joins
                .retain(|(c, _), _| !drop_set.contains(c));
            self.coordinator_requests
                .retain(|(c, _), _| !drop_set.contains(c));
        }
        // Windows keyed by group, partition or listener have no
        // connection to expire with, and a live connection keeps its own
        // forever: drop every window whose samples all left the rolling
        // window.
        Self::drop_empty_windows(&mut self.commits_per_group, now);
        Self::drop_empty_windows(&mut self.joins_per_member, now);
        Self::drop_empty_windows(&mut self.cooperative_sticky_joins, now);
        Self::drop_empty_windows(&mut self.coordinator_requests, now);
        Self::drop_empty_windows(&mut self.oor_per_partition, now);
        Self::drop_empty_windows(&mut self.utop_per_partition, now);
        Self::drop_empty_windows(&mut self.sasl_failures, now);
        Self::drop_empty_windows(&mut self.leak_handshakes, now);
        Self::drop_empty_windows(&mut self.fetch_session_errors, now);
        Self::drop_empty_windows(&mut self.metadata_requests, now);
        Self::drop_empty_windows(&mut self.acl_deny_window, now);
        Self::drop_empty_windows(&mut self.retry_windows, now);
        self.generations_per_group.retain(|_, window| {
            window.trim(now);
            !window.is_empty()
        });
        // The cadence detector compares consecutive commits of a group.
        // Once the last one is two intervals back, the next cannot
        // continue the cadence: the samples have nothing left to match.
        let horizon = RATE_WINDOW.max(
            Duration::try_from_secs_f64(self.config.autocommit_interval_ms / 500.0)
                .unwrap_or(RATE_WINDOW),
        );
        self.autocommit_intervals.retain(|_, commits| {
            commits
                .last()
                .is_some_and(|last| now.duration_since(*last) <= horizon)
        });
    }

    /// An empty window and a missing one behave the same: every detector
    /// reads its window through `entry().or_default()`.
    fn drop_empty_windows<K>(windows: &mut HashMap<K, RollingWindow>, now: Instant) {
        windows.retain(|_, window| {
            window.trim(now);
            !window.is_empty()
        });
    }

    fn dispatch(&mut self, frame: &ProtoFrame, s: &FrameSummary, now: Instant) {
        // Throttle pressure detector runs on every response that carries
        // the field — kept out of the per-variant match for brevity.
        self.check_throttle(frame, s);
        self.check_retry_storm(frame, s, now);
        // Each `dispatch_*` only matches the variants in its category
        // and returns silently otherwise. Splitting this way keeps
        // each function under the clippy::too_many_lines threshold and
        // makes the per-category surface obvious.
        self.dispatch_producer(frame, s, now);
        self.dispatch_consumer(frame, s, now);
        self.dispatch_cluster(frame, s, now);
        self.dispatch_sasl(frame, s);
    }

    fn dispatch_producer(&mut self, frame: &ProtoFrame, s: &FrameSummary, now: Instant) {
        match s {
            FrameSummary::InitProducerIdRequest {
                transactional_id, ..
            } => {
                self.on_init_producer_id(frame, transactional_id.as_deref());
                if transactional_id.is_some() {
                    self.mark_transactional_traffic(frame);
                }
            }
            FrameSummary::InitProducerIdResponse { error_code } => {
                self.on_init_producer_id_response(frame, *error_code, now);
            }
            FrameSummary::AddPartitionsToTxnRequest { transactional_id } => {
                self.on_add_partitions_to_txn(frame, transactional_id);
                self.mark_transactional_traffic(frame);
            }
            FrameSummary::EndTxnRequest {
                transactional_id,
                committed,
            } => {
                self.on_end_txn(frame, transactional_id, *committed);
            }
            FrameSummary::ProduceRequest {
                record_count,
                topics,
                partition_bytes,
                acks,
                first_batch_compression,
                first_batch_producer_id,
                transactional,
                ..
            } => {
                self.on_produce_request(
                    frame,
                    *record_count,
                    topics,
                    *acks,
                    *first_batch_compression,
                    *first_batch_producer_id,
                    *transactional,
                    now,
                );
                self.check_partition_skew(frame, partition_bytes);
                if *transactional {
                    self.mark_transactional_traffic(frame);
                }
            }
            // A Produce cut by the capture cap: only its head was read.
            FrameSummary::TruncatedProduceRequest {
                transactional,
                acks,
            } => {
                self.on_truncated_produce_request(frame, *acks, *transactional);
                if *transactional {
                    self.mark_transactional_traffic(frame);
                }
            }
            FrameSummary::ProduceResponse { errors, .. } => {
                self.on_produce_response(frame, errors);
            }
            _ => {}
        }
    }

    fn dispatch_consumer(&mut self, frame: &ProtoFrame, s: &FrameSummary, now: Instant) {
        match s {
            FrameSummary::OffsetCommitRequest { group_id, .. } => {
                self.on_offset_commit(frame, group_id, now);
            }
            FrameSummary::JoinGroupRequest {
                group_id,
                member_id,
                protocol_type,
                protocols,
            } => {
                self.on_join_group_request(
                    frame,
                    group_id,
                    member_id,
                    protocol_type,
                    protocols,
                    now,
                );
            }
            FrameSummary::LeaveGroupRequest { group_id, reasons } => {
                self.on_leave_group_request(frame, group_id, reasons);
            }
            FrameSummary::ListOffsetsRequest { partitions } => {
                self.on_list_offsets_request(frame, partitions);
            }
            FrameSummary::ListOffsetsResponse { partitions } => {
                self.on_list_offsets_response(frame, partitions);
            }
            FrameSummary::SyncGroupRequest {
                group_id,
                protocol_type: Some(protocol_type),
                protocol_name: Some(protocol_name),
                ..
            } => {
                self.check_classic_group_protocol(
                    frame,
                    group_id,
                    protocol_type,
                    protocol_name,
                    true,
                );
            }
            FrameSummary::OffsetCommitResponse { errors, .. } => {
                self.on_offset_commit_response(frame, errors, now);
            }
            FrameSummary::FindCoordinatorRequest { keys } => {
                self.on_find_coordinator_request(frame, keys, now);
            }
            FrameSummary::FindCoordinatorResponse { error_code, .. } => {
                self.on_auth_error_response(frame, "FindCoordinator", *error_code, now);
            }
            FrameSummary::JoinGroupResponse {
                error_code,
                generation_id,
                ..
            } => {
                self.on_join_group_response(frame, *error_code, *generation_id, now);
            }
            FrameSummary::SyncGroupResponse { error_code, .. } => {
                self.on_auth_error_response(frame, "SyncGroup", *error_code, now);
            }
            FrameSummary::HeartbeatResponse { error_code, .. } => {
                self.on_auth_error_response(frame, "Heartbeat", *error_code, now);
            }
            FrameSummary::LeaveGroupResponse { error_code, .. } => {
                self.on_auth_error_response(frame, "LeaveGroup", *error_code, now);
            }
            FrameSummary::FetchRequest {
                isolation_level,
                min_bytes,
                max_wait_ms,
                ..
            } => {
                self.on_fetch_request(frame, *min_bytes, *max_wait_ms, now);
                if *isolation_level == 0 {
                    self.mark_read_uncommitted(frame);
                }
            }
            FrameSummary::FetchResponse {
                error_code,
                response_size,
                errors,
                ..
            } => {
                self.on_fetch_response(frame, *error_code, *response_size, errors, now);
            }
            _ => {}
        }
    }

    fn dispatch_cluster(&mut self, frame: &ProtoFrame, s: &FrameSummary, now: Instant) {
        match s {
            FrameSummary::ApiVersionsResponse { max_versions, .. } => {
                self.on_api_versions_response(frame, max_versions);
            }
            FrameSummary::MetadataRequest { .. } => {
                self.on_metadata_request(frame, now);
            }
            FrameSummary::MetadataResponse { topic_ids, .. } => {
                self.name_topics(topic_ids);
                self.on_metadata_response(frame);
            }
            _ => {}
        }
    }

    /// Note an id the fold cannot name, for `learn_topic_names` to ask
    /// about. Topic names are tried too, since both arrive as a key.
    pub(super) fn wait_for_topic_name(&mut self, topic: &str) {
        if is_topic_id(topic)
            && !self.unnamed_topics.contains(topic)
            && self.unnamed_topics.len() < MAX_TOPIC_ID_ENTRIES
        {
            self.unnamed_topics.insert(topic.to_owned());
            self.ask_topic_names = true;
        }
    }

    /// Name the ids this fold is showing as such from the table the
    /// correlator shares with the proxy. The fold learns names from
    /// Metadata summaries, which stop at the capture cap; the proxy reads
    /// whole responses into that table. What was raised under an id
    /// moves to its name, as with a Metadata summary.
    ///
    /// Meant to be called after every frame: it returns at once unless
    /// there may be something to learn. Each lookup takes the table's
    /// read lock for itself; the renaming holds no lock on the table.
    pub fn learn_topic_names(&mut self, table: &TopicIdMap) {
        if !std::mem::take(&mut self.ask_topic_names) {
            return;
        }
        let named: Vec<(String, String)> = self
            .unnamed_topics
            .iter()
            .filter_map(|id| {
                let name = table.lookup(uuid::Uuid::try_parse(id).ok()?)?;
                Some((id.clone(), name))
            })
            .collect();
        if !named.is_empty() {
            self.name_topics(&named);
        }
    }

    /// Learn `topic id → name` from a Metadata response. What was raised
    /// under an id while it had no name (tap attached mid-life, capture
    /// cleared) moves to the name: rows, traffic and windows, so the same
    /// topic is never both an id row and a named row.
    fn name_topics(&mut self, topic_ids: &[(String, String)]) {
        let mut named: HashMap<String, String> = HashMap::new();
        for (id, name) in topic_ids {
            // Bounded like the correlator's table: past the cap a new id
            // is not learned, a known one can still change name.
            if self.topic_names.len() >= MAX_TOPIC_ID_ENTRIES && !self.topic_names.contains_key(id)
            {
                continue;
            }
            self.unnamed_topics.remove(id);
            if self.topic_names.insert(id.clone(), name.clone()).as_ref() != Some(name) {
                named.insert(id.clone(), name.clone());
            }
        }
        if named.is_empty() {
            return;
        }
        // Rows: the id is in the scope, the title and sometimes the detail.
        let under_id: Vec<DetectionKey> = self
            .detections
            .keys()
            .filter(|key| topic_id_in(&key.scope, &named).is_some())
            .cloned()
            .collect();
        for key in under_id {
            let Some((id, name)) = topic_id_in(&key.scope, &named) else {
                continue;
            };
            let Some(mut row) = self.detections.remove(&key) else {
                continue;
            };
            row.title = row.title.replace(id, name);
            row.detail = row.detail.replace(id, name);
            let named_key = DetectionKey {
                kind: key.kind,
                scope: key.scope.replace(id, name),
            };
            match self.detections.get_mut(&named_key) {
                Some(existing) => existing.merge(row),
                None => {
                    self.detections.insert(named_key, row);
                }
            }
        }
        let pending: Vec<(i32, String, i32)> = self
            .pending_resets
            .keys()
            .filter(|(_, topic, _)| named.contains_key(topic))
            .cloned()
            .collect();
        for key in pending {
            if let (Some(mut reset), Some(name)) =
                (self.pending_resets.remove(&key), named.get(&key.1))
            {
                reset.scope = reset.scope.replace(&key.1, name);
                self.pending_resets
                    .insert((key.0, name.clone(), key.2), reset);
            }
        }
        // State keyed by the topic label.
        for (id, name) in &named {
            if let Some(traffic) = self.partition_traffic.remove(id) {
                self.partition_traffic
                    .entry(name.clone())
                    .or_default()
                    .absorb(traffic);
            }
        }
        rename_topic_windows(&mut self.oor_per_partition, &named);
        rename_topic_windows(&mut self.utop_per_partition, &named);
    }

    fn dispatch_sasl(&mut self, frame: &ProtoFrame, s: &FrameSummary) {
        if let FrameSummary::SaslAuthenticateResponse {
            error_code,
            error_message,
            session_lifetime_ms,
        } = s
        {
            self.on_sasl_authenticate_response(
                frame,
                *error_code,
                error_message.as_deref(),
                *session_lifetime_ms,
            );
        }
    }

    pub(super) fn upsert(
        &mut self,
        kind: AntiPatternKind,
        scope: String,
        severity: Severity,
        title: String,
        detail: String,
        frame: &ProtoFrame,
    ) {
        let key = DetectionKey { kind, scope };
        self.detection_seq = self.detection_seq.wrapping_add(1);
        let touched = self.detection_seq;
        if !self.detections.contains_key(&key) && self.detections.len() >= MAX_DETECTIONS {
            self.evict_oldest_detection();
        }
        let client_id = self.client_ids.get(&frame.connection_id);
        match self.detections.get_mut(&key) {
            Some(state) => {
                state.severity = severity;
                state.title = title;
                state.detail = detail;
                state.last_seen.clone_from(&frame.timestamp);
                state.occurrences = state.occurrences.saturating_add(1);
                state.frame_id = Some(frame.id.clone());
                state.touched = touched;
                if let Some(id) = client_id {
                    if state.client_ids.len() < MAX_DETECTION_CLIENT_IDS
                        && !state.client_ids.contains(id)
                    {
                        state.client_ids.push(id.clone());
                    }
                }
            }
            None => {
                self.detections.insert(
                    key,
                    DetectionState {
                        severity,
                        title,
                        detail,
                        first_seen: frame.timestamp.clone(),
                        last_seen: frame.timestamp.clone(),
                        occurrences: 1,
                        frame_id: Some(frame.id.clone()),
                        client_ids: client_id.cloned().into_iter().collect(),
                        touched,
                    },
                );
            }
        }
    }

    /// Make room for a new row: drop the one raised or refreshed longest
    /// ago. A scan of the whole map, paid only by a new `(kind, scope)`
    /// once the map is full.
    fn evict_oldest_detection(&mut self) {
        let oldest = self
            .detections
            .iter()
            .min_by_key(|(_, state)| state.touched)
            .map(|(key, _)| key.clone());
        if let Some(key) = oldest {
            self.detections.remove(&key);
        }
    }

    fn track_in_flight(
        &mut self,
        frame: &ProtoFrame,
        summary: Option<&FrameSummary>,
        now: Instant,
    ) {
        let key = (frame.connection_id, frame.corr_id);
        match frame.direction {
            crate::proto_event::ProtoDirection::Recv => {
                self.in_flight_requests.remove(&key);
            }
            crate::proto_event::ProtoDirection::Send => {
                self.in_flight_requests.insert(
                    key,
                    InFlightRequest {
                        started: now,
                        api_key: frame.api_key,
                        api_name: frame.api_name.clone(),
                        frame_id: frame.id.clone(),
                        timestamp: frame.timestamp.clone(),
                    },
                );
                // acks=0 gets no response, whether the capture kept the
                // whole request or only its head.
                if matches!(
                    summary,
                    Some(
                        FrameSummary::ProduceRequest { acks: 0, .. }
                            | FrameSummary::TruncatedProduceRequest { acks: 0, .. }
                    )
                ) {
                    self.in_flight_requests.remove(&key);
                    return;
                }
                let total = self
                    .in_flight_requests
                    .keys()
                    .filter(|(connection, _)| *connection == frame.connection_id)
                    .count();
                if total >= self.config.in_flight_saturation_threshold {
                    self.upsert(
                        AntiPatternKind::InFlightSaturation,
                        format!("conn={}", frame.connection_id),
                        Severity::Warn,
                        format!("{total} requests in flight (conn {})", frame.connection_id),
                        "Responses are not keeping up with requests; latency dashboards omit requests that never complete.".into(),
                        frame,
                    );
                }
                if matches!(
                    summary,
                    Some(FrameSummary::ProduceRequest {
                        first_batch_producer_id: Some(id),
                        ..
                    }) if *id >= 0
                ) {
                    let produce = self
                        .in_flight_requests
                        .iter()
                        .filter(|((connection, _), request)| {
                            *connection == frame.connection_id && request.api_key == 0
                        })
                        .count();
                    if produce > self.config.idempotent_produce_in_flight_threshold {
                        self.upsert(
                            AntiPatternKind::ExcessiveIdempotentInFlight,
                            format!("conn={}", frame.connection_id),
                            Severity::Warn,
                            format!("{produce} idempotent Produce requests in flight"),
                            "More than the configured safe in-flight window can amplify retry/reordering pressure.".into(),
                            frame,
                        );
                    }
                }
            }
        }
    }

    /// Cheap snapshot for the Tauri command — clones state into the
    /// public `Detection` shape, sorted by severity then most-recent.
    #[must_use]
    pub fn snapshot(&self) -> AntiPatternsSnapshot {
        let mut detections: Vec<Detection> = self
            .detections
            .iter()
            .map(|(k, v)| Detection {
                kind: k.kind,
                severity: v.severity,
                title: v.title.clone(),
                detail: v.detail.clone(),
                scope: k.scope.clone(),
                first_seen: v.first_seen.clone(),
                last_seen: v.last_seen.clone(),
                occurrences: v.occurrences,
                frame_id: v.frame_id.clone(),
                client_ids: v.client_ids.clone(),
            })
            .collect();
        // Rows computed here share the budget of the stored ones. The
        // stored rows come first: they are the capture's history and
        // cannot be recomputed, hung rows are redone at every snapshot.
        // What room is left goes to the connections that have waited
        // longest, and one hung row is kept even when there is none: the
        // last stored row in display order makes way for it.
        let room = MAX_DETECTIONS.saturating_sub(detections.len()).max(1);
        let hung = self.hung_rows(room);
        if detections.len() + hung.len() > MAX_DETECTIONS {
            sort_for_display(&mut detections);
            detections.truncate(MAX_DETECTIONS.saturating_sub(hung.len()));
        }
        detections.extend(hung);
        sort_for_display(&mut detections);
        AntiPatternsSnapshot { detections }
    }

    /// One row per connection with a request past the hung timeout, at
    /// most `room` of them: the connections that have waited longest.
    fn hung_rows(&self, room: usize) -> Vec<Detection> {
        let now = Instant::now();
        let timeout = Duration::from_millis(self.config.hung_request_timeout_ms);
        let mut hung_by_connection: HashMap<i32, Vec<&InFlightRequest>> = HashMap::new();
        // Newest request still in flight per connection. A frame without
        // a summary does not touch `last_seen`, so this is the fallback
        // sign of life.
        let mut newest_request: HashMap<i32, Instant> = HashMap::new();
        for ((connection, _), request) in &self.in_flight_requests {
            let newest = newest_request.entry(*connection).or_insert(request.started);
            *newest = (*newest).max(request.started);
            if now.duration_since(request.started) >= timeout {
                hung_by_connection
                    .entry(*connection)
                    .or_default()
                    .push(request);
            }
        }
        // A connection idle past the expiry is one the next GC sweep
        // drops; the sweep runs on frame count, so on a quiet capture its
        // requests would otherwise stay "hung" with an age that only grows.
        hung_by_connection.retain(|connection, _| {
            let last_active = self
                .last_seen
                .get(connection)
                .into_iter()
                .chain(newest_request.get(connection))
                .max();
            last_active.is_none_or(|seen| now.duration_since(*seen) <= CONNECTION_IDLE_EXPIRY)
        });
        // Longest wait first; the connection id settles ties.
        let mut waiting: Vec<(&InFlightRequest, i32, usize)> = hung_by_connection
            .iter()
            .filter_map(|(connection, requests)| {
                let oldest = requests.iter().min_by_key(|request| request.started)?;
                Some((*oldest, *connection, requests.len()))
            })
            .collect();
        waiting.sort_by_key(|(oldest, connection, _)| (oldest.started, *connection));
        let last_seen = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
        waiting
            .into_iter()
            .take(room)
            .map(|(oldest, connection, requests)| {
                let age_ms = now.duration_since(oldest.started).as_millis();
                Detection {
                    kind: AntiPatternKind::HungRequests,
                    severity: Severity::Warn,
                    title: format!("{requests} hung request(s) (conn {connection})"),
                    detail: format!(
                        "Oldest {} has waited {age_ms} ms without a response; completed-only RTT percentiles would hide it.",
                        oldest.api_name
                    ),
                    scope: format!("conn={connection}"),
                    first_seen: oldest.timestamp.clone(),
                    last_seen: last_seen.clone(),
                    occurrences: u32::try_from(requests).unwrap_or(u32::MAX),
                    frame_id: Some(oldest.frame_id.clone()),
                    client_ids: self.client_ids.get(&connection).cloned().into_iter().collect(),
                }
            })
            .collect()
    }

    pub fn clear(&mut self) {
        self.detections.clear();
        self.detection_seq = 0;
        self.commits_per_group.clear();
        self.joins_per_member.clear();
        self.generations_per_group.clear();
        self.join_requests.clear();
        self.per_connection.clear();
        self.produce_shape.clear();
        self.api_versions.clear();
        self.sasl_state.clear();
        self.sasl_failures.clear();
        self.produce_codec.clear();
        self.leak_handshakes.clear();
        self.in_flight_handshakes.clear();
        self.txn_state.clear();
        self.autocommit_intervals.clear();
        self.fetch_shape.clear();
        self.fetch_poll.clear();
        self.fetch_session_errors.clear();
        self.metadata_requests.clear();
        self.kip848_ports.clear();
        self.kip1071_ports.clear();
        self.coordinator_requests.clear();
        self.utop_per_partition.clear();
        self.acl_deny_window.clear();
        self.throttled_queue_peak.clear();
        self.cooperative_sticky_joins.clear();
        self.oor_per_partition.clear();
        self.last_commit_group.clear();
        self.in_flight_requests.clear();
        self.transactional_ports.clear();
        self.read_uncommitted_ports.clear();
        self.retry_windows.clear();
        self.partition_traffic.clear();
        self.client_ids.clear();
        self.unnamed_topics.clear();
        self.ask_topic_names = false;
        // `topic_names` stays: it is knowledge of the cluster, not capture
        // history. Clients keep sending the ids they resolved before the
        // clear; the correlator keeps its own table for the same reason.
        self.pending_resets.clear();
        self.join_handshakes.clear();
        self.last_seen.clear();
        self.frames_absorbed = 0;
    }
}

/// Whether a topic key is an id rather than a name: the summaries write
/// an id as `Uuid::to_string` does, 36 characters with hyphens. The
/// length is checked first: it is the cheap test on every topic name,
/// and `try_parse` alone would take a 32-hex topic name for an id.
pub(super) const fn is_topic_id(topic: &str) -> bool {
    topic.len() == 36 && uuid::Uuid::try_parse(topic).is_ok()
}

/// Display order of the Expert tab: Warn before Note, then the most
/// recently seen first.
fn sort_for_display(detections: &mut [Detection]) {
    detections.sort_by(|a, b| {
        let sev = severity_rank(a.severity).cmp(&severity_rank(b.severity));
        if sev != std::cmp::Ordering::Equal {
            return sev;
        }
        b.last_seen.cmp(&a.last_seen)
    });
}

/// The topic id a detection scope was built on, if `named` has it:
/// scopes read `topic`, `topic:partition` or `group=g|topic:partition`.
fn topic_id_in<'a>(
    scope: &str,
    named: &'a HashMap<String, String>,
) -> Option<(&'a String, &'a String)> {
    scope
        .split(['|', ':', '='])
        .find_map(|part| named.get_key_value(part))
}

/// Move the `(connection, topic, partition)` windows counted under a
/// topic id to the name `named` gives it.
fn rename_topic_windows(
    windows: &mut HashMap<(i32, String, i32), RollingWindow>,
    named: &HashMap<String, String>,
) {
    let under_id: Vec<(i32, String, i32)> = windows
        .keys()
        .filter(|(_, topic, _)| named.contains_key(topic))
        .cloned()
        .collect();
    for key in under_id {
        if let (Some(window), Some(name)) = (windows.remove(&key), named.get(&key.1)) {
            windows
                .entry((key.0, name.clone(), key.2))
                .or_default()
                .absorb(window);
        }
    }
}
