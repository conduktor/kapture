#![allow(clippy::doc_markdown)]
//! Per-pattern detector methods. Each `on_*` is invoked from the
//! `dispatch` table in `fold.rs`; each `check_*` is shared logic.
//!
//! All methods are `impl AntiPatternsFold`; they update `self.*` state
//! and call `self.upsert(...)` when the pattern fires. Methods are
//! deliberately *short* — heuristics, not algorithms — and grouped by
//! category (producer, consumer, cluster).

use std::time::{Duration, Instant};

use crate::anti_patterns::fold::{is_topic_id, AntiPatternsFold};
use crate::anti_patterns::kafka_errors as kerr;
// Threshold constants now live in `DetectorConfig` (read via
// `self.config.*`); only the structural window/cap constants are used
// directly here.
use crate::anti_patterns::state::{PendingJoin, PendingOffsetReset};
use crate::anti_patterns::state::{RATE_QUEUE_CAP, RATE_WINDOW};
use crate::anti_patterns::{AntiPatternKind, Severity};
use crate::correlator::ProtoFrame;
use crate::proto_summary::{
    FrameSummary, ListOffsetsAnswer, ListOffsetsQuery, PartitionBytes, ProducePartitionError,
    TopicPartitionError,
};

/// `ConsumerGroupHeartbeat` API key — used to gate KIP-848 detection.
const API_KEY_CONSUMER_GROUP_HEARTBEAT: i16 = 68;
/// `StreamsGroupHeartbeat` API key — gates the Kafka Streams variant
/// (KIP-1071).
const API_KEY_STREAMS_GROUP_HEARTBEAT: i16 = 88;
/// First `Produce` version a transactional producer may only use under
/// transaction v2 (KIP-890): the broker then adds the partition to the
/// transaction and no `AddPartitionsToTxn` precedes the Produce.
const PRODUCE_VERSION_TRANSACTION_V2: i32 = 12;

impl AntiPatternsFold {
    pub(super) fn mark_transactional_traffic(&mut self, frame: &ProtoFrame) {
        self.transactional_ports.insert(frame.local_port);
        if self.read_uncommitted_ports.contains(&frame.local_port) {
            self.upsert(
                AntiPatternKind::ReadUncommittedTransactional,
                format!("port={}", frame.local_port),
                Severity::Warn,
                "read_uncommitted consumer with transactional traffic".into(),
                "Transactional records and a read_uncommitted Fetch were observed on the same broker listener; aborted records may be exposed.".into(),
                frame,
            );
        }
    }

    pub(super) fn mark_read_uncommitted(&mut self, frame: &ProtoFrame) {
        self.read_uncommitted_ports.insert(frame.local_port);
        if self.transactional_ports.contains(&frame.local_port) {
            self.upsert(
                AntiPatternKind::ReadUncommittedTransactional,
                format!("port={}", frame.local_port),
                Severity::Warn,
                "read_uncommitted consumer with transactional traffic".into(),
                "FetchRequest isolation_level=0 while transactional traffic is active; aborted records may be exposed.".into(),
                frame,
            );
        }
    }

    pub(super) fn check_partition_skew(
        &mut self,
        frame: &ProtoFrame,
        partitions: &[PartitionBytes],
    ) {
        const MAX_TRACKED_TOPICS: usize = 10_000;
        for partition in partitions {
            let topic = self.topic_label(&partition.topic);
            if !self.partition_traffic.contains_key(&topic)
                && self.partition_traffic.len() >= MAX_TRACKED_TOPICS
            {
                continue;
            }
            let (samples, total, count, hottest_partition, hottest_bytes) = {
                let traffic = self.partition_traffic.entry(topic.clone()).or_default();
                traffic.samples = traffic.samples.saturating_add(1);
                traffic.total_bytes = traffic.total_bytes.saturating_add(partition.bytes);
                let entry = traffic
                    .bytes_by_partition
                    .entry(partition.partition)
                    .or_insert(0);
                *entry = entry.saturating_add(partition.bytes);
                let hottest = traffic
                    .bytes_by_partition
                    .iter()
                    .max_by_key(|(_, bytes)| *bytes)
                    .map_or(
                        (partition.partition, partition.bytes),
                        |(partition, bytes)| (*partition, *bytes),
                    );
                (
                    traffic.samples,
                    traffic.total_bytes,
                    traffic.bytes_by_partition.len(),
                    hottest.0,
                    hottest.1,
                )
            };
            if samples < self.config.partition_skew_min_samples
                || total < self.config.partition_skew_min_bytes
                || count < 2
            {
                continue;
            }
            #[allow(clippy::cast_precision_loss)]
            let share = hottest_bytes as f64 / total as f64;
            if share >= self.config.partition_skew_ratio {
                self.upsert(
                    AntiPatternKind::PartitionSkew,
                    topic.clone(),
                    Severity::Warn,
                    format!("Partition skew on {topic}"),
                    format!(
                        "Partition {hottest_partition} carries {:.1}% of {} observed Produce bytes across {count} partitions.",
                        share * 100.0,
                        total
                    ),
                    frame,
                );
            }
        }
    }

    pub(super) fn check_retry_storm(
        &mut self,
        frame: &ProtoFrame,
        summary: &FrameSummary,
        now: Instant,
    ) {
        let mut retriable = 0usize;
        let mut count_code = |code: i16| {
            if kerr::is_retriable(code) {
                retriable = retriable.saturating_add(1);
            }
        };
        match summary {
            FrameSummary::ProduceResponse { errors, .. } => {
                for error in errors {
                    count_code(error.error_code);
                }
            }
            FrameSummary::FetchResponse {
                error_code, errors, ..
            } => {
                count_code(*error_code);
                for error in errors {
                    count_code(error.error_code);
                }
            }
            FrameSummary::OffsetCommitResponse { errors, .. } => {
                for error in errors {
                    count_code(error.error_code);
                }
            }
            FrameSummary::FindCoordinatorResponse { error_code, .. }
            | FrameSummary::JoinGroupResponse { error_code, .. }
            | FrameSummary::SyncGroupResponse { error_code, .. }
            | FrameSummary::HeartbeatResponse { error_code, .. }
            | FrameSummary::LeaveGroupResponse { error_code, .. } => count_code(*error_code),
            _ => {}
        }
        if retriable == 0 {
            return;
        }
        let count = {
            let window = self
                .retry_windows
                .entry((frame.connection_id, frame.api_key))
                .or_default();
            let mut count = window.len();
            for _ in 0..retriable {
                count = window.push_and_count(now);
            }
            count
        };
        if count >= self.config.retry_storm_threshold {
            self.upsert(
                AntiPatternKind::RetryStorm,
                format!("conn={}:api={}", frame.connection_id, frame.api_key),
                Severity::Warn,
                format!("Retriable-error storm on {}", frame.api_name),
                format!("{count} retriable errors in the rolling 60s window; retries may be amplifying broker pressure."),
                frame,
            );
        }
    }

    // ---------- Producer-side detectors ----------

    pub(super) fn on_init_producer_id(
        &mut self,
        frame: &ProtoFrame,
        transactional_id: Option<&str>,
    ) {
        // Counters for the producer-per-record ratio. A retry of a failed
        // InitProducerId (same transactional_id, or both idempotent) is
        // the same producer.
        {
            let c = self.per_connection.entry(frame.connection_id).or_default();
            let retry =
                c.last_init_failed && c.last_init_transactional_id.as_deref() == transactional_id;
            c.last_init_failed = false;
            c.last_init_transactional_id = transactional_id.map(str::to_owned);
            if !retry {
                c.init_producer_id = c.init_producer_id.saturating_add(1);
            }
        }
        self.check_producer_per_record(frame);
        // Handshake fingerprint for the producer-instance leak.
        self.mark_handshake_init_producer_id(frame);
        // Txn lifecycle: a non-empty transactional_id opens a txn.
        if let Some(tid) = transactional_id {
            let st = self.txn_state.entry(frame.connection_id).or_default();
            st.transactional_id = Some(tid.to_owned());
            st.produced_in_txn = false;
            st.add_partitions = false;
            st.ended = false;
        }
    }

    pub(super) fn on_add_partitions_to_txn(&mut self, frame: &ProtoFrame, _txn_id: &str) {
        let st = self.txn_state.entry(frame.connection_id).or_default();
        st.add_partitions = true;
    }

    pub(super) fn on_end_txn(&mut self, frame: &ProtoFrame, _txn_id: &str, _committed: bool) {
        let st = self.txn_state.entry(frame.connection_id).or_default();
        st.ended = true;
        // EndTxn closes the txn — reset the produced-in-txn flag so a
        // subsequent Produce on the same connection doesn't fire stale
        // zombie detections.
        st.produced_in_txn = false;
        st.transactional_id = None;
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn on_produce_request(
        &mut self,
        frame: &ProtoFrame,
        record_count: u32,
        topics: &[String],
        acks: i16,
        first_batch_compression: Option<u8>,
        first_batch_producer_id: Option<i64>,
        transactional: bool,
        now: Instant,
    ) {
        self.count_produce(frame);

        // Tiny-batch shape tracking.
        self.update_produce_shape(frame, record_count, topics, now);

        // Codec + idempotence stats.
        self.update_produce_codec(frame, first_batch_compression, first_batch_producer_id, now);

        // acks=0 — silent durability loss.
        if acks == 0 {
            self.flag_acks0(frame);
        }

        self.track_transactional_produce(frame, transactional);
    }

    /// A Produce the capture cut short. Its head states three facts: a
    /// Produce was sent, with which `acks`, transactional or not. They go
    /// wherever they are enough. Record count, sizes, codec and producer
    /// id were not read: the batch-shape, codec, idempotence and skew
    /// detectors hear nothing, an absence is not a zero.
    pub(super) fn on_truncated_produce_request(
        &mut self,
        frame: &ProtoFrame,
        acks: i16,
        transactional: bool,
    ) {
        self.count_produce(frame);
        if acks == 0 {
            self.flag_acks0(frame);
        }
        self.track_transactional_produce(frame, transactional);
    }

    /// One more Produce on the connection, for the producer-per-record
    /// ratio.
    fn count_produce(&mut self, frame: &ProtoFrame) {
        {
            let c = self.per_connection.entry(frame.connection_id).or_default();
            c.produce_requests = c.produce_requests.saturating_add(1);
        }
        self.check_producer_per_record(frame);
    }

    /// Txn tracking: this Produce arrived on a connection with an
    /// in-flight transactional id but no preceding AddPartitionsToTxn.
    fn track_transactional_produce(&mut self, frame: &ProtoFrame, transactional: bool) {
        if transactional || self.in_open_txn(frame.connection_id) {
            let conn = frame.connection_id;
            let (open_txn, no_add_partitions, txn_id) = {
                let st = self.txn_state.entry(conn).or_default();
                st.produced_in_txn = true;
                if transactional && frame.api_version >= PRODUCE_VERSION_TRANSACTION_V2 {
                    st.add_partitions = true;
                }
                (
                    st.transactional_id.is_some(),
                    !st.add_partitions,
                    st.transactional_id.clone(),
                )
            };
            if open_txn && no_add_partitions {
                self.upsert(
                    AntiPatternKind::TransactionalZombie,
                    format!("conn={conn}"),
                    Severity::Warn,
                    format!(
                        "Produce without AddPartitionsToTxn (conn {conn}, txn '{}')",
                        txn_id.as_deref().unwrap_or("?"),
                    ),
                    "ProduceRequest with transactional_id but no preceding AddPartitionsToTxn — orphans the txn in ProducerStateManager and blocks LastStableOffset.".into(),
                    frame,
                );
            }
        }
    }

    /// `acks=0` is read from the head of the request: it holds for a
    /// Produce the capture cut short as well.
    pub(super) fn flag_acks0(&mut self, frame: &ProtoFrame) {
        self.upsert(
            AntiPatternKind::Acks0,
            format!("conn={}", frame.connection_id),
            Severity::Warn,
            format!("acks=0 producer (conn {})", frame.connection_id),
            "ProduceRequest sent with acks=0 — broker crash between socket buffer and log write loses records silently.".into(),
            frame,
        );
    }

    fn update_produce_shape(
        &mut self,
        frame: &ProtoFrame,
        record_count: u32,
        topics: &[String],
        now: Instant,
    ) {
        let (avg_records, rate, samples) = {
            let shape = self.produce_shape.entry(frame.connection_id).or_default();
            shape.samples = shape.samples.saturating_add(1);
            shape.total_records = shape.total_records.saturating_add(u64::from(record_count));
            shape.instants.push_back(now);
            while shape.instants.len() > RATE_QUEUE_CAP {
                shape.instants.pop_front();
            }
            while let Some(front) = shape.instants.front() {
                if now.duration_since(*front) > RATE_WINDOW {
                    shape.instants.pop_front();
                } else {
                    break;
                }
            }
            let avg_records = shape.total_records as f64 / f64::from(shape.samples);
            let span = match (shape.instants.front(), shape.instants.back()) {
                (Some(a), Some(b)) => b.duration_since(*a).as_secs_f64().max(1.0),
                _ => 1.0,
            };
            let rate = shape.instants.len() as f64 / span;
            (avg_records, rate, shape.samples)
        };
        if samples >= self.config.tiny_batch_min_samples
            && avg_records <= self.config.tiny_batch_records_per_produce
            && rate >= self.config.tiny_batch_min_produce_rate
        {
            let scope_topic = topics.first().cloned().unwrap_or_else(|| "—".into());
            self.upsert(
                AntiPatternKind::TinyBatches,
                format!("conn={}", frame.connection_id),
                Severity::Warn,
                format!("Tiny Produce batches (conn {})", frame.connection_id),
                format!(
                    "{avg_records:.2} records / Produce, {rate:.1} Produce/s — first topic '{scope_topic}'"
                ),
                frame,
            );
        }
    }

    fn update_produce_codec(
        &mut self,
        frame: &ProtoFrame,
        first_batch_compression: Option<u8>,
        first_batch_producer_id: Option<i64>,
        now: Instant,
    ) {
        let (samples, uncompressed, non_idempotent, rate) = {
            let stats = self.produce_codec.entry(frame.connection_id).or_default();
            stats.samples = stats.samples.saturating_add(1);
            if matches!(first_batch_compression, Some(0)) {
                stats.uncompressed = stats.uncompressed.saturating_add(1);
            }
            if matches!(first_batch_producer_id, Some(-1)) {
                stats.non_idempotent = stats.non_idempotent.saturating_add(1);
            }
            stats.instants.push_back(now);
            while stats.instants.len() > RATE_QUEUE_CAP {
                stats.instants.pop_front();
            }
            while let Some(front) = stats.instants.front() {
                if now.duration_since(*front) > RATE_WINDOW {
                    stats.instants.pop_front();
                } else {
                    break;
                }
            }
            let span = match (stats.instants.front(), stats.instants.back()) {
                (Some(a), Some(b)) => b.duration_since(*a).as_secs_f64().max(1.0),
                _ => 1.0,
            };
            let rate = stats.instants.len() as f64 / span;
            (
                stats.samples,
                stats.uncompressed,
                stats.non_idempotent,
                rate,
            )
        };
        if samples >= self.config.compression_off_min_samples
            && uncompressed * 2 >= samples
            && rate >= self.config.compression_off_min_rate
        {
            self.upsert(
                AntiPatternKind::CompressionOff,
                format!("conn={}", frame.connection_id),
                Severity::Note,
                format!("Compression off (conn {})", frame.connection_id),
                format!(
                    "{uncompressed}/{samples} Produce batches with no compression at {rate:.1} req/s — bandwidth + broker disk left on the table.",
                ),
                frame,
            );
        }
        if samples >= self.config.non_idempotent_min_samples && non_idempotent * 2 >= samples {
            self.upsert(
                AntiPatternKind::NonIdempotentProducer,
                format!("conn={}", frame.connection_id),
                Severity::Note,
                format!("Non-idempotent producer (conn {})", frame.connection_id),
                format!(
                    "{non_idempotent}/{samples} Produce batches with producerId=-1 — retries can reorder + duplicate. Enable enable.idempotence=true.",
                ),
                frame,
            );
        }
    }

    fn in_open_txn(&self, conn: i32) -> bool {
        self.txn_state
            .get(&conn)
            .is_some_and(|st| st.transactional_id.is_some() && !st.ended)
    }

    /// A failed `InitProducerId` marks the next request for the same
    /// producer as a retry, and an authorization failure feeds the
    /// ACL-deny window.
    pub(super) fn on_init_producer_id_response(
        &mut self,
        frame: &ProtoFrame,
        error_code: i16,
        now: Instant,
    ) {
        if error_code == 0 {
            return;
        }
        self.per_connection
            .entry(frame.connection_id)
            .or_default()
            .last_init_failed = true;
        self.on_auth_error_response(frame, "InitProducerId", error_code, now);
    }

    pub(super) fn check_producer_per_record(&mut self, frame: &ProtoFrame) {
        let Some(c) = self.per_connection.get(&frame.connection_id) else {
            return;
        };
        let inits = c.init_producer_id;
        if inits < self.config.producer_per_record_min_inits {
            return;
        }
        let total = inits.saturating_add(c.produce_requests).max(1);
        let ratio = f64::from(inits) / f64::from(total);
        if ratio < self.config.producer_per_record_init_ratio {
            return;
        }
        let detail = format!(
            "{} InitProducerId vs {} Produce (ratio {:.0}%) — a fresh producer per record",
            inits,
            c.produce_requests,
            ratio * 100.0
        );
        let scope = format!("conn={}", frame.connection_id);
        self.upsert(
            AntiPatternKind::ProducerPerRecord,
            scope,
            Severity::Warn,
            format!("Producer per record (conn {})", frame.connection_id),
            detail,
            frame,
        );
    }

    fn mark_handshake_init_producer_id(&mut self, frame: &ProtoFrame) {
        let st = self
            .in_flight_handshakes
            .entry(frame.connection_id)
            .or_default();
        st.saw_init_producer_id = true;
        if st.saw_api_versions && st.saw_metadata && !st.counted {
            st.counted = true;
            let now = Instant::now();
            let (samples, rate, observed) = {
                let w = self.leak_handshakes.entry(frame.local_port).or_default();
                let samples = w.push_and_count(now);
                (
                    samples,
                    w.rate_per_sec(),
                    w.observed("fresh producer handshakes (ApiVersions+Metadata+InitProducerId)"),
                )
            };
            if samples >= self.config.producer_instance_leak_min_samples
                && rate >= self.config.producer_instance_leak_per_sec
            {
                self.upsert(
                    AntiPatternKind::ProducerInstanceLeak,
                    format!("port={}", frame.local_port),
                    Severity::Warn,
                    format!("Producer-instance leak (port {})", frame.local_port),
                    format!("{observed} on this listener — the PagerDuty leak shape."),
                    frame,
                );
            }
        }
    }

    pub(super) fn on_produce_response(
        &mut self,
        frame: &ProtoFrame,
        errors: &[ProducePartitionError],
    ) {
        let now = Instant::now();
        for e in errors {
            let topic = self.topic_label(&e.topic);
            // MessageTooLargeRejected (#19): broker rejected the
            // produce because it exceeded `message.max.bytes`.
            if e.error_code == kerr::MESSAGE_TOO_LARGE {
                self.upsert(
                    AntiPatternKind::MessageTooLargeRejected,
                    format!("{topic}:{}", e.partition),
                    Severity::Warn,
                    format!("Message too large on {topic}:{}", e.partition),
                    "ProduceResponse partition error_code=10 (MESSAGE_TOO_LARGE) — producer's max.request.size cleared but broker's message.max.bytes (or topic-level max.message.bytes) rejected it. Align both sides.".into(),
                    frame,
                );
                continue;
            }
            if kerr::is_auth_error(e.error_code) {
                self.fire_acl_deny(frame, "Produce", e.error_code, now);
                continue;
            }
            if !kerr::is_stale_leader_error(e.error_code) {
                continue;
            }
            let leader_hint = match e.current_leader_id {
                Some(id) => format!(" — current leader is broker {id}"),
                None => String::new(),
            };
            let err_name = kerr::name(e.error_code);
            self.upsert(
                AntiPatternKind::StaleLeaderProducing,
                format!("{topic}:{}", e.partition),
                Severity::Warn,
                format!("Stale leader on {topic}:{}", e.partition),
                format!("Produce returned {err_name}{leader_hint}"),
                frame,
            );
        }
    }

    // ---------- Consumer-side detectors ----------

    pub(super) fn on_offset_commit(&mut self, frame: &ProtoFrame, group_id: &str, now: Instant) {
        // Remember the group_id for this connection so the
        // CommitDuringRebalance detector (which only sees the
        // *response*) can attribute its scope to the right group.
        self.last_commit_group
            .insert(frame.connection_id, group_id.to_owned());
        // Overcommit rate detector.
        let (samples, rate, observed) = {
            let w = self
                .commits_per_group
                .entry(group_id.to_owned())
                .or_default();
            w.push(now);
            w.trim(now);
            (w.len(), w.rate_per_sec(), w.observed("OffsetCommit"))
        };
        if samples >= self.config.overcommit_min_samples
            && rate >= self.config.overcommit_rate_per_sec
        {
            self.upsert(
                AntiPatternKind::Overcommit,
                format!("group={group_id}"),
                Severity::Warn,
                format!("Overcommit on '{group_id}'"),
                format!(
                    "{observed}, each a group-coordinator round trip and a __consumer_offsets write."
                ),
                frame,
            );
        }
        // Auto-commit cadence detector — inter-arrival close to the
        // configured interval ± tolerance. Hoist config scalars before
        // the mutable borrow of `intervals`.
        let autocommit_min = self.config.autocommit_min_samples;
        let autocommit_interval_ms = self.config.autocommit_interval_ms;
        let autocommit_tolerance = self.config.autocommit_interval_tolerance;
        let intervals = self
            .autocommit_intervals
            .entry(group_id.to_owned())
            .or_default();
        intervals.push(now);
        if intervals.len() > autocommit_min * 2 {
            intervals.remove(0);
        }
        if intervals.len() >= autocommit_min {
            let mut diffs_ms: Vec<f64> = intervals
                .windows(2)
                .map(|w| (w[1].duration_since(w[0])).as_secs_f64() * 1000.0)
                .collect();
            diffs_ms.retain(|d| *d > 0.0);
            if diffs_ms.len() >= autocommit_min - 1 {
                let mean: f64 = diffs_ms.iter().copied().sum::<f64>() / diffs_ms.len() as f64;
                let max_dev = diffs_ms
                    .iter()
                    .map(|d| (d - mean).abs() / mean.max(1.0))
                    .fold(0.0_f64, f64::max);
                let near_target = (mean - autocommit_interval_ms).abs() / autocommit_interval_ms
                    <= autocommit_tolerance;
                if near_target && max_dev <= autocommit_tolerance {
                    self.upsert(
                        AntiPatternKind::AutoCommitCadence,
                        format!("group={group_id}"),
                        Severity::Note,
                        format!("Auto-commit on '{group_id}'"),
                        format!(
                            "{} OffsetCommits at {mean:.0}ms interval — enable.auto.commit=true. At-least-once with a ~{:.0}s duplicate window on crash.",
                            diffs_ms.len() + 1,
                            mean / 1000.0,
                        ),
                        frame,
                    );
                }
            }
        }
    }

    pub(super) fn on_join_group_request(
        &mut self,
        frame: &ProtoFrame,
        group_id: &str,
        member_id: &str,
        protocol_type: &str,
        protocols: &[String],
        now: Instant,
    ) {
        // The answer names neither the group nor its protocol: remember
        // what this connection is joining.
        let cooperative = prefers_cooperative(protocols);
        self.join_requests.insert(
            frame.connection_id,
            PendingJoin {
                corr_id: frame.corr_id,
                group_id: group_id.to_owned(),
                cooperative,
            },
        );
        // Since JoinGroup v4 a new member joins twice: first without a member
        // id (the broker answers MEMBER_ID_REQUIRED), then with the id it got.
        // That second request completes the same join, so it isn't counted.
        let second_half = if member_id.is_empty() {
            if frame.api_version >= 4 {
                self.join_handshakes
                    .insert(frame.connection_id, group_id.to_owned());
            }
            false
        } else {
            self.join_handshakes
                .remove(&frame.connection_id)
                .is_some_and(|g| g == group_id)
        };
        // Cooperative-sticky churn (#21): client uses cooperative-sticky
        // and fires JoinGroup repeatedly. KAFKA-12896. Distinct from
        // the generic rebalance loop in that it specifically flags
        // the incremental-rebalance loop variant. Only when the member
        // prefers it: the Java default offers [range, cooperative-sticky]
        // and the group settles on range. Counted per member: one
        // membership change costs every member two joins by design
        // (KIP-429: revoke, then assign in a follow-up rebalance).
        if !second_half
            && protocols
                .first()
                .is_some_and(|p| p.eq_ignore_ascii_case("cooperative-sticky"))
        {
            let count = self
                .cooperative_sticky_joins
                .entry((frame.connection_id, group_id.to_owned()))
                .or_default()
                .push_and_count(now);
            if count >= self.config.cooperative_sticky_churn_threshold {
                self.upsert(
                    AntiPatternKind::CooperativeStickyChurn,
                    format!("group={group_id}"),
                    Severity::Warn,
                    format!("Cooperative-sticky churn on '{group_id}'"),
                    format!(
                        "{count} JoinGroup preferring cooperative-sticky from the same member (conn {}) in the rolling window. One membership change costs every member two (KIP-429), so this can be two changes in a row: members starting or stopping one after another. If the membership did not change, the member rejoins on its own: KAFKA-12896 leader-retrigger loop or an unstable assignor.",
                        frame.connection_id,
                    ),
                    frame,
                );
            }
        }
        // The coordinator's choice only reaches the wire in SyncGroup v5+;
        // until then the member's first offered assignor stands in.
        if let Some(first) = protocols.first() {
            self.check_classic_group_protocol(frame, group_id, protocol_type, first, false);
        }
        if !second_half {
            self.on_join_group(frame, group_id, cooperative, now);
        }
    }

    /// A member leaving with a reason (LeaveGroup v5+, KIP-800). The Java
    /// consumer's heartbeat thread sends "consumer poll timeout has
    /// expired." when the application spent longer than
    /// `max.poll.interval.ms` between two `poll()` calls: the strongest
    /// slow-consumer signal on the wire, stronger than a fetch gap.
    pub(super) fn on_leave_group_request(
        &mut self,
        frame: &ProtoFrame,
        group_id: &str,
        reasons: &[String],
    ) {
        if let Some(reason) = reasons.iter().find(|r| r.contains("poll timeout")) {
            self.upsert(
                AntiPatternKind::SlowConsumerPollStall,
                format!("group={group_id}"),
                Severity::Warn,
                format!("Poll timeout: a member left '{group_id}'"),
                format!(
                    "LeaveGroup reason \"{reason}\": the application spent longer than max.poll.interval.ms between two poll() calls. Its next commit fails in the client (CommitFailedException, nothing reaches the wire) and the records since the last commit are processed again after it rejoins. Bound the work per poll (max.poll.records).",
                ),
                frame,
            );
        }
    }

    /// Classic `JoinGroup`/`SyncGroup` on a broker that offers the
    /// group protocol replacing it. The remedy depends on the assignor,
    /// so does the message. `chosen` is true when `assignor` comes from
    /// SyncGroup (the coordinator's pick), false when it is the first
    /// assignor a JoinGroup offered.
    pub(super) fn check_classic_group_protocol(
        &mut self,
        frame: &ProtoFrame,
        group_id: &str,
        protocol_type: &str,
        assignor: &str,
        chosen: bool,
    ) {
        // Connect workers (`connect`) have no replacement protocol.
        if protocol_type != "consumer" || !self.kip848_ports.contains(&frame.local_port) {
            return;
        }
        let seen = if chosen {
            format!("JoinGroup/SyncGroup with the '{assignor}' assignor")
        } else {
            format!("JoinGroup/SyncGroup, '{assignor}' assignor offered first")
        };
        let (title, detail) = match assignor {
            "range" | "roundrobin" | "sticky" => (
                format!("Classic rebalance on KIP-848 cluster — group '{group_id}'"),
                format!("{seen}: eager, every rebalance revokes all partitions. The broker offers KIP-848: group.protocol=consumer assigns on the broker, no group-wide barrier."),
            ),
            "cooperative-sticky" => (
                format!("Classic rebalance on KIP-848 cluster — group '{group_id}'"),
                format!("{seen}: incremental, but each rebalance is still a group-wide JoinGroup/SyncGroup round. The broker offers KIP-848: group.protocol=consumer assigns on the broker."),
            ),
            // Kafka Streams' StreamsPartitionAssignor. KIP-848 does not
            // apply to Streams; KIP-1071 does, when the broker offers it.
            "stream" => {
                if !self.kip1071_ports.contains(&frame.local_port) {
                    return;
                }
                (
                    format!("Classic Streams rebalance on KIP-1071 cluster — group '{group_id}'"),
                    format!("Kafka Streams over {seen}. The broker offers KIP-1071: group.protocol=streams moves task assignment to the broker."),
                )
            }
            _ => (
                format!("Classic rebalance on KIP-848 cluster — group '{group_id}'"),
                format!("{seen}, a client-side assignor. The broker offers KIP-848, but group.protocol=consumer assigns on the broker (group.remote.assignor): this assignor does not carry over."),
            ),
        };
        self.upsert(
            AntiPatternKind::ClassicRebalanceOnModernCluster,
            format!("group={group_id}"),
            Severity::Note,
            title,
            detail,
            frame,
        );
    }

    /// One join of one member. The window is per (connection, group): a
    /// rebalance loop is the same member joining again and again, while
    /// five members starting together are a single rebalance.
    pub(super) fn on_join_group(
        &mut self,
        frame: &ProtoFrame,
        group_id: &str,
        cooperative: bool,
        now: Instant,
    ) {
        self.joins_per_member
            .entry((frame.connection_id, group_id.to_owned()))
            .or_default()
            .push(now);
        self.check_rebalance_loop(frame, group_id, cooperative, now);
    }

    /// The answer to a `JoinGroup`. A successful one carries the
    /// generation the group just reached; `MEMBER_ID_REQUIRED`,
    /// `REBALANCE_IN_PROGRESS` and every other error reach none.
    pub(super) fn on_join_group_response(
        &mut self,
        frame: &ProtoFrame,
        error_code: i16,
        generation_id: i32,
        now: Instant,
    ) {
        self.on_auth_error_response(frame, "JoinGroup", error_code, now);
        let answered = self
            .join_requests
            .get(&frame.connection_id)
            .is_some_and(|pending| pending.corr_id == frame.corr_id);
        if !answered {
            return;
        }
        let Some(join) = self.join_requests.remove(&frame.connection_id) else {
            return;
        };
        if error_code != 0 {
            return;
        }
        self.generations_per_group
            .entry(join.group_id.clone())
            .or_default()
            .record(generation_id, now);
        self.check_rebalance_loop(frame, &join.group_id, join.cooperative, now);
    }

    /// Raise or refresh the rebalance-loop finding of a group. It takes
    /// either count at the threshold inside the window: the generations
    /// the group went through (rebalances, whoever joined and on whatever
    /// connection), or the `JoinGroup` of the member this frame belongs
    /// to (which also sees the joins that fail and move no generation).
    /// The text gives what was counted first, then the causes that fit
    /// it: the wire cannot tell a restart from a reconnection.
    fn check_rebalance_loop(
        &mut self,
        frame: &ProtoFrame,
        group_id: &str,
        cooperative: bool,
        now: Instant,
    ) {
        // A cooperative group pays two generations, and each member two
        // joins, for one membership change (KIP-429: revoke, then assign):
        // twice the count is the same number of changes.
        let threshold = if cooperative {
            self.config.rebalance_joins_in_window.saturating_mul(2)
        } else {
            self.config.rebalance_joins_in_window
        };
        let reached = |count: usize| u32::try_from(count).unwrap_or(u32::MAX) >= threshold;
        // Joins still in the window: of this frame's member, and of the
        // member that has the most (this one on a tie).
        let mut own = 0;
        let mut busiest: Option<(usize, bool, i32)> = None;
        for ((conn, group), window) in &mut self.joins_per_member {
            if group != group_id {
                continue;
            }
            window.trim(now);
            let is_own = *conn == frame.connection_id;
            if is_own {
                own = window.len();
            }
            let candidate = (window.len(), is_own, *conn);
            if busiest.is_none_or(|best| candidate > best) {
                busiest = Some(candidate);
            }
        }
        let (generations, went_through) =
            self.generations_per_group
                .get_mut(group_id)
                .map_or((0, String::new()), |window| {
                    window.trim(now);
                    (window.len(), window.observed())
                });
        let doubled = if cooperative {
            " The group is cooperative: one membership change is two generations (KIP-429), so it takes twice the count."
        } else {
            ""
        };
        let (title, detail) = if reached(generations) {
            // Every join and every new generation is part of the loop,
            // whichever member this frame comes from.
            let who = match busiest {
                Some((joins, _, member)) if reached(joins) => format!(
                    "The member on conn {member} sent {joins} JoinGroup on that one connection: it is removed and rejoins (heartbeat, session timeout, max.poll.interval.ms), or other members joining and leaving pull it into every rebalance.",
                ),
                _ => format!(
                    "No connection sent {threshold} JoinGroup of its own: members rejoin on new connections. That is a consumer restarting in a loop, a consumer that lost its session and reconnects to its coordinator (heartbeat, session timeout, max.poll.interval.ms), or a rolling restart; the wire shows the same for the three.",
                ),
            };
            (
                format!("Rebalance loop on '{group_id}': {generations} generations"),
                format!("{went_through}: the group rebalanced each time. {who}{doubled}"),
            )
        } else if reached(own) {
            // Without the generations, only the member that loops is
            // behind the finding: the others' joins do not refresh it.
            let observed = self
                .joins_per_member
                .get(&(frame.connection_id, group_id.to_owned()))
                .map(|window| window.observed("JoinGroup"))
                .unwrap_or_default();
            let seen = match generations {
                0 => "no generation".to_owned(),
                1 => "1 generation".to_owned(),
                n => format!("{n} generations"),
            };
            (
                format!("Rebalance loop on '{group_id}': one member keeps sending JoinGroup"),
                format!(
                    "{observed} from the same member (conn {}); {seen} of the group observed in that time. A member that sends JoinGroup more often than generations are observed has joins that fail, still wait for their answer, or were answered outside the capture.{doubled}",
                    frame.connection_id,
                ),
            )
        } else {
            return;
        };
        self.upsert(
            AntiPatternKind::RebalanceLoop,
            format!("group={group_id}"),
            Severity::Warn,
            title,
            detail,
            frame,
        );
    }

    /// A topic as people know it. Fetch and Produce v13+ and OffsetCommit
    /// v10+ only carry the topic id (KIP-516), resolved through the names
    /// seen in Metadata responses. An id no Metadata has named yet is
    /// shown as the id, and noted so the correlator's table can be asked;
    /// `name_topics` moves what was raised under it once the name comes.
    pub(super) fn topic_label(&mut self, topic: &str) -> String {
        if let Some(name) = self.topic_names.get(topic) {
            return name.clone();
        }
        self.wait_for_topic_name(topic);
        topic.to_owned()
    }

    /// `ListOffsets` by timestamp (-1 latest, -2 earliest) right after an
    /// out-of-range fetch on the same connection: `auto.offset.reset` at work.
    pub(super) fn on_list_offsets_request(
        &mut self,
        frame: &ProtoFrame,
        queries: &[ListOffsetsQuery],
    ) {
        for q in queries {
            if q.timestamp != -1 && q.timestamp != -2 {
                continue;
            }
            let Some(key) = self.pending_reset_key(frame.connection_id, &q.topic, q.partition)
            else {
                continue;
            };
            if let Some(pending) = self.pending_resets.get_mut(&key) {
                pending.strategy = Some(q.timestamp);
            }
        }
    }

    /// The pending reset a `ListOffsets` entry is about. `ListOffsets`
    /// names its topic. The out-of-range fetch before it may have carried
    /// an id no Metadata had named yet: then the only pending reset of
    /// the connection on that partition number is taken.
    fn pending_reset_key(
        &self,
        connection: i32,
        topic: &str,
        partition: i32,
    ) -> Option<(i32, String, i32)> {
        let named = (connection, topic.to_owned(), partition);
        if self.pending_resets.contains_key(&named) {
            return Some(named);
        }
        let mut under_id = self.pending_resets.keys().filter(|(conn, label, part)| {
            *conn == connection && *part == partition && is_topic_id(label)
        });
        let only = under_id.next()?;
        under_id.next().is_none().then(|| only.clone())
    }

    pub(super) fn on_list_offsets_response(
        &mut self,
        frame: &ProtoFrame,
        answers: &[ListOffsetsAnswer],
    ) {
        for a in answers {
            let Some(key) = self.pending_reset_key(frame.connection_id, &a.topic, a.partition)
            else {
                continue;
            };
            let Some(strategy) = self.pending_resets.get(&key).and_then(|p| p.strategy) else {
                continue;
            };
            let Some(pending) = self.pending_resets.remove(&key) else {
                continue;
            };
            if a.error_code != 0 {
                continue;
            }
            let scope = pending.scope;
            // Repeats are a Warn whichever way the reset goes: a reset to
            // earliest that follows them is the one not taking hold. They
            // are this consumer's own: three consumers resetting once each
            // have each reset once.
            let repeated = pending.repeats >= self.config.offset_out_of_range_threshold;
            let (severity, title, detail) = if strategy == -1 {
                (
                    Severity::Warn,
                    format!("Offset reset to latest on {scope}"),
                    format!(
                        "OFFSET_OUT_OF_RANGE, then auto.offset.reset=latest (the default): the consumer jumped to offset {}, the log end. Records still in the log that this group had not read are skipped. Use earliest, or none to fail and decide.",
                        a.offset,
                    ),
                )
            } else if repeated {
                (
                    Severity::Warn,
                    format!("Offset reset to earliest on {scope}"),
                    format!(
                        "{} OFFSET_OUT_OF_RANGE for this consumer on the partition in the rolling window, then auto.offset.reset=earliest again: it restarts at offset {}, the log start, and the reset is not taking hold.",
                        pending.repeats, a.offset,
                    ),
                )
            } else {
                (
                    Severity::Note,
                    format!("Offset reset to earliest on {scope}"),
                    format!(
                        "OFFSET_OUT_OF_RANGE, then auto.offset.reset=earliest: the consumer restarts at offset {}, the log start. Records deleted before it were never read by this group.",
                        a.offset,
                    ),
                )
            };
            self.upsert(
                AntiPatternKind::OffsetOutOfRangeOnFetch,
                scope,
                severity,
                title,
                detail,
                frame,
            );
        }
    }

    /// Slow-consumer-poll-stall detector. Tracks per-connection
    /// `FetchRequest` cadence; once a connection has an established fetch
    /// stream (`POLL_STALL_MIN_FETCHES`), a gap ≥ `POLL_STALL_GAP` before
    /// the *next* fetch means the consumer stopped polling — the trivago
    /// slow-processing shape that breaches `max.poll.interval.ms` and
    /// triggers an eviction + rebalance. The gap counts beyond the
    /// `max_wait_ms` of the earlier fetch: on an idle topic the broker
    /// holds it that long, and the next request cannot come sooner.
    /// Fires on the resuming fetch so the evidence frame is the one that
    /// broke the silence.
    pub(super) fn on_fetch_request(
        &mut self,
        frame: &ProtoFrame,
        min_bytes: i32,
        max_wait_ms: i32,
        now: Instant,
    ) {
        {
            let shape = self.fetch_shape.entry(frame.connection_id).or_default();
            shape.last_min_bytes = Some(min_bytes);
            shape.last_max_wait_ms = Some(max_wait_ms);
        }
        let min_fetches = self.config.poll_stall_min_fetches;
        let stall_gap = self.config.poll_stall_gap();
        let (prior_count, gap, long_poll) = {
            let state = self.fetch_poll.entry(frame.connection_id).or_default();
            let gap = state.last.map(|last| now.duration_since(last));
            let prior = state.count;
            let long_poll = state.last_max_wait;
            state.last = Some(now);
            state.last_max_wait = Duration::from_millis(u64::try_from(max_wait_ms).unwrap_or(0));
            state.count = state.count.saturating_add(1);
            (prior, gap, long_poll)
        };
        if prior_count >= min_fetches {
            if let Some(gap) = gap {
                if gap.saturating_sub(long_poll) >= stall_gap {
                    self.upsert(
                        AntiPatternKind::SlowConsumerPollStall,
                        format!("conn={}", frame.connection_id),
                        Severity::Warn,
                        format!("Slow consumer poll stall (conn {})", frame.connection_id),
                        format!(
                            "Fetch stream went silent for {:.1}s then resumed on conn {}, with max_wait_ms={} on the earlier Fetch — the consumer stopped calling poll() between fetches. If the gap exceeds max.poll.interval.ms the broker evicts the member and the group rebalances (lag, duplicate processing). The wire shows the stall; the cause is usually slow / blocking record processing, not the broker.",
                            gap.as_secs_f64(),
                            frame.connection_id,
                            long_poll.as_millis(),
                        ),
                        frame,
                    );
                }
            }
        }
    }

    #[allow(clippy::too_many_lines)]
    pub(super) fn on_fetch_response(
        &mut self,
        frame: &ProtoFrame,
        error_code: i16,
        response_size: u64,
        errors: &[TopicPartitionError],
        now: Instant,
    ) {
        // Per-partition errors → OffsetOutOfRange (1),
        // UnknownTopicPollLoop (3), AclDeny (29/30/31).
        for e in errors {
            match e.error_code {
                kerr::OFFSET_OUT_OF_RANGE => {
                    // One is enough to matter: auto.offset.reset is about to
                    // move the consumer, skipping or re-reading records. The
                    // ListOffsets that follows says which way (see
                    // on_list_offsets_*). Repeats mean the reset isn't working.
                    let topic = self.topic_label(&e.topic);
                    let scope = format!("{topic}:{}", e.partition);
                    // This consumer's own repeats: what its reset is
                    // judged on.
                    let own = self
                        .oor_per_partition
                        .entry((frame.connection_id, topic.clone(), e.partition))
                        .or_default()
                        .push_and_count(now);
                    // The row is the partition's: every consumer's errors
                    // still in the window.
                    let count: usize = self
                        .oor_per_partition
                        .iter_mut()
                        .filter(|((_, t, p), _)| *t == topic && *p == e.partition)
                        .map(|(_, window)| {
                            window.trim(now);
                            window.len()
                        })
                        .sum();
                    self.pending_resets.insert(
                        (frame.connection_id, topic.clone(), e.partition),
                        PendingOffsetReset {
                            scope: scope.clone(),
                            strategy: None,
                            repeats: own,
                        },
                    );
                    let (severity, detail) = if count >= self.config.offset_out_of_range_threshold {
                        (Severity::Warn, format!(
                            "{count} FetchResponse partition errors OFFSET_OUT_OF_RANGE in the rolling window: the consumer keeps fetching outside the log and the reset is not taking hold.",
                        ))
                    } else {
                        (Severity::Note, "FetchResponse error OFFSET_OUT_OF_RANGE: the fetch position is outside the log, below the log start after retention or past the end. The consumer now applies auto.offset.reset.".to_owned())
                    };
                    self.upsert(
                        AntiPatternKind::OffsetOutOfRangeOnFetch,
                        scope.clone(),
                        severity,
                        format!("Offset out of range on {scope}"),
                        detail,
                        frame,
                    );
                }
                kerr::UNKNOWN_TOPIC_OR_PARTITION => {
                    let topic = self.topic_label(&e.topic);
                    let key = (frame.connection_id, topic.clone(), e.partition);
                    let count = self
                        .utop_per_partition
                        .entry(key)
                        .or_default()
                        .push_and_count(now);
                    if count >= self.config.unknown_topic_poll_threshold {
                        self.upsert(
                            AntiPatternKind::UnknownTopicPollLoop,
                            format!("{topic}:{}", e.partition),
                            Severity::Warn,
                            format!("Unknown-topic poll loop on {topic}:{}", e.partition),
                            format!(
                                "{count} FetchResponse partition errors UNKNOWN_TOPIC_OR_PARTITION on the same partition. Consumer pointed at a non-existent or pending topic.",
                            ),
                            frame,
                        );
                    }
                }
                c if kerr::is_auth_error(c) => self.fire_acl_deny(frame, "Fetch", c, now),
                _ => {}
            }
        }

        // Fetch-session error cascade.
        if kerr::is_fetch_session_error(error_code) {
            let count = self
                .fetch_session_errors
                .entry(frame.connection_id)
                .or_default()
                .push_and_count(now);
            if count >= self.config.fetch_session_errors_threshold {
                self.upsert(
                    AntiPatternKind::FetchSessionErrorCascade,
                    format!("conn={}", frame.connection_id),
                    Severity::Warn,
                    format!(
                        "Fetch-session reset cascade (conn {})",
                        frame.connection_id
                    ),
                    format!(
                        "{count} INVALID_FETCH_SESSION_* errors in the rolling window — client repeatedly forced into full fetches.",
                    ),
                    frame,
                );
            }
        }
        // Tight-fetch polling shape.
        let (samples, avg_size, rate, min_bytes, max_wait_ms) = {
            let shape = self.fetch_shape.entry(frame.connection_id).or_default();
            shape.samples = shape.samples.saturating_add(1);
            shape.total_response_bytes = shape.total_response_bytes.saturating_add(response_size);
            shape.instants.push_back(now);
            while shape.instants.len() > RATE_QUEUE_CAP {
                shape.instants.pop_front();
            }
            while let Some(front) = shape.instants.front() {
                if now.duration_since(*front) > RATE_WINDOW {
                    shape.instants.pop_front();
                } else {
                    break;
                }
            }
            let avg_size = shape.total_response_bytes as f64 / f64::from(shape.samples.max(1));
            let span = match (shape.instants.front(), shape.instants.back()) {
                (Some(a), Some(b)) => b.duration_since(*a).as_secs_f64(),
                _ => 0.0,
            };
            // The span is floored at one second so a burst can't divide by
            // zero, except once the queue is full: it has dropped older
            // samples by then, and 10 000 answers left over 0.48 s are
            // 21 000 Fetch/s, not 10 000.
            let full = shape.instants.len() >= RATE_QUEUE_CAP && span > 0.0;
            let rate = shape.instants.len() as f64 / if full { span } else { span.max(1.0) };
            (
                shape.samples,
                avg_size,
                rate,
                shape.last_min_bytes,
                shape.last_max_wait_ms,
            )
        };
        if samples >= self.config.tight_fetch_min_samples
            && avg_size <= self.config.tight_fetch_avg_response_bytes
            && rate >= self.config.tight_fetch_min_rate
        {
            // The broker answers a Fetch at once when max_wait_ms <= 0 or when the bytes it has reach min_bytes, so a
            // zero in either field means an immediate answer, empty or not, and the client asks again straight away.
            let zero = match (min_bytes, max_wait_ms) {
                (Some(m), Some(w)) if m <= 0 && w <= 0 => {
                    Some("min_bytes=0 and max_wait_ms=0 (fetch.min.bytes=0, fetch.max.wait.ms=0; fetch.wait.max.ms in librdkafka)")
                }
                (Some(m), _) if m <= 0 => Some("min_bytes=0 (fetch.min.bytes=0)"),
                (_, Some(w)) if w <= 0 => Some("max_wait_ms=0 (fetch.max.wait.ms=0; fetch.wait.max.ms in librdkafka)"),
                _ => None,
            };
            let (severity, title, detail) = match zero {
                Some(cause) => (
                    Severity::Warn,
                    format!("Fetch busy loop (conn {})", frame.connection_id),
                    format!(
                        "{rate:.0} Fetch/s, {avg_size:.0} record bytes per answer on average over {samples} samples. The requests carry {cause}: the broker answers at once even with nothing to return, and the client asks again. Every round trip costs broker CPU. Defaults are fetch.min.bytes=1 and a 500 ms wait.",
                    ),
                ),
                None => (
                    Severity::Note,
                    format!("Tight fetch polling (conn {})", frame.connection_id),
                    format!(
                        "{rate:.1} Fetch/s averaging {avg_size:.0} response bytes over {samples} samples — raise fetch.min.bytes / fetch.max.wait.ms.",
                    ),
                ),
            };
            self.upsert(
                AntiPatternKind::TightFetchPolling,
                format!("conn={}", frame.connection_id),
                severity,
                title,
                detail,
                frame,
            );
        }
    }

    // ---------- Cluster-wide detectors ----------

    pub(super) fn on_api_versions_response(
        &mut self,
        frame: &ProtoFrame,
        max_versions: &[(i16, i16)],
    ) {
        // Mark the first leg of the leak-handshake triplet — every
        // fresh connection always sends ApiVersions before anything
        // else, so the response landing on this `connection_id` is the
        // anchor.
        {
            let st = self
                .in_flight_handshakes
                .entry(frame.connection_id)
                .or_default();
            st.saw_api_versions = true;
        }
        let port = frame.local_port;
        let mut mixed_keys: Vec<(i16, i16, i16, u16, u16)> = Vec::new();
        for (api_key, max_v) in max_versions {
            // KIP-848 readiness: presence of ConsumerGroupHeartbeat.
            if *api_key == API_KEY_CONSUMER_GROUP_HEARTBEAT && *max_v >= 0 {
                self.kip848_ports.insert(port);
            }
            if *api_key == API_KEY_STREAMS_GROUP_HEARTBEAT && *max_v >= 0 {
                self.kip1071_ports.insert(port);
            }
            let mut conflict: Option<(u16, i16)> = None;
            for ((other_port, other_key), other_v) in &self.api_versions {
                if *other_key == *api_key && *other_port != port && *other_v != *max_v {
                    conflict = Some((*other_port, *other_v));
                    break;
                }
            }
            if let Some((other_port, other_v)) = conflict {
                mixed_keys.push((*api_key, *max_v, other_v, port, other_port));
            }
            self.api_versions.insert((port, *api_key), *max_v);
        }
        for (api_key, this_v, other_v, this_port, other_port) in mixed_keys {
            let scope = format!("ports={this_port}|{other_port}");
            self.upsert(
                AntiPatternKind::MixedApiVersion,
                scope,
                Severity::Warn,
                format!(
                    "Mixed api_version (key {api_key}) across ports {this_port} / {other_port}"
                ),
                format!(
                    "max_version diverges: port {this_port} → {this_v}, port {other_port} → {other_v}",
                ),
                frame,
            );
        }
    }

    pub(super) fn on_metadata_request(&mut self, frame: &ProtoFrame, now: Instant) {
        // ApiVersions+Metadata+InitProducerId triplet tracking.
        {
            let st = self
                .in_flight_handshakes
                .entry(frame.connection_id)
                .or_default();
            st.saw_metadata = true;
        }
        // Metadata storm rate.
        let (samples, rate, observed) = {
            let w = self
                .metadata_requests
                .entry(frame.connection_id)
                .or_default();
            w.push(now);
            w.trim(now);
            (w.len(), w.rate_per_sec(), w.observed("MetadataRequest"))
        };
        if samples >= self.config.metadata_storm_min_samples
            && rate >= self.config.metadata_storm_rate_per_sec
        {
            self.upsert(
                AntiPatternKind::MetadataStorm,
                format!("conn={}", frame.connection_id),
                Severity::Warn,
                format!("Metadata storm (conn {})", frame.connection_id),
                format!(
                    "{observed} — healthy clients refresh every metadata.max.age.ms (~5min). Likely broken refresh or topic-not-found loop.",
                ),
                frame,
            );
        }
    }

    pub(super) fn on_metadata_response(&mut self, frame: &ProtoFrame) {
        // Part of the ApiVersions+Metadata+InitProducerId triplet — we
        // also mark the response side so a triplet whose request frame
        // didn't decode (e.g. truncated payload) still tracks.
        let st = self
            .in_flight_handshakes
            .entry(frame.connection_id)
            .or_default();
        st.saw_metadata = true;
    }

    pub(super) fn on_sasl_authenticate_response(
        &mut self,
        frame: &ProtoFrame,
        error_code: i16,
        error_message: Option<&str>,
        session_lifetime_ms: i64,
    ) {
        let (count, prev) = {
            let st = self.sasl_state.entry(frame.connection_id).or_default();
            st.count = st.count.saturating_add(1);
            let prev = st.last_lifetime_ms;
            st.last_lifetime_ms = session_lifetime_ms;
            (st.count, prev)
        };
        if error_code != 0 {
            let msg = error_message.unwrap_or("(no message)");
            let w = self.sasl_failures.entry(frame.local_port).or_default();
            let observed = if w.push_and_count(Instant::now()) == 1 {
                "1 failed SASL authentication".to_owned()
            } else {
                w.observed("failed SASL authentications")
            };
            self.upsert(
                AntiPatternKind::SaslAuthFailed,
                format!("port={}", frame.local_port),
                Severity::Warn,
                format!("SASL authentication failing (port {})", frame.local_port),
                format!(
                    "{observed}, latest error_code={error_code} message='{msg}'. A client whose credentials stopped working reconnects on its own, about once a second (reconnect.backoff.max.ms), and never recovers: fix the secret, or close the client on AuthenticationException.",
                ),
                frame,
            );
        } else if count >= 2
            && session_lifetime_ms > 0
            && session_lifetime_ms < self.config.sasl_short_session_ms
        {
            self.upsert(
                AntiPatternKind::SaslSessionTooShort,
                format!("conn={}", frame.connection_id),
                Severity::Warn,
                format!(
                    "SASL re-auth lifetime collapsed (conn {})",
                    frame.connection_id
                ),
                format!(
                    "session_lifetime_ms dropped from {prev} to {session_lifetime_ms} on re-auth #{count}",
                ),
                frame,
            );
        }
    }

    pub(super) fn on_offset_commit_response(
        &mut self,
        frame: &ProtoFrame,
        errors: &[TopicPartitionError],
        now: Instant,
    ) {
        // Scope: include the group_id we captured from the matching
        // request — different groups committing to the same partition
        // should NOT collide on the same detection row.
        let group_id = self
            .last_commit_group
            .get(&frame.connection_id)
            .cloned()
            .unwrap_or_else(|| "?".into());
        for e in errors {
            let topic = self.topic_label(&e.topic);
            match e.error_code {
                kerr::REBALANCE_IN_PROGRESS => self.upsert(
                    AntiPatternKind::CommitDuringRebalance,
                    format!("group={group_id}|{topic}:{}", e.partition),
                    Severity::Warn,
                    format!(
                        "Commit during rebalance — group '{group_id}' on {topic}:{}",
                        e.partition
                    ),
                    "OffsetCommitResponse partition error_code=27 (REBALANCE_IN_PROGRESS) — commit dropped. Consumer can re-process the records after the rebalance settles (at-least-once duplicate window).".into(),
                    frame,
                ),
                c if kerr::is_auth_error(c) => self.fire_acl_deny(frame, "OffsetCommit", c, now),
                _ => {}
            }
        }
    }

    pub(super) fn on_find_coordinator_request(
        &mut self,
        frame: &ProtoFrame,
        keys: &[String],
        now: Instant,
    ) {
        // Counted per (connection, key): every member of a group looks
        // its coordinator up once when it starts, so a per-key count
        // would fire on any group of four members.
        for key in keys {
            let count = self
                .coordinator_requests
                .entry((frame.connection_id, key.clone()))
                .or_default()
                .push_and_count(now);
            if count >= self.config.coordinator_churn_threshold {
                self.upsert(
                    AntiPatternKind::CoordinatorChurn,
                    format!("key={key}"),
                    Severity::Warn,
                    format!("Coordinator churn for '{key}'"),
                    format!(
                        "{count} FindCoordinatorRequest for the same key on conn {} in the rolling window — the same client keeps asking where its coordinator is: coordinator unstable or broker GC pause.",
                        frame.connection_id,
                    ),
                    frame,
                );
            }
        }
    }

    /// Catch-all auth-error funnel for response variants that only
    /// carry a top-level `error_code`. ACL denies (29/30/31) flow
    /// through `fire_acl_deny`; other codes are ignored here.
    pub(super) fn on_auth_error_response(
        &mut self,
        frame: &ProtoFrame,
        api_name: &str,
        error_code: i16,
        now: Instant,
    ) {
        if kerr::is_auth_error(error_code) {
            self.fire_acl_deny(frame, api_name, error_code, now);
        }
    }

    fn fire_acl_deny(&mut self, frame: &ProtoFrame, api_name: &str, error_code: i16, now: Instant) {
        let (count, observed) = {
            let w = self.acl_deny_window.entry(frame.connection_id).or_default();
            let count = w.push_and_count(now);
            (count, w.observed("denials"))
        };
        if count >= self.config.acl_deny_threshold {
            let name = kerr::name(error_code);
            let detail = if api_name == "InitProducerId"
                && error_code == kerr::CLUSTER_AUTHORIZATION_FAILED
            {
                format!(
                    "{observed} on this connection, all {name} on InitProducerId. The idempotent producer has no producer ID and asks again on every sender loop, with no backoff, until it is closed. Grant WRITE on the topic (it implies IdempotentWrite), or close the producer on AuthorizationException.",
                )
            } else {
                format!(
                    "{count} {name} errors on this connection (latest from {api_name}). Principal lacks the required ACL — fix grants or stop retrying blindly.",
                )
            };
            self.upsert(
                AntiPatternKind::AclDeny,
                format!("conn={}", frame.connection_id),
                Severity::Warn,
                format!("ACL deny (conn {})", frame.connection_id),
                detail,
                frame,
            );
        }
    }

    /// Throttle pressure: scan any response carrying `throttle_time_ms`
    /// for a non-zero value. Fires immediately — quota throttling is a
    /// strong wire signal that doesn't need a rolling window.
    pub(super) fn check_throttle(&mut self, frame: &ProtoFrame, s: &FrameSummary) {
        let (api_name, throttle_ms) = match s {
            FrameSummary::ProduceResponse {
                throttle_time_ms, ..
            } => ("Produce", *throttle_time_ms),
            FrameSummary::MetadataResponse {
                throttle_time_ms, ..
            } => ("Metadata", *throttle_time_ms),
            FrameSummary::FetchResponse {
                throttle_time_ms, ..
            } => ("Fetch", *throttle_time_ms),
            FrameSummary::OffsetCommitResponse {
                throttle_time_ms, ..
            } => ("OffsetCommit", *throttle_time_ms),
            FrameSummary::FindCoordinatorResponse {
                throttle_time_ms, ..
            } => ("FindCoordinator", *throttle_time_ms),
            FrameSummary::JoinGroupResponse {
                throttle_time_ms, ..
            } => ("JoinGroup", *throttle_time_ms),
            FrameSummary::SyncGroupResponse {
                throttle_time_ms, ..
            } => ("SyncGroup", *throttle_time_ms),
            FrameSummary::HeartbeatResponse {
                throttle_time_ms, ..
            } => ("Heartbeat", *throttle_time_ms),
            FrameSummary::LeaveGroupResponse {
                throttle_time_ms, ..
            } => ("LeaveGroup", *throttle_time_ms),
            _ => return,
        };
        if throttle_ms <= 0 {
            return;
        }
        // ApiVersions request *response* tracking: also note the handshake.
        self.upsert(
            AntiPatternKind::ThrottlePressure,
            format!("conn={}|api={api_name}", frame.connection_id),
            Severity::Warn,
            format!("Throttled on {api_name} (conn {})", frame.connection_id),
            format!(
                "{api_name}Response throttle_time_ms={throttle_ms} — broker is delaying this client (KIP-219). Likely byte-rate / request-time quota exceeded.",
            ),
            frame,
        );
        // The response has already left the in-flight map: what remains on
        // this connection was sent before the client learnt of the throttle.
        let queued = self
            .in_flight_requests
            .keys()
            .filter(|(connection, _)| *connection == frame.connection_id)
            .count();
        if queued > self.config.throttled_in_flight_threshold {
            let peak = {
                let p = self
                    .throttled_queue_peak
                    .entry(frame.connection_id)
                    .or_default();
                *p = (*p).max(queued);
                *p
            };
            self.upsert(
                AntiPatternKind::ThrottlePressure,
                format!("conn={}|queued", frame.connection_id),
                Severity::Warn,
                format!("Throttled client keeps sending (conn {})", frame.connection_id),
                format!(
                    "Up to {peak} requests were still in flight when the broker answered with throttle_time_ms. A client that honours KIP-219 stops sending for that long; this one does not (librdkafka and kafka-go keep sending). The broker stops reading the connection, so these requests wait unread and their round trips stretch to the throttle.",
                ),
                frame,
            );
        }
    }
}

impl AntiPatternsFold {
    /// Called from the ApiVersions *request* path — only the request
    /// (not the response) signals the handshake on the wire. Marks the
    /// first leg of the leak-handshake triplet.
    #[allow(dead_code)]
    pub(super) fn mark_handshake_api_versions(&mut self, frame: &ProtoFrame) {
        let st = self
            .in_flight_handshakes
            .entry(frame.connection_id)
            .or_default();
        st.saw_api_versions = true;
    }
}

/// Whether the member's first choice is an assignor that rebalances
/// cooperatively (KIP-429): `cooperative-sticky`, and Kafka Streams'
/// `stream`, cooperative by default since 2.4.
fn prefers_cooperative(protocols: &[String]) -> bool {
    protocols.first().is_some_and(|first| {
        first.eq_ignore_ascii_case("cooperative-sticky") || first.eq_ignore_ascii_case("stream")
    })
}
