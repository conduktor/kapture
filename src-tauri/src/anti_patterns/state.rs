//! Private state structs + constants for the anti-pattern fold.
//!
//! All state lives behind `AntiPatternsFold` (in `fold.rs`). The
//! constants here are detector tuning knobs; the structs are the
//! per-scope counters and rolling windows.

use std::collections::{HashMap, VecDeque};
use std::time::{Duration, Instant};

use crate::anti_patterns::{AntiPatternKind, Severity};

/// Sliding-window length for rate-based detectors. 60s strikes a
/// balance between "react in time for a live dev session" and "don't
/// alert on a 5-second blip".
pub(super) const RATE_WINDOW: Duration = Duration::from_mins(1);
/// Cap on per-window timestamp queues to bound memory under storms.
pub(super) const RATE_QUEUE_CAP: usize = 10_000;

/// Overcommit: ≥ this many `OffsetCommit` per second sustained.
pub(super) const OVERCOMMIT_RATE_PER_SEC: f64 = 5.0;
pub(super) const OVERCOMMIT_MIN_SAMPLES: usize = 20;

/// Producer-per-record: ratio of `InitProducerId` over total
/// (Init+Produce) on a connection.
pub(super) const PRODUCER_PER_RECORD_INIT_RATIO: f64 = 0.5;
pub(super) const PRODUCER_PER_RECORD_MIN_INITS: u32 = 5;

/// Tiny batches: `records/Produce` close to 1, while Produce rate is
/// high.
pub(super) const TINY_BATCH_RECORDS_PER_PRODUCE: f64 = 2.0;
pub(super) const TINY_BATCH_MIN_PRODUCE_RATE: f64 = 10.0;
pub(super) const TINY_BATCH_MIN_SAMPLES: u32 = 20;

/// Rebalance loop: either count reaching this in the rolling window —
/// the `JoinGroup` of one member (connection) of a group, where a v4+
/// join and its member-id handshake count once, or the distinct
/// generations the group went through. Doubled for a cooperative group,
/// which pays two of each for one membership change.
pub(super) const REBALANCE_JOINS_IN_WINDOW: u32 = 5;

/// SASL: session lifetime below this on a re-auth is "Session too short".
pub(super) const SASL_SHORT_SESSION_MS: i64 = 30_000;

/// Compression-off: minimum number of Produce samples before flagging.
pub(super) const COMPRESSION_OFF_MIN_SAMPLES: u32 = 10;
/// Compression-off: minimum Produce rate (req/s) to flag as bandwidth
/// concern (a one-shot send doesn't warrant alerting).
pub(super) const COMPRESSION_OFF_MIN_RATE: f64 = 5.0;

/// Non-idempotent producer: minimum Produce samples to flag.
pub(super) const NON_IDEMPOTENT_MIN_SAMPLES: u32 = 10;

/// Producer-instance leak: new TCP connections completing the
/// `ApiVersions + Metadata + InitProducerId` triplet at this rate per
/// second sustained over `RATE_WINDOW` count as a leak.
pub(super) const PRODUCER_INSTANCE_LEAK_PER_SEC: f64 = 1.0;
pub(super) const PRODUCER_INSTANCE_LEAK_MIN_SAMPLES: usize = 10;

/// Auto-commit: inter-arrival close to ~5000ms ± tolerance.
pub(super) const AUTOCOMMIT_INTERVAL_MS: f64 = 5000.0;
pub(super) const AUTOCOMMIT_INTERVAL_TOLERANCE: f64 = 0.10;
pub(super) const AUTOCOMMIT_MIN_SAMPLES: usize = 4;

/// Tight fetch polling thresholds.
pub(super) const TIGHT_FETCH_AVG_RESPONSE_BYTES: f64 = 1024.0;
pub(super) const TIGHT_FETCH_MIN_RATE: f64 = 5.0;
pub(super) const TIGHT_FETCH_MIN_SAMPLES: u32 = 20;

/// Fetch-session error cascade threshold.
pub(super) const FETCH_SESSION_ERRORS_THRESHOLD: usize = 3;

/// Metadata storm: >10 MetadataRequest/min sustained.
pub(super) const METADATA_STORM_RATE_PER_SEC: f64 = 10.0 / 60.0;
pub(super) const METADATA_STORM_MIN_SAMPLES: usize = 10;

/// Cooperative-sticky churn: at least this many `JoinGroup` frames
/// preferring `cooperative-sticky` from the same member (connection) in
/// the rolling window. One membership change costs each member two.
pub(super) const COOPERATIVE_STICKY_CHURN_THRESHOLD: usize = 4;

/// Coordinator churn: at least this many `FindCoordinatorRequest`
/// frames for the same key on the same connection in the rolling window.
pub(super) const COORDINATOR_CHURN_THRESHOLD: usize = 4;

/// Unknown-topic poll loop: at least this many `UNKNOWN_TOPIC_OR_PARTITION`
/// errors on the same partition in the rolling window.
pub(super) const UNKNOWN_TOPIC_POLL_THRESHOLD: usize = 3;

/// Offset out of range: rate-threshold to avoid flagging benign
/// auto.offset.reset single-seek cases. The actual bug is when a
/// consumer keeps polling an out-of-range offset.
pub(super) const OFFSET_OUT_OF_RANGE_THRESHOLD: usize = 3;

/// Per-connection state idle expiry. Connections that haven't been
/// observed for this long are GCed from every per-connection map
/// (counters, rolling windows, handshake state, …). Bounds memory
/// against the producer-instance leak we're meant to detect — without
/// it Kapture itself leaks state proportionally to the bug.
pub(super) const CONNECTION_IDLE_EXPIRY: Duration = Duration::from_mins(10);

/// How often (in absorb calls) we run the GC sweep. A small constant
/// keeps the amortised cost negligible while still catching leaks
/// promptly under realistic frame rates.
pub(super) const GC_SWEEP_EVERY: u64 = 1_000;

/// ACL deny storm: at least this many auth errors (29/30/31) in the
/// rolling window on the same scope.
pub(super) const ACL_DENY_THRESHOLD: usize = 3;

/// Slow consumer poll stall: a gap between two consecutive
/// `FetchRequest`s on the same connection that's long enough to risk
/// breaching `max.poll.interval.ms` (default 300_000ms). A healthy
/// consumer re-polls within `fetch.max.wait.ms` (default 500ms) even on
/// an idle topic, so a multi-second gap means the application thread
/// blocked between polls — the trivago slow-processing shape. The gap
/// counts beyond the `max_wait_ms` of the earlier request: that long,
/// the broker may simply be holding the Fetch. 10s is conservative:
/// well above the healthy re-poll cadence, low enough to catch a stall
/// before the (invisible-on-the-wire) poll interval fires.
pub(super) const POLL_STALL_GAP: Duration = Duration::from_secs(10);
/// Require this many prior `FetchRequest`s on the connection before a
/// gap counts — establishes an active fetch cadence so we don't flag a
/// slow first fetch at startup or a one-off probe.
pub(super) const POLL_STALL_MIN_FETCHES: u32 = 3;
pub(super) const HUNG_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
pub(super) const IN_FLIGHT_SATURATION_THRESHOLD: usize = 100;
/// Requests still in flight on a connection when a throttled response
/// comes back. A client that honours KIP-219 stops sending, so it holds
/// at most its in-flight limit (Java: max.in.flight.requests.per.connection,
/// 5 by default and the cap with idempotence); above that, it kept sending.
pub(super) const THROTTLED_IN_FLIGHT_THRESHOLD: usize = 5;
pub(super) const IDEMPOTENT_PRODUCE_IN_FLIGHT_THRESHOLD: usize = 5;
pub(super) const RETRY_STORM_THRESHOLD: usize = 10;
pub(super) const PARTITION_SKEW_MIN_BYTES: u64 = 1024 * 1024;
pub(super) const PARTITION_SKEW_MIN_SAMPLES: u32 = 20;
pub(super) const PARTITION_SKEW_RATIO: f64 = 0.80;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(super) struct DetectionKey {
    pub kind: AntiPatternKind,
    pub scope: String,
}

#[derive(Debug)]
pub(super) struct DetectionState {
    pub severity: Severity,
    pub title: String,
    pub detail: String,
    pub first_seen: String,
    pub last_seen: String,
    pub occurrences: u32,
    pub frame_id: Option<String>,
    /// Distinct `client.id`s of the connections whose frames raised or
    /// refreshed this detection, first seen first, capped at
    /// `MAX_DETECTION_CLIENT_IDS`.
    pub client_ids: Vec<String>,
    /// The fold's upsert sequence when this row was last raised or
    /// refreshed. Past `MAX_DETECTIONS` the row with the lowest goes.
    pub touched: u64,
}

impl DetectionState {
    /// Take in the row of the same finding raised under another scope:
    /// a topic shown by its id until a Metadata response named it. The
    /// text stays that of the row touched last.
    pub fn merge(&mut self, other: Self) {
        self.occurrences = self.occurrences.saturating_add(other.occurrences);
        if other.first_seen < self.first_seen {
            self.first_seen.clone_from(&other.first_seen);
        }
        for id in other.client_ids {
            if self.client_ids.len() < MAX_DETECTION_CLIENT_IDS && !self.client_ids.contains(&id) {
                self.client_ids.push(id);
            }
        }
        if other.touched > self.touched {
            self.severity = other.severity;
            self.title = other.title;
            self.detail = other.detail;
            self.last_seen = other.last_seen;
            self.frame_id = other.frame_id;
            self.touched = other.touched;
        }
    }
}

/// A port- or group-scoped detection can aggregate many clients; the
/// row names the first few, which is enough to find the application.
pub(super) const MAX_DETECTION_CLIENT_IDS: usize = 8;

/// Cap on stored detection rows, the same 10 000 as `RATE_QUEUE_CAP` and
/// the topics partition skew tracks: connection or group churn raises one
/// row per scope, and the whole map is cloned for every 1 Hz snapshot.
pub(super) const MAX_DETECTIONS: usize = 10_000;

#[derive(Debug, Default)]
pub(super) struct ConnectionCounters {
    pub init_producer_id: u32,
    /// `transactional_id` of the last `InitProducerId` on the connection
    /// (`None` for an idempotent producer).
    pub last_init_transactional_id: Option<String>,
    /// The last `InitProducerId` came back with an error. A request for
    /// the same `transactional_id` right after it is that producer asking
    /// again, not a new producer.
    pub last_init_failed: bool,
    pub produce_requests: u32,
}

#[derive(Debug, Default)]
pub(super) struct ProduceShape {
    pub samples: u32,
    pub total_records: u64,
    pub instants: VecDeque<Instant>,
}

#[derive(Debug, Default)]
pub(super) struct ProduceCodecStats {
    /// Count of Produce requests seen on this connection.
    pub samples: u32,
    /// Count that used compression `none` (first batch attributes & 0b111 == 0).
    pub uncompressed: u32,
    /// Count that had `producerId == -1` in first batch (non-idempotent).
    pub non_idempotent: u32,
    /// Rolling-window instants for rate computation.
    pub instants: VecDeque<Instant>,
}

#[derive(Debug, Default)]
#[allow(clippy::struct_excessive_bools)]
pub(super) struct HandshakeState {
    pub saw_api_versions: bool,
    pub saw_metadata: bool,
    pub saw_init_producer_id: bool,
    pub counted: bool,
}

/// A `JoinGroup` whose answer has not come: what the answer will be
/// about, since it names neither the group nor the assignor.
#[derive(Debug)]
pub(super) struct PendingJoin {
    pub corr_id: i32,
    pub group_id: String,
    /// The member's first choice rebalances cooperatively.
    pub cooperative: bool,
}

/// An `OFFSET_OUT_OF_RANGE` waiting for the `ListOffsets` that tells
/// which way `auto.offset.reset` sends the consumer.
#[derive(Debug)]
pub(super) struct PendingOffsetReset {
    /// The detection scope of the out-of-range finding, upgraded in place.
    pub scope: String,
    /// `-1` latest, `-2` earliest, once the `ListOffsetsRequest` is seen.
    pub strategy: Option<i64>,
    /// Out-of-range fetches of this consumer (connection) on the
    /// partition still in the rolling window when this one came. At the
    /// threshold its reset is not taking hold: a Warn that the reset
    /// must not turn back into a Note.
    pub repeats: usize,
}

#[derive(Debug, Default)]
pub(super) struct TxnState {
    pub transactional_id: Option<String>,
    pub produced_in_txn: bool,
    pub add_partitions: bool,
    pub ended: bool,
}

#[derive(Debug, Default)]
pub(super) struct FetchShape {
    pub samples: u32,
    pub total_response_bytes: u64,
    pub instants: VecDeque<Instant>,
    /// `min_bytes` / `max_wait_ms` of the last `FetchRequest` on the connection. The broker answers at once when
    /// either is 0 (`ReplicaManager.fetchMessages`), so a zero names the cause of a tight loop.
    pub last_min_bytes: Option<i32>,
    pub last_max_wait_ms: Option<i32>,
}

#[derive(Debug, Default)]
pub(super) struct SaslState {
    pub count: u32,
    pub last_lifetime_ms: i64,
}

/// Per-connection `FetchRequest` cadence tracker for the slow-poll-stall
/// detector. `last` is the instant of the previous fetch; `count` the
/// number of fetches seen so far (gates on `POLL_STALL_MIN_FETCHES`).
#[derive(Debug, Default)]
pub(super) struct FetchPollState {
    pub last: Option<Instant>,
    /// `max_wait_ms` of the previous fetch: how long the broker may hold
    /// it before answering, which is not time the client spent away.
    pub last_max_wait: Duration,
    pub count: u32,
}

/// Tiny `VecDeque` of `Instant` timestamps + drift-bounded cap.
#[derive(Debug, Default)]
pub(super) struct RollingWindow {
    pub instants: VecDeque<Instant>,
}

#[derive(Debug)]
pub(super) struct InFlightRequest {
    pub started: Instant,
    pub api_key: i32,
    pub api_name: String,
    pub frame_id: String,
    pub timestamp: String,
}

#[derive(Debug, Default)]
pub(super) struct PartitionTraffic {
    pub bytes_by_partition: HashMap<i32, u64>,
    pub total_bytes: u64,
    pub samples: u32,
}

impl PartitionTraffic {
    /// Add the traffic counted for the same topic under another key.
    pub fn absorb(&mut self, other: Self) {
        for (partition, bytes) in other.bytes_by_partition {
            let entry = self.bytes_by_partition.entry(partition).or_insert(0);
            *entry = entry.saturating_add(bytes);
        }
        self.total_bytes = self.total_bytes.saturating_add(other.total_bytes);
        self.samples = self.samples.saturating_add(other.samples);
    }
}

/// The distinct generations a group reached inside the rolling window,
/// oldest first. A generation is what a successful `JoinGroupResponse`
/// carries: every member of one rebalance gets the same one, so five
/// members starting together are one entry, and a consumer restarting
/// five times is five, whatever connection each restart comes on.
#[derive(Debug, Default)]
pub(super) struct GenerationWindow {
    /// `(first seen, generation_id)`.
    pub seen: VecDeque<(Instant, i32)>,
}

impl GenerationWindow {
    pub fn trim(&mut self, now: Instant) {
        while let Some((front, _)) = self.seen.front() {
            if now.duration_since(*front) > RATE_WINDOW {
                self.seen.pop_front();
            } else {
                break;
            }
        }
    }
    /// Note the generation of a successful join. One already in the
    /// window is not counted again, in whatever order the answers come.
    /// One that goes back (a group deleted and created again restarts
    /// at 1) is a new one, unless it collides with a value still in the
    /// window: that cannot be told from a late answer.
    pub fn record(&mut self, generation: i32, now: Instant) {
        self.trim(now);
        if self.seen.iter().any(|(_, seen)| *seen == generation) {
            return;
        }
        self.seen.push_back((now, generation));
        while self.seen.len() > RATE_QUEUE_CAP {
            self.seen.pop_front();
        }
    }
    pub fn len(&self) -> usize {
        self.seen.len()
    }
    pub fn is_empty(&self) -> bool {
        self.seen.is_empty()
    }
    /// Detail-text fragment, e.g.
    /// `5 generations in 12 s (0.4/s), from generation 3 to 7`.
    pub fn observed(&self) -> String {
        match (self.seen.front(), self.seen.back()) {
            (Some((since, first)), Some((until, last))) => format!(
                "{}, from generation {first} to {last}",
                observed_text(self.len(), until.duration_since(*since), "generations"),
            ),
            _ => String::new(),
        }
    }
}

/// `30 OffsetCommit in 31 ms` or `120 MetadataRequest in 42 s (2.9/s)`.
fn observed_text(samples: usize, span: Duration, what: &str) -> String {
    if span < Duration::from_secs(1) {
        let ms = span.as_secs_f64() * 1_000.0;
        let ms = if ms < 10.0 {
            format!("{ms:.1}")
        } else {
            format!("{ms:.0}")
        };
        format!("{samples} {what} in {ms} ms")
    } else {
        let secs = span.as_secs_f64();
        format!(
            "{samples} {what} in {secs:.0} s ({:.1}/s)",
            samples as f64 / secs
        )
    }
}

impl RollingWindow {
    pub fn push(&mut self, now: Instant) {
        self.instants.push_back(now);
        while self.instants.len() > RATE_QUEUE_CAP {
            self.instants.pop_front();
        }
    }
    pub fn trim(&mut self, now: Instant) {
        while let Some(front) = self.instants.front() {
            if now.duration_since(*front) > RATE_WINDOW {
                self.instants.pop_front();
            } else {
                break;
            }
        }
    }
    /// One-shot helper that combines the three steps every detector
    /// did inline: push `now`, trim the window, return the resulting
    /// length. Cuts 5 LOC × 8 call sites of duplication and centralises
    /// the ordering contract (push *then* trim — the other way around
    /// drops the just-added sample).
    pub fn push_and_count(&mut self, now: Instant) -> usize {
        self.push(now);
        self.trim(now);
        self.len()
    }
    /// Rate for threshold checks. The span is floored at one second so
    /// a burst can't divide by zero; detail text uses `observed`, which
    /// reports the real span.
    pub fn rate_per_sec(&self) -> f64 {
        if self.instants.is_empty() {
            return 0.0;
        }
        let secs = self.span().as_secs_f64().max(1.0);
        self.instants.len() as f64 / secs
    }
    /// Time between the oldest and newest sample still in the window.
    pub fn span(&self) -> Duration {
        match (self.instants.front(), self.instants.back()) {
            (Some(a), Some(b)) => b.duration_since(*a),
            _ => Duration::ZERO,
        }
    }
    /// Detail-text fragment for this window's samples, e.g.
    /// `30 OffsetCommit in 31 ms` or `120 MetadataRequest in 42 s (2.9/s)`.
    pub fn observed(&self, what: &str) -> String {
        observed_text(self.len(), self.span(), what)
    }
    pub fn len(&self) -> usize {
        self.instants.len()
    }
    pub fn is_empty(&self) -> bool {
        self.instants.is_empty()
    }
    /// Add the samples of the same events counted under another key,
    /// oldest first as `trim` expects.
    pub fn absorb(&mut self, other: Self) {
        self.instants.extend(other.instants);
        self.instants.make_contiguous().sort();
        while self.instants.len() > RATE_QUEUE_CAP {
            self.instants.pop_front();
        }
    }
}

pub(super) const fn severity_rank(s: Severity) -> u8 {
    match s {
        Severity::Warn => 0,
        Severity::Note => 1,
    }
}
