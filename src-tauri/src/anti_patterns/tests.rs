//! Unit tests for the anti-pattern detectors. Each test mocks
//! `FrameSummary` values and runs them through `AntiPatternsFold`, then
//! asserts that the expected detection appears in the snapshot.
//!
//! Integration tests in `tests/anti_patterns_integration.rs` drive
//! these same detectors through a real broker.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::thread::sleep;
use std::time::{Duration, Instant};

use crate::anti_patterns::fold::AntiPatternsFold;
use crate::anti_patterns::{AntiPatternKind, DetectorConfig, Severity};
use crate::correlator::ProtoFrame;
use crate::proto_event::ProtoDirection;
use crate::proto_summary::{
    FrameSummary, PartitionBytes, ProducePartitionError, TopicPartitionError,
};

fn frame(id: &str, ts: &str, connection_id: i32, local_port: u16) -> ProtoFrame {
    ProtoFrame {
        id: id.to_string(),
        timestamp: ts.to_string(),
        direction: ProtoDirection::Send,
        api_key: 0,
        api_name: "ProduceRequest".into(),
        api_version: 9,
        connection_id,
        local_port,
        corr_id: 0,
        client_id: None,
        size: 0,
        captured: 0,
        rtt_ms: 0.0,
        capture_lag_ms: 0.0,
        analysis_lag_ms: 0.0,
        frame_error: None,
        payload_hex: String::new(),
        raw_payload: Vec::new(),
        decoded_json: None,
        summary: None,
    }
}

fn produce(
    record_count: u32,
    acks: i16,
    compression: Option<u8>,
    producer_id: Option<i64>,
    transactional: bool,
) -> FrameSummary {
    FrameSummary::ProduceRequest {
        topics: vec!["t".into()],
        partitions: vec![],
        partition_bytes: vec![],
        record_count,
        batch_bytes: 100,
        batch_count: 1,
        transactional,
        acks,
        first_batch_compression: compression,
        first_batch_producer_id: producer_id,
    }
}

#[test]
fn overcommit_flags_after_high_rate() {
    let mut fold = AntiPatternsFold::default();
    for i in 0..40 {
        let f = frame(&format!("f{i}"), "2026-05-19T10:00:00Z", 1, 9092);
        fold.absorb(
            &f,
            Some(&FrameSummary::OffsetCommitRequest {
                group_id: "g1".into(),
                member_id: "m".into(),
                topics: vec!["t".into()],
            }),
        );
    }
    let det = fold
        .snapshot()
        .detections
        .into_iter()
        .find(|d| d.kind == AntiPatternKind::Overcommit)
        .expect("overcommit should fire");
    assert_eq!(det.scope, "group=g1");
}

#[test]
fn overcommit_detail_reports_the_real_span_of_a_burst() {
    let mut fold = AntiPatternsFold::default();
    for i in 0..30 {
        fold.absorb(
            &frame(&format!("f{i}"), "t", 1, 9092),
            Some(&FrameSummary::OffsetCommitRequest {
                group_id: "g1".into(),
                member_id: "m".into(),
                topics: vec!["t".into()],
            }),
        );
    }
    let det = fold
        .snapshot()
        .detections
        .into_iter()
        .find(|d| d.kind == AntiPatternKind::Overcommit)
        .unwrap();
    assert!(
        det.detail.starts_with("30 OffsetCommit in "),
        "{}",
        det.detail
    );
    assert!(det.detail.contains(" ms,"), "{}", det.detail);
    assert!(!det.detail.contains("sustained"), "{}", det.detail);
}

#[test]
fn rolling_window_observed_wording() {
    use crate::anti_patterns::state::RollingWindow;
    let t0 = Instant::now();
    let mut burst = RollingWindow::default();
    for i in 0..30 {
        burst.instants.push_back(t0 + Duration::from_millis(i));
    }
    assert_eq!(burst.observed("OffsetCommit"), "30 OffsetCommit in 29 ms");
    let mut steady = RollingWindow::default();
    for i in 0..40 {
        steady
            .instants
            .push_back(t0 + Duration::from_millis(i * 500));
    }
    assert_eq!(
        steady.observed("MetadataRequest"),
        "40 MetadataRequest in 20 s (2.1/s)"
    );
}

#[test]
fn producer_per_record_ratio() {
    let mut fold = AntiPatternsFold::default();
    for i in 0..6 {
        let f = frame(&format!("i{i}"), "t", 7, 9092);
        fold.absorb(
            &f,
            Some(&FrameSummary::InitProducerIdRequest {
                transactional: false,
                transactional_id: None,
            }),
        );
    }
    for i in 0..4 {
        let f = frame(&format!("p{i}"), "t", 7, 9092);
        fold.absorb(&f, Some(&produce(1, 1, Some(0), Some(-1), false)));
    }
    let det = fold
        .snapshot()
        .detections
        .into_iter()
        .find(|d| d.kind == AntiPatternKind::ProducerPerRecord)
        .expect("producer-per-record should fire");
    assert_eq!(det.scope, "conn=7");
}

#[test]
fn tiny_batches_when_records_per_produce_close_to_one() {
    let mut fold = AntiPatternsFold::default();
    for i in 0..30 {
        let f = frame(&format!("p{i}"), "t", 8, 9092);
        fold.absorb(&f, Some(&produce(1, 1, Some(0), Some(-1), false)));
    }
    let det = fold
        .snapshot()
        .detections
        .into_iter()
        .find(|d| d.kind == AntiPatternKind::TinyBatches)
        .expect("tiny-batches should fire");
    assert_eq!(det.scope, "conn=8");
}

#[test]
fn rebalance_loop_after_five_joins() {
    let mut fold = AntiPatternsFold::default();
    for i in 0..5 {
        let f = frame(&format!("j{i}"), "t", 1, 9092);
        fold.absorb(
            &f,
            Some(&FrameSummary::JoinGroupRequest {
                group_id: "g1".into(),
                member_id: "m".into(),
                protocol_type: "consumer".into(),
                protocols: vec!["range".into()],
            }),
        );
    }
    assert!(fold
        .snapshot()
        .detections
        .iter()
        .any(|d| d.kind == AntiPatternKind::RebalanceLoop && d.scope == "group=g1"));
}

#[test]
fn stale_leader_on_not_leader_response() {
    let mut fold = AntiPatternsFold::default();
    let f = frame("r1", "t", 1, 9092);
    fold.absorb(
        &f,
        Some(&FrameSummary::ProduceResponse {
            errors: vec![ProducePartitionError {
                topic: "orders".into(),
                partition: 3,
                error_code: 6,
                current_leader_id: Some(50),
            }],
            throttle_time_ms: 0,
        }),
    );
    let det = fold
        .snapshot()
        .detections
        .into_iter()
        .find(|d| d.kind == AntiPatternKind::StaleLeaderProducing)
        .expect("stale-leader should fire");
    assert_eq!(det.scope, "orders:3");
    assert!(det.detail.contains("current leader is broker 50"));
}

#[test]
fn mixed_api_version_across_brokers() {
    let mut fold = AntiPatternsFold::default();
    let f1 = frame("av1", "t", 1, 9001);
    fold.absorb(
        &f1,
        Some(&FrameSummary::ApiVersionsResponse {
            error_code: 0,
            max_versions: vec![(0, 11)],
        }),
    );
    let f2 = frame("av2", "t", 2, 9002);
    fold.absorb(
        &f2,
        Some(&FrameSummary::ApiVersionsResponse {
            error_code: 0,
            max_versions: vec![(0, 10)],
        }),
    );
    assert!(fold
        .snapshot()
        .detections
        .iter()
        .any(|d| d.kind == AntiPatternKind::MixedApiVersion));
}

#[test]
fn sasl_session_too_short_on_reauth() {
    let mut fold = AntiPatternsFold::default();
    let f1 = frame("s1", "t1", 1, 9092);
    fold.absorb(
        &f1,
        Some(&FrameSummary::SaslAuthenticateResponse {
            error_code: 0,
            error_message: None,
            session_lifetime_ms: 3_600_000,
        }),
    );
    let f2 = frame("s2", "t2", 1, 9092);
    fold.absorb(
        &f2,
        Some(&FrameSummary::SaslAuthenticateResponse {
            error_code: 0,
            error_message: None,
            session_lifetime_ms: 5_000,
        }),
    );
    assert!(fold
        .snapshot()
        .detections
        .iter()
        .any(|d| d.kind == AntiPatternKind::SaslSessionTooShort));
}

#[test]
fn sasl_failures_on_new_connections_are_one_detection_per_listener() {
    // A client with a rotated password: every attempt is a new
    // connection that ends in SASL_AUTHENTICATION_FAILED.
    let mut fold = AntiPatternsFold::default();
    for conn in 1..=25 {
        fold.absorb(
            &frame(&format!("sa{conn}"), "t", conn, 9092),
            Some(&FrameSummary::SaslAuthenticateResponse {
                error_code: 58,
                error_message: Some(
                    "Authentication failed during authentication due to invalid credentials".into(),
                ),
                session_lifetime_ms: 0,
            }),
        );
    }
    let dets = fold.snapshot().detections;
    let sasl: Vec<_> = dets
        .iter()
        .filter(|d| d.kind == AntiPatternKind::SaslAuthFailed)
        .collect();
    assert_eq!(sasl.len(), 1, "{dets:?}");
    assert_eq!(sasl[0].scope, "port=9092");
    assert_eq!(sasl[0].occurrences, 25);
    assert!(
        sasl[0].detail.contains("25 failed SASL authentications"),
        "{}",
        sasl[0].detail
    );
    assert!(!dets
        .iter()
        .any(|d| d.kind == AntiPatternKind::SaslSessionTooShort));
}

// ---------- New detectors ----------

#[test]
fn acks0_fires_on_any_acks_zero_produce() {
    let mut fold = AntiPatternsFold::default();
    let f = frame("a0", "t", 1, 9092);
    fold.absorb(&f, Some(&produce(1, 0, Some(0), Some(-1), false)));
    let det = fold
        .snapshot()
        .detections
        .into_iter()
        .find(|d| d.kind == AntiPatternKind::Acks0)
        .expect("acks=0 should fire");
    assert_eq!(det.severity, Severity::Warn);
    assert_eq!(det.scope, "conn=1");
}

#[test]
fn compression_off_fires_after_min_samples_and_rate() {
    let mut fold = AntiPatternsFold::default();
    for i in 0..30 {
        let f = frame(&format!("c{i}"), "t", 1, 9092);
        // compression=0 (none), pid=-1 (non-idempotent), high rate via
        // tight loop (Instant::now()).
        fold.absorb(&f, Some(&produce(1, 1, Some(0), Some(-1), false)));
    }
    let snap = fold.snapshot();
    assert!(snap
        .detections
        .iter()
        .any(|d| d.kind == AntiPatternKind::CompressionOff));
}

#[test]
fn non_idempotent_producer_fires() {
    let mut fold = AntiPatternsFold::default();
    for i in 0..30 {
        let f = frame(&format!("ni{i}"), "t", 2, 9092);
        fold.absorb(&f, Some(&produce(1, 1, Some(1), Some(-1), false)));
    }
    assert!(fold
        .snapshot()
        .detections
        .iter()
        .any(|d| d.kind == AntiPatternKind::NonIdempotentProducer && d.scope == "conn=2"));
}

#[test]
fn producer_instance_leak_fires_on_many_handshakes() {
    let mut fold = AntiPatternsFold::default();
    // Simulate 12 distinct connections, each completing the
    // ApiVersions+Metadata+InitProducerId triplet.
    for conn in 0..12 {
        let f = frame(&format!("c{conn}-av"), "t", conn, 7777);
        fold.mark_handshake_api_versions(&f);
        let f = frame(&format!("c{conn}-md"), "t", conn, 7777);
        fold.absorb(
            &f,
            Some(&FrameSummary::MetadataRequest {
                topics: vec![],
                allow_auto_topic_creation: false,
            }),
        );
        let f = frame(&format!("c{conn}-ip"), "t", conn, 7777);
        fold.absorb(
            &f,
            Some(&FrameSummary::InitProducerIdRequest {
                transactional: false,
                transactional_id: None,
            }),
        );
    }
    assert!(fold
        .snapshot()
        .detections
        .iter()
        .any(|d| d.kind == AntiPatternKind::ProducerInstanceLeak && d.scope == "port=7777"));
}

#[test]
fn transactional_zombie_fires_on_produce_without_add_partitions() {
    let mut fold = AntiPatternsFold::default();
    // 1) init producer with a txn id
    let f = frame("zi", "t", 3, 9092);
    fold.absorb(
        &f,
        Some(&FrameSummary::InitProducerIdRequest {
            transactional: true,
            transactional_id: Some("txn-1".into()),
        }),
    );
    // 2) produce without AddPartitionsToTxn → zombie shape
    let f = frame("zp", "t", 3, 9092);
    fold.absorb(&f, Some(&produce(1, 1, Some(0), Some(42), true)));
    assert!(fold
        .snapshot()
        .detections
        .iter()
        .any(|d| d.kind == AntiPatternKind::TransactionalZombie && d.scope == "conn=3"));
}

#[test]
fn transactional_zombie_ignores_transaction_v2_produce() {
    // KIP-890 transaction v2: Produce v12+ adds the partition broker-side,
    // so a healthy transaction never sends AddPartitionsToTxn.
    let mut fold = AntiPatternsFold::default();
    fold.absorb(
        &frame("zi", "t", 3, 9092),
        Some(&FrameSummary::InitProducerIdRequest {
            transactional: true,
            transactional_id: Some("txn-1".into()),
        }),
    );
    let mut f = frame("zp", "t", 3, 9092);
    f.api_version = 13;
    fold.absorb(&f, Some(&produce(1, -1, Some(0), Some(42), true)));
    assert!(fold
        .snapshot()
        .detections
        .iter()
        .all(|d| d.kind != AntiPatternKind::TransactionalZombie));
}

#[test]
fn transactional_zombie_still_fires_on_v1_produce_v11() {
    let mut fold = AntiPatternsFold::default();
    fold.absorb(
        &frame("zi", "t", 3, 9092),
        Some(&FrameSummary::InitProducerIdRequest {
            transactional: true,
            transactional_id: Some("txn-1".into()),
        }),
    );
    let mut f = frame("zp", "t", 3, 9092);
    f.api_version = 11;
    fold.absorb(&f, Some(&produce(1, -1, Some(0), Some(42), true)));
    assert!(fold
        .snapshot()
        .detections
        .iter()
        .any(|d| d.kind == AntiPatternKind::TransactionalZombie));
}

#[test]
fn auto_commit_cadence_fires_on_near_5s_intervals() {
    let mut fold = AntiPatternsFold::default();
    // Drive 5 commits at exactly 5000ms apart by seeding the
    // intervals window directly — using real sleeps would make this
    // a ~25s test. The detector compares mean to
    // `AUTOCOMMIT_INTERVAL_MS` = 5000ms.
    let now = Instant::now();
    let intervals = fold.autocommit_intervals.entry("g-ac".into()).or_default();
    intervals.push(now);
    intervals.push(now + Duration::from_secs(5));
    intervals.push(now + Duration::from_secs(10));
    intervals.push(now + Duration::from_secs(15));
    intervals.push(now + Duration::from_secs(20));
    // Now drive one more OffsetCommit which will rerun the check.
    let f = frame("oc", "t", 1, 9092);
    fold.on_offset_commit(&f, "g-ac", now + Duration::from_secs(25));
    assert!(fold
        .snapshot()
        .detections
        .iter()
        .any(|d| d.kind == AntiPatternKind::AutoCommitCadence && d.scope == "group=g-ac"));
}

#[test]
fn tight_fetch_polling_fires() {
    let mut fold = AntiPatternsFold::default();
    for i in 0..30 {
        let f = frame(&format!("ft{i}"), "t", 5, 9092);
        fold.absorb(
            &f,
            Some(&FrameSummary::FetchResponse {
                error_code: 0,
                session_id: 1,
                throttle_time_ms: 0,
                response_size: 100,
                errors: vec![],
            }),
        );
    }
    assert!(fold
        .snapshot()
        .detections
        .iter()
        .any(|d| d.kind == AntiPatternKind::TightFetchPolling && d.scope == "conn=5"));
}

#[test]
fn tight_fetch_polling_names_a_zero_setting_and_warns() {
    for (min_bytes, max_wait_ms, needle) in
        [(0, 500, "fetch.min.bytes=0"), (1, 0, "fetch.max.wait.ms=0")]
    {
        let mut fold = AntiPatternsFold::default();
        for i in 0..30 {
            let req = frame(&format!("fq{i}"), "t", 5, 9092);
            fold.absorb(
                &req,
                Some(&FrameSummary::FetchRequest {
                    topics: vec!["orders".into()],
                    min_bytes,
                    max_wait_ms,
                    isolation_level: 1,
                    session_id: 1,
                    session_epoch: i,
                }),
            );
            let resp = frame(&format!("fr{i}"), "t", 5, 9092);
            fold.absorb(
                &resp,
                Some(&FrameSummary::FetchResponse {
                    error_code: 0,
                    session_id: 1,
                    throttle_time_ms: 0,
                    response_size: 60,
                    errors: vec![],
                }),
            );
        }
        let snap = fold.snapshot();
        let d = snap
            .detections
            .iter()
            .find(|d| d.kind == AntiPatternKind::TightFetchPolling)
            .expect("tight fetch polling");
        assert_eq!(d.severity, Severity::Warn);
        assert!(d.detail.contains(needle), "{}", d.detail);
    }
}

#[test]
fn tight_fetch_polling_stays_a_note_with_default_settings() {
    let mut fold = AntiPatternsFold::default();
    for i in 0..30 {
        let req = frame(&format!("fq{i}"), "t", 5, 9092);
        fold.absorb(
            &req,
            Some(&FrameSummary::FetchRequest {
                topics: vec!["orders".into()],
                min_bytes: 1,
                max_wait_ms: 500,
                isolation_level: 1,
                session_id: 1,
                session_epoch: i,
            }),
        );
        let resp = frame(&format!("fr{i}"), "t", 5, 9092);
        fold.absorb(
            &resp,
            Some(&FrameSummary::FetchResponse {
                error_code: 0,
                session_id: 1,
                throttle_time_ms: 0,
                response_size: 60,
                errors: vec![],
            }),
        );
    }
    let snap = fold.snapshot();
    let d = snap
        .detections
        .iter()
        .find(|d| d.kind == AntiPatternKind::TightFetchPolling)
        .expect("tight fetch polling");
    assert_eq!(d.severity, Severity::Note);
}

#[test]
fn fetch_session_error_cascade_fires_after_3() {
    let mut fold = AntiPatternsFold::default();
    for i in 0..4 {
        let f = frame(&format!("fse{i}"), "t", 6, 9092);
        fold.absorb(
            &f,
            Some(&FrameSummary::FetchResponse {
                error_code: 70,
                session_id: 1,
                throttle_time_ms: 0,
                response_size: 0,
                errors: vec![],
            }),
        );
    }
    assert!(fold
        .snapshot()
        .detections
        .iter()
        .any(|d| d.kind == AntiPatternKind::FetchSessionErrorCascade && d.scope == "conn=6"));
}

#[test]
fn throttle_pressure_fires_on_nonzero_throttle() {
    let mut fold = AntiPatternsFold::default();
    let f = frame("th", "t", 1, 9092);
    fold.absorb(
        &f,
        Some(&FrameSummary::ProduceResponse {
            errors: vec![],
            throttle_time_ms: 250,
        }),
    );
    let det = fold
        .snapshot()
        .detections
        .into_iter()
        .find(|d| d.kind == AntiPatternKind::ThrottlePressure)
        .expect("throttle should fire");
    assert!(det.detail.contains("throttle_time_ms=250"));
    assert_eq!(det.scope, "conn=1|api=Produce");
}

#[test]
fn metadata_storm_fires_on_high_rate() {
    let mut fold = AntiPatternsFold::default();
    // Drive >10 metadata requests in tight loop — rate computation
    // uses Instant::now() so a burst easily exceeds threshold.
    for i in 0..30 {
        let f = frame(&format!("m{i}"), "t", 4, 9092);
        fold.absorb(
            &f,
            Some(&FrameSummary::MetadataRequest {
                topics: vec![],
                allow_auto_topic_creation: false,
            }),
        );
        // Tiny pause so the rolling window has measurable span — the
        // rate detector uses .max(1.0) on the span so a 1ms gap is
        // enough to keep arithmetic valid.
        sleep(Duration::from_millis(1));
    }
    let snap = fold.snapshot();
    assert!(
        snap.detections
            .iter()
            .any(|d| d.kind == AntiPatternKind::MetadataStorm && d.scope == "conn=4"),
        "no metadata-storm in {:#?}",
        snap.detections
    );
}

fn advertise(fold: &mut AntiPatternsFold, api_keys: &[i16]) {
    let mut f = frame("av", "t", 1, 9092);
    f.direction = ProtoDirection::Recv;
    fold.absorb(
        &f,
        Some(&FrameSummary::ApiVersionsResponse {
            error_code: 0,
            max_versions: api_keys.iter().map(|k| (*k, 1)).collect(),
        }),
    );
}

fn join(fold: &mut AntiPatternsFold, group: &str, protocol_type: &str, protocols: &[&str]) {
    fold.absorb(
        &frame("jg", "t", 1, 9092),
        Some(&FrameSummary::JoinGroupRequest {
            group_id: group.into(),
            member_id: String::new(),
            protocol_type: protocol_type.into(),
            protocols: protocols.iter().map(|p| (*p).to_owned()).collect(),
        }),
    );
}

fn sync(fold: &mut AntiPatternsFold, group: &str, protocol_type: &str, assignor: &str) {
    fold.absorb(
        &frame("sg", "t", 1, 9092),
        Some(&FrameSummary::SyncGroupRequest {
            group_id: group.into(),
            member_id: "m".into(),
            generation_id: 1,
            protocol_type: Some(protocol_type.into()),
            protocol_name: Some(assignor.into()),
        }),
    );
}

fn classic(fold: &AntiPatternsFold) -> Option<crate::anti_patterns::Detection> {
    fold.snapshot()
        .detections
        .into_iter()
        .find(|d| d.kind == AntiPatternKind::ClassicRebalanceOnModernCluster)
}

#[test]
fn classic_rebalance_on_kip848_cluster_fires() {
    let mut fold = AntiPatternsFold::default();
    advertise(&mut fold, &[68]);
    join(&mut fold, "g-classic", "consumer", &["range"]);
    let det = classic(&fold).expect("classic JoinGroup on a KIP-848 broker");
    assert_eq!(det.scope, "group=g-classic");
    assert!(
        det.detail.contains("'range' assignor offered first"),
        "{}",
        det.detail
    );
    assert!(det.detail.contains("eager"), "{}", det.detail);
}

#[test]
fn classic_rebalance_needs_kip848_broker() {
    let mut fold = AntiPatternsFold::default();
    join(&mut fold, "g", "consumer", &["range"]);
    assert!(classic(&fold).is_none());
}

#[test]
fn classic_rebalance_reports_the_assignor_syncgroup_chose() {
    // Java default: offers [range, cooperative-sticky]; the coordinator
    // may still settle on cooperative-sticky when every member agrees.
    let mut fold = AntiPatternsFold::default();
    advertise(&mut fold, &[68]);
    join(&mut fold, "g", "consumer", &["range", "cooperative-sticky"]);
    sync(&mut fold, "g", "consumer", "cooperative-sticky");
    let det = classic(&fold).unwrap();
    assert!(
        det.detail
            .contains("with the 'cooperative-sticky' assignor"),
        "{}",
        det.detail
    );
    assert!(det.detail.contains("incremental"), "{}", det.detail);
    assert!(
        !det.detail.contains("revokes all partitions"),
        "{}",
        det.detail
    );
}

#[test]
fn classic_rebalance_eager_assignor_says_stop_the_world() {
    let mut fold = AntiPatternsFold::default();
    advertise(&mut fold, &[68]);
    sync(&mut fold, "g", "consumer", "range");
    let det = classic(&fold).unwrap();
    assert!(
        det.detail.contains("revokes all partitions"),
        "{}",
        det.detail
    );
    assert!(
        det.detail.contains("group.protocol=consumer"),
        "{}",
        det.detail
    );
}

#[test]
fn classic_rebalance_custom_assignor_does_not_promise_a_drop_in() {
    let mut fold = AntiPatternsFold::default();
    advertise(&mut fold, &[68]);
    sync(&mut fold, "g", "consumer", "rack-aware-custom");
    let det = classic(&fold).unwrap();
    assert!(det.detail.contains("does not carry over"), "{}", det.detail);
}

#[test]
fn classic_rebalance_ignores_connect_workers() {
    let mut fold = AntiPatternsFold::default();
    advertise(&mut fold, &[68]);
    join(&mut fold, "connect-cluster", "connect", &["sessioned"]);
    sync(&mut fold, "connect-cluster", "connect", "sessioned");
    assert!(classic(&fold).is_none());
}

#[test]
fn classic_rebalance_streams_needs_kip1071() {
    // KIP-848 alone doesn't apply to Kafka Streams.
    let mut fold = AntiPatternsFold::default();
    advertise(&mut fold, &[68]);
    join(&mut fold, "app", "consumer", &["stream"]);
    sync(&mut fold, "app", "consumer", "stream");
    assert!(classic(&fold).is_none());

    let mut fold = AntiPatternsFold::default();
    advertise(&mut fold, &[68, 88]);
    sync(&mut fold, "app", "consumer", "stream");
    let det = classic(&fold).expect("Streams group on a KIP-1071 broker");
    assert!(det.title.contains("Streams"), "{}", det.title);
    assert!(
        det.detail.contains("group.protocol=streams"),
        "{}",
        det.detail
    );
}

// ---------- Phase B+ detectors (#19–#25) ----------

#[test]
fn message_too_large_rejected_fires() {
    let mut fold = AntiPatternsFold::default();
    let f = frame("mtl", "t", 1, 9092);
    fold.absorb(
        &f,
        Some(&FrameSummary::ProduceResponse {
            errors: vec![ProducePartitionError {
                topic: "orders".into(),
                partition: 0,
                error_code: 10,
                current_leader_id: None,
            }],
            throttle_time_ms: 0,
        }),
    );
    assert!(fold
        .snapshot()
        .detections
        .iter()
        .any(|d| d.kind == AntiPatternKind::MessageTooLargeRejected && d.scope == "orders:0"));
}

#[test]
fn offset_out_of_range_on_fetch_fires_after_threshold() {
    let mut fold = AntiPatternsFold::default();
    // Threshold = 3: a single OOR is benign (auto.offset.reset on seek);
    // ≥3 in window is the actual stuck-consumer signature.
    for i in 0..3 {
        let f = frame(&format!("oor{i}"), "t", 1, 9092);
        fold.absorb(
            &f,
            Some(&FrameSummary::FetchResponse {
                error_code: 0,
                session_id: 0,
                throttle_time_ms: 0,
                response_size: 0,
                errors: vec![TopicPartitionError {
                    topic: "t1".into(),
                    partition: 5,
                    error_code: 1,
                }],
            }),
        );
    }
    assert!(fold
        .snapshot()
        .detections
        .iter()
        .any(|d| d.kind == AntiPatternKind::OffsetOutOfRangeOnFetch && d.scope == "t1:5"));
}

#[test]
fn offset_out_of_range_single_occurrence_is_a_note() {
    let mut fold = AntiPatternsFold::default();
    let f = frame("oor", "t", 1, 9092);
    fold.absorb(
        &f,
        Some(&FrameSummary::FetchResponse {
            error_code: 0,
            session_id: 0,
            throttle_time_ms: 0,
            response_size: 0,
            errors: vec![TopicPartitionError {
                topic: "t1".into(),
                partition: 5,
                error_code: 1,
            }],
        }),
    );
    // One is enough for auto.offset.reset to skip or re-read records: a
    // Note until the reset (or a repeat) says more.
    let det = fold
        .snapshot()
        .detections
        .into_iter()
        .find(|d| d.kind == AntiPatternKind::OffsetOutOfRangeOnFetch)
        .expect("single OFFSET_OUT_OF_RANGE");
    assert_eq!(det.severity, Severity::Note);
    assert_eq!(det.scope, "t1:5");
}

#[test]
fn cooperative_sticky_churn_fires() {
    let mut fold = AntiPatternsFold::default();
    for i in 0..4 {
        let f = frame(&format!("cs{i}"), "t", 1, 9092);
        fold.absorb(
            &f,
            Some(&FrameSummary::JoinGroupRequest {
                group_id: "g-coop".into(),
                member_id: String::new(),
                protocol_type: "consumer".into(),
                protocols: vec!["cooperative-sticky".into()],
            }),
        );
    }
    assert!(fold
        .snapshot()
        .detections
        .iter()
        .any(|d| d.kind == AntiPatternKind::CooperativeStickyChurn && d.scope == "group=g-coop"));
}

#[test]
fn commit_during_rebalance_fires_with_group_in_scope() {
    let mut fold = AntiPatternsFold::default();
    // First, the request — establishes group_id for this connection
    // so the response detector can attribute its scope correctly.
    let req_frame = frame("cdr-req", "t", 1, 9092);
    fold.absorb(
        &req_frame,
        Some(&FrameSummary::OffsetCommitRequest {
            group_id: "g-cdr".into(),
            member_id: String::new(),
            topics: vec!["t1".into()],
        }),
    );
    let f = frame("cdr", "t", 1, 9092);
    fold.absorb(
        &f,
        Some(&FrameSummary::OffsetCommitResponse {
            max_error_code: 27,
            throttle_time_ms: 0,
            errors: vec![TopicPartitionError {
                topic: "t1".into(),
                partition: 0,
                error_code: 27,
            }],
        }),
    );
    // Scope must include the group so concurrent groups committing
    // to the same partition don't collide.
    assert!(fold.snapshot().detections.iter().any(|d| {
        d.kind == AntiPatternKind::CommitDuringRebalance && d.scope == "group=g-cdr|t1:0"
    }));
}

#[test]
fn acl_deny_fires_after_threshold() {
    let mut fold = AntiPatternsFold::default();
    for i in 0..3 {
        let f = frame(&format!("acl{i}"), "t", 7, 9092);
        fold.absorb(
            &f,
            Some(&FrameSummary::FetchResponse {
                error_code: 0,
                session_id: 0,
                throttle_time_ms: 0,
                response_size: 0,
                errors: vec![TopicPartitionError {
                    topic: "t".into(),
                    partition: 0,
                    error_code: 29,
                }],
            }),
        );
    }
    assert!(fold
        .snapshot()
        .detections
        .iter()
        .any(|d| d.kind == AntiPatternKind::AclDeny && d.scope == "conn=7"));
}

#[test]
fn init_producer_id_authorization_loop_is_an_acl_deny_not_a_producer_per_record() {
    // One idempotent producer with no WRITE anywhere: InitProducerId comes
    // back CLUSTER_AUTHORIZATION_FAILED and is asked again, on the same
    // connection, with no Produce in between.
    let mut fold = AntiPatternsFold::default();
    for i in 0..50 {
        fold.absorb(
            &frame(&format!("ipr{i}"), "t", 9, 9092),
            Some(&FrameSummary::InitProducerIdRequest {
                transactional: false,
                transactional_id: None,
            }),
        );
        fold.absorb(
            &frame(&format!("ips{i}"), "t", 9, 9092),
            Some(&FrameSummary::InitProducerIdResponse { error_code: 31 }),
        );
    }
    let dets = fold.snapshot().detections;
    assert!(
        !dets
            .iter()
            .any(|d| d.kind == AntiPatternKind::ProducerPerRecord),
        "retries of a failed InitProducerId are one producer: {dets:?}",
    );
    let acl = dets
        .iter()
        .find(|d| d.kind == AntiPatternKind::AclDeny && d.scope == "conn=9")
        .expect("the CLUSTER_AUTHORIZATION_FAILED loop should raise an ACL deny");
    assert!(acl.detail.contains("50 denials"), "{}", acl.detail);
    assert!(acl.detail.contains("IdempotentWrite"), "{}", acl.detail);
}

#[test]
fn failed_inits_for_distinct_transactional_ids_are_distinct_producers() {
    // Six transactional producers, each answered NOT_COORDINATOR: no
    // retry here, six producers on one connection.
    let mut fold = AntiPatternsFold::default();
    for i in 0..6 {
        fold.absorb(
            &frame(&format!("tr{i}"), "t", 11, 9092),
            Some(&FrameSummary::InitProducerIdRequest {
                transactional: true,
                transactional_id: Some(format!("txn-{i}")),
            }),
        );
        fold.absorb(
            &frame(&format!("ts{i}"), "t", 11, 9092),
            Some(&FrameSummary::InitProducerIdResponse { error_code: 16 }),
        );
    }
    assert!(fold
        .snapshot()
        .detections
        .iter()
        .any(|d| d.kind == AntiPatternKind::ProducerPerRecord && d.scope == "conn=11"));
}

fn on_conn(id: &str, conn: i32, corr: i32, direction: ProtoDirection) -> ProtoFrame {
    let mut f = frame(id, "t", conn, 9092);
    f.corr_id = corr;
    f.direction = direction;
    f
}

fn throttled_produce_response(throttle_time_ms: i32) -> FrameSummary {
    FrameSummary::ProduceResponse {
        errors: vec![],
        throttle_time_ms,
    }
}

#[test]
fn throttled_client_that_keeps_sending_is_flagged() {
    // librdkafka shape: 20 Produce requests in flight, then a throttled
    // response: 19 are still waiting on the connection.
    let mut fold = AntiPatternsFold::default();
    for corr in 1..=20 {
        fold.absorb(
            &on_conn(&format!("q{corr}"), 5, corr, ProtoDirection::Send),
            Some(&produce(1, -1, Some(0), Some(-1), false)),
        );
    }
    fold.absorb(
        &on_conn("r1", 5, 1, ProtoDirection::Recv),
        Some(&throttled_produce_response(3_000)),
    );
    let det = fold
        .snapshot()
        .detections
        .into_iter()
        .find(|d| d.kind == AntiPatternKind::ThrottlePressure && d.scope == "conn=5|queued")
        .expect("a throttled connection with 19 requests queued should be flagged");
    assert!(det.detail.contains("Up to 19 requests"), "{}", det.detail);
}

#[test]
fn throttled_client_within_its_in_flight_limit_is_not_flagged() {
    // Java shape: at most 5 in flight; the throttled response leaves 4.
    let mut fold = AntiPatternsFold::default();
    for corr in 1..=5 {
        fold.absorb(
            &on_conn(&format!("j{corr}"), 6, corr, ProtoDirection::Send),
            Some(&produce(1, -1, Some(0), Some(-1), false)),
        );
    }
    fold.absorb(
        &on_conn("jr1", 6, 1, ProtoDirection::Recv),
        Some(&throttled_produce_response(3_000)),
    );
    let dets = fold.snapshot().detections;
    assert!(dets
        .iter()
        .any(|d| d.kind == AntiPatternKind::ThrottlePressure && d.scope == "conn=6|api=Produce"));
    assert!(!dets.iter().any(|d| d.scope == "conn=6|queued"), "{dets:?}");
}

#[test]
fn unknown_topic_poll_loop_fires_after_threshold() {
    let mut fold = AntiPatternsFold::default();
    for i in 0..3 {
        let f = frame(&format!("utp{i}"), "t", 1, 9092);
        fold.absorb(
            &f,
            Some(&FrameSummary::FetchResponse {
                error_code: 0,
                session_id: 0,
                throttle_time_ms: 0,
                response_size: 0,
                errors: vec![TopicPartitionError {
                    topic: "ghost".into(),
                    partition: 0,
                    error_code: 3,
                }],
            }),
        );
    }
    assert!(fold
        .snapshot()
        .detections
        .iter()
        .any(|d| d.kind == AntiPatternKind::UnknownTopicPollLoop && d.scope == "ghost:0"));
}

#[test]
fn coordinator_churn_fires_after_threshold() {
    let mut fold = AntiPatternsFold::default();
    for i in 0..4 {
        let f = frame(&format!("cc{i}"), "t", 1, 9092);
        fold.absorb(
            &f,
            Some(&FrameSummary::FindCoordinatorRequest {
                keys: vec!["g-churn".into()],
            }),
        );
    }
    assert!(fold
        .snapshot()
        .detections
        .iter()
        .any(|d| d.kind == AntiPatternKind::CoordinatorChurn && d.scope == "key=g-churn"));
}

// ---------- Bug-fix regression tests ----------

#[test]
fn throttle_pressure_fires_on_join_group_response_too() {
    // Regression for bug #3: ThrottlePressure used to miss
    // JoinGroupResponse and the other group-protocol responses
    // even though they all carry `throttle_time_ms` (KIP-219).
    let mut fold = AntiPatternsFold::default();
    let f = frame("th-jg", "t", 1, 9092);
    fold.absorb(
        &f,
        Some(&FrameSummary::JoinGroupResponse {
            error_code: 0,
            generation_id: 1,
            member_id: "m".into(),
            throttle_time_ms: 200,
        }),
    );
    assert!(fold.snapshot().detections.iter().any(|d| {
        d.kind == AntiPatternKind::ThrottlePressure && d.scope == "conn=1|api=JoinGroup"
    }));
}

#[test]
fn stale_leader_does_not_invent_broker_zero_on_old_produce() {
    // Regression for bug #2: on Produce v3-v9 the `current_leader`
    // field doesn't exist on the wire and kafka-protocol fills it
    // with `BrokerId(0)`. The detector used to report
    // "current leader is broker 0" as if it were a real hint.
    //
    // The fix gates the field on api_version >= 10, so the
    // extraction code in proto_summary returns `None`. We assert
    // here that when `current_leader_id` is `None`, the detail
    // line does not falsely claim a current leader.
    let mut fold = AntiPatternsFold::default();
    let f = frame("sl-old", "t", 1, 9092);
    fold.absorb(
        &f,
        Some(&FrameSummary::ProduceResponse {
            errors: vec![ProducePartitionError {
                topic: "t1".into(),
                partition: 0,
                error_code: 6,           // NOT_LEADER_OR_FOLLOWER
                current_leader_id: None, // produce v3..=v9 path
            }],
            throttle_time_ms: 0,
        }),
    );
    let det = fold
        .snapshot()
        .detections
        .into_iter()
        .find(|d| d.kind == AntiPatternKind::StaleLeaderProducing)
        .expect("stale leader should fire");
    assert!(
        !det.detail.contains("current leader is broker 0"),
        "regression: detail unexpectedly invented broker 0: {}",
        det.detail
    );
}

#[test]
fn slow_consumer_poll_stall_fires_after_fetch_gap() {
    // trivago shape: an established fetch stream goes silent past the
    // poll-stall threshold, then resumes. Drive `on_fetch_request`
    // directly with synthetic instants so the gap is deterministic
    // (real sleeps would make this an 11s test).
    let mut fold = AntiPatternsFold::default();
    let f = frame("fr", "t", 7, 9092);
    let t0 = Instant::now();
    // Establish an active fetch cadence (3 fetches, sub-second apart).
    fold.on_fetch_request(&f, 1, 500, t0);
    fold.on_fetch_request(&f, 1, 500, t0 + Duration::from_millis(500));
    fold.on_fetch_request(&f, 1, 500, t0 + Duration::from_secs(1));
    // No stall yet.
    assert!(fold
        .snapshot()
        .detections
        .iter()
        .all(|d| d.kind != AntiPatternKind::SlowConsumerPollStall));
    // Stall then resume: 11s gap > POLL_STALL_GAP (10s) → fires on the
    // resuming fetch, scoped to the connection.
    fold.on_fetch_request(&f, 1, 500, t0 + Duration::from_secs(12));
    let snap = fold.snapshot();
    let det = snap
        .detections
        .iter()
        .find(|d| d.kind == AntiPatternKind::SlowConsumerPollStall)
        .expect("SlowConsumerPollStall");
    assert_eq!(det.scope, "conn=7");
    assert_eq!(det.severity, Severity::Warn);
    assert!(det.detail.contains("11.0s"), "detail: {}", det.detail);
}

#[test]
fn slow_consumer_poll_stall_ignores_short_gaps_and_startup() {
    let mut fold = AntiPatternsFold::default();
    let f = frame("fr", "t", 8, 9092);
    let t0 = Instant::now();
    // A long first inter-fetch gap before the cadence is established
    // (only 1 prior fetch) must NOT fire — that's startup, not a stall.
    fold.on_fetch_request(&f, 1, 500, t0);
    fold.on_fetch_request(&f, 1, 500, t0 + Duration::from_secs(30));
    // Then a healthy 500ms cadence, well under the threshold.
    fold.on_fetch_request(
        &f,
        1,
        500,
        t0 + Duration::from_secs(30) + Duration::from_millis(500),
    );
    fold.on_fetch_request(&f, 1, 500, t0 + Duration::from_secs(31));
    fold.on_fetch_request(
        &f,
        1,
        500,
        t0 + Duration::from_secs(31) + Duration::from_millis(500),
    );
    assert!(
        fold.snapshot()
            .detections
            .iter()
            .all(|d| d.kind != AntiPatternKind::SlowConsumerPollStall),
        "no stall should fire for startup gap or healthy cadence",
    );
}

#[test]
fn detector_config_override_changes_poll_stall_threshold() {
    // Same fetch pattern that fires at the 10s default must NOT fire
    // when poll_stall_gap is raised to a real max.poll.interval.ms
    // (300s) — proves the config injection path reaches the detector.
    let cfg = DetectorConfig {
        poll_stall_gap_ms: 300_000,
        ..DetectorConfig::default()
    };
    let mut fold = AntiPatternsFold::new(cfg);
    let f = frame("fr", "t", 9, 9092);
    let t0 = Instant::now();
    fold.on_fetch_request(&f, 1, 500, t0);
    fold.on_fetch_request(&f, 1, 500, t0 + Duration::from_millis(500));
    fold.on_fetch_request(&f, 1, 500, t0 + Duration::from_secs(1));
    fold.on_fetch_request(&f, 1, 500, t0 + Duration::from_secs(12)); // 11s gap < 300s
    assert!(
        fold.snapshot()
            .detections
            .iter()
            .all(|d| d.kind != AntiPatternKind::SlowConsumerPollStall),
        "raised poll_stall_gap should suppress an 11s gap",
    );
    // A 301s gap clears the raised bar.
    fold.on_fetch_request(
        &f,
        1,
        500,
        t0 + Duration::from_secs(12) + Duration::from_secs(301),
    );
    assert!(
        fold.snapshot()
            .detections
            .iter()
            .any(|d| d.kind == AntiPatternKind::SlowConsumerPollStall),
        "a gap beyond the configured interval should fire",
    );
}

#[test]
fn detector_config_persists_and_reloads() {
    use crate::anti_patterns::DetectorConfig;
    let dir = tempfile::TempDir::new().unwrap();
    let path = dir.path().join("detector_config.json");
    // Missing file → defaults.
    assert_eq!(
        DetectorConfig::load_or_default(&path),
        DetectorConfig::default()
    );
    // Save a tweaked config, reload, expect equality.
    let cfg = DetectorConfig {
        poll_stall_gap_ms: 300_000,
        overcommit_rate_per_sec: 9.0,
        ..DetectorConfig::default()
    };
    cfg.save(&path).unwrap();
    assert_eq!(DetectorConfig::load_or_default(&path), cfg);
    // Corrupt file → defaults, no panic.
    std::fs::write(&path, b"{ not json").unwrap();
    assert_eq!(
        DetectorConfig::load_or_default(&path),
        DetectorConfig::default()
    );
}

#[test]
fn gc_drops_stale_per_connection_state() {
    // Regression for bug #1: per-connection maps used to grow
    // unboundedly because there was no idle expiry.
    use std::time::Duration;
    let mut fold = AntiPatternsFold::default();
    // Seed state for connection 42 by absorbing a Produce frame.
    let f = frame("seed", "t", 42, 9092);
    fold.absorb(&f, Some(&produce(1, 1, Some(0), Some(-1), false)));
    assert!(fold.per_connection.contains_key(&42));
    assert!(fold.last_seen.contains_key(&42));
    // Backdate last-seen well past the idle expiry, then run the GC
    // sweep with a synthetic `now`.
    let now = std::time::Instant::now();
    fold.last_seen
        .insert(42, now.checked_sub(Duration::from_hours(1)).unwrap());
    fold.gc_idle_connections(now);
    assert!(!fold.per_connection.contains_key(&42));
    assert!(!fold.produce_codec.contains_key(&42));
    assert!(!fold.produce_shape.contains_key(&42));
    assert!(!fold.last_seen.contains_key(&42));
}

#[test]
fn hung_request_appears_at_timeout_and_response_clears_it() {
    let cfg = DetectorConfig {
        hung_request_timeout_ms: 0,
        ..DetectorConfig::default()
    };
    let mut fold = AntiPatternsFold::new(cfg);
    let mut request = frame("req", "2026-05-19T10:00:00Z", 77, 9092);
    request.corr_id = 123;
    fold.absorb(&request, Some(&produce(1, 1, Some(1), Some(9), false)));
    assert!(fold
        .snapshot()
        .detections
        .iter()
        .any(|d| d.kind == AntiPatternKind::HungRequests));

    let mut response = frame("resp", "2026-05-19T10:00:01Z", 77, 9092);
    response.direction = ProtoDirection::Recv;
    response.corr_id = 123;
    fold.absorb(&response, None);
    assert!(fold
        .snapshot()
        .detections
        .iter()
        .all(|d| d.kind != AntiPatternKind::HungRequests));
}

#[test]
fn in_flight_thresholds_have_a_clean_boundary() {
    let cfg = DetectorConfig {
        in_flight_saturation_threshold: 3,
        idempotent_produce_in_flight_threshold: 2,
        hung_request_timeout_ms: u64::MAX,
        ..DetectorConfig::default()
    };
    let mut fold = AntiPatternsFold::new(cfg);
    for corr_id in 1..=2 {
        let mut request = frame(&format!("req-{corr_id}"), "t", 5, 9092);
        request.corr_id = corr_id;
        fold.absorb(&request, Some(&produce(1, 1, Some(1), Some(42), false)));
    }
    assert!(fold.snapshot().detections.iter().all(|d| {
        !matches!(
            d.kind,
            AntiPatternKind::InFlightSaturation | AntiPatternKind::ExcessiveIdempotentInFlight
        )
    }));
    let mut third = frame("req-3", "t", 5, 9092);
    third.corr_id = 3;
    fold.absorb(&third, Some(&produce(1, 1, Some(1), Some(42), false)));
    let snapshot = fold.snapshot();
    assert!(snapshot
        .detections
        .iter()
        .any(|d| d.kind == AntiPatternKind::InFlightSaturation));
    assert!(snapshot
        .detections
        .iter()
        .any(|d| d.kind == AntiPatternKind::ExcessiveIdempotentInFlight));
}

#[test]
fn read_uncommitted_requires_transactional_traffic() {
    let mut fold = AntiPatternsFold::default();
    let fetch = FrameSummary::FetchRequest {
        topics: vec!["orders".into()],
        min_bytes: 1,
        max_wait_ms: 500,
        isolation_level: 0,
        session_id: 0,
        session_epoch: 0,
    };
    let consumer = frame("fetch", "t", 1, 9092);
    fold.absorb(&consumer, Some(&fetch));
    assert!(fold
        .snapshot()
        .detections
        .iter()
        .all(|d| d.kind != AntiPatternKind::ReadUncommittedTransactional));
    let producer = frame("produce", "t", 2, 9092);
    fold.absorb(&producer, Some(&produce(1, -1, Some(1), Some(42), true)));
    assert!(fold
        .snapshot()
        .detections
        .iter()
        .any(|d| d.kind == AntiPatternKind::ReadUncommittedTransactional));
}

#[test]
fn partition_skew_fires_only_after_sample_and_ratio_thresholds() {
    let cfg = DetectorConfig {
        partition_skew_min_bytes: 100,
        partition_skew_min_samples: 4,
        partition_skew_ratio: 0.80,
        ..DetectorConfig::default()
    };
    let mut fold = AntiPatternsFold::new(cfg);
    let mut summary = produce(1, 1, Some(1), Some(42), false);
    let FrameSummary::ProduceRequest {
        ref mut partition_bytes,
        ..
    } = summary
    else {
        unreachable!()
    };
    *partition_bytes = vec![
        PartitionBytes {
            topic: "orders".into(),
            partition: 0,
            bytes: 90,
        },
        PartitionBytes {
            topic: "orders".into(),
            partition: 1,
            bytes: 10,
        },
    ];
    let f = frame("skew", "t", 3, 9092);
    fold.absorb(&f, Some(&summary));
    assert!(fold
        .snapshot()
        .detections
        .iter()
        .all(|d| d.kind != AntiPatternKind::PartitionSkew));
    fold.absorb(&f, Some(&summary));
    assert!(fold
        .snapshot()
        .detections
        .iter()
        .any(|d| d.kind == AntiPatternKind::PartitionSkew));
}

#[test]
fn retry_storm_fires_on_threshold_not_single_error() {
    let cfg = DetectorConfig {
        retry_storm_threshold: 3,
        ..DetectorConfig::default()
    };
    let mut fold = AntiPatternsFold::new(cfg);
    let response = FrameSummary::ProduceResponse {
        errors: vec![ProducePartitionError {
            topic: "orders".into(),
            partition: 0,
            error_code: 6,
            current_leader_id: None,
        }],
        throttle_time_ms: 0,
    };
    let mut f = frame("retry", "t", 4, 9092);
    f.direction = ProtoDirection::Recv;
    for _ in 0..2 {
        fold.absorb(&f, Some(&response));
    }
    assert!(fold
        .snapshot()
        .detections
        .iter()
        .all(|d| d.kind != AntiPatternKind::RetryStorm));
    fold.absorb(&f, Some(&response));
    assert!(fold
        .snapshot()
        .detections
        .iter()
        .any(|d| d.kind == AntiPatternKind::RetryStorm));
}

#[test]
fn detections_name_the_client_ids_of_their_connections() {
    let mut fold = AntiPatternsFold::default();
    let mut req = frame("p", "t", 5, 9092);
    req.client_id = Some("orders-svc".into());
    fold.absorb(&req, Some(&produce(50, 0, Some(1), Some(7), false)));
    // A response carries no client.id; the connection does.
    let mut resp = frame("r", "t", 5, 9092);
    resp.direction = ProtoDirection::Recv;
    fold.absorb(
        &resp,
        Some(&FrameSummary::ProduceResponse {
            errors: vec![ProducePartitionError {
                topic: "orders".into(),
                partition: 0,
                error_code: 10,
                current_leader_id: None,
            }],
            throttle_time_ms: 0,
        }),
    );
    let snap = fold.snapshot();
    for kind in [
        AntiPatternKind::Acks0,
        AntiPatternKind::MessageTooLargeRejected,
    ] {
        let det = snap.detections.iter().find(|d| d.kind == kind).unwrap();
        assert_eq!(det.client_ids, vec!["orders-svc".to_owned()], "{kind:?}");
    }
}

#[test]
fn group_detection_lists_distinct_client_ids_capped() {
    let mut fold = AntiPatternsFold::new(DetectorConfig {
        overcommit_min_samples: 1,
        ..DetectorConfig::default()
    });
    for conn in 0..12 {
        for _ in 0..2 {
            let mut f = frame("c", "t", conn, 9092);
            f.client_id = Some(format!("consumer-g-{}", conn % 10));
            fold.absorb(
                &f,
                Some(&FrameSummary::OffsetCommitRequest {
                    group_id: "g".into(),
                    member_id: "m".into(),
                    topics: vec!["t".into()],
                }),
            );
        }
    }
    let det = fold
        .snapshot()
        .detections
        .into_iter()
        .find(|d| d.kind == AntiPatternKind::Overcommit)
        .unwrap();
    assert_eq!(det.client_ids.len(), 8);
    let unique: std::collections::HashSet<&String> = det.client_ids.iter().collect();
    assert_eq!(unique.len(), 8);
}

fn join_req(group: &str, member: &str, protocols: &[&str]) -> FrameSummary {
    FrameSummary::JoinGroupRequest {
        group_id: group.into(),
        member_id: member.into(),
        protocol_type: "consumer".into(),
        protocols: protocols.iter().map(|p| (*p).to_owned()).collect(),
    }
}

#[test]
fn leave_group_poll_timeout_flags_the_slow_consumer() {
    let mut fold = AntiPatternsFold::default();
    let leave = |reason: &str| FrameSummary::LeaveGroupRequest {
        group_id: "orders".into(),
        reasons: vec![reason.into()],
    };
    fold.absorb(
        &frame("l1", "t", 4, 9092),
        Some(&leave("the consumer is being closed")),
    );
    assert!(fold.snapshot().detections.is_empty());
    fold.absorb(
        &frame("l2", "t", 4, 9092),
        Some(&leave("consumer poll timeout has expired.")),
    );
    let det = fold
        .snapshot()
        .detections
        .into_iter()
        .find(|d| d.kind == AntiPatternKind::SlowConsumerPollStall)
        .expect("poll timeout");
    assert_eq!(det.scope, "group=orders");
    assert_eq!(det.severity, Severity::Warn);
    assert!(
        det.detail.contains("max.poll.interval.ms"),
        "{}",
        det.detail
    );
}

#[test]
fn a_join_with_its_member_id_handshake_counts_once() {
    // Three rebalances of one v4+ member: six JoinGroup requests.
    let mut fold = AntiPatternsFold::default();
    for i in 0..3 {
        fold.absorb(
            &frame(&format!("a{i}"), "t", 1, 9092),
            Some(&join_req("g", "", &["range"])),
        );
        fold.absorb(
            &frame(&format!("b{i}"), "t", 1, 9092),
            Some(&join_req("g", "m-1", &["range"])),
        );
    }
    assert!(fold
        .snapshot()
        .detections
        .iter()
        .all(|d| d.kind != AntiPatternKind::RebalanceLoop));
    // Two more rebalances reach the threshold of five.
    for i in 3..5 {
        fold.absorb(
            &frame(&format!("a{i}"), "t", 1, 9092),
            Some(&join_req("g", "", &["range"])),
        );
        fold.absorb(
            &frame(&format!("b{i}"), "t", 1, 9092),
            Some(&join_req("g", "m-1", &["range"])),
        );
    }
    assert!(fold
        .snapshot()
        .detections
        .iter()
        .any(|d| d.kind == AntiPatternKind::RebalanceLoop));
}

#[test]
fn cooperative_sticky_churn_ignores_the_default_range_first_list() {
    let mut fold = AntiPatternsFold::default();
    for i in 0..6 {
        fold.absorb(
            &frame(&format!("j{i}"), "t", 1, 9092),
            Some(&join_req("g", "m", &["range", "cooperative-sticky"])),
        );
    }
    assert!(fold
        .snapshot()
        .detections
        .iter()
        .all(|d| d.kind != AntiPatternKind::CooperativeStickyChurn));
}

fn oor_fetch(topic: &str) -> FrameSummary {
    FrameSummary::FetchResponse {
        error_code: 0,
        session_id: 0,
        throttle_time_ms: 0,
        response_size: 0,
        errors: vec![TopicPartitionError {
            topic: topic.into(),
            partition: 0,
            error_code: 1,
        }],
    }
}

fn recv(id: &str, conn: i32) -> ProtoFrame {
    let mut f = frame(id, "t", conn, 9092);
    f.direction = ProtoDirection::Recv;
    f
}

fn reset(fold: &mut AntiPatternsFold, timestamp: i64, offset: i64) {
    fold.absorb(
        &frame("lo", "t", 9, 9092),
        Some(&FrameSummary::ListOffsetsRequest {
            partitions: vec![crate::proto_summary::ListOffsetsQuery {
                topic: "orders".into(),
                partition: 0,
                timestamp,
            }],
        }),
    );
    fold.absorb(
        &recv("lor", 9),
        Some(&FrameSummary::ListOffsetsResponse {
            partitions: vec![crate::proto_summary::ListOffsetsAnswer {
                topic: "orders".into(),
                partition: 0,
                error_code: 0,
                offset,
            }],
        }),
    );
}

#[test]
fn a_single_offset_out_of_range_is_noted_and_its_reset_to_latest_flagged() {
    let mut fold = AntiPatternsFold::default();
    // Fetch v13+ names the topic by id; Metadata maps it back.
    fold.absorb(
        &recv("md", 9),
        Some(&FrameSummary::MetadataResponse {
            topics: vec!["orders".into()],
            brokers: 1,
            leaders: vec![],
            brokers_map: vec![],
            throttle_time_ms: 0,
            topic_ids: vec![("8f1c-orders-id".into(), "orders".into())],
        }),
    );
    fold.absorb(&recv("f", 9), Some(&oor_fetch("8f1c-orders-id")));
    let det = fold
        .snapshot()
        .detections
        .into_iter()
        .find(|d| d.kind == AntiPatternKind::OffsetOutOfRangeOnFetch)
        .unwrap();
    assert_eq!(det.scope, "orders:0");
    assert_eq!(det.severity, Severity::Note);

    reset(&mut fold, -1, 61);
    let det = fold
        .snapshot()
        .detections
        .into_iter()
        .find(|d| d.kind == AntiPatternKind::OffsetOutOfRangeOnFetch)
        .unwrap();
    assert_eq!(det.severity, Severity::Warn);
    assert!(det.title.contains("latest"), "{}", det.title);
    assert!(det.detail.contains("offset 61"), "{}", det.detail);
}

#[test]
fn a_reset_to_earliest_stays_a_note() {
    let mut fold = AntiPatternsFold::default();
    fold.absorb(&recv("f", 9), Some(&oor_fetch("orders")));
    reset(&mut fold, -2, 51);
    let det = fold
        .snapshot()
        .detections
        .into_iter()
        .find(|d| d.kind == AntiPatternKind::OffsetOutOfRangeOnFetch)
        .unwrap();
    assert_eq!(det.severity, Severity::Note);
    assert!(det.title.contains("earliest"), "{}", det.title);
}

// ---------- Group detectors count per member, not per group ----------
//
// A member is its coordinator connection. One rebalance makes every
// member of the group send a JoinGroup, so a per-group count grows with
// the size of the group, not with the number of rebalances.

fn detection(
    fold: &AntiPatternsFold,
    kind: AntiPatternKind,
) -> Option<crate::anti_patterns::Detection> {
    fold.snapshot()
        .detections
        .into_iter()
        .find(|d| d.kind == kind)
}

fn join_at(fold: &mut AntiPatternsFold, conn: i32, member: &str, protocols: &[&str], now: Instant) {
    let protocols: Vec<String> = protocols.iter().map(|p| (*p).to_owned()).collect();
    fold.client_ids.insert(conn, format!("consumer-{conn}"));
    let f = frame("jg", "t", conn, 9092);
    fold.on_join_group_request(&f, "g", member, "consumer", &protocols, now);
}

fn find_coordinator_at(fold: &mut AntiPatternsFold, conn: i32, now: Instant) {
    fold.client_ids.insert(conn, format!("consumer-{conn}"));
    let f = frame("fc", "t", conn, 9092);
    fold.on_find_coordinator_request(&f, &["g".to_owned()], now);
}

#[test]
fn one_rebalance_of_a_five_member_group_is_not_a_rebalance_loop() {
    // Five consumers of the same group start together. Each one joins
    // once (JoinGroup v4+: empty member id, then the id it was given).
    // One generation, one rebalance.
    let mut fold = AntiPatternsFold::default();
    for conn in 1..=5 {
        fold.absorb(
            &frame(&format!("a{conn}"), "t", conn, 9092),
            Some(&join_req("g", "", &["range"])),
        );
        fold.absorb(
            &frame(&format!("b{conn}"), "t", conn, 9092),
            Some(&join_req("g", &format!("m-{conn}"), &["range"])),
        );
    }
    let det = detection(&fold, AntiPatternKind::RebalanceLoop);
    assert!(det.is_none(), "one rebalance flagged as a loop: {det:?}");
}

#[test]
fn rebalance_loop_needs_five_joins_of_the_same_member() {
    // Two members, four rebalances: eight JoinGroup on the group, four
    // per member. One short of the threshold of five.
    let mut fold = AntiPatternsFold::default();
    let t0 = Instant::now();
    for i in 0..4 {
        let now = t0 + Duration::from_secs(i);
        join_at(&mut fold, 1, "m-1", &["range"], now);
        join_at(&mut fold, 2, "m-2", &["range"], now);
    }
    let det = detection(&fold, AntiPatternKind::RebalanceLoop);
    assert!(det.is_none(), "four joins per member: {det:?}");
    // Member 1 joins a fifth time.
    join_at(&mut fold, 1, "m-1", &["range"], t0 + Duration::from_secs(4));
    let det = detection(&fold, AntiPatternKind::RebalanceLoop).expect("five joins of one member");
    assert_eq!(det.scope, "group=g");
    assert_eq!(det.client_ids, vec!["consumer-1".to_owned()]);
    assert!(
        det.detail.starts_with("5 JoinGroup in 4 s"),
        "{}",
        det.detail
    );
    assert!(
        det.detail.contains("same member (conn 1)"),
        "{}",
        det.detail
    );
}

#[test]
fn rebalance_loop_forgets_joins_older_than_the_window() {
    let mut fold = AntiPatternsFold::default();
    let t0 = Instant::now();
    for i in 0..4 {
        join_at(&mut fold, 1, "m-1", &["range"], t0 + Duration::from_secs(i));
    }
    // The fifth join comes after the first four left the 60 s window.
    let later = t0 + Duration::from_secs(70);
    join_at(&mut fold, 1, "m-1", &["range"], later);
    assert!(detection(&fold, AntiPatternKind::RebalanceLoop).is_none());
    // Four more inside the window: five again.
    for i in 1..=4 {
        join_at(
            &mut fold,
            1,
            "m-1",
            &["range"],
            later + Duration::from_secs(i),
        );
    }
    assert!(detection(&fold, AntiPatternKind::RebalanceLoop).is_some());
}

#[test]
fn adding_one_member_to_a_cooperative_group_is_not_churn() {
    // KIP-429: with the cooperative protocol a membership change takes
    // two consecutive rebalances (revoke, then assign). Member B joins a
    // group that member A already owns.
    let mut fold = AntiPatternsFold::default();
    let coop = ["cooperative-sticky"];
    // Rebalance 1: B joins (v4+ pair), A rejoins.
    fold.absorb(&frame("b0", "t", 2, 9092), Some(&join_req("g", "", &coop)));
    fold.absorb(&frame("b1", "t", 2, 9092), Some(&join_req("g", "B", &coop)));
    fold.absorb(&frame("a1", "t", 1, 9092), Some(&join_req("g", "A", &coop)));
    // Rebalance 2: A revoked the partitions that move and rejoins; B follows.
    fold.absorb(&frame("a2", "t", 1, 9092), Some(&join_req("g", "A", &coop)));
    fold.absorb(&frame("b2", "t", 2, 9092), Some(&join_req("g", "B", &coop)));
    let det = detection(&fold, AntiPatternKind::CooperativeStickyChurn);
    assert!(det.is_none(), "one scale-up flagged as churn: {det:?}");
}

#[test]
fn cooperative_sticky_churn_needs_four_joins_of_the_same_member() {
    let mut fold = AntiPatternsFold::default();
    let coop = ["cooperative-sticky"];
    let t0 = Instant::now();
    for i in 0..3 {
        let now = t0 + Duration::from_secs(i);
        join_at(&mut fold, 1, "A", &coop, now);
        join_at(&mut fold, 2, "B", &coop, now);
    }
    let det = detection(&fold, AntiPatternKind::CooperativeStickyChurn);
    assert!(det.is_none(), "three joins per member: {det:?}");
    join_at(&mut fold, 1, "A", &coop, t0 + Duration::from_secs(3));
    let det = detection(&fold, AntiPatternKind::CooperativeStickyChurn)
        .expect("four joins of one member");
    assert_eq!(det.scope, "group=g");
    assert_eq!(det.client_ids, vec!["consumer-1".to_owned()]);
    assert!(det.detail.starts_with("4 JoinGroup"), "{}", det.detail);
    assert!(
        det.detail.contains("same member (conn 1)"),
        "{}",
        det.detail
    );
}

#[test]
fn cooperative_sticky_churn_forgets_joins_older_than_the_window() {
    let mut fold = AntiPatternsFold::default();
    let coop = ["cooperative-sticky"];
    let t0 = Instant::now();
    for i in 0..3 {
        join_at(&mut fold, 1, "A", &coop, t0 + Duration::from_secs(i));
    }
    join_at(&mut fold, 1, "A", &coop, t0 + Duration::from_secs(70));
    assert!(detection(&fold, AntiPatternKind::CooperativeStickyChurn).is_none());
}

#[test]
fn four_members_looking_up_their_coordinator_once_is_not_churn() {
    let mut fold = AntiPatternsFold::default();
    for conn in 1..=4 {
        fold.absorb(
            &frame(&format!("fc{conn}"), "t", conn, 9092),
            Some(&FrameSummary::FindCoordinatorRequest {
                keys: vec!["g".into()],
            }),
        );
    }
    let det = detection(&fold, AntiPatternKind::CoordinatorChurn);
    assert!(det.is_none(), "{det:?}");
}

#[test]
fn coordinator_churn_needs_four_lookups_on_the_same_connection() {
    let mut fold = AntiPatternsFold::default();
    let t0 = Instant::now();
    for i in 0..3 {
        let now = t0 + Duration::from_secs(i);
        find_coordinator_at(&mut fold, 1, now);
        find_coordinator_at(&mut fold, 2, now);
    }
    let det = detection(&fold, AntiPatternKind::CoordinatorChurn);
    assert!(det.is_none(), "three lookups per connection: {det:?}");
    find_coordinator_at(&mut fold, 1, t0 + Duration::from_secs(3));
    let det = detection(&fold, AntiPatternKind::CoordinatorChurn)
        .expect("four lookups on one connection");
    assert_eq!(det.scope, "key=g");
    assert_eq!(det.client_ids, vec!["consumer-1".to_owned()]);
    assert!(
        det.detail.starts_with("4 FindCoordinatorRequest"),
        "{}",
        det.detail
    );
    assert!(det.detail.contains("on conn 1"), "{}", det.detail);
}

#[test]
fn coordinator_churn_forgets_lookups_older_than_the_window() {
    let mut fold = AntiPatternsFold::default();
    let t0 = Instant::now();
    for i in 0..3 {
        find_coordinator_at(&mut fold, 1, t0 + Duration::from_secs(i));
    }
    find_coordinator_at(&mut fold, 1, t0 + Duration::from_secs(70));
    assert!(detection(&fold, AntiPatternKind::CoordinatorChurn).is_none());
}

#[test]
fn gc_drops_member_windows_with_their_connection() {
    let mut fold = AntiPatternsFold::default();
    let now = Instant::now();
    join_at(&mut fold, 42, "m", &["cooperative-sticky"], now);
    find_coordinator_at(&mut fold, 42, now);
    assert_eq!(fold.joins_per_member.len(), 1);
    assert_eq!(fold.cooperative_sticky_joins.len(), 1);
    assert_eq!(fold.coordinator_requests.len(), 1);
    fold.last_seen
        .insert(42, now.checked_sub(Duration::from_hours(1)).unwrap());
    fold.gc_idle_connections(now);
    assert!(fold.joins_per_member.is_empty());
    assert!(fold.cooperative_sticky_joins.is_empty());
    assert!(fold.coordinator_requests.is_empty());
}

// ---------- Poll stall is judged beyond the long poll ----------

#[test]
fn long_poll_of_max_wait_ms_is_not_a_poll_stall() {
    // An idle topic, a consumer whose Fetch carries max_wait_ms=10000
    // (fetch.max.wait.ms=10000). The broker holds each Fetch for 10 s,
    // the client sends the next one as soon as the answer lands:
    // consecutive FetchRequests are ~10.02 s apart with no stall at all.
    let mut fold = AntiPatternsFold::default();
    let f = frame("fr", "t", 7, 9092);
    let t0 = Instant::now();
    for i in 0..8u64 {
        fold.on_fetch_request(&f, 1, 10_000, t0 + Duration::from_millis(i * 10_020));
    }
    let det = detection(&fold, AntiPatternKind::SlowConsumerPollStall);
    assert!(det.is_none(), "long poll flagged as a stall: {det:?}");
}

#[test]
fn poll_stall_gap_is_measured_beyond_the_long_poll() {
    for (max_wait_ms, quiet_ms, stalled_ms, shown) in [
        // Defaults: 500 ms long poll, 10 s stall gap.
        (500, 10_499, 10_500, "10.5s"),
        // A 10 s long poll moves the bar to 20 s between two requests.
        (10_000, 19_999, 20_000, "20.0s"),
    ] {
        let mut fold = AntiPatternsFold::default();
        let f = frame("fr", "t", 7, 9092);
        let t0 = Instant::now();
        // Established cadence.
        fold.on_fetch_request(&f, 1, max_wait_ms, t0);
        fold.on_fetch_request(&f, 1, max_wait_ms, t0 + Duration::from_millis(100));
        let third = t0 + Duration::from_millis(200);
        fold.on_fetch_request(&f, 1, max_wait_ms, third);
        // One millisecond short of long poll + stall gap.
        let fourth = third + Duration::from_millis(quiet_ms);
        fold.on_fetch_request(&f, 1, max_wait_ms, fourth);
        let det = detection(&fold, AntiPatternKind::SlowConsumerPollStall);
        assert!(det.is_none(), "max_wait_ms={max_wait_ms}: {det:?}");
        // Exactly long poll + stall gap.
        fold.on_fetch_request(
            &f,
            1,
            max_wait_ms,
            fourth + Duration::from_millis(stalled_ms),
        );
        let det = detection(&fold, AntiPatternKind::SlowConsumerPollStall)
            .expect("a gap of long poll + stall gap is a stall");
        assert!(det.detail.contains(shown), "{}", det.detail);
        assert!(
            det.detail.contains(&format!("max_wait_ms={max_wait_ms}")),
            "{}",
            det.detail
        );
    }
}

#[test]
fn poll_stall_cadence_expires_with_its_connection() {
    let mut fold = AntiPatternsFold::default();
    let f = frame("fr", "t", 7, 9092);
    let t0 = Instant::now();
    for i in 0..4u64 {
        fold.on_fetch_request(&f, 1, 500, t0 + Duration::from_millis(i * 500));
    }
    // The connection goes idle past the expiry and is swept.
    let later = t0 + Duration::from_hours(1);
    fold.last_seen.insert(7, t0);
    fold.gc_idle_connections(later);
    assert!(!fold.fetch_poll.contains_key(&7));
    // Its next Fetch starts a new cadence instead of closing a 1 h gap.
    fold.on_fetch_request(&f, 1, 500, later);
    assert!(detection(&fold, AntiPatternKind::SlowConsumerPollStall).is_none());
}

// ---------- Hung requests expire with their connection ----------

fn heartbeat_pair(fold: &mut AntiPatternsFold, conn: i32, corr: i32) {
    let mut req = frame("hb", "t", conn, 9092);
    req.api_key = 12;
    req.api_name = "HeartbeatRequest".into();
    req.corr_id = corr;
    fold.absorb(
        &req,
        Some(&FrameSummary::HeartbeatRequest {
            group_id: "other".into(),
            member_id: "m".into(),
            generation_id: 1,
        }),
    );
    let mut resp = recv("hbr", conn);
    resp.api_key = 12;
    resp.api_name = "HeartbeatResponse".into();
    resp.corr_id = corr;
    fold.absorb(
        &resp,
        Some(&FrameSummary::HeartbeatResponse {
            error_code: 0,
            throttle_time_ms: 0,
        }),
    );
}

/// A long-poll Fetch sent on `conn` and never answered.
fn unanswered_fetch(fold: &mut AntiPatternsFold, conn: i32, corr: i32) {
    let mut req = frame("fetch", "2026-05-19T10:00:00Z", conn, 9092);
    req.api_key = 1;
    req.api_name = "FetchRequest".into();
    req.corr_id = corr;
    fold.absorb(
        &req,
        Some(&FrameSummary::FetchRequest {
            topics: vec!["orders".into()],
            min_bytes: 1,
            max_wait_ms: 500,
            isolation_level: 1,
            session_id: 0,
            session_epoch: 0,
        }),
    );
}

/// Move the request and the last frame of its connection `age` back.
fn age_connection(fold: &mut AntiPatternsFold, conn: i32, corr: i32, age: Duration) {
    let then = Instant::now().checked_sub(age).unwrap();
    fold.in_flight_requests
        .get_mut(&(conn, corr))
        .unwrap()
        .started = then;
    fold.last_seen.insert(conn, then);
}

#[test]
fn request_of_a_connection_idle_past_expiry_is_not_reported_hung() {
    // A consumer is killed while its long-poll Fetch is in flight: the
    // connection closes, no response will ever come.
    let mut fold = AntiPatternsFold::default();
    unanswered_fetch(&mut fold, 5, 9);
    // One hour later: six times CONNECTION_IDLE_EXPIRY.
    age_connection(&mut fold, 5, 9, Duration::from_hours(1));
    // Another client is still talking, too few frames for a GC sweep.
    for corr in 0..50 {
        heartbeat_pair(&mut fold, 6, corr);
    }
    let det = detection(&fold, AntiPatternKind::HungRequests);
    assert!(
        det.is_none(),
        "connection idle for 1 h still reported: {det:?}"
    );
}

#[test]
fn hung_request_is_reported_until_its_connection_expires() {
    use crate::anti_patterns::state::CONNECTION_IDLE_EXPIRY;
    let margin = Duration::from_secs(10);
    // Idle for just under the expiry: still a hung request.
    let mut fold = AntiPatternsFold::default();
    unanswered_fetch(&mut fold, 5, 9);
    age_connection(
        &mut fold,
        5,
        9,
        CONNECTION_IDLE_EXPIRY.saturating_sub(margin),
    );
    let det = detection(&fold, AntiPatternKind::HungRequests).expect("hung before the expiry");
    assert_eq!(det.scope, "conn=5");
    // Idle for just over it: the connection is as good as gone.
    let mut fold = AntiPatternsFold::default();
    unanswered_fetch(&mut fold, 5, 9);
    age_connection(&mut fold, 5, 9, CONNECTION_IDLE_EXPIRY + margin);
    let det = detection(&fold, AntiPatternKind::HungRequests);
    assert!(det.is_none(), "{det:?}");
}

#[test]
fn hung_request_on_a_connection_still_talking_is_reported() {
    // The Fetch has waited an hour, but the connection carries other
    // traffic: it is alive and the request is hung for good.
    let mut fold = AntiPatternsFold::default();
    unanswered_fetch(&mut fold, 5, 9);
    age_connection(&mut fold, 5, 9, Duration::from_hours(1));
    heartbeat_pair(&mut fold, 5, 10);
    let det = detection(&fold, AntiPatternKind::HungRequests).expect("hung on a live connection");
    assert_eq!(det.scope, "conn=5");
    assert_eq!(det.occurrences, 1);
}

#[test]
fn hung_request_without_a_decoded_frame_expires_from_its_own_send_time() {
    // A frame with no summary never touches `last_seen`: the request's
    // own send time is the connection's last sign of life.
    let mut fold = AntiPatternsFold::default();
    let mut req = frame("req", "t", 5, 9092);
    req.corr_id = 9;
    fold.absorb(&req, None);
    assert!(!fold.last_seen.contains_key(&5));
    let now = Instant::now();
    fold.in_flight_requests.get_mut(&(5, 9)).unwrap().started =
        now.checked_sub(Duration::from_secs(31)).unwrap();
    assert!(detection(&fold, AntiPatternKind::HungRequests).is_some());
    fold.in_flight_requests.get_mut(&(5, 9)).unwrap().started =
        now.checked_sub(Duration::from_hours(1)).unwrap();
    assert!(detection(&fold, AntiPatternKind::HungRequests).is_none());
}

// ---------- Detection rows and rolling windows are bounded ----------

fn acks0_on(fold: &mut AntiPatternsFold, conn: usize) {
    let conn = i32::try_from(conn).unwrap();
    fold.absorb(
        &frame("p", "t", conn, 9092),
        Some(&produce(1, 0, Some(0), Some(-1), false)),
    );
}

fn scopes(fold: &AntiPatternsFold) -> std::collections::HashSet<String> {
    fold.snapshot()
        .detections
        .into_iter()
        .map(|d| d.scope)
        .collect()
}

#[test]
fn detection_rows_are_capped_and_the_oldest_go_first() {
    use crate::anti_patterns::state::MAX_DETECTIONS;
    // The producer-per-record shape with acks=0: one new connection per
    // record, one finding row per connection.
    let mut fold = AntiPatternsFold::default();
    for conn in 0..MAX_DETECTIONS {
        acks0_on(&mut fold, conn);
    }
    // At the cap: nothing lost yet.
    let rows = scopes(&fold);
    assert_eq!(rows.len(), MAX_DETECTIONS);
    assert!(rows.contains("conn=0"));
    // One row over: the oldest row makes room.
    acks0_on(&mut fold, MAX_DETECTIONS);
    let rows = scopes(&fold);
    assert_eq!(rows.len(), MAX_DETECTIONS);
    assert!(!rows.contains("conn=0"));
    assert!(rows.contains("conn=1"));
    assert!(rows.contains(&format!("conn={MAX_DETECTIONS}")));
    // 500 more connections: still capped, oldest first.
    for conn in MAX_DETECTIONS + 1..=MAX_DETECTIONS + 500 {
        acks0_on(&mut fold, conn);
    }
    let rows = scopes(&fold);
    assert_eq!(rows.len(), MAX_DETECTIONS);
    assert!(!rows.contains("conn=500"));
    assert!(rows.contains("conn=501"));
    assert!(rows.contains(&format!("conn={}", MAX_DETECTIONS + 500)));
}

#[test]
fn a_refreshed_detection_row_outlives_rows_raised_after_it() {
    use crate::anti_patterns::state::MAX_DETECTIONS;
    let mut fold = AntiPatternsFold::default();
    for conn in 0..MAX_DETECTIONS {
        acks0_on(&mut fold, conn);
    }
    // The first connection is still producing: its row is the freshest.
    acks0_on(&mut fold, 0);
    acks0_on(&mut fold, MAX_DETECTIONS);
    let rows = scopes(&fold);
    assert_eq!(rows.len(), MAX_DETECTIONS);
    assert!(rows.contains("conn=0"));
    assert!(!rows.contains("conn=1"));
}

#[test]
fn gc_drops_windows_whose_samples_left_the_rolling_window() {
    let mut fold = AntiPatternsFold::default();
    let f = frame("f", "t", 1, 9092);
    let t0 = Instant::now();
    // Group-, partition- and listener-keyed windows: nothing expires
    // them with a connection.
    fold.on_offset_commit(&f, "g-old", t0);
    fold.on_fetch_response(
        &f,
        0,
        0,
        &[TopicPartitionError {
            topic: "orders".into(),
            partition: 0,
            error_code: 1,
        }],
        t0,
    );
    fold.on_find_coordinator_request(&f, &["g-old".to_owned()], t0);
    // A group that committed 50 s later is still inside the window.
    fold.on_offset_commit(&f, "g-live", t0 + Duration::from_secs(50));
    assert_eq!(fold.commits_per_group.len(), 2);
    assert_eq!(fold.oor_per_partition.len(), 1);
    assert_eq!(fold.coordinator_requests.len(), 1);

    // The connection itself is alive: only the 60 s window has passed.
    fold.last_seen.insert(1, t0 + Duration::from_secs(61));
    fold.gc_idle_connections(t0 + Duration::from_secs(61));
    assert!(!fold.commits_per_group.contains_key("g-old"));
    assert!(fold.oor_per_partition.is_empty());
    assert!(fold.coordinator_requests.is_empty());
    assert_eq!(fold.commits_per_group["g-live"].len(), 1);
}

#[test]
fn gc_keeps_the_samples_still_inside_the_rolling_window() {
    // Three coordinator lookups, a sweep, then a fourth inside the same
    // 60 s: the sweep must not have forgotten the first three.
    let mut fold = AntiPatternsFold::default();
    let t0 = Instant::now();
    for i in 0..3 {
        find_coordinator_at(&mut fold, 1, t0 + Duration::from_secs(i));
    }
    fold.last_seen.insert(1, t0 + Duration::from_secs(30));
    fold.gc_idle_connections(t0 + Duration::from_secs(30));
    find_coordinator_at(&mut fold, 1, t0 + Duration::from_secs(40));
    assert!(detection(&fold, AntiPatternKind::CoordinatorChurn).is_some());
}

// ---------- Fetch rate shown is the rate measured ----------

/// `count` Fetch round trips on conn 5, evenly spaced at `per_sec`.
fn fetch_round_trips(
    fold: &mut AntiPatternsFold,
    count: u64,
    per_sec: u64,
    min_bytes: i32,
    max_wait_ms: i32,
) {
    let f = frame("fr", "t", 5, 9092);
    let t0 = Instant::now();
    for i in 0..count {
        let t = t0 + Duration::from_nanos(i * 1_000_000_000 / per_sec);
        fold.on_fetch_request(&f, min_bytes, max_wait_ms, t);
        fold.on_fetch_response(&f, 0, 0, &[], t);
    }
}

/// The number a tight-fetch detail opens with, e.g. `21002 Fetch/s, …`.
fn shown_fetch_rate(fold: &AntiPatternsFold) -> f64 {
    let det = detection(fold, AntiPatternKind::TightFetchPolling).expect("tight fetch polling");
    let (rate, rest) = det.detail.split_once(' ').unwrap();
    assert!(rest.starts_with("Fetch/s"), "{}", det.detail);
    rate.parse().unwrap()
}

#[test]
fn fetch_busy_loop_detail_reports_the_measured_rate() {
    // CHANGELOG: a Java consumer with fetch.max.wait.ms=0 on an idle
    // topic sends about 21,000 Fetch a second. Three seconds of it.
    let mut fold = AntiPatternsFold::default();
    fetch_round_trips(&mut fold, 63_000, 21_000, 1, 0);
    let shown = shown_fetch_rate(&fold);
    assert!((shown - 21_000.0).abs() < 210.0, "{shown} Fetch/s shown");
    // Same for the note raised without a zero setting.
    let mut fold = AntiPatternsFold::default();
    fetch_round_trips(&mut fold, 63_000, 21_000, 1, 500);
    let shown = shown_fetch_rate(&fold);
    assert!((shown - 21_000.0).abs() < 210.0, "{shown} Fetch/s shown");
}

#[test]
fn fetch_rate_keeps_its_one_second_floor_until_the_sample_queue_is_full() {
    use crate::anti_patterns::state::RATE_QUEUE_CAP;
    let cap = u64::try_from(RATE_QUEUE_CAP).unwrap();
    // A burst of 30 Fetch in under 2 ms is 30 Fetch in the last second,
    // not 21,000 a second.
    let mut fold = AntiPatternsFold::default();
    fetch_round_trips(&mut fold, 30, 21_000, 1, 0);
    assert!((shown_fetch_rate(&fold) - 30.0).abs() < 0.5);
    // One sample short of the queue cap, nothing has been dropped yet:
    // the count over the last second is still exact.
    let mut fold = AntiPatternsFold::default();
    fetch_round_trips(&mut fold, cap - 1, 21_000, 1, 0);
    assert!((shown_fetch_rate(&fold) - 9_999.0).abs() < 0.5);
    // At the cap older samples start to fall out: only the real span of
    // what is left gives the rate.
    let mut fold = AntiPatternsFold::default();
    fetch_round_trips(&mut fold, cap, 21_000, 1, 0);
    assert!((shown_fetch_rate(&fold) - 21_000.0).abs() < 210.0);
}

// ---------- A repeated OFFSET_OUT_OF_RANGE stays a warning ----------

fn oor_at(fold: &mut AntiPatternsFold, now: Instant) {
    fold.on_fetch_response(
        &recv("f", 9),
        0,
        0,
        &[TopicPartitionError {
            topic: "orders".into(),
            partition: 0,
            error_code: 1,
        }],
        now,
    );
}

#[test]
fn repeated_out_of_range_stays_a_warn_after_a_reset_to_earliest() {
    // mod.rs: "Repeats are a Warn too". Three OFFSET_OUT_OF_RANGE on the
    // same partition, then one more reset to earliest.
    let mut fold = AntiPatternsFold::default();
    for i in 0..3 {
        fold.absorb(&recv(&format!("f{i}"), 9), Some(&oor_fetch("orders")));
    }
    assert_eq!(
        detection(&fold, AntiPatternKind::OffsetOutOfRangeOnFetch)
            .unwrap()
            .severity,
        Severity::Warn
    );
    reset(&mut fold, -2, 51);
    let det = detection(&fold, AntiPatternKind::OffsetOutOfRangeOnFetch).unwrap();
    assert_eq!(
        det.severity,
        Severity::Warn,
        "{} / {}",
        det.title,
        det.detail
    );
    assert!(det.title.contains("earliest"), "{}", det.title);
    assert!(
        det.detail.starts_with("3 OFFSET_OUT_OF_RANGE"),
        "{}",
        det.detail
    );
    assert!(det.detail.contains("offset 51"), "{}", det.detail);
}

#[test]
fn two_out_of_range_then_a_reset_to_earliest_is_still_a_note() {
    // One short of the threshold of three.
    let mut fold = AntiPatternsFold::default();
    for i in 0..2 {
        fold.absorb(&recv(&format!("f{i}"), 9), Some(&oor_fetch("orders")));
    }
    reset(&mut fold, -2, 51);
    let det = detection(&fold, AntiPatternKind::OffsetOutOfRangeOnFetch).unwrap();
    assert_eq!(det.severity, Severity::Note, "{}", det.detail);
}

#[test]
fn out_of_range_repeats_older_than_the_window_do_not_keep_the_warn() {
    let mut fold = AntiPatternsFold::default();
    let t0 = Instant::now();
    for i in 0..3 {
        oor_at(&mut fold, t0 + Duration::from_secs(i));
    }
    reset(&mut fold, -2, 51);
    assert_eq!(
        detection(&fold, AntiPatternKind::OffsetOutOfRangeOnFetch)
            .unwrap()
            .severity,
        Severity::Warn
    );
    // 70 s later the three repeats have left the 60 s window: a single
    // out-of-range fetch and its reset are a note again.
    oor_at(&mut fold, t0 + Duration::from_secs(70));
    reset(&mut fold, -2, 80);
    let det = detection(&fold, AntiPatternKind::OffsetOutOfRangeOnFetch).unwrap();
    assert_eq!(det.severity, Severity::Note, "{}", det.detail);
}

// ---------- Rebalance loop also counts generations ----------
//
// A consumer that crashes and restarts comes back on a new connection
// every time: no member sends five JoinGroup, yet the group goes through
// one generation after another. The generation is what a successful
// JoinGroupResponse carries.

fn join_response(error_code: i16, generation_id: i32) -> FrameSummary {
    FrameSummary::JoinGroupResponse {
        error_code,
        generation_id,
        member_id: "m".into(),
        throttle_time_ms: 0,
    }
}

/// One consumer start on `conn`: the v4+ JoinGroup pair, the
/// MEMBER_ID_REQUIRED answer to the first and the answer to the second.
fn consumer_start(fold: &mut AntiPatternsFold, conn: i32, error_code: i16, generation_id: i32) {
    let mut request = frame("jg", "t", conn, 9092);
    request.client_id = Some("orders-consumer".into());
    fold.absorb(&request, Some(&join_req("g", "", &["range"])));
    fold.absorb(&recv("jgr", conn), Some(&join_response(79, -1)));
    fold.absorb(&request, Some(&join_req("g", "m", &["range"])));
    fold.absorb(
        &recv("jgr", conn),
        Some(&join_response(error_code, generation_id)),
    );
}

#[test]
fn a_consumer_restarting_in_a_loop_is_a_rebalance_loop() {
    // Five restarts of a lone consumer: five connections, one JoinGroup
    // each, and the group one generation further every time.
    let mut fold = AntiPatternsFold::default();
    for restart in 0..5 {
        consumer_start(&mut fold, 10 + restart, 0, 11 + restart);
    }
    let det = detection(&fold, AntiPatternKind::RebalanceLoop)
        .expect("five generations in the window are a rebalance loop");
    assert_eq!(det.scope, "group=g");
    assert_eq!(det.severity, Severity::Warn);
    assert_eq!(det.client_ids, vec!["orders-consumer".to_owned()]);
}

#[test]
fn rebalance_loop_needs_five_generations() {
    let mut fold = AntiPatternsFold::default();
    for restart in 0..4 {
        consumer_start(&mut fold, 10 + restart, 0, 11 + restart);
    }
    let det = detection(&fold, AntiPatternKind::RebalanceLoop);
    assert!(det.is_none(), "four generations: {det:?}");
    consumer_start(&mut fold, 14, 0, 15);
    assert!(detection(&fold, AntiPatternKind::RebalanceLoop).is_some());
}

/// A member on `conn` joins at `now` and the group reaches `generation`.
fn join_answered_at(fold: &mut AntiPatternsFold, conn: i32, generation: i32, now: Instant) {
    let protocols = ["range".to_owned()];
    fold.on_join_group_request(
        &frame("jg", "t", conn, 9092),
        "g",
        "m",
        "consumer",
        &protocols,
        now,
    );
    fold.on_join_group_response(&recv("jgr", conn), 0, generation, now);
}

#[test]
fn five_members_starting_together_are_one_generation() {
    // Every member of one rebalance is answered with the same generation.
    let mut fold = AntiPatternsFold::default();
    for conn in 1..=5 {
        consumer_start(&mut fold, conn, 0, 1);
    }
    let det = detection(&fold, AntiPatternKind::RebalanceLoop);
    assert!(det.is_none(), "one generation: {det:?}");
    assert_eq!(fold.generations_per_group["g"].len(), 1);
}

#[test]
fn a_join_that_fails_reaches_no_generation() {
    // Five members, each answered MEMBER_ID_REQUIRED then
    // REBALANCE_IN_PROGRESS: whatever generation field the error answer
    // carries, the group reached none.
    let mut fold = AntiPatternsFold::default();
    for i in 0..5 {
        consumer_start(&mut fold, 10 + i, 27, 7 + i);
    }
    let det = detection(&fold, AntiPatternKind::RebalanceLoop);
    assert!(det.is_none(), "{det:?}");
    assert!(!fold.generations_per_group.contains_key("g"));
}

#[test]
fn a_join_answer_without_its_request_names_no_group() {
    // Capture started after the JoinGroup left, or its corr_id is not
    // the one waiting on that connection: the generation has no group.
    let mut fold = AntiPatternsFold::default();
    for generation in 1..=5 {
        fold.absorb(&recv("jgr", 3), Some(&join_response(0, generation)));
    }
    let mut request = frame("jg", "t", 4, 9092);
    request.corr_id = 7;
    fold.absorb(&request, Some(&join_req("g", "m", &["range"])));
    let mut answer = recv("jgr", 4);
    answer.corr_id = 6;
    fold.absorb(&answer, Some(&join_response(0, 9)));
    assert!(fold.generations_per_group.is_empty());
    // The answer to corr_id 7 is still expected.
    answer.corr_id = 7;
    fold.absorb(&answer, Some(&join_response(0, 9)));
    assert_eq!(fold.generations_per_group["g"].len(), 1);
    assert!(fold.join_requests.is_empty());
}

#[test]
fn a_generation_seen_again_counts_once() {
    // Several members and answers out of order: 3, 3, 4, 3, 4, 5, 5, 6
    // are four rebalances.
    let mut fold = AntiPatternsFold::default();
    let t0 = Instant::now();
    for (conn, generation) in [3, 3, 4, 3, 4, 5, 5, 6].into_iter().enumerate() {
        let conn = i32::try_from(conn).unwrap();
        join_answered_at(&mut fold, 10 + conn, generation, t0);
    }
    let det = detection(&fold, AntiPatternKind::RebalanceLoop);
    assert!(det.is_none(), "four generations: {det:?}");
    join_answered_at(&mut fold, 30, 7, t0);
    assert!(detection(&fold, AntiPatternKind::RebalanceLoop).is_some());
}

#[test]
fn a_generation_that_goes_back_is_a_new_one_unless_still_in_the_window() {
    let t0 = Instant::now();
    // A group deleted and created again restarts at generation 1.
    let mut fold = AntiPatternsFold::default();
    for (conn, generation) in [57, 58, 59, 1, 2].into_iter().enumerate() {
        let conn = i32::try_from(conn).unwrap();
        join_answered_at(&mut fold, 10 + conn, generation, t0);
    }
    let det = detection(&fold, AntiPatternKind::RebalanceLoop).expect("five generations");
    assert!(
        det.detail.contains("from generation 57 to 2"),
        "{}",
        det.detail
    );
    // Restarting on values still in the window cannot be told from late
    // answers of the earlier rebalances: 1, 2, 3 then 1, 2, 3 stay three.
    let mut fold = AntiPatternsFold::default();
    for (conn, generation) in [1, 2, 3, 1, 2, 3].into_iter().enumerate() {
        let conn = i32::try_from(conn).unwrap();
        join_answered_at(&mut fold, 10 + conn, generation, t0);
    }
    assert!(detection(&fold, AntiPatternKind::RebalanceLoop).is_none());
    assert_eq!(fold.generations_per_group["g"].len(), 3);
}

#[test]
fn rebalance_loop_forgets_generations_older_than_the_window() {
    let mut fold = AntiPatternsFold::default();
    let t0 = Instant::now();
    for i in 0..4 {
        let step = u64::try_from(i).unwrap();
        join_answered_at(&mut fold, 10 + i, 11 + i, t0 + Duration::from_secs(step));
    }
    // The fifth generation comes after the first four left the window.
    let later = t0 + Duration::from_secs(70);
    join_answered_at(&mut fold, 14, 15, later);
    assert!(detection(&fold, AntiPatternKind::RebalanceLoop).is_none());
    // Four more inside the window: five again.
    for i in 1..=4 {
        let step = u64::try_from(i).unwrap();
        join_answered_at(&mut fold, 14 + i, 15 + i, later + Duration::from_secs(step));
    }
    assert!(detection(&fold, AntiPatternKind::RebalanceLoop).is_some());
}

#[test]
fn gc_drops_generation_windows_and_unanswered_joins() {
    let mut fold = AntiPatternsFold::default();
    let t0 = Instant::now();
    join_answered_at(&mut fold, 1, 11, t0);
    // A JoinGroup on conn 2 that is never answered.
    fold.on_join_group_request(
        &frame("jg", "t", 2, 9092),
        "g",
        "m",
        "consumer",
        &["range".to_owned()],
        t0,
    );
    assert_eq!(fold.generations_per_group.len(), 1);
    assert!(fold.join_requests.contains_key(&2));
    // Conn 1 is alive, conn 2 went idle past the expiry.
    let later = t0 + Duration::from_hours(1);
    fold.last_seen.insert(1, later);
    fold.last_seen.insert(2, t0);
    fold.gc_idle_connections(later);
    assert!(fold.generations_per_group.is_empty());
    assert!(fold.join_requests.is_empty());
}

#[test]
fn rebalance_loop_text_says_which_count_tripped() {
    // Generations only: members coming back on new connections. A
    // restart and a reconnection after a lost session look the same.
    let mut fold = AntiPatternsFold::default();
    for restart in 0..5 {
        consumer_start(&mut fold, 10 + restart, 0, 11 + restart);
    }
    let det = detection(&fold, AntiPatternKind::RebalanceLoop).unwrap();
    assert_eq!(det.title, "Rebalance loop on 'g': 5 generations");
    assert!(
        det.detail.starts_with("5 generations in "),
        "{}",
        det.detail
    );
    assert!(
        det.detail.contains("from generation 11 to 15"),
        "{}",
        det.detail
    );
    for cause in [
        "No connection sent 5 JoinGroup of its own",
        "a consumer restarting in a loop",
        "reconnects to its coordinator (heartbeat, session timeout, max.poll.interval.ms)",
        "a rolling restart",
    ] {
        assert!(det.detail.contains(cause), "{cause}: {}", det.detail);
    }

    // Generations and the same member each time, on one connection.
    let mut fold = AntiPatternsFold::default();
    for cycle in 0..5 {
        consumer_start(&mut fold, 1, 0, 11 + cycle);
    }
    let det = detection(&fold, AntiPatternKind::RebalanceLoop).unwrap();
    assert_eq!(det.title, "Rebalance loop on 'g': 5 generations");
    for cause in [
        "The member on conn 1 sent 5 JoinGroup on that one connection",
        "it is removed and rejoins (heartbeat, session timeout, max.poll.interval.ms)",
        "other members joining and leaving pull it into every rebalance",
    ] {
        assert!(det.detail.contains(cause), "{cause}: {}", det.detail);
    }

    // One member whose joins all fail: no generation is observed.
    let mut fold = AntiPatternsFold::default();
    for _ in 0..5 {
        consumer_start(&mut fold, 1, 27, -1);
    }
    let det = detection(&fold, AntiPatternKind::RebalanceLoop).unwrap();
    assert_eq!(
        det.title,
        "Rebalance loop on 'g': one member keeps sending JoinGroup"
    );
    assert!(det.detail.starts_with("5 JoinGroup in "), "{}", det.detail);
    assert!(
        det.detail.contains(
            "from the same member (conn 1); no generation of the group observed in that time"
        ),
        "{}",
        det.detail
    );
    assert!(!det.detail.contains("0 generation"), "{}", det.detail);
}

#[test]
fn cooperative_sticky_churn_text_puts_the_membership_reading_first() {
    // Three members started in turn: the first two send four or five
    // JoinGroup each, which is what two arrivals cost them. The text
    // says so before it brings up KAFKA-12896.
    let mut fold = AntiPatternsFold::default();
    three_members_in_turn(&mut fold, &["cooperative-sticky"]);
    let det = detection(&fold, AntiPatternKind::CooperativeStickyChurn).unwrap();
    assert!(
        det.detail
            .contains(" JoinGroup preferring cooperative-sticky from the same member (conn "),
        "{}",
        det.detail
    );
    let membership = det.detail.find("two changes in a row").unwrap();
    let kafka_12896 = det.detail.find("KAFKA-12896").unwrap();
    assert!(membership < kafka_12896, "{}", det.detail);
}

#[test]
fn a_cooperative_consumer_restarting_in_a_loop_is_a_rebalance_loop_not_churn() {
    // Each restart is one JoinGroup on a new connection: no member
    // reaches the cooperative-sticky threshold. A membership change costs
    // one to three generations under the cooperative protocol, so that
    // detector does not count them; the generic one does, at twice the
    // generations of an eager group: ten restarts.
    let mut fold = AntiPatternsFold::default();
    let coop = ["cooperative-sticky"];
    for restart in 0..10 {
        let conn = 10 + restart;
        fold.absorb(
            &frame("jg", "t", conn, 9092),
            Some(&join_req("g", "", &coop)),
        );
        fold.absorb(&recv("jgr", conn), Some(&join_response(79, -1)));
        fold.absorb(
            &frame("jg", "t", conn, 9092),
            Some(&join_req("g", "m", &coop)),
        );
        fold.absorb(&recv("jgr", conn), Some(&join_response(0, 11 + restart)));
    }
    assert!(detection(&fold, AntiPatternKind::RebalanceLoop).is_some());
    assert!(detection(&fold, AntiPatternKind::CooperativeStickyChurn).is_none());
}

#[test]
fn a_looping_member_is_not_blamed_on_the_members_that_join_once() {
    // Member 1 sends five JoinGroup; members 2 and 3 then join once
    // each. No generation is seen, so only member 1 is behind the row.
    let mut fold = AntiPatternsFold::default();
    let t0 = Instant::now();
    for i in 0..5 {
        join_at(&mut fold, 1, "m-1", &["range"], t0 + Duration::from_secs(i));
    }
    join_at(&mut fold, 2, "m-2", &["range"], t0 + Duration::from_secs(5));
    join_at(&mut fold, 3, "m-3", &["range"], t0 + Duration::from_secs(6));
    let det = detection(&fold, AntiPatternKind::RebalanceLoop).unwrap();
    assert_eq!(det.client_ids, vec!["consumer-1".to_owned()]);
    assert_eq!(det.occurrences, 1);
    assert!(
        det.detail.contains("same member (conn 1)"),
        "{}",
        det.detail
    );
}

// ---------- Topics sent by id (Produce v13, OffsetCommit v10) ----------
//
// KIP-516: these versions name a topic by its id alone. The summary
// carries the id as the topic key; the fold shows the name once a
// Metadata response has given it.

/// A RecordBatch v2 header followed by filler, `len` bytes in all.
fn raw_batch(len: usize, producer_id: i64) -> bytes::Bytes {
    let len = len.max(61);
    let mut batch = vec![0_u8; len];
    batch[8..12].copy_from_slice(&i32::try_from(len - 12).unwrap().to_be_bytes());
    batch[16] = 2;
    batch[43..51].copy_from_slice(&producer_id.to_be_bytes());
    batch[57..61].copy_from_slice(&1_i32.to_be_bytes());
    bytes::Bytes::from(batch)
}

fn framed(body: &bytes::BytesMut) -> Vec<u8> {
    let mut payload = i32::try_from(body.len()).unwrap().to_be_bytes().to_vec();
    payload.extend_from_slice(body);
    payload
}

/// Summary of a Produce v13 request: `(topic id, partition, bytes)`.
fn produce_v13(entries: &[(uuid::Uuid, i32, usize)]) -> FrameSummary {
    use kafka_protocol::messages::produce_request::{
        PartitionProduceData, ProduceRequest, TopicProduceData,
    };
    use kafka_protocol::messages::{ApiKey, RequestHeader};
    use kafka_protocol::protocol::{Encodable, StrBytes};

    let version = 13;
    let mut topic_data: Vec<TopicProduceData> = Vec::new();
    for (id, partition, len) in entries {
        let data = PartitionProduceData::default()
            .with_index(*partition)
            .with_records(Some(raw_batch(*len, 7)));
        match topic_data.iter_mut().find(|t| t.topic_id == *id) {
            Some(t) => t.partition_data.push(data),
            None => topic_data.push(
                TopicProduceData::default()
                    .with_topic_id(*id)
                    .with_partition_data(vec![data]),
            ),
        }
    }
    let req = ProduceRequest::default()
        .with_acks(-1)
        .with_timeout_ms(30_000)
        .with_topic_data(topic_data);
    let mut body = bytes::BytesMut::new();
    RequestHeader::default()
        .with_request_api_key(ApiKey::Produce as i16)
        .with_request_api_version(version)
        .with_correlation_id(1)
        .with_client_id(Some(StrBytes::from_static_str("billing")))
        .encode(&mut body, ApiKey::Produce.request_header_version(version))
        .unwrap();
    req.encode(&mut body, version).unwrap();
    crate::proto_summary::extract_summary(0, version, ProtoDirection::Send, &framed(&body))
        .expect("Produce v13 summary")
}

/// Summary of a Produce v13 response with one partition error.
fn produce_v13_error(id: uuid::Uuid, partition: i32, error_code: i16) -> FrameSummary {
    use kafka_protocol::messages::produce_response::{
        PartitionProduceResponse, ProduceResponse, TopicProduceResponse,
    };
    use kafka_protocol::messages::{ApiKey, ResponseHeader};
    use kafka_protocol::protocol::Encodable;

    let version = 13;
    let resp = ProduceResponse::default().with_responses(vec![TopicProduceResponse::default()
        .with_topic_id(id)
        .with_partition_responses(vec![PartitionProduceResponse::default()
            .with_index(partition)
            .with_error_code(error_code)])]);
    let mut body = bytes::BytesMut::new();
    ResponseHeader::default()
        .with_correlation_id(1)
        .encode(&mut body, ApiKey::Produce.response_header_version(version))
        .unwrap();
    resp.encode(&mut body, version).unwrap();
    crate::proto_summary::extract_summary(0, version, ProtoDirection::Recv, &framed(&body))
        .expect("ProduceResponse v13 summary")
}

/// Summary of an OffsetCommit v10 response with one partition error.
fn offset_commit_v10_error(id: uuid::Uuid, partition: i32, error_code: i16) -> FrameSummary {
    use kafka_protocol::messages::offset_commit_response::{
        OffsetCommitResponse, OffsetCommitResponsePartition, OffsetCommitResponseTopic,
    };
    use kafka_protocol::messages::{ApiKey, ResponseHeader};
    use kafka_protocol::protocol::Encodable;

    let version = 10;
    let resp =
        OffsetCommitResponse::default().with_topics(vec![OffsetCommitResponseTopic::default()
            .with_topic_id(id)
            .with_partitions(vec![OffsetCommitResponsePartition::default()
                .with_partition_index(partition)
                .with_error_code(error_code)])]);
    let mut body = bytes::BytesMut::new();
    ResponseHeader::default()
        .with_correlation_id(1)
        .encode(
            &mut body,
            ApiKey::OffsetCommit.response_header_version(version),
        )
        .unwrap();
    resp.encode(&mut body, version).unwrap();
    crate::proto_summary::extract_summary(8, version, ProtoDirection::Recv, &framed(&body))
        .expect("OffsetCommitResponse v10 summary")
}

/// A Metadata response that names topic ids.
fn metadata_naming(fold: &mut AntiPatternsFold, topics: &[(uuid::Uuid, &str)]) {
    fold.absorb(
        &recv("md", 9),
        Some(&FrameSummary::MetadataResponse {
            topics: topics.iter().map(|(_, name)| (*name).to_owned()).collect(),
            brokers: 1,
            leaders: vec![],
            brokers_map: vec![],
            throttle_time_ms: 0,
            topic_ids: topics
                .iter()
                .map(|(id, name)| (id.to_string(), (*name).to_owned()))
                .collect(),
        }),
    );
}

fn rows(fold: &AntiPatternsFold, kind: AntiPatternKind) -> Vec<crate::anti_patterns::Detection> {
    fold.snapshot()
        .detections
        .into_iter()
        .filter(|d| d.kind == kind)
        .collect()
}

const ORDERS: uuid::Uuid = uuid::Uuid::from_u128(0xB);
const PAYMENTS: uuid::Uuid = uuid::Uuid::from_u128(0xC);

#[test]
fn produce_v13_topics_are_not_merged_into_one_skewed_topic() {
    // A Kafka 4.1+ producer writes to `audit` (one partition) and
    // `orders` (two partitions, evenly). No topic is skewed.
    let audit = uuid::Uuid::from_u128(0xA);
    let mut fold = AntiPatternsFold::default();
    for i in 0..40 {
        let summary = produce_v13(&[(audit, 0, 50_000), (ORDERS, 0, 1_000), (ORDERS, 1, 1_000)]);
        let mut f = frame(&format!("p{i}"), "t", 3, 9092);
        f.api_version = 13;
        fold.absorb(&f, Some(&summary));
    }
    let det = detection(&fold, AntiPatternKind::PartitionSkew);
    assert!(det.is_none(), "no topic is skewed: {det:?}");
}

#[test]
fn produce_v13_errors_name_their_topic() {
    let mut fold = AntiPatternsFold::default();
    metadata_naming(&mut fold, &[(ORDERS, "orders"), (PAYMENTS, "payments")]);
    // MESSAGE_TOO_LARGE on orders:0, NOT_LEADER_OR_FOLLOWER on payments:0.
    fold.absorb(&recv("pr", 9), Some(&produce_v13_error(ORDERS, 0, 10)));
    fold.absorb(&recv("pr", 9), Some(&produce_v13_error(PAYMENTS, 0, 6)));
    let too_large = rows(&fold, AntiPatternKind::MessageTooLargeRejected);
    assert_eq!(too_large.len(), 1);
    assert_eq!(too_large[0].scope, "orders:0");
    assert_eq!(too_large[0].title, "Message too large on orders:0");
    let stale = rows(&fold, AntiPatternKind::StaleLeaderProducing);
    assert_eq!(stale.len(), 1);
    assert_eq!(stale[0].scope, "payments:0");
    assert_eq!(stale[0].title, "Stale leader on payments:0");
}

#[test]
fn offset_commit_v10_errors_name_their_topic() {
    let mut fold = AntiPatternsFold::default();
    metadata_naming(&mut fold, &[(ORDERS, "orders"), (PAYMENTS, "payments")]);
    fold.absorb(
        &frame("oc", "t", 9, 9092),
        Some(&FrameSummary::OffsetCommitRequest {
            group_id: "g".into(),
            member_id: "m".into(),
            topics: vec![],
        }),
    );
    for id in [ORDERS, PAYMENTS] {
        fold.absorb(&recv("ocr", 9), Some(&offset_commit_v10_error(id, 0, 27)));
    }
    let mut scopes: Vec<String> = rows(&fold, AntiPatternKind::CommitDuringRebalance)
        .into_iter()
        .map(|d| d.scope)
        .collect();
    scopes.sort();
    assert_eq!(scopes, ["group=g|orders:0", "group=g|payments:0"]);
}

#[test]
fn a_topic_id_never_named_is_shown_as_the_id() {
    // No Metadata seen (tap attached mid-life, or capture cleared): the
    // finding carries the id, never an empty topic, and two topics stay
    // two rows.
    let mut fold = AntiPatternsFold::default();
    fold.absorb(&recv("pr", 9), Some(&produce_v13_error(ORDERS, 0, 10)));
    fold.absorb(&recv("pr", 9), Some(&produce_v13_error(PAYMENTS, 0, 10)));
    let mut scopes: Vec<String> = rows(&fold, AntiPatternKind::MessageTooLargeRejected)
        .into_iter()
        .map(|d| d.scope)
        .collect();
    scopes.sort();
    assert_eq!(scopes, [format!("{ORDERS}:0"), format!("{PAYMENTS}:0")]);
    let det = detection(&fold, AntiPatternKind::MessageTooLargeRejected).unwrap();
    assert!(
        det.title.starts_with("Message too large on 00000000-"),
        "{}",
        det.title
    );
}

#[test]
fn a_row_raised_under_a_topic_id_takes_the_name_when_metadata_gives_it() {
    let mut fold = AntiPatternsFold::default();
    let mut first = recv("pr1", 9);
    first.timestamp = "2026-05-19T10:00:00Z".into();
    fold.absorb(&first, Some(&produce_v13_error(ORDERS, 0, 10)));
    metadata_naming(&mut fold, &[(ORDERS, "orders")]);
    // Renamed at once, before any other error.
    let renamed = rows(&fold, AntiPatternKind::MessageTooLargeRejected);
    assert_eq!(renamed.len(), 1);
    assert_eq!(renamed[0].scope, "orders:0");
    assert_eq!(renamed[0].title, "Message too large on orders:0");
    // The next error refreshes that row: no second one beside it.
    fold.absorb(&recv("pr2", 9), Some(&produce_v13_error(ORDERS, 0, 10)));
    let after = rows(&fold, AntiPatternKind::MessageTooLargeRejected);
    assert_eq!(after.len(), 1);
    assert_eq!(after[0].scope, "orders:0");
    assert_eq!(after[0].occurrences, 2);
    assert_eq!(after[0].first_seen, "2026-05-19T10:00:00Z");
}

fn skew_config() -> DetectorConfig {
    DetectorConfig {
        partition_skew_min_bytes: 100,
        partition_skew_min_samples: 4,
        ..DetectorConfig::default()
    }
}

#[test]
fn produce_v13_partition_skew_names_its_topic() {
    let mut fold = AntiPatternsFold::new(skew_config());
    metadata_naming(&mut fold, &[(ORDERS, "orders")]);
    for _ in 0..2 {
        fold.absorb(
            &frame("p", "t", 3, 9092),
            Some(&produce_v13(&[(ORDERS, 0, 900), (ORDERS, 1, 100)])),
        );
    }
    let skew = rows(&fold, AntiPatternKind::PartitionSkew);
    assert_eq!(skew.len(), 1);
    assert_eq!(skew[0].scope, "orders");
    assert_eq!(skew[0].title, "Partition skew on orders");
}

#[test]
fn traffic_counted_under_a_topic_id_carries_over_to_its_name() {
    // Two samples under the id, two under the name: four in all, the
    // threshold. The skew is one row, under the name.
    let mut fold = AntiPatternsFold::new(skew_config());
    let request = produce_v13(&[(ORDERS, 0, 900), (ORDERS, 1, 100)]);
    fold.absorb(&frame("p1", "t", 3, 9092), Some(&request));
    assert!(fold.partition_traffic.contains_key(&ORDERS.to_string()));
    assert!(detection(&fold, AntiPatternKind::PartitionSkew).is_none());
    metadata_naming(&mut fold, &[(ORDERS, "orders")]);
    assert!(!fold.partition_traffic.contains_key(&ORDERS.to_string()));
    assert_eq!(fold.partition_traffic["orders"].samples, 2);
    fold.absorb(&frame("p2", "t", 3, 9092), Some(&request));
    let skew = rows(&fold, AntiPatternKind::PartitionSkew);
    assert_eq!(skew.len(), 1);
    assert_eq!(skew[0].scope, "orders");
    assert_eq!(fold.partition_traffic.len(), 1);
}

#[test]
fn out_of_range_repeats_carry_over_when_metadata_names_the_topic() {
    // Fetch v13 names the topic by id too. Two errors before the name
    // is known, one after: three repeats on one row.
    let id = ORDERS.to_string();
    let mut fold = AntiPatternsFold::default();
    fold.absorb(&recv("f1", 9), Some(&oor_fetch(&id)));
    fold.absorb(&recv("f2", 9), Some(&oor_fetch(&id)));
    assert_eq!(
        rows(&fold, AntiPatternKind::OffsetOutOfRangeOnFetch)[0].scope,
        format!("{id}:0")
    );
    metadata_naming(&mut fold, &[(ORDERS, "orders")]);
    fold.absorb(&recv("f3", 9), Some(&oor_fetch(&id)));
    let found = rows(&fold, AntiPatternKind::OffsetOutOfRangeOnFetch);
    assert_eq!(found.len(), 1, "{found:?}");
    assert_eq!(found[0].scope, "orders:0");
    assert_eq!(found[0].severity, Severity::Warn);
    assert_eq!(found[0].occurrences, 3);
    assert!(
        found[0].detail.starts_with("3 FetchResponse"),
        "{}",
        found[0].detail
    );
}

#[test]
fn a_reset_pending_under_a_topic_id_lands_on_the_named_row() {
    // The out-of-range fetch came before the name, the ListOffsets that
    // resets the consumer after it.
    let mut fold = AntiPatternsFold::default();
    fold.absorb(&recv("f", 9), Some(&oor_fetch(&ORDERS.to_string())));
    metadata_naming(&mut fold, &[(ORDERS, "orders")]);
    reset(&mut fold, -1, 61);
    let found = rows(&fold, AntiPatternKind::OffsetOutOfRangeOnFetch);
    assert_eq!(found.len(), 1, "{found:?}");
    assert_eq!(found[0].scope, "orders:0");
    assert_eq!(found[0].title, "Offset reset to latest on orders:0");
}

#[test]
fn windows_moved_to_the_topic_name_still_expire() {
    let id = ORDERS.to_string();
    let error = [TopicPartitionError {
        topic: id.clone(),
        partition: 0,
        error_code: 1,
    }];
    let mut fold = AntiPatternsFold::default();
    let t0 = Instant::now();
    fold.on_fetch_response(&recv("f1", 9), 0, 0, &error, t0);
    fold.on_fetch_response(&recv("f2", 9), 0, 0, &error, t0 + Duration::from_secs(1));
    metadata_naming(&mut fold, &[(ORDERS, "orders")]);
    assert_eq!(
        fold.oor_per_partition[&(9, "orders".to_owned(), 0)].len(),
        2
    );
    assert!(!fold.oor_per_partition.contains_key(&(9, id, 0)));
    // 70 s later the two moved samples have left the window.
    fold.on_fetch_response(&recv("f3", 9), 0, 0, &error, t0 + Duration::from_secs(70));
    let found = rows(&fold, AntiPatternKind::OffsetOutOfRangeOnFetch);
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].severity, Severity::Note);
}

#[test]
fn unknown_topic_errors_carry_over_when_metadata_names_the_topic() {
    let unknown = |topic: &str| FrameSummary::FetchResponse {
        error_code: 0,
        session_id: 0,
        throttle_time_ms: 0,
        response_size: 0,
        errors: vec![TopicPartitionError {
            topic: topic.into(),
            partition: 0,
            error_code: 3,
        }],
    };
    let id = ORDERS.to_string();
    let mut fold = AntiPatternsFold::default();
    fold.absorb(&recv("f1", 9), Some(&unknown(&id)));
    fold.absorb(&recv("f2", 9), Some(&unknown(&id)));
    assert!(detection(&fold, AntiPatternKind::UnknownTopicPollLoop).is_none());
    metadata_naming(&mut fold, &[(ORDERS, "orders")]);
    fold.absorb(&recv("f3", 9), Some(&unknown(&id)));
    let found = rows(&fold, AntiPatternKind::UnknownTopicPollLoop);
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].scope, "orders:0");
}

#[test]
fn a_row_under_the_id_merges_into_the_row_already_under_the_name() {
    // An older client names `orders` on the wire, a newer one sends its
    // id: two rows until a Metadata response says they are one topic.
    let mut fold = AntiPatternsFold::default();
    let mut by_name = frame("q1", "t", 1, 9092);
    by_name.client_id = Some("old-client".into());
    fold.absorb(&by_name, None);
    let mut answer = recv("r1", 1);
    answer.timestamp = "2026-05-19T10:00:00Z".into();
    fold.absorb(
        &answer,
        Some(&FrameSummary::ProduceResponse {
            errors: vec![ProducePartitionError {
                topic: "orders".into(),
                partition: 0,
                error_code: 10,
                current_leader_id: None,
            }],
            throttle_time_ms: 0,
        }),
    );
    let mut by_id = frame("q2", "t", 2, 9092);
    by_id.client_id = Some("new-client".into());
    fold.absorb(&by_id, None);
    let mut answer = recv("r2", 2);
    answer.timestamp = "2026-05-19T10:00:05Z".into();
    fold.absorb(&answer, Some(&produce_v13_error(ORDERS, 0, 10)));
    assert_eq!(
        rows(&fold, AntiPatternKind::MessageTooLargeRejected).len(),
        2
    );

    metadata_naming(&mut fold, &[(ORDERS, "orders")]);
    let found = rows(&fold, AntiPatternKind::MessageTooLargeRejected);
    assert_eq!(found.len(), 1, "{found:?}");
    assert_eq!(found[0].scope, "orders:0");
    assert_eq!(found[0].occurrences, 2);
    assert_eq!(found[0].first_seen, "2026-05-19T10:00:00Z");
    assert_eq!(found[0].last_seen, "2026-05-19T10:00:05Z");
    assert_eq!(found[0].frame_id.as_deref(), Some("r2"));
    assert_eq!(found[0].client_ids, ["old-client", "new-client"]);
}

#[test]
fn a_commit_during_rebalance_row_takes_the_topic_name() {
    let mut fold = AntiPatternsFold::default();
    fold.absorb(
        &frame("oc", "t", 9, 9092),
        Some(&FrameSummary::OffsetCommitRequest {
            group_id: "g".into(),
            member_id: "m".into(),
            topics: vec![],
        }),
    );
    fold.absorb(
        &recv("ocr", 9),
        Some(&offset_commit_v10_error(ORDERS, 0, 27)),
    );
    metadata_naming(&mut fold, &[(ORDERS, "orders")]);
    let found = rows(&fold, AntiPatternKind::CommitDuringRebalance);
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].scope, "group=g|orders:0");
    assert_eq!(
        found[0].title,
        "Commit during rebalance — group 'g' on orders:0"
    );
}

// ---------- Produce requests larger than the capture ----------
//
// The capture keeps 64 KiB of a frame. A Produce request cut there is
// summarized by its head alone: `transactional` and `acks`.

fn truncated_produce(acks: i16) -> FrameSummary {
    FrameSummary::TruncatedProduceRequest {
        transactional: false,
        acks,
    }
}

/// Wire bytes of a Produce v9 request carrying `records_len` bytes.
fn produce_frame(corr_id: i32, acks: i16, records_len: usize) -> Vec<u8> {
    use kafka_protocol::messages::produce_request::{
        PartitionProduceData, ProduceRequest, TopicProduceData,
    };
    use kafka_protocol::messages::{ApiKey, RequestHeader, TopicName};
    use kafka_protocol::protocol::{Encodable, StrBytes};

    let version = 9;
    let req = ProduceRequest::default()
        .with_acks(acks)
        .with_timeout_ms(30_000)
        .with_topic_data(vec![TopicProduceData::default()
            .with_name(TopicName(StrBytes::from_static_str("logs")))
            .with_partition_data(vec![PartitionProduceData::default()
                .with_index(0)
                .with_records(Some(raw_batch(records_len, -1)))])]);
    let mut body = bytes::BytesMut::new();
    RequestHeader::default()
        .with_request_api_key(ApiKey::Produce as i16)
        .with_request_api_version(version)
        .with_correlation_id(corr_id)
        .with_client_id(Some(StrBytes::from_static_str("log-shipper")))
        .encode(&mut body, ApiKey::Produce.request_header_version(version))
        .unwrap();
    req.encode(&mut body, version).unwrap();
    body.to_vec()
}

/// The request as the proxy hands it to the correlator, capture cap and all.
fn record_produce(
    correlator: &crate::correlator::ProtoCorrelator,
    corr_id: i32,
    acks: i16,
    records_len: usize,
) {
    use crate::proxy::{build_proto_event, ConnectionId, CorrelationMap, ProxyDirection};
    let event = build_proto_event(
        ProxyDirection::ClientToUpstream,
        ConnectionId(7),
        9092,
        &produce_frame(corr_id, acks, records_len),
        &CorrelationMap::default(),
    )
    .unwrap();
    correlator.record_event(&event);
}

#[test]
fn acks0_produce_larger_than_the_capture_cap_is_flagged_and_not_hung() {
    use crate::correlator::ProtoCorrelator;
    let cfg = || DetectorConfig {
        hung_request_timeout_ms: 0,
        ..DetectorConfig::default()
    };
    // Control: a small acks=0 Produce is flagged as acks=0 and never
    // waits for a response.
    let small = ProtoCorrelator::with_config(cfg());
    record_produce(&small, 1, 0, 100);
    let dets = small.anti_patterns().detections;
    assert!(
        dets.iter().any(|d| d.kind == AntiPatternKind::Acks0),
        "{dets:?}"
    );
    assert!(
        dets.iter().all(|d| d.kind != AntiPatternKind::HungRequests),
        "{dets:?}"
    );
    // Same request, 100 kB of records: past the 64 KiB capture cap.
    let large = ProtoCorrelator::with_config(cfg());
    record_produce(&large, 1, 0, 100_000);
    let dets = large.anti_patterns().detections;
    assert!(
        dets.iter().all(|d| d.kind != AntiPatternKind::HungRequests),
        "acks=0 Produce reported as hung: {dets:?}"
    );
    let acks0 = dets
        .iter()
        .find(|d| d.kind == AntiPatternKind::Acks0)
        .expect("acks=0 flagged past the capture cap");
    assert_eq!(acks0.scope, "conn=7");
    assert_eq!(acks0.client_ids, ["log-shipper"]);
}

#[test]
fn acks0_producer_with_large_batches_does_not_saturate_in_flight() {
    use crate::correlator::ProtoCorrelator;
    let correlator = ProtoCorrelator::new();
    for corr in 1..=150 {
        record_produce(&correlator, corr, 0, 100_000);
    }
    let dets = correlator.anti_patterns().detections;
    assert!(
        dets.iter()
            .all(|d| d.kind != AntiPatternKind::InFlightSaturation),
        "{dets:?}"
    );
}

#[test]
fn a_truncated_produce_with_acks_zero_is_flagged_and_awaits_no_response() {
    let mut fold = AntiPatternsFold::default();
    let mut request = frame("p", "t", 7, 9092);
    request.corr_id = 1;
    fold.absorb(&request, Some(&truncated_produce(0)));
    assert!(fold.in_flight_requests.is_empty());
    let det = detection(&fold, AntiPatternKind::Acks0).expect("acks=0 on a truncated Produce");
    assert_eq!(det.severity, Severity::Warn);
    assert_eq!(det.scope, "conn=7");
}

#[test]
fn a_truncated_produce_that_expects_acks_waits_for_its_response() {
    // acks=1 and acks=all are answered: not an acks=0 finding, and in
    // flight like any request until the response lands.
    for acks in [1, -1] {
        let mut fold = AntiPatternsFold::new(DetectorConfig {
            hung_request_timeout_ms: 0,
            ..DetectorConfig::default()
        });
        let mut request = frame("p", "t", 7, 9092);
        request.corr_id = 1;
        fold.absorb(&request, Some(&truncated_produce(acks)));
        assert!(fold.in_flight_requests.contains_key(&(7, 1)));
        assert!(detection(&fold, AntiPatternKind::Acks0).is_none());
        assert!(detection(&fold, AntiPatternKind::HungRequests).is_some());
        let mut response = recv("r", 7);
        response.corr_id = 1;
        fold.absorb(
            &response,
            Some(&FrameSummary::ProduceResponse {
                errors: vec![],
                throttle_time_ms: 0,
            }),
        );
        assert!(fold.in_flight_requests.is_empty());
        assert!(fold.snapshot().detections.is_empty());
    }
}

#[test]
fn a_truncated_produce_says_nothing_of_its_records() {
    // Forty truncated requests in a burst. Record count, sizes, codec
    // and producer id were not read: the detectors that need them hear
    // nothing, and no state is opened for them.
    let mut fold = AntiPatternsFold::default();
    for corr in 0..40 {
        let mut request = frame("p", "t", 7, 9092);
        request.corr_id = corr;
        fold.absorb(&request, Some(&truncated_produce(0)));
    }
    let kinds: Vec<AntiPatternKind> = fold
        .snapshot()
        .detections
        .into_iter()
        .map(|d| d.kind)
        .collect();
    assert_eq!(kinds, [AntiPatternKind::Acks0]);
    assert!(!fold.produce_shape.contains_key(&7));
    assert!(!fold.produce_codec.contains_key(&7));
    assert!(fold.partition_traffic.is_empty());
}

fn init_producer_id(fold: &mut AntiPatternsFold, conn: i32, transactional_id: Option<&str>) {
    fold.absorb(
        &frame("ipi", "t", conn, 9092),
        Some(&FrameSummary::InitProducerIdRequest {
            transactional: transactional_id.is_some(),
            transactional_id: transactional_id.map(str::to_owned),
        }),
    );
}

#[test]
fn a_truncated_produce_is_a_produce_for_the_producer_per_record_ratio() {
    // Five rounds of ten Produce and one InitProducerId on a connection:
    // 5 InitProducerId for 50 Produce, far from a producer per record,
    // whether the capture kept the requests whole or not.
    for summary in [
        truncated_produce(-1),
        produce(50, -1, Some(1), Some(7), false),
    ] {
        let mut fold = AntiPatternsFold::default();
        for _ in 0..5 {
            for _ in 0..10 {
                fold.absorb(&frame("p", "t", 7, 9092), Some(&summary));
            }
            init_producer_id(&mut fold, 7, None);
        }
        let det = detection(&fold, AntiPatternKind::ProducerPerRecord);
        assert!(det.is_none(), "{summary:?}: {det:?}");
        assert_eq!(fold.per_connection[&7].produce_requests, 50);
    }
    // Without the Produce, the same five InitProducerId are flagged.
    let mut fold = AntiPatternsFold::default();
    for _ in 0..5 {
        init_producer_id(&mut fold, 7, None);
    }
    assert!(detection(&fold, AntiPatternKind::ProducerPerRecord).is_some());
}

#[test]
fn a_truncated_transactional_produce_is_transactional_traffic() {
    let read_uncommitted = FrameSummary::FetchRequest {
        topics: vec!["logs".into()],
        min_bytes: 1,
        max_wait_ms: 500,
        isolation_level: 0,
        session_id: 0,
        session_epoch: 0,
    };
    let truncated = |transactional| FrameSummary::TruncatedProduceRequest {
        transactional,
        acks: -1,
    };
    // Either order, same listener.
    let mut fold = AntiPatternsFold::default();
    fold.absorb(&frame("p", "t", 7, 9092), Some(&truncated(true)));
    fold.absorb(&frame("f", "t", 1, 9092), Some(&read_uncommitted));
    assert!(detection(&fold, AntiPatternKind::ReadUncommittedTransactional).is_some());
    let mut fold = AntiPatternsFold::default();
    fold.absorb(&frame("f", "t", 1, 9092), Some(&read_uncommitted));
    fold.absorb(&frame("p", "t", 7, 9092), Some(&truncated(true)));
    assert!(detection(&fold, AntiPatternKind::ReadUncommittedTransactional).is_some());
    // A truncated Produce that is not transactional marks nothing.
    let mut fold = AntiPatternsFold::default();
    fold.absorb(&frame("f", "t", 1, 9092), Some(&read_uncommitted));
    fold.absorb(&frame("p", "t", 7, 9092), Some(&truncated(false)));
    assert!(detection(&fold, AntiPatternKind::ReadUncommittedTransactional).is_none());
}

#[test]
fn a_truncated_transactional_produce_without_add_partitions_is_a_zombie() {
    let truncated = FrameSummary::TruncatedProduceRequest {
        transactional: true,
        acks: -1,
    };
    let produce_v = |version: i32| {
        let mut f = frame("p", "t", 3, 9092);
        f.api_version = version;
        f
    };
    // Transaction v1 (Produce up to v11): AddPartitionsToTxn must come first.
    let mut fold = AntiPatternsFold::default();
    init_producer_id(&mut fold, 3, Some("txn-1"));
    fold.absorb(&produce_v(11), Some(&truncated));
    assert!(detection(&fold, AntiPatternKind::TransactionalZombie).is_some());
    // With it, no finding.
    let mut fold = AntiPatternsFold::default();
    init_producer_id(&mut fold, 3, Some("txn-1"));
    fold.absorb(
        &frame("add", "t", 3, 9092),
        Some(&FrameSummary::AddPartitionsToTxnRequest {
            transactional_id: "txn-1".into(),
        }),
    );
    fold.absorb(&produce_v(11), Some(&truncated));
    assert!(detection(&fold, AntiPatternKind::TransactionalZombie).is_none());
    // Transaction v2 (Produce v12+, KIP-890): the broker adds the partition.
    let mut fold = AntiPatternsFold::default();
    init_producer_id(&mut fold, 3, Some("txn-1"));
    fold.absorb(&produce_v(12), Some(&truncated));
    assert!(detection(&fold, AntiPatternKind::TransactionalZombie).is_none());
}

// ---------- A reset is judged on its own consumer ----------

fn out_of_range_on(fold: &mut AntiPatternsFold, conn: i32, topic: &str) {
    let mut request = frame("fq", "t", conn, 9092);
    request.client_id = Some(format!("consumer-{conn}"));
    fold.absorb(&request, None);
    fold.absorb(&recv("f", conn), Some(&oor_fetch(topic)));
}

/// One ListOffsets round trip on `conn`: `(topic, timestamp, offset)`
/// per partition 0, asked and answered in that order.
fn list_offsets_on(fold: &mut AntiPatternsFold, conn: i32, resets: &[(&str, i64, i64)]) {
    fold.absorb(
        &frame("lo", "t", conn, 9092),
        Some(&FrameSummary::ListOffsetsRequest {
            partitions: resets
                .iter()
                .map(
                    |(topic, timestamp, _)| crate::proto_summary::ListOffsetsQuery {
                        topic: (*topic).to_owned(),
                        partition: 0,
                        timestamp: *timestamp,
                    },
                )
                .collect(),
        }),
    );
    fold.absorb(
        &recv("lor", conn),
        Some(&FrameSummary::ListOffsetsResponse {
            partitions: resets
                .iter()
                .map(
                    |(topic, _, offset)| crate::proto_summary::ListOffsetsAnswer {
                        topic: (*topic).to_owned(),
                        partition: 0,
                        error_code: 0,
                        offset: *offset,
                    },
                )
                .collect(),
        }),
    );
}

#[test]
fn three_consumers_resetting_once_each_are_not_a_reset_that_fails() {
    // Three groups restarted after retention purged `orders:0`: each
    // consumer takes one OFFSET_OUT_OF_RANGE, resets to earliest, and
    // carries on. No consumer repeated anything.
    let mut fold = AntiPatternsFold::default();
    for conn in 1..=3 {
        out_of_range_on(&mut fold, conn, "orders");
        list_offsets_on(&mut fold, conn, &[("orders", -2, 51)]);
    }
    let found = rows(&fold, AntiPatternKind::OffsetOutOfRangeOnFetch);
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].severity, Severity::Note, "{}", found[0].detail);
    assert_eq!(found[0].title, "Offset reset to earliest on orders:0");
    assert!(
        !found[0].detail.contains("not taking hold"),
        "{}",
        found[0].detail
    );
}

#[test]
fn a_reset_goes_to_the_topic_it_was_asked_for() {
    // One consumer out of range on partition 0 of three topics, then a
    // single ListOffsets for the three.
    let mut fold = AntiPatternsFold::default();
    for topic in ["a", "b", "c"] {
        out_of_range_on(&mut fold, 9, topic);
    }
    list_offsets_on(&mut fold, 9, &[("a", -1, 10), ("b", -1, 20), ("c", -1, 30)]);
    let found = rows(&fold, AntiPatternKind::OffsetOutOfRangeOnFetch);
    assert_eq!(found.len(), 3);
    for (topic, offset) in [("a", 10), ("b", 20), ("c", 30)] {
        let row = found
            .iter()
            .find(|d| d.scope == format!("{topic}:0"))
            .unwrap();
        assert_eq!(row.title, format!("Offset reset to latest on {topic}:0"));
        assert!(
            row.detail.contains(&format!("jumped to offset {offset},")),
            "{topic}: {}",
            row.detail
        );
    }
    assert!(fold.pending_resets.is_empty());
}

#[test]
fn a_reset_is_judged_on_the_repeats_of_its_own_consumer() {
    // Consumer 1 is out of range three times; consumer 2 once. Only the
    // first one has a reset that does not take hold.
    let mut fold = AntiPatternsFold::default();
    for _ in 0..3 {
        out_of_range_on(&mut fold, 1, "orders");
    }
    out_of_range_on(&mut fold, 2, "orders");
    list_offsets_on(&mut fold, 2, &[("orders", -2, 51)]);
    let row = detection(&fold, AntiPatternKind::OffsetOutOfRangeOnFetch).unwrap();
    assert_eq!(row.severity, Severity::Note, "{}", row.detail);
    list_offsets_on(&mut fold, 1, &[("orders", -2, 51)]);
    let row = detection(&fold, AntiPatternKind::OffsetOutOfRangeOnFetch).unwrap();
    assert_eq!(row.severity, Severity::Warn, "{}", row.detail);
    assert!(
        row.detail
            .starts_with("3 OFFSET_OUT_OF_RANGE for this consumer"),
        "{}",
        row.detail
    );
}

#[test]
fn a_reset_reaches_a_topic_still_known_by_its_id_alone() {
    // The fetch error carried an id no Metadata has named; ListOffsets
    // names the topic. One pending reset on that partition number: it is
    // the one.
    let id = ORDERS.to_string();
    let mut fold = AntiPatternsFold::default();
    out_of_range_on(&mut fold, 9, &id);
    list_offsets_on(&mut fold, 9, &[("orders", -1, 61)]);
    let row = detection(&fold, AntiPatternKind::OffsetOutOfRangeOnFetch).unwrap();
    assert_eq!(row.title, format!("Offset reset to latest on {id}:0"));
    assert!(fold.pending_resets.is_empty());

    // Two unnamed topics pending on partition 0: the name cannot say
    // which, so neither is given the reset.
    let mut fold = AntiPatternsFold::default();
    out_of_range_on(&mut fold, 9, &id);
    out_of_range_on(&mut fold, 9, &PAYMENTS.to_string());
    list_offsets_on(&mut fold, 9, &[("orders", -1, 61)]);
    let found = rows(&fold, AntiPatternKind::OffsetOutOfRangeOnFetch);
    assert_eq!(found.len(), 2);
    assert!(
        found
            .iter()
            .all(|d| d.title.starts_with("Offset out of range on")),
        "{found:?}"
    );
}

// ---------- Cooperative groups rebalance twice per membership change ----------

/// A member on `conn` sends a JoinGroup with its member id; no answer yet.
fn rejoin(fold: &mut AntiPatternsFold, conn: i32, protocols: &[&str]) {
    fold.absorb(
        &frame("jg", "t", conn, 9092),
        Some(&join_req("g", &format!("m-{conn}"), protocols)),
    );
}

/// A new member on `conn`: empty member id, MEMBER_ID_REQUIRED, then the
/// JoinGroup with the id it was given. No answer to that one yet.
fn first_join(fold: &mut AntiPatternsFold, conn: i32, protocols: &[&str]) {
    fold.absorb(
        &frame("jg", "t", conn, 9092),
        Some(&join_req("g", "", protocols)),
    );
    fold.absorb(&recv("jgr", conn), Some(&join_response(79, -1)));
    rejoin(fold, conn, protocols);
}

/// The rebalance completes: every member waiting gets `generation`.
fn generation_reached(fold: &mut AntiPatternsFold, members: &[i32], generation: i32) {
    for conn in members {
        fold.absorb(&recv("jgr", *conn), Some(&join_response(0, generation)));
    }
}

/// Three members started one after the other. Under the cooperative
/// protocol each arrival is two rebalances (KIP-429: the owners revoke,
/// then a follow-up rebalance assigns): generations 1, then 2 and 3,
/// then 4 and 5.
fn three_members_in_turn(fold: &mut AntiPatternsFold, protocols: &[&str]) {
    first_join(fold, 1, protocols);
    generation_reached(fold, &[1], 1);
    first_join(fold, 2, protocols);
    rejoin(fold, 1, protocols);
    generation_reached(fold, &[1, 2], 2);
    rejoin(fold, 1, protocols);
    rejoin(fold, 2, protocols);
    generation_reached(fold, &[1, 2], 3);
    first_join(fold, 3, protocols);
    rejoin(fold, 1, protocols);
    rejoin(fold, 2, protocols);
    generation_reached(fold, &[1, 2, 3], 4);
    rejoin(fold, 1, protocols);
    rejoin(fold, 2, protocols);
    rejoin(fold, 3, protocols);
    generation_reached(fold, &[1, 2, 3], 5);
}

#[test]
fn three_cooperative_members_starting_in_turn_are_not_a_rebalance_loop() {
    // Consumers on cooperative-sticky, and Kafka Streams, whose assignor
    // is cooperative since 2.4.
    for protocols in [["cooperative-sticky"], ["stream"]] {
        let mut fold = AntiPatternsFold::default();
        three_members_in_turn(&mut fold, &protocols);
        assert_eq!(fold.generations_per_group["g"].len(), 5);
        let det = detection(&fold, AntiPatternKind::RebalanceLoop);
        assert!(det.is_none(), "{protocols:?}: {det:?}");
    }
    // The same five generations in an eager group are five rebalances.
    let mut fold = AntiPatternsFold::default();
    three_members_in_turn(&mut fold, &["range"]);
    assert!(detection(&fold, AntiPatternKind::RebalanceLoop).is_some());
}

#[test]
fn a_cooperative_group_loops_at_twice_the_generations() {
    // A lone cooperative consumer restarting: one generation per restart.
    let mut fold = AntiPatternsFold::default();
    let coop = ["cooperative-sticky"];
    for restart in 0..9 {
        first_join(&mut fold, 10 + restart, &coop);
        generation_reached(&mut fold, &[10 + restart], 11 + restart);
    }
    let det = detection(&fold, AntiPatternKind::RebalanceLoop);
    assert!(det.is_none(), "nine generations: {det:?}");
    first_join(&mut fold, 19, &coop);
    generation_reached(&mut fold, &[19], 20);
    let det = detection(&fold, AntiPatternKind::RebalanceLoop).expect("ten generations");
    assert_eq!(det.title, "Rebalance loop on 'g': 10 generations");
    assert!(det.detail.contains("KIP-429"), "{}", det.detail);
}

#[test]
fn a_cooperative_member_loops_at_twice_the_joins() {
    // Joins that never complete: only the count of one member's
    // JoinGroup can tell, and it is doubled too.
    let mut fold = AntiPatternsFold::default();
    let t0 = Instant::now();
    for i in 0..9 {
        join_at(
            &mut fold,
            1,
            "m-1",
            &["cooperative-sticky"],
            t0 + Duration::from_secs(i),
        );
    }
    let det = detection(&fold, AntiPatternKind::RebalanceLoop);
    assert!(det.is_none(), "nine joins: {det:?}");
    join_at(
        &mut fold,
        1,
        "m-1",
        &["cooperative-sticky"],
        t0 + Duration::from_secs(9),
    );
    assert!(detection(&fold, AntiPatternKind::RebalanceLoop).is_some());
}

// ---------- What a sweep and a clear keep ----------

#[test]
fn gc_drops_the_commit_samples_of_a_group_gone_quiet() {
    let mut fold = AntiPatternsFold::default();
    let f = frame("oc", "t", 1, 9092);
    let t0 = Instant::now();
    fold.on_offset_commit(&f, "g-old", t0);
    fold.on_offset_commit(&f, "g-live", t0 + Duration::from_secs(50));
    // 61 s on: the last commit of `g-old` has left the 60 s window, the
    // connection is still alive.
    let later = t0 + Duration::from_secs(61);
    fold.last_seen.insert(1, later);
    fold.gc_idle_connections(later);
    assert!(!fold.autocommit_intervals.contains_key("g-old"));
    assert_eq!(fold.autocommit_intervals["g-live"].len(), 1);
}

#[test]
fn gc_keeps_commit_samples_for_two_configured_intervals() {
    // auto.commit.interval.ms=120000: two commits are two minutes apart.
    // Dropping the samples after one minute would blind the cadence
    // detector; they stay for two intervals.
    let mut fold = AntiPatternsFold::new(DetectorConfig {
        autocommit_interval_ms: 120_000.0,
        ..DetectorConfig::default()
    });
    let f = frame("oc", "t", 1, 9092);
    let t0 = Instant::now();
    fold.on_offset_commit(&f, "g", t0);
    let within = t0 + Duration::from_secs(239);
    fold.last_seen.insert(1, within);
    fold.gc_idle_connections(within);
    assert!(fold.autocommit_intervals.contains_key("g"));
    let past = t0 + Duration::from_secs(241);
    fold.last_seen.insert(1, past);
    fold.gc_idle_connections(past);
    assert!(fold.autocommit_intervals.is_empty());
}

#[test]
fn a_clear_keeps_the_topic_names() {
    // Clients go on sending the ids they resolved before the clear, and
    // the next Metadata refresh can be minutes away.
    let mut fold = AntiPatternsFold::default();
    metadata_naming(&mut fold, &[(ORDERS, "orders")]);
    fold.clear();
    fold.absorb(&recv("pr", 9), Some(&produce_v13_error(ORDERS, 0, 10)));
    let found = rows(&fold, AntiPatternKind::MessageTooLargeRejected);
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].scope, "orders:0");
}

#[test]
fn topic_names_are_bounded_like_the_correlator_table() {
    use crate::proxy_topic_ids::MAX_TOPIC_ID_ENTRIES;
    let mut fold = AntiPatternsFold::default();
    let topic_ids: Vec<(String, String)> = (0..MAX_TOPIC_ID_ENTRIES + 10)
        .map(|i| {
            let id = uuid::Uuid::from_u128(0x1000 + i as u128);
            (id.to_string(), format!("topic-{i}"))
        })
        .collect();
    fold.absorb(
        &recv("md", 9),
        Some(&FrameSummary::MetadataResponse {
            topics: vec![],
            brokers: 1,
            leaders: vec![],
            brokers_map: vec![],
            throttle_time_ms: 0,
            topic_ids,
        }),
    );
    assert_eq!(fold.topic_names.len(), MAX_TOPIC_ID_ENTRIES);
    // An id already known can still change name.
    let known = uuid::Uuid::from_u128(0x1000);
    metadata_naming(&mut fold, &[(known, "renamed")]);
    assert_eq!(fold.topic_names[&known.to_string()], "renamed");
    assert_eq!(fold.topic_names.len(), MAX_TOPIC_ID_ENTRIES);
}

// ---------- Hung rows count against the row budget ----------

/// `stored` finding rows, then `hung` connections with one unanswered
/// request each: connection `20_000 + i` has waited `i` seconds.
fn stored_and_hung(stored: usize, hung: i32) -> AntiPatternsFold {
    let mut fold = AntiPatternsFold::new(DetectorConfig {
        hung_request_timeout_ms: 0,
        ..DetectorConfig::default()
    });
    for conn in 0..stored {
        let conn = i32::try_from(conn).unwrap();
        fold.absorb(
            &frame("p", "2026-05-19T10:00:00.000000Z", conn, 9092),
            Some(&produce(1, 0, Some(0), Some(-1), false)),
        );
    }
    let now = Instant::now();
    for i in 0..hung {
        let conn = 20_000 + i;
        fold.absorb(&frame("q", "2026-05-19T10:00:00.000000Z", conn, 9092), None);
        let waited = Duration::from_secs(u64::try_from(i).unwrap());
        fold.in_flight_requests.get_mut(&(conn, 0)).unwrap().started =
            now.checked_sub(waited).unwrap();
    }
    fold
}

fn hung_connections(fold: &AntiPatternsFold) -> (usize, Vec<i32>) {
    let detections = fold.snapshot().detections;
    let mut hung: Vec<i32> = detections
        .iter()
        .filter(|d| d.kind == AntiPatternKind::HungRequests)
        .map(|d| d.scope.trim_start_matches("conn=").parse().unwrap())
        .collect();
    hung.sort_unstable();
    (detections.len(), hung)
}

#[test]
fn hung_rows_fit_in_what_the_stored_rows_leave() {
    use crate::anti_patterns::state::MAX_DETECTIONS;
    // Room for all: every hung connection has its row.
    let (total, hung) = hung_connections(&stored_and_hung(MAX_DETECTIONS - 300, 300));
    assert_eq!(total, MAX_DETECTIONS);
    assert_eq!(hung.len(), 300);
    // Room for 100 of 300: the hundred that have waited longest.
    let (total, hung) = hung_connections(&stored_and_hung(MAX_DETECTIONS - 100, 300));
    assert_eq!(total, MAX_DETECTIONS);
    assert_eq!(hung, (20_200..20_300).collect::<Vec<i32>>());
}

#[test]
fn a_full_set_of_rows_still_shows_the_longest_hung_request() {
    use crate::anti_patterns::state::MAX_DETECTIONS;
    let (total, hung) = hung_connections(&stored_and_hung(MAX_DETECTIONS, 300));
    assert_eq!(total, MAX_DETECTIONS);
    assert_eq!(hung, [20_299]);
}

// ---------- clear() ----------

fn fetch_errors(error_code: i16, errors: &[(&str, i16)]) -> FrameSummary {
    FrameSummary::FetchResponse {
        error_code,
        session_id: 0,
        throttle_time_ms: 0,
        response_size: 0,
        errors: errors
            .iter()
            .map(|(topic, code)| TopicPartitionError {
                topic: (*topic).to_owned(),
                partition: 0,
                error_code: *code,
            })
            .collect(),
    }
}

/// A fold that has seen a bit of everything: every map holds something.
fn busy_fold() -> AntiPatternsFold {
    let mut fold = AntiPatternsFold::default();
    let mut hello = frame("av", "t", 1, 9092);
    hello.client_id = Some("app".into());
    fold.absorb(&hello, None);
    // Handshake of a transactional producer on conn 1.
    fold.absorb(
        &recv("avr", 1),
        Some(&FrameSummary::ApiVersionsResponse {
            error_code: 0,
            max_versions: vec![(68, 1), (88, 1)],
        }),
    );
    fold.absorb(
        &frame("md", "t", 1, 9092),
        Some(&FrameSummary::MetadataRequest {
            topics: vec![],
            allow_auto_topic_creation: false,
        }),
    );
    metadata_naming(&mut fold, &[(ORDERS, "orders")]);
    init_producer_id(&mut fold, 1, Some("txn-1"));
    // Produce: acks=0, bytes on two partitions, then a throttled answer
    // with a queue behind it.
    let mut request = produce(1, 0, Some(0), Some(-1), false);
    if let FrameSummary::ProduceRequest {
        partition_bytes, ..
    } = &mut request
    {
        partition_bytes.push(PartitionBytes {
            topic: "orders".into(),
            partition: 0,
            bytes: 10,
        });
    }
    fold.absorb(&frame("p", "t", 1, 9092), Some(&request));
    for corr in 1..=8 {
        fold.absorb(
            &on_conn("q", 1, corr, ProtoDirection::Send),
            Some(&produce(1, -1, Some(0), Some(-1), false)),
        );
    }
    fold.absorb(
        &on_conn("r", 1, 1, ProtoDirection::Recv),
        Some(&throttled_produce_response(3_000)),
    );
    // A consumer on conn 2: group traffic, fetches and their errors.
    fold.absorb(
        &frame("oc", "t", 2, 9092),
        Some(&FrameSummary::OffsetCommitRequest {
            group_id: "g".into(),
            member_id: "m".into(),
            topics: vec![],
        }),
    );
    find_coordinator_at(&mut fold, 2, Instant::now());
    consumer_start(&mut fold, 2, 0, 1);
    fold.absorb(
        &frame("jg", "t", 3, 9092),
        Some(&join_req("g", "", &["cooperative-sticky"])),
    );
    fold.absorb(
        &frame("fetch", "t", 2, 9092),
        Some(&FrameSummary::FetchRequest {
            topics: vec!["orders".into()],
            min_bytes: 1,
            max_wait_ms: 500,
            isolation_level: 0,
            session_id: 0,
            session_epoch: 0,
        }),
    );
    fold.absorb(
        &recv("fr", 2),
        Some(&fetch_errors(
            70,
            &[("orders", 1), ("ghost", 3), ("secret", 29)],
        )),
    );
    fold.absorb(
        &recv("sasl", 4),
        Some(&FrameSummary::SaslAuthenticateResponse {
            error_code: 58,
            error_message: None,
            session_lifetime_ms: 0,
        }),
    );
    // A finding under a topic id no Metadata has named.
    fold.absorb(&recv("pr", 1), Some(&produce_v13_error(PAYMENTS, 0, 10)));
    fold
}

#[test]
fn clear_resets_everything_but_the_config_and_the_topic_names() {
    let mut fold = busy_fold();
    // Every piece of state is in play before the clear.
    for (field, empty) in [
        ("detections", fold.detections.is_empty()),
        ("detection_seq", fold.detection_seq == 0),
        ("commits_per_group", fold.commits_per_group.is_empty()),
        ("joins_per_member", fold.joins_per_member.is_empty()),
        (
            "generations_per_group",
            fold.generations_per_group.is_empty(),
        ),
        ("join_requests", fold.join_requests.is_empty()),
        ("per_connection", fold.per_connection.is_empty()),
        ("produce_shape", fold.produce_shape.is_empty()),
        ("api_versions", fold.api_versions.is_empty()),
        ("sasl_state", fold.sasl_state.is_empty()),
        ("sasl_failures", fold.sasl_failures.is_empty()),
        ("produce_codec", fold.produce_codec.is_empty()),
        ("leak_handshakes", fold.leak_handshakes.is_empty()),
        ("in_flight_handshakes", fold.in_flight_handshakes.is_empty()),
        ("txn_state", fold.txn_state.is_empty()),
        ("autocommit_intervals", fold.autocommit_intervals.is_empty()),
        ("fetch_shape", fold.fetch_shape.is_empty()),
        ("fetch_poll", fold.fetch_poll.is_empty()),
        ("fetch_session_errors", fold.fetch_session_errors.is_empty()),
        ("metadata_requests", fold.metadata_requests.is_empty()),
        ("kip848_ports", fold.kip848_ports.is_empty()),
        ("kip1071_ports", fold.kip1071_ports.is_empty()),
        ("coordinator_requests", fold.coordinator_requests.is_empty()),
        ("utop_per_partition", fold.utop_per_partition.is_empty()),
        ("acl_deny_window", fold.acl_deny_window.is_empty()),
        (
            "cooperative_sticky_joins",
            fold.cooperative_sticky_joins.is_empty(),
        ),
        ("oor_per_partition", fold.oor_per_partition.is_empty()),
        ("last_commit_group", fold.last_commit_group.is_empty()),
        ("in_flight_requests", fold.in_flight_requests.is_empty()),
        ("transactional_ports", fold.transactional_ports.is_empty()),
        (
            "read_uncommitted_ports",
            fold.read_uncommitted_ports.is_empty(),
        ),
        ("retry_windows", fold.retry_windows.is_empty()),
        ("partition_traffic", fold.partition_traffic.is_empty()),
        ("topic_names", fold.topic_names.is_empty()),
        ("unnamed_topics", fold.unnamed_topics.is_empty()),
        ("ask_topic_names", !fold.ask_topic_names),
        ("pending_resets", fold.pending_resets.is_empty()),
        ("join_handshakes", fold.join_handshakes.is_empty()),
        ("throttled_queue_peak", fold.throttled_queue_peak.is_empty()),
        ("client_ids", fold.client_ids.is_empty()),
        ("last_seen", fold.last_seen.is_empty()),
        ("frames_absorbed", fold.frames_absorbed == 0),
    ] {
        assert!(!empty, "{field} is not populated by the fixture");
    }
    fold.clear();
    // What is left is a new fold that already knows the topic names.
    let mut fresh = AntiPatternsFold::default();
    fresh.topic_names.clone_from(&fold.topic_names);
    assert_eq!(fresh.topic_names.len(), 1);
    assert_eq!(format!("{fold:?}"), format!("{fresh:?}"));
    assert!(fold.snapshot().detections.is_empty());
}

// ---------- Two groups at once ----------

fn join_in(fold: &mut AntiPatternsFold, conn: i32, corr_id: i32, group: &str, member: &str) {
    let mut request = frame("jg", "t", conn, 9092);
    request.corr_id = corr_id;
    fold.absorb(
        &request,
        Some(&FrameSummary::JoinGroupRequest {
            group_id: group.into(),
            member_id: member.into(),
            protocol_type: "consumer".into(),
            protocols: vec!["range".into()],
        }),
    );
}

fn join_answer(fold: &mut AntiPatternsFold, conn: i32, corr_id: i32, generation: i32) {
    let mut answer = recv("jgr", conn);
    answer.corr_id = corr_id;
    fold.absorb(&answer, Some(&join_response(0, generation)));
}

#[test]
fn a_join_answer_belongs_to_the_group_its_connection_asked_for() {
    // Two connections wait for a JoinGroup answer, each for its own
    // group, under the same correlation id.
    let mut fold = AntiPatternsFold::default();
    join_in(&mut fold, 1, 5, "billing", "m-1");
    join_in(&mut fold, 2, 5, "orders", "m-2");
    join_answer(&mut fold, 2, 5, 7);
    assert_eq!(fold.generations_per_group["orders"].len(), 1);
    assert!(!fold.generations_per_group.contains_key("billing"));
    assert!(fold.join_requests.contains_key(&1));
    join_answer(&mut fold, 1, 5, 3);
    assert_eq!(fold.generations_per_group["billing"].len(), 1);
    assert_eq!(fold.generations_per_group["orders"].len(), 1);
    assert!(fold.join_requests.is_empty());
}

#[test]
fn generations_and_joins_of_another_group_do_not_count() {
    let mut fold = AntiPatternsFold::default();
    // `billing`: three generations. `orders`: two. Five in all, and no
    // group has five.
    for generation in 1..=3 {
        join_in(&mut fold, 10 + generation, 1, "billing", "m");
        join_answer(&mut fold, 10 + generation, 1, generation);
    }
    for generation in 1..=2 {
        join_in(&mut fold, 20 + generation, 1, "orders", "m");
        join_answer(&mut fold, 20 + generation, 1, 40 + generation);
    }
    let det = detection(&fold, AntiPatternKind::RebalanceLoop);
    assert!(det.is_none(), "{det:?}");

    // `billing`: one member rejoins five times on conn 1. `orders`: five
    // restarts on five connections. The row of `orders` must not borrow
    // the member of `billing`.
    let mut fold = AntiPatternsFold::default();
    for generation in 1..=5 {
        join_in(&mut fold, 1, generation, "billing", "m-1");
        join_answer(&mut fold, 1, generation, generation);
    }
    for restart in 1..=5 {
        join_in(&mut fold, 20 + restart, 1, "orders", "m");
        join_answer(&mut fold, 20 + restart, 1, 40 + restart);
    }
    let found = rows(&fold, AntiPatternKind::RebalanceLoop);
    assert_eq!(found.len(), 2);
    let orders = found.iter().find(|d| d.scope == "group=orders").unwrap();
    assert!(
        orders
            .detail
            .contains("No connection sent 5 JoinGroup of its own"),
        "{}",
        orders.detail
    );
    assert!(
        orders.detail.contains("from generation 41 to 45"),
        "{}",
        orders.detail
    );
    let billing = found.iter().find(|d| d.scope == "group=billing").unwrap();
    assert!(
        billing
            .detail
            .contains("The member on conn 1 sent 5 JoinGroup on that one connection"),
        "{}",
        billing.detail
    );
}

#[test]
fn poll_stall_subtracts_the_long_poll_of_the_earlier_fetch() {
    // The broker may hold the earlier Fetch for its own max_wait_ms; the
    // max_wait_ms of the Fetch that breaks the silence says nothing of
    // the gap before it.
    let f = frame("fr", "t", 7, 9092);
    let t0 = Instant::now();
    let cadence = |fold: &mut AntiPatternsFold, max_wait_ms: i32| {
        fold.on_fetch_request(&f, 1, max_wait_ms, t0);
        fold.on_fetch_request(&f, 1, max_wait_ms, t0 + Duration::from_millis(100));
        fold.on_fetch_request(&f, 1, max_wait_ms, t0 + Duration::from_millis(200));
    };
    // Earlier Fetch: 500 ms. Twelve seconds later a Fetch that asks for
    // 10 s: 11.5 s were the client's.
    let mut fold = AntiPatternsFold::default();
    cadence(&mut fold, 500);
    fold.on_fetch_request(&f, 1, 10_000, t0 + Duration::from_millis(12_200));
    let det = detection(&fold, AntiPatternKind::SlowConsumerPollStall).expect("11.5 s of silence");
    assert!(det.detail.contains("max_wait_ms=500 "), "{}", det.detail);
    // Earlier Fetch: 10 s. Fifteen seconds later a Fetch that asks for
    // 500 ms: only 5 s were the client's.
    let mut fold = AntiPatternsFold::default();
    cadence(&mut fold, 10_000);
    fold.on_fetch_request(&f, 1, 500, t0 + Duration::from_millis(15_200));
    let det = detection(&fold, AntiPatternKind::SlowConsumerPollStall);
    assert!(det.is_none(), "{det:?}");
}

#[test]
fn gc_drops_every_window_left_without_a_sample() {
    // All twelve rolling windows hold a sample, on connections that stay
    // alive. 61 s later every sample has left the window.
    let mut fold = busy_fold();
    for (window, empty) in [
        ("commits_per_group", fold.commits_per_group.is_empty()),
        ("joins_per_member", fold.joins_per_member.is_empty()),
        (
            "cooperative_sticky_joins",
            fold.cooperative_sticky_joins.is_empty(),
        ),
        ("coordinator_requests", fold.coordinator_requests.is_empty()),
        ("oor_per_partition", fold.oor_per_partition.is_empty()),
        ("utop_per_partition", fold.utop_per_partition.is_empty()),
        ("sasl_failures", fold.sasl_failures.is_empty()),
        ("leak_handshakes", fold.leak_handshakes.is_empty()),
        ("fetch_session_errors", fold.fetch_session_errors.is_empty()),
        ("metadata_requests", fold.metadata_requests.is_empty()),
        ("acl_deny_window", fold.acl_deny_window.is_empty()),
        ("retry_windows", fold.retry_windows.is_empty()),
    ] {
        assert!(!empty, "{window} is not populated by the fixture");
    }
    fold.gc_idle_connections(Instant::now() + Duration::from_secs(61));
    for (window, len) in [
        ("commits_per_group", fold.commits_per_group.len()),
        ("joins_per_member", fold.joins_per_member.len()),
        (
            "cooperative_sticky_joins",
            fold.cooperative_sticky_joins.len(),
        ),
        ("coordinator_requests", fold.coordinator_requests.len()),
        ("oor_per_partition", fold.oor_per_partition.len()),
        ("utop_per_partition", fold.utop_per_partition.len()),
        ("sasl_failures", fold.sasl_failures.len()),
        ("leak_handshakes", fold.leak_handshakes.len()),
        ("fetch_session_errors", fold.fetch_session_errors.len()),
        ("metadata_requests", fold.metadata_requests.len()),
        ("acl_deny_window", fold.acl_deny_window.len()),
        ("retry_windows", fold.retry_windows.len()),
        ("generations_per_group", fold.generations_per_group.len()),
        ("autocommit_intervals", fold.autocommit_intervals.len()),
    ] {
        assert_eq!(len, 0, "{window} kept a window with no sample");
    }
    // The connections themselves were not idle: their own state stays.
    assert!(fold.per_connection.contains_key(&1));
    assert!(fold.fetch_poll.contains_key(&2));
}

// ---------- The row cap, refreshes and renames ----------

fn occurrences_of(fold: &AntiPatternsFold, scope: &str) -> Option<u32> {
    fold.snapshot()
        .detections
        .into_iter()
        .find(|d| d.scope == scope)
        .map(|d| d.occurrences)
}

#[test]
fn refreshing_a_row_at_the_cap_evicts_nothing() {
    use crate::anti_patterns::state::MAX_DETECTIONS;
    let mut fold = AntiPatternsFold::default();
    for conn in 0..MAX_DETECTIONS {
        acks0_on(&mut fold, conn);
    }
    // A row that exists is refreshed in place: the oldest row stays.
    acks0_on(&mut fold, 5);
    let rows = scopes(&fold);
    assert_eq!(rows.len(), MAX_DETECTIONS);
    assert!(rows.contains("conn=0"));
    assert_eq!(occurrences_of(&fold, "conn=5"), Some(2));
}

#[test]
fn a_row_evicted_then_raised_again_is_a_new_row() {
    use crate::anti_patterns::state::MAX_DETECTIONS;
    let mut fold = AntiPatternsFold::default();
    for conn in 0..MAX_DETECTIONS {
        acks0_on(&mut fold, conn);
        acks0_on(&mut fold, conn);
    }
    assert_eq!(occurrences_of(&fold, "conn=0"), Some(2));
    // One row over: conn=0 goes.
    acks0_on(&mut fold, MAX_DETECTIONS);
    assert_eq!(occurrences_of(&fold, "conn=0"), None);
    // It produces again: a row with no memory of the first, and the
    // oldest row left makes room for it.
    acks0_on(&mut fold, 0);
    let rows = scopes(&fold);
    assert_eq!(rows.len(), MAX_DETECTIONS);
    assert_eq!(occurrences_of(&fold, "conn=0"), Some(1));
    assert!(!rows.contains("conn=1"));
    // It is now the freshest row: the next eviction takes conn=2.
    acks0_on(&mut fold, MAX_DETECTIONS + 1);
    let rows = scopes(&fold);
    assert!(rows.contains("conn=0"));
    assert!(!rows.contains("conn=2"));
    assert!(rows.contains("conn=3"));
}

#[test]
fn naming_a_topic_when_the_rows_are_full_evicts_nothing() {
    use crate::anti_patterns::state::MAX_DETECTIONS;
    // The oldest row is under a topic id; the map is full.
    let mut fold = AntiPatternsFold::default();
    fold.absorb(&recv("pr", 9), Some(&produce_v13_error(ORDERS, 0, 10)));
    for conn in 0..MAX_DETECTIONS - 1 {
        acks0_on(&mut fold, conn);
    }
    assert_eq!(scopes(&fold).len(), MAX_DETECTIONS);
    metadata_naming(&mut fold, &[(ORDERS, "orders")]);
    let rows = scopes(&fold);
    assert_eq!(rows.len(), MAX_DETECTIONS);
    assert!(rows.contains("orders:0"));
    assert!(rows.contains("conn=0"));
    // Renamed, the row kept its age: it is still the first to go.
    acks0_on(&mut fold, MAX_DETECTIONS);
    let rows = scopes(&fold);
    assert_eq!(rows.len(), MAX_DETECTIONS);
    assert!(!rows.contains("orders:0"));
    assert!(rows.contains("conn=0"));
}

#[test]
fn merging_two_rows_of_a_topic_frees_a_place_in_a_full_map() {
    use crate::anti_patterns::state::MAX_DETECTIONS;
    let mut fold = AntiPatternsFold::default();
    fold.absorb(
        &recv("r1", 1),
        Some(&FrameSummary::ProduceResponse {
            errors: vec![ProducePartitionError {
                topic: "orders".into(),
                partition: 0,
                error_code: 10,
                current_leader_id: None,
            }],
            throttle_time_ms: 0,
        }),
    );
    fold.absorb(&recv("r2", 2), Some(&produce_v13_error(ORDERS, 0, 10)));
    for conn in 0..MAX_DETECTIONS - 2 {
        acks0_on(&mut fold, conn);
    }
    assert_eq!(scopes(&fold).len(), MAX_DETECTIONS);
    metadata_naming(&mut fold, &[(ORDERS, "orders")]);
    assert_eq!(scopes(&fold).len(), MAX_DETECTIONS - 1);
    assert_eq!(occurrences_of(&fold, "orders:0"), Some(2));
    // The freed place is taken without an eviction.
    acks0_on(&mut fold, MAX_DETECTIONS);
    let rows = scopes(&fold);
    assert_eq!(rows.len(), MAX_DETECTIONS);
    assert!(rows.contains("orders:0"));
}

#[test]
fn gc_drops_the_fetch_error_state_of_an_idle_connection() {
    // Out-of-range and unknown-topic windows and the pending reset are
    // per consumer: they go with its connection even while their samples
    // are still inside the 60 s window.
    let mut fold = AntiPatternsFold::default();
    let now = Instant::now();
    fold.on_fetch_response(
        &recv("f", 9),
        0,
        0,
        &[
            TopicPartitionError {
                topic: "orders".into(),
                partition: 0,
                error_code: 1,
            },
            TopicPartitionError {
                topic: "ghost".into(),
                partition: 0,
                error_code: 3,
            },
        ],
        now,
    );
    assert_eq!(fold.oor_per_partition.len(), 1);
    assert_eq!(fold.utop_per_partition.len(), 1);
    assert_eq!(fold.pending_resets.len(), 1);
    fold.last_seen
        .insert(9, now.checked_sub(Duration::from_hours(1)).unwrap());
    fold.gc_idle_connections(now);
    assert!(fold.oor_per_partition.is_empty());
    assert!(fold.utop_per_partition.is_empty());
    assert!(fold.pending_resets.is_empty());
}

// ---------- Topic names the correlator's table already has ----------
//
// The fold learns names from Metadata summaries, and a summary stops at
// the capture cap. The proxy reads whole responses into the table it
// shares with the correlator: the fold asks that table for the ids it
// cannot name.

/// A Metadata v12 response naming `topics` topics, `orders` first, as the
/// proxy sees it on the wire (response header included).
fn metadata_response_frame(topics: usize) -> Vec<u8> {
    use kafka_protocol::messages::metadata_response::{MetadataResponse, MetadataResponseTopic};
    use kafka_protocol::messages::{ApiKey, ResponseHeader, TopicName};
    use kafka_protocol::protocol::{Encodable, StrBytes};

    let version = 12;
    let mut resp = MetadataResponse::default();
    for (id, name) in cluster_topics(topics) {
        resp.topics.push(
            MetadataResponseTopic::default()
                .with_name(Some(TopicName(StrBytes::from_string(name))))
                .with_topic_id(id),
        );
    }
    let mut body = bytes::BytesMut::new();
    ResponseHeader::default()
        .with_correlation_id(1)
        .encode(&mut body, ApiKey::Metadata.response_header_version(version))
        .unwrap();
    resp.encode(&mut body, version).unwrap();
    body.to_vec()
}

fn cluster_topics(topics: usize) -> Vec<(uuid::Uuid, String)> {
    (0..topics)
        .map(|i| match i {
            0 => (ORDERS, "orders".to_owned()),
            _ => (
                uuid::Uuid::from_u128(0x5000 + i as u128),
                format!("some-rather-long-topic-name-{i}"),
            ),
        })
        .collect()
}

/// Wire bytes of a Produce v13 response: MESSAGE_TOO_LARGE on partition 0
/// of the topic `id`.
fn produce_v13_error_frame(id: uuid::Uuid) -> Vec<u8> {
    use kafka_protocol::messages::produce_response::{
        PartitionProduceResponse, ProduceResponse, TopicProduceResponse,
    };
    use kafka_protocol::messages::{ApiKey, ResponseHeader};
    use kafka_protocol::protocol::Encodable;

    let resp = ProduceResponse::default().with_responses(vec![TopicProduceResponse::default()
        .with_topic_id(id)
        .with_partition_responses(vec![PartitionProduceResponse::default()
            .with_index(0)
            .with_error_code(10)])]);
    let mut body = bytes::BytesMut::new();
    ResponseHeader::default()
        .with_correlation_id(2)
        .encode(&mut body, ApiKey::Produce.response_header_version(13))
        .unwrap();
    resp.encode(&mut body, 13).unwrap();
    body.to_vec()
}

/// One response through `record_event`, as the proxy pump emits it.
fn record_response(
    correlator: &crate::correlator::ProtoCorrelator,
    api_key: i16,
    api_version: i16,
    corr_id: i32,
    frame: &[u8],
) {
    use crate::proxy::{
        build_proto_event, ConnectionId, CorrelationMap, ProxyDirection, RequestHeaderPeek,
    };
    let corr_map = CorrelationMap::default();
    corr_map
        .record_request(
            corr_id,
            RequestHeaderPeek {
                api_key,
                api_version,
                corr_id,
            },
        )
        .unwrap();
    let event = build_proto_event(
        ProxyDirection::UpstreamToClient,
        ConnectionId(9),
        9092,
        frame,
        &corr_map,
    )
    .unwrap();
    correlator.record_event(&event);
}

/// What the proxy does with a whole Metadata response: every topic id
/// goes into the table it shares with the correlator.
fn proxy_reads_metadata(correlator: &crate::correlator::ProtoCorrelator, topics: usize) {
    let table = correlator.topic_names();
    for (id, name) in cluster_topics(topics) {
        table.record(id, name);
    }
}

fn too_large_rows(
    correlator: &crate::correlator::ProtoCorrelator,
) -> Vec<crate::anti_patterns::Detection> {
    correlator
        .anti_patterns()
        .detections
        .into_iter()
        .filter(|d| d.kind == AntiPatternKind::MessageTooLargeRejected)
        .collect()
}

#[test]
fn a_finding_takes_the_name_the_shared_table_has_for_a_large_cluster() {
    // 3,000 topics: a Metadata response of 170 kB, past the 64 KiB
    // capture, so it has no summary for the fold to learn from.
    let metadata = metadata_response_frame(3_000);
    assert!(metadata.len() > crate::proxy::PROTO_PAYLOAD_CAP);
    let correlator = crate::correlator::ProtoCorrelator::new();
    proxy_reads_metadata(&correlator, 3_000);
    record_response(&correlator, 3, 12, 1, &metadata);
    record_response(&correlator, 0, 13, 2, &produce_v13_error_frame(ORDERS));
    let found = too_large_rows(&correlator);
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].scope, "orders:0");
    assert_eq!(found[0].title, "Message too large on orders:0");
}

#[test]
fn a_row_under_an_id_is_renamed_when_the_shared_table_learns_the_name() {
    // The client resolved its ids before the capture: the first error is
    // raised under the id.
    let correlator = crate::correlator::ProtoCorrelator::new();
    record_response(&correlator, 0, 13, 2, &produce_v13_error_frame(ORDERS));
    let found = too_large_rows(&correlator);
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].scope, format!("{ORDERS}:0"));
    // The client refreshes its metadata: the proxy reads the whole
    // response into the table, the capture keeps too little of it for a
    // summary. The row takes the name without waiting for another error.
    proxy_reads_metadata(&correlator, 3_000);
    record_response(&correlator, 3, 12, 1, &metadata_response_frame(3_000));
    let found = too_large_rows(&correlator);
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].scope, "orders:0");
    assert_eq!(found[0].title, "Message too large on orders:0");
    // The next error refreshes that row.
    record_response(&correlator, 0, 13, 2, &produce_v13_error_frame(ORDERS));
    let found = too_large_rows(&correlator);
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].scope, "orders:0");
    assert_eq!(found[0].occurrences, 2);
}

fn metadata_frame_without_summary() -> ProtoFrame {
    let mut f = recv("md", 9);
    f.api_key = 3;
    f.api_name = "MetadataResponse".into();
    f
}

#[test]
fn a_fold_with_no_shared_table_keeps_showing_the_id() {
    // `AntiPatternsFold` on its own, as nearly every test here uses it:
    // nobody calls `learn_topic_names`, and only a Metadata summary can
    // name a topic.
    let mut fold = AntiPatternsFold::default();
    fold.absorb(&recv("pr", 9), Some(&produce_v13_error(ORDERS, 0, 10)));
    fold.absorb(&metadata_frame_without_summary(), None);
    fold.absorb(&recv("pr", 9), Some(&produce_v13_error(ORDERS, 0, 10)));
    let found = rows(&fold, AntiPatternKind::MessageTooLargeRejected);
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].scope, format!("{ORDERS}:0"));
    assert_eq!(found[0].occurrences, 2);
    // A Metadata summary still names it, and nothing waits any more.
    metadata_naming(&mut fold, &[(ORDERS, "orders")]);
    assert_eq!(
        rows(&fold, AntiPatternKind::MessageTooLargeRejected)[0].scope,
        "orders:0"
    );
    assert!(fold.unnamed_topics.is_empty());
}

#[test]
fn the_shared_table_is_asked_only_when_there_may_be_a_name_to_learn() {
    use crate::proxy_topic_ids::TopicIdMap;
    let table = TopicIdMap::new();
    let mut fold = AntiPatternsFold::default();
    // Topics named on the wire: nothing to ask.
    fold.absorb(
        &recv("r", 9),
        Some(&FrameSummary::ProduceResponse {
            errors: vec![ProducePartitionError {
                topic: "a-topic-name-that-is-36-characters-x".into(),
                partition: 0,
                error_code: 10,
                current_leader_id: None,
            }],
            throttle_time_ms: 0,
        }),
    );
    assert!(!fold.ask_topic_names);
    assert!(fold.unnamed_topics.is_empty());
    // A new id the fold cannot name: one question.
    fold.absorb(&recv("pr", 9), Some(&produce_v13_error(ORDERS, 0, 10)));
    assert!(fold.ask_topic_names);
    assert_eq!(fold.unnamed_topics.len(), 1);
    fold.learn_topic_names(&table);
    assert!(!fold.ask_topic_names);
    assert_eq!(fold.unnamed_topics.len(), 1);
    // The same id again, and frames that are not Metadata responses: the
    // table knew nothing a moment ago, it is not asked again.
    fold.absorb(&recv("pr", 9), Some(&produce_v13_error(ORDERS, 0, 10)));
    fold.absorb(&recv("fr", 9), Some(&oor_fetch("orders")));
    let mut metadata_request = metadata_frame_without_summary();
    metadata_request.direction = ProtoDirection::Send;
    fold.absorb(&metadata_request, None);
    assert!(!fold.ask_topic_names);
    // A Metadata response goes by, summary or not: the table may have
    // learned the name.
    fold.absorb(&metadata_frame_without_summary(), None);
    assert!(fold.ask_topic_names);
    table.record(ORDERS, "orders".into());
    fold.learn_topic_names(&table);
    assert!(!fold.ask_topic_names);
    assert!(fold.unnamed_topics.is_empty());
    let found = rows(&fold, AntiPatternKind::MessageTooLargeRejected);
    assert!(found.iter().any(|d| d.scope == "orders:0"), "{found:?}");
    // Nothing waits: Metadata responses raise no question.
    fold.absorb(&metadata_frame_without_summary(), None);
    assert!(!fold.ask_topic_names);
}

#[test]
fn ids_waiting_for_a_name_are_bounded() {
    use crate::proxy_topic_ids::{TopicIdMap, MAX_TOPIC_ID_ENTRIES};
    let mut fold = AntiPatternsFold::default();
    for i in 0..MAX_TOPIC_ID_ENTRIES + 5 {
        let id = uuid::Uuid::from_u128(0x9000 + i as u128);
        fold.wait_for_topic_name(&id.to_string());
    }
    assert_eq!(fold.unnamed_topics.len(), MAX_TOPIC_ID_ENTRIES);
    // Past the bound a new id is shown as such and asks nothing.
    fold.learn_topic_names(&TopicIdMap::new());
    let late = uuid::Uuid::from_u128(0xFFFF_0000);
    fold.absorb(&recv("pr", 9), Some(&produce_v13_error(late, 0, 10)));
    assert!(!fold.ask_topic_names);
    assert_eq!(fold.unnamed_topics.len(), MAX_TOPIC_ID_ENTRIES);
    assert_eq!(
        rows(&fold, AntiPatternKind::MessageTooLargeRejected)[0].scope,
        format!("{late}:0")
    );
}

#[test]
fn a_cleared_capture_names_its_next_finding_from_the_shared_table() {
    // The fold never saw a summary for this cluster: only the shared
    // table knows the name, before and after the clear.
    let correlator = crate::correlator::ProtoCorrelator::new();
    proxy_reads_metadata(&correlator, 3_000);
    record_response(&correlator, 0, 13, 2, &produce_v13_error_frame(ORDERS));
    assert_eq!(too_large_rows(&correlator)[0].scope, "orders:0");
    correlator.clear();
    assert!(too_large_rows(&correlator).is_empty());
    record_response(&correlator, 0, 13, 2, &produce_v13_error_frame(ORDERS));
    let found = too_large_rows(&correlator);
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].scope, "orders:0");
    assert_eq!(found[0].occurrences, 1);
}

#[test]
fn a_topic_named_with_32_hex_characters_is_a_name_not_an_id() {
    // A legal topic name that a lenient UUID parser would accept. The
    // summaries write an id with hyphens, 36 characters: this is a name.
    let name = "d41d8cd98f00b204e9800998ecf8427e";
    let mut fold = AntiPatternsFold::default();
    out_of_range_on(&mut fold, 9, name);
    assert!(fold.unnamed_topics.is_empty());
    assert!(!fold.ask_topic_names);
    // So it is not the fallback of a ListOffsets on another topic.
    list_offsets_on(&mut fold, 9, &[("other", -1, 61)]);
    let found = rows(&fold, AntiPatternKind::OffsetOutOfRangeOnFetch);
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].title, format!("Offset out of range on {name}:0"));
}
