use super::*;
use bytes::BytesMut;
use kafka_protocol::messages::metadata_response::MetadataResponseBroker;
use kafka_protocol::messages::{ApiKey, BrokerId, MetadataResponse, ResponseHeader};
use kafka_protocol::protocol::{Decodable, Encodable, StrBytes};
use parking_lot::Mutex as PMutex;
use std::time::Duration;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;

/// Local copy of the `proxy_rewrite::tests` helper. Duplicated
/// rather than re-exported so production code stays free of test
/// fixtures.
fn build_metadata_response_bytes(version: i16, brokers: Vec<(i32, &str, i32)>) -> Vec<u8> {
    let mut resp = MetadataResponse::default();
    resp.brokers = brokers
        .into_iter()
        .map(|(node_id, host, port)| {
            let mut b = MetadataResponseBroker::default();
            b.node_id = BrokerId(node_id);
            b.host = StrBytes::from_string(host.to_owned());
            b.port = port;
            b
        })
        .collect();

    let header_version = ApiKey::Metadata.response_header_version(version);
    let mut out = BytesMut::new();
    ResponseHeader::default()
        .encode(&mut out, header_version)
        .unwrap();
    resp.encode(&mut out, version).unwrap();
    out.to_vec()
}

#[test]
fn proxy_config_normalises_listen_addr() {
    let cfg = ProxyConfig::new("upstream:9092".to_owned(), 9092);
    assert_eq!(cfg.upstream, "upstream:9092");
    assert_eq!(cfg.listen_addr().to_string(), "127.0.0.1:9092");
}

#[tokio::test]
async fn frame_codec_decodes_length_prefixed_payloads() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (sock, _) = listener.accept().await.unwrap();
        let mut framed = framed_kafka(sock);
        let frame = framed.next().await.unwrap().unwrap();
        assert_eq!(frame.as_ref(), b"hello");
        let frame = framed.next().await.unwrap().unwrap();
        assert_eq!(frame.as_ref(), b"world!");
    });

    let mut client = TcpStream::connect(addr).await.unwrap();
    // Two frames back-to-back: 4-byte BE length + body.
    client.write_all(&5u32.to_be_bytes()).await.unwrap();
    client.write_all(b"hello").await.unwrap();
    client.write_all(&6u32.to_be_bytes()).await.unwrap();
    client.write_all(b"world!").await.unwrap();
    client.shutdown().await.unwrap();

    server.await.unwrap();
}

#[test]
fn peek_request_header_reads_api_key_version_corr_id() {
    // Wire shape (size prefix already stripped by the codec):
    //   api_key (i16 BE) | api_version (i16 BE) | corr_id (i32 BE) | rest...
    let mut buf = Vec::new();
    buf.extend_from_slice(&3i16.to_be_bytes()); // Metadata
    buf.extend_from_slice(&12i16.to_be_bytes()); // v12
    buf.extend_from_slice(&777i32.to_be_bytes()); // corr id
    buf.extend_from_slice(b"...remaining header + body...");

    let header = peek_request_header(&buf).unwrap();
    assert_eq!(header.api_key, 3);
    assert_eq!(header.api_version, 12);
    assert_eq!(header.corr_id, 777);
}

#[test]
fn peek_request_header_rejects_short_buffer() {
    assert!(peek_request_header(&[0u8; 7]).is_none());
}

#[test]
fn correlation_map_pairs_request_and_response() {
    let map = CorrelationMap::default();
    map.record_request(
        42,
        RequestHeaderPeek {
            api_key: 1,
            api_version: 13,
            corr_id: 42,
        },
    )
    .unwrap();
    let pending = map.take_response(42).unwrap();
    assert_eq!(pending.header.api_key, 1);
    assert_eq!(pending.header.api_version, 13);
    // RTT is positive (some elapsed time, even if tiny).
    let rtt = pending.rtt_at(std::time::Instant::now(), None);
    assert!(rtt >= 0.0);
    // Subsequent take returns None — entries are consumed.
    assert!(map.take_response(42).is_none());
}

#[test]
fn correlation_map_returns_none_for_unknown_corr_id() {
    let map = CorrelationMap::default();
    assert!(map.take_response(999).is_none());
}

#[test]
fn correlation_map_rejects_unbounded_in_flight_requests() {
    let map = CorrelationMap::default();
    for corr_id in 0..MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION {
        map.record_request(
            i32::try_from(corr_id).unwrap(),
            RequestHeaderPeek {
                api_key: 3,
                api_version: 12,
                corr_id: i32::try_from(corr_id).unwrap(),
            },
        )
        .unwrap();
    }

    let result = map.record_request(
        99_999,
        RequestHeaderPeek {
            api_key: 3,
            api_version: 12,
            corr_id: 99_999,
        },
    );
    assert!(result.is_err());
}

#[test]
fn build_proto_event_for_request_uses_peeked_header() {
    let map = CorrelationMap::default();
    // 8-byte header prefix: api_key=18 (ApiVersions), api_ver=3, corr_id=99
    let mut frame = Vec::new();
    frame.extend_from_slice(&18i16.to_be_bytes());
    frame.extend_from_slice(&3i16.to_be_bytes());
    frame.extend_from_slice(&99i32.to_be_bytes());
    frame.extend_from_slice(b"....rest....");

    let event = build_proto_event(
        ProxyDirection::ClientToUpstream,
        ConnectionId(7),
        9092,
        &frame,
        &map,
    )
    .unwrap();

    assert!(matches!(
        event.direction,
        crate::proto_event::ProtoDirection::Send
    ));
    assert_eq!(event.api_key, 18);
    assert_eq!(event.api_version, 3);
    assert_eq!(event.corr_id, 99);
    assert_eq!(event.connection_id, 7);
    assert_eq!(event.local_port, 9092);
    assert_eq!(event.payload_size, frame.len() + 4);
    let body_len = i32::try_from(frame.len()).unwrap();
    assert_eq!(&event.payload[..4], &body_len.to_be_bytes());
    assert_eq!(&event.payload[4..], &frame[..]);
    assert!(event.rtt_ms == 0.0);
    // Map now holds an entry for corr_id 99.
    assert!(map.take_response(99).is_some());
}

#[test]
fn build_proto_event_for_response_resolves_from_map() {
    let map = CorrelationMap::default();
    map.record_request(
        42,
        RequestHeaderPeek {
            api_key: 1,
            api_version: 13,
            corr_id: 42,
        },
    )
    .unwrap();
    // Response wire prefix: corr_id (i32 BE) at offset 0.
    let mut frame = Vec::new();
    frame.extend_from_slice(&42i32.to_be_bytes());
    frame.extend_from_slice(b"....body....");

    let event = build_proto_event(
        ProxyDirection::UpstreamToClient,
        ConnectionId(7),
        9093,
        &frame,
        &map,
    )
    .unwrap();

    assert!(matches!(
        event.direction,
        crate::proto_event::ProtoDirection::Recv
    ));
    assert_eq!(event.api_key, 1);
    assert_eq!(event.api_version, 13);
    assert_eq!(event.corr_id, 42);
    assert_eq!(event.connection_id, 7);
    assert_eq!(event.local_port, 9093);
    assert_eq!(event.payload_size, frame.len() + 4);
    let body_len = i32::try_from(frame.len()).unwrap();
    assert_eq!(&event.payload[..4], &body_len.to_be_bytes());
    assert_eq!(&event.payload[4..], &frame[..]);
    assert!(event.rtt_ms >= 0.0);
}

#[test]
fn build_proto_event_redacts_sasl_authenticate_response_auth_bytes() {
    use kafka_protocol::messages::SaslAuthenticateResponse;
    // The request records api_key 36 v2 for corr 78 in the map; the
    // response is matched to it and its SCRAM server-first message masked.
    let map = CorrelationMap::default();
    let mut req = Vec::new();
    req.extend_from_slice(&36i16.to_be_bytes());
    req.extend_from_slice(&2i16.to_be_bytes());
    req.extend_from_slice(&78i32.to_be_bytes());
    req.extend_from_slice(&(-1i16).to_be_bytes());
    req.push(0);
    req.extend_from_slice(b"\x0bn,,n=user");
    build_proto_event(
        ProxyDirection::ClientToUpstream,
        ConnectionId(12),
        0,
        &req,
        &map,
    )
    .unwrap();

    let salt = b"s=Zml4dHVyZS1zYWx0";
    let mut resp = SaslAuthenticateResponse::default();
    resp.auth_bytes = bytes::Bytes::copy_from_slice(b"r=fixturenonce,s=Zml4dHVyZS1zYWx0,i=4096");
    resp.session_lifetime_ms = 60_000;
    let mut header = ResponseHeader::default();
    header.correlation_id = 78;
    let hv = ApiKey::SaslAuthenticate.response_header_version(2);
    let mut out = BytesMut::new();
    header.encode(&mut out, hv).unwrap();
    resp.encode(&mut out, 2).unwrap();

    let event = build_proto_event(
        ProxyDirection::UpstreamToClient,
        ConnectionId(12),
        0,
        &out,
        &map,
    )
    .unwrap();
    assert_eq!(event.api_key, API_KEY_SASL_AUTHENTICATE);
    assert!(
        !event.payload.windows(salt.len()).any(|w| w == salt),
        "SaslAuthenticate response inspector payload must not contain the SCRAM salt",
    );
    let summary =
        crate::proto_summary::extract_summary(36, 2, ProtoDirection::Recv, &event.payload);
    assert!(
        matches!(
            summary,
            Some(
                crate::proto_summary::FrameSummary::SaslAuthenticateResponse {
                    error_code: 0,
                    session_lifetime_ms: 60_000,
                    ..
                }
            )
        ),
        "the redacted response must still summarize: {summary:?}",
    );
}

#[test]
fn build_proto_event_redacts_sasl_authenticate_request_payload() {
    // Build a SaslAuthenticate (api_key=36) v2 request frame whose
    // body carries a PLAIN credential. Neutral fixture string —
    // never reuse Phase 3 docker-compose credentials in test
    // sources (codex v2 LOW finding 5).
    let map = CorrelationMap::default();
    let secret = b"\0fixture-user\0fixture-secret";
    let mut frame = Vec::new();
    frame.extend_from_slice(&36i16.to_be_bytes()); // api_key
    frame.extend_from_slice(&2i16.to_be_bytes()); // api_version
    frame.extend_from_slice(&77i32.to_be_bytes()); // corr_id
    frame.extend_from_slice(&(-1i16).to_be_bytes()); // client_id null
    frame.push(0); // tagged fields
    frame.extend_from_slice(secret);

    // Sanity: the raw frame contains the credential.
    assert!(frame.windows(secret.len()).any(|w| w == secret));

    let event = build_proto_event(
        ProxyDirection::ClientToUpstream,
        ConnectionId(11),
        0,
        &frame,
        &map,
    )
    .unwrap();
    assert_eq!(event.api_key, API_KEY_SASL_AUTHENTICATE);

    // The inspector copy must not contain the credential anywhere.
    assert!(
        !event.payload.windows(secret.len()).any(|w| w == secret),
        "SaslAuthenticate inspector payload must not contain raw credential bytes",
    );
    assert!(!event
        .payload
        .windows(b"fixture-secret".len())
        .any(|w| w == b"fixture-secret"));
}

#[test]
fn build_proto_event_does_not_redact_other_request_payloads() {
    // Non-SASL requests must still carry their full payload — only
    // SaslAuthenticate (api_key 36) is redacted.
    let map = CorrelationMap::default();
    let mut frame = Vec::new();
    frame.extend_from_slice(&3i16.to_be_bytes()); // api_key=Metadata
    frame.extend_from_slice(&12i16.to_be_bytes()); // version
    frame.extend_from_slice(&5i32.to_be_bytes()); // corr_id
    frame.extend_from_slice(b"sentinel-payload");

    let event = build_proto_event(
        ProxyDirection::ClientToUpstream,
        ConnectionId(12),
        0,
        &frame,
        &map,
    )
    .unwrap();
    // Payload still contains the sentinel — no redaction applied.
    assert!(event
        .payload
        .windows(b"sentinel-payload".len())
        .any(|w| w == b"sentinel-payload"));
}

#[test]
fn build_proto_event_for_unknown_response_is_marked_unknown() {
    let map = CorrelationMap::default();
    // Response with no matching request in the map.
    let mut frame = Vec::new();
    frame.extend_from_slice(&404i32.to_be_bytes());
    frame.extend_from_slice(b"....body....");

    let event = build_proto_event(
        ProxyDirection::UpstreamToClient,
        ConnectionId(7),
        0,
        &frame,
        &map,
    )
    .unwrap();

    assert_eq!(event.api_key, -1);
    assert_eq!(event.api_version, -1);
    assert_eq!(event.corr_id, 404);
    assert_eq!(event.payload_size, frame.len() + 4);
}

/// End-to-end: spin up a fake upstream broker that echoes each
/// frame with its bytes reversed, run the per-connection pump
/// against it, send a frame from the "client" side, and assert
/// (a) the client gets the reversed echo and (b) the inspector
/// tap saw both frames with the right direction.
#[tokio::test]
async fn per_connection_pump_taps_both_directions() {
    type Tap = Arc<PMutex<Vec<(ProxyDirection, Vec<u8>)>>>;

    // Fake upstream — accepts one connection, reads one frame,
    // writes back the reversed bytes (still as a length-prefixed
    // frame), then closes.
    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream_addr = upstream.local_addr().unwrap();
    let upstream_task = tokio::spawn(async move {
        let (sock, _) = upstream.accept().await.unwrap();
        let mut framed = framed_kafka(sock);
        let frame = framed.next().await.unwrap().unwrap();
        let mut reply = frame.to_vec();
        reply.reverse();
        framed.send(Bytes::from(reply)).await.unwrap();
    });

    // Tap collector.
    let tap: Tap = Arc::new(PMutex::new(Vec::new()));
    let tap_for_pump = Arc::clone(&tap);

    // Client side of the pump: a paired in-memory socket would be
    // ideal but we use a real loopback TCP for simplicity.
    let client_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client_addr = client_listener.local_addr().unwrap();
    let upstream_target = upstream_addr.to_string();
    let pump_task = tokio::spawn(async move {
        let (client_sock, _) = client_listener.accept().await.unwrap();
        let upstream_sock = TcpStream::connect(upstream_target).await.unwrap();
        run_pump(
            ConnectionId(1),
            client_sock,
            upstream_sock,
            move |dir, conn, payload| {
                assert_eq!(conn, ConnectionId(1));
                tap_for_pump.lock().push((dir, payload.to_vec()));
            },
        )
        .await
        .unwrap();
    });

    // Drive the client.
    let mut client = TcpStream::connect(client_addr).await.unwrap();
    client.write_all(&8u32.to_be_bytes()).await.unwrap();
    client.write_all(b"helloKKK").await.unwrap();
    // Read the echoed reply.
    let mut framed_client = framed_kafka(client);
    let reply = framed_client.next().await.unwrap().unwrap();
    assert_eq!(reply.as_ref(), b"KKKolleh");

    upstream_task.await.unwrap();
    pump_task.await.unwrap();

    let captured = tap.lock().clone();
    assert_eq!(captured.len(), 2);
    assert_eq!(captured[0].0, ProxyDirection::ClientToUpstream);
    assert_eq!(captured[0].1, b"helloKKK");
    assert_eq!(captured[1].0, ProxyDirection::UpstreamToClient);
    assert_eq!(captured[1].1, b"KKKolleh");
}

#[tokio::test]
async fn proxy_handle_accepts_one_client_and_forwards_to_upstream() {
    // Fake upstream — accepts ONE connection, echoes one frame.
    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream_addr = upstream.local_addr().unwrap();
    let upstream_task = tokio::spawn(async move {
        let (sock, _) = upstream.accept().await.unwrap();
        let mut framed = framed_kafka(sock);
        let frame = framed.next().await.unwrap().unwrap();
        framed.send(frame.freeze()).await.unwrap();
    });

    let correlator = Arc::new(crate::correlator::ProtoCorrelator::new());
    let cfg = ProxyConfig::new(upstream_addr.to_string(), 0);
    let no_op_sink: crate::proxy_handle::RecordSink = Arc::new(|_msg| {});
    let handle = ProxyHandle::start(cfg, Arc::clone(&correlator), no_op_sink)
        .await
        .unwrap();
    let listen_addr = handle.local_addr();

    // Drive a fake client.
    let mut client = TcpStream::connect(listen_addr).await.unwrap();
    client.write_all(&5u32.to_be_bytes()).await.unwrap();
    // Use a 4-byte header prefix worth of data so peek doesn't reject.
    client.write_all(b"\x00\x12\x00\x03X").await.unwrap();
    let mut framed = framed_kafka(client);
    let echoed = framed.next().await.unwrap().unwrap();
    assert_eq!(echoed.as_ref(), b"\x00\x12\x00\x03X");

    upstream_task.await.unwrap();

    // Correlator should have observed at least 2 frames (send + recv).
    correlator.flush_analysis().await;
    let summaries = correlator.summaries(100);
    assert!(summaries.len() >= 2);

    handle.stop().await;
}

#[tokio::test]
async fn pump_rewrites_metadata_response_brokers_to_local() {
    // Fake upstream: when a client sends ANY frame, reply with a
    // pre-built Metadata response that advertises 2 distant brokers.
    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream_addr = upstream.local_addr().unwrap();

    let upstream_task = tokio::spawn(async move {
        let (sock, _) = upstream.accept().await.unwrap();
        let mut framed = framed_kafka(sock);
        // Read one request frame from the client.
        let _req = framed.next().await.unwrap().unwrap();
        // Send a Metadata v12 response.
        let body = build_metadata_response_bytes(
            12,
            vec![(1, "kafka-mb-1", 39092), (2, "kafka-mb-2", 39093)],
        );
        // Splice the corr_id=42 from the (fake) request.
        let mut buf = BytesMut::from(&body[..]);
        buf[0..4].copy_from_slice(&42i32.to_be_bytes());
        framed.send(buf.freeze()).await.unwrap();
    });

    // Client side: connect through our pump.
    let client_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client_addr = client_listener.local_addr().unwrap();
    let upstream_target = upstream_addr.to_string();
    let correlator = Arc::new(crate::correlator::ProtoCorrelator::new());
    let corr_map = Arc::new(CorrelationMap::default());
    let broker_map = Arc::new(BrokerMap::new());
    let correlator_for_test = Arc::clone(&correlator);
    let broker_map_for_test = Arc::clone(&broker_map);

    let provisioner: Arc<dyn BrokerProvisioner> = broker_map;
    let no_op_sink: crate::proxy_handle::RecordSink = Arc::new(|_msg| {});
    let topic_id_map = Arc::new(crate::proxy_topic_ids::TopicIdMap::new());
    let pump_task = tokio::spawn(async move {
        let (client_sock, _) = client_listener.accept().await.unwrap();
        let upstream_sock = TcpStream::connect(upstream_target).await.unwrap();
        run_pump_with_rewrite(
            ConnectionId(1),
            0,
            framed_kafka(client_sock),
            upstream_sock,
            correlator,
            corr_map,
            provisioner,
            no_op_sink,
            topic_id_map,
        )
        .await
        .unwrap();
    });

    // Drive the client. Send a Metadata v12 request (api_key=3,
    // api_ver=12, corr_id=42, then dummy header tail).
    let mut client = TcpStream::connect(client_addr).await.unwrap();
    let mut req = Vec::new();
    req.extend_from_slice(&3i16.to_be_bytes());
    req.extend_from_slice(&12i16.to_be_bytes());
    req.extend_from_slice(&42i32.to_be_bytes());
    // client_id (nullable string, length=-1) + tagged fields=0
    req.extend_from_slice(&(-1i16).to_be_bytes());
    req.push(0); // tagged fields count = 0
                 // Empty MetadataRequest body (topics array null + tagged fields).
    req.push(0xFF); // null array marker for v12 flexible
    req.push(0); // tagged fields
    let len = u32::try_from(req.len()).unwrap();
    client.write_all(&len.to_be_bytes()).await.unwrap();
    client.write_all(&req).await.unwrap();

    // Read the rewritten response.
    let mut framed_client = framed_kafka(client);
    let resp = framed_client.next().await.unwrap().unwrap();
    let mut buf = resp.freeze();
    // First 4 bytes should be corr_id=42.
    let corr_id = i32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]);
    assert_eq!(corr_id, 42);
    // Decode and verify brokers were rewritten.
    let header_version = ApiKey::Metadata.response_header_version(12);
    let _hdr = ResponseHeader::decode(&mut buf, header_version).unwrap();
    let decoded = MetadataResponse::decode(&mut buf, 12).unwrap();
    for b in &decoded.brokers {
        assert_eq!(b.host.to_string(), "127.0.0.1");
        assert!(b.port > 0 && b.port < 65536);
    }
    // BrokerMap should now hold both upstream entries.
    assert_eq!(broker_map_for_test.snapshot().len(), 2);
    // Correlator should have recorded request + response.
    let analysis_drained = tokio::time::timeout(Duration::from_secs(1), async {
        while correlator_for_test.summaries(10).len() < 2 {
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert!(
        analysis_drained.is_ok(),
        "bounded analyzer should drain request + response"
    );

    upstream_task.await.unwrap();
    pump_task.abort();
}

/// Produce request frame up to and including `timeout_ms`, assembled by
/// hand so that versions the vendored encoder refuses (v0-2) can be
/// exercised. It stops before the topic array: the body does not decode.
fn produce_request_head(
    version: i16,
    corr_id: i32,
    transactional_id: Option<&str>,
    acks: i16,
) -> Vec<u8> {
    let mut frame = Vec::new();
    frame.extend_from_slice(&0i16.to_be_bytes());
    frame.extend_from_slice(&version.to_be_bytes());
    frame.extend_from_slice(&corr_id.to_be_bytes());
    frame.extend_from_slice(&3i16.to_be_bytes());
    frame.extend_from_slice(b"app");
    if version >= 9 {
        frame.push(0); // header tagged fields
        match transactional_id {
            None => frame.push(0),
            Some(id) => {
                frame.push(u8::try_from(id.len() + 1).unwrap());
                frame.extend_from_slice(id.as_bytes());
            }
        }
    } else if version >= 3 {
        match transactional_id {
            None => frame.extend_from_slice(&(-1i16).to_be_bytes()),
            Some(id) => {
                frame.extend_from_slice(&i16::try_from(id.len()).unwrap().to_be_bytes());
                frame.extend_from_slice(id.as_bytes());
            }
        }
    }
    frame.extend_from_slice(&acks.to_be_bytes());
    frame.extend_from_slice(&30_000i32.to_be_bytes());
    frame
}

/// A Produce request sent with `acks=0` gets no response: it is shown,
/// but not kept waiting in the correlation map. Any other `acks` is.
#[test]
fn acks_zero_produce_is_not_tracked_for_a_response() {
    let cases = [
        (2, None),
        (8, None),
        (8, Some("txn-1")),
        (9, None),
        (9, Some("txn-1")),
        (13, None),
    ];
    for (version, transactional_id) in cases {
        for (acks, tracked) in [(0, false), (1, true), (-1, true)] {
            let map = CorrelationMap::default();
            let frame = produce_request_head(version, 5, transactional_id, acks);
            let event = build_proto_event(
                ProxyDirection::ClientToUpstream,
                ConnectionId(1),
                0,
                &frame,
                &map,
            )
            .unwrap();
            assert_eq!(event.api_key, 0);
            assert_eq!(event.corr_id, 5);
            assert_eq!(
                map.take_response(5).is_some(),
                tracked,
                "Produce v{version} transactional_id={transactional_id:?} acks={acks}"
            );
        }
    }
}

/// Through the pump: an `acks=0` Produce whose records cannot be
/// extracted (here the body stops short) is forgotten all the same.
#[tokio::test]
async fn pump_forgets_an_acks_zero_produce_whose_body_does_not_decode() {
    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream_addr = upstream.local_addr().unwrap();
    let (forwarded_tx, forwarded_rx) = tokio::sync::oneshot::channel();
    let upstream_task = tokio::spawn(async move {
        let (sock, _) = upstream.accept().await.unwrap();
        let mut framed = framed_kafka(sock);
        let frame = framed.next().await.unwrap().unwrap();
        forwarded_tx.send(frame).unwrap();
        // Hold the connection open: an `acks=0` Produce is not answered.
        let _ = framed.next().await;
    });

    let client_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client_addr = client_listener.local_addr().unwrap();
    let corr_map = Arc::new(CorrelationMap::default());
    let corr_map_for_pump = Arc::clone(&corr_map);
    let provisioner: Arc<dyn BrokerProvisioner> = Arc::new(BrokerMap::new());
    let no_op_sink: crate::proxy_handle::RecordSink = Arc::new(|_msg| {});
    let pump_task = tokio::spawn(async move {
        let (client_sock, _) = client_listener.accept().await.unwrap();
        let upstream_sock = TcpStream::connect(upstream_addr).await.unwrap();
        let _ = run_pump_with_rewrite(
            ConnectionId(1),
            0,
            framed_kafka(client_sock),
            upstream_sock,
            Arc::new(crate::correlator::ProtoCorrelator::new()),
            corr_map_for_pump,
            provisioner,
            no_op_sink,
            Arc::new(crate::proxy_topic_ids::TopicIdMap::new()),
        )
        .await;
    });

    let frame = produce_request_head(9, 77, None, 0);
    let mut client = TcpStream::connect(client_addr).await.unwrap();
    client
        .write_all(&u32::try_from(frame.len()).unwrap().to_be_bytes())
        .await
        .unwrap();
    client.write_all(&frame).await.unwrap();

    // The frame reached the broker, so the pump has seen it.
    assert_eq!(forwarded_rx.await.unwrap().as_ref(), frame.as_slice());
    assert!(
        corr_map.take_response(77).is_none(),
        "an acks=0 Produce is still waiting for a response"
    );

    pump_task.abort();
    upstream_task.abort();
}

// ── Pre-KIP-152 SASL: after `SaslHandshake` v0 the tokens are bare frames ──
//
// From a `SaslHandshake` v0 on, the frames of that connection are SASL
// tokens with a size prefix and no Kafka header, until the mechanism's
// exchange is over. Nothing of them may reach the inspector copy: not
// the bytes, and not an `api_key` / `api_version` / `corr_id` read out
// of them either.

const FROM_CLIENT: ProxyDirection = ProxyDirection::ClientToUpstream;
const FROM_BROKER: ProxyDirection = ProxyDirection::UpstreamToClient;
/// What the Protocol tab shows in place of a token.
const TOKEN_PLACEHOLDER: &[u8] = b"[REDACTED SASL token]";
const PASSWORD: &[u8] = b"fixture-Passw0rd-do-not-leak";

/// `SaslHandshake` request, header v1 (`client_id` = "client").
fn sasl_handshake_request(version: i16, corr_id: i32, mechanism: &str) -> Vec<u8> {
    let mut frame = Vec::new();
    frame.extend_from_slice(&17i16.to_be_bytes());
    frame.extend_from_slice(&version.to_be_bytes());
    frame.extend_from_slice(&corr_id.to_be_bytes());
    frame.extend_from_slice(&6i16.to_be_bytes());
    frame.extend_from_slice(b"client");
    frame.extend_from_slice(&i16::try_from(mechanism.len()).unwrap().to_be_bytes());
    frame.extend_from_slice(mechanism.as_bytes());
    frame
}

/// `SaslHandshake` response: `corr_id`, no error, the one mechanism.
fn sasl_handshake_response(corr_id: i32, mechanism: &str) -> Vec<u8> {
    let mut frame = Vec::new();
    frame.extend_from_slice(&corr_id.to_be_bytes());
    frame.extend_from_slice(&0i16.to_be_bytes());
    frame.extend_from_slice(&1i32.to_be_bytes());
    frame.extend_from_slice(&i16::try_from(mechanism.len()).unwrap().to_be_bytes());
    frame.extend_from_slice(mechanism.as_bytes());
    frame
}

/// `Metadata` v1 request for all topics: a real Kafka request.
fn metadata_request(corr_id: i32) -> Vec<u8> {
    let mut frame = Vec::new();
    frame.extend_from_slice(&3i16.to_be_bytes());
    frame.extend_from_slice(&1i16.to_be_bytes());
    frame.extend_from_slice(&corr_id.to_be_bytes());
    frame.extend_from_slice(&6i16.to_be_bytes());
    frame.extend_from_slice(b"client");
    frame.extend_from_slice(&(-1i32).to_be_bytes());
    frame
}

fn holds(haystack: &[u8], needle: &[u8]) -> bool {
    haystack
        .windows(needle.len())
        .any(|window| window == needle)
}

/// The inspector copy of each frame of one connection, in order.
fn tap(corr_map: &CorrelationMap, frames: &[(ProxyDirection, &[u8])]) -> Vec<ProtoEvent> {
    frames
        .iter()
        .map(|(direction, frame)| {
            build_proto_event(*direction, ConnectionId(1), 9092, frame, corr_map).unwrap()
        })
        .collect()
}

/// The frames of a fresh connection that opens with a `SaslHandshake`
/// v0 for `mechanism`, answered, followed by `after`. Returns the
/// events of `after` only.
fn after_handshake_v0(mechanism: &str, after: &[(ProxyDirection, &[u8])]) -> Vec<ProtoEvent> {
    let corr_map = CorrelationMap::default();
    tap(
        &corr_map,
        &[
            (FROM_CLIENT, &sasl_handshake_request(0, 1, mechanism)),
            (FROM_BROKER, &sasl_handshake_response(1, mechanism)),
        ],
    );
    tap(&corr_map, after)
}

/// The event is a redacted token: placeholder for a body, and header
/// fields that owe nothing to the frame's bytes.
fn is_redacted_token(event: &ProtoEvent, frame: &[u8]) -> bool {
    event.payload.get(4..) == Some(TOKEN_PLACEHOLDER)
        && event.api_key == 36
        && event.api_version == 0
        && event.corr_id == 0
        && event.payload_size == frame.len() + 4
}

/// The event is the frame as sent, read as a Kafka request.
fn is_plain_request(event: &ProtoEvent, frame: &[u8]) -> bool {
    event.payload.get(4..) == Some(frame) && event.api_key == i32::from(frame[1])
}

/// kafka-python <= 2.0.2, byte for byte: `SaslHandShakeRequest[0]`, then
/// `user \0 user \0 password` behind a size prefix, answered by an
/// empty frame.
#[test]
fn plain_token_after_a_sasl_handshake_v0_never_reaches_the_inspector() {
    let token = [b"svc-orders\0svc-orders\0".as_slice(), PASSWORD].concat();
    let metadata = metadata_request(2);
    let corr_map = CorrelationMap::default();
    let handshake = tap(
        &corr_map,
        &[
            (FROM_CLIENT, &sasl_handshake_request(0, 1, "PLAIN")),
            (FROM_BROKER, &sasl_handshake_response(1, "PLAIN")),
        ],
    );
    let events = tap(
        &corr_map,
        &[
            (FROM_CLIENT, &token),
            (FROM_BROKER, &[]),
            (FROM_CLIENT, &metadata),
        ],
    );

    // The handshake itself carries no secret and is shown as it is.
    assert_eq!((handshake[0].api_key, handshake[1].api_key), (17, 17));
    assert!(
        !holds(&events[0].payload, PASSWORD),
        "the SASL/PLAIN password is in the inspector copy"
    );
    assert!(is_redacted_token(&events[0], &token));
    assert!(is_redacted_token(&events[1], &[]));
    // The exchange is over: the next request is inspected and tracked.
    assert!(is_plain_request(&events[2], &metadata));
    assert!(corr_map.take_response(2).is_some());
}

/// Empty authzid (`\0 user \0 password`, the Java and librdkafka PLAIN
/// clients). With a user name led by a capital letter the first two
/// bytes read as a real API key (0x00 'A' = 65).
#[test]
fn plain_token_that_reads_as_an_api_key_is_redacted_all_the_same() {
    let token = [b"\0Admin01\0".as_slice(), PASSWORD].concat();
    assert_eq!(peek_request_header(&token).unwrap().api_key, 65);

    let events = after_handshake_v0("PLAIN", &[(FROM_CLIENT, &token)]);

    assert!(
        !holds(&events[0].payload, PASSWORD),
        "the SASL/PLAIN password is in the inspector copy"
    );
    assert!(is_redacted_token(&events[0], &token));
}

/// SCRAM over the same framing: two round trips, four bare frames.
/// `proxy_redact.rs` says why the broker's two matter as much as the
/// client's.
#[test]
fn scram_exchange_after_a_sasl_handshake_v0_never_reaches_the_inspector() {
    let exchange: [(ProxyDirection, &[u8]); 4] = [
        (FROM_CLIENT, b"n,,n=svc-orders,r=fixtureclientnonce"),
        (
            FROM_BROKER,
            b"r=fixtureclientnoncefixtureservernonce,s=Zml4dHVyZS1zYWx0,i=4096",
        ),
        (
            FROM_CLIENT,
            b"c=biws,r=fixtureclientnoncefixtureservernonce,p=Zml4dHVyZS1jbGllbnQtcHJvb2Y=",
        ),
        (FROM_BROKER, b"v=Zml4dHVyZS1zZXJ2ZXItc2lnbmF0dXJl"),
    ];
    let metadata = metadata_request(2);
    let mut frames = exchange.to_vec();
    frames.push((FROM_CLIENT, &metadata));

    for mechanism in ["SCRAM-SHA-256", "SCRAM-SHA-512"] {
        let events = after_handshake_v0(mechanism, &frames);

        for (event, (_, token)) in events.iter().zip(exchange) {
            assert!(
                is_redacted_token(event, token),
                "{mechanism}: {:?} is in the inspector copy",
                String::from_utf8_lossy(token)
            );
        }
        assert!(is_plain_request(&events[4], &metadata), "{mechanism}");
    }
}

/// A token may be, byte for byte, a valid Kafka request. What ends a
/// PLAIN or SCRAM exchange is the broker's side of it, never the look
/// of a client frame.
#[test]
fn a_token_shaped_like_a_request_does_not_end_a_plain_or_scram_exchange() {
    let lookalike = metadata_request(2);

    // PLAIN: the broker has not acknowledged yet.
    let plain = after_handshake_v0(
        "PLAIN",
        &[
            (FROM_CLIENT, b"\0u\0p"),
            (FROM_CLIENT, &lookalike),
            (FROM_BROKER, &[]),
            (FROM_CLIENT, &lookalike),
        ],
    );
    assert!(is_redacted_token(&plain[1], &lookalike));
    assert!(is_plain_request(&plain[3], &lookalike));

    // SCRAM: the look-alike sits where the client-final message goes.
    let scram = after_handshake_v0(
        "SCRAM-SHA-256",
        &[
            (FROM_CLIENT, b"n,,n=u,r=nonce"),
            (FROM_BROKER, b"r=noncenonce,s=c2FsdA==,i=4096"),
            (FROM_CLIENT, &lookalike),
            (FROM_BROKER, b"v=c2lnbmF0dXJl"),
            (FROM_CLIENT, &lookalike),
        ],
    );
    assert!(is_redacted_token(&scram[2], &lookalike));
    assert!(is_plain_request(&scram[4], &lookalike));
}

/// Kafka's PLAIN success is an empty frame; a failure closes the
/// connection. Anything else from the broker is not the end.
#[test]
fn plain_exchange_stays_closed_until_the_broker_answers_with_an_empty_frame() {
    let metadata = metadata_request(2);

    let events = after_handshake_v0(
        "PLAIN",
        &[
            (FROM_CLIENT, b"\0u\0p"),
            (FROM_BROKER, b"not the empty success frame"),
            (FROM_CLIENT, &metadata),
        ],
    );

    assert!(is_redacted_token(
        &events[1],
        b"not the empty success frame"
    ));
    assert!(is_redacted_token(&events[2], &metadata));
}

/// OAUTHBEARER (RFC 7628): an empty answer is success. An error is a
/// JSON document, answered by a lone 0x01, after which the broker
/// fails the exchange; the bearer token stays out all along.
#[test]
fn oauthbearer_exchange_ends_on_the_empty_success_and_not_on_an_error() {
    let token: &[u8] = b"n,,\x01auth=Bearer fixture.bearer.token\x01\x01";
    let metadata = metadata_request(2);

    let accepted = after_handshake_v0(
        "OAUTHBEARER",
        &[
            (FROM_CLIENT, token),
            (FROM_BROKER, &[]),
            (FROM_CLIENT, &metadata),
        ],
    );
    assert!(is_redacted_token(&accepted[0], token));
    assert!(is_plain_request(&accepted[2], &metadata));

    let error: &[u8] = br#"{"status":"invalid_token"}"#;
    let refused = after_handshake_v0(
        "OAUTHBEARER",
        &[
            (FROM_CLIENT, token),
            (FROM_BROKER, error),
            (FROM_CLIENT, b"\x01"),
            (FROM_CLIENT, &metadata),
        ],
    );
    assert!(is_redacted_token(&refused[0], token));
    assert!(is_redacted_token(&refused[1], error));
    assert!(is_redacted_token(&refused[2], b"\x01"));
    assert!(is_redacted_token(&refused[3], &metadata));
}

/// GSSAPI (RFC 4752) has no fixed length and ends on a client message.
/// Its tokens are Kerberos tokens, which start with 0x60, or with a
/// two-byte id such as 05 04 for the final wrap token (RFC 4121), or
/// are empty: never with the 0x00 every Kafka API key starts with. The
/// first frame that is a Kafka request is therefore the end.
#[test]
fn gssapi_exchange_ends_at_the_first_kafka_request() {
    let ap_req = [
        b"\x60\x82\x02\x10\x06\x09\x2a\x86".as_slice(),
        b"fixture-ticket",
    ]
    .concat();
    let ap_rep = [
        b"\x60\x81\x99\x06\x09\x2a\x86\x48".as_slice(),
        b"fixture-reply",
    ]
    .concat();
    let offer = [
        b"\x05\x04\x01\xff\x00\x0c\x00\x00".as_slice(),
        b"fixture-offer",
    ]
    .concat();
    let choice = [
        b"\x05\x04\x00\xff\x00\x0c\x00\x00".as_slice(),
        b"fixture-authzid",
    ]
    .concat();
    let metadata = metadata_request(2);

    let corr_map = CorrelationMap::default();
    tap(
        &corr_map,
        &[
            (FROM_CLIENT, &sasl_handshake_request(0, 1, "GSSAPI")),
            (FROM_BROKER, &sasl_handshake_response(1, "GSSAPI")),
        ],
    );
    let events = tap(
        &corr_map,
        &[
            (FROM_CLIENT, &ap_req),
            (FROM_BROKER, &ap_rep),
            (FROM_CLIENT, &[]),
            (FROM_BROKER, &offer),
            (FROM_CLIENT, &choice),
            (FROM_CLIENT, &metadata),
        ],
    );

    for (event, token) in events.iter().zip([
        ap_req.as_slice(),
        ap_rep.as_slice(),
        b"".as_slice(),
        offer.as_slice(),
        choice.as_slice(),
    ]) {
        assert!(is_redacted_token(event, token), "{token:02x?}");
    }
    assert!(is_plain_request(&events[5], &metadata));
    assert!(corr_map.take_response(2).is_some());
}

/// A mechanism this build does not know gives no way to tell where
/// its exchange ends: the connection stays redacted to its end.
#[test]
fn unknown_mechanism_keeps_the_connection_redacted() {
    let metadata = metadata_request(2);

    let events = after_handshake_v0(
        "X-FIXTURE-MECHANISM",
        &[
            (FROM_CLIENT, b"opaque client token"),
            (FROM_BROKER, &[]),
            (FROM_CLIENT, &metadata),
            (FROM_BROKER, b"opaque broker token"),
        ],
    );

    assert!(is_redacted_token(&events[2], &metadata));
    assert!(is_redacted_token(&events[3], b"opaque broker token"));
}

/// A request sent ahead of the handshake is answered ahead of it: that
/// response, and the handshake's own, are Kafka frames, not tokens.
#[test]
fn responses_still_due_when_the_handshake_is_sent_are_not_taken_for_tokens() {
    let earlier_response = [9i32.to_be_bytes().as_slice(), b"metadata body"].concat();
    let corr_map = CorrelationMap::default();

    let events = tap(
        &corr_map,
        &[
            (FROM_CLIENT, &metadata_request(9)),
            (FROM_CLIENT, &sasl_handshake_request(0, 10, "PLAIN")),
            (FROM_BROKER, &earlier_response),
            (FROM_BROKER, &sasl_handshake_response(10, "PLAIN")),
            (FROM_CLIENT, b"\0u\0p"),
        ],
    );

    assert_eq!(events[2].api_key, 3);
    assert!(holds(&events[2].payload, b"metadata body"));
    assert_eq!(events[3].api_key, 17);
    assert!(is_redacted_token(&events[4], b"\0u\0p"));
}

/// Tokens are not requests: they do not wait for a response in the
/// correlation map, and a broker token does not consume an entry
/// whose correlation id its first four bytes happen to spell.
#[test]
fn sasl_tokens_leave_the_correlation_map_alone() {
    let client_token: &[u8] = b"n,,n=svc-orders,r=fixtureclientnonce";
    let broker_token: &[u8] = b"r=fixtureclientnoncefixtureservernonce,s=c2FsdA==,i=4096";
    let spelled_by_client = peek_request_header(client_token).unwrap().corr_id;
    let spelled_by_broker = i32::from_be_bytes(*broker_token.first_chunk::<4>().unwrap());
    let corr_map = CorrelationMap::default();
    tap(
        &corr_map,
        &[
            (FROM_CLIENT, &sasl_handshake_request(0, 1, "SCRAM-SHA-256")),
            (FROM_BROKER, &sasl_handshake_response(1, "SCRAM-SHA-256")),
        ],
    );
    let header = peek_request_header(&metadata_request(spelled_by_broker)).unwrap();
    corr_map.record_request(spelled_by_broker, header).unwrap();

    tap(
        &corr_map,
        &[(FROM_CLIENT, client_token), (FROM_BROKER, broker_token)],
    );

    assert!(corr_map.take_response(spelled_by_client).is_none());
    assert!(corr_map.take_response(spelled_by_broker).is_some());
}

/// `SaslHandshake` v1 announces `SaslAuthenticate` requests, redacted
/// by their key already. What follows it are ordinary Kafka requests.
#[test]
fn sasl_handshake_v1_does_not_hide_the_requests_that_follow() {
    let metadata = metadata_request(2);
    let corr_map = CorrelationMap::default();

    let events = tap(
        &corr_map,
        &[
            (FROM_CLIENT, &sasl_handshake_request(1, 1, "PLAIN")),
            (FROM_BROKER, &sasl_handshake_response(1, "PLAIN")),
            (FROM_CLIENT, &metadata),
        ],
    );

    assert!(is_plain_request(&events[2], &metadata));
}

/// The state belongs to one connection.
#[test]
fn a_sasl_handshake_v0_on_one_connection_does_not_redact_another() {
    let metadata = metadata_request(2);
    let authenticating = CorrelationMap::default();
    let other = CorrelationMap::default();
    tap(
        &authenticating,
        &[(FROM_CLIENT, &sasl_handshake_request(0, 1, "PLAIN"))],
    );

    let events = tap(&other, &[(FROM_CLIENT, &metadata)]);

    assert!(is_plain_request(&events[0], &metadata));
}

/// Through the pump: the broker receives the token untouched, and the
/// ring behind the Protocol tab holds none of it.
#[tokio::test]
async fn pump_forwards_a_legacy_sasl_token_untouched_and_keeps_it_out_of_the_ring() {
    let token = [b"svc-orders\0svc-orders\0".as_slice(), PASSWORD].concat();
    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream_addr = upstream.local_addr().unwrap();
    let broker = tokio::spawn(async move {
        let (sock, _) = upstream.accept().await.unwrap();
        let mut framed = framed_kafka(sock);
        let _handshake = framed.next().await.unwrap().unwrap();
        framed
            .send(Bytes::from(sasl_handshake_response(1, "PLAIN")))
            .await
            .unwrap();
        let received = framed.next().await.unwrap().unwrap();
        framed.send(Bytes::new()).await.unwrap();
        received
    });
    let correlator = Arc::new(crate::correlator::ProtoCorrelator::new());
    let no_op_sink: crate::proxy_handle::RecordSink = Arc::new(|_msg| {});
    let handle = ProxyHandle::start(
        ProxyConfig::new(upstream_addr.to_string(), 0),
        Arc::clone(&correlator),
        no_op_sink,
    )
    .await
    .unwrap();

    let mut client = framed_kafka(TcpStream::connect(handle.local_addr()).await.unwrap());
    client
        .send(Bytes::from(sasl_handshake_request(0, 1, "PLAIN")))
        .await
        .unwrap();
    let _handshake_response = client.next().await.unwrap().unwrap();
    client.send(Bytes::from(token.clone())).await.unwrap();
    let ack = client.next().await.unwrap().unwrap();

    assert!(ack.is_empty());
    assert_eq!(broker.await.unwrap().as_ref(), token.as_slice());
    correlator.flush_analysis().await;
    let frames: Vec<_> = correlator
        .summaries(100)
        .iter()
        .filter_map(|summary| correlator.frame_detail(&summary.id))
        .collect();
    let names: Vec<&str> = frames.iter().map(|frame| frame.api_name.as_str()).collect();
    assert_eq!(
        names,
        [
            "SaslHandshakeRequest",
            "SaslHandshakeResponse",
            "SaslAuthenticateRequest",
            "SaslAuthenticateResponse"
        ]
    );
    for frame in &frames {
        assert!(
            !holds(&frame.raw_payload, PASSWORD)
                && !frame.payload_hex.contains(&hex::encode(PASSWORD)),
            "the SASL/PLAIN password is in the ring: {}",
            frame.api_name
        );
    }
    handle.stop().await;
}

/// The JVM tap feeds the same `build_proto_event_at` from the agent's
/// socket: same exchange, written in the agent's wire format.
#[cfg(unix)]
#[tokio::test]
async fn jvm_tap_keeps_a_legacy_sasl_token_out_of_the_ring() {
    use crate::jvm_tap::{JvmTapConfig, JvmTapHandle};

    /// Agent frame: direction, two clocks, connection id, length, then
    /// the Kafka bytes with their own size prefix.
    fn agent_frame(direction: u8, kafka_frame: &[u8]) -> Vec<u8> {
        let mut out = vec![direction];
        out.extend_from_slice(&[0u8; 16]);
        out.extend_from_slice(&7u32.to_le_bytes());
        out.extend_from_slice(&u32::try_from(kafka_frame.len() + 4).unwrap().to_le_bytes());
        out.extend_from_slice(&u32::try_from(kafka_frame.len()).unwrap().to_be_bytes());
        out.extend_from_slice(kafka_frame);
        out
    }

    let token = [b"svc-orders\0svc-orders\0".as_slice(), PASSWORD].concat();
    let metadata = metadata_request(2);
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("tap.sock");
    let correlator = Arc::new(crate::correlator::ProtoCorrelator::new());
    let tap = JvmTapHandle::start(JvmTapConfig::new(socket.clone()), Arc::clone(&correlator))
        .await
        .unwrap();
    let mut agent = tokio::net::UnixStream::connect(&socket).await.unwrap();
    for (direction, frame) in [
        (0u8, sasl_handshake_request(0, 1, "PLAIN")),
        (1, sasl_handshake_response(1, "PLAIN")),
        (0, token),
        (1, Vec::new()),
        (0, metadata.clone()),
    ] {
        agent
            .write_all(&agent_frame(direction, &frame))
            .await
            .unwrap();
    }

    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            correlator.flush_analysis().await;
            if correlator.summaries(100).len() >= 5 {
                return;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let frames: Vec<_> = correlator
        .summaries(100)
        .iter()
        .filter_map(|summary| correlator.frame_detail(&summary.id))
        .collect();
    for frame in &frames {
        assert!(
            !holds(&frame.raw_payload, PASSWORD),
            "the SASL/PLAIN password is in the ring: {}",
            frame.api_name
        );
    }
    assert_eq!(frames[2].api_name, "SaslAuthenticateRequest");
    assert_eq!(frames[4].api_name, "MetadataRequest");
    assert!(holds(&frames[4].raw_payload, &metadata));
    drop(agent);
    tap.stop().await;
}

// ── Pre-KIP-152 SASL: where the exchange opens, restarts and ends ──────────
//
// The exchange is a belief about what the frames are, held for the
// inspector's sake. It opens on a handshake the broker accepts, starts
// over on a new one, ends where the mechanism says, and changes
// nothing of what the pump forwards or rewrites.

/// `SaslHandshake` v0 response: `corr_id`, the broker's verdict, the
/// mechanisms it enables.
fn sasl_handshake_verdict(corr_id: i32, error_code: i16, enabled: &[&str]) -> Vec<u8> {
    let mut frame = Vec::new();
    frame.extend_from_slice(&corr_id.to_be_bytes());
    frame.extend_from_slice(&error_code.to_be_bytes());
    frame.extend_from_slice(&i32::try_from(enabled.len()).unwrap().to_be_bytes());
    for mechanism in enabled {
        frame.extend_from_slice(&i16::try_from(mechanism.len()).unwrap().to_be_bytes());
        frame.extend_from_slice(mechanism.as_bytes());
    }
    frame
}

/// The event is the frame as received, paired with a request of
/// `api_key`.
fn is_plain_response(event: &ProtoEvent, frame: &[u8], api_key: i32) -> bool {
    event.payload.get(4..) == Some(frame) && event.api_key == api_key
}

const SCRAM_CLIENT_FIRST: &[u8] = b"n,,n=svc-orders,r=fixtureclientnonce";
const SCRAM_SERVER_FIRST: &[u8] =
    b"r=fixtureclientnoncefixtureservernonce,s=Zml4dHVyZS1zYWx0,i=4096";
const SCRAM_CLIENT_FINAL: &[u8] =
    b"c=biws,r=fixtureclientnoncefixtureservernonce,p=Zml4dHVyZS1jbGllbnQtcHJvb2Y=";
const SCRAM_SERVER_FINAL: &[u8] = b"v=Zml4dHVyZS1zZXJ2ZXItc2lnbmF0dXJl";

/// A broker that refuses the handshake is sent no token: the Java
/// client fails on any code but 0 (`SaslClientAuthenticator::
/// handleSaslHandshakeResponse`). 33 is a mechanism the listener does
/// not enable (`SaslServerAuthenticator::handleHandshakeRequest`); 34
/// is a listener that does not do SASL at all (`KafkaApis::
/// handleSaslHandshakeRequest`), and that connection carries on in
/// plain Kafka.
#[test]
fn refused_sasl_handshake_v0_does_not_open_the_exchange() {
    let metadata = metadata_request(2);
    let metadata_response = [2i32.to_be_bytes().as_slice(), b"metadata body"].concat();

    for (error_code, enabled) in [(33i16, vec!["SCRAM-SHA-512"]), (34, vec![])] {
        let corr_map = CorrelationMap::default();

        let events = tap(
            &corr_map,
            &[
                (FROM_CLIENT, &sasl_handshake_request(0, 1, "PLAIN")),
                (
                    FROM_BROKER,
                    &sasl_handshake_verdict(1, error_code, &enabled),
                ),
                (FROM_CLIENT, &metadata),
                (FROM_BROKER, &metadata_response),
            ],
        );

        assert_eq!(events[1].api_key, 17, "error {error_code}");
        assert!(
            is_plain_request(&events[2], &metadata),
            "error {error_code}: the request after a refused handshake is hidden"
        );
        assert!(
            is_plain_response(&events[3], &metadata_response, 3),
            "error {error_code}: the response after a refused handshake is hidden"
        );
    }
}

/// A `SaslHandshake` v0 sent while an exchange is open starts a new
/// one: it is a Kafka request, shown as one, and what follows is
/// counted from zero. Counted as a token, it would end a SCRAM
/// exchange a round trip early and leave the client's next message in
/// the clear.
#[test]
fn a_new_sasl_handshake_v0_restarts_the_exchange() {
    let again = sasl_handshake_request(0, 5, "SCRAM-SHA-256");
    let agreed = sasl_handshake_verdict(5, 0, &["SCRAM-SHA-256"]);
    let metadata = metadata_request(6);

    let events = after_handshake_v0(
        "SCRAM-SHA-256",
        &[
            (FROM_CLIENT, SCRAM_CLIENT_FIRST),
            (FROM_BROKER, SCRAM_SERVER_FIRST),
            (FROM_CLIENT, &again),
            (FROM_BROKER, &agreed),
            (FROM_CLIENT, SCRAM_CLIENT_FIRST),
            (FROM_BROKER, SCRAM_SERVER_FIRST),
            (FROM_CLIENT, SCRAM_CLIENT_FINAL),
            (FROM_BROKER, SCRAM_SERVER_FINAL),
            (FROM_CLIENT, &metadata),
        ],
    );

    assert!(
        is_plain_request(&events[2], &again),
        "the new handshake is counted as a token"
    );
    assert!(is_plain_response(&events[3], &agreed, 17));
    for (event, token) in events[4..8].iter().zip([
        SCRAM_CLIENT_FIRST,
        SCRAM_SERVER_FIRST,
        SCRAM_CLIENT_FINAL,
        SCRAM_SERVER_FINAL,
    ]) {
        assert!(
            is_redacted_token(event, token),
            "{:?} is in the inspector copy",
            String::from_utf8_lossy(token)
        );
    }
    assert!(is_plain_request(&events[8], &metadata));
}

/// The restart takes the mechanism of the new handshake: a connection
/// held redacted by a mechanism this build does not know is read
/// again once it has gone through PLAIN.
#[test]
fn a_new_sasl_handshake_v0_replaces_the_mechanism_of_the_open_exchange() {
    let again = sasl_handshake_request(0, 5, "PLAIN");
    let metadata = metadata_request(6);

    let events = after_handshake_v0(
        "X-FIXTURE-MECHANISM",
        &[
            (FROM_CLIENT, b"opaque client token"),
            (FROM_CLIENT, &again),
            (FROM_BROKER, &sasl_handshake_verdict(5, 0, &["PLAIN"])),
            (FROM_CLIENT, b"\0u\0p"),
            (FROM_BROKER, &[]),
            (FROM_CLIENT, &metadata),
        ],
    );

    assert!(is_plain_request(&events[1], &again));
    assert!(is_redacted_token(&events[3], b"\0u\0p"));
    assert!(is_plain_request(&events[5], &metadata));
}

/// A frame with the header of a `SaslHandshake` v0 that is not one to
/// its last byte starts the exchange over all the same, and stays
/// hidden: that can only prolong the redaction. The connection is the
/// reviewer's replay, an id used again while a SCRAM exchange is half
/// way. Counted as a token, the frame and its answer complete the
/// stale count, and the next client-first message is in the clear.
#[test]
fn a_frame_with_the_header_of_a_sasl_handshake_v0_can_only_prolong_the_redaction() {
    let mut longer = sasl_handshake_request(0, 5, "SCRAM-SHA-256");
    longer.extend_from_slice(b"\0\0");
    let metadata = metadata_request(6);

    let events = after_handshake_v0(
        "SCRAM-SHA-256",
        &[
            (FROM_CLIENT, SCRAM_CLIENT_FIRST),
            (FROM_BROKER, SCRAM_SERVER_FIRST),
            (FROM_CLIENT, &longer),
            (
                FROM_BROKER,
                &sasl_handshake_verdict(5, 0, &["SCRAM-SHA-256"]),
            ),
            (FROM_CLIENT, SCRAM_CLIENT_FIRST),
            (FROM_BROKER, SCRAM_SERVER_FIRST),
            (FROM_CLIENT, SCRAM_CLIENT_FINAL),
            (FROM_BROKER, SCRAM_SERVER_FINAL),
            (FROM_CLIENT, &metadata),
        ],
    );

    assert!(is_redacted_token(&events[2], &longer));
    for (event, token) in events[4..8].iter().zip([
        SCRAM_CLIENT_FIRST,
        SCRAM_SERVER_FIRST,
        SCRAM_CLIENT_FINAL,
        SCRAM_SERVER_FINAL,
    ]) {
        assert!(
            is_redacted_token(event, token),
            "{:?} is in the inspector copy",
            String::from_utf8_lossy(token)
        );
    }
    // Nothing the inspector saw answered a handshake: still hidden.
    assert!(is_redacted_token(&events[8], &metadata));
}

/// Inside an exchange, only a frame that is a `SaslHandshake` v0
/// request to its last byte is shown. A frame that merely begins like
/// one stays out.
#[test]
fn a_token_that_only_starts_like_a_sasl_handshake_v0_stays_a_token() {
    let mut longer = sasl_handshake_request(0, 5, "PLAIN");
    longer.extend_from_slice(PASSWORD);
    let whole = sasl_handshake_request(0, 5, "PLAIN");
    let shorter = &whole[..12];

    let events = after_handshake_v0(
        "X-FIXTURE-MECHANISM",
        &[(FROM_CLIENT, &longer), (FROM_CLIENT, shorter)],
    );

    assert!(
        !holds(&events[0].payload, PASSWORD),
        "bytes behind a handshake-shaped start are in the inspector copy"
    );
    assert!(is_redacted_token(&events[0], &longer));
    assert!(is_redacted_token(&events[1], shorter));
}

/// Kafka's PLAIN and OAUTHBEARER success is an empty frame answering
/// the client's message. An empty frame that comes ahead of that
/// message answers nothing and ends nothing: the token that follows is
/// still a token.
#[test]
fn an_empty_broker_frame_ahead_of_the_client_message_does_not_end_the_exchange() {
    let plain = [b"\0svc-orders\0".as_slice(), PASSWORD].concat();
    let bearer: &[u8] = b"n,,\x01auth=Bearer fixture.bearer.token\x01\x01";
    let metadata = metadata_request(2);

    for (mechanism, token) in [("PLAIN", plain.as_slice()), ("OAUTHBEARER", bearer)] {
        let events = after_handshake_v0(
            mechanism,
            &[
                (FROM_BROKER, &[]),
                (FROM_CLIENT, token),
                (FROM_BROKER, &[]),
                (FROM_CLIENT, &metadata),
            ],
        );

        assert!(is_redacted_token(&events[0], &[]), "{mechanism}");
        assert!(
            is_redacted_token(&events[1], token),
            "{mechanism}: the token is in the inspector copy"
        );
        assert!(is_redacted_token(&events[2], &[]), "{mechanism}");
        assert!(is_plain_request(&events[3], &metadata), "{mechanism}");
    }
}

/// SCRAM ends on the broker's answer to the client's second message.
/// Two frames from the broker ahead of that message are not it.
#[test]
fn two_broker_frames_ahead_of_the_scram_client_final_message_do_not_end_the_exchange() {
    let unexpected: &[u8] = b"a second frame nothing asked for";
    let metadata = metadata_request(2);

    for mechanism in ["SCRAM-SHA-256", "SCRAM-SHA-512"] {
        let events = after_handshake_v0(
            mechanism,
            &[
                (FROM_CLIENT, SCRAM_CLIENT_FIRST),
                (FROM_BROKER, SCRAM_SERVER_FIRST),
                (FROM_BROKER, unexpected),
                (FROM_CLIENT, SCRAM_CLIENT_FINAL),
                (FROM_BROKER, SCRAM_SERVER_FINAL),
                (FROM_CLIENT, &metadata),
            ],
        );

        assert!(
            is_redacted_token(&events[3], SCRAM_CLIENT_FINAL),
            "{mechanism}: the client proof is in the inspector copy"
        );
        assert!(
            is_redacted_token(&events[4], SCRAM_SERVER_FINAL),
            "{mechanism}"
        );
        assert!(is_plain_request(&events[5], &metadata), "{mechanism}");
    }
}

/// `Metadata` v12 request, encoded by the protocol crate.
fn metadata_v12_request(corr_id: i32) -> Vec<u8> {
    use kafka_protocol::messages::{MetadataRequest, RequestHeader};

    let mut header = RequestHeader::default();
    header.request_api_key = ApiKey::Metadata as i16;
    header.request_api_version = 12;
    header.correlation_id = corr_id;
    header.client_id = Some(StrBytes::from_static_str("client"));
    let mut out = BytesMut::new();
    header
        .encode(&mut out, ApiKey::Metadata.request_header_version(12))
        .unwrap();
    MetadataRequest::default().encode(&mut out, 12).unwrap();
    out.to_vec()
}

/// `Metadata` v12 response naming two brokers far away.
fn metadata_v12_response(corr_id: i32) -> Vec<u8> {
    let mut frame =
        build_metadata_response_bytes(12, vec![(1, "kafka-mb-1", 39092), (2, "kafka-mb-2", 39093)]);
    frame[..4].copy_from_slice(&corr_id.to_be_bytes());
    frame
}

/// The broker hosts a `Metadata` v12 response sends the client to.
fn advertised_hosts(frame: &Bytes) -> Vec<String> {
    let mut buf = frame.clone();
    ResponseHeader::decode(&mut buf, ApiKey::Metadata.response_header_version(12)).unwrap();
    MetadataResponse::decode(&mut buf, 12)
        .unwrap()
        .brokers
        .iter()
        .map(|broker| broker.host.to_string())
        .collect()
}

/// One connection through `run_pump_with_rewrite`, as each end saw it.
struct ThroughThePump {
    to_broker: Vec<Bytes>,
    to_client: Vec<Bytes>,
    /// What the Protocol tab holds of it, in order.
    inspected: Vec<crate::correlator::ProtoFrame>,
}

impl ThroughThePump {
    fn names(&self) -> Vec<&str> {
        self.inspected
            .iter()
            .map(|frame| frame.api_name.as_str())
            .collect()
    }
}

/// Plays `round_trips` (a frame from the client, the broker's answer)
/// in order on one connection through the pump.
async fn through_the_pump(
    broker_map: &Arc<BrokerMap>,
    conn_id: u64,
    round_trips: &[(Vec<u8>, Vec<u8>)],
) -> ThroughThePump {
    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream_addr = upstream.local_addr().unwrap();
    let answers: Vec<Vec<u8>> = round_trips
        .iter()
        .map(|(_, answer)| answer.clone())
        .collect();
    let broker = tokio::spawn(async move {
        let (sock, _) = upstream.accept().await.unwrap();
        let mut framed = framed_kafka(sock);
        let mut received = Vec::new();
        for answer in answers {
            received.push(framed.next().await.unwrap().unwrap().freeze());
            framed.send(Bytes::from(answer)).await.unwrap();
        }
        received
    });
    let client_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client_addr = client_listener.local_addr().unwrap();
    let correlator = Arc::new(crate::correlator::ProtoCorrelator::new());
    let pump_correlator = Arc::clone(&correlator);
    let provisioner: Arc<dyn BrokerProvisioner> = Arc::clone(broker_map) as _;
    let pump = tokio::spawn(async move {
        let (client_sock, _) = client_listener.accept().await.unwrap();
        let upstream_sock = TcpStream::connect(upstream_addr).await.unwrap();
        let no_op_sink: crate::proxy_handle::RecordSink = Arc::new(|_msg| {});
        run_pump_with_rewrite(
            ConnectionId(conn_id),
            0,
            framed_kafka(client_sock),
            upstream_sock,
            pump_correlator,
            Arc::new(CorrelationMap::default()),
            provisioner,
            no_op_sink,
            Arc::new(crate::proxy_topic_ids::TopicIdMap::new()),
        )
        .await
    });

    let played = tokio::time::timeout(Duration::from_secs(10), async {
        let mut client = framed_kafka(TcpStream::connect(client_addr).await.unwrap());
        let mut to_client = Vec::new();
        for (request, _) in round_trips {
            client.send(Bytes::from(request.clone())).await.unwrap();
            to_client.push(client.next().await.unwrap().unwrap().freeze());
        }
        let to_broker = broker.await.unwrap();
        drop(client);
        pump.await.unwrap().unwrap();
        (to_broker, to_client)
    })
    .await;
    // `Err` here is the ten seconds running out, not a refusal.
    let (to_broker, to_client) = played.unwrap();

    correlator.flush_analysis().await;
    let inspected = correlator
        .summaries(100)
        .iter()
        .filter_map(|summary| correlator.frame_detail(&summary.id))
        .collect();
    ThroughThePump {
        to_broker,
        to_client,
        inspected,
    }
}

/// What the pump forwards owes nothing to what the inspector is shown.
/// A connection held redacted to its end receives, byte for byte, what
/// a connection that never spoke SASL receives: the same `Metadata`
/// response, rewritten to the same local listeners. Left as the broker
/// sent it, it would walk the client around Kapture.
#[tokio::test]
async fn pump_forwards_and_rewrites_the_same_inside_and_outside_a_sasl_exchange() {
    let broker_map = Arc::new(BrokerMap::new());
    let metadata = metadata_v12_request(42);
    let advertised = metadata_v12_response(42);
    let handshake = sasl_handshake_request(0, 1, "X-FIXTURE-MECHANISM");
    let token = b"opaque client token".to_vec();

    let outside = through_the_pump(&broker_map, 1, &[(metadata.clone(), advertised.clone())]).await;
    let inside = through_the_pump(
        &broker_map,
        2,
        &[
            (
                handshake.clone(),
                sasl_handshake_verdict(1, 0, &["X-FIXTURE-MECHANISM"]),
            ),
            (token.clone(), b"opaque broker token".to_vec()),
            (metadata.clone(), advertised.clone()),
        ],
    )
    .await;

    // Outside: the reference. Both brokers now point at local listeners.
    let rewritten = &outside.to_client[0];
    assert_eq!(advertised_hosts(rewritten), ["127.0.0.1", "127.0.0.1"]);
    assert_eq!(outside.names(), ["MetadataRequest", "MetadataResponse"]);

    // Inside: the round trip went through while the connection was
    // redacted, and the inspector holds none of it...
    assert_eq!(
        inside.names()[4..],
        ["SaslAuthenticateRequest", "SaslAuthenticateResponse"]
    );
    assert!(inside
        .inspected
        .iter()
        .all(|frame| !holds(&frame.raw_payload, b"kafka-mb-1")));
    // ...yet each end received what it would have received outside.
    assert_eq!(
        advertised_hosts(&inside.to_client[2]),
        ["127.0.0.1", "127.0.0.1"],
        "a Metadata response went to the client with the brokers' own addresses"
    );
    assert_eq!(inside.to_client[2], *rewritten);
    assert_eq!(inside.to_client[1].as_ref(), b"opaque broker token");
    assert_eq!(inside.to_broker, [handshake, token, metadata]);
}

/// The reviewer's connection, end to end: a handshake the listener
/// refuses with 34, then `Metadata`. Nothing is hidden and the
/// response is rewritten.
#[tokio::test]
async fn pump_reads_and_rewrites_what_follows_a_refused_sasl_handshake_v0() {
    let broker_map = Arc::new(BrokerMap::new());
    let metadata = metadata_v12_request(42);

    let refused = through_the_pump(
        &broker_map,
        1,
        &[
            (
                sasl_handshake_request(0, 1, "PLAIN"),
                sasl_handshake_verdict(1, 34, &[]),
            ),
            (metadata, metadata_v12_response(42)),
        ],
    )
    .await;

    assert_eq!(
        refused.names(),
        [
            "SaslHandshakeRequest",
            "SaslHandshakeResponse",
            "MetadataRequest",
            "MetadataResponse"
        ]
    );
    assert_eq!(
        advertised_hosts(&refused.to_client[1]),
        ["127.0.0.1", "127.0.0.1"]
    );
}

/// One frame of connection 1 through `tap_frame`: the event and what
/// the pump is told the frame answers.
fn tapped(corr_map: &CorrelationMap, direction: ProxyDirection, frame: &[u8]) -> Tapped {
    tap_frame(direction, ConnectionId(1), 9092, frame, corr_map, None, 0.0).unwrap()
}

/// The pump is told what a frame answers by the frame alone. Inside an
/// exchange the event is a placeholder; the answer is the one given
/// outside, and given once.
#[test]
fn what_a_frame_answers_on_the_wire_does_not_depend_on_the_sasl_exchange() {
    let metadata = metadata_request(2);
    let response = [2i32.to_be_bytes().as_slice(), b"metadata body"].concat();
    let outside = CorrelationMap::default();
    let inside = CorrelationMap::default();
    tap(
        &inside,
        &[
            (
                FROM_CLIENT,
                &sasl_handshake_request(0, 1, "X-FIXTURE-MECHANISM"),
            ),
            (
                FROM_BROKER,
                &sasl_handshake_response(1, "X-FIXTURE-MECHANISM"),
            ),
        ],
    );

    tapped(&outside, FROM_CLIENT, &metadata);
    let seen_outside = tapped(&outside, FROM_BROKER, &response);
    tapped(&inside, FROM_CLIENT, &metadata);
    let seen_inside = tapped(&inside, FROM_BROKER, &response);

    assert_eq!(seen_outside.answers, Some((3, 1)));
    assert_eq!(seen_outside.event.api_key, 3);
    assert_eq!(seen_inside.answers, seen_outside.answers);
    assert!(is_redacted_token(&seen_inside.event, &response));
    assert_eq!(tapped(&inside, FROM_BROKER, &response).answers, None);
    assert_eq!(tapped(&outside, FROM_BROKER, &response).answers, None);
}

/// Inside an exchange the frames are not kept for the inspector, but
/// they are for the pump, under the bound that holds outside: a client
/// that sends without reading is cut at the same request.
#[test]
fn requests_in_flight_are_bounded_inside_a_sasl_exchange_as_outside() {
    let send = |corr_map: &CorrelationMap, corr_id: usize| {
        let frame = metadata_request(i32::try_from(corr_id).unwrap());
        build_proto_event(FROM_CLIENT, ConnectionId(1), 9092, &frame, corr_map)
    };
    let outside = CorrelationMap::default();
    let inside = CorrelationMap::default();
    tap(
        &inside,
        &[
            (
                FROM_CLIENT,
                &sasl_handshake_request(0, 100_000, "X-FIXTURE-MECHANISM"),
            ),
            (
                FROM_BROKER,
                &sasl_handshake_response(100_000, "X-FIXTURE-MECHANISM"),
            ),
        ],
    );

    for corr_map in [&outside, &inside] {
        for corr_id in 0..MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION {
            send(corr_map, corr_id).unwrap();
        }
        assert!(send(corr_map, 99_999).is_err());
        // One already in flight is not one more.
        assert!(send(corr_map, 0).is_ok());
    }
    assert!(is_redacted_token(
        &send(&inside, 1).unwrap(),
        &metadata_request(1)
    ));
}
