//! Rewrite Kafka responses that carry broker / coordinator host:port
//! so a client routing on those addresses comes back through Kapture
//! instead of bypassing us.
//!
//! Seven verbs need rewriting:
//!   - `MetadataResponse`        (api key 3)
//!   - `FindCoordinatorResponse` (api key 10)
//!   - `DescribeClusterResponse` (api key 60)
//!   - `ProduceResponse` v10+    (api key 0,  KIP-951 `node_endpoints[]`)
//!   - `FetchResponse`   v16+    (api key 1,  KIP-951 `node_endpoints[]`)
//!   - `ShareFetchResponse`       (api key 78, KIP-932 `node_endpoints[]`)
//!   - `ShareAcknowledgeResponse` (api key 79, KIP-932 `node_endpoints[]`)
//!
//! Produce/Fetch in v10+/v16+ embed an optional `node_endpoints[]`
//! array carrying redirect targets (follower fetch, tiered storage,
//! leader moves). Without rewriting those, modern Java clients —
//! Kafka Streams in particular — reconnect DIRECTLY to the upstream
//! broker advertised in the redirect, silently bypassing the proxy
//! for that partition's traffic. Share-group responses carry the same
//! array for the same purpose.
//!
//! All other responses are forwarded verbatim — they reference
//! brokers by `node_id` only and the client resolves the address
//! via the (already-rewritten) Metadata cache.

#![allow(clippy::wildcard_imports)]

use bytes::{Bytes, BytesMut};
use kafka_protocol::messages::{
    ApiKey, DescribeClusterResponse, FetchResponse, FindCoordinatorResponse, MetadataResponse,
    ProduceResponse, ResponseHeader, ShareAcknowledgeResponse, ShareFetchResponse,
};
use kafka_protocol::protocol::{Decodable, Encodable, Message, StrBytes};

use crate::proxy_provisioner::BrokerProvisioner;
use crate::proxy_topic_ids::TopicIdMap;

/// Try to rewrite a response frame body so its broker / coordinator
/// addresses point at our local proxy listeners.
///
/// `frame` is the raw response *body* as it came off the wire,
/// **without** the 4-byte length prefix (the codec already stripped
/// it). The first 4 bytes are the `correlation_id`, followed by the
/// optional response-header tagged fields, followed by the response
/// payload. The original response header is preserved when encoding so
/// flexible-version unknown tagged fields are not silently stripped.
///
/// Returns `Ok(Some(rewritten_bytes))` on a successful rewrite,
/// `Ok(None)` if the API doesn't need rewriting or the buffer was
/// untouched, `Err(_)` on decode/encode failure (caller logs and
/// forwards verbatim — never silently drop frames).
///
/// `frame` is the pump's own buffer: every response is decoded from it
/// without being copied first (`decode_shared`).
pub async fn rewrite_response_bytes(
    api_key: i16,
    api_version: i16,
    frame: &Bytes,
    provisioner: &dyn BrokerProvisioner,
    topic_ids: &TopicIdMap,
) -> Result<Option<Bytes>, RewriteError> {
    let Ok(api) = ApiKey::try_from(api_key) else {
        return Ok(None);
    };
    match api {
        ApiKey::Metadata => rewrite_metadata(api_version, frame, provisioner, topic_ids).await,
        ApiKey::FindCoordinator => rewrite_find_coordinator(api_version, frame, provisioner).await,
        ApiKey::DescribeCluster => rewrite_describe_cluster(api_version, frame, provisioner).await,
        // KIP-951 (Apache Kafka 3.6+): ProduceResponse v10+ and
        // FetchResponse v16+ carry `node_endpoints[]` so the broker
        // can redirect the client to a different node for that
        // partition (follower fetch, tiered storage, leader
        // moves). If we don't rewrite these to local listener
        // ports, the client reconnects DIRECTLY to the upstream and
        // bypasses Kapture for that partition — silently. Kafka
        // Streams hits this whenever its internal consumer follows
        // a redirect for streams-output / changelog topics.
        ApiKey::Produce if api_version >= 10 => {
            rewrite_produce(api_version, frame, provisioner).await
        }
        ApiKey::Fetch if api_version >= 16 => rewrite_fetch(api_version, frame, provisioner).await,
        // KIP-932 share groups: both responses carry `node_endpoints[]`
        // in every version, with the meaning it has on Fetch. A version
        // the vendored crate does not decode is left to the catch-all:
        // it could only fail here, on every response.
        ApiKey::ShareFetch if decodes::<ShareFetchResponse>(api_version) => {
            rewrite_share_fetch(api_version, frame, provisioner).await
        }
        ApiKey::ShareAcknowledge if decodes::<ShareAcknowledgeResponse>(api_version) => {
            rewrite_share_acknowledge(api_version, frame, provisioner).await
        }
        _ => Ok(None),
    }
}

/// [`rewrite_response_bytes`] for a frame held as a slice.
#[cfg(test)]
pub async fn rewrite_response(
    api_key: i16,
    api_version: i16,
    frame: &[u8],
    provisioner: &dyn BrokerProvisioner,
    topic_ids: &TopicIdMap,
) -> Result<Option<Bytes>, RewriteError> {
    let frame = Bytes::copy_from_slice(frame);
    rewrite_response_bytes(api_key, api_version, &frame, provisioner, topic_ids).await
}

/// Whether the vendored crate decodes `T` at `version`.
fn decodes<T: Message>(version: i16) -> bool {
    (T::VERSIONS.min..=T::VERSIONS.max).contains(&version)
}

/// Decode the header and body of a response out of the pump's buffer.
/// `frame.clone()` shares that buffer: the byte fields of the result,
/// record sets above all, are slices of it. Nothing of the response is
/// copied to find out that it carries no endpoint, the usual case.
fn decode_shared<T: Decodable>(
    api: ApiKey,
    version: i16,
    frame: &Bytes,
    what: &str,
) -> Result<(ResponseHeader, T), RewriteError> {
    let mut buf = frame.clone();
    let header = ResponseHeader::decode(&mut buf, api.response_header_version(version))
        .map_err(|e| RewriteError::Decode(format!("{what} header: {e}")))?;
    let body = T::decode(&mut buf, version)
        .map_err(|e| RewriteError::Decode(format!("{what} body: {e}")))?;
    Ok((header, body))
}

#[derive(Debug, thiserror::Error)]
pub enum RewriteError {
    #[error("decode failed: {0}")]
    Decode(String),
    #[error("encode failed: {0}")]
    Encode(String),
    #[error("listener bind failed for {host}:{port}: {err}")]
    Bind {
        host: String,
        port: u16,
        err: std::io::Error,
    },
}

async fn rewrite_metadata(
    version: i16,
    frame: &Bytes,
    provisioner: &dyn BrokerProvisioner,
    topic_ids: &TopicIdMap,
) -> Result<Option<Bytes>, RewriteError> {
    let (header, mut resp): (_, MetadataResponse) =
        decode_shared(ApiKey::Metadata, version, frame, "metadata")?;

    // Stash any (topic_id, name) pairs for later Fetch v13+ resolution.
    // Pre-v10 Metadata leaves topic_id at Uuid::nil() and TopicIdMap::record
    // skips that, so this is safe across all versions.
    for topic in &resp.topics {
        if let Some(name) = topic.name.as_ref() {
            topic_ids.record(topic.topic_id, name.0.to_string());
        }
    }

    for broker in &mut resp.brokers {
        let host = broker.host.to_string();
        let Ok(port) = u16::try_from(broker.port) else {
            continue;
        };
        if port == 0 {
            continue;
        }
        let local = provisioner
            .ensure(&host, port)
            .await
            .map_err(|err| RewriteError::Bind {
                host: host.clone(),
                port,
                err,
            })?;
        broker.host = StrBytes::from_string("127.0.0.1".to_owned());
        broker.port = i32::from(local);
    }

    encode_response(version, &resp, ApiKey::Metadata, &header)
}

async fn rewrite_find_coordinator(
    version: i16,
    frame: &Bytes,
    provisioner: &dyn BrokerProvisioner,
) -> Result<Option<Bytes>, RewriteError> {
    let (header, mut resp): (_, FindCoordinatorResponse) =
        decode_shared(ApiKey::FindCoordinator, version, frame, "find_coord")?;

    if version <= 3 {
        // Single coordinator at top level.
        let host = resp.host.to_string();
        if let Ok(port) = u16::try_from(resp.port) {
            if port != 0 {
                let local =
                    provisioner
                        .ensure(&host, port)
                        .await
                        .map_err(|err| RewriteError::Bind {
                            host: host.clone(),
                            port,
                            err,
                        })?;
                resp.host = StrBytes::from_string("127.0.0.1".to_owned());
                resp.port = i32::from(local);
            }
        }
    } else {
        for c in &mut resp.coordinators {
            let host = c.host.to_string();
            let Ok(port) = u16::try_from(c.port) else {
                continue;
            };
            if port == 0 {
                continue;
            }
            let local =
                provisioner
                    .ensure(&host, port)
                    .await
                    .map_err(|err| RewriteError::Bind {
                        host: host.clone(),
                        port,
                        err,
                    })?;
            c.host = StrBytes::from_string("127.0.0.1".to_owned());
            c.port = i32::from(local);
        }
    }

    encode_response(version, &resp, ApiKey::FindCoordinator, &header)
}

/// Rewrite KIP-951 `node_endpoints[]` redirects in a
/// `ProduceResponse` (v10+). The `records` payload itself is left
/// untouched — only the small endpoints array is decoded /
/// re-encoded. Returns `Ok(None)` when the response carries no
/// endpoints, so the caller forwards the original bytes verbatim
/// (no decode round-trip cost).
async fn rewrite_produce(
    version: i16,
    frame: &Bytes,
    provisioner: &dyn BrokerProvisioner,
) -> Result<Option<Bytes>, RewriteError> {
    let (header, mut resp): (_, ProduceResponse) =
        decode_shared(ApiKey::Produce, version, frame, "produce")?;
    if resp.node_endpoints.is_empty() {
        return Ok(None);
    }
    for n in &mut resp.node_endpoints {
        let host = n.host.to_string();
        let Ok(port) = u16::try_from(n.port) else {
            continue;
        };
        if port == 0 {
            continue;
        }
        let local = provisioner
            .ensure(&host, port)
            .await
            .map_err(|err| RewriteError::Bind {
                host: host.clone(),
                port,
                err,
            })?;
        n.host = StrBytes::from_string("127.0.0.1".to_owned());
        n.port = i32::from(local);
    }
    encode_response(version, &resp, ApiKey::Produce, &header)
}

/// Same shape as [`rewrite_produce`] but for `FetchResponse` v16+.
/// The records-bearing fields are kept as opaque `Bytes` by the
/// `kafka-protocol` crate, so re-encoding is cheap.
async fn rewrite_fetch(
    version: i16,
    frame: &Bytes,
    provisioner: &dyn BrokerProvisioner,
) -> Result<Option<Bytes>, RewriteError> {
    let (header, mut resp): (_, FetchResponse) =
        decode_shared(ApiKey::Fetch, version, frame, "fetch")?;
    if resp.node_endpoints.is_empty() {
        return Ok(None);
    }
    for n in &mut resp.node_endpoints {
        let host = n.host.to_string();
        let Ok(port) = u16::try_from(n.port) else {
            continue;
        };
        if port == 0 {
            continue;
        }
        let local = provisioner
            .ensure(&host, port)
            .await
            .map_err(|err| RewriteError::Bind {
                host: host.clone(),
                port,
                err,
            })?;
        n.host = StrBytes::from_string("127.0.0.1".to_owned());
        n.port = i32::from(local);
    }
    encode_response(version, &resp, ApiKey::Fetch, &header)
}

/// Same shape as [`rewrite_fetch`] for `ShareFetchResponse`.
async fn rewrite_share_fetch(
    version: i16,
    frame: &Bytes,
    provisioner: &dyn BrokerProvisioner,
) -> Result<Option<Bytes>, RewriteError> {
    let (header, mut resp): (_, ShareFetchResponse) =
        decode_shared(ApiKey::ShareFetch, version, frame, "share_fetch")?;
    if resp.node_endpoints.is_empty() {
        return Ok(None);
    }
    for n in &mut resp.node_endpoints {
        let host = n.host.to_string();
        let Ok(port) = u16::try_from(n.port) else {
            continue;
        };
        if port == 0 {
            continue;
        }
        let local = provisioner
            .ensure(&host, port)
            .await
            .map_err(|err| RewriteError::Bind {
                host: host.clone(),
                port,
                err,
            })?;
        n.host = StrBytes::from_string("127.0.0.1".to_owned());
        n.port = i32::from(local);
    }
    encode_response(version, &resp, ApiKey::ShareFetch, &header)
}

/// Same shape as [`rewrite_fetch`] for `ShareAcknowledgeResponse`.
async fn rewrite_share_acknowledge(
    version: i16,
    frame: &Bytes,
    provisioner: &dyn BrokerProvisioner,
) -> Result<Option<Bytes>, RewriteError> {
    let (header, mut resp): (_, ShareAcknowledgeResponse) = decode_shared(
        ApiKey::ShareAcknowledge,
        version,
        frame,
        "share_acknowledge",
    )?;
    if resp.node_endpoints.is_empty() {
        return Ok(None);
    }
    for n in &mut resp.node_endpoints {
        let host = n.host.to_string();
        let Ok(port) = u16::try_from(n.port) else {
            continue;
        };
        if port == 0 {
            continue;
        }
        let local = provisioner
            .ensure(&host, port)
            .await
            .map_err(|err| RewriteError::Bind {
                host: host.clone(),
                port,
                err,
            })?;
        n.host = StrBytes::from_string("127.0.0.1".to_owned());
        n.port = i32::from(local);
    }
    encode_response(version, &resp, ApiKey::ShareAcknowledge, &header)
}

async fn rewrite_describe_cluster(
    version: i16,
    frame: &Bytes,
    provisioner: &dyn BrokerProvisioner,
) -> Result<Option<Bytes>, RewriteError> {
    let (header, mut resp): (_, DescribeClusterResponse) =
        decode_shared(ApiKey::DescribeCluster, version, frame, "describe_cluster")?;

    for b in &mut resp.brokers {
        let host = b.host.to_string();
        let Ok(port) = u16::try_from(b.port) else {
            continue;
        };
        if port == 0 {
            continue;
        }
        let local = provisioner
            .ensure(&host, port)
            .await
            .map_err(|err| RewriteError::Bind {
                host: host.clone(),
                port,
                err,
            })?;
        b.host = StrBytes::from_string("127.0.0.1".to_owned());
        b.port = i32::from(local);
    }

    encode_response(version, &resp, ApiKey::DescribeCluster, &header)
}

fn encode_response<T: Encodable>(
    version: i16,
    msg: &T,
    api: ApiKey,
    header: &ResponseHeader,
) -> Result<Option<Bytes>, RewriteError> {
    let header_version = api.response_header_version(version);
    let mut out = BytesMut::with_capacity(256);
    header
        .encode(&mut out, header_version)
        .map_err(|e| RewriteError::Encode(format!("header: {e}")))?;
    msg.encode(&mut out, version)
        .map_err(|e| RewriteError::Encode(format!("body: {e}")))?;
    Ok(Some(out.freeze()))
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::proxy_broker_map::BrokerMap;
    use async_trait::async_trait;
    use kafka_protocol::messages::metadata_response::{
        MetadataResponseBroker, MetadataResponseTopic,
    };
    use kafka_protocol::messages::{BrokerId, TopicName};
    use std::io;
    use uuid::Uuid;

    struct StaticProvisioner;

    #[async_trait]
    impl BrokerProvisioner for StaticProvisioner {
        async fn ensure(&self, _host: &str, _port: u16) -> io::Result<u16> {
            Ok(19092)
        }
    }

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

    #[tokio::test]
    async fn rewrites_metadata_brokers_to_local_listeners() {
        let map = BrokerMap::new();
        // v12 is a flexible version, exercises tagged fields.
        let bytes = build_metadata_response_bytes(
            12,
            vec![
                (1, "kafka-mb-1.local", 39092),
                (2, "kafka-mb-2.local", 39093),
                (3, "kafka-mb-3.local", 39094),
            ],
        );
        let topic_ids = TopicIdMap::new();
        let rewritten = rewrite_response(3, 12, &bytes, &map, &topic_ids)
            .await
            .unwrap()
            .unwrap();

        // Decode the rewritten bytes and verify each broker host is now 127.0.0.1.
        let mut buf = rewritten;
        let header_version = ApiKey::Metadata.response_header_version(12);
        let _hdr = ResponseHeader::decode(&mut buf, header_version).unwrap();
        let resp = MetadataResponse::decode(&mut buf, 12).unwrap();
        for b in &resp.brokers {
            assert_eq!(b.host.to_string(), "127.0.0.1");
            // Port is the local listener port — must be non-zero
            // and present in the broker map under the original.
            assert!(b.port > 0);
        }
        // Map must contain 3 distinct entries.
        let snapshot = map.snapshot();
        assert_eq!(snapshot.len(), 3);
    }

    #[tokio::test]
    async fn passes_unknown_api_through() {
        let map = BrokerMap::new();
        // Produce response (api key 0) — not in our rewrite set.
        let topic_ids = TopicIdMap::new();
        let result = rewrite_response(0, 9, &[0u8; 16], &map, &topic_ids)
            .await
            .unwrap();
        assert!(result.is_none());
    }

    #[tokio::test]
    async fn rewrite_metadata_records_topic_ids() {
        // Build a Metadata v12 response with two topics, each with a
        // distinct topic_id + name. After rewrite, both must land in
        // the TopicIdMap.
        let provisioner = StaticProvisioner;
        let mut resp = MetadataResponse::default();
        // Need at least one broker for the rewriter to walk; rewriting
        // brokers is incidental to this test but exercises the full path.
        let mut broker = MetadataResponseBroker::default();
        broker.node_id = BrokerId(1);
        broker.host = StrBytes::from_string("kafka-mb-1.local".to_owned());
        broker.port = 39092;
        resp.brokers.push(broker);

        let id_a = Uuid::from_u128(0x0123_4567_89AB_CDEF_FEDC_BA98_7654_3210);
        let id_b = Uuid::from_u128(0xDEAD_BEEF_CAFE_BABE_0000_1111_2222_3333);

        let mut t_a = MetadataResponseTopic::default();
        t_a.name = Some(TopicName(StrBytes::from_string("alpha".to_owned())));
        t_a.topic_id = id_a;
        let mut t_b = MetadataResponseTopic::default();
        t_b.name = Some(TopicName(StrBytes::from_string("beta".to_owned())));
        t_b.topic_id = id_b;
        resp.topics = vec![t_a, t_b];

        let mut out = BytesMut::new();
        ResponseHeader::default()
            .encode(&mut out, ApiKey::Metadata.response_header_version(12))
            .unwrap();
        resp.encode(&mut out, 12).unwrap();

        let topic_ids = TopicIdMap::new();
        let rewritten = rewrite_response(3, 12, &out, &provisioner, &topic_ids)
            .await
            .unwrap();
        assert!(rewritten.is_some(), "metadata rewrite should produce bytes");

        assert_eq!(topic_ids.lookup(id_a).as_deref(), Some("alpha"));
        assert_eq!(topic_ids.lookup(id_b).as_deref(), Some("beta"));
        assert_eq!(topic_ids.len(), 2);
    }

    #[tokio::test]
    async fn preserves_flexible_response_header_unknown_tags() {
        let provisioner = StaticProvisioner;
        let mut resp = MetadataResponse::default();
        let mut broker = MetadataResponseBroker::default();
        broker.node_id = BrokerId(1);
        broker.host = StrBytes::from_string("kafka-mb-1.local".to_owned());
        broker.port = 39092;
        resp.brokers.push(broker);

        let mut out = BytesMut::new();
        ResponseHeader::default()
            .with_correlation_id(777)
            .with_unknown_tagged_field(42, Bytes::from_static(b"tagged"))
            .encode(&mut out, ApiKey::Metadata.response_header_version(12))
            .unwrap();
        resp.encode(&mut out, 12).unwrap();

        let topic_ids = TopicIdMap::new();
        let rewritten = rewrite_response(3, 12, &out, &provisioner, &topic_ids)
            .await
            .unwrap()
            .unwrap();
        let mut buf = rewritten;
        let header =
            ResponseHeader::decode(&mut buf, ApiKey::Metadata.response_header_version(12)).unwrap();

        assert_eq!(header.correlation_id, 777);
        assert_eq!(
            header.unknown_tagged_fields.get(&42).map(Bytes::as_ref),
            Some(b"tagged".as_slice()),
        );
    }

    /// Local port `StaticProvisioner` hands out for every broker.
    const LOCAL_PORT: i32 = 19092;

    /// Encode a response the way it arrives from upstream: header, body.
    fn encode_upstream_response<T: Encodable>(api: ApiKey, version: i16, resp: &T) -> Vec<u8> {
        let mut out = BytesMut::new();
        ResponseHeader::default()
            .encode(&mut out, api.response_header_version(version))
            .unwrap();
        resp.encode(&mut out, version).unwrap();
        out.to_vec()
    }

    fn share_fetch_response(
        endpoints: &[(&str, i32)],
    ) -> kafka_protocol::messages::ShareFetchResponse {
        use kafka_protocol::messages::share_fetch_response::{
            NodeEndpoint, PartitionData, ShareFetchableTopicResponse,
        };

        let mut partition = PartitionData::default();
        partition.records = Some(Bytes::from_static(b"opaque record batch bytes"));
        let mut topic = ShareFetchableTopicResponse::default();
        topic.topic_id = Uuid::from_u128(7);
        topic.partitions = vec![partition];
        let mut resp = kafka_protocol::messages::ShareFetchResponse::default();
        resp.responses = vec![topic];
        resp.node_endpoints = endpoints
            .iter()
            .map(|(host, port)| {
                let mut endpoint = NodeEndpoint::default();
                endpoint.node_id = BrokerId(2);
                endpoint.host = StrBytes::from_string((*host).to_owned());
                endpoint.port = *port;
                endpoint
            })
            .collect();
        resp
    }

    /// KIP-932: a `ShareFetch` response redirects the client with the
    /// same `node_endpoints[]` as Fetch v16+. Left as is, the share
    /// consumer connects straight to the broker and leaves the capture.
    #[tokio::test]
    async fn rewrites_share_fetch_node_endpoints_to_local_listeners() {
        use kafka_protocol::messages::ShareFetchResponse;

        let original = share_fetch_response(&[("kafka-mb-2.local", 39093)]);
        for version in [1, 2] {
            let bytes = encode_upstream_response(ApiKey::ShareFetch, version, &original);
            let mut buf =
                rewrite_response(78, version, &bytes, &StaticProvisioner, &TopicIdMap::new())
                    .await
                    .unwrap()
                    .unwrap();
            let header_version = ApiKey::ShareFetch.response_header_version(version);
            ResponseHeader::decode(&mut buf, header_version).unwrap();
            let rewritten = ShareFetchResponse::decode(&mut buf, version).unwrap();

            assert_eq!(rewritten.node_endpoints[0].host.to_string(), "127.0.0.1");
            assert_eq!(rewritten.node_endpoints[0].port, LOCAL_PORT);
            // Only the endpoints change.
            let mut expected = original.clone();
            expected.node_endpoints = rewritten.node_endpoints.clone();
            assert_eq!(rewritten, expected, "ShareFetch v{version}");
        }
    }

    /// Without endpoints there is nothing to rewrite: the caller
    /// forwards the original bytes.
    #[tokio::test]
    async fn share_responses_without_node_endpoints_are_left_alone() {
        use kafka_protocol::messages::ShareAcknowledgeResponse;

        let fetch = encode_upstream_response(ApiKey::ShareFetch, 1, &share_fetch_response(&[]));
        let acknowledge = encode_upstream_response(
            ApiKey::ShareAcknowledge,
            1,
            &ShareAcknowledgeResponse::default(),
        );
        for (api_key, bytes) in [(78, fetch), (79, acknowledge)] {
            let rewritten =
                rewrite_response(api_key, 1, &bytes, &StaticProvisioner, &TopicIdMap::new())
                    .await
                    .unwrap();
            assert!(rewritten.is_none(), "api key {api_key}");
        }
    }

    /// Same redirect on a `ShareAcknowledge` response.
    #[tokio::test]
    async fn rewrites_share_acknowledge_node_endpoints_to_local_listeners() {
        use kafka_protocol::messages::share_acknowledge_response::NodeEndpoint;
        use kafka_protocol::messages::ShareAcknowledgeResponse;

        let mut endpoint = NodeEndpoint::default();
        endpoint.node_id = BrokerId(2);
        endpoint.host = StrBytes::from_static_str("kafka-mb-2.local");
        endpoint.port = 39093;
        let mut original = ShareAcknowledgeResponse::default();
        original.node_endpoints = vec![endpoint];
        for version in [1, 2] {
            let bytes = encode_upstream_response(ApiKey::ShareAcknowledge, version, &original);
            let mut buf =
                rewrite_response(79, version, &bytes, &StaticProvisioner, &TopicIdMap::new())
                    .await
                    .unwrap()
                    .unwrap();
            let header_version = ApiKey::ShareAcknowledge.response_header_version(version);
            ResponseHeader::decode(&mut buf, header_version).unwrap();
            let rewritten = ShareAcknowledgeResponse::decode(&mut buf, version).unwrap();

            assert_eq!(rewritten.node_endpoints[0].host.to_string(), "127.0.0.1");
            assert_eq!(rewritten.node_endpoints[0].port, LOCAL_PORT);
            let mut expected = original.clone();
            expected.node_endpoints = rewritten.node_endpoints.clone();
            assert_eq!(rewritten, expected, "ShareAcknowledge v{version}");
        }
    }
    /// A version of a share-group response the vendored crate does not
    /// decode (v0, spoken by Kafka 4.0's early access, or one newer than
    /// the crate) is not ours to rewrite: it is left alone, like any
    /// response without a rewriter, and is not an error.
    #[tokio::test]
    async fn share_responses_of_an_undecodable_version_are_left_alone() {
        let body = encode_upstream_response(
            ApiKey::ShareFetch,
            1,
            &share_fetch_response(&[("kafka-mb-2.local", 39093)]),
        );
        for api_key in [78, 79] {
            for version in [0, 3] {
                let outcome = rewrite_response(
                    api_key,
                    version,
                    &body,
                    &StaticProvisioner,
                    &TopicIdMap::new(),
                )
                .await;
                assert!(
                    matches!(outcome, Ok(None)),
                    "api key {api_key} v{version}: {outcome:?}"
                );
            }
        }
    }
    fn fetch_response_with_records(endpoints: &[(&str, i32)]) -> FetchResponse {
        use kafka_protocol::messages::fetch_response::{
            FetchableTopicResponse, NodeEndpoint, PartitionData,
        };

        let mut partition = PartitionData::default();
        partition.records = Some(Bytes::from_static(b"opaque record batch bytes"));
        let mut topic = FetchableTopicResponse::default();
        topic.topic_id = Uuid::from_u128(7);
        topic.partitions = vec![partition];
        let mut resp = FetchResponse::default();
        resp.responses = vec![topic];
        resp.node_endpoints = endpoints
            .iter()
            .map(|(host, port)| {
                let mut endpoint = NodeEndpoint::default();
                endpoint.node_id = BrokerId(2);
                endpoint.host = StrBytes::from_string((*host).to_owned());
                endpoint.port = *port;
                endpoint
            })
            .collect();
        resp
    }

    /// Fetch v16+ redirects (KIP-951) are rewritten, and nothing else in
    /// the response changes.
    #[tokio::test]
    async fn rewrites_fetch_node_endpoints_to_local_listeners() {
        let original = fetch_response_with_records(&[("kafka-mb-2.local", 39093)]);
        for version in [16, 17] {
            let frame = Bytes::from(encode_upstream_response(ApiKey::Fetch, version, &original));
            let mut buf =
                rewrite_response_bytes(1, version, &frame, &StaticProvisioner, &TopicIdMap::new())
                    .await
                    .unwrap()
                    .unwrap();
            let header_version = ApiKey::Fetch.response_header_version(version);
            ResponseHeader::decode(&mut buf, header_version).unwrap();
            let rewritten = FetchResponse::decode(&mut buf, version).unwrap();

            assert_eq!(rewritten.node_endpoints[0].host.to_string(), "127.0.0.1");
            assert_eq!(rewritten.node_endpoints[0].port, LOCAL_PORT);
            let mut expected = original.clone();
            expected
                .node_endpoints
                .clone_from(&rewritten.node_endpoints);
            assert_eq!(rewritten, expected, "Fetch v{version}");
        }
    }

    /// The rewriter decodes from the frame it is handed: the record sets
    /// and strings of what it decodes are slices of that frame, not of a
    /// copy made first.
    #[test]
    fn fetch_and_share_responses_are_decoded_without_copying_the_frame() {
        use kafka_protocol::messages::share_acknowledge_response::NodeEndpoint;

        fn is_a_slice_of(frame: &Bytes, field: &[u8]) -> bool {
            !field.is_empty() && frame.as_ptr_range().contains(&field.as_ptr())
        }

        let fetch = fetch_response_with_records(&[]);
        let frame = Bytes::from(encode_upstream_response(ApiKey::Fetch, 16, &fetch));
        let (_, decoded): (_, FetchResponse) =
            decode_shared(ApiKey::Fetch, 16, &frame, "fetch").unwrap();
        let records = decoded.responses[0].partitions[0].records.as_ref().unwrap();
        assert!(is_a_slice_of(&frame, records), "Fetch records");

        let share_fetch = share_fetch_response(&[]);
        let frame = Bytes::from(encode_upstream_response(
            ApiKey::ShareFetch,
            1,
            &share_fetch,
        ));
        let (_, decoded): (_, ShareFetchResponse) =
            decode_shared(ApiKey::ShareFetch, 1, &frame, "share_fetch").unwrap();
        let records = decoded.responses[0].partitions[0].records.as_ref().unwrap();
        assert!(is_a_slice_of(&frame, records), "ShareFetch records");

        // No record set in this one: a string field stands in.
        let mut endpoint = NodeEndpoint::default();
        endpoint.host = StrBytes::from_static_str("kafka-mb-2.local");
        let mut share_acknowledge = ShareAcknowledgeResponse::default();
        share_acknowledge.node_endpoints = vec![endpoint];
        let frame = Bytes::from(encode_upstream_response(
            ApiKey::ShareAcknowledge,
            1,
            &share_acknowledge,
        ));
        let (_, decoded): (_, ShareAcknowledgeResponse) =
            decode_shared(ApiKey::ShareAcknowledge, 1, &frame, "share_acknowledge").unwrap();
        let host = decoded.node_endpoints[0].host.as_bytes();
        assert!(is_a_slice_of(&frame, host), "ShareAcknowledge host");
    }
    /// Provisioner that notes, the first time it is asked for a
    /// listener, whether `frame` is shared at that moment. The test holds
    /// the only handle, so it can only be shared with what the rewriter
    /// decoded from it.
    struct SharingProbe<'a> {
        frame: &'a Bytes,
        shared_when_asked: parking_lot::Mutex<Option<bool>>,
    }

    #[async_trait]
    impl BrokerProvisioner for SharingProbe<'_> {
        async fn ensure(&self, _host: &str, _port: u16) -> io::Result<u16> {
            self.shared_when_asked
                .lock()
                .get_or_insert(!self.frame.is_unique());
            Ok(19092)
        }
    }

    /// One response of each rewritten kind, each naming one broker to
    /// provision: `(name, api key, version, frame)`.
    fn one_response_of_each_rewritten_kind() -> Vec<(&'static str, i16, i16, Vec<u8>)> {
        use kafka_protocol::messages::describe_cluster_response::DescribeClusterBroker;
        use kafka_protocol::messages::find_coordinator_response::Coordinator;
        use kafka_protocol::messages::produce_response::NodeEndpoint as ProduceEndpoint;
        use kafka_protocol::messages::share_acknowledge_response::NodeEndpoint as ShareEndpoint;

        const HOST: &str = "kafka-mb-2.local";
        let mut coordinator = Coordinator::default();
        coordinator.host = StrBytes::from_static_str(HOST);
        coordinator.port = 39093;
        let mut find_coordinator = FindCoordinatorResponse::default();
        find_coordinator.coordinators = vec![coordinator];
        let mut cluster_broker = DescribeClusterBroker::default();
        cluster_broker.host = StrBytes::from_static_str(HOST);
        cluster_broker.port = 39093;
        let mut describe_cluster = DescribeClusterResponse::default();
        describe_cluster.brokers = vec![cluster_broker];
        let mut produce_endpoint = ProduceEndpoint::default();
        produce_endpoint.host = StrBytes::from_static_str(HOST);
        produce_endpoint.port = 39093;
        let mut produce = ProduceResponse::default();
        produce.node_endpoints = vec![produce_endpoint];
        let mut share_endpoint = ShareEndpoint::default();
        share_endpoint.host = StrBytes::from_static_str(HOST);
        share_endpoint.port = 39093;
        let mut share_acknowledge = ShareAcknowledgeResponse::default();
        share_acknowledge.node_endpoints = vec![share_endpoint];
        let fetch = fetch_response_with_records(&[(HOST, 39093)]);
        let share_fetch = share_fetch_response(&[(HOST, 39093)]);

        vec![
            (
                "Metadata",
                3,
                12,
                build_metadata_response_bytes(12, vec![(2, HOST, 39093)]),
            ),
            (
                "FindCoordinator",
                10,
                4,
                encode_upstream_response(ApiKey::FindCoordinator, 4, &find_coordinator),
            ),
            (
                "DescribeCluster",
                60,
                1,
                encode_upstream_response(ApiKey::DescribeCluster, 1, &describe_cluster),
            ),
            (
                "Produce",
                0,
                10,
                encode_upstream_response(ApiKey::Produce, 10, &produce),
            ),
            (
                "Fetch",
                1,
                16,
                encode_upstream_response(ApiKey::Fetch, 16, &fetch),
            ),
            (
                "ShareFetch",
                78,
                1,
                encode_upstream_response(ApiKey::ShareFetch, 1, &share_fetch),
            ),
            (
                "ShareAcknowledge",
                79,
                1,
                encode_upstream_response(ApiKey::ShareAcknowledge, 1, &share_acknowledge),
            ),
        ]
    }

    /// Every rewriter decodes from the frame it is handed, not from a
    /// copy made first: while it asks for a listener, what it decoded
    /// shares the frame's buffer.
    #[tokio::test]
    async fn every_rewriter_decodes_without_copying_the_frame() {
        let mut copied = Vec::new();
        for (name, api_key, version, body) in one_response_of_each_rewritten_kind() {
            let frame = Bytes::from(body);
            assert!(frame.is_unique(), "{name}: the test holds the only handle");
            let probe = SharingProbe {
                frame: &frame,
                shared_when_asked: parking_lot::Mutex::new(None),
            };
            let rewritten =
                rewrite_response_bytes(api_key, version, &frame, &probe, &TopicIdMap::new())
                    .await
                    .unwrap();
            assert!(rewritten.is_some(), "{name} is rewritten");
            let shared = *probe.shared_when_asked.lock();
            assert!(shared.is_some(), "{name}: no listener was asked for");
            if shared == Some(false) {
                copied.push(name);
            }
        }
        assert!(
            copied.is_empty(),
            "decoded from a copy of the frame: {copied:?}"
        );
    }
}
