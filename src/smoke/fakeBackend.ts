/**
 * In-memory stand-in for the Rust backend, installed through
 * `@tauri-apps/api/mocks`, for tests that mount the whole App.
 *
 * Contract mirrored from `src-tauri/src/commands.rs` and
 * `correlator.rs::summaries_delta` (cursor + reset semantics) and
 * `message.rs::MessageSummary::from_full` (128-byte key preview).
 *
 * Failures: Tauri rejects an `invoke` with the serialized error, which
 * for Kapture is a plain string (`error.rs` serializes `KaptureError`
 * through `to_string`), never an `Error`. A test that needs a failing
 * command overrides it with `vi.fn().mockRejectedValue("message")` so
 * the UI's `err instanceof Error ? … : String(err)` branches are the
 * ones that run in production.
 */
import { mockIPC } from "@tauri-apps/api/mocks";
import { emit } from "@tauri-apps/api/event";
import type {
  CaptureStats,
  KafkaMessage,
  KafkaMessageDetail,
  ProtoFrame,
  ProtoFrameDetail,
  ProtoFramesDelta,
} from "../types";
import type { SessionStats } from "../lib/sessionStats";
import type { AntiPatternsSnapshot } from "../lib/antiPatterns";

type Handler = (args: Record<string, unknown>) => unknown;

export interface FakeBackend {
  /** Every non-event command received, in order. */
  calls: { cmd: string; args: Record<string, unknown> }[];
  frames: ProtoFrameDetail[];
  messages: KafkaMessageDetail[];
  session: SessionStats;
  antiPatterns: AntiPatternsSnapshot;
  /** Per-command override; return value (or promise) replaces the default. */
  override: Record<string, Handler>;
  /** Append `n` protocol frames to the ring (served on the next poll). */
  pushFrames: (n: number) => ProtoFrameDetail[];
  /** Append messages to the ring and emit one `kapture:messages` batch. */
  pushMessages: (
    n: number,
    patch?: (m: KafkaMessageDetail, i: number) => void,
  ) => Promise<KafkaMessageDetail[]>;
  /**
   * Append messages to the ring only; `emit` sends their batch later.
   * The real backend works in that order: a record enters the ring, and
   * its event leaves with a batcher that flushes every 50 ms. A
   * `snapshot` taken in between already holds the record.
   */
  stageMessages: (n: number) => { messages: KafkaMessageDetail[]; emit: () => Promise<void> };
  emitStats: (patch?: Partial<CaptureStats>) => Promise<void>;
  count: (cmd: string) => number;
}

const KEY_PREVIEW_MAX = 128;
const PROTO_RING = 5000;

/** The list-row projection the backend ships (`MessageSummary::from_full`). */
export function toMessageSummary(m: KafkaMessageDetail): KafkaMessage {
  const keyTruncated = m.key !== null && m.key.length > KEY_PREVIEW_MAX;
  const key = m.key !== null && keyTruncated ? `${m.key.slice(0, KEY_PREVIEW_MAX)}…` : m.key;
  return {
    id: m.id,
    timestamp: m.timestamp,
    topic: m.topic,
    topicId: m.topicId,
    partition: m.partition,
    offset: m.offset,
    key,
    keyTruncated,
    schemaName: m.schemaName,
    schemaId: m.schemaId,
    schemaGuid: m.schemaGuid,
    schemaKind: m.schemaKind,
    sizeBytes: m.sizeBytes,
    keySize: m.keySize,
    valueSize: m.valueSize,
    headersCount: m.headers.length,
    fetch: m.fetch,
    connectionId: m.connectionId,
  };
}

function toFrameSummary(f: ProtoFrameDetail): ProtoFrame {
  const { payloadHex: _hex, decodedJson: _json, ...summary } = f;
  return summary;
}

function ts(seq: number): string {
  const base = Date.UTC(2026, 11, 1, 10, 0, 0);
  const d = new Date(base + seq * 7);
  return d.toISOString().replace("Z", `${String(seq % 1000).padStart(3, "0")}Z`);
}

export function installFakeBackend(): FakeBackend {
  let frameSeq = 0;
  let messageSeq = 0;

  function addToRing(
    n: number,
    patch?: (m: KafkaMessageDetail, i: number) => void,
  ): KafkaMessageDetail[] {
    const added: KafkaMessageDetail[] = [];
    for (let i = 0; i < n; i += 1) {
      const seq = messageSeq;
      messageSeq += 1;
      const m: KafkaMessageDetail = {
        id: `m-${String(seq)}`,
        timestamp: ts(seq),
        topic: seq % 2 === 0 ? "orders" : "payments",
        topicId: null,
        partition: seq % 3,
        offset: 1000 + seq,
        key: `key-${String(seq)}`,
        schemaName: null,
        schemaId: null,
        schemaGuid: null,
        schemaKind: null,
        sizeBytes: 64,
        keySize: 8,
        valueSize: 56,
        headers: [{ key: "tenant", value: "acme" }],
        payload: {
          kind: "object",
          fields: [
            { name: "amount", value: { kind: "primitive", type: "number", value: String(seq) } },
            { name: "currency", value: { kind: "primitive", type: "string", value: "EUR" } },
          ],
        },
        rawHex: "7b 22 61 6d 6f 75 6e 74 22 3a 31 7d 0a 00 01 02 03 04 05 06",
        fetch: null,
        connectionId: 1,
      };
      patch?.(m, i);
      backend.messages.push(m);
      added.push(m);
    }
    return added;
  }

  const backend: FakeBackend = {
    calls: [],
    frames: [],
    messages: [],
    session: {
      client: { software: "apache-kafka-java", version: "4.1.0" },
      connections: [{ localPort: 9092, frameCount: 12 }],
      topics: [
        { name: "orders", metadata: true, produced: true, consumed: false, errorCount: 0 },
        { name: "payments", metadata: true, produced: false, consumed: true, errorCount: 1 },
      ],
      groups: [
        {
          groupId: "billing",
          members: ["m-1"],
          generation: 3,
          joinCount: 1,
          heartbeatCount: 40,
          commitCount: 7,
          errorCount: 1,
        },
      ],
      errors: [],
      latencies: [
        {
          localPort: 9092,
          apiKey: 1,
          apiName: "Fetch",
          count: 10,
          minMs: 0.4,
          maxMs: 12,
          p50Ms: 1.2,
          p95Ms: 8,
          p99Ms: 11.5,
          p999Ms: 12,
        },
      ],
    },
    antiPatterns: { detections: [] },
    override: {},
    pushFrames(n) {
      const added: ProtoFrameDetail[] = [];
      for (let i = 0; i < n; i += 1) {
        const seq = frameSeq;
        frameSeq += 1;
        const isSend = seq % 2 === 0;
        const corrId = Math.floor(seq / 2);
        const api = corrId % 3 === 0 ? "Metadata" : corrId % 3 === 1 ? "Fetch" : "Produce";
        const frame: ProtoFrameDetail = {
          id: `f-${String(seq)}`,
          timestamp: ts(seq),
          direction: isSend ? "send" : "recv",
          apiKey: api === "Metadata" ? 3 : api === "Fetch" ? 1 : 0,
          apiName: `${api}${isSend ? "Request" : "Response"}`,
          apiVersion: 12,
          connectionId: (corrId % 4) + 1,
          localPort: 9092,
          corrId,
          ...(isSend ? { clientId: "smoke-client" } : {}),
          size: 120 + (seq % 50),
          captured: 120 + (seq % 50),
          rttMs: isSend ? 0 : 1.25,
          captureLagMs: 0,
          analysisLagMs: 0.2,
          payloadHex: "00010203040506070809".repeat(6),
          decodedJson: isSend
            ? { topics: [{ name: "orders" }], allow_auto_topic_creation: true }
            : {
                throttle_time_ms: 0,
                brokers: [{ node_id: 1, host: "broker-1", port: 9092 }],
                topics: [{ error_code: 0, name: "orders", partitions: [{ partition_index: 0 }] }],
              },
        };
        backend.frames.push(frame);
        added.push(frame);
      }
      if (backend.frames.length > PROTO_RING) {
        backend.frames.splice(0, backend.frames.length - PROTO_RING);
      }
      return added;
    },
    async pushMessages(n, patch) {
      const added = addToRing(n, patch);
      await emit("kapture:messages", added.map(toMessageSummary));
      return added;
    },
    stageMessages(n) {
      const added = addToRing(n);
      return {
        messages: added,
        emit: () => emit("kapture:messages", added.map(toMessageSummary)),
      };
    },
    async emitStats(patch) {
      await emit("kapture:stats", {
        totalReceived: backend.messages.length,
        inBuffer: backend.messages.length,
        bufferCapacity: 100_000,
        bufferBytes: backend.messages.length * 64,
        bufferByteCapacity: 256 * 1024 * 1024,
        drops: 0,
        bufferEvictions: 0,
        oversizedDrops: 0,
        uiSummaryDrops: 0,
        analyzerDrops: 0,
        recordExtractionDrops: 0,
        agentDrops: 0,
        throughputPerSec: 42,
        dropsPerSec: 0,
        ...patch,
      } satisfies CaptureStats);
    },
    count(cmd) {
      return backend.calls.filter((c) => c.cmd === cmd).length;
    },
  };

  const defaults: Record<string, Handler> = {
    "plugin:updater|check": () => null,
    app_info: () => ({ name: "kapture", version: "0.5.3", status: "ok", os: "macos" }),
    probe_localhost_brokers: () => ({
      bootstrapServers: null,
      schemaRegistryUrl: null,
      flavour: null,
    }),
    list_profiles: () => [],
    set_filter: () => null,
    start_proxy: (args) => ({
      listenAddr: `127.0.0.1:${String(args.listenPort)}`,
      upstream: String(args.upstream),
    }),
    stop_proxy: () => null,
    proxy_status: () => ({
      listening: true,
      listenAddr: "127.0.0.1:9092",
      upstream: "localhost:19092",
      activeConnections: 2,
      brokerMappings: [
        [["broker-1", 9092], 19093],
        [["broker-2", 9092], 19094],
      ],
    }),
    proto_frames_delta: (args): ProtoFramesDelta => {
      const afterId = (args.afterId as string | null | undefined) ?? null;
      const cap = Math.min((args.limit as number | undefined) ?? 5000, 5000);
      let idx = -1;
      if (afterId !== null) {
        for (let i = backend.frames.length - 1; i >= 0; i -= 1) {
          if (backend.frames[i]?.id === afterId) {
            idx = i;
            break;
          }
        }
      }
      const reset = afterId === null || idx < 0;
      const start = reset ? Math.max(0, backend.frames.length - cap) : idx + 1;
      const out = backend.frames.slice(start, start + cap).map(toFrameSummary);
      return { frames: out, reset, nextCursor: out.at(-1)?.id ?? afterId };
    },
    session_stats: () => backend.session,
    anti_patterns: () => backend.antiPatterns,
    proto_frame_detail: (args) => backend.frames.find((f) => f.id === args.id) ?? null,
    proto_frame_decoded_batch: (args) =>
      (args.ids as string[]).map((id) => ({
        id,
        decodedJson: backend.frames.find((f) => f.id === id)?.decodedJson ?? null,
      })),
    snapshot: () => backend.messages.slice(-5000).map(toMessageSummary),
    inspect_message_by_id: (args) => backend.messages.find((m) => m.id === args.id) ?? null,
    clear_capture: () => {
      backend.messages.length = 0;
      backend.frames.length = 0;
      return null;
    },
    set_capture_paused: () => null,
    list_local_jvms: () => [{ pid: 4242, command: "java -jar app.jar", looksKafkaActive: true }],
    // `commands::McpInfo::Listening`, as serialised: tagged by `status`.
    mcp_info: () => ({
      status: "listening",
      url: "http://127.0.0.1:7777/mcp",
      port: 7777,
      token: "fake-backend-token",
      tokenPath: "/home/dev/.config/io.kapture.app/mcp-token",
    }),
  };

  mockIPC(
    (cmd, args) => {
      const a = (args ?? {}) as Record<string, unknown>;
      backend.calls.push({ cmd, args: a });
      const handler = backend.override[cmd] ?? defaults[cmd];
      if (handler === undefined) {
        return Promise.reject(new Error(`fakeBackend: unhandled command ${cmd}`));
      }
      return handler(a);
    },
    { shouldMockEvents: true },
  );

  return backend;
}
