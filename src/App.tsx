import { useCallback, useEffect, useMemo, useRef, useState, type JSX } from "react";
import { invoke } from "@tauri-apps/api/core";
import { listen, type UnlistenFn } from "@tauri-apps/api/event";
import "./App.css";
import { TopBar } from "./components/TopBar";
import { MessageList } from "./components/MessageList";
import { LayerTree } from "./components/LayerTree";
import { HexDump } from "./components/HexDump";
import { StatusBar } from "./components/StatusBar";
import { SnippetsModal } from "./components/SnippetsModal";
import { McpModal } from "./components/McpModal";
import { ConnectionDialog } from "./components/ConnectionDialog";
import { ModePickerDialog } from "./components/ModePickerDialog";
import { TapDialog } from "./components/TapDialog";
import { EbpfTapDialog } from "./components/EbpfTapDialog";
import { buildProxyHandlers, buildTapHandlers, type ConnectFlow } from "./lib/captureLifecycle";
import { UpdateBanner } from "./components/UpdateBanner";
import { FilterMenu, type FilterTarget } from "./components/FilterMenu";
import { activeMenuKeyFor, type MenuState } from "./lib/filterMenuState";
import { ProtoList } from "./components/ProtoList";
import { ProtoDetail } from "./components/ProtoDetail";
import { Splitter } from "./components/Splitter";
import {
  appendClause as appendProtoClause,
  encodeDecodedField,
  hasBodyTouchingPredicate,
  parseExpression as parseProtoExpression,
  predicatesToFilterText,
  removePredicate as removeProtoPredicate,
  serializeFilter as serializeProtoFilter,
  type DecodedFieldPair,
  type ProtoFilterChip,
  type ProtoFilterMode,
} from "./lib/protoFilter";
import { BrokersTab } from "./components/BrokersTab";
import { SessionActivityTab } from "./components/SessionActivityTab";
import { ExpertTab } from "./components/ExpertTab";
import type { SessionStats } from "./lib/sessionStats";
import { EMPTY_ANTI_PATTERNS, type AntiPatternsSnapshot } from "./lib/antiPatterns";
import type {
  CaptureStats,
  ConnectionState,
  KafkaMessage,
  KafkaMessageDetail,
  ProtoFrame,
  ProtoFrameDetail,
  ProtoFramesDelta,
  ProxyStatusSummary,
} from "./types";
import { useSchemaResolvedListener } from "./lib/useSchemaResolvedListener";
import { useDecodedCache } from "./lib/useDecodedCache";
import { createListViewMemory } from "./lib/useAutoFollow";
import { readSplit } from "./lib/readSplit";
import { forwardedLateIds } from "./lib/heldFrames";

const DEFAULT_UPSTREAM = "localhost:19092";
const UI_MAX_MESSAGES = 5_000;
const FILTER_DEBOUNCE_MS = 250;

const INITIAL_STATS: CaptureStats = {
  totalReceived: 0,
  inBuffer: 0,
  bufferCapacity: 100_000,
  bufferBytes: 0,
  bufferByteCapacity: 256 * 1024 * 1024,
  drops: 0,
  bufferEvictions: 0,
  oversizedDrops: 0,
  uiSummaryDrops: 0,
  analyzerDrops: 0,
  recordExtractionDrops: 0,
  agentDrops: 0,
  throughputPerSec: 0,
  dropsPerSec: 0,
};

const INITIAL_CONNECTION: ConnectionState = {
  status: "disconnected",
  upstream: null,
  error: null,
  proxyStatus: null,
  tapStatus: null,
};

function App(): JSX.Element {
  const [filter, setFilter] = useState("");
  const [filterError, setFilterError] = useState<string | null>(null);
  const [messages, setMessages] = useState<KafkaMessage[]>([]);
  const [selectedId, setSelectedId] = useState<string | null>(null);
  const [connection, setConnection] = useState<ConnectionState>(INITIAL_CONNECTION);
  // Which entry point started the connect attempt that `connection.status`
  // reports on. Only a proxy attempt may open the proxy dialog.
  const [connectFlow, setConnectFlow] = useState<ConnectFlow>("proxy");
  const [stats, setStats] = useState<CaptureStats>(INITIAL_STATS);
  // Manual UI freeze. Backend keeps capturing; we just stop
  // appending to the visible lists. Distinct from Stop, which tears
  // down the TCP listener and surfaces as a broker disconnect.
  const [paused, setPaused] = useState(false);
  const pausedRef = useRef(false);
  useEffect(() => {
    pausedRef.current = paused;
  }, [paused]);

  /** Toggle UI pause. On resume, replay the snapshot so the user
   *  catches up to the ring buffer state instead of seeing only
   *  whatever happens to land next. Keeps current selection — the
   *  detail panel doesn't blank out. */
  const toggleUiPaused = useCallback(
    (next: boolean): void => {
      // Backend pinning: snapshot the rings on pause, clear on resume.
      // Best-effort — a transient IPC failure shouldn't block the UI
      // toggle; the worst case is detail panels go empty for evicted
      // rows, same as before pinning existed.
      void invoke("set_capture_paused", { paused: next }).catch((err: unknown) => {
        console.warn("set_capture_paused failed", err);
      });
      setPaused(next);
      if (!next && connection.status === "connected") {
        void (async () => {
          try {
            const snap = await invoke<KafkaMessage[]>("snapshot");
            messagesRef.current = snap.slice(-UI_MAX_MESSAGES);
            snapshotIdsRef.current = new Set(snap.map((m) => m.id));
            setMessages(messagesRef.current);
          } catch (err) {
            console.warn("resume snapshot failed", err);
          }
        })();
      }
    },
    [connection.status],
  );
  // Lifted: snippets modal lives at App level so the backdrop covers
  // the full viewport and Escape/backdrop close work uniformly.
  const [snippetsOpen, setSnippetsOpen] = useState(false);
  const [mcpOpen, setMcpOpen] = useState(false);
  const [tapDialogOpen, setTapDialogOpen] = useState(false);
  const [ebpfDialogOpen, setEbpfDialogOpen] = useState(false);
  // Mode picker is the first-contact surface on launch: two big
  // buttons ("Connect to my existing Java apps" / "Proxy a Kafka
  // cluster") so the user picks tap or proxy explicitly without
  // either being the default. Skipping the picker drops the user on
  // the empty workspace; TopBar buttons re-open the right dialog.
  const [modePickerOpen, setModePickerOpen] = useState(true);
  const [editing, setEditing] = useState(false);
  const [menu, setMenu] = useState<MenuState | null>(null);
  const [tab, setTab] = useState<"messages" | "protocol" | "brokers" | "session" | "expert">(
    "messages",
  );
  // Flip away from Brokers when it becomes inapplicable (tap mode or
  // disconnected) — tabs strip hides the button but the body would
  // otherwise render an empty BrokersTab.
  useEffect(() => {
    // eslint-disable-next-line react-hooks/set-state-in-effect -- safe: only fires when capture mode changes, not in render loops
    if (tab === "brokers" && connection.proxyStatus === null) setTab("messages");
  }, [tab, connection.proxyStatus]);
  // Lifted from StatusBar so the Brokers tab can read the same snapshot
  // without a second 1Hz poll. Null when no proxy is up (or before the
  // first tick lands).
  const [proxyStatusSummary, setProxyStatusSummary] = useState<ProxyStatusSummary | null>(null);
  const [protoFrames, setProtoFrames] = useState<ProtoFrame[]>([]);
  const [captureLatency, setCaptureLatency] = useState<{
    analysisMs: number;
    renderMs: number;
  } | null>(null);
  const protoCursorRef = useRef<string | null>(null);
  const [sessionStats, setSessionStats] = useState<SessionStats>({
    client: null,
    connections: [],
    topics: [],
    groups: [],
    errors: [],
    latencies: [],
  });
  const [antiPatterns, setAntiPatterns] = useState<AntiPatternsSnapshot>(EMPTY_ANTI_PATTERNS);
  const [selectedFrameId, setSelectedFrameId] = useState<string | null>(null);
  const [selectedFrameDetail, setSelectedFrameDetail] = useState<ProtoFrameDetail | null>(null);
  // Top-textbox-driven filter for the protocol tab. The textbox is
  // the single source of truth: typing → re-parses → ProtoFilter →
  // applied to rows. The hover ⊕ popover and chip-bar removal both
  // mutate this text via parse/serialize round-trips. Kept separate
  // from the Wireshark-style DSL filter applied to messages — proto
  // frames don't go through the message DSL.
  const [protoFilterText, setProtoFilterText] = useState("");
  // Parse the protocol-tab text on every keystroke. Pure client-side,
  // cheap (≤ a few clauses), so no debounce. On parse error we
  // surface EMPTY_PROTO_FILTER (= no filtering, all rows visible).
  const protoParsed = useMemo(() => parseProtoExpression(protoFilterText), [protoFilterText]);
  const protoFilter = protoParsed.filter;
  const protoFilterError = protoParsed.error;
  // Decoded-body LRU + prefetch loop — fed on selection (the detail
  // fetch below) and warmed in bulk while a body-touching predicate
  // is active so `applyFilter`'s hard-reject doesn't keep uncached
  // rows invisible. See `useDecodedCache` for the prefetch policy.
  const { decodedFor, put: putDecodedCache } = useDecodedCache(
    protoFrames,
    hasBodyTouchingPredicate(protoFilter),
  );
  // One pass over the frames tells both the list rows and the detail
  // banner which held requests were forwarded after all.
  const forwardedLate = useMemo(() => forwardedLateIds(protoFrames), [protoFrames]);
  // Pane splits, expressed as fr ratios. Messages tab is stacked
  // top-to-bottom (two vertical splits between MessageList/LayerTree and
  // LayerTree/HexDump). Protocol tab is side-by-side (one horizontal
  // split between ProtoList/ProtoDetail). Adjusted via Splitter drag
  // handles. Constrained to [0.05, 0.95] to keep panes minimally
  // visible. The protocol split is persisted to localStorage so the
  // user's preferred list/detail width survives reloads.
  const PROTO_SPLIT_KEY = "kapture.proto.splitRatio";
  const MSG_SPLIT_KEY = "kapture.msg.splitRatio";
  const MSG_DETAIL_SPLIT_KEY = "kapture.msg.detailSplitRatio";
  // Messages: list on the left, [LayerTree above HexDump] on the right
  // — same shape as Protocol (mimics the Wireshark inspector layout).
  // `msgSplit` is the list/detail horizontal split; `msgDetailSplit`
  // is the LayerTree/HexDump vertical split inside the right pane.
  const [msgSplit, setMsgSplit] = useState<number>(() => readSplit(MSG_SPLIT_KEY, 0.4));
  const [msgDetailSplit, setMsgDetailSplit] = useState<number>(() =>
    readSplit(MSG_DETAIL_SPLIT_KEY, 0.55),
  );
  const [protoSplit, setProtoSplit] = useState<number>(() => readSplit(PROTO_SPLIT_KEY, 0.45));
  useEffect(() => {
    try {
      window.localStorage.setItem(PROTO_SPLIT_KEY, String(protoSplit));
    } catch {
      /* ignore quota / unavailable */
    }
  }, [protoSplit]);
  useEffect(() => {
    try {
      window.localStorage.setItem(MSG_SPLIT_KEY, String(msgSplit));
    } catch {
      /* ignore */
    }
  }, [msgSplit]);
  useEffect(() => {
    try {
      window.localStorage.setItem(MSG_DETAIL_SPLIT_KEY, String(msgDetailSplit));
    } catch {
      /* ignore */
    }
  }, [msgDetailSplit]);
  // Each list is unmounted while another tab is shown. Its scroll
  // position and follow latch live here so coming back to the tab puts
  // the list where the user left it.
  const [messageListView] = useState(createListViewMemory);
  const [protoListView] = useState(createListViewMemory);
  const panesRef = useRef<HTMLDivElement | null>(null);
  const messagesRef = useRef<KafkaMessage[]>([]);
  // Ids of the last snapshot applied to the list. A record reaches the
  // list twice over: in a snapshot of the ring, and in its own
  // `kapture:messages` event. It enters the ring before that event is
  // emitted (the backend batcher flushes every 50 ms), and a received
  // event then waits for an animation frame, so a snapshot can already
  // hold a record whose live copy is still on its way. The frame flush
  // drops those copies; appending them listed the record twice.
  const snapshotIdsRef = useRef<ReadonlySet<string>>(new Set());
  // Monotonic generation. Each filter change bumps it; only the latest
  // generation is allowed to commit set_filter / snapshot results, so a
  // slow backend round-trip from a stale filter can't overwrite the UI.
  const filterGenRef = useRef(0);
  // The filter the visible Messages list was last queried under. Lets the
  // sync below tell "the filter changed" from "only the status changed".
  const listFilterRef = useRef("");

  // Subscribe to live events while connected.
  //
  // Messages arrive one-per-event. Naively calling setMessages in each
  // event handler does an O(n) concat + splice and a React reconcile
  // per message — at 10 msg/s with 5 k rows that's ~50 k array ops/s
  // and 10 list re-renders/s. We batch through rAF so the renderer
  // sees at most one update per frame regardless of event rate.
  useEffect(() => {
    if (connection.status !== "connected") {
      return;
    }
    let messageUnlisten: UnlistenFn | null = null;
    let statsUnlisten: UnlistenFn | null = null;
    let cancelled = false;
    const pending: KafkaMessage[] = [];
    let rafScheduled = false;

    const flush = (): void => {
      rafScheduled = false;
      if (cancelled || pending.length === 0) {
        return;
      }
      const snapshotIds = snapshotIdsRef.current;
      const drained = pending.splice(0, pending.length).filter((m) => !snapshotIds.has(m.id));
      if (drained.length === 0) {
        return;
      }
      const next = messagesRef.current.concat(drained);
      if (next.length > UI_MAX_MESSAGES) {
        next.splice(0, next.length - UI_MAX_MESSAGES);
      }
      messagesRef.current = next;
      setMessages(next);
    };

    void (async () => {
      // Backend coalesces messages into batches (50 ms / 256 max).
      // Each event payload is `KafkaMessage[]`; we still rAF-batch on
      // top because multiple batches may land in the same frame under
      // sustained load. When the user paused the UI, we drop incoming
      // events on the floor — the ring buffer keeps capturing so
      // nothing is lost; resume re-syncs via `snapshot`.
      messageUnlisten = await listen<KafkaMessage[]>("kapture:messages", (event) => {
        if (pausedRef.current) {
          return;
        }
        for (const m of event.payload) {
          pending.push(m);
        }
        // requestAnimationFrame is suspended in hidden/minimized windows.
        // Keep the pre-render queue bounded even if no frame fires for hours.
        if (pending.length > UI_MAX_MESSAGES) {
          pending.splice(0, pending.length - UI_MAX_MESSAGES);
        }
        if (!rafScheduled) {
          rafScheduled = true;
          window.requestAnimationFrame(flush);
        }
      });
      statsUnlisten = await listen<CaptureStats>("kapture:stats", (event) => {
        if (!cancelled) {
          setStats(event.payload);
        }
      });
    })();

    return () => {
      cancelled = true;
      if (messageUnlisten) {
        messageUnlisten();
      }
      if (statsUnlisten) {
        statsUnlisten();
      }
    };
  }, [connection.status]);

  // Poll the protocol-frame ring buffer while connected. Cheap (a single
  // command + a small JSON), no event stream because frames fire from
  // the broker thread at very high rates and a per-frame Tauri event
  // would flood the IPC channel. 1 s is plenty for a humans-eyeballing
  // view; the buffer is capped at 4000 frames backend-side.
  useEffect(() => {
    if (connection.status !== "connected") {
      // We don't reset the buffer here — that would be a setState inside
      // an effect for a state we don't subscribe to. handleDisconnect
      // clears it explicitly when the user stops the capture.
      return;
    }
    let cancelled = false;
    let tickRunning = false;
    protoCursorRef.current = null;
    const tick = async (): Promise<void> => {
      if (pausedRef.current || tickRunning) {
        return;
      }
      tickRunning = true;
      try {
        const [delta, stats, ap] = await Promise.all([
          invoke<ProtoFramesDelta>("proto_frames_delta", {
            afterId: protoCursorRef.current,
            limit: 5000,
          }),
          invoke<SessionStats>("session_stats"),
          invoke<AntiPatternsSnapshot>("anti_patterns"),
        ]);
        if (!cancelled) {
          const newest = delta.frames.at(-1);
          if (newest !== undefined) {
            const rustObservedAt = Date.parse(newest.timestamp);
            const rustToRenderMs = Number.isNaN(rustObservedAt)
              ? 0
              : Math.max(0, Date.now() - rustObservedAt);
            setCaptureLatency({
              analysisMs: newest.analysisLagMs,
              renderMs: newest.captureLagMs + rustToRenderMs,
            });
          }
          protoCursorRef.current = delta.nextCursor;
          setProtoFrames((current) => {
            const next = delta.reset ? delta.frames : current.concat(delta.frames);
            return next.slice(-UI_MAX_MESSAGES);
          });
          setSessionStats(stats);
          setAntiPatterns(ap);
        }
      } catch (err) {
        if (!cancelled) {
          console.warn("proto_frames poll failed", err);
        }
      } finally {
        tickRunning = false;
      }
    };
    void tick();
    const interval = window.setInterval(() => {
      void tick();
    }, 1000);
    return () => {
      cancelled = true;
      window.clearInterval(interval);
    };
  }, [connection.status]);

  // 1Hz proxy_status poll. Lifted from StatusBar so both StatusBar and
  // BrokersTab consume one snapshot — no double polling. The
  // disconnect handler clears the summary explicitly (lint forbids a
  // setState call in the effect body itself).
  useEffect(() => {
    if (connection.status !== "connected") {
      return;
    }
    let cancelled = false;
    const tick = async (): Promise<void> => {
      try {
        const next = await invoke<ProxyStatusSummary>("proxy_status");
        if (!cancelled) {
          setProxyStatusSummary(next);
        }
      } catch {
        /* command may transiently fail during connect/disconnect */
      }
    };
    void tick();
    const id = window.setInterval(() => {
      void tick();
    }, 1000);
    return () => {
      cancelled = true;
      window.clearInterval(id);
    };
  }, [connection.status]);

  // Fetch the selected frame's full payload (hex + decoded body) lazily.
  // The list poll above only carries summaries to keep IPC small; the
  // heavy fields land here, scoped to one frame at a time.
  // Each run of the effect owns its cancellation flag (same holder as
  // `useDecodedCache`). A flag shared across runs gets re-armed by the
  // next selection, which lets a slower response for the previous frame
  // land afterwards and replace the newer detail.
  useEffect(() => {
    if (selectedFrameId === null) {
      return;
    }
    const state = { cancelled: false };
    const id = selectedFrameId;
    void (async () => {
      try {
        const detail = await invoke<ProtoFrameDetail | null>("proto_frame_detail", { id });
        if (!state.cancelled) {
          setSelectedFrameDetail(detail);
          if (detail?.decodedJson !== undefined && detail.decodedJson !== null) {
            putDecodedCache(detail.id, detail.decodedJson);
          }
        }
      } catch (err) {
        if (!state.cancelled) {
          console.warn("proto_frame_detail failed", err);
          setSelectedFrameDetail(null);
        }
      }
    })();
    return () => {
      state.cancelled = true;
    };
  }, [selectedFrameId, putDecodedCache]);

  // Debounced filter sync to backend, with a generation guard so concurrent
  // filter edits cannot let a stale snapshot overwrite a fresher view.
  useEffect(() => {
    const handle = setTimeout(() => {
      filterGenRef.current += 1;
      const myGen = filterGenRef.current;
      void (async () => {
        try {
          await invoke("set_filter", { expression: filter });
          if (myGen !== filterGenRef.current) {
            return;
          }
          setFilterError(null);
          // The ring outlives the capture: after Stop it still holds the
          // session (only the next start clears it), so a filter change
          // must re-query it. Skip only while a start is in flight or has
          // just failed: the ring is being reset and the list was cleared
          // on purpose.
          if (connection.status === "connecting" || connection.status === "error") {
            return;
          }
          // This sync also runs when only the status changed (Stop). A
          // paused view is frozen on purpose: a new filter may replace it,
          // the capture stopping underneath it may not.
          if (pausedRef.current && filter === listFilterRef.current) {
            return;
          }
          // Capture any live messages that arrived before snapshot is
          // requested — they're emitted under the new filter (already set
          // backend-side) and may be missed if the backend snapshot cut
          // before they were ring-buffered server-side.
          const inFlightBefore = messagesRef.current.slice();
          let snap: KafkaMessage[];
          try {
            snap = await invoke<KafkaMessage[]>("snapshot");
          } catch (err) {
            console.error("snapshot failed", err);
            return;
          }
          if (myGen !== filterGenRef.current) {
            return;
          }
          // Merge: the snapshot is authoritative for the past; anything
          // received locally after `inFlightBefore` was captured is
          // appended (deduplicated by id). This protects against the
          // narrow race where a live event lands between snapshot read
          // and snapshot delivery.
          const arrivedDuring = messagesRef.current.slice(inFlightBefore.length);
          const seen = new Set(snap.map((m) => m.id));
          const extras = arrivedDuring.filter((m) => !seen.has(m.id));
          const merged = snap.concat(extras).slice(-UI_MAX_MESSAGES);
          messagesRef.current = merged;
          snapshotIdsRef.current = seen;
          setMessages(merged);
          listFilterRef.current = filter;
        } catch (err) {
          if (myGen !== filterGenRef.current) {
            return;
          }
          const message = err instanceof Error ? err.message : String(err);
          setFilterError(message);
        }
      })();
    }, FILTER_DEBOUNCE_MS);
    return () => {
      clearTimeout(handle);
    };
  }, [filter, connection.status]);

  // Lazily-fetched full body of the selected message. The live event
  // and the snapshot command both ship summaries (no payload, no
  // rawHex, no headers) — measured at ~80× IPC reduction. When the
  // user picks a row we fetch the heavy fields once via
  // `inspect_message_by_id`. `null` means "no row selected" or
  // "still loading"; the LayerTree / HexDump panels render a muted
  // placeholder in that state.
  const [selectedDetail, setSelectedDetail] = useState<KafkaMessageDetail | null>(null);
  // Mirror the latest detail in a ref so the schema-resolved listener
  // (defined upstream in another effect's closure) can patch a
  // currently-selected record without subscribing to selectedDetail
  // and causing a relisten / re-fetch storm.
  const selectedDetailRef = useRef<KafkaMessageDetail | null>(null);
  useEffect(() => {
    selectedDetailRef.current = selectedDetail;
  }, [selectedDetail]);
  useEffect(() => {
    if (selectedId === null) {
      // eslint-disable-next-line react-hooks/set-state-in-effect -- intentional: clear stale detail on deselection
      setSelectedDetail(null);
      return;
    }
    // Per-run holder, as for the frame detail above. `inspect_message_by_id`
    // is async on the backend and may wait on the schema registry, so two
    // selections in a row can answer out of order.
    const state = { cancelled: false };
    const id = selectedId;
    void (async () => {
      try {
        const detail = await invoke<KafkaMessageDetail | null>("inspect_message_by_id", {
          id,
        });
        if (!state.cancelled) {
          setSelectedDetail(detail);
        }
      } catch (err) {
        if (!state.cancelled) {
          console.warn("inspect_message_by_id failed", err);
          setSelectedDetail(null);
        }
      }
    })();
    return () => {
      state.cancelled = true;
    };
  }, [selectedId]);

  useSchemaResolvedListener({
    enabled: connection.status === "connected",
    pausedRef,
    messagesRef,
    setMessages,
    selectedDetailRef,
    setSelectedDetail,
  });

  // A pause, and a list parked away from the tail, belong to the capture
  // they were set on. They survive Stop, so the frozen view stays
  // inspectable, and end here: a new capture always starts live. Resetting
  // at Stop instead would drop the frozen view the user stopped to read.
  const startLive = (): void => {
    if (paused) {
      void invoke("set_capture_paused", { paused: false }).catch((err: unknown) => {
        console.warn("set_capture_paused failed", err);
      });
      setPaused(false);
    }
    messageListView.write({ following: true });
    protoListView.write({ following: true });
  };

  // Proxy lifecycle: ConnectionDialog drives `start_proxy` and pushes the
  // result back via these callbacks. The dialog is the only entry point
  // since client (rdkafka) mode was removed.
  /* eslint-disable react-hooks/immutability, react-hooks/refs --
     the closure runs only when ConnectionDialog calls back on Start,
     never during render; same pattern as the tap path below */
  const clearMessagesForProxy = (): void => {
    messagesRef.current = [];
    setMessages([]);
  };
  const { handleProxyStarting, handleProxyStarted, handleProxyError } = buildProxyHandlers({
    clearMessages: clearMessagesForProxy,
    setSelectedId,
    setStats,
    setConnection,
    setConnectFlow,
    setEditing,
    startLive,
    initialStats: INITIAL_STATS,
  });
  /* eslint-enable react-hooks/immutability, react-hooks/refs */

  const handleDisconnect = (): void => {
    // The active capture slot is shared: either a proxy is running OR
    // a tap is. Pick the right stop command based on which status
    // slice is populated. Both are best-effort; we always reset local
    // state below.
    const stopCommand = connection.tapStatus !== null ? "stop_jvm_tap" : "stop_proxy";
    void (async () => {
      try {
        await invoke(stopCommand);
      } catch (err) {
        console.error(`${stopCommand} failed`, err);
      } finally {
        setConnection(INITIAL_CONNECTION);
        // Brokers tab is hidden when disconnected — fall back to messages
        // so the user lands on a visible tab next time they connect.
        setTab((current) => (current === "brokers" ? "messages" : current));
        // Drop the stale snapshot so a quick reconnect doesn't flash the
        // previous broker list before the next poll tick lands.
        setProxyStatusSummary(null);
      }
    })();
  };

  // JVM tap lifecycle — TapDialog is the single entry point. The
  // dialog drives `start_jvm_tap` + `attach_jvm_tap_agent` itself
  // (different from the proxy path where ConnectionDialog calls
  // `start_proxy`) so these callbacks just steer the local state.
  // The handler bodies live in `lib/tapLifecycle.ts` to keep App.tsx
  // under the file-size budget.
  /* eslint-disable react-hooks/immutability, react-hooks/refs --
     the closure runs only when TapDialog calls handleTapStarting on
     button click, never during render; the same pattern is used by
     handleProxyStarting on line ~500 */
  const clearMessagesForTap = (): void => {
    messagesRef.current = [];
    setMessages([]);
  };
  const { handleTapStarting, handleTapStarted, handleTapError } = buildTapHandlers({
    clearMessages: clearMessagesForTap,
    setSelectedId,
    setStats,
    setConnection,
    setConnectFlow,
    setTapDialogOpen,
    startLive,
    initialStats: INITIAL_STATS,
  });
  /* eslint-enable react-hooks/immutability, react-hooks/refs */

  const handleClear = (): void => {
    // Wipes BOTH the message ring buffer AND the protocol frame ring
    // on the backend, so a "Clear" reset gives the user a fully empty
    // workspace before testing a new scenario. Local state caches
    // (messages, protoFrames, selection) reset alongside.
    void invoke("clear_capture").catch((err: unknown) => {
      console.error("clear failed", err);
    });
    // eslint-disable-next-line react-hooks/immutability -- see handleProxyStarting
    messagesRef.current = [];
    setMessages([]);
    setProtoFrames([]);
    setCaptureLatency(null);
    protoCursorRef.current = null;
    setSelectedId(null);
    setSelectedFrameId(null);
  };

  const applyFilter = useCallback((expression: string): void => {
    setFilter(expression);
  }, []);

  const openFilterMenu = useCallback(
    (
      target: FilterTarget,
      position: { x: number; y: number },
      anchorId: string | null = null,
    ): void => {
      setMenu({ target, position, anchorId, scope: "messages" });
    },
    [],
  );
  const openProtoFilterMenu = useCallback(
    (
      target: FilterTarget,
      position: { x: number; y: number },
      anchorId: string | null = null,
    ): void => {
      setMenu({ target, position, anchorId, scope: "protocol" });
    },
    [],
  );

  // Always allow the user to escape the dialog. Real-world traps this
  // unblocks:
  //   1. start_proxy fails with "AlreadyProxying" (zombie slot from a
  //      previous run): cancel fires `stop_proxy` best-effort to clear
  //      the slot, then drops the dialog into the disconnected state.
  //   2. User just changed their mind: cancel returns them to the
  //      previous workspace (disconnected → empty, connected → still
  //      capturing).
  const cancelDialog = (): void => {
    if (connection.status === "error") {
      void invoke("stop_proxy").catch(() => {
        /* best-effort cleanup of zombie proxy slot */
      });
      setConnection(INITIAL_CONNECTION);
    }
    setEditing(false);
  };

  // Dialog is visible whenever the user is editing OR we're in the middle
  // of a proxy connect attempt. Cancel always returns to the workspace.
  // A tap attempt goes through the same statuses but has its own dialog.
  const showDialog =
    editing ||
    (connectFlow === "proxy" &&
      (connection.status === "connecting" || connection.status === "error"));
  const isEditing = editing && connection.status === "connected";
  const initialPrefill = isEditing
    ? { upstream: connection.upstream ?? DEFAULT_UPSTREAM }
    : undefined;

  // Filter bar wiring — Messages tab uses the Wireshark-style DSL
  // (validated server-side); Protocol tab uses the local DSL parsed
  // from the same input box.
  const filterValue = tab === "messages" ? filter : protoFilterText;
  const filterPlaceholder =
    tab === "messages"
      ? 'topic =~ "orders.*" && headers.tenant == "acme" && payload.amount > 1000'
      : 'apiName == "FetchRequest" && conn != 42 && corrId == 7';
  const onFilterChange = (next: string): void => {
    if (tab === "messages") {
      setFilter(next);
    } else {
      setProtoFilterText(next);
    }
  };
  const topFilterError = tab === "messages" ? filterError : protoFilterError;

  // Click on a decoded leaf appends a `<name> == "<value>"` clause
  // (bareword field name, no `field` keyword). The matcher walks the
  // JSON body looking for any object exposing that property —
  // auto-adapts to whatever schema the frame carries.
  const onAddDecodedFilter = useCallback((pair: DecodedFieldPair, mode: ProtoFilterMode): void => {
    setProtoFilterText((prev) =>
      appendProtoClause(prev, "decodedField", encodeDecodedField(pair), mode),
    );
  }, []);

  // Hover-cell click: TOGGLE the (kind, value, mode) predicate.
  //  - Already present in this mode → remove it (the user is undoing).
  //  - Not present → add it. addPredicate() removes any opposite-mode
  //    predicate for the same value automatically (a value can't sit
  //    in both include and exclude — that would be unsatisfiable).
  // The textbox is then re-serialised from the updated filter so the
  // top-of-page DSL stays the canonical source of truth.
  // Chip removal: parse current text → drop the predicate → serialize
  // back. Keeps the canonical form intact and means the textbox always
  // mirrors the chips exactly. The chip carries `(kind, value)` with
  // the value already typed against its kind (KindMap[K]) — the cast
  // re-aligns the call back into the generic on a per-chip basis.
  const onRemoveProtoChip = useCallback((chip: ProtoFilterChip): void => {
    setProtoFilterText((prev) => {
      const parsed = parseProtoExpression(prev);
      const next = removeProtoPredicate(
        parsed.filter,
        chip.kind,
        chip.value as string & number,
        chip.mode,
      );
      return serializeProtoFilter(next);
    });
  }, []);

  const onClearProtoFilter = useCallback((): void => {
    setProtoFilterText("");
  }, []);

  // Backlink from a captured Message → its originating Fetch frame.
  // Switches to the Protocol tab and selects the matching frame in the
  // Splitter callbacks: convert pixel deltas into ratio deltas. The
  // axis depends on the pane container's split direction — vertical
  // splits use height, horizontal use width.
  const clamp = (x: number, lo: number, hi: number): number => Math.max(lo, Math.min(hi, x));
  const adjustSplit = (
    setter: (next: (prev: number) => number) => void,
    deltaPx: number,
    axis: "y" | "x" = "y",
  ): void => {
    const el = panesRef.current;
    const extent = (axis === "x" ? el?.offsetWidth : el?.offsetHeight) ?? 1;
    setter((prev) => clamp(prev + deltaPx / extent, 0.05, 0.95));
  };

  return (
    <div className="app">
      <UpdateBanner />
      <TopBar
        filter={filterValue}
        onFilterChange={onFilterChange}
        filterError={topFilterError}
        filterPlaceholder={filterPlaceholder}
        capturing={connection.status === "connected"}
        onToggleCapture={() => {
          if (connection.status === "connected") {
            handleDisconnect();
          } else {
            // Re-open the dialog, which auto-applies the last-used
            // profile from localStorage. One extra click vs. firing
            // `start_proxy` directly, but the dialog is the single
            // source of truth for profile resolution + edits-on-Start
            // — duplicating that wiring would be a fork waiting to
            // drift.
            setEditing(true);
          }
        }}
        onOpenTap={() => {
          setTapDialogOpen(true);
        }}
        onOpenEbpf={() => {
          setEbpfDialogOpen(true);
        }}
        onClear={handleClear}
        proxyStatus={connection.proxyStatus}
        tapStatus={connection.tapStatus}
        onEdit={() => {
          setEditing(true);
        }}
        onOpenSnippets={() => {
          setSnippetsOpen(true);
        }}
        onOpenMcp={() => {
          setMcpOpen(true);
        }}
        paused={paused}
        onTogglePaused={toggleUiPaused}
      />
      <main className="layout">
        <div className="layout__main">
          <div className="tabs" role="tablist">
            <button
              type="button"
              role="tab"
              aria-selected={tab === "messages"}
              className={`tabs__tab${tab === "messages" ? " is-active" : ""}`}
              onClick={() => {
                setTab("messages");
              }}
            >
              Messages <span className="tabs__count">({messages.length})</span>
            </button>
            <button
              type="button"
              role="tab"
              aria-selected={tab === "protocol"}
              className={`tabs__tab${tab === "protocol" ? " is-active" : ""}`}
              onClick={() => {
                setTab("protocol");
              }}
              title="Kafka protocol frames observed at the wire level"
            >
              Protocol <span className="tabs__count">({protoFrames.length})</span>
            </button>
            {connection.status === "connected" && connection.proxyStatus !== null ? (
              <button
                type="button"
                role="tab"
                aria-selected={tab === "brokers"}
                className={`tabs__tab${tab === "brokers" ? " is-active" : ""}`}
                onClick={() => {
                  setTab("brokers");
                }}
                title="Per-broker proxy port mappings"
              >
                Brokers{" "}
                <span className="tabs__count">
                  ({proxyStatusSummary?.brokerMappings.length ?? 0})
                </span>
              </button>
            ) : null}
            <button
              type="button"
              role="tab"
              aria-selected={tab === "session"}
              className={`tabs__tab${tab === "session" ? " is-active" : ""}`}
              onClick={() => {
                setTab("session");
              }}
              title="Aggregated session activity — topics, groups, errors"
            >
              Session
            </button>
            <button
              type="button"
              role="tab"
              aria-selected={tab === "expert"}
              className={`tabs__tab${tab === "expert" ? " is-active" : ""}`}
              onClick={() => {
                setTab("expert");
              }}
              title="Wireshark-style Expert Info — detected client anti-patterns"
            >
              Expert
              {antiPatterns.detections.length > 0 ? (
                <span className="tabs__count tabs__count--warn">
                  ({antiPatterns.detections.length})
                </span>
              ) : null}
            </button>
          </div>
          {tab === "session" ? (
            <SessionActivityTab
              session={sessionStats}
              totalFrames={protoFrames.length}
              onJumpToProtocol={(predicates, frameId) => {
                // Click = SCOPE, not REFINE: replace the existing
                // filter, since same-slot includes OR (a second topic
                // click would otherwise broaden, not narrow).
                setProtoFilterText(predicatesToFilterText(predicates));
                if (frameId !== undefined) {
                  setSelectedFrameId(frameId);
                }
                setTab("protocol");
              }}
            />
          ) : tab === "expert" ? (
            <ExpertTab
              snapshot={antiPatterns}
              onJumpToFrame={(frameId) => {
                setProtoFilterText("");
                setSelectedFrameId(frameId);
                setTab("protocol");
              }}
            />
          ) : tab === "brokers" ? (
            <BrokersTab proxyStatus={proxyStatusSummary} protoFrames={protoFrames} />
          ) : tab === "messages" ? (
            <div
              ref={panesRef}
              className="layout__panes layout__panes--horizontal"
              style={{ gridTemplateColumns: `${msgSplit}fr 6px ${1 - msgSplit}fr` }}
            >
              <MessageList
                messages={messages}
                selectedId={selectedId}
                onSelect={setSelectedId}
                onOpenFilterMenu={openFilterMenu}
                activeMenuKey={activeMenuKeyFor(menu, "messages")}
                viewMemory={messageListView}
              />
              <Splitter
                orientation="horizontal"
                onResize={(dx) => {
                  adjustSplit(setMsgSplit, dx, "x");
                }}
              />
              <div
                className="layout__msg-detail"
                style={{
                  gridTemplateRows: `${msgDetailSplit}fr 6px ${1 - msgDetailSplit}fr`,
                }}
              >
                <LayerTree
                  message={selectedDetail}
                  onOpenFilterMenu={openFilterMenu}
                  activeMenuKey={activeMenuKeyFor(menu, "messages")}
                />
                <Splitter
                  onResize={(dy) => {
                    adjustSplit(setMsgDetailSplit, dy);
                  }}
                />
                <HexDump message={selectedDetail} />
              </div>
            </div>
          ) : (
            <div
              ref={panesRef}
              className="layout__panes layout__panes--horizontal"
              style={{ gridTemplateColumns: `${protoSplit}fr 6px ${1 - protoSplit}fr` }}
            >
              <ProtoList
                frames={protoFrames}
                selectedId={selectedFrameId}
                onSelect={setSelectedFrameId}
                filter={protoFilter}
                onRemoveChip={onRemoveProtoChip}
                onClearFilter={onClearProtoFilter}
                decodedFor={decodedFor}
                onOpenFilterMenu={openProtoFilterMenu}
                activeMenuKey={activeMenuKeyFor(menu, "protocol")}
                viewMemory={protoListView}
                forwardedLate={forwardedLate}
              />
              <Splitter
                orientation="horizontal"
                onResize={(dx) => {
                  adjustSplit(setProtoSplit, dx, "x");
                }}
              />
              <ProtoDetail
                frame={
                  // Only show the detail when it matches the current
                  // selection — avoids flashing a stale frame's bytes
                  // during the brief window before the new fetch lands.
                  selectedFrameDetail?.id === selectedFrameId ? selectedFrameDetail : null
                }
                forwardedLate={selectedFrameId !== null && forwardedLate.has(selectedFrameId)}
                onAddDecodedFilter={onAddDecodedFilter}
              />
            </div>
          )}
        </div>
      </main>
      <StatusBar
        connection={connection}
        stats={stats}
        proxy={proxyStatusSummary}
        captureLatency={captureLatency}
      />
      {snippetsOpen && connection.status === "connected" && connection.proxyStatus !== null ? (
        <SnippetsModal
          listenAddr={connection.proxyStatus.listenAddr}
          onClose={() => {
            setSnippetsOpen(false);
          }}
        />
      ) : null}
      {mcpOpen ? (
        <McpModal
          onClose={() => {
            setMcpOpen(false);
          }}
        />
      ) : null}
      {showDialog ? (
        <ConnectionDialog
          defaultUpstream={DEFAULT_UPSTREAM}
          initial={initialPrefill}
          isEditing={isEditing}
          onProxyStarting={handleProxyStarting}
          onProxyStarted={handleProxyStarted}
          onProxyError={handleProxyError}
          onCancel={cancelDialog}
          pending={connection.status === "connecting"}
          error={connection.error}
        />
      ) : null}
      {tapDialogOpen ? (
        <TapDialog
          onTapStarting={handleTapStarting}
          onTapStarted={handleTapStarted}
          onTapError={handleTapError}
          onCancel={() => {
            setTapDialogOpen(false);
          }}
          pending={connection.status === "connecting"}
        />
      ) : null}
      {ebpfDialogOpen ? (
        <EbpfTapDialog
          onTapStarting={handleTapStarting}
          onTapStarted={(info) => {
            setEbpfDialogOpen(false);
            handleTapStarted(info);
          }}
          onTapError={handleTapError}
          onCancel={() => {
            setEbpfDialogOpen(false);
          }}
          pending={connection.status === "connecting"}
        />
      ) : null}
      {modePickerOpen && connection.status !== "connected" ? (
        <ModePickerDialog
          onPickTap={() => {
            setModePickerOpen(false);
            setTapDialogOpen(true);
          }}
          onPickProxy={() => {
            setModePickerOpen(false);
            setEditing(true);
          }}
          onPickEbpf={() => {
            setModePickerOpen(false);
            setEbpfDialogOpen(true);
          }}
          onCancel={() => {
            setModePickerOpen(false);
          }}
        />
      ) : null}
      {menu ? (
        <FilterMenu
          target={menu.target}
          position={menu.position}
          currentFilter={menu.scope === "protocol" ? protoFilterText : filter}
          onApply={menu.scope === "protocol" ? setProtoFilterText : applyFilter}
          onClose={() => {
            setMenu(null);
          }}
        />
      ) : null}
    </div>
  );
}

export default App;
