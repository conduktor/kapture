// @vitest-environment jsdom
/**
 * Regression tests for defects found by mounting the App against the
 * fake backend. Each test states the behaviour a user should get; each
 * was red before its fix.
 */
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { act, render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";

import App from "../App";
import { LayerTree } from "../components/LayerTree";
import { ProtoDetail } from "../components/ProtoDetail";
import type { KafkaMessageDetail, ProtoFrameDetail } from "../types";
import { toMessageSummary } from "./fakeBackend";
import {
  connectProxy,
  createSmokeEnv,
  maxPos,
  rowWithText,
  rowsIn,
  setSize,
  tabLabel,
  type SmokeEnv,
} from "./harness";

let env: SmokeEnv;

beforeEach(() => {
  env = createSmokeEnv();
});

afterEach(() => {
  env.dispose();
});

/** A response held back until the test releases it. */
function deferred<T>(value: T): { promise: Promise<T>; release: () => void } {
  let release = (): void => {
    throw new Error("released before the promise was created");
  };
  const promise = new Promise<T>((resolve) => {
    release = () => {
      resolve(value);
    };
  });
  return { promise, release };
}

describe("detail pane follows the selection when responses arrive out of order", () => {
  it("message: an earlier, slower inspect cannot overwrite the selected message", async () => {
    const user = userEvent.setup();
    render(<App />);
    await connectProxy(user);
    await env.backend.pushMessages(20);
    await env.backend.pushMessages(1);
    await waitFor(() => {
      expect(setSize("Captured messages")).toBe(21);
    });

    // m-19 stands for a record whose first inspect waits on the schema
    // registry (`decode_on_inspect` awaits an HTTP fetch); m-20 needs none.
    const slow = deferred(env.backend.messages.find((m) => m.id === "m-19") ?? null);
    env.backend.override.inspect_message_by_id = (args) =>
      args.id === "m-19"
        ? slow.promise
        : (env.backend.messages.find((m) => m.id === args.id) ?? null);

    await user.click(rowWithText("Captured messages", "key-19"));
    await user.click(rowWithText("Captured messages", "key-20"));
    const layers = screen.getByLabelText("Decoded layers");
    await waitFor(() => {
      expect(within(layers).getByText("key-20")).toBeTruthy();
    });

    slow.release();
    await slow.promise;
    // Let the late response reach the UI: a later, unrelated update has rendered.
    await env.backend.emitStats();
    await waitFor(() => {
      expect(screen.getByLabelText("Proxy status bar").textContent).toContain("42 msg/s");
    });

    expect(rowWithText("Captured messages", "key-20").className).toContain("is-selected");
    expect(within(layers).queryByText("key-19")).toBeNull();
    expect(within(layers).getByText("key-20")).toBeTruthy();
  });

  it("frame: an earlier, slower detail cannot blank the selected frame", async () => {
    const user = userEvent.setup();
    env.backend.pushFrames(20);
    render(<App />);
    await connectProxy(user);
    await user.click(screen.getByRole("tab", { name: /Protocol/ }));
    await waitFor(() => {
      expect(setSize("Protocol frames")).toBe(20);
    });

    // f-18 (corr 9) answers late, f-19 (corr 9, response) answers at once.
    const slow = deferred(env.backend.frames.find((f) => f.id === "f-18") ?? null);
    env.backend.override.proto_frame_detail = (args) =>
      args.id === "f-18"
        ? slow.promise
        : (env.backend.frames.find((f) => f.id === args.id) ?? null);

    const rows = rowsIn("Protocol frames");
    const request = rows.at(-2);
    const response = rows.at(-1);
    if (!request || !response) throw new Error("no frame rows");
    await user.click(request);
    await user.click(response);
    const detail = screen.getByLabelText("Frame detail");
    await waitFor(() => {
      expect(within(detail).getByText("recv")).toBeTruthy();
    });

    slow.release();
    await slow.promise;
    await env.backend.emitStats();
    await waitFor(() => {
      expect(screen.getByLabelText("Proxy status bar").textContent).toContain("42 msg/s");
    });

    expect(response.getAttribute("aria-selected")).toBe("true");
    expect(within(screen.getByLabelText("Frame detail")).getByText("recv")).toBeTruthy();
  });
});

describe("Messages filter on a stopped capture", () => {
  it("re-filters the captured rows when the filter changes after Stop", async () => {
    const user = userEvent.setup();
    // Stand-in for the backend filter: `set_filter` stores the expression,
    // `snapshot` applies it. The real `snapshot` reads the ring whether or
    // not a proxy is running; the ring is only cleared by the next start.
    let expression = "";
    env.backend.override.set_filter = (args) => {
      expression = String(args.expression).trim();
      return null;
    };
    env.backend.override.snapshot = () =>
      env.backend.messages
        .filter((m) => expression === "" || expression === `topic == "${m.topic}"`)
        .map(toMessageSummary);

    render(<App />);
    await connectProxy(user);
    await env.backend.pushMessages(20); // 10 orders + 10 payments
    await waitFor(() => {
      expect(tabLabel(/Messages/)).toBe("Messages (20)");
    });

    await user.click(screen.getByRole("button", { name: "Stop" }));
    await screen.findByRole("button", { name: "Start" });

    await user.type(screen.getByRole("textbox"), 'topic == "orders"');
    await waitFor(() => {
      expect(tabLabel(/Messages/)).toBe("Messages (10)");
    });
    expect(expression).toBe('topic == "orders"');
  });
});

describe("Protocol tab: filter menu on the conn·corr cell", () => {
  const connOf = (row: HTMLElement): string =>
    row.querySelector(".proto__col--broker")?.textContent.split("·")[0] ?? "";

  async function openConnMenu(user: ReturnType<typeof userEvent.setup>): Promise<HTMLElement[]> {
    const icon = rowsIn("Protocol frames")[0]?.querySelector(
      '.proto__col--broker [aria-label="Filter actions"]',
    );
    if (!icon) throw new Error("no conn·corr funnel");
    await user.click(icon);
    const menu = await screen.findByRole("menu", { name: "Filter actions" });
    return within(menu).getAllByRole("button");
  }

  it("filters on the connection, in both directions", async () => {
    const user = userEvent.setup();
    env.backend.pushFrames(40); // connections 1..4, ten frames each
    render(<App />);
    await connectProxy(user);
    await user.click(screen.getByRole("tab", { name: /Protocol/ }));
    await waitFor(() => {
      expect(setSize("Protocol frames")).toBe(40);
    });
    const first = rowsIn("Protocol frames")[0];
    if (!first) throw new Error("no frame row");
    const conn = connOf(first);
    const others = ["1", "2", "3", "4"].filter((c) => c !== conn);

    const [equal] = await openConnMenu(user);
    if (!equal) throw new Error("no menu entry");
    expect(equal.textContent).toBe(`conn == ${conn}`);
    await user.click(equal);
    await waitFor(() => {
      expect(setSize("Protocol frames")).toBe(10);
    });
    expect(new Set(rowsIn("Protocol frames").map(connOf))).toEqual(new Set([conn]));
    expect(screen.getByRole("textbox")).toHaveProperty("value", `conn == ${conn}`);

    const [, different] = await openConnMenu(user);
    if (!different) throw new Error("no menu entry");
    expect(different.textContent).toBe(`conn != ${conn}`);
    await user.click(different);
    await waitFor(() => {
      expect(setSize("Protocol frames")).toBe(30);
    });
    expect(new Set(rowsIn("Protocol frames").map(connOf))).toEqual(new Set(others));
  });
});

describe("filters the Messages UI builds from a rendered value", () => {
  const funnelIn = (cell: Element | null | undefined): Element | null =>
    cell?.querySelector('[aria-label="Filter actions"]') ?? null;

  it("list row: no equality filter on a truncated key preview", async () => {
    const user = userEvent.setup();
    render(<App />);
    await connectProxy(user);
    await env.backend.pushMessages(2, (m, i) => {
      if (i === 0) m.key = "k".repeat(200);
    });
    await waitFor(() => {
      expect(setSize("Captured messages")).toBe(2);
    });
    const [long, short] = rowsIn("Captured messages").map((r) =>
      r.querySelector(".msglist__col--key"),
    );
    // The row shows the 128-byte preview + "…"; `envelope.key == "<preview>"`
    // can never equal the 200-byte key the backend compares against.
    expect(long?.textContent).toBe(`${"k".repeat(128)}…`);
    expect(funnelIn(long)).toBeNull();
    expect(funnelIn(short)).not.toBeNull();

    // The full key, and its filter, are one click away in the detail pane.
    await user.click(rowWithText("Captured messages", "kkkk"));
    const layers = await screen.findByLabelText("Decoded layers");
    const full = await within(layers).findByText("k".repeat(200));
    expect(funnelIn(full.closest(".filterable-field"))).not.toBeNull();
  });

  it("detail pane: a number is filterable only when the filter grammar can spell it", () => {
    const message: KafkaMessageDetail = {
      id: "m-x",
      timestamp: "2026-12-01T10:00:00.000000Z",
      topic: "orders",
      topicId: null,
      partition: 0,
      offset: 1,
      key: null,
      schemaName: null,
      schemaId: null,
      schemaGuid: null,
      schemaKind: null,
      sizeBytes: 10,
      keySize: 0,
      valueSize: 10,
      headers: [],
      payload: {
        kind: "object",
        fields: [
          // As `serde_json` prints 0.0000001 — accepted by `filter.pest`.
          { name: "ratio", value: { kind: "primitive", type: "number", value: "1e-7" } },
          // As Rust prints an Avro double — no literal for these in the DSL.
          { name: "score", value: { kind: "primitive", type: "number", value: "NaN" } },
          { name: "limit", value: { kind: "primitive", type: "number", value: "inf" } },
        ],
      },
      rawHex: "00",
      fetch: null,
      connectionId: 1,
    };
    render(<LayerTree message={message} activeMenuKey={null} onOpenFilterMenu={vi.fn()} />);
    const rowOf = (text: string): Element | null => screen.getByText(text).closest(".token-row");
    expect(funnelIn(rowOf("1e-7"))).not.toBeNull();
    expect(funnelIn(rowOf("NaN"))).toBeNull();
    expect(funnelIn(rowOf("inf"))).toBeNull();
  });
});

// jsdom has no layout: these two tests only prove which rows the
// virtual list renders. Real scroll offsets (restoring a position the
// user scrolled to, releasing and re-arming the tail) are not covered
// by any automated gate; they were measured in WebKit and Chromium.
describe("list position across tab switches and jumps", () => {
  const selectedRows = (label: string): number[] =>
    rowsIn(label)
      .filter((r) => r.classList.contains("is-selected"))
      .map((r) => Number(r.getAttribute("aria-posinset")));

  it("Jump to frame brings the selected row on screen and keeps it there", async () => {
    const user = userEvent.setup();
    env.backend.pushFrames(3000);
    env.backend.antiPatterns = {
      detections: [
        {
          kind: "overcommit",
          severity: "warn",
          title: "Commit after every record",
          detail: "42 commits for 42 records",
          scope: "group billing",
          firstSeen: "2026-12-01T10:00:00.000000Z",
          lastSeen: "2026-12-01T10:00:05.000000Z",
          occurrences: 42,
          frameId: "f-100",
          clientIds: [],
        },
      ],
    };
    render(<App />);
    await connectProxy(user);
    await user.click(screen.getByRole("tab", { name: /Expert/ }));
    await user.click(await screen.findByRole("button", { name: "Jump to frame" }));
    await waitFor(() => {
      expect(selectedRows("Protocol frames")).toEqual([101]); // f-100 is the 101st row
    });

    // Live traffic keeps arriving: the tail must not pull the list away.
    env.backend.pushFrames(10);
    env.polls.tick();
    await waitFor(() => {
      expect(setSize("Protocol frames")).toBe(3010);
    });
    expect(selectedRows("Protocol frames")).toEqual([101]);
  });

  it("a list that was following the tail is back on the tail after a tab round trip", async () => {
    const user = userEvent.setup();
    render(<App />);
    await connectProxy(user);
    await env.backend.pushMessages(499);
    await env.backend.pushMessages(1);
    await waitFor(() => {
      expect(maxPos("Captured messages")).toBe(500);
    });

    await user.click(screen.getByRole("tab", { name: /Session/ }));
    await user.click(screen.getByRole("tab", { name: /Messages/ }));
    // No new message arrives: the capture is idle.
    await waitFor(() => {
      expect(maxPos("Captured messages")).toBe(500);
    });
  });
});

describe("decoded tree: lazy expansion is decided per frame", () => {
  const metadata = (id: string, topics: number): ProtoFrameDetail => ({
    id,
    timestamp: "2026-12-01T10:00:00.000000Z",
    direction: "recv",
    apiKey: 3,
    apiName: "MetadataResponse",
    apiVersion: 12,
    connectionId: 1,
    localPort: 9092,
    corrId: 1,
    size: 100,
    captured: 100,
    rttMs: 1,
    captureLagMs: 0,
    analysisLagMs: 0,
    payloadHex: "",
    decodedJson: {
      topics: Array.from({ length: topics }, (_, i) => ({ name: `t-${String(i)}`, error_code: 0 })),
    },
  });
  const renderedTopics = (container: HTMLElement): number =>
    container.querySelectorAll(".tree-node__children .tree-node").length;

  it("keeps a 2000-topic array collapsed when the previous frame was small", () => {
    const { container, rerender } = render(
      <ProtoDetail frame={metadata("small", 2)} forwardedLate={false} />,
    );
    expect(renderedTopics(container)).toBe(2);
    rerender(<ProtoDetail frame={metadata("big", 2000)} forwardedLate={false} />);
    // Over 32 children a node renders lazily: nothing until the user opens it.
    expect(renderedTopics(container)).toBe(0);
  });

  it("opens a 2-topic array when the previous frame was large", () => {
    const { container, rerender } = render(
      <ProtoDetail frame={metadata("big", 2000)} forwardedLate={false} />,
    );
    expect(renderedTopics(container)).toBe(0);
    rerender(<ProtoDetail frame={metadata("small", 2)} forwardedLate={false} />);
    expect(renderedTopics(container)).toBe(2);
  });
});

describe("JVM tap attempt and the proxy dialog", () => {
  const proxyDialog = (): HTMLElement | null =>
    screen.queryByRole("heading", { name: "Start proxy" });

  async function startTap(user: ReturnType<typeof userEvent.setup>): Promise<void> {
    // A saved proxy profile exists: mounting the proxy dialog would load
    // it, SASL password included (read from the OS keychain).
    window.localStorage.setItem("kapture.lastProfile", "prod");
    const profile = {
      name: "prod",
      bootstrapServers: "kafka.prod:9093",
      topicPattern: null,
      schemaRegistryUrl: null,
      auth: null,
      fromBeginning: false,
      upstreamTls: null,
      upstreamSasl: { mechanism: "PLAIN", username: "svc", hasPassword: true },
    };
    env.backend.override.list_profiles = () => [profile];
    env.backend.override.load_profile = () => ({
      ...profile,
      password: null,
      keyPassword: null,
      upstreamSaslPassword: "s3cret",
    });
    env.backend.override.stop_jvm_tap = () => null;
    render(<App />);
    await user.click(await screen.findByText("Connect to my existing Java apps"));
    await screen.findByText("PID 4242");
    await user.click(screen.getByRole("button", { name: "Inject & tap" }));
  }

  it("does not open the proxy dialog while the agent is attaching", async () => {
    const user = userEvent.setup();
    env.backend.override.start_jvm_tap = () => new Promise<string>(() => undefined);
    await startTap(user);
    await screen.findByRole("button", { name: "Attaching…" });
    expect(proxyDialog()).toBeNull();
    expect(env.backend.count("load_profile")).toBe(0);
  });

  it("shows an attach the JVM refused, headline and attacher log, in the tap dialog", async () => {
    const user = userEvent.setup();
    env.backend.override.start_jvm_tap = () => "/tmp/kapture-tap.sock";
    env.backend.override.attach_jvm_tap_agent = () => ({
      success: false,
      log: "AttachNotSupportedException: target JVM disabled the attach mechanism",
    });
    await startTap(user);
    const tapDialog = screen.getByRole("dialog", { name: "Tap a JVM process" });
    expect(await within(tapDialog).findByText("Attach failed — see log below")).toBeTruthy();
    expect(within(tapDialog).getByText(/AttachNotSupportedException/)).toBeTruthy();
    expect(proxyDialog()).toBeNull();
  });

  it("keeps a failed attach in the tap dialog and leaves no error behind", async () => {
    const user = userEvent.setup();
    env.backend.override.start_jvm_tap = vi.fn().mockRejectedValue("tap error: attach refused");
    await startTap(user);
    const tapDialog = screen.getByRole("dialog", { name: "Tap a JVM process" });
    expect(await within(tapDialog).findByText("tap error: attach refused")).toBeTruthy();
    await screen.findByRole("button", { name: "Inject & tap" }); // attempt is over
    expect(proxyDialog()).toBeNull();
    expect(env.backend.count("load_profile")).toBe(0);

    // Opening the proxy dialog afterwards starts clean: no tap error in it.
    await user.click(within(tapDialog).getByRole("button", { name: "Cancel" }));
    await user.click(screen.getByRole("button", { name: "Start" }));
    expect(await screen.findByRole("heading", { name: "Start proxy" })).toBeTruthy();
    expect(screen.queryByText(/attach refused/)).toBeNull();
    expect(env.backend.count("stop_proxy")).toBe(0);
  });
});

describe("a paused view across Stop and the next Start", () => {
  // Stand-in for the backend filter, as in the stopped-capture test above.
  function modelBackendFilter(): { expression: () => string } {
    let expression = "";
    env.backend.override.set_filter = (args) => {
      expression = String(args.expression).trim();
      return null;
    };
    env.backend.override.snapshot = () =>
      env.backend.messages
        .filter((m) => expression === "" || expression === `topic == "${m.topic}"`)
        .map(toMessageSummary);
    return { expression: () => expression };
  }

  /** 20 messages on screen, paused, then 10 more that only the ring holds. */
  async function pauseThenStop(user: ReturnType<typeof userEvent.setup>): Promise<void> {
    render(<App />);
    await connectProxy(user);
    await env.backend.pushMessages(20);
    await waitFor(() => {
      expect(tabLabel(/Messages/)).toBe("Messages (20)");
    });
    await user.click(screen.getByRole("button", { name: "Pause UI" }));
    await env.backend.pushMessages(10);
    await user.click(screen.getByRole("button", { name: "Stop" }));
    await screen.findByRole("button", { name: "Start" });
  }

  it("Stop alone leaves the frozen list as it was", async () => {
    const user = userEvent.setup();
    const filterSyncs = (): number => env.backend.count("set_filter");
    render(<App />);
    await connectProxy(user);
    await env.backend.pushMessages(20);
    await waitFor(() => {
      expect(tabLabel(/Messages/)).toBe("Messages (20)");
    });
    await user.click(screen.getByRole("button", { name: "Pause UI" }));
    await env.backend.pushMessages(10);
    const frozenRows = rowsIn("Captured messages").map((r) => r.textContent);
    const snapshotsBeforeStop = env.backend.count("snapshot");
    const syncsBeforeStop = filterSyncs();

    await user.click(screen.getByRole("button", { name: "Stop" }));
    await screen.findByRole("button", { name: "Start" });
    // The status change re-runs the debounced filter sync; wait until it has.
    await waitFor(() => {
      expect(filterSyncs()).toBeGreaterThan(syncsBeforeStop);
    });

    expect(env.backend.count("snapshot")).toBe(snapshotsBeforeStop);
    expect(tabLabel(/Messages/)).toBe("Messages (20)");
    expect(rowsIn("Captured messages").map((r) => r.textContent)).toEqual(frozenRows);
    // Nothing to resume on a stopped capture: the toggle is gone with it.
    expect(screen.queryByRole("button", { name: /Resume UI|Pause UI/ })).toBeNull();
  });

  it("a filter change on the frozen, stopped view re-queries the ring", async () => {
    const user = userEvent.setup();
    const backendFilter = modelBackendFilter();
    await pauseThenStop(user);

    await user.type(screen.getByRole("textbox"), 'topic == "orders"');
    // 15 of the 30 captured records, including those that arrived while paused.
    await waitFor(() => {
      expect(tabLabel(/Messages/)).toBe("Messages (15)");
    });
    expect(backendFilter.expression()).toBe('topic == "orders"');
  });

  it("the next capture starts live, without Resume UI", async () => {
    const user = userEvent.setup();
    await pauseThenStop(user);

    await user.click(screen.getByRole("button", { name: "Start" }));
    await user.click(await screen.findByRole("button", { name: "Start proxy" }));
    await screen.findByLabelText("Proxy status bar");
    expect(screen.getByRole("button", { name: "Pause UI" })).toBeTruthy();
    expect(screen.queryByRole("button", { name: "Resume UI" })).toBeNull();

    const before = env.backend.messages.length;
    await env.backend.pushMessages(7);
    await waitFor(() => {
      // The fake keeps the ring across Start; what matters is that the
      // 7 live records reach the list.
      expect(setSize("Captured messages")).toBeGreaterThanOrEqual(7);
    });
    expect(env.backend.messages.length).toBe(before + 7);
    expect(rowsIn("Captured messages").at(-1)?.textContent).toContain(`key-${String(before + 6)}`);
    expect(
      env.backend.calls.filter((c) => c.cmd === "set_capture_paused").map((c) => c.args),
    ).toEqual([{ paused: true }, { paused: false }]);
  });

  it("the next capture follows the tail even if the last one was left on a jump", async () => {
    const user = userEvent.setup();
    env.backend.pushFrames(3000);
    env.backend.antiPatterns = {
      detections: [
        {
          kind: "overcommit",
          severity: "warn",
          title: "Commit after every record",
          detail: "42 commits for 42 records",
          scope: "group billing",
          firstSeen: "2026-12-01T10:00:00.000000Z",
          lastSeen: "2026-12-01T10:00:05.000000Z",
          occurrences: 42,
          frameId: "f-100",
          clientIds: [],
        },
      ],
    };
    render(<App />);
    await connectProxy(user);
    await user.click(screen.getByRole("tab", { name: /Expert/ }));
    await user.click(await screen.findByRole("button", { name: "Jump to frame" }));
    await waitFor(() => {
      expect(maxPos("Protocol frames")).toBeLessThan(200); // parked on f-100
    });

    await user.click(screen.getByRole("button", { name: "Stop" }));
    await user.click(await screen.findByRole("button", { name: "Start" }));
    await user.click(await screen.findByRole("button", { name: "Start proxy" }));
    await screen.findByLabelText("Proxy status bar");
    env.backend.pushFrames(10);
    env.polls.tick();
    await waitFor(() => {
      expect(maxPos("Protocol frames")).toBe(3010);
    });
  });
});

describe("a request that hit an unreachable upstream", () => {
  const REFUSED = "upstream connect failed: Connection refused (os error 61)";
  const directionCell = (row: HTMLElement | undefined): Element | null =>
    row?.querySelector(".proto__col--dir") ?? null;

  /**
   * f-0 → request on (conn 1, corr 0), held: upstream was down when it arrived
   * f-1 ← its response: upstream came back, the proxy forwarded it late
   * f-2 → request on (conn 2, corr 1), held, still unanswered
   */
  async function openProtocol(user: ReturnType<typeof userEvent.setup>): Promise<void> {
    const [answered, , unanswered] = env.backend.pushFrames(3);
    if (!answered || !unanswered) throw new Error("fixture");
    answered.frameError = REFUSED;
    unanswered.frameError = REFUSED;
    render(<App />);
    await connectProxy(user);
    await user.click(screen.getByRole("tab", { name: /Protocol/ }));
    await waitFor(() => {
      expect(setSize("Protocol frames")).toBe(3);
    });
  }

  async function copiedFrameMetadata(
    user: ReturnType<typeof userEvent.setup>,
    detail: HTMLElement,
  ): Promise<string> {
    await user.click(
      within(detail).getByRole("button", { name: "Copy frame metadata to clipboard" }),
    );
    return navigator.clipboard.readText();
  }

  it("answered after all: no text says it was not forwarded", async () => {
    const user = userEvent.setup();
    await openProtocol(user);

    const row = rowsIn("Protocol frames")[0];
    if (!row) throw new Error("no row");
    expect(directionCell(row)?.getAttribute("title")).toBe(`forwarded late — ${REFUSED}`);
    expect(directionCell(row)?.textContent).toBe("→");
    expect(row.className).not.toContain("msglist__row--error");
    expect(row.className).toContain("msglist__row--late"); // the outage still shows

    await user.click(row);
    const detail = screen.getByLabelText("Frame detail");
    expect(await within(detail).findByText("Forwarded late.")).toBeTruthy();
    expect(detail.textContent).toContain(REFUSED);
    expect(detail.textContent).not.toMatch(/not forwarded|no response/i);

    const copied = await copiedFrameMetadata(user, detail);
    expect(copied).toContain(`error: ${REFUSED} (`);
    expect(copied).toContain("forwarded late");
    expect(copied).not.toMatch(/not forwarded|no response/i);
  });

  it("no response so far: says so, in error state, until the response arrives", async () => {
    const user = userEvent.setup();
    await openProtocol(user);

    const row = rowsIn("Protocol frames")[2];
    if (!row) throw new Error("no row");
    expect(directionCell(row)?.getAttribute("title")).toMatch(/^not forwarded/);
    expect(directionCell(row)?.textContent).toBe("✗");
    expect(row.className).toContain("msglist__row--error");

    await user.click(row);
    const detail = screen.getByLabelText("Frame detail");
    await waitFor(() => {
      expect(detail.textContent).toMatch(/not forwarded/i);
    });
    // It may still be forwarded: the UI cannot claim the client never got an answer.
    expect(detail.textContent).not.toMatch(/got no response/i);
    expect(within(detail).getByText("Not forwarded on arrival.")).toBeTruthy();
    expect(directionCell(row)?.getAttribute("title")).toBe(
      `not forwarded on arrival, no response so far — ${REFUSED}`,
    );
    expect(await copiedFrameMetadata(user, detail)).toContain(
      `error: ${REFUSED} (not forwarded on arrival; no response captured so far)`,
    );

    // Upstream comes back: the held request goes out and its response is captured.
    env.backend.pushFrames(1); // f-3 ← (conn 2, corr 1)
    env.polls.tick();
    expect(await within(detail).findByText("Forwarded late.")).toBeTruthy();
    expect(detail.textContent).not.toMatch(/not forwarded|no response/i);
    const now = rowsIn("Protocol frames")[2];
    expect(now?.className).not.toContain("msglist__row--error");
    expect(directionCell(now)?.getAttribute("title")).toBe(`forwarded late — ${REFUSED}`);
  });
});

// A record reaches the list twice over: in a `snapshot` of the ring, and
// in its own `kapture:messages` event. The two overlap whenever a snapshot
// is taken while the event is still on its way, and the list must hold the
// record once. The first test is the interleaving that made the smoke
// test read 501 rows for 500 messages on a slow CI runner.
describe("a record that is in a snapshot and in a live batch is listed once", () => {
  /** Lets every animation frame already requested run, and React render the result. */
  const nextFrame = (): Promise<void> =>
    act(
      () =>
        new Promise<void>((resolve) => {
          window.requestAnimationFrame(() => {
            resolve();
          });
        }),
    );

  it("when its batch is still waiting for a frame as the snapshot lands", async () => {
    const user = userEvent.setup();
    // Hold the filter sync that runs 250 ms after the capture connects,
    // as a busy machine would, until the last live batch is queued.
    const filterSync = deferred(null);
    env.backend.override.set_filter = () => filterSync.promise;
    render(<App />);
    await connectProxy(user);
    await env.backend.pushMessages(499);
    await waitFor(() => {
      expect(tabLabel(/Messages/)).toBe("Messages (499)");
    });
    await waitFor(() => {
      expect(env.backend.count("set_filter")).toBeGreaterThan(0);
    });

    await env.backend.pushMessages(1); // in the ring, and queued for the next frame
    filterSync.release(); // the snapshot (500 records) is applied before that frame
    await waitFor(() => {
      expect(env.backend.count("snapshot")).toBeGreaterThan(0);
    });
    await nextFrame();

    expect(setSize("Captured messages")).toBe(500);
    expect(maxPos("Captured messages")).toBe(500);
  });

  it("when its event leaves the backend after the snapshot was applied", async () => {
    const user = userEvent.setup();
    const filterSync = deferred(null);
    env.backend.override.set_filter = () => filterSync.promise;
    render(<App />);
    await connectProxy(user);
    await env.backend.pushMessages(10);
    await waitFor(() => {
      expect(env.backend.count("set_filter")).toBeGreaterThan(0);
    });

    // In the ring, event not emitted yet: the backend batcher's 50 ms window.
    const late = env.backend.stageMessages(1);
    filterSync.release();
    await waitFor(() => {
      expect(setSize("Captured messages")).toBe(11); // the snapshot holds it
    });

    await late.emit();
    await nextFrame();

    expect(tabLabel(/Messages/)).toBe("Messages (11)");
    const keys = rowsIn("Captured messages").map(
      (r) => r.querySelector(".msglist__col--key")?.textContent,
    );
    expect(keys.filter((k) => k === "key-10")).toHaveLength(1);
  });

  it("when Resume UI re-syncs from a snapshot", async () => {
    const user = userEvent.setup();
    render(<App />);
    await connectProxy(user);
    await env.backend.pushMessages(10);
    await waitFor(() => {
      expect(env.backend.count("snapshot")).toBeGreaterThan(0); // connect-time sync is done
    });
    await user.click(screen.getByRole("button", { name: "Pause UI" }));
    const late = env.backend.stageMessages(1);
    const snapshotsBeforeResume = env.backend.count("snapshot");
    await user.click(screen.getByRole("button", { name: "Resume UI" }));
    await waitFor(() => {
      expect(env.backend.count("snapshot")).toBeGreaterThan(snapshotsBeforeResume);
    });
    await waitFor(() => {
      expect(setSize("Captured messages")).toBe(11);
    });

    await late.emit();
    await nextFrame();

    expect(tabLabel(/Messages/)).toBe("Messages (11)");
  });
});
