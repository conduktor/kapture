// @vitest-environment jsdom
/**
 * Smoke test: mounts the whole App against the fake backend and checks
 * that the main views render data. It exists because every other test
 * covers pure functions in `lib/`; nothing else proves the UI still
 * mounts after a React / react-window / Tauri API bump.
 */
import { afterEach, beforeEach, describe, expect, it, vi, type MockInstance } from "vitest";
import { render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";

import App from "../App";
import { VIEWPORT } from "./domStubs";
import { connectProxy, createSmokeEnv, maxPos, rowsIn, tabLabel, type SmokeEnv } from "./harness";

let env: SmokeEnv;
let consoleError: MockInstance<typeof console.error>;

beforeEach(() => {
  env = createSmokeEnv();
  consoleError = vi.spyOn(console, "error");
});

afterEach(() => {
  env.dispose();
  consoleError.mockRestore();
});

describe("smoke: main views render with data", () => {
  it("Messages tab: virtualised rows, selection, layer tree, hex dump", async () => {
    const user = userEvent.setup();
    render(<App />);
    await connectProxy(user);

    await env.backend.pushMessages(499);
    await waitFor(() => {
      expect(tabLabel(/Messages/)).toContain("(499)");
    });
    await env.backend.pushMessages(1);
    // Auto-follow lands on the tail.
    await waitFor(() => {
      expect(maxPos("Captured messages")).toBe(500);
    });
    // Virtualised: a 600px viewport of 26px rows + overscan 8, not 500 nodes.
    const rows = rowsIn("Captured messages");
    const visible = Math.ceil(VIEWPORT.height / 26);
    expect(rows.length).toBeGreaterThanOrEqual(visible);
    expect(rows.length).toBeLessThanOrEqual(visible + 2 * 8 + 2);
    expect(rows.at(-1)?.getAttribute("aria-setsize")).toBe("500");

    const last = rows.at(-1);
    if (!last) throw new Error("no row");
    expect(last.textContent).toContain("key-499");
    await user.click(last);

    const layers = await screen.findByLabelText("Decoded layers");
    await waitFor(() => {
      expect(within(layers).getByText("envelope")).toBeTruthy();
    });
    expect(within(layers).getByText("headers (1)")).toBeTruthy();
    expect(within(layers).getByText("EUR")).toBeTruthy();
    expect(last.className).toContain("is-selected");

    const hex = screen.getByLabelText("Hex dump");
    const hexRows = within(hex).getAllByRole("listitem");
    expect(hexRows.length).toBe(2); // 20 bytes → 2 rows of 16
    expect(hexRows[0]?.textContent).toContain("00000000");
    expect(hexRows[0]?.textContent).toContain('{"amount":1}');
  });

  it("Protocol tab: delta poll fills the list, selection shows decoded tree + hex list", async () => {
    const user = userEvent.setup();
    env.backend.pushFrames(300);
    render(<App />);
    await connectProxy(user);

    await user.click(screen.getByRole("tab", { name: /Protocol/ }));
    await waitFor(() => {
      expect(tabLabel(/Protocol/)).toContain("(300)");
    });
    const visible = Math.ceil(VIEWPORT.height / 24);
    expect(rowsIn("Protocol frames").length).toBeGreaterThanOrEqual(visible);

    // Second poll appends only the delta (cursor honoured, no duplicates).
    env.backend.pushFrames(10);
    env.polls.tick();
    await waitFor(() => {
      expect(maxPos("Protocol frames")).toBe(310);
    });
    expect(tabLabel(/Protocol/)).toContain("(310)");
    const rows = rowsIn("Protocol frames");
    expect(rows.length).toBeGreaterThanOrEqual(visible);
    expect(rows.length).toBeLessThanOrEqual(visible + 2 * 8 + 2);
    const deltaCalls = env.backend.calls.filter((c) => c.cmd === "proto_frames_delta");
    expect(deltaCalls.map((c) => c.args.afterId)).toEqual([null, "f-299"]);

    const target = rowsIn("Protocol frames").at(-1);
    if (!target) throw new Error("no frame row");
    await user.click(target);
    const detail = await screen.findByLabelText("Frame detail");
    await waitFor(() => {
      expect(within(detail).getByText("corr_id")).toBeTruthy();
    });
    // f-309: corrId 154 → FetchResponse. Decoded layer is titled by apiName.
    expect(within(detail).getByText("FetchResponse")).toBeTruthy();
    expect(within(detail).getByText("FetchResponse (1)")).toBeTruthy();
    expect(within(detail).getByText('"broker-1"')).toBeTruthy();
    expect(target.getAttribute("aria-selected")).toBe("true");
    // Request/response pairing highlight.
    expect(
      screen.getByLabelText("Protocol frames").querySelectorAll(".msglist__row.is-paired").length,
    ).toBe(1);
  });

  it("Brokers, Session and Expert tabs render their data", async () => {
    const user = userEvent.setup();
    env.backend.pushFrames(20);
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
          frameId: "f-3",
          clientIds: ["smoke-client"],
        },
      ],
    };
    render(<App />);
    await connectProxy(user);

    await user.click(await screen.findByRole("tab", { name: /Brokers/ }));
    await waitFor(() => {
      expect(screen.getByText(/broker-1/)).toBeTruthy();
    });

    await user.click(screen.getByRole("tab", { name: /Session/ }));
    const topics = await screen.findByLabelText("Topics seen this session");
    expect(within(topics).getByText("orders")).toBeTruthy();
    expect(screen.getByText("apache-kafka-java 4.1.0")).toBeTruthy();

    await user.click(screen.getByRole("tab", { name: /Expert/ }));
    expect(await screen.findByText("Commit after every record")).toBeTruthy();
    await user.click(screen.getByRole("button", { name: "Jump to frame" }));
    const detail = await screen.findByLabelText("Frame detail");
    await waitFor(() => {
      expect(within(detail).getByText("corr_id")).toBeTruthy();
    });
  });

  it("status bar reflects kapture:stats, Clear empties both lists", async () => {
    const user = userEvent.setup();
    env.backend.pushFrames(40);
    render(<App />);
    await connectProxy(user);
    await env.backend.pushMessages(30);
    await env.backend.emitStats();
    await waitFor(() => {
      expect(screen.getByLabelText("Proxy status bar").textContent).toContain("42 msg/s");
    });
    await waitFor(() => {
      expect(tabLabel(/Protocol/)).toContain("(40)");
    });
    await user.click(screen.getByRole("button", { name: "Clear" }));
    await waitFor(() => {
      expect(tabLabel(/Messages/)).toContain("(0)");
      expect(tabLabel(/Protocol/)).toContain("(0)");
    });
    expect(env.backend.count("clear_capture")).toBe(1);
  });

  it("renders without React warnings or errors on the console", async () => {
    const user = userEvent.setup();
    env.backend.pushFrames(50);
    render(<App />);
    await connectProxy(user);
    await env.backend.pushMessages(50);
    await waitFor(() => {
      expect(rowsIn("Captured messages").length).toBeGreaterThan(0);
    });
    const row = rowsIn("Captured messages").at(-1);
    if (!row) throw new Error("no row");
    await user.click(row);
    await screen.findByText("headers (1)");
    await user.click(screen.getByRole("tab", { name: /Protocol/ }));
    await waitFor(() => {
      expect(rowsIn("Protocol frames").length).toBeGreaterThan(0);
    });
    expect(consoleError.mock.calls.map((c) => String(c[0]))).toEqual([]);
  });
});

describe("smoke: live data paths", () => {
  it("Protocol delta: 5 000-row cap, pause stops polling, reset after ring eviction", async () => {
    const user = userEvent.setup();
    env.backend.pushFrames(5200); // ring keeps f-200..f-5199
    render(<App />);
    await connectProxy(user);
    await waitFor(() => {
      expect(tabLabel(/Protocol/)).toContain("(5000)");
    });
    await user.click(screen.getByRole("tab", { name: /Protocol/ }));

    env.backend.pushFrames(300); // delta after cursor f-5199
    env.polls.tick();
    await waitFor(() => {
      expect(rowsIn("Protocol frames").at(-1)?.textContent).toContain("·2749"); // f-5499
    });
    expect(tabLabel(/Protocol/)).toContain("(5000)");
    expect(maxPos("Protocol frames")).toBe(5000);

    // Pause: polling stops. Meanwhile the ring loses the cursor entirely.
    await user.click(screen.getByRole("button", { name: "Pause UI" }));
    const pollsAtPause = env.backend.count("proto_frames_delta");
    env.backend.frames.length = 0;
    env.backend.pushFrames(20); // f-5500..f-5519
    env.polls.tick();
    env.polls.tick();
    await waitFor(() => {
      expect(env.backend.count("proxy_status")).toBeGreaterThanOrEqual(4); // ticks did fire
    });
    expect(env.backend.count("proto_frames_delta")).toBe(pollsAtPause);
    expect(tabLabel(/Protocol/)).toContain("(5000)");

    // Resume: cursor unknown → reset response replaces the list, no duplicates.
    await user.click(screen.getByRole("button", { name: "Resume UI" }));
    env.polls.tick();
    await waitFor(() => {
      expect(tabLabel(/Protocol/)).toContain("(20)");
    });
  });

  it("Messages: pause drops live batches, resume re-syncs from snapshot", async () => {
    const user = userEvent.setup();
    render(<App />);
    await connectProxy(user);
    await env.backend.pushMessages(30);
    await waitFor(() => {
      expect(tabLabel(/Messages/)).toContain("(30)");
    });
    await user.click(screen.getByRole("button", { name: "Pause UI" }));
    await env.backend.pushMessages(15);
    await env.backend.emitStats(); // a later event that IS rendered while paused
    await waitFor(() => {
      expect(screen.getByLabelText("Proxy status bar").textContent).toContain("42 msg/s");
    });
    expect(tabLabel(/Messages/)).toContain("(30)");
    await user.click(screen.getByRole("button", { name: "Resume UI" }));
    await waitFor(() => {
      expect(tabLabel(/Messages/)).toContain("(45)");
    });
    expect(
      env.backend.calls.filter((c) => c.cmd === "set_capture_paused").map((c) => c.args),
    ).toEqual([{ paused: true }, { paused: false }]);
  });
});

describe("smoke: error paths stay visible and recoverable", () => {
  it("start_proxy rejection, then an invalid filter", async () => {
    const user = userEvent.setup();
    env.backend.override.start_proxy = vi
      .fn()
      .mockRejectedValue("proxy error: Address already in use (os error 48)");
    render(<App />);
    await user.click(await screen.findByText("Proxy a Kafka cluster"));
    await user.click(await screen.findByRole("button", { name: "Start proxy" }));
    expect(await screen.findByText(/Address already in use/)).toBeTruthy();
    // Dialog still there, button usable again, workspace not marked connected.
    expect(screen.getByRole("button", { name: "Start proxy" }).hasAttribute("disabled")).toBe(
      false,
    );
    expect(screen.queryByLabelText("Proxy status bar")).toBeNull();

    delete env.backend.override.start_proxy;
    await user.click(screen.getByRole("button", { name: "Start proxy" }));
    await screen.findByLabelText("Proxy status bar");
    expect(screen.queryByText(/Address already in use/)).toBeNull();

    env.backend.override.set_filter = vi
      .fn()
      .mockRejectedValue("filter error: syntax error: expected EOI");
    await user.type(screen.getByRole("textbox"), "topic =");
    expect(await screen.findByText(/syntax error/)).toBeTruthy();
    expect(screen.getByRole("textbox").getAttribute("aria-invalid")).toBe("true");

    delete env.backend.override.set_filter;
    await user.type(screen.getByRole("textbox"), '= "orders"');
    await waitFor(() => {
      expect(screen.queryByText(/syntax error/)).toBeNull();
    });
  });

  it("UpdateBanner: update available, failed install, dismiss", async () => {
    const user = userEvent.setup();
    env.backend.override["plugin:updater|check"] = () => ({
      rid: 7,
      currentVersion: "0.5.3",
      version: "0.6.0",
      date: null,
      body: "Faster decode",
      rawJson: {},
    });
    env.backend.override["plugin:updater|download_and_install"] = vi
      .fn()
      .mockRejectedValue("The signature verification failed");
    render(<App />);
    expect(await screen.findByText(/Kapture v0.6.0 is available/)).toBeTruthy();
    await user.click(screen.getByRole("button", { name: /Install/ }));
    expect(
      await screen.findByText("Update failed: The signature verification failed"),
    ).toBeTruthy();
    await user.click(screen.getByRole("button", { name: "Dismiss" }));
    expect(screen.queryByRole("status")).toBeNull();
  });
});
