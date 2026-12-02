import { describe, expect, it } from "vitest";
import type { ProtoFrame } from "../types";
import { forwardedLateIds } from "./heldFrames";

let seq = 0;
function frame(
  direction: ProtoFrame["direction"],
  connectionId: number,
  corrId: number,
  frameError?: string,
): ProtoFrame {
  seq += 1;
  return {
    id: `f-${String(seq)}`,
    timestamp: "2026-12-01T10:00:00.000000Z",
    direction,
    apiKey: 3,
    apiName: direction === "send" ? "MetadataRequest" : "MetadataResponse",
    apiVersion: 12,
    connectionId,
    localPort: 9092,
    corrId,
    size: 10,
    captured: 10,
    rttMs: 0,
    captureLagMs: 0,
    analysisLagMs: 0,
    ...(frameError === undefined ? {} : { frameError }),
  };
}
const REFUSED = "upstream connect failed";

describe("forwardedLateIds", () => {
  it("is empty when no frame was held", () => {
    expect(forwardedLateIds([frame("send", 1, 1), frame("recv", 1, 1)]).size).toBe(0);
  });

  it("holds a request whose response was captured", () => {
    const held = frame("send", 1, 7, REFUSED);
    expect(forwardedLateIds([held, frame("recv", 1, 7)])).toEqual(new Set([held.id]));
  });

  it("leaves out a held request with no response so far", () => {
    expect(forwardedLateIds([frame("send", 1, 7, REFUSED)]).size).toBe(0);
  });

  it("matches on connection and correlation id, not on either alone", () => {
    const frames = [frame("send", 1, 7, REFUSED), frame("recv", 2, 7), frame("recv", 1, 8)];
    expect(forwardedLateIds(frames).size).toBe(0);
  });

  it("gives a response to the newest request under a reused key", () => {
    // A bootstrap connection restarts its correlation ids: the response
    // answers the later request, not the held one.
    const held = frame("send", -1, 1, REFUSED);
    expect(forwardedLateIds([held, frame("send", -1, 1), frame("recv", -1, 1)]).size).toBe(0);
  });

  it("tells apart several held requests on one connection", () => {
    const first = frame("send", 1, 1, REFUSED);
    const second = frame("send", 1, 2, REFUSED);
    const third = frame("send", 1, 3, REFUSED);
    const frames = [first, second, third, frame("recv", 1, 1), frame("recv", 1, 3)];
    expect(forwardedLateIds(frames)).toEqual(new Set([first.id, third.id]));
  });

  it("ignores a response that precedes the held request", () => {
    expect(forwardedLateIds([frame("recv", 1, 7), frame("send", 1, 7, REFUSED)]).size).toBe(0);
  });
});
