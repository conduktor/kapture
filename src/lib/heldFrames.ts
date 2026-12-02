import type { ProtoFrame } from "../types";

const NONE: ReadonlySet<string> = new Set<string>();

/**
 * Held requests that were forwarded after all.
 *
 * A frame carries `frameError` when upstream was unreachable as it
 * arrived. The proxy holds it and forwards it if upstream comes back
 * while the client is still connected; its response then follows as
 * usual. The frame itself never says which way it went, so the response
 * is the only evidence the UI has: same connection and correlation id,
 * later in the list, with no newer request under that key in between (a
 * reused key is a new exchange, as in ProtoList's pair lookup).
 *
 * Returns the ids of the held requests whose response was captured. An
 * absent id means "no response so far", not "never forwarded": the
 * response may still be on its way, or the API may have none.
 */
export function forwardedLateIds(frames: readonly ProtoFrame[]): ReadonlySet<string> {
  let answered: Set<string> | null = null;
  // "connection:correlation" → id of the held request still waiting.
  const waiting = new Map<string, string>();
  for (const frame of frames) {
    if (waiting.size === 0 && frame.frameError === undefined) {
      // Nothing held so far: the common case costs one comparison a frame.
      continue;
    }
    const key = `${frame.connectionId}:${frame.corrId}`;
    if (frame.direction === "send") {
      if (frame.frameError === undefined) {
        waiting.delete(key);
      } else {
        waiting.set(key, frame.id);
      }
      continue;
    }
    const requestId = waiting.get(key);
    if (requestId !== undefined) {
      answered ??= new Set<string>();
      answered.add(requestId);
      waiting.delete(key);
    }
  }
  return answered ?? NONE;
}
