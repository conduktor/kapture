import { useCallback, useEffect, useRef, useState, type UIEvent } from "react";
import type { ListImperativeAPI } from "react-window";

/**
 * Wireshark-style live-tail for a virtualised react-window list.
 *
 * The hook exposes:
 *   - `listProps`  — handlers to spread onto <List>; track scroll +
 *                    user-input gestures inside the virtualiser
 *   - `armUserInput` — call from any custom user-input path (e.g. the
 *                      parent section's onKeyDown for arrow navigation)
 *   - `markOwnSelection` — call when the list itself selects a row
 *
 * Key idea: a DOM `scroll` event is indistinguishable between
 * user-driven and programmatic, so we infer cause by *correlating*
 * it with a recent user-only input event (wheel, touch, mousedown,
 * keydown). Only scrolls within `USER_INPUT_GRACE_MS` of such an
 * event update the follow latch — bare scroll events from our own
 * `scrollToRow` calls are ignored.
 *
 * Why this beats the obvious "stopIndex === rowCount-1" check:
 * on the very first paint the list often renders many rows already
 * (200+ from the initial buffer flush), so stopIndex is tiny while
 * rowCount is large — the user-hasn't-touched-anything case looks
 * identical to a deliberate scroll-up. Result: follow defaulted off.
 * Time-correlation cleanly separates "user touched the surface" from
 * "list is just freshly mounted with content".
 *
 * Pass the live array (not just its length) as `signal` so in-place
 * rotation when the ring buffer is at cap still triggers the
 * follow-effect.
 */
export interface AutoFollowApi {
  listProps: {
    onScroll: (e: UIEvent<HTMLDivElement>) => void;
    onWheel: () => void;
    onTouchStart: () => void;
    onTouchMove: () => void;
    onMouseDown: () => void;
    onResize: (size: { height: number }) => void;
    defaultScrollOffset: number;
  };
  armUserInput: () => void;
  markOwnSelection: (id: string) => void;
}

/** What a list must remember while it is off screen. */
interface ListViewState {
  /** The follow latch: was the list glued to the tail? */
  following: boolean;
  /** Scroll offset the user left it at (used when not following). */
  scrollTop: number;
  /** Last measured viewport height, to land exactly on the tail. */
  viewportHeight: number;
  /** Selection the list made itself or has already brought on screen. */
  shownSelection: string | null;
}

/**
 * View memory for one list. The tab bar unmounts the list it hides, so
 * this state cannot live in the list: the owner of the tabs creates one
 * memory per list and hands it down. It is a store rather than React
 * state on purpose — it changes on every scroll event and must not
 * re-render anything.
 */
export interface ListViewMemory {
  read: () => ListViewState;
  write: (patch: Partial<ListViewState>) => void;
}

export function createListViewMemory(): ListViewMemory {
  let state: ListViewState = {
    following: true,
    scrollTop: 0,
    viewportHeight: 0,
    shownSelection: null,
  };
  return {
    read: () => state,
    write: (patch) => {
      state = { ...state, ...patch };
    },
  };
}

interface ListView {
  memory: ListViewMemory;
  rowHeight: number;
  selectedId: string | null;
  /** Index of a row id in `signal`, or -1. Only called for a selection
   *  the list has not shown yet, so an O(n) scan is fine. */
  indexOf: (id: string) => number;
}

const USER_INPUT_GRACE_MS = 300;
// Generous "near bottom" tolerance (~3-4 rows). Tight thresholds break
// re-arming under live traffic: while the user wheels back down,
// scrollHeight grows from arriving rows, so a 4px window is almost
// never satisfied — they reach "yesterday's bottom" but the goalpost
// has moved. ~100px lets the latch flip the moment they're visibly
// chasing the tail.
const BOTTOM_THRESHOLD_PX = 100;

export function useAutoFollow(
  signal: readonly unknown[],
  listRef: { current: ListImperativeAPI | null },
  view: ListView,
): AutoFollowApi {
  const { memory, rowHeight, selectedId, indexOf } = view;
  const lastUserInputAtRef = useRef(0);
  const rowCount = signal.length;

  const armUserInput = useCallback((): void => {
    lastUserInputAtRef.current = performance.now();
  }, []);

  const markOwnSelection = useCallback(
    (id: string): void => {
      memory.write({ shownSelection: id });
    },
    [memory],
  );

  const onScroll = useCallback(
    (e: UIEvent<HTMLDivElement>): void => {
      const el = e.currentTarget;
      memory.write({ scrollTop: el.scrollTop });
      const sinceInput = performance.now() - lastUserInputAtRef.current;
      if (sinceInput > USER_INPUT_GRACE_MS) {
        // No recent user gesture → this scroll came from our own
        // scrollToRow (or browser focus/anchor adjustment). Don't let
        // it flip the follow latch.
        return;
      }
      const atBottom = el.scrollTop + el.clientHeight >= el.scrollHeight - BOTTOM_THRESHOLD_PX;
      memory.write({ following: atBottom });
    },
    [memory],
  );

  // Until the viewport has been measured once, the tail offset below
  // cannot be computed and the list mounts at the top. Flipping this
  // re-runs the follow effect once the list has reported its size, when
  // its element is attached and `scrollToRow` works.
  const [viewportKnown, setViewportKnown] = useState(() => memory.read().viewportHeight > 0);
  const onResize = useCallback(
    (size: { height: number }): void => {
      memory.write({ viewportHeight: size.height });
      if (size.height > 0) {
        setViewportKnown(true);
      }
    },
    [memory],
  );

  // Where the list starts when react-window mounts it. `scrollToRow`
  // cannot do this: on the commit that mounts the list its element is
  // not attached yet, so the call is a no-op and the list would paint
  // at the top. In priority order: a row selected from outside while
  // the list was away (centred once the viewport height is known), the
  // tail if the list was following, else the offset the user left it at.
  const remembered = memory.read();
  const pendingIndex =
    selectedId !== null && selectedId !== remembered.shownSelection ? indexOf(selectedId) : -1;
  const defaultScrollOffset =
    pendingIndex >= 0
      ? Math.max(
          0,
          pendingIndex * rowHeight - Math.max(0, remembered.viewportHeight - rowHeight) / 2,
        )
      : !remembered.following
        ? remembered.scrollTop
        : remembered.viewportHeight > 0
          ? Math.max(0, rowCount * rowHeight - remembered.viewportHeight)
          : 0;

  // A selection made outside the list (Jump to frame): bring the row on
  // screen and release the tail, or the next batch would pull it away.
  // Declared before the follow effect so the latch is already released
  // when that one runs.
  useEffect(() => {
    if (selectedId === null || selectedId === memory.read().shownSelection) {
      return;
    }
    const index = indexOf(selectedId);
    if (index < 0) {
      // Not in the list (yet): filtered out, or newer than the last poll.
      return;
    }
    memory.write({ shownSelection: selectedId, following: false });
    listRef.current?.scrollToRow({ index, align: "center" });
  }, [selectedId, indexOf, memory, listRef]);

  useEffect(() => {
    if (!memory.read().following || rowCount === 0) {
      return;
    }
    listRef.current?.scrollToRow({ index: rowCount - 1, align: "end" });
    // signal carries both length growth AND in-place tail rotation
    // when the ring buffer is at cap.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [signal, viewportKnown]);

  return {
    listProps: {
      onScroll,
      onWheel: armUserInput,
      onTouchStart: armUserInput,
      onTouchMove: armUserInput,
      onMouseDown: armUserInput,
      onResize,
      defaultScrollOffset,
    },
    armUserInput,
    markOwnSelection,
  };
}
