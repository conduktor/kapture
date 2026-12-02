/**
 * jsdom has no layout engine. react-window sizes its viewport from a
 * ResizeObserver entry, so without one every List renders a 0px
 * window. This stub reports a fixed viewport so the virtualiser
 * renders a realistic slice. It does NOT make scroll offsets real:
 * anything that depends on actual scrolling needs a browser.
 */
export const VIEWPORT = { height: 600, width: 900 };

export function installDomStubs(): void {
  class FixedResizeObserver {
    private readonly cb: ResizeObserverCallback;
    constructor(cb: ResizeObserverCallback) {
      this.cb = cb;
    }
    observe(target: Element): void {
      this.cb([{ target, contentRect: VIEWPORT } as unknown as ResizeObserverEntry], this);
    }
    unobserve(): void {
      /* no-op */
    }
    disconnect(): void {
      /* no-op */
    }
  }
  globalThis.ResizeObserver = FixedResizeObserver;
  window.ResizeObserver = FixedResizeObserver;

  // jsdom elements have no `scrollTo`. Without it react-window falls back
  // to a state-only path that forgets the offset on the next rowProps
  // change (it re-reads `scrollTop`, which stays 0). Record the offset
  // and fire `scroll` so the virtualiser keeps its window, as a browser
  // would.
  Element.prototype.scrollTo = function scrollTo(
    this: Element,
    arg?: ScrollToOptions | number,
    y?: number,
  ): void {
    const top = typeof arg === "object" ? arg.top : y;
    if (typeof top === "number") {
      this.scrollTop = top;
    }
    this.dispatchEvent(new Event("scroll"));
  };
}

/** The interval the App polls the backend at (`src/App.tsx`). */
const POLL_MS = 1000;

export interface PollClock {
  /** Fire every parked 1 Hz poll once, as if a second had elapsed. */
  tick: () => void;
  restore: () => void;
}

/**
 * The App polls with `window.setInterval(…, 1000)`. Waiting on the real
 * clock made this suite take 7 s for a few polls. The clock parks those
 * intervals and fires them on demand; every other interval (Testing
 * Library's own 50 ms polling) stays real, and so does `setTimeout`.
 */
export function installPollClock(): PollClock {
  const realSetInterval = window.setInterval.bind(window);
  const realClearInterval = window.clearInterval.bind(window);
  // Restoring from the descriptors puts the original functions back,
  // not the bound copies used above for pass-through calls.
  const setDescriptor = Object.getOwnPropertyDescriptor(window, "setInterval");
  const clearDescriptor = Object.getOwnPropertyDescriptor(window, "clearInterval");
  if (!setDescriptor || !clearDescriptor) {
    throw new Error("window.setInterval / clearInterval are not own properties");
  }
  const parked = new Map<number, Exclude<TimerHandler, string>>();
  // Real timer ids are positive, so negative ids cannot collide with them.
  let nextId = -1;

  window.setInterval = (handler: TimerHandler, delay?: number): number => {
    if (delay !== POLL_MS || typeof handler === "string") {
      return realSetInterval(handler, delay);
    }
    const id = nextId;
    nextId -= 1;
    parked.set(id, handler);
    return id;
  };
  window.clearInterval = (id?: number): void => {
    if (id !== undefined && parked.delete(id)) {
      return;
    }
    realClearInterval(id);
  };

  return {
    tick() {
      for (const handler of Array.from(parked.values())) {
        window.setTimeout(handler, 0);
      }
    },
    restore() {
      Object.defineProperty(window, "setInterval", setDescriptor);
      Object.defineProperty(window, "clearInterval", clearDescriptor);
    },
  };
}
