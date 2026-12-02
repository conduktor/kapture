/**
 * Shared setup for the tests that mount the whole App against the fake
 * backend: one environment per test, plus the few queries every test
 * needs to find list rows.
 */
import { cleanup, screen, within } from "@testing-library/react";
import type { UserEvent } from "@testing-library/user-event";
import { clearMocks } from "@tauri-apps/api/mocks";

import { installDomStubs, installPollClock, type PollClock } from "./domStubs";
import { installFakeBackend, type FakeBackend } from "./fakeBackend";

export interface SmokeEnv {
  backend: FakeBackend;
  polls: PollClock;
  dispose: () => void;
}

export function createSmokeEnv(): SmokeEnv {
  window.localStorage.clear();
  installDomStubs();
  const polls = installPollClock();
  const backend = installFakeBackend();
  return {
    backend,
    polls,
    dispose() {
      cleanup();
      clearMocks();
      polls.restore();
    },
  };
}

/** Mode picker → proxy dialog → Start proxy → connected. */
export async function connectProxy(user: UserEvent): Promise<void> {
  await user.click(await screen.findByText("Proxy a Kafka cluster"));
  await user.click(await screen.findByRole("button", { name: "Start proxy" }));
  await screen.findByLabelText("Proxy status bar");
}

/** Rows currently rendered by the virtual list inside the labelled section. */
export function rowsIn(label: string): HTMLElement[] {
  return within(screen.getByLabelText(label)).queryAllByRole("listitem");
}

/** 1-based position of the last rendered row (`aria-posinset`). */
export function maxPos(label: string): number {
  return Math.max(...rowsIn(label).map((r) => Number(r.getAttribute("aria-posinset"))));
}

/** Number of rows the list holds, rendered or not (`aria-setsize`). */
export function setSize(label: string): number {
  return Number(rowsIn(label)[0]?.getAttribute("aria-setsize") ?? 0);
}

export function rowWithText(label: string, text: string): HTMLElement {
  const row = rowsIn(label).find((r) => r.textContent.includes(text));
  if (!row) {
    throw new Error(`no row containing ${text}`);
  }
  return row;
}

export function tabLabel(name: RegExp): string {
  return screen.getByRole("tab", { name }).textContent;
}
