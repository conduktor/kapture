// @vitest-environment jsdom
/**
 * The MCP dialog against each answer `mcp_info` can give
 * (`commands::McpInfo` in `src-tauri/src/commands.rs`).
 *
 * A URL and a token are shown for a server that listens and for
 * nothing else: a client configured from this dialog sends the token
 * to whatever answers on the port.
 */
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { invoke } from "@tauri-apps/api/core";

import App from "../App";
import { McpModal } from "../components/McpModal";
import { connectProxy, createSmokeEnv, type SmokeEnv } from "./harness";

const URL = "http://127.0.0.1:7878/mcp";
const TOKEN = "3f1c9d2e7a5b4c6d8e9f0a1b2c3d4e5f";
const TOKEN_PATH = "/home/dev/.config/io.kapture.app/mcp-token";

let env: SmokeEnv;

beforeEach(() => {
  env = createSmokeEnv();
});

afterEach(() => {
  env.dispose();
});

/** Opens the dialog on what the backend answers, once it has answered. */
async function openOn(answer: unknown): Promise<HTMLElement> {
  env.backend.override.mcp_info = () => answer;
  render(<McpModal onClose={() => undefined} />);
  const dialog = screen.getByRole("dialog", { name: "MCP integration" });
  await waitFor(() => {
    expect(dialog.textContent).not.toContain("Loading");
  });
  return dialog;
}

/** Nothing a client could be configured with. */
function expectNothingToCopy(dialog: HTMLElement): void {
  expect(screen.queryByRole("tablist")).toBeNull();
  expect(screen.queryByRole("button", { name: /copy/i })).toBeNull();
  expect(dialog.textContent).not.toContain("Bearer ");
  expect(dialog.textContent).not.toContain("http://");
  expect(dialog.textContent).not.toContain(TOKEN);
}

describe("MCP dialog: a server that listens", () => {
  it("shows the URL and the token in the snippets, and where the token is stored", async () => {
    const user = userEvent.setup();
    const dialog = await openOn({
      status: "listening",
      url: URL,
      port: 7878,
      token: TOKEN,
      tokenPath: TOKEN_PATH,
    });

    expect(screen.getByRole("tablist")).toBeTruthy();
    expect(dialog.textContent).toContain(URL);
    expect(dialog.textContent).toContain(`Bearer ${TOKEN}`);

    await user.click(screen.getByRole("tab", { name: "URL & Token" }));
    expect(dialog.textContent).toContain(TOKEN_PATH);
  });
});

describe("MCP dialog: a server that does not listen", () => {
  it("still starting: says so, with nothing to copy", async () => {
    const dialog = await openOn({ status: "starting" });

    expect(dialog.textContent).toContain("still starting");
    expectNothingToCopy(dialog);
  });

  it("port taken, token issued earlier: says clients may have sent it and how to replace it", async () => {
    const dialog = await openOn({
      status: "failed",
      port: 7878,
      reason: "Address already in use (os error 48)",
      portInUse: true,
      issuedTokenPath: TOKEN_PATH,
    });

    expect(dialog.textContent).toContain("port 7878 is already in use by another program");
    expect(dialog.textContent).toContain("lsof -nP -iTCP:7878 -sTCP:LISTEN");
    // Who may hold the token now.
    expect(dialog.textContent).toMatch(
      /clients already configured for Kapture have been sending it their bearer token/i,
    );
    // How to have another one issued.
    expect(dialog.textContent).toMatch(new RegExp(`delete\\s*${TOKEN_PATH}`));
    expect(dialog.textContent).toMatch(/new token/i);
    expectNothingToCopy(dialog);
  });

  it("port taken, no token ever issued: nothing to replace, and it does not say there is", async () => {
    const dialog = await openOn({
      status: "failed",
      port: 7878,
      reason: "Address already in use (os error 48)",
      portInUse: true,
    });

    expect(dialog.textContent).toContain("port 7878 is already in use by another program");
    expect(dialog.textContent).not.toMatch(/sending it their bearer token/i);
    expect(dialog.textContent).not.toMatch(/delete/i);
    expectNothingToCopy(dialog);
  });

  it("failed for another reason: shows the reason and no talk of a token gone astray", async () => {
    const dialog = await openOn({
      status: "failed",
      port: 7878,
      reason: `bearer token at ${TOKEN_PATH}: Is a directory (os error 21)`,
      portInUse: false,
    });

    expect(dialog.textContent).toContain("Is a directory (os error 21)");
    expect(dialog.textContent).not.toMatch(/sending it their bearer token/i);
    expect(screen.queryByRole("tablist")).toBeNull();
    expect(dialog.textContent).not.toContain("Bearer ");
  });
});

describe("MCP dialog: an answer whose status it does not know", () => {
  it.each([
    ["no status at all", { url: URL, token: TOKEN }],
    ["a status from another version", { status: "paused", url: URL, token: TOKEN, port: 7878 }],
    [
      "listening without a token",
      { status: "listening", url: URL, port: 7878, tokenPath: TOKEN_PATH },
    ],
    ["not an object", null],
  ])("%s: does not show a listening server", async (_label, answer) => {
    const dialog = await openOn(answer);

    expect(dialog.textContent).toMatch(/did not report a state this dialog knows/i);
    expectNothingToCopy(dialog);
  });
});

describe("fake backend: mcp_info", () => {
  it("answers in the shape of commands::McpInfo::Listening", async () => {
    const answer = await invoke<Record<string, unknown>>("mcp_info");

    expect(Object.keys(answer).sort()).toEqual(["port", "status", "token", "tokenPath", "url"]);
    expect(answer.status).toBe("listening");
    expect(answer.url).toBe(`http://127.0.0.1:${String(answer.port)}/mcp`);
  });

  it("opens the dialog from the top bar on a listening server", async () => {
    const user = userEvent.setup();
    render(<App />);
    await connectProxy(user);

    await user.click(screen.getByRole("button", { name: "MCP" }));

    await screen.findByRole("tablist", { name: "MCP integration targets" });
    const answer = await invoke<{ url: string; token: string }>("mcp_info");
    const dialog = screen.getByRole("dialog", { name: "MCP integration" });
    expect(dialog.textContent).toContain(answer.url);
    expect(dialog.textContent).toContain(`Bearer ${answer.token}`);
  });
});
