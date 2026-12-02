import { existsSync, readFileSync } from "node:fs";
import { describe, expect, it } from "vitest";
import { renderPages } from "./build-blog.mjs";

describe("blog:build", () => {
  it("regenerates the committed pages byte for byte", async () => {
    const pages = await renderPages();
    expect(pages.length).toBeGreaterThan(1);

    // Paths only: a failure names the stale pages instead of dumping their HTML.
    // The fix is `pnpm blog:build`, then commit docs/blog.
    const stale = pages
      .filter(({ path, html }) => !existsSync(path) || readFileSync(path, "utf8") !== html)
      .map(({ path }) => path);
    expect(stale).toEqual([]);
  }, 30_000);
});
