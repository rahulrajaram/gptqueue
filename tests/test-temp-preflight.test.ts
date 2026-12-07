import { describe, expect, it } from "vitest";
import { mkdirSync, mkdtempSync, realpathSync, rmSync, symlinkSync, unlinkSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
// @ts-expect-error untyped local ESM tooling module
import { validateTestTempDir } from "../scripts/lib/test-temp-preflight.mjs";
// @ts-expect-error untyped local ESM tooling module
import { MAX_SOCKET_PATH_BYTES, RUN_DIR_PREFIX, SOCKET_NAME } from "../scripts/lib/owned-redis.mjs";

const isExistsError = (error: unknown): boolean => typeof error === "object" && error !== null && "code" in error && error.code === "EEXIST";

describe("Vitest temp directory preflight", () => {
  it("accepts the configured default and an existing writable external directory", () => {
    expect(validateTestTempDir()).toBe(realpathSync(tmpdir()));
    expect(validateTestTempDir(tmpdir())).toBe(realpathSync(tmpdir()));
  });

  it("rejects a nested socket overflow even when the direct Redis path fits", () => {
    const base = tmpdir();
    expect(validateTestTempDir(base)).toBe(realpathSync(base));
    let candidate: string | undefined;
    try {
      const suffix = `gq-env-XXXXXX/${RUN_DIR_PREFIX}XXXXXX/${SOCKET_NAME}`;
      for (let length = 1; length < 100; length += 1) {
        const path = join(base, "t".repeat(length));
        const directLength = Buffer.byteLength(join(path, `${RUN_DIR_PREFIX}XXXXXX`, SOCKET_NAME));
        const nestedLength = Buffer.byteLength(join(path, suffix));
        if (directLength <= MAX_SOCKET_PATH_BYTES && nestedLength > MAX_SOCKET_PATH_BYTES) {
          try { mkdirSync(path); candidate = path; break; }
          catch (error) { if (!isExistsError(error)) throw error; }
        }
      }
      expect(candidate).toBeDefined();
      expect(() => validateTestTempDir(candidate)).toThrow(/too long.*maximum 107/u);
    } finally { if (candidate) rmSync(candidate, { recursive: true, force: true }); }
  });

  it("checks the lexical symlink path length and refuses Git worktrees through symlinks", () => {
    const base = tmpdir();
    const resolvedBase = realpathSync(base);
    expect(validateTestTempDir(base)).toBe(resolvedBase);
    let longLink: string | undefined;
    let worktreeLink: string | undefined;
    try {
      const suffix = `gq-env-XXXXXX/${RUN_DIR_PREFIX}XXXXXX/${SOCKET_NAME}`;
      for (let length = 1; length < 100; length += 1) {
        const path = join(base, "l".repeat(length));
        if (Buffer.byteLength(join(path, suffix)) > MAX_SOCKET_PATH_BYTES && Buffer.byteLength(join(resolvedBase, suffix)) <= MAX_SOCKET_PATH_BYTES) {
          try { symlinkSync(resolvedBase, path); longLink = path; break; }
          catch (error) { if (!isExistsError(error)) throw error; }
        }
      }
      expect(longLink).toBeDefined();
      expect(() => validateTestTempDir(longLink)).toThrow(/too long/u);

      const checkoutLength = Math.max(
        Buffer.byteLength(join(process.cwd(), suffix)),
        Buffer.byteLength(join(realpathSync(process.cwd()), suffix)),
      );
      expectRefusalForPath(process.cwd(), checkoutLength <= MAX_SOCKET_PATH_BYTES
        ? /inside a Git worktree/u
        : /too long/u);

      for (let length = 1; length < 20; length += 1) {
        const path = join(base, "w".repeat(length));
        try { symlinkSync(process.cwd(), path); worktreeLink = path; break; }
        catch (error) { if (!isExistsError(error)) throw error; }
      }
      expect(worktreeLink).toBeDefined();
      const nestedLength = Buffer.byteLength(join(worktreeLink!, suffix));
      expectRefusalForPath(worktreeLink!, nestedLength <= MAX_SOCKET_PATH_BYTES
        ? /inside a Git worktree/u
        : /too long/u);
    } finally {
      if (longLink) unlinkSync(longLink);
      if (worktreeLink) unlinkSync(worktreeLink);
    }
  });

  it("refuses the directory when git is unavailable instead of silently accepting it", async () => {
    // A hidden git made this guard accept the real Server checkout before the
    // fix: a failed probe is not evidence of a non-worktree.
    const { spawnSync } = await import("node:child_process");
    const module = new URL("../scripts/lib/test-temp-preflight.mjs", import.meta.url).href;
    const dir = mkdtempSync(join(tmpdir(), "gptq-preflight-nogit-"));
    try {
      const child = spawnSync(process.execPath, ["--input-type=module", "-e",
        `const { validateTestTempDir } = await import(${JSON.stringify(module)});` +
        `try { validateTestTempDir(${JSON.stringify(dir)}); console.log("ACCEPTED"); }` +
        `catch (error) { console.log("THREW:" + error.message); }`,
      ], { env: { ...process.env, PATH: "" }, encoding: "utf8" });
      expect(child.stdout, "the guard refuses rather than accepting").toContain("THREW:");
      expect(child.stdout).toMatch(/git executable is not available/i);
      expect(child.stdout).not.toContain("ACCEPTED");
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  function expectRefusalForPath(path: string, expected: RegExp): void {
    expect(() => validateTestTempDir(path)).toThrow(expected);
  }
});
