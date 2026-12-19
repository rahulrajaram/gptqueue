/**
 * Entry points that spawn a child must refuse a malformed or explicitly empty
 * Redis URL before taking a lock, printing a startup banner, or spawning.
 * Nothing here connects to Redis: both spawn paths are mocked to throw, and
 * every case exits before a client could be created.
 */
import { existsSync, mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

const mocks = vi.hoisted(() => ({
  childSpawn: vi.fn(() => { throw new Error("child_process.spawn must not be called"); }),
  ptySpawn: vi.fn(() => { throw new Error("node-pty spawn must not be called"); }),
}));

vi.mock("node:child_process", async (importOriginal) => ({
  ...(await importOriginal<typeof import("node:child_process")>()),
  spawn: mocks.childSpawn,
}));
vi.mock("node-pty", () => ({ spawn: mocks.ptySpawn }));

import { parseAttachArgs, runAgyAttachCli } from "../src/agy/attach.js";

beforeEach(() => {
  mocks.childSpawn.mockClear();
  mocks.ptySpawn.mockClear();
});

describe("gptqueue-agy-attach --redis-url", () => {
  let scratch = "";
  beforeEach(() => { scratch = mkdtempSync(join(tmpdir(), "gptq-attach-url-")); });
  afterEach(() => { rmSync(scratch, { recursive: true, force: true }); });

  // Everything else valid, so without the refusal the run would reach the lock and spawn.
  const env = (): NodeJS.ProcessEnv => ({
    ANTIGRAVITY_CONVERSATION_ID: "conv-redis-url-guard",
    ANTIGRAVITY_LS_ADDRESS: "127.0.0.1:65000",
    ANTIGRAVITY_CSRF_TOKEN: "synthetic-csrf",
    GPTQ_AGENT_NAME: "agy-redis-url-guard",
    GPTQ_AGY_RUNTIME_DIR: join(scratch, "runtime"),
    REDIS_URL: "/nonexistent/gptq-redis-url-guard.sock",
  });

  it.each([[["--redis-url="]], [["--redis-url", ""]], [["--name", "agy-x", "--redis-url="]]])(
    "rejects an explicitly empty value %j before locking or spawning",
    async (argv) => {
      expect(parseAttachArgs(argv)).toEqual({ kind: "error", message: "--redis-url requires a Redis URL" });
      const result = await runAgyAttachCli(argv, "/nonexistent/attach.js", env(), scratch);
      expect(result.exitCode).toBe(2);
      expect(JSON.parse(result.stderr)).toMatchObject({ status: "error", code: "INVALID_ARGS" });
      expect(mocks.childSpawn).not.toHaveBeenCalled();
      expect(existsSync(join(scratch, "runtime"))).toBe(false);
    },
  );

  it("still falls back when --redis-url is omitted", () => {
    expect(parseAttachArgs([])).toEqual({ kind: "attach", explicitName: null, redisUrl: null });
    expect(parseAttachArgs(["--redis-url=/run/r.sock"])).toMatchObject({ kind: "attach", redisUrl: "/run/r.sock" });
  });

  it("refuses a malformed value with a redacted message before locking or spawning", async () => {
    const result = await runAgyAttachCli(["--redis-url=redis://default:SYNTHPW"], "/nonexistent/attach.js", env(), scratch);
    expect(result.exitCode).toBe(2);
    expect(JSON.parse(result.stderr)).toMatchObject({ code: "INVALID_REDIS_URL", message: expect.stringContaining("Invalid Redis URL from --redis-url") });
    expect(result.stderr).not.toContain("SYNTHPW");
    expect(mocks.childSpawn).not.toHaveBeenCalled();
    expect(existsSync(join(scratch, "runtime"))).toBe(false);
  });
});

describe("gptqueue-pty startup", () => {
  const saved = { argv: process.argv, redisUrl: process.env.REDIS_URL };
  afterEach(() => {
    process.argv = saved.argv;
    if (saved.redisUrl === undefined) delete process.env.REDIS_URL;
    else process.env.REDIS_URL = saved.redisUrl;
    vi.restoreAllMocks();
  });

  it.each(["redis://", "redis://default:SYNTHPW", "redis://:SYNTHPW", "redis:/x"])(
    "exits 1 for REDIS_URL=%j before the banner or spawning the CLI",
    async (value) => {
      vi.resetModules();
      process.argv = [process.execPath, "gptqueue-pty", "--agent", "pty-guard", "--cmd", "/nonexistent/cli"];
      process.env.REDIS_URL = value;
      const exit = vi.spyOn(process, "exit").mockImplementation(((code?: string | number | null) => { throw new Error(`exit ${code}`); }) as typeof process.exit);
      const log = vi.spyOn(console, "log").mockImplementation(() => undefined);
      const error = vi.spyOn(console, "error").mockImplementation(() => undefined);
      await expect(import("../src/pty-wrapper/index.js")).rejects.toThrow("exit 1");
      expect(exit).toHaveBeenCalledWith(1);
      expect(mocks.ptySpawn).not.toHaveBeenCalled();
      expect(log).not.toHaveBeenCalled();
      const stderr = error.mock.calls.map((args) => args.join(" ")).join("\n");
      expect(stderr).toContain("[gptqueue-pty] REFUSING TO START: Invalid Redis URL from REDIS_URL");
      expect(stderr).not.toContain("SYNTHPW");
    },
  );
});
