/**
 * The shared Redis URL check (src/core/redis-url.ts) and its entry points.
 *
 * ioredis turns an unparseable URL into its defaults (localhost:6379), so a
 * typo would silently reach the shared Redis. Nothing here connects: the
 * helper is pure, the ioredis comparison uses lazyConnect and only reads the
 * resolved options, and the subprocess cases exit before any client exists.
 */
import { describe, expect, it, beforeAll } from "vitest";
import { spawnSync } from "node:child_process";
import { join } from "node:path";
import { Redis } from "ioredis";
import {
  checkRedisUrl, checkResolvedRedisUrl, InvalidRedisUrlError, redactRedisUrl, requireRedisUrl, resolveRedisUrl,
} from "../src/core/redis-url.js";
import { parseTurnStateArgs } from "../src/core/turn-state-cli.js";
import { parseWatchdogArgs } from "../src/core/watchdog-report.js";
import { parseRegistrationsArgs } from "../src/core/registration-audit.js";
import { RedisClient } from "../src/mcp-server/redis-client.js";
import { probeClient } from "../src/claude/inbox-probe.js";
// @ts-expect-error untyped local ESM tooling module
import { ensureTestBuild } from "../scripts/lib/ensure-test-build.mjs";

const VALID = [
  "redis://127.0.0.1:6379",
  "redis://127.0.0.1:6379/0",
  "redis://127.0.0.1:6379/15",
  "redis://localhost",
  "redis://host/",
  "rediss://user:secret@host:6380/0",
  "redis://:secret@host:6379/2",
  "redis://[::1]:6380/1",
  "REDIS://host:1/2",
  "redis://host:6379/0?family=6",
  "redis://host:6379?db=3",
  "/run/redis/redis.sock",
  "/run/redis/redis.sock?db=14",
  "unix:///run/redis/redis.sock",
  "unix:///run/redis/redis.sock?db=3",
];

const INVALID = [
  "",
  "redis://",
  "rediss://",
  "redis://:secret@",
  "redis://user:secret@/0",
  "redis:///0",
  "redis:///x.sock",
  "redis:/x",
  "redis:host",
  "unix:",
  "unix://",
  "unix://relative.sock",
  "run/redis.sock",
  "localhost:6379",
  "redis://host:notaport",
  "redis://host:99999",
  "redis://host:0",
  "redis://host:6379/abc",
  "redis://host/0/1",
  "redis://host?path=/other.sock",
  "redis://host?host=other",
  "redis://host?port=1",
  "reds://host:6380",
  "rediss//host",
  "http://host:6379",
  " redis://host",
  "redis://host\n",
  "/run/redis.sock?db=16",
  "//run/redis.sock",
];

describe("checkRedisUrl", () => {
  it.each(VALID)("accepts %s", (value) => {
    expect(checkRedisUrl(value)).toEqual({ ok: true, url: value });
    expect(requireRedisUrl(value)).toBe(value);
  });

  it.each(INVALID)("refuses %j", (value) => {
    const checked = checkRedisUrl(value);
    expect(checked.ok).toBe(false);
    expect(() => requireRedisUrl(value, "REDIS_URL")).toThrow(InvalidRedisUrlError);
  });

  it("refuses non-strings without throwing", () => {
    expect(checkRedisUrl(undefined)).toMatchObject({ ok: false });
    expect(checkRedisUrl(6379)).toMatchObject({ ok: false });
  });

  it("every refused TCP spelling is one ioredis would silently resolve elsewhere", () => {
    // The motivating fallback, observed without connecting.
    for (const value of ["redis://", "redis://:secret@", "redis://host:notaport", "redis:/x", "unix:"]) {
      const client = new Redis(value, { lazyConnect: true });
      try {
        expect(client.options.port).toBe(6379);
      } finally {
        client.disconnect();
      }
    }
  });
});

describe("error messages", () => {
  it("name the source and the value, with credentials redacted", () => {
    let message = "";
    try { requireRedisUrl("redis://user:hunter2@", "GPTQUEUE_REDIS_URL"); } catch (error) { message = (error as Error).message; }
    expect(message).toContain("GPTQUEUE_REDIS_URL");
    expect(message).toContain('"redis://***@"');
    expect(checkRedisUrl("redis://")).toMatchObject({ ok: false, reason: expect.stringContaining("no host") });
    expect(message).not.toContain("hunter2");
    expect((() => { try { requireRedisUrl("x"); } catch (error) { return (error as InvalidRedisUrlError).code; } return null; })())
      .toBe("INVALID_REDIS_URL");
  });

  it("redact passwords containing @, / and :", () => {
    expect(redactRedisUrl("redis://u:p@ss/w:rd@host:1/0")).toBe("redis://***@host:1/0");
    expect(redactRedisUrl("rediss://:pw@host")).toBe("rediss://***@host");
    expect(redactRedisUrl("pw@host:6379")).toBe("***@host:6379");
    expect(redactRedisUrl("redis://host:1/0")).toBe("redis://host:1/0");
    expect(redactRedisUrl("/run/a@b/redis.sock")).toBe("/run/a@b/redis.sock");
  });

  it("report a bad port", () => {
    expect(checkRedisUrl("redis://host:notaport")).toMatchObject({ ok: false, reason: expect.stringContaining("port") });
  });
});

describe("resolveRedisUrl", () => {
  it("prefers the explicit value, then a non-empty REDIS_URL, then the fallback", () => {
    expect(resolveRedisUrl("redis://a/1", { REDIS_URL: "redis://b/2" }, "redis://c/3")).toBe("redis://a/1");
    expect(resolveRedisUrl(undefined, { REDIS_URL: "redis://b/2" }, "redis://c/3")).toBe("redis://b/2");
    expect(resolveRedisUrl("", { REDIS_URL: "" }, "redis://c/3")).toBe("redis://c/3");
  });

  it("names the source that supplied a bad value", () => {
    expect(checkResolvedRedisUrl("redis://", {}, "redis://c/3")).toMatchObject({ ok: false, reason: expect.stringContaining("--redis-url") });
    expect(checkResolvedRedisUrl(undefined, { REDIS_URL: "redis://" }, "redis://c/3")).toMatchObject({ ok: false, reason: expect.stringContaining("REDIS_URL") });
  });
});

describe("library entry points refuse before constructing a client", () => {
  it("RedisClient and probeClient throw InvalidRedisUrlError", () => {
    expect(() => new RedisClient(null, "redis://host:notaport")).toThrow(InvalidRedisUrlError);
    expect(() => probeClient("redis://")).toThrow(InvalidRedisUrlError);
  });

  it("CLI parsers report a malformed URL as a usage error", () => {
    const turn = ["--name", "worker", "--source", "probe", "--clear-busy"];
    expect(parseTurnStateArgs([...turn, "--redis-url", "redis://"], {})).toMatchObject({ ok: false, reason: expect.stringContaining("Invalid Redis URL from --redis-url") });
    expect(parseTurnStateArgs(turn, { REDIS_URL: "redis:/x" })).toMatchObject({ ok: false, reason: expect.stringContaining("REDIS_URL") });
    expect(parseWatchdogArgs(["--status", "--redis-url", "redis://host:notaport"], {})).toMatchObject({ ok: false });
    expect(parseRegistrationsArgs(["--json", "--since", "2026-01-01T00:00:00Z", "--until", "2026-01-02T00:00:00Z", "--redis-url", "unix:"], {}))
      .toEqual(expect.stringContaining("Invalid Redis URL"));
  });
});

describe("gptqueue-server startup", () => {
  const ROOT = process.cwd();
  beforeAll(async () => { await ensureTestBuild(ROOT); }, 180_000);

  it.each(["redis://", "redis://:hunter2@", "redis://host:notaport", "redis:/x"])("exits 1 with redis_url_invalid for REDIS_URL=%j", (value) => {
    const env: NodeJS.ProcessEnv = { ...process.env, REDIS_URL: value };
    delete env.GPTQUEUE_DAEMON_URL;
    delete env.GPTQ_AGENT_NAME;
    const result = spawnSync(process.execPath, [join(ROOT, "bin", "gptqueue-server")], {
      cwd: ROOT, env, encoding: "utf8", input: "", timeout: 20_000,
    });
    expect(result.status).toBe(1);
    const line = JSON.parse(result.stderr.trim().split("\n").at(-1) ?? "{}") as { event?: string; message?: string };
    expect(line.event).toBe("redis_url_invalid");
    expect(line.message).toContain("Invalid Redis URL from REDIS_URL");
    expect(result.stderr).not.toContain("hunter2");
  });
});
