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
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Redis } from "ioredis";
import {
  checkRedisUrl, checkResolvedRedisUrl, InvalidRedisUrlError, ioredisTarget, parseRedisTarget, redactRedisUrl, REDIS_URL_EXPECTED, requireRedisUrl, resolveRedisUrl,
} from "../src/core/redis-url.js";
import { runClaudeHook } from "../src/claude/hook.js";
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
  // Accepted by a plain URL parser but read differently by ioredis.
  "redis://%68ost",
  "redis://evil.com%40good",
  "redis://host?db=x",
  // Newly refused spellings that ioredis used to accept.
  "host:6379",
  "unix:/run/redis.sock",
  "/run/redis.sock?family=6",
  "redis://u:pass word@host",
  "/run/my redis.sock",
  // ioredis's url.parse throws on a malformed userinfo escape.
  "redis://user:%ZZ@host",
  "redis://%E0%A4%A@host",
];

describe("checkRedisUrl", () => {
  it.each(VALID)("accepts %s", (value) => {
    expect(checkRedisUrl(value)).toEqual({ ok: true, url: value });
    expect(requireRedisUrl(value)).toBe(value);
  });

  it.each(VALID)("reads %s exactly as ioredis resolves it", (value) => {
    const parsed = parseRedisTarget(value);
    expect(parsed.ok).toBe(true);
    if (parsed.ok) expect(ioredisTarget(value)).toEqual(parsed.target);
  });

  it("refuses percent-encoded hosts that ioredis resolves elsewhere", () => {
    // Observed without connecting: lazyConnect options only.
    expect(ioredisTarget("redis://%68ost")).toMatchObject({ host: "localhost", port: 6379 });
    expect(ioredisTarget("redis://evil.com%40good")).toMatchObject({ host: "evil.com" });
    expect(checkRedisUrl("redis://%68ost")).toMatchObject({ ok: false, reason: expect.stringContaining("percent-encoding") });
  });

  it.each(INVALID)("refuses %j", (value) => {
    const checked = checkRedisUrl(value);
    expect(checked.ok).toBe(false);
    expect(() => requireRedisUrl(value, "REDIS_URL")).toThrow(InvalidRedisUrlError);
  });

  it("refuses malformed userinfo escapes that would make ioredis throw", () => {
    expect(() => ioredisTarget("redis://user:%ZZ@host")).toThrow(URIError);
    expect(checkRedisUrl("redis://user:%ZZ@host")).toMatchObject({ ok: false, reason: expect.stringContaining("malformed percent-escape") });
    expect(checkRedisUrl("redis://us%ZZer@host")).toMatchObject({ ok: false, reason: expect.stringContaining("malformed percent-escape") });
    expect(checkRedisUrl("redis://user:p%25ss@host")).toEqual({ ok: true, url: "redis://user:p%25ss@host" });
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
    expect(redactRedisUrl("redis://u:p@ss/w:rd@host:1/0")).toBe("redis://***");
    expect(redactRedisUrl("rediss://:pw@host")).toBe("rediss://***@host");
    expect(redactRedisUrl("pw@host:6379")).toBe("***@host:6379");
    expect(redactRedisUrl("redis://host:1/0")).toBe("redis://host:1/0");
    expect(redactRedisUrl("/run/a@b/redis.sock")).toBe("/run/a@b/redis.sock");
    expect(redactRedisUrl("/run/a@b/redis.sock?db=4&password=secret#frag")).toBe("/run/a@b/redis.sock?db=4&password=***#***");
    expect(redactRedisUrl("//host")).toBe("***");
    expect(redactRedisUrl("//user:secret/path@host:6379?password=x#frag")).toBe("***");
    expect(redactRedisUrl("/user:secret@host?password=x")).toBe("***");
    expect(redactRedisUrl("/run/user:secret@host?password=x")).toBe("***");
    expect(redactRedisUrl("/run/user:secret?password=x")).toBe("***");
  });

  it("redact credential-bearing query values and fragments", () => {
    expect(redactRedisUrl("redis://host:1/0?password=hunter2&db=3&family=6")).toBe("redis://host:1/0?password=***&db=3&family=6");
    expect(redactRedisUrl("redis://host?username=u&sentinelPassword=x#frag")).toBe("redis://host?username=***&sentinelPassword=***#***");
    expect(redactRedisUrl("/run/r.sock?password=hunter2")).toBe("/run/r.sock?password=***");
    expect(redactRedisUrl("/run/r.sock?db=secret&family=hidden")).toBe("/run/r.sock?db=***&family=***");
    expect(redactRedisUrl("redis://:pw@host?password=a@b")).not.toContain("a@b");
    // An `@` after `?` or `#` is ambiguous, so the whole authority and suffix go.
    expect(redactRedisUrl("redis://host:notaport?password=a@TAIL")).toBe("redis://***");
    expect(redactRedisUrl("redis://host#a@TAIL")).toBe("redis://***");
    expect(redactRedisUrl("redis://u:p@ss@host?x=a@TAIL#b@TAIL")).toBe("redis://***");
    let message = "";
    try { requireRedisUrl("redis://host:6379/abc?password=hunter2", "REDIS_URL"); } catch (error) { message = (error as Error).message; }
    expect(message).toContain("password=***");
    expect(message).not.toContain("hunter2");
  });

  // A raw `?` or `#` inside the password, before the last `@`, must not split the userinfo.
  const AMBIGUOUS = [
    ["redis://SYNTHUSER:SECRETPREFIX?TAIL@host:3", "redis://***"],
    ["redis://SYNTHUSER:SECRETPREFIX#TAIL@host:3", "redis://***"],
    ["rediss://SYNTHUSER:SECRETPREFIX?TAIL@host:3/0?db=1", "rediss://***"],
    ["REDIS://SYNTHUSER:SECRETPREFIX?TAIL#MORE@host:3", "REDIS://***"],
    ["redis://SYNTHUSER:SEC@RETPREFIX?TAIL@host:3", "redis://***"],
    ["unix://SYNTHUSER:SECRETPREFIX?TAIL@host", "unix://***"],
    ["SYNTHUSER:SECRETPREFIX?TAIL@host:3", "***"],
    ["SYNTHUSER:SECRETPREFIX#TAIL@host:3", "***"],
  ] as const;
  const SYNTHETIC = ["SYNTHUSER", "SECRETPREFIX", "SEC@RET", "RETPREFIX", "TAIL", "MORE"];

  it.each(AMBIGUOUS)("redact everything after the scheme for ambiguous %s", (value, expected) => {
    expect(redactRedisUrl(value)).toBe(expected);
  });

  it("redact ambiguous userinfo with several @ up to the last one", () => {
    expect(redactRedisUrl("redis://SYNTHUSER:SEC@RET@host:3")).toBe("redis://***@host:3");
    expect(redactRedisUrl("redis://SYNTHUSER@SECRETPREFIX:TAIL@host:3/0")).toBe("redis://***@host:3/0");
    expect(redactRedisUrl("SYNTHUSER:SEC@RET@host:3")).toBe("***@host:3");
    expect(redactRedisUrl("SYNTHUSER:SECRETPREFIX@host:3")).toBe("***@host:3");
  });

  it.each([
    // Both parsers accept redis://SYNTHUSER:SEC@RETPREFIX?TAIL@host:3 (host RETPREFIX), so it has no refusal.
    ...AMBIGUOUS.map(([value]) => value).filter((value) => !value.includes("SEC@RET")),
    "redis://SYNTHUSER:SEC@RETPREFIX@host:notaport",
    "redis://SYNTHUSER:SECRETPREFIX/TAIL@host:3",
  ])("never echo synthetic credentials in the refusal for %s", (value) => {
    const checked = checkRedisUrl(value);
    expect(checked.ok).toBe(false);
    let message = "";
    try { requireRedisUrl(value, "REDIS_URL"); } catch (error) { message = (error as Error).message; }
    expect(message).toContain("Invalid Redis URL from REDIS_URL");
    const resolved = checkResolvedRedisUrl(undefined, { REDIS_URL: value }, "redis://c/3");
    expect(resolved.ok).toBe(false);
    const reason = resolved.ok ? "" : resolved.reason;
    for (const text of [checked.ok ? "" : checked.reason, message, reason]) {
      for (const synthetic of SYNTHETIC) expect(text).not.toContain(synthetic);
    }
  });

  // No `@` at all: user:pw (or :pw) reads as host:port, and the password may run past / ? #.
  const NO_AT = [
    ["redis://:SYNTHPW", "redis://***"],
    ["redis://default:SYNTHPW", "redis://***"],
    ["redis://:SYN", "redis://***"],
    ["redis://default:SYN", "redis://***"],
    ["redis://:", "redis://***"],
    ["redis://:SYNTHPW/0", "redis://***"],
    ["redis://default:SYNTH/PW", "redis://***"],
    ["redis://default:SYNTH?PW", "redis://***"],
    ["redis://default:SYNTH#PW", "redis://***"],
    ["rediss://SYNTHUSER:SYNTHPW", "rediss://***"],
    ["redis://:12345678", "redis://***"],
    ["default:SYNTHPW", "***"],
    ["redis://[::1", "redis://***"],
  ] as const;

  it.each(NO_AT)("redact an @-less malformed credential %s", (value, expected) => {
    expect(redactRedisUrl(value)).toBe(expected);
    const checked = checkRedisUrl(value);
    expect(checked.ok).toBe(false);
    const resolved = checkResolvedRedisUrl(undefined, { REDIS_URL: value }, "redis://c/3");
    let message = "";
    try { requireRedisUrl(value, "REDIS_URL"); } catch (error) { message = (error as Error).message; }
    expect(message).toContain(`Invalid Redis URL from REDIS_URL: "${expected}"`);
    for (const text of [checked.ok ? "" : checked.reason, message, resolved.ok ? "" : resolved.reason]) {
      for (const synthetic of ["SYNTH", "SYN", "PW", "default", "12345678"]) expect(text).not.toContain(synthetic);
    }
  });

  it("keep plain host and port diagnostics without an @", () => {
    // Indistinguishable from user:password, so these are masked even when harmless.
    expect(redactRedisUrl("redis://host:notaport")).toBe("redis://***");
    expect(redactRedisUrl("redis://default:")).toBe("redis://***");
    expect(redactRedisUrl("redis://host:99999")).toBe("redis://host:99999");
    expect(redactRedisUrl("redis://host:6379/abc")).toBe("redis://host:6379/abc");
    expect(redactRedisUrl("redis://[::1]:6380/x")).toBe("redis://[::1]:6380/x");
    expect(redactRedisUrl("localhost:6379")).toBe("localhost:6379");
    expect(redactRedisUrl("http://host:6379")).toBe("http://host:6379");
    expect(redactRedisUrl("redis:/x")).toBe("redis:/x");
    expect(redactRedisUrl("unix://relative.sock")).toBe("unix://relative.sock");
    expect(redactRedisUrl("redis://")).toBe("redis://");
  });

  it.each([
    ["redis://host?SYNTHSECRET&db=3&family=6", "redis://host?***&db=3&family=6"],
    ["redis://host?password:SYNTHSECRET=x&db%3DSYNTHSECRET=x", "redis://host?***&***"],
    ["redis://host?db?SYNTHSECRET=4&family=6#SYNTHFRAGMENT", "redis://host?***&family=6#***"],
    ["redis://[deadbeef]:6379", "redis://***"],
    ["redis://host%40SYNTHSECRET:6379", "redis://***"],
    ["redis://host\\SYNTHSECRET@tail", "redis://***"],
    ["redis://host/0/SYNTHSECRET@tail", "redis://***"],
    ["redis://host?db=3#SYNTHSECRET@tail", "redis://***"],
    ["unix:///run/a@b/redis.sock?db=3&SYNTHSECRET", "unix://***"],
  ])("shows only allowlisted diagnostic fields for %s", (value, expected) => {
    expect(redactRedisUrl(value)).toBe(expected);
  });

  it("masks the ambiguous path in a refused Unix URL", () => {
    const value = "unix:///SYNTH/PASSWORD@host?db=bad";
    expect(() => requireRedisUrl(value, "REDIS_URL")).toThrow(
      /^(?![\s\S]*(?:SYNTH|PASSWORD))Invalid Redis URL from REDIS_URL: "unix:\/\/\*\*\*" \(/u,
    );
  });

  it.each([
    ["redis:/default:12345", "redis:/***", "no host after the scheme"],
    ["rediss:/default:12345/0?db=3", "rediss:/***", "no host after the scheme"],
    ["unix:/default:12345", "unix:/***", "unsupported scheme"],
  ])("masks an ambiguous colon in the single-slash refusal for %s", (value, masked, reason) => {
    const message = `Invalid Redis URL from REDIS_URL: "${masked}" (${reason}; ${REDIS_URL_EXPECTED})`;
    expect(redactRedisUrl(value)).toBe(masked);
    expect(() => requireRedisUrl(value, "REDIS_URL")).toThrow(new InvalidRedisUrlError(message));
    expect(checkResolvedRedisUrl(undefined, { REDIS_URL: value }, "redis://c/3")).toEqual({ ok: false, reason: message });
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
    // Unroutable (RFC 5737) host and lazyConnect: a regression cannot reach any real Redis.
    expect(() => new RedisClient(null, "redis://192.0.2.1:notaport")).toThrow(InvalidRedisUrlError);
    expect(() => probeClient("redis://", { lazyConnect: true })).toThrow(InvalidRedisUrlError);
  });

  it("probeClient names the source a hook passes", () => {
    expect(() => probeClient("redis:/x", { lazyConnect: true, source: "REDIS_URL" })).toThrow(/Invalid Redis URL from REDIS_URL/u);
  });

  it("CLI parsers report a malformed URL as a usage error", () => {
    const turn = ["--name", "worker", "--source", "probe", "--clear-busy"];
    expect(parseTurnStateArgs([...turn, "--redis-url", "redis://"], {})).toMatchObject({ ok: false, reason: expect.stringContaining("Invalid Redis URL from --redis-url") });
    expect(parseTurnStateArgs(turn, { REDIS_URL: "redis:/x" })).toMatchObject({ ok: false, reason: expect.stringContaining("REDIS_URL") });
    expect(parseWatchdogArgs(["--status", "--redis-url", "redis://host:notaport"], {})).toMatchObject({ ok: false });
    expect(parseRegistrationsArgs(["--json", "--since", "2026-01-01T00:00:00Z", "--until", "2026-01-02T00:00:00Z", "--redis-url", "unix:"], {}))
      .toEqual(expect.stringContaining("Invalid Redis URL"));
  });

  it("CLI parsers reject empty Redis URL arguments and use REDIS_URL when omitted", () => {
    const env = { REDIS_URL: "unix:///tmp/gptqueue-parser-test.sock" };
    const turn = ["--name", "worker", "--source", "probe", "--clear-busy"];
    const watchdog = ["--status"];
    const registrations = ["--json", "--since", "2026-01-01T00:00:00Z", "--until", "2026-01-02T00:00:00Z"];
    const reason = expect.stringContaining("--redis-url needs a non-empty value");

    expect(parseTurnStateArgs([...turn, "--redis-url", ""], env)).toMatchObject({ ok: false, reason });
    expect(parseTurnStateArgs([...turn, "--redis-url="], env)).toMatchObject({ ok: false, reason });
    expect(parseWatchdogArgs([...watchdog, "--redis-url", ""], env)).toMatchObject({ ok: false, reason });
    expect(parseRegistrationsArgs([...registrations, "--redis-url", ""], env)).toEqual(reason);

    expect(parseTurnStateArgs(turn, env)).toMatchObject({ ok: true, command: { redisUrl: env.REDIS_URL } });
    expect(parseWatchdogArgs(watchdog, env)).toMatchObject({ ok: true, args: { redisUrl: env.REDIS_URL } });
    expect(parseRegistrationsArgs(registrations, env)).toMatchObject({ redisUrl: env.REDIS_URL });
  });
});

describe("Claude hook", () => {
  it.each([
    ["redis://host/path@user:1234", "redis://***"],
    ["redis://host/path@user:secret", "redis://***"],
    ["//user:secret@host:6379", "***"],
    ["/run//secret@host?db=bad", "***"],
    ["//user:secret/path@host:6379?password=hidden#fragment", "***"],
    ["/user:secret@host?password=x", "***"],
    ["/secret@host?db=bad", "***"],
    ["/user:secret?password=x", "***"],
    ["/run/redis.sock?db=secret@host", "***"],
    ["unix:///user:secret?password=x", "unix://***"],
    ["redis:///user:secret?password=x", "redis://***"],
  ])("masks an ambiguous slash path in stderr and SessionStart for %s", async (REDIS_URL, masked) => {
    expect(checkRedisUrl(REDIS_URL).ok).toBe(false);
    const writes: string[] = [];
    const original = process.stderr.write;
    process.stderr.write = ((chunk: string | Uint8Array) => { writes.push(String(chunk)); return true; }) as typeof process.stderr.write;
    let result: Awaited<ReturnType<typeof runClaudeHook>>;
    try {
      result = await runClaudeHook(["session-start"], "{}", "/nonexistent", { REDIS_URL, HOME: "/nonexistent" });
    } finally {
      process.stderr.write = original;
    }
    expect(result.exitCode).toBe(0);
    const diagnostics = writes.map((line) => JSON.parse(line) as { event: string; message: string });
    expect(diagnostics).toEqual([{
      event: "redis_url_invalid",
      message: expect.stringContaining(`Invalid Redis URL from REDIS_URL: "${masked}" (`),
    }]);
    expect(JSON.parse(result.stdout ?? "{}")).toEqual({
      systemMessage: `gptqueue: inbox checks are off for this session. ${diagnostics[0]?.message}`,
    });
    expect(writes.join("")).not.toMatch(/secret|hidden|password=/u);
  });

  it("degrades to a logged no-op on a malformed REDIS_URL instead of failing the turn", async () => {
    const writes: string[] = [];
    const original = process.stderr.write.bind(process.stderr);
    process.stderr.write = ((chunk: string | Uint8Array) => { writes.push(String(chunk)); return true; }) as typeof process.stderr.write;
    try {
      const env = { REDIS_URL: "redis://:hunter2@", HOME: "/nonexistent" };
      expect(await runClaudeHook(["stop"], "{}", "/nonexistent", env)).toEqual({ stdout: null, exitCode: 0 });
      expect(await runClaudeHook(["user-prompt-submit"], "{}", "/nonexistent", env)).toEqual({ stdout: null, exitCode: 0 });
      const start = await runClaudeHook(["session-start"], "{}", "/nonexistent", env);
      expect(start.exitCode).toBe(0);
      expect(JSON.parse(start.stdout ?? "{}").systemMessage).toContain("Invalid Redis URL from REDIS_URL");
    } finally {
      process.stderr.write = original;
    }
    const events = writes.map((line) => JSON.parse(line) as { event: string; message: string });
    expect(events.map((e) => e.event)).toEqual(["redis_url_invalid", "redis_url_invalid", "redis_url_invalid"]);
    expect(writes.join("")).not.toContain("hunter2");
  });

  it.each([
    ["redis://user:%ZZ@host", "malformed percent-escape"],
    ["redis://host:notaport?password=a@TAIL", "port"],
  ])("fails open with no credential tail for %s", async (REDIS_URL, reason) => {
    const writes: string[] = [];
    const original = process.stderr.write.bind(process.stderr);
    process.stderr.write = ((chunk: string | Uint8Array) => { writes.push(String(chunk)); return true; }) as typeof process.stderr.write;
    let result: Awaited<ReturnType<typeof runClaudeHook>>;
    try {
      result = await runClaudeHook(["session-start"], "{}", "/nonexistent", { REDIS_URL, HOME: "/nonexistent" });
    } finally {
      process.stderr.write = original;
    }
    expect(result.exitCode).toBe(0);
    expect(result.stdout).not.toContain("TAIL");
    expect(JSON.parse(result.stdout ?? "{}").systemMessage).toContain(reason);
    expect(writes.map((line) => (JSON.parse(line) as { event: string }).event)).toEqual(["redis_url_invalid"]);
    expect(writes.join("")).not.toContain("TAIL");
  });

  it.each(["redis://SYNTHUSER:SECRETPREFIX?TAIL@host:3", "redis://SYNTHUSER:SECRETPREFIX#TAIL@host:3", "redis://:SECRETPREFIX", "redis://SYNTHUSER:SECRETPREFIX", "redis://SYNTHUSER:SECRETPREFIX?TAIL"])(
    "fails open without echoing a password split by a raw ? or # for %s",
    async (REDIS_URL) => {
      const writes: string[] = [];
      const original = process.stderr.write.bind(process.stderr);
      process.stderr.write = ((chunk: string | Uint8Array) => { writes.push(String(chunk)); return true; }) as typeof process.stderr.write;
      let result: Awaited<ReturnType<typeof runClaudeHook>>;
      try {
        result = await runClaudeHook(["session-start"], "{}", "/nonexistent", { REDIS_URL, HOME: "/nonexistent" });
      } finally {
        process.stderr.write = original;
      }
      expect(result.exitCode).toBe(0);
      expect(JSON.parse(result.stdout ?? "{}").systemMessage).toContain('"redis://***"');
      expect(writes.map((line) => (JSON.parse(line) as { event: string }).event)).toEqual(["redis_url_invalid"]);
      for (const synthetic of ["SYNTHUSER", "SECRETPREFIX", "TAIL"]) {
        expect(result.stdout).not.toContain(synthetic);
        expect(writes.join("")).not.toContain(synthetic);
      }
    },
  );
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

describe("other entry points refuse a malformed URL at startup", () => {
  const ROOT = process.cwd();
  beforeAll(async () => { await ensureTestBuild(ROOT); }, 180_000);

  const run = (bin: string, args: readonly string[], extraEnv: NodeJS.ProcessEnv) => {
    const scratch = mkdtempSync(join(tmpdir(), "gptq-redis-url-"));
    try {
      const env: NodeJS.ProcessEnv = { ...process.env, GPTQ_AGY_RUNTIME_DIR: scratch, XDG_RUNTIME_DIR: scratch, ...extraEnv };
      delete env.GPTQUEUE_DAEMON_URL;
      delete env.GPTQ_AGENT_NAME;
      const result = spawnSync(process.execPath, [join(ROOT, "bin", bin), ...args], { cwd: ROOT, env, encoding: "utf8", input: "", timeout: 20_000 });
      return { status: result.status, stdout: result.stdout ?? "", stderr: result.stderr ?? "" };
    } finally {
      rmSync(scratch, { recursive: true, force: true });
    }
  };

  it("gptqueue-http exits 1 before listening", () => {
    const result = run("gptqueue-http", ["--port", "0"], { REDIS_URL: "redis://:hunter2@" });
    expect(result.status).toBe(1);
    expect(result.stderr).toContain("REFUSING TO START: Invalid Redis URL from REDIS_URL");
    expect(result.stderr).not.toContain("hunter2");
  });

  it("gptqueue-agy-mcp exits 1 with redis_url_invalid", () => {
    const result = run("gptqueue-agy-mcp", [], { REDIS_URL: "redis://host:notaport", GPTQUEUE_WORKER: "1" });
    expect(result.status).toBe(1);
    const events = result.stderr.trim().split("\n").map((line) => JSON.parse(line) as { event: string; message?: string });
    expect(events.at(-1)).toMatchObject({ event: "redis_url_invalid", message: expect.stringContaining("REDIS_URL") });
  });

  it("gptqueue-doctor reports it as an option error (exit 2; remap exit 1)", () => {
    const agent = run("gptqueue-doctor", ["agent", "--redis-url", "redis://u:hunter2@", "--agent", "x"], {});
    expect(agent.status).toBe(2);
    expect(agent.stderr).toContain("Invalid Redis URL from --redis-url");
    expect(agent.stderr).not.toContain("hunter2");
    const remap = run("gptqueue-doctor", ["remap-runtime-mailbox", "--redis-url", "redis:/x", "--client", "codex", "--runtime-id", "r", "--from", "a", "--to", "b"], {});
    expect(remap.status).toBe(1);
    expect(remap.stderr).toContain("Invalid Redis URL from --redis-url");
  });
});
