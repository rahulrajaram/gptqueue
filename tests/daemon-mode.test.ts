/**
 * Daemon mode (slice 1): the stdio entry point as a thin MCP proxy.
 *
 * Architecture under test: with GPTQUEUE_DAEMON_URL set, `gptqueue-server`
 * holds NO Redis connection. It forwards every tool call over loopback HTTP to
 * a daemon (src/transports/http.ts), which owns Redis. The daemon tracks each
 * client session and expires disconnected ones (D2); an unreachable daemon is
 * a clear startup failure with no Redis fallback (D3); only loopback (S1).
 *
 * Every test here runs the real built binaries. Redis is the vitest run's
 * private instance. Daemon ports are probed for a free port and then passed
 * explicitly with --port, so parallel runs use distinct ports (the
 * probe-to-bind window is a narrow race, not a guarantee). Every child is
 * killed in a finally; nothing is left listening.
 */
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { spawn, type ChildProcess } from "node:child_process";
import { randomUUID } from "node:crypto";
import { getEventListeners } from "node:events";
import { chmodSync, mkdtempSync, readdirSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { execSync } from "node:child_process";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StdioClientTransport } from "@modelcontextprotocol/sdk/client/stdio.js";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";
import { privateRedisEnv, REDIS_ENDPOINT_ENV, testRedisUrl } from "./helpers/test-redis.js";
import { daemonModeFromEnv, resolveDaemonUrl, DAEMON_URL_ENV } from "../src/mcp-server/daemon-mode.js";
import { startupRegistrationName, PROXY_REQUEST_TIMEOUT_MS, isUnboundedWait, createRawResponseTap, chainSignals, catalogDifferences, canonicalJson, withBoundedRetry, alreadyRegisteredIdentity } from "../src/mcp-server/daemon-proxy.js";
import { Redis } from "ioredis";
import { toJsonSchemaCompat } from "@modelcontextprotocol/sdk/server/zod-json-schema-compat.js";
import { GPTQUEUE_INSTRUCTIONS, TOOL_CATALOG } from "../src/transports/setup-tools.js";
// Shared, lock-serialized build helper: one verified dist build per unchanged
// source revision across all test files in a run (harness patch).
// @ts-expect-error untyped local ESM tooling module
import { ensureTestBuild } from "../scripts/lib/ensure-test-build.mjs";

const ROOT = new URL("..", import.meta.url).pathname;
const TEST_REDIS_URL = testRedisUrl();
const GRACE_MS = 1_500;
/** Held longer than any artificial cap the unbounded tests must catch. */
const CAP_MS_FOR_CANCEL = 1_500;
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

/** Raw MCP over HTTP headers/body, for the POST-only client cases. */
const JSON_HEADERS = { "content-type": "application/json", accept: "application/json, text/event-stream" };
const INIT_BODY = JSON.stringify({
  jsonrpc: "2.0",
  id: 1,
  method: "initialize",
  params: { protocolVersion: "2025-03-26", capabilities: {}, clientInfo: { name: "post-only", version: "1.0.0" } },
});

let buildPromise: Promise<void> | null = null;
function ensureBuilt(): Promise<void> {
  if (!buildPromise) {
    buildPromise = (async () => {
      await ensureTestBuild(ROOT);
    })();
  }
  return buildPromise;
}

/** A loopback port that is currently free (OS-assigned, then released for the daemon to take). */
function freePort(): number {
  return Number(execSync("node -e \"const s=require('net').createServer();s.listen(0,'127.0.0.1',()=>{console.log(s.address().port);s.close()})\"", { encoding: "utf8" }).trim());
}

interface Daemon { child: ChildProcess; port: number; url: URL; log: () => string }
const daemons: ChildProcess[] = [];
const thinPids = new Set<number>();

async function startDaemon(env: Record<string, string> = {}, options: { port?: number } = {}): Promise<Daemon> {
  await ensureBuilt();
  const port = options.port ?? freePort();
  const child = spawn(process.execPath, ["bin/gptqueue-http", "--port", String(port)], {
    cwd: ROOT,
    env: privateRedisEnv({
      ...process.env,
      // A long idle timeout so ONLY the disconnect rule can expire a session.
      GPTQUEUE_HTTP_IDLE_TIMEOUT_MS: "600000",
      GPTQUEUE_HTTP_DISCONNECT_GRACE_MS: String(GRACE_MS),
      ...env,
    }, TEST_REDIS_URL),
    stdio: ["ignore", "pipe", "pipe"],
  });
  daemons.push(child);
  let log = "";
  child.stdout?.on("data", (d: Buffer) => (log += d.toString()));
  child.stderr?.on("data", (d: Buffer) => (log += d.toString()));
  const deadline = Date.now() + 15_000;
  while (!log.includes(`listening on 127.0.0.1:${port}`)) {
    if (child.exitCode !== null || Date.now() > deadline) {
      child.kill("SIGKILL");
      throw new Error(`daemon did not start (exit=${child.exitCode})\n${log}`);
    }
    await sleep(50);
  }
  return { child, port, url: new URL(`http://127.0.0.1:${port}/mcp`), log: () => log };
}

/**
 * The environment of a thin stdio client: daemon mode selected, and NO Redis
 * endpoint variable present under any supported name, so this process cannot
 * reach Redis even by accident.
 */
function thinEnv(daemonUrl: URL, extra: Record<string, string> = {}): Record<string, string> {
  const env: Record<string, string | undefined> = { ...process.env, [DAEMON_URL_ENV]: daemonUrl.toString(), ...extra };
  for (const name of REDIS_ENDPOINT_ENV) delete env[name];
  // The vitest config strips these for workers; keep them stripped for children too.
  if (extra.GPTQUEUE_WORKER === undefined) delete env.GPTQUEUE_WORKER;
  delete env.CLAUDE_CODE_ENTRYPOINT;
  return env as Record<string, string>;
}

interface Thin { client: Client; pid: number; stderr: () => string }
async function thinClient(daemonUrl: URL, extra: Record<string, string> = {}, args: string[] = []): Promise<Thin> {
  await ensureBuilt();
  const transport = new StdioClientTransport({
    command: process.execPath,
    args: ["dist/mcp-server/index.js", ...args],
    cwd: ROOT,
    env: thinEnv(daemonUrl, extra),
    stderr: "pipe",
  });
  let stderr = "";
  transport.stderr?.on("data", (d: Buffer) => (stderr += d.toString()));
  const client = new Client({ name: "daemon-mode-test", version: "0" });
  await client.connect(transport);
  const pid = transport.pid as number;
  thinPids.add(pid);
  return { client, pid, stderr: () => stderr };
}

/** Run the stdio entry point to completion with the given env and report its exit code and output. */
async function runToExit(env: Record<string, string>, args: string[] = []): Promise<{ code: number | null; stdout: string; stderr: string }> {
  await ensureBuilt();
  const child = spawn(process.execPath, ["dist/mcp-server/index.js", ...args], { cwd: ROOT, env, stdio: ["ignore", "pipe", "pipe"] });
  let stdout = "", stderr = "";
  child.stdout?.on("data", (d: Buffer) => (stdout += d.toString()));
  child.stderr?.on("data", (d: Buffer) => (stderr += d.toString()));
  const code = await new Promise<number | null>((resolve) => {
    child.on("exit", (c) => resolve(c));
    setTimeout(() => { child.kill("SIGKILL"); resolve(child.exitCode); }, 10_000).unref?.();
  });
  return { code, stdout, stderr };
}

const events = (s: string): { event: string; [k: string]: unknown }[] =>
  s.split("\n").filter(Boolean).map((l) => { try { return JSON.parse(l); } catch { return { event: "?" }; } });
// CallToolResult is a union of content shapes; gptqueue tools always return a single text part.
const text = (r: unknown) => JSON.parse(((r as { content: { text?: string }[] }).content[0]?.text) ?? "null") as Record<string, any>;
const agent = async (c: Client, name: string) =>
  ((await text(await c.callTool({ name: "list_agents", arguments: { name_prefix: name } }))) as Record<string, any>[]).find((a) => a.name === name) ?? null;
const isOnline = (rec: Record<string, any> | null) => rec?.online === true;
const sessions = async (d: Daemon) => ((await (await fetch(`http://127.0.0.1:${d.port}/health`)).json()) as { sessions: number }).sessions;

/** Poll until `check` holds, within `timeoutMs`. Returns the elapsed ms, or -1. */
async function until(check: () => Promise<boolean>, timeoutMs: number): Promise<number> {
  const start = Date.now();
  while (Date.now() - start < timeoutMs) {
    if (await check()) return Date.now() - start;
    await sleep(100);
  }
  return -1;
}

afterAll(async () => {
  for (const pid of thinPids) { try { process.kill(pid, "SIGKILL"); } catch {} }
  for (const d of daemons) { if (d.exitCode === null) d.kill("SIGKILL"); }
  await sleep(200);
});

describe("daemon mode: switch and loopback-only URL validation (pure)", () => {
  it("unset or blank GPTQUEUE_DAEMON_URL means direct mode (the default, unchanged)", () => {
    expect(daemonModeFromEnv({})).toEqual({ kind: "direct" });
    expect(daemonModeFromEnv({ [DAEMON_URL_ENV]: "" })).toEqual({ kind: "direct" });
    expect(daemonModeFromEnv({ [DAEMON_URL_ENV]: "   " })).toEqual({ kind: "direct" });
  });

  it("a loopback http(s) URL selects daemon mode", () => {
    for (const raw of ["http://127.0.0.1:3001/mcp", "http://localhost:3001/mcp", "http://[::1]:3001/mcp", "https://127.0.0.1:3001/mcp"]) {
      const mode = daemonModeFromEnv({ [DAEMON_URL_ENV]: raw });
      expect(mode.kind).toBe("daemon");
      if (mode.kind === "daemon") expect(mode.url.toString()).toBe(new URL(raw).toString());
    }
  });

  it("refuses a non-loopback host, a non-http scheme, and garbage -- loudly, never a fallback", () => {
    expect(() => resolveDaemonUrl("http://10.0.0.5:3001/mcp")).toThrow(/loopback-only/);
    expect(() => resolveDaemonUrl("http://192.168.1.2:3001/mcp")).toThrow(/loopback-only/);
    expect(() => resolveDaemonUrl("ftp://127.0.0.1/mcp")).toThrow(/only http: and https:/);
    expect(() => resolveDaemonUrl("not a url")).toThrow(/Invalid GPTQUEUE_DAEMON_URL/);
  });
});

describe("daemon mode: startup registration name follows direct mode's rule (pure)", () => {
  it("argv[2] wins over the environment", () => {
    expect(startupRegistrationName(["node", "index.js", "from-argv"], { GPTQ_AGENT_NAME: "from-env" })).toBe("from-argv");
  });
  it("GPTQ_AGENT_NAME is used when no argv name is given", () => {
    expect(startupRegistrationName(["node", "index.js"], { GPTQ_AGENT_NAME: "from-env" })).toBe("from-env");
  });
  it("a headless worker session is never auto-registered from its inherited environment", () => {
    expect(startupRegistrationName(["node", "index.js"], { GPTQ_AGENT_NAME: "w", GPTQUEUE_WORKER: "1" })).toBeNull();
  });
  it("no name anywhere means unregistered", () => {
    expect(startupRegistrationName(["node", "index.js"], {})).toBeNull();
  });
});

describe("daemon mode: tool catalog equivalence", () => {
  // A cold TypeScript build belongs to setup, outside the catalog assertion deadline.
  beforeAll(ensureBuilt, 120_000);
  it("the proxy advertises exactly the daemon's catalog, which is the shared TOOL_CATALOG", async () => {
    const d = await startDaemon();
    const direct = new Client({ name: "direct", version: "0" });
    await direct.connect(new StreamableHTTPClientTransport(d.url));
    const daemonTools = (await direct.listTools()).tools.map((t) => t.name).sort();
    await direct.close();

    const thin = await thinClient(d.url);
    const proxyTools = (await thin.client.listTools()).tools.map((t) => t.name).sort();
    expect(proxyTools).toEqual(daemonTools);
    expect(proxyTools).toEqual(TOOL_CATALOG.map((t) => t.name).sort());
    expect(proxyTools).toHaveLength(19);
    await thin.client.close();
  });

  it("every proxied tool carries the daemon's own description and schema (not a copy)", async () => {
    const d = await startDaemon();
    const direct = new Client({ name: "direct", version: "0" });
    await direct.connect(new StreamableHTTPClientTransport(d.url));
    const viaDaemon = new Map((await direct.listTools()).tools.map((t) => [t.name, t]));
    await direct.close();
    const thin = await thinClient(d.url);
    for (const t of (await thin.client.listTools()).tools) {
      const reference = viaDaemon.get(t.name)!;
      expect(t.description, t.name).toBe(reference.description);
      expect(JSON.stringify(t.inputSchema), t.name).toBe(JSON.stringify(reference.inputSchema));
      expect(t.annotations, t.name).toEqual(reference.annotations);
    }
    await thin.client.close();
  });
});

describe("daemon mode: full tool flow with NO Redis endpoint in the thin process", () => {
  it("registers, sends, claims and acknowledges purely through the daemon", async () => {
    const d = await startDaemon();
    const thin = await thinClient(d.url, { GPTQ_AGENT_NAME: "" });
    const reg = text(await thin.client.callTool({ name: "register_agent", arguments: { name: "dm-flow-a", role: "both", description: "x" } }));
    expect(reg.status).toBe("registered");
    const sent = text(await thin.client.callTool({ name: "send_message", arguments: { to: "dm-flow-a", content: "via daemon", type: "task" } }));
    expect(sent.status).toBe("sent");
    const claim = text(await thin.client.callTool({ name: "claim_tasks", arguments: { max_batch: 1 } }));
    expect(claim.claimed).toBe(true);
    expect(JSON.parse(claim.claim.tasks[0]).payload.content).toBe("via daemon");
    const ack = text(await thin.client.callTool({ name: "acknowledge_tasks", arguments: { claim_id: claim.claim.claim_id } }));
    expect(ack.status).toBe("ok");
    expect(thin.stderr()).not.toMatch(/redis/i);
    await thin.client.close();
  });

  it("automatic registration from GPTQ_AGENT_NAME happens at startup, through the daemon", async () => {
    const d = await startDaemon();
    const thin = await thinClient(d.url, { GPTQ_AGENT_NAME: "dm-auto-a" });
    expect(events(thin.stderr()).map((e) => e.event)).toContain("startup_registered");
    expect(events(thin.stderr()).find((e) => e.event === "startup_registered")?.name).toBe("dm-auto-a");
    expect(isOnline(await agent(thin.client, "dm-auto-a"))).toBe(true);
    await thin.client.close();
  });

  it("a name given as argv[2] overrides GPTQ_AGENT_NAME, as in direct mode", async () => {
    const d = await startDaemon();
    const thin = await thinClient(d.url, { GPTQ_AGENT_NAME: "dm-env-ignored" }, ["dm-argv-wins"]);
    expect(events(thin.stderr()).find((e) => e.event === "startup_registered")?.name).toBe("dm-argv-wins");
    expect(await agent(thin.client, "dm-env-ignored")).toBeNull();
    await thin.client.close();
  });

  it("a held name fails startup loudly (exit 1), it never starts silently unregistered", async () => {
    const d = await startDaemon();
    const holder = await thinClient(d.url, { GPTQ_AGENT_NAME: "dm-held" });
    const second = await runToExit(thinEnv(d.url, { GPTQ_AGENT_NAME: "dm-held" }));
    expect(second.code).toBe(1);
    expect(second.stderr).toContain("startup_registration_failed");
    expect(second.stderr).toContain("AGENT_NAME_HELD");
    expect(second.stdout).not.toMatch(/"status":"registered"/);
    await holder.client.close();
  });
});

describe("daemon mode: D3 -- an explicitly selected daemon that is unreachable", () => {
  it("fails startup with a clear, named error and exit 1; never touches Redis", async () => {
    const port = freePort(); // nothing listens here
    const r = await runToExit(thinEnv(new URL(`http://127.0.0.1:${port}/mcp`), { GPTQ_AGENT_NAME: "dm-d3" }));
    expect(r.code).toBe(1);
    const ev = events(r.stderr);
    expect(ev.map((e) => e.event)).toEqual(expect.arrayContaining(["daemon_mode_starting", "daemon_unreachable"]));
    const msg = String(ev.find((e) => e.event === "daemon_unreachable")?.message);
    expect(msg).toContain(`http://127.0.0.1:${port}`);
    expect(msg).toContain("GPTQUEUE_DAEMON_URL");
    expect(msg).toContain("does not fall back to a direct Redis connection");
    expect(r.stdout).toBe("");
  });

  it("the Claude stdio wrapper honours the switch too: unreachable daemon fails, never dials Redis", async () => {
    await ensureBuilt();
    const projectDir = mkdtempSync(join(tmpdir(), "gq-claude-d3-"));
    try {
      // Nothing listens on port 1. REDIS_URL points at a different closed port, so
      // any Redis dial (a fallback to direct mode) would surface that port.
      const redisPort = freePort();
      const env = {
        ...thinEnv(new URL("http://127.0.0.1:1/mcp"), { GPTQ_AGENT_NAME: "dm-claude-d3", CLAUDE_PROJECT_DIR: projectDir }),
        // Set AFTER thinEnv strips Redis endpoints, so the wrapper's default never
        // points at a live server.
        REDIS_URL: `redis://127.0.0.1:${redisPort}/0`,
      };
      const child = spawn(process.execPath, ["bin/gptqueue-claude-mcp"], { cwd: ROOT, env, stdio: ["ignore", "pipe", "pipe"] });
      let stdout = "", stderr = "";
      child.stdout?.on("data", (d: Buffer) => (stdout += d.toString()));
      child.stderr?.on("data", (d: Buffer) => (stderr += d.toString()));
      const code = await new Promise<number | null>((resolve) => {
        child.on("exit", (c) => resolve(c));
        setTimeout(() => { child.kill("SIGKILL"); resolve(child.exitCode); }, 10_000).unref?.();
      });
      expect(code).toBe(1);
      const ev = events(stderr);
      expect(ev.map((e) => e.event)).toEqual(expect.arrayContaining(["daemon_mode_starting", "adapter_tools_omitted", "daemon_unreachable"]));
      const msg = String(ev.find((e) => e.event === "daemon_unreachable")?.message);
      expect(msg).toContain("http://127.0.0.1:1");
      expect(msg).toContain("does not fall back to a direct Redis connection");
      expect(stderr).not.toContain(`:${redisPort}`);
      expect(ev.map((e) => e.event)).not.toContain("startup_registered");
      expect(stdout).toBe("");
    } finally {
      rmSync(projectDir, { recursive: true, force: true });
    }
  });

  it("an invalid or non-loopback switch is a loud exit 1, never direct mode", async () => {
    for (const bad of ["http://10.0.0.5:3001/mcp", "ftp://127.0.0.1/mcp", "not a url"]) {
      const r = await runToExit(thinEnv(new URL("http://127.0.0.1:1/mcp"), { [DAEMON_URL_ENV]: bad }));
      expect(r.code, bad).toBe(1);
      expect(r.stderr, bad).toContain("daemon_mode_invalid");
    }
  });
});

describe("daemon mode: D2 -- session liveness owned by the daemon", () => {
  it("a quiet live client is never expired; an abruptly killed one goes offline and frees its name within the grace period", async () => {
    const d = await startDaemon();
    const victim = await thinClient(d.url, { GPTQ_AGENT_NAME: "dm-victim" });
    const quiet = await thinClient(d.url, { GPTQ_AGENT_NAME: "dm-quiet" });
    expect(isOnline(await agent(quiet.client, "dm-victim"))).toBe(true);
    expect(isOnline(await agent(quiet.client, "dm-quiet"))).toBe(true);
    await sleep(2_000); // several sweep intervals: the quiet client must be untouched
    expect(isOnline(await agent(quiet.client, "dm-quiet"))).toBe(true);

    process.kill(victim.pid, "SIGKILL"); // no DELETE is sent
    const elapsed = await until(async () => !(isOnline(await agent(quiet.client, "dm-victim"))), GRACE_MS * 6);
    expect(elapsed, "victim went offline").toBeGreaterThanOrEqual(0);
    expect(elapsed, "offline within a bounded time after the grace period").toBeLessThan(GRACE_MS * 4);

    // The name is free: a brand-new client takes it.
    const taker = await thinClient(d.url, { GPTQ_AGENT_NAME: "dm-victim" });
    expect(events(taker.stderr()).map((e) => e.event)).toContain("startup_registered");
    // The quiet session survived the whole time.
    expect(isOnline(await agent(quiet.client, "dm-quiet"))).toBe(true);
    expect(d.log()).toContain("closing disconnected session");
    await taker.client.close();
    await quiet.client.close();
  }, 30_000);

  it("a pending receive on a killed client is released; the daemon keeps its other session", async () => {
    const d = await startDaemon();
    const victim = await thinClient(d.url, { GPTQ_AGENT_NAME: "dm-poll-victim" });
    const other = await thinClient(d.url, { GPTQ_AGENT_NAME: "dm-poll-other" });
    // A long poll that will not return on its own (empty inbox).
    void victim.client.callTool({ name: "receive_message", arguments: { timeout: 30 } }).catch(() => {});
    await sleep(500);
    expect(await sessions(d)).toBe(2);

    process.kill(victim.pid, "SIGKILL");
    const elapsed = await until(async () => !(isOnline(await agent(other.client, "dm-poll-victim"))), GRACE_MS * 6);
    expect(elapsed).toBeGreaterThanOrEqual(0);
    expect(elapsed, "not held for the 30 s poll").toBeLessThan(GRACE_MS * 4);
    expect(isOnline(await agent(other.client, "dm-poll-other"))).toBe(true);
    await until(async () => (await sessions(d)) === 1, GRACE_MS * 4);
    expect(await sessions(d)).toBe(1);
    await other.client.close();
  }, 30_000);

  it("keeps a timeout: 0 receive pending until a delayed message arrives", async () => {
    const CAP_MS = 3_000;
    const d = await startDaemon();
    const thin = await thinClient(d.url, { GPTQ_AGENT_NAME: "dm-unbounded" });
    let settled: "pending" | "arrived" | "error" = "pending";
    const pending = thin.client
      .callTool({ name: "receive_message", arguments: { timeout: 0 } })
      .then((r) => { settled = text(r)?.payload?.content === "late" ? "arrived" : "error"; return r; })
      .catch(() => { settled = "error"; return null; });
    await sleep(CAP_MS);
    expect(settled, "no artificial deadline may end an unbounded wait").toBe("pending");
    const sender = await thinClient(d.url, { GPTQ_AGENT_NAME: "dm-unbounded-sender" });
    await sender.client.callTool({ name: "send_message", arguments: { to: "dm-unbounded", content: "late", type: "task" } });
    await pending;
    expect(settled).toBe("arrived");
    await sender.client.close();
    await thin.client.close();
  }, 20_000);

  it("a live client cancelling a pending timeout:0 receive is released promptly (the AbortSignal reaches the daemon)", async () => {
    const d = await startDaemon();
    const thin = await thinClient(d.url, { GPTQ_AGENT_NAME: "dm-cancel" });
    const controller = new AbortController();
    let settled: "pending" | "returned" | "cancelled" = "pending";
    const pending = thin.client
      .callTool({ name: "receive_message", arguments: { timeout: 0 } }, undefined, { signal: controller.signal })
      .then(() => { settled = "returned"; }, () => { settled = "cancelled"; });

    // Check the receive state before cancellation, independently of timer precision.
    await sleep(CAP_MS_FOR_CANCEL);
    expect(settled, "still pending after the short cap (no artificial deadline)").toBe("pending");

    // Prompt release is measured FROM THE ABORT, which is the behaviour under
    // test: the signal must reach the daemon and end the blocked wait quickly.
    const abortedAt = Date.now();
    controller.abort();
    await pending;
    expect(settled).toBe("cancelled");
    const releasedIn = Date.now() - abortedAt;
    expect(releasedIn, "the abort releases the pending receive promptly").toBeLessThan(CAP_MS_FOR_CANCEL);
    expect(PROXY_REQUEST_TIMEOUT_MS).toBeGreaterThan(60_000);
    expect(isUnboundedWait("receive_message", { timeout: 0 })).toBe(true);
    expect(isUnboundedWait("receive_message", { timeout: 5 })).toBe(false);
    await thin.client.close();
  }, 20_000);

  it("the daemon dying mid-call surfaces a clear DAEMON_UNAVAILABLE tool error, and no Redis fallback", async () => {
    const d = await startDaemon();
    const thin = await thinClient(d.url, { GPTQ_AGENT_NAME: "dm-loss" });
    const pending = thin.client.callTool({ name: "receive_message", arguments: { timeout: 0 } }).then((r) => ({ ok: true as const, r }), (e) => ({ ok: false as const, e }));
    await sleep(500);
    d.child.kill("SIGKILL");
    const out = await pending;
    expect(out.ok, "ends as a tool error, not a success").toBe(true);
    if (!out.ok) return;
    const body = text(out.r);
    expect(out.r.isError).toBe(true);
    expect(body.status).toBe("error");
    expect(body.error.code).toBe("DAEMON_UNAVAILABLE");
    expect(body.error.retryable).toBe(true);
    expect(body.error.message).toMatch(/daemon/i);
    expect(body.error.message).toMatch(/does not fall back/);
    // A later call fails the same clear way (never a bare "fetch failed", never a Redis error).
    const later = await thin.client.callTool({ name: "list_agents", arguments: {} });
    const laterBody = text(later);
    expect(later.isError).toBe(true);
    expect(laterBody.error.code).toBe("DAEMON_UNAVAILABLE");
    expect(thin.stderr()).not.toMatch(/ECONNREFUSED 127\.0\.0\.1:6379|ioredis|Redis is already connecting/);
  }, 20_000);

  it("a graceful close releases the daemon session and its Redis connections at once (no lingering session)", async () => {
    const d = await startDaemon();
    const thin = await thinClient(d.url, { GPTQ_AGENT_NAME: "dm-graceful" });
    expect(await sessions(d)).toBe(1);
    await thin.client.close();
    const elapsed = await until(async () => (await sessions(d)) === 0, 2_000);
    expect(elapsed, "session released immediately on graceful close").toBeGreaterThanOrEqual(0);
    expect(elapsed).toBeLessThan(GRACE_MS); // by DELETE, not by the disconnect sweep
    expect(d.log()).not.toContain("closing disconnected session");
    // And the name is free immediately, as in direct mode.
    const next = await thinClient(d.url, { GPTQ_AGENT_NAME: "dm-graceful" });
    expect(events(next.stderr()).map((e) => e.event)).toContain("startup_registered");
    await next.client.close();
  }, 20_000);

  it("sessions are isolated: two clients are two identities and two daemon sessions", async () => {
    const d = await startDaemon();
    const a = await thinClient(d.url, { GPTQ_AGENT_NAME: "dm-iso-a" });
    const b = await thinClient(d.url, { GPTQ_AGENT_NAME: "dm-iso-b" });
    expect(await sessions(d)).toBe(2);
    await b.client.callTool({ name: "send_message", arguments: { to: "dm-iso-a", content: "for a", type: "task" } });
    const aClaim = text(await a.client.callTool({ name: "claim_tasks", arguments: { max_batch: 5 } }));
    const bClaim = text(await b.client.callTool({ name: "claim_tasks", arguments: { max_batch: 5 } }));
    expect(aClaim.claimed).toBe(true);
    expect(JSON.parse(aClaim.claim.tasks[0]).payload.content).toBe("for a");
    expect(bClaim.claimed).toBe(false); // b never sees a's mail
    await a.client.close();
    await b.client.close();
  });
});

describe("daemon mode: concurrent calls and cancellation on one session", () => {
  it("two pending receives plus the SAME client's other calls each get their own result", async () => {
    // Raw unbounded receives use string ids; the SDK's own calls use numeric ids.
    // If the namespaces collided, a receive could receive a list_agents result
    // (or another receive's message) and mail would be lost.
    const d = await startDaemon();
    const a = await thinClient(d.url, { GPTQ_AGENT_NAME: "dm-conc-a" });
    const r1 = a.client.callTool({ name: "receive_message", arguments: { timeout: 0 } });
    const r2 = a.client.callTool({ name: "receive_message", arguments: { timeout: 0 } });
    const l1 = a.client.callTool({ name: "list_agents", arguments: { name_prefix: "dm-conc-a" } });
    const q1 = a.client.callTool({ name: "get_queue_status", arguments: {} });
    await sleep(700);
    const sender = await thinClient(d.url, { GPTQ_AGENT_NAME: "dm-conc-sender" });
    await sender.client.callTool({ name: "send_message", arguments: { to: "dm-conc-a", content: "C1", type: "task" } });
    await sender.client.callTool({ name: "send_message", arguments: { to: "dm-conc-a", content: "C2", type: "task" } });

    const [m1, m2, list, qs] = await Promise.all([r1, r2, l1, q1]);
    const contents = [text(m1).payload.content, text(m2).payload.content].sort();
    expect(contents, "each receive gets exactly one distinct message").toEqual(["C1", "C2"]);
    expect(Array.isArray(text(list)), "list_agents returns a list, not a message").toBe(true);
    expect(text(list).some((x: { name: string }) => x.name === "dm-conc-a")).toBe(true);
    expect(Array.isArray(text(qs)), "get_queue_status returns statuses, not a message").toBe(true);
    await sender.client.close();
    await a.client.close();
  }, 25_000);

  it("a cancelled receive does not consume the next message (no lost mail)", async () => {
    const d = await startDaemon();
    const b = await thinClient(d.url, { GPTQ_AGENT_NAME: "dm-cancel-b" });
    const sender = await thinClient(d.url, { GPTQ_AGENT_NAME: "dm-cancel-sender" });

    const controller = new AbortController();
    const cancelled = b.client
      .callTool({ name: "receive_message", arguments: { timeout: 0 } }, undefined, { signal: controller.signal })
      .then(() => "returned", () => "cancelled");
    await sleep(600);
    controller.abort();
    expect(await cancelled).toBe("cancelled");
    await sleep(800); // let notifications/cancelled release the daemon-side receive

    // The message sent AFTER the cancel must reach a live receive, not the abandoned one.
    await sender.client.callTool({ name: "send_message", arguments: { to: "dm-cancel-b", content: "AFTER-CANCEL", type: "task" } });
    const next = await b.client.callTool({ name: "receive_message", arguments: { timeout: 5 } });
    expect(text(next).payload.content).toBe("AFTER-CANCEL");
    await sender.client.close();
    await b.client.close();
  }, 25_000);
});

describe("daemon mode: holder vs borrower cleanup", () => {
  it("a client that BORROWS a holder's session and disconnects leaves the holder online and the name held", async () => {
    // The borrow path is real: passing `session_id` makes the daemon-side client
    // resume a session it did not create (reconnectSession), which must NOT be
    // treated as owned. Everything here is asserted observed behaviour -- no
    // early return, no weak branch.
    const d = await startDaemon();

    // HOLDER: register explicitly so its session_id is known (register_agent returns it).
    const holder = await thinClient(d.url, { GPTQ_AGENT_NAME: "" });
    const reg = text(await holder.client.callTool({ name: "register_agent", arguments: { name: "dm-holder", role: "both", description: "x" } }));
    const sessionId = reg.session_id;
    expect(sessionId, "register_agent returns the session id").toBeTruthy();
    expect(isOnline(await agent(holder.client, "dm-holder"))).toBe(true);

    // BORROWER: unregistered to begin with.
    const borrower = await thinClient(d.url, { GPTQ_AGENT_NAME: "" });
    const before = await borrower.client.callTool({ name: "claim_tasks", arguments: { max_batch: 5 } });
    expect(text(before).error?.code, "a fresh daemon session is not registered").toBe("AGENT_NOT_REGISTERED");

    // Resume the holder's session by id: this is reconnectSession (borrowed).
    const borrowed = await borrower.client.callTool({ name: "claim_tasks", arguments: { max_batch: 5, session_id: sessionId } });
    expect(text(borrowed).error?.code, "borrowing does not refuse").toBeUndefined();

    // Proof the borrow actually took effect: a later call WITHOUT session_id now
    // acts as the holder instead of being unregistered.
    const afterBorrow = await borrower.client.callTool({ name: "claim_tasks", arguments: { max_batch: 5 } });
    expect(text(afterBorrow).error?.code, "the borrowed identity is in effect").toBeUndefined();

    // Teardown of a borrowed registration must release NOTHING.
    await borrower.client.close();
    await sleep(GRACE_MS * 2);
    expect(isOnline(await agent(holder.client, "dm-holder")), "holder stays online after the borrower leaves").toBe(true);

    // And the name is still held: a third client cannot take it.
    const third = await thinClient(d.url, { GPTQ_AGENT_NAME: "" });
    const attempt = await third.client.callTool({ name: "register_agent", arguments: { name: "dm-holder", role: "both", description: "x" } });
    expect(attempt.isError, "the borrower did not release the holder's name").toBe(true);
    expect(text(attempt).error?.code).toBe("AGENT_NAME_HELD");
    await third.client.close();
    await holder.client.close();
  }, 30_000);
});

describe("daemon mode: A1 -- never-streamed (POST-only) clients keep the idle timeout", () => {
  it("a raw POST initialize plus later calls survive a gap longer than the disconnect grace", async () => {
    // A plain HTTP client that only POSTs never opens a standing GET stream, so
    // it must never be treated as "disconnected". The bug this pins: completing
    // a request on such a session started the short disconnect grace, so a
    // gap longer than the grace reaped a healthy client. Note the initialize
    // POST does not register a request on the session; a SUBSEQUENT call does,
    // so the gap must follow that call.
    const d = await startDaemon();
    const init = await fetch(d.url, { method: "POST", headers: JSON_HEADERS, body: INIT_BODY });
    expect(init.status).toBe(200);
    const sid = init.headers.get("mcp-session-id");
    expect(sid).toBeTruthy();

    const call = (id: number) =>
      fetch(d.url, {
        method: "POST",
        headers: { ...JSON_HEADERS, "mcp-session-id": sid! },
        body: JSON.stringify({ jsonrpc: "2.0", id, method: "tools/call", params: { name: "list_agents", arguments: {} } }),
      });

    // First call completes; in the buggy version this starts the grace clock.
    const first = await call(7);
    expect(first.status).toBe(200);
    await first.text();

    // Idle for well over the grace with no stream open.
    await sleep(GRACE_MS * 3);
    expect(await sessions(d), "a POST-only session is not reaped by the disconnect grace").toBe(1);

    // And it still serves requests.
    const second = await call(8);
    expect(second.status, "the POST-only session still accepts calls").toBe(200);
    const body = await second.text();
    expect(body).toContain("result");
  }, 20_000);

  it("a session that HAD a stream and lost it is still reaped (the grace still works)", async () => {
    const d = await startDaemon();
    const init = await fetch(d.url, { method: "POST", headers: JSON_HEADERS, body: INIT_BODY });
    const sid = init.headers.get("mcp-session-id")!;
    const stream = new AbortController();
    const sse = await fetch(d.url, { method: "GET", headers: { accept: "text/event-stream", "mcp-session-id": sid }, signal: stream.signal });
    expect(sse.status).toBe(200);
    await sleep(300);
    stream.abort(); // simulate the client vanishing
    const elapsed = await until(async () => (await sessions(d)) === 0, GRACE_MS * 6);
    expect(elapsed, "a lost stream is reaped within the bounded grace").toBeGreaterThanOrEqual(0);
    expect(d.log()).toContain("closing disconnected session");
  }, 20_000);
});

describe("daemon mode: raw replies are consumed before the SDK dispatcher", () => {
  it("consume() takes raw string-id replies and leaves numeric (SDK) ids alone", () => {
    // If a raw reply reached the SDK, Number("gptqueue-raw:1") is NaN, no handler
    // matches, and the SDK reports an unknown-message-ID error -- which the proxy
    // wires to transport loss. So consuming it here is load-bearing.
    const tap = createRawResponseTap();
    expect(tap.consume({ jsonrpc: "2.0", id: "gptqueue-raw:1", result: { ok: true } })).toBe(true);
    expect(tap.consume({ jsonrpc: "2.0", id: 7, result: { ok: true } }), "SDK numeric id is not consumed").toBe(false);
    expect(tap.consume({ jsonrpc: "2.0", method: "notifications/progress" }), "notifications pass through").toBe(false);
    expect(tap.consume({ jsonrpc: "2.0", id: "gptqueue-raw:999", result: {} }), "an unknown raw id is still consumed, not leaked").toBe(true);
  });

  it("a successful raw reply does not fail a peer's pending raw call", async () => {
    const d = await startDaemon();
    const a = await thinClient(d.url, { GPTQ_AGENT_NAME: "dm-raw-consume" });
    const sender = await thinClient(d.url, { GPTQ_AGENT_NAME: "dm-raw-sender" });
    const redis = new Redis(testRedisUrl(), { maxRetriesPerRequest: 3 });
    try {
      // Two concurrent UNBOUNDED receives on ONE session. Which one pops a given
      // message is not specified (both block on the same inbox), so nothing is
      // awaited in a fixed order: P1 resolves the race, P2 lets both finish.
      const first = a.client.callTool({ name: "receive_message", arguments: { timeout: 0 } });
      const peer = a.client.callTool({ name: "receive_message", arguments: { timeout: 0 } });

      // Deterministic readiness instead of a sleep: a blocking receive holds a
      // dedicated BLPOP connection in the daemon, so Redis's own CLIENT LIST shows
      // exactly how many receives are pending. Wait (bounded) until BOTH are.
      const blockingPops = async (): Promise<number> =>
        String(await redis.client("LIST")).split("\n").filter((line) => line.includes("cmd=blpop")).length;
      expect(await until(async () => (await blockingPops()) === 2, 10_000), "both receives are blocking on the daemon").toBeGreaterThanOrEqual(0);

      await sender.client.callTool({ name: "send_message", arguments: { to: "dm-raw-consume", content: "P1", type: "task" } });
      // Exactly one receive resolves P1; a rejected receive would reject the race,
      // so a side-effect failure surfaces here instead of being swallowed.
      const settled = await Promise.race([first, peer]);
      expect(text(settled).payload.content).toBe("P1");

      await sender.client.callTool({ name: "send_message", arguments: { to: "dm-raw-consume", content: "P2", type: "task" } });
      const both = await Promise.all([first, peer]);
      expect(
        both.map((result) => text(result).payload.content).sort(),
        "each message delivered exactly once; neither receive failed",
      ).toEqual(["P1", "P2"]);
    } finally {
      await redis.quit().catch(() => {});
      await sender.client.close().catch(() => {});
      await a.client.close().catch(() => {});
    }
  }, 25_000);
});

describe("daemon mode: shared names and Claude parity", () => {
  it("GPTQ_AGENT_SHARED=1 lets two sessions hold one name; exclusive still refuses", async () => {
    const d = await startDaemon();
    // Shared: both succeed with the SAME name (direct mode's rule, via the daemon).
    const a = await thinClient(d.url, { GPTQ_AGENT_NAME: "dm-shared", GPTQ_AGENT_SHARED: "1" });
    const b = await thinClient(d.url, { GPTQ_AGENT_NAME: "dm-shared", GPTQ_AGENT_SHARED: "1" });
    for (const c of [a, b]) {
      const ev = events(c.stderr());
      expect(ev.map((e) => e.event)).toContain("startup_registered");
      expect(ev.find((e) => e.event === "startup_registered")?.name, "the shared name was registered").toBe("dm-shared");
    }
    await a.client.close();
    await b.client.close();

    // Exclusive (no shared): the second session is refused, loudly.
    const holder = await thinClient(d.url, { GPTQ_AGENT_NAME: "dm-exclusive" });
    const second = await runToExit(thinEnv(d.url, { GPTQ_AGENT_NAME: "dm-exclusive" }));
    expect(second.code).toBe(1);
    const fail = events(second.stderr).find((e) => e.event === "startup_registration_failed");
    expect(fail, "exclusive second registration fails").toBeTruthy();
    expect(fail?.code, "the typed code survives the daemon hop").toBe("AGENT_NAME_HELD");
    await holder.client.close();
  }, 30_000);

  it("a Claude session record is maintained on register and removed on close, with no Redis in the thin client", async () => {
    const d = await startDaemon();
    const runtimeDir = mkdtempSync(join(tmpdir(), "gq-dm-record-"));
    chmodSync(runtimeDir, 0o700);
    // The publisher writes into <XDG_RUNTIME_DIR>/gptqueue-claude (0700).
    const recordDir = join(runtimeDir, "gptqueue-claude");
    const records = () => {
      try { return readdirSync(recordDir).filter((f) => f.startsWith("session-") && f.endsWith(".json")); }
      catch { return []; }
    };
    try {
      const thin = await thinClient(d.url, {
        GPTQ_AGENT_NAME: "dm-record",
        GPTQ_CLAUDE_SESSION_RECORD: "1",
        GPTQ_CLAUDE_PID: String(process.pid), // a live pid is all the publisher needs
        XDG_RUNTIME_DIR: runtimeDir,
      });
      const appeared = await until(async () => records().length === 1, 5_000);
      expect(appeared, "the record is published on register").toBeGreaterThanOrEqual(0);
      const recordFile = records()[0];
      expect(recordFile, "exactly one record file").toBeTruthy();
      const record = JSON.parse(readFileSync(join(recordDir, recordFile!), "utf8"));
      expect(record.agent, "the record carries the registered identity").toBe("dm-record");
      expect(record.gptqueue_session_id).toBeTruthy();

      await thin.client.close();
      const removed = await until(async () => records().length === 0, 5_000);
      expect(removed, "the record is removed on close").toBeGreaterThanOrEqual(0);
    } finally {
      rmSync(runtimeDir, { recursive: true, force: true });
    }
  }, 30_000);
});

describe("daemon mode: identity is relayed, not guessed", () => {
  it("covers empty-claim rebind, a non-claim call, an errored call and unregister on a real Claude record", async () => {
    // Every step below is a case the payload-guessing version could NOT see:
    // an empty claim carries no claim object, a non-claim call carries no
    // identity, and unregister returns no name. Only the daemon's own
    // onIdentityChange relay can produce these transitions. The assertion
    // surface is the REAL local Claude session record.
    const d = await startDaemon();
    const runtimeDir = mkdtempSync(join(tmpdir(), "gq-dm-relay-"));
    chmodSync(runtimeDir, 0o700);
    const recordDir = join(runtimeDir, "gptqueue-claude");
    const records = () => {
      try { return readdirSync(recordDir).filter((f) => f.startsWith("session-") && f.endsWith(".json")); }
      catch { return []; }
    };
    const recordAgent = (): string | null => {
      const files = records();
      if (files.length !== 1) return null;
      try { return JSON.parse(readFileSync(join(recordDir, files[0]!), "utf8")).agent ?? null; } catch { return null; }
    };

    const holder = await thinClient(d.url, { GPTQ_AGENT_NAME: "" });
    const sessionId = text(await holder.client.callTool({ name: "register_agent", arguments: { name: "dm-relay-a", role: "both", description: "x" } })).session_id;
    expect(sessionId).toBeTruthy();

    // A second, unregistered session that maintains a Claude record.
    const borrower = await thinClient(d.url, {
      GPTQ_AGENT_NAME: "",
      GPTQ_CLAUDE_SESSION_RECORD: "1",
      GPTQ_CLAUDE_PID: String(process.pid),
      XDG_RUNTIME_DIR: runtimeDir,
    });
    try {
      expect(records(), "unregistered: no identity published yet").toHaveLength(0);

      // (1) EMPTY claim rebind: claimed:false, so there is no claim payload to read.
      const emptyClaim = text(await borrower.client.callTool({ name: "claim_tasks", arguments: { max_batch: 5, session_id: sessionId } }));
      expect(emptyClaim.claimed, "the claim is empty (no payload to guess from)").toBe(false);
      expect(await until(async () => recordAgent() === "dm-relay-a", 5_000), "rebind published the holder's identity").toBeGreaterThanOrEqual(0);

      // (2) NON-CLAIM call after the rebind must not disturb identity.
      await borrower.client.callTool({ name: "list_agents", arguments: { name_prefix: "dm-relay-a" } });
      expect(recordAgent(), "a non-claim call keeps the identity").toBe("dm-relay-a");

      // (3) ERRORED call after the rebind must NOT clear identity.
      const bad = await borrower.client.callTool({ name: "acknowledge_tasks", arguments: { claim_id: "00000000-0000-4000-8000-000000000000" } });
      expect(bad.isError, "the call really failed").toBe(true);
      await sleep(300);
      expect(recordAgent(), "an unrelated error does not clear the identity").toBe("dm-relay-a");

      // (4) successful UNREGISTER ends the identity (no name in the result to read).
      const unregistered = await borrower.client.callTool({ name: "unregister_agent", arguments: {} });
      expect(unregistered.isError, "unregister succeeded").toBeFalsy();
      expect(await until(async () => records().length === 0, 5_000), "unregister cleared the published identity").toBeGreaterThanOrEqual(0);
    } finally {
      try { await borrower.client.close(); } catch { /* already gone */ }
      try { await holder.client.close(); } catch { /* already gone */ }
      rmSync(runtimeDir, { recursive: true, force: true });
    }
  }, 40_000);
});

describe("daemon mode: overlapping standing streams (F1)", () => {
  it("a rejected overlapping GET does not expire a live session whose accepted stream is open", async () => {
    // The SDK allows ONE standing stream per session and answers an overlapping
    // GET with 409. That rejected response must not clear the accepted stream's
    // liveness, or the sweep releases a healthy registration.
    const d = await startDaemon();
    const init = await fetch(d.url, { method: "POST", headers: JSON_HEADERS, body: INIT_BODY });
    expect(init.status).toBe(200);
    const sid = init.headers.get("mcp-session-id")!;
    const call = (id: number) =>
      fetch(d.url, {
        method: "POST",
        headers: { ...JSON_HEADERS, "mcp-session-id": sid },
        body: JSON.stringify({ jsonrpc: "2.0", id, method: "tools/call", params: { name: "list_agents", arguments: {} } }),
      });

    // Accepted standing stream.
    const accepted = new AbortController();
    const sse = await fetch(d.url, { method: "GET", headers: { accept: "text/event-stream", "mcp-session-id": sid }, signal: accepted.signal });
    expect(sse.status, "the first standing stream is accepted").toBe(200);
    await sleep(200);

    // Overlapping GET: rejected with 409, and it must not disturb the session.
    const overlapping = await fetch(d.url, { method: "GET", headers: { accept: "text/event-stream", "mcp-session-id": sid } });
    expect(overlapping.status, "the SDK rejects the overlap").toBe(409);
    await overlapping.text().catch(() => {});

    // Idle far past the disconnect grace while the accepted stream stays open.
    await sleep(GRACE_MS * 3);
    expect(await sessions(d), "a live session is not expired by the rejected overlap").toBe(1);
    const stillWorks = await call(11);
    expect(stillWorks.status, "and it still serves calls").toBe(200);
    await stillWorks.text();

    // Losing the ACCEPTED stream still expires it: the grace path is intact.
    accepted.abort();
    expect(await until(async () => (await sessions(d)) === 0, GRACE_MS * 6)).toBeGreaterThanOrEqual(0);
    expect(d.log()).toContain("closing disconnected session");
  }, 30_000);
});

describe("daemon mode: cancellation plumbing (F3)", () => {
  it("does not retain a listener on the process-lifetime shutdown signal", () => {
    // A probe measured one retained listener per forwarded call before this fix.
    const shutdown = new AbortController();
    const callers: AbortController[] = [];
    for (let i = 0; i < 100; i += 1) {
      const caller = new AbortController();
      callers.push(caller);
      chainSignals(caller.signal, shutdown.signal);
    }
    expect(getEventListeners(shutdown.signal, "abort").length, "no listener per call on the long-lived signal").toBe(0);

    // Composition still behaves: either input aborts the composed signal, and a
    // reason propagates.
    const caller = new AbortController();
    const composed = chainSignals(caller.signal, shutdown.signal);
    expect(composed.aborted).toBe(false);
    caller.abort(new Error("caller"));
    expect(composed.aborted).toBe(true);
    expect((composed.reason as Error).message).toBe("caller");

    const composed2 = chainSignals(new AbortController().signal, new AbortController().signal);
    expect(composed2.aborted).toBe(false);
    // An already-aborted input composes as already aborted.
    expect(chainSignals(AbortSignal.abort("x"), new AbortController().signal).aborted).toBe(true);
  });
});

describe("daemon mode: catalog compatibility includes wire schemas (F4)", () => {
  it("accepts an identical catalog and rejects a same-named tool with a different input schema", () => {
    // Name-only comparison accepted a daemon whose tool took a different input,
    // after which the proxy advertised the local schema while the daemon
    // validated the remote one.
    const remote = TOOL_CATALOG.map((entry) => ({ name: entry.name, inputSchema: toJsonSchemaCompat(entry.schema) }));
    expect(catalogDifferences(remote), "the real catalog is compatible").toEqual([]);

    // Same names, one tool's schema mutated (a property removed).
    const mismatched = remote.map((tool) => {
      if (tool.name !== "send_message") return tool;
      const schema = JSON.parse(JSON.stringify(tool.inputSchema)) as { properties: Record<string, unknown> };
      delete schema.properties.content;
      return { name: tool.name, inputSchema: schema };
    });
    expect(catalogDifferences(mismatched)).toContain("schema mismatch: send_message");

    // A changed required list is caught too.
    const requiredChanged = remote.map((tool) => {
      if (tool.name !== "receive_message") return tool;
      const schema = JSON.parse(JSON.stringify(tool.inputSchema)) as { required?: string[] };
      schema.required = ["nonexistent"];
      return { name: tool.name, inputSchema: schema };
    });
    expect(catalogDifferences(requiredChanged)).toContain("schema mismatch: receive_message");

    // Missing / extra names still reported.
    expect(catalogDifferences(remote.slice(1))).toContain("missing on daemon: register_agent");
    expect(catalogDifferences([...remote, { name: "extra_tool", inputSchema: { type: "object" } }]))
      .toContain("extra on daemon: extra_tool");
  });

  it("canonicalJson ignores key order but not content", () => {
    expect(canonicalJson({ a: 1, b: { c: 2, d: 3 } })).toBe(canonicalJson({ b: { d: 3, c: 2 }, a: 1 }));
    expect(canonicalJson({ a: 1 })).not.toBe(canonicalJson({ a: 2 }));
  });
});

describe("daemon mode: daemon restart recovery (F2)", () => {
  it("tells the caller to restart the proxy when the daemon has forgotten the session, and never replays the call", async () => {
    const d = await startDaemon();
    const thin = await thinClient(d.url, { GPTQ_AGENT_NAME: "dm-restart" });
    expect(isOnline(await agent(thin.client, "dm-restart"))).toBe(true);

    // Restart the daemon on the SAME endpoint: the surviving proxy keeps its old
    // session id, which the new daemon has never seen.
    if (d.child.exitCode === null) d.child.kill("SIGKILL");
    await until(async () => d.child.exitCode !== null, 5_000);
    const restarted = await startDaemon({}, { port: d.port });

    const startedAt = Date.now();
    const first = await thin.client.callTool({ name: "list_agents", arguments: {} });
    const elapsed = Date.now() - startedAt;
    expect(first.isError, "reported as a tool error, not a crash").toBe(true);
    const body = text(first);
    expect(body.error.code, "distinguished from a transient outage").toBe("DAEMON_SESSION_EXPIRED");
    expect(body.error.message, "the caller is told what to do").toMatch(/restart gptqueue-server/i);
    expect(body.error.message, "and that it was not replayed").toMatch(/NOT retried/i);
    expect(elapsed, "fails fast rather than retrying").toBeLessThan(5_000);

    // Subsequent calls fail the same way without re-sending to the daemon: the
    // restarted daemon must still have no session of ours (no silent re-init,
    // and nothing replayed).
    const second = await thin.client.callTool({ name: "get_queue_status", arguments: {} });
    expect(text(second).error.code).toBe("DAEMON_SESSION_EXPIRED");
    expect(await sessions(restarted), "no session was silently re-created").toBe(0);

    await thin.client.close().catch(() => {});
  }, 40_000);
});

describe("daemon mode: shared instructions parity (initialize result)", () => {
  it("does not inherit a daemon process's Claude directory", async () => {
    const d = await startDaemon({ GPTQ_CLAUDE_SESSION_RECORD: "1" });
    const thin = await thinClient(d.url, { GPTQUEUE_WORKER: "1", GPTQ_CLAUDE_SESSION_RECORD: "1", GPTQ_AGENT_NAME: "" });
    try {
      const name = "dm-worker-discovery";
      await thin.client.callTool({ name: "register_agent", arguments: { name, role: "both", description: "worker" } });
      expect(await agent(thin.client, name)).toMatchObject({ client: null, working_directory: null });
    } finally { await thin.client.close(); }
  });

  it("advertises the same GPTQUEUE_INSTRUCTIONS on the proxy, the daemon and direct stdio", async () => {
    // Instructions travel in the initialize result, not as a tool, so parity is
    // observable through getInstructions() on each surface.
    const d = await startDaemon();
    const direct = new Client({ name: "direct", version: "0" });
    await direct.connect(new StreamableHTTPClientTransport(d.url));
    const daemonInstructions = direct.getInstructions();
    await direct.close();

    const thin = await thinClient(d.url, { GPTQ_AGENT_NAME: "" });
    const proxyInstructions = thin.client.getInstructions();
    await thin.client.close();

    // Direct mode over stdio, for the third surface.
    await ensureBuilt();
    const env = privateRedisEnv({ ...process.env, GPTQ_AGENT_NAME: "" }, TEST_REDIS_URL);
    delete env[DAEMON_URL_ENV];
    const transport = new StdioClientTransport({ command: process.execPath, args: ["dist/mcp-server/index.js"], cwd: ROOT, env, stderr: "pipe" });
    const stdio = new Client({ name: "stdio-direct", version: "0" });
    await stdio.connect(transport);
    thinPids.add(transport.pid as number);
    const stdioInstructions = stdio.getInstructions();
    await stdio.close();

    const named = new Client({ name: "named-direct", version: "0" });
    await named.connect(new StdioClientTransport({ command: process.execPath, args: ["dist/mcp-server/index.js", "named-direct"],
      cwd: ROOT, env: { ...env, GPTQUEUE_WORKER: "1", GPTQ_CLAUDE_SESSION_RECORD: "1" }, stderr: "pipe" }));
    try {
      expect(await agent(named, "named-direct")).toMatchObject({ client: "claude", working_directory: ROOT.replace(/\/$/u, "") });
      expect(named.getInstructions()).toContain(GPTQUEUE_INSTRUCTIONS);
      expect(named.getInstructions()).toContain("registers automatically");
    } finally { await named.close(); }

    expect(proxyInstructions, "the proxy advertises instructions at all").toBeTruthy();
    expect(proxyInstructions).toBe(GPTQUEUE_INSTRUCTIONS);
    expect(daemonInstructions, "the daemon shares the same text").toBe(GPTQUEUE_INSTRUCTIONS);
    expect(stdioInstructions, "direct mode shares the same text").toBe(GPTQUEUE_INSTRUCTIONS);
    expect(new Set([proxyInstructions, daemonInstructions, stdioInstructions]).size, "all three are identical").toBe(1);
  }, 30_000);
});

describe("daemon mode: bounded startup retry (transient failures, no duplicates)", () => {
  const noSleep = () => Promise.resolve();

  it("retries a transient failure and then succeeds", async () => {
    let calls = 0;
    const result = await withBoundedRetry(
      async () => {
        calls += 1;
        if (calls < 3) throw Object.assign(new Error("daemon unavailable"), { code: "DAEMON_UNAVAILABLE" });
        return "registered";
      },
      { attempts: 5, baseMs: 1, maxMs: 4, isRetryable: () => true, sleep: noSleep }
    );
    expect(result).toBe("registered");
    expect(calls, "retried until it succeeded").toBe(3);
  });

  it("gives up after the bound and throws the last failure", async () => {
    let calls = 0;
    await expect(withBoundedRetry(
      async () => { calls += 1; throw Object.assign(new Error("still down"), { code: "DAEMON_UNAVAILABLE" }); },
      { attempts: 3, baseMs: 1, maxMs: 2, isRetryable: () => true, sleep: noSleep }
    )).rejects.toThrow("still down");
    expect(calls, "bounded, so startup still fails clearly").toBe(3);
  });

  it("does NOT retry a non-retryable failure (a held name stays a fast failure)", async () => {
    let calls = 0;
    await expect(withBoundedRetry(
      async () => { calls += 1; throw Object.assign(new Error("AGENT_NAME_HELD"), { code: "AGENT_NAME_HELD" }); },
      { attempts: 5, baseMs: 1, maxMs: 2, isRetryable: (e) => (e as { code?: string }).code === "DAEMON_UNAVAILABLE", sleep: noSleep }
    )).rejects.toThrow("AGENT_NAME_HELD");
    expect(calls).toBe(1);
  });

  it("never registers twice when an attempt already succeeded server-side", async () => {
    // The duplicate guard: the attempt that would create a second registration is
    // never called, because the relayed identity already reports the name.
    let calls = 0;
    const result = await withBoundedRetry(
      async () => { calls += 1; throw new Error("reply lost"); },
      { attempts: 5, baseMs: 1, maxMs: 2, isRetryable: () => true, sleep: noSleep,
        alreadyDone: () => (calls >= 1 ? { name: "alice" } : null) }
    );
    expect(result).toEqual({ name: "alice" });
    expect(calls, "the second register call is skipped").toBe(1);
  });

  it("escalates the delay but never past the cap", async () => {
    const delays: number[] = [];
    await expect(withBoundedRetry(
      async () => { throw new Error("blip"); },
      { attempts: 5, baseMs: 100, maxMs: 250, isRetryable: () => true, sleep: noSleep,
        onRetry: (_e, _n, ms) => delays.push(ms) }
    )).rejects.toThrow("blip");
    expect(delays).toEqual([100, 200, 250, 250]);
  });
});

describe("daemon mode: duplicate guard covers fallback names", () => {
  it("treats a FALLBACK registration as done, so a lost reply is never registered twice", async () => {
    // registerClaudeAware may land on a fallback name when the requested one is
    // held. A name-keyed guard misses that and re-registers under the requested
    // name, which would leave two live names on one connection.
    const identity = { agentName: null as string | null, sessionId: null as string | null };
    let calls = 0;
    const result = await withBoundedRetry(
      async () => {
        calls += 1;
        // The daemon registered a FALLBACK name server-side, then the reply was
        // lost to a retryable transport error.
        identity.agentName = "stable-parent12";
        identity.sessionId = "session-2";
        throw Object.assign(new Error("daemon unavailable"), { code: "DAEMON_UNAVAILABLE" });
      },
      {
        attempts: 5,
        baseMs: 1,
        maxMs: 2,
        isRetryable: () => true,
        sleep: () => Promise.resolve(),
        alreadyDone: () => alreadyRegisteredIdentity(identity),
      }
    );
    expect(calls, "the fallback registration is not re-attempted").toBe(1);
    expect(result).toEqual({ name: "stable-parent12", session_id: "session-2", origin: "requested" });
  });

  it("returns null while the connection still holds no identity (guard is not always-on)", () => {
    expect(alreadyRegisteredIdentity({ agentName: null, sessionId: null })).toBeNull();
    expect(alreadyRegisteredIdentity({ agentName: "alice", sessionId: null }))
      .toEqual({ name: "alice", session_id: "", origin: "requested" });
  });
});

describe("daemon mode: default path is unchanged", () => {
  it("with GPTQUEUE_DAEMON_URL unset the stdio server is the direct-mode server (no daemon events, tools identical)", async () => {
    await ensureBuilt();
    const env = privateRedisEnv({ ...process.env, GPTQ_AGENT_NAME: "" }, TEST_REDIS_URL);
    delete env[DAEMON_URL_ENV];
    const transport = new StdioClientTransport({ command: process.execPath, args: ["dist/mcp-server/index.js"], cwd: ROOT, env, stderr: "pipe" });
    let stderr = "";
    transport.stderr?.on("data", (x: Buffer) => (stderr += x.toString()));
    const client = new Client({ name: "direct-default", version: "0" });
    await client.connect(transport);
    thinPids.add(transport.pid as number);
    const tools = (await client.listTools()).tools.map((t) => t.name).sort();
    expect(tools).toEqual(TOOL_CATALOG.map((t) => t.name).sort());
    expect(stderr).not.toContain('"mode":"daemon"');
    await client.close();
  });
});

describe("ID-5 runtime_identity: daemon-mode Claude and HTTP clients can prove continuity", () => {
  /** A raw HTTP MCP client (no thin client), as any streamable-http consumer connects. */
  const httpClient = async (d: Daemon): Promise<Client> => {
    const client = new Client({ name: "runtime-identity-test", version: "0" });
    await client.connect(new StreamableHTTPClientTransport(d.url));
    return client;
  };
  const register = async (c: Client, name: string, runtime_identity?: Record<string, unknown>) =>
    text(await c.callTool({ name: "register_agent", arguments: { name, role: "both", description: "x", ...(runtime_identity ? { runtime_identity } : {}) } }));
  /** A requester registered over HTTP that sends one task to `to`; returns its name and the task id. */
  const requestFrom = async (d: Daemon, to: string) => {
    const requester = await httpClient(d);
    const name = `rq-${Math.random().toString(36).slice(2, 10)}`;
    expect((await register(requester, name)).status).toBe("registered");
    const sent = text(await requester.callTool({ name: "send_message", arguments: { to, type: "task", content: "work" } }));
    expect(sent.status).toBe("sent");
    return { requester, name, taskId: sent.message_id as string };
  };
  const reply = async (c: Client, to: string, taskId: string) =>
    text(await c.callTool({ name: "send_message", arguments: { to, type: "result", content: "done", in_reply_to: taskId } }));

  describe("daemon-mode Claude (thin client)", () => {
    const runtimeDir = mkdtempSync(join(tmpdir(), "gq-claude-rt-"));
    chmodSync(runtimeDir, 0o700);
    afterAll(() => rmSync(runtimeDir, { recursive: true, force: true }));
    const claudeThin = (d: Daemon, name: string, claudeSessionId: string) =>
      thinClient(d.url, { GPTQ_AGENT_NAME: name, GPTQ_CLAUDE_SESSION_RECORD: "1", CLAUDE_SESSION_ID: claudeSessionId, GPTQ_CLAUDE_RUNTIME_DIR: runtimeDir });

    it("preserves Claude discovery even when continuity validation drops the session ID", async () => {
      const d = await startDaemon();
      const name = "dm-invalid-continuity";
      const thin = await claudeThin(d, name, "x".repeat(4097));
      try {
        expect(events(thin.stderr()).some(e => e.event === "runtime_identity_dropped")).toBe(true);
        expect(await agent(thin.client, name)).toMatchObject({ client: "claude", working_directory: process.cwd() });
      } finally { await thin.client.close(); }
    });

    /** Claude registers `name` through the daemon, receives a task, then its MCP server restarts. */
    const restartedClaude = async (beforeSessionId: string, afterSessionId: string) => {
      const d = await startDaemon();
      const name = `dm-claude-${Math.random().toString(36).slice(2, 10)}`;
      const before = await claudeThin(d, name, beforeSessionId);
      expect(await agent(before.client, name)).toMatchObject({ client: "claude", working_directory: process.cwd() });
      expect(events(before.stderr()).find((e) => e.event === "startup_registered")?.name).toBe(name);
      const { requester, name: requesterName, taskId } = await requestFrom(d, name);
      await before.client.close(); // graceful: the daemon frees the name at once
      expect(await until(async () => !isOnline(await agent(requester, name)), 5_000)).toBeGreaterThanOrEqual(0);
      const after = await claudeThin(d, name, afterSessionId);
      expect(events(after.stderr()).find((e) => e.event === "startup_registered")?.name).toBe(name);
      return { d, after, requester, requesterName, taskId };
    };

    it("a restarted daemon-mode Claude session answers its pre-restart task", async () => {
      const sessionId = randomUUID();
      const { d, after, requester, requesterName, taskId } = await restartedClaude(sessionId, sessionId);
      expect((await reply(after.client, requesterName, taskId)).status).toBe("sent");
      expect(d.log()).not.toContain("reply_registration_unverified");
      await after.client.close(); await requester.close();
    }, 30_000);

    it("a model-initiated register_agent forwarded by the proxy carries the Claude identity (overriding a model-supplied one)", async () => {
      const d = await startDaemon();
      const name = `dm-model-${Math.random().toString(36).slice(2, 10)}`;
      const sessionId = randomUUID();
      // No startup registration: the model registers explicitly, both times,
      // and each time passes a DIFFERENT runtime_identity the proxy must override.
      const daemonIgnored = () => events(d.log()).filter((e) => e.event === "runtime_identity_ignored");
      const modelRegister = async (runtime_id: string) => {
        const thin = await claudeThin(d, "", sessionId);
        const beforeCount = daemonIgnored().length;
        expect((await register(thin.client, name, { client: "model", runtime_id })).status).toBe("registered");
        expect(await until(async () => daemonIgnored().length > beforeCount, 3_000)).toBeGreaterThanOrEqual(0);
        expect(daemonIgnored().slice(beforeCount)).toEqual([
          expect.objectContaining({ reason: "channel_declared", client: "model" }),
        ]);
        expect(events(thin.stderr()).filter((e) => e.event === "runtime_identity_ignored")).toHaveLength(0);
        return thin;
      };
      const before = await modelRegister("first");
      const { requester, name: requesterName, taskId } = await requestFrom(d, name);
      await before.client.close();
      expect(await until(async () => !isOnline(await agent(requester, name)), 5_000)).toBeGreaterThanOrEqual(0);
      const after = await modelRegister("second");
      expect((await reply(after.client, requesterName, taskId)).status).toBe("sent");
      expect(d.log()).not.toContain("reply_registration_unverified");
      await after.client.close(); await requester.close();
    }, 30_000);

    it("a different Claude session under the same name is refused with RECIPIENT_REGISTRATION_CHANGED", async () => {
      const { after, requester, requesterName, taskId } = await restartedClaude(randomUUID(), randomUUID());
      expect((await reply(after.client, requesterName, taskId)).error?.code).toBe("RECIPIENT_REGISTRATION_CHANGED");
      await after.client.close(); await requester.close();
    }, 30_000);
  });

  describe("HTTP clients re-registering fresh after a restart", () => {
    /** Register `name` (optionally with an identity), take a task, close, and register again from a new HTTP session. */
    const restartedHttp = async (before?: Record<string, unknown>, after?: Record<string, unknown>) => {
      const d = await startDaemon();
      const name = `http-rt-${Math.random().toString(36).slice(2, 10)}`;
      const first = await httpClient(d);
      expect((await register(first, name, before)).status).toBe("registered");
      const { requester, name: requesterName, taskId } = await requestFrom(d, name);
      expect(text(await first.callTool({ name: "close_session", arguments: {} })).error).toBeUndefined();
      await first.close();
      const second = await httpClient(d);
      expect((await register(second, name, after)).status).toBe("registered");
      return { d, second, requester, requesterName, taskId };
    };
    const identity = { client: "my-http-client", runtime_id: "run-7f3a", working_directory: "/srv/agent" };

    it("the same runtime_identity: accepted", async () => {
      const { d, second, requester, requesterName, taskId } = await restartedHttp(identity, identity);
      expect((await reply(second, requesterName, taskId)).status).toBe("sent");
      expect(d.log()).not.toContain("reply_registration_unverified");
      expect(await until(async () => d.log().includes("reply_continuity_supplied"), 3_000)).toBeGreaterThanOrEqual(0);
      await second.close(); await requester.close();
    }, 20_000);

    it("a different runtime_identity: refused, the request stays open", async () => {
      const { second, requester, requesterName, taskId } = await restartedHttp(identity, { ...identity, runtime_id: "run-other" });
      expect((await reply(second, requesterName, taskId)).error?.code).toBe("RECIPIENT_REGISTRATION_CHANGED");
      // Nothing was written: the requester's inbox is still empty.
      expect(text(await requester.callTool({ name: "claim_tasks", arguments: { max_batch: 5 } })).claimed).toBe(false);
      await second.close(); await requester.close();
    }, 20_000);

    it("no runtime_identity (an old client): accepted and logged reply_registration_unverified", async () => {
      const { d, second, requester, requesterName, taskId } = await restartedHttp();
      expect((await reply(second, requesterName, taskId)).status).toBe("sent");
      expect(await until(async () => d.log().includes("reply_registration_unverified"), 3_000)).toBeGreaterThanOrEqual(0);
      await second.close(); await requester.close();
    }, 20_000);

    it("junk runtime_identity is a validation error and registers nothing", async () => {
      const d = await startDaemon();
      const c = await httpClient(d);
      for (const junk of [{ client: "Bad Client", runtime_id: "r" }, { client: "ok", runtime_id: "has space" }, { client: "ok", runtime_id: "r", extra: 1 }]) {
        const result = await c.callTool({ name: "register_agent", arguments: { name: "http-junk", role: "both", description: "x", runtime_identity: junk } });
        expect(result.isError, JSON.stringify(junk)).toBe(true);
      }
      expect(await agent(c, "http-junk")).toBeNull();
      await c.close();
    }, 20_000);
  });
});
