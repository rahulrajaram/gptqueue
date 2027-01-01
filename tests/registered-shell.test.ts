import { testRedisUrl } from "./helpers/test-redis.js";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import type { Transport } from "@modelcontextprotocol/sdk/shared/transport.js";
import { InMemoryTransport } from "@modelcontextprotocol/sdk/inMemory.js";
import { Redis } from "ioredis";
import { createServer } from "node:net";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { afterEach, describe, expect, it, vi } from "vitest";
import { SESSION_KEYS } from "../src/core/keys.js";
import { startRegisteredShell, shellAgentName, parseRegisteredShellArgs } from "../src/registered-shell/server.js";
import { parseRegisteredShellOptions } from "../src/registered-shell/args.js";

const URL15 = testRedisUrl();
const active: Array<any> = [];
const json = (result: any) => JSON.parse(result.content[0].text);
afterEach(async () => { await Promise.all(active.splice(0).map(async ({ shell, client, peer, redis }) => { await shell.close(); await client.close(); await peer.close(); await redis.hdel(SESSION_KEYS.registry, shell.agentName); await redis.del(SESSION_KEYS.queue(shell.agentName), SESSION_KEYS.agent(shell.agentName), SESSION_KEYS.mailboxMeta(shell.agentName), SESSION_KEYS.heartbeat(shell.agentName), SESSION_KEYS.agentSessions(shell.agentName)); await redis.quit(); })); });

const connected = async (callerSignal?: AbortSignal) => {
  const [serverTransport, clientTransport] = InMemoryTransport.createLinkedPair();
  const shell = await startRegisteredShell({ client: "codex", redisUrl: URL15, cwd: "/tmp/foreign-project" }, callerSignal, () => serverTransport);
  const redis = new Redis(URL15); expect(await redis.hexists(SESSION_KEYS.registry, shell.agentName)).toBe(1); const client = new Client({ name: "registered-shell-test", version: "1" });
  await client.connect(clientTransport); active.push({ shell, client, peer: clientTransport, redis }); return { shell, client, redis, serverTransport };
};

describe("registered shell boundaries", () => {
  it("requires explicit client and redis URL", () => {
    expect(parseRegisteredShellArgs(["--client", "codex", "--redis-url", "redis://127.0.0.1:6379/15"]).client).toBe("codex");
    expect(() => parseRegisteredShellArgs(["--client", "codex"])).toThrow(/redis-url/u);
    expect(() => parseRegisteredShellArgs(["--client", "nope", "--redis-url", "redis://127.0.0.1:6379/15"])).toThrow(/codex, pi or agy/u);
    expect(() => parseRegisteredShellArgs(["--client", "codex", "--redis-url", "https://user:secret@example.test/15"])).toThrow(/Invalid Redis URL/u);
  });

  it.each([
    { args: ["--client", "codex", "--client", "pi", "--redis-url", "redis://x"], error: "Duplicate registered-shell option" },
    { args: ["--client", "codex", "--redis-url", "redis://x", "--client", "codex"], error: "Duplicate registered-shell option" },
    { args: ["--client", "codex", "--redis-url", "redis://x", "--client"], error: "Expected --client and --redis-url option/value pairs" },
    { args: ["--client", "codex", "--redis-url", "redis://x", "--redis-url", "redis://x"], error: "Duplicate registered-shell option" },
    { args: ["--client", "codex"], error: "--redis-url is required and must be explicit" },
    { args: ["--client", "codex", "--redis-url"], error: "Expected --client and --redis-url option/value pairs" },
    { args: ["--client", "codex", "--redis-url", "redis://x", "--unknown", "value"], error: "Expected --client and --redis-url option/value pairs" },
    { args: ["--client=codex", "--redis-url", "redis://x"], error: "Expected --client and --redis-url option/value pairs" },
    { args: ["--client", "codex", "--redis-url=redis://x"], error: "Expected --client and --redis-url option/value pairs" },
  ])("native argument validation preserves rejection: $args", ({ args, error }) => {
    expect(() => parseRegisteredShellOptions(args)).toThrow(error);
    expect(() => parseRegisteredShellArgs(args)).toThrow(error);
  });

  it.each(["codex", "pi"] as const)("native argument validation preserves %s results and cwd", client => {
    for (const redisUrl of ["redis://x", "rediss://user:synthetic@host:6380/0", "/run/redis.sock?db=15"]) {
      const args = ["--redis-url", redisUrl, "--client", client];
      const parsed = parseRegisteredShellArgs(args);
      expect(parsed).toEqual({ client, redisUrl, cwd: process.cwd() });
      expect(Object.isFrozen(parsed)).toBe(true);
      expect(parseRegisteredShellOptions(args)).toEqual({ client, redisUrl });
    }
  });

  it("GPTQ_AGENT_NAME pins the registered-shell identity (stable role alias)", () => {
    try {
      vi.stubEnv("GPTQ_AGENT_NAME", "pedantic-feedback");
      const first = shellAgentName("codex", "/tmp/foreign-project");
      const second = shellAgentName("codex", "/tmp/foreign-project");
      expect(first).toBe("pedantic-feedback");
      expect(second).toBe("pedantic-feedback"); // fixed role name: same across incarnations
    } finally { vi.unstubAllEnvs(); }
  });

  it("without GPTQ_AGENT_NAME the identity is byte-identical to the derivation", () => {
    const env: NodeJS.ProcessEnv = {}; // truly unset, not empty-string
    const first = shellAgentName("codex", "/tmp/foreign-project", env);
    const second = shellAgentName("codex", "/tmp/foreign-project", env);
    expect(first).toMatch(/^gptqueue-shell-codex-foreign-project-[0-9a-f-]{36}$/u);
    expect(second).not.toBe(first);
    // Empty-string env values are also treated as unset: no override, no throw.
    expect(shellAgentName("codex", "/tmp/foreign-project", { GPTQ_AGENT_NAME: "" })).toMatch(/^gptqueue-shell-codex-foreign-project-/u);
  });

  it("an invalid GPTQ_AGENT_NAME fails loudly instead of falling back", () => {
    for (const bad of ["Foreign Name", "UPPER", "-leading", "a".repeat(129), "gptqueue-system", "with_underscore", "gptqueue-shell-codex-fake-uuid"])
      expect(() => shellAgentName("codex", "/tmp", { GPTQ_AGENT_NAME: bad }), `name=${bad}`).toThrow(/GPTQ_AGENT_NAME|reserved/u);
  });

  it("registers before initialize and exposes only bound tools", async () => {
    const { shell, client, redis } = await connected();
    expect(await redis.hexists(SESSION_KEYS.registry, shell.agentName)).toBe(1);
    expect((await client.listTools()).tools.map((tool) => tool.name)).toEqual(["send_message", "receive_message", "list_agents", "get_queue_status", "claim_tasks", "acknowledge_tasks", "renew_claim", "claim_details", "release_claim", "bind_runtime", "get_runtime_status", "acknowledge_messages", "dlq_requeue", "find_agents", "get_agent_details", "get_delivery_status", "set_agent_profile", "dlq_status", "list_my_claims"]);
    expect(JSON.stringify(await client.listTools())).not.toContain("session_id");
  });

  it("projects public task fields on bound claim and recovery reads", async () => {
    const { client, shell, redis } = await connected();
    const message = { id: "fixture-task", from: "fixture-sender", to: shell.agentName,
      type: "task", timestamp: "2030-01-01T00:00:00.000Z",
      payload: { content: "keep the task text", metadata: { session_id: "user-authored label" }, in_reply_to: "fixture-parent" } };
    const marker = "private-envelope-fixture";
    const raw = JSON.stringify({ ...message, internal: { marker }, payload: { ...message.payload, internal: marker } });
    await redis.rpush(SESSION_KEYS.queue(shell.agentName), raw);
    const claim = await client.callTool({ name: "claim_tasks", arguments: {} });
    const details = await client.callTool({ name: "claim_details", arguments: { claim_id: json(claim).claim_id } });
    for (const result of [claim, details]) {
      for (const body of [json(result), result.structuredContent as ReturnType<typeof json>]) {
        expect(body.claim).not.toHaveProperty("session_id");
        expect(JSON.stringify(body)).not.toContain(marker);
        expect(JSON.parse(body.claim.tasks[0])).toEqual(message);
      }
    }
  });

  it("creates distinct identities for concurrent shells", async () => {
    const first = await connected(); const second = await connected();
    expect(first.shell.agentName).not.toBe(second.shell.agentName);
  });

  // Stable role alias (pedantic feedback loop): two concurrent shells under
  // one fixed shared name both register; mail to the name is claimable.
  it("two shells share one fixed GPTQ_AGENT_NAME with GPTQ_AGENT_SHARED=1", { timeout: 20_000 }, async () => {
    vi.stubEnv("GPTQ_AGENT_NAME", "alias-canary-shared");
    vi.stubEnv("GPTQ_AGENT_SHARED", "1");
    try {
      const first = await connected(); const second = await connected();
      expect(first.shell.agentName).toBe("alias-canary-shared");
      expect(second.shell.agentName).toBe("alias-canary-shared");
      // Both sessions are live members of the shared name, and the fixed
      // role name is NOT marked provisional (per-startup identities only).
      expect(await first.redis.scard(SESSION_KEYS.agentSessions("alias-canary-shared"))).toBe(2);
      expect(await first.redis.sismember(SESSION_KEYS.provisional, "alias-canary-shared")).toBe(0);
      // Mail addressed to the fixed name is deliverable and claimable by one of them.
      const sent = json(await first.client.callTool({ name: "send_message", arguments: { to: "alias-canary-shared", content: "role-alias" } }));
      expect(sent.message_id).toBeTruthy();
      const claimed = json(await second.client.callTool({ name: "claim_tasks", arguments: { max_batch: 1 } }));
      expect(claimed.claimed).toBe(true);
      // f-3190: the claim id is also at the top level, so a caller whose
      // context overflows on a large payload can still read it.
      expect(claimed.claim_id).toBeTruthy();
      expect(claimed.claim_id).toBe(claimed.claim.claim_id);
    } finally {
      vi.unstubAllEnvs();
    }
  });

  it("reports an unbound Codex shell in discovery and refuses new tasks", async () => {
    const { shell, client } = await connected();
    const page = json(await client.callTool({ name: "list_agents", arguments: { name_prefix: shell.agentName } }));
    expect(page[0]).toMatchObject({ name: shell.agentName, online: true, routing: "unbound" });
    const sent = json(await client.callTool({ name: "send_message", arguments: { to: shell.agentName, content: "task" } }));
    expect(sent.error).toMatchObject({ code: "RECIPIENT_UNAVAILABLE" });
  });

  it("preserves mailbox after close and closes transport lease", async () => {
    const { shell, client, redis, serverTransport } = await connected();
    const sent = json(await client.callTool({ name: "send_message", arguments: { to: shell.agentName, type: "status", content: "kept" } }));
    expect(sent.message_id).toBeTruthy(); await serverTransport.close(); await shell.close();
    expect(await redis.scard(SESSION_KEYS.agentSessions(shell.agentName))).toBe(0);
    const probe = new (await import("../src/mcp-server/redis-client.js")).RedisClient(null, URL15);
    expect(await probe.getQueueDepth(shell.agentName)).toBe(1); await probe.shutdown();
  });

  it("aborts a pending receive without losing a later message", async () => {
    const { shell, client, redis } = await connected();
    const before = new Set((await redis.client("LIST") as string).split("\n").filter(Boolean).map((line: string) => line.match(/(?:^| )id=(\d+)/u)?.[1]).filter((id): id is string => Boolean(id)));
    const abort = new AbortController();
    const pending = client.callTool({ name: "receive_message", arguments: { timeout: 30 } }, undefined, { signal: abort.signal }).catch((error) => error);
    let blocking = new Set<string>();
    await vi.waitFor(async () => {
      const clients = (await redis.client("LIST") as string).split("\n").filter(Boolean);
      blocking = new Set(clients
        .filter((line) => line.includes(" db=15 ") && line.includes(" cmd=blpop "))
        .map((line) => line.match(/(?:^| )id=(\d+)/u)?.[1])
        .filter((id): id is string => typeof id === "string" && !before.has(id)));
      expect(blocking.size).toBeGreaterThan(0);
    }, { timeout: 2_000, interval: 10 });
    abort.abort();
    expect(await pending).toBeInstanceOf(Error);
    await vi.waitFor(async () => {
      const clients = (await redis.client("LIST") as string).split("\n").filter(Boolean);
      const activeIds = new Set(clients.map((line: string) => line.match(/(?:^| )id=(\d+)/u)?.[1]).filter((id): id is string => Boolean(id)));
      expect([...blocking].some((id) => activeIds.has(id))).toBe(false);
    }, { timeout: 2_000, interval: 10 });
    const sent = json(await client.callTool({ name: "send_message", arguments: { to: shell.agentName, content: "after-abort" } }));
    const received = json(await client.callTool({ name: "receive_message", arguments: { timeout: 1 } }));
    expect(received.id).toBe(sent.message_id);
  });

  it("closes a pending receive on caller abort and preserves a later peer message", async () => {
    const caller = new AbortController();
    const { shell, redis, client } = await connected(caller.signal);
    const peer = await connected();
    const pending = client.callTool({ name: "receive_message", arguments: { timeout: 30 } }).catch((error) => error);
    await delay(50);
    caller.abort();
    await shell.closed;
    expect(await pending).toBeInstanceOf(Error);
    expect(await redis.scard(SESSION_KEYS.agentSessions(shell.agentName))).toBe(0);
    const sent = json(await peer.client.callTool({ name: "send_message", arguments: { to: shell.agentName, type: "status", content: "late" } }));
    await delay(100);
    expect(await redis.llen(SESSION_KEYS.queue(shell.agentName))).toBe(1);
    expect(JSON.parse((await redis.lindex(SESSION_KEYS.queue(shell.agentName), 0))!).id).toBe(sent.message_id);
  });

  it("bounds startup against an unresponsive Redis endpoint", async () => {
    const sockets = new Set<import("node:net").Socket>();
    // An unresponsive endpoint on a private unix socket (no TCP listener).
    const dir = mkdtempSync(join(tmpdir(), "gptq-blackhole-"));
    const path = join(dir, "blackhole.sock");
    const blackhole = createServer((socket) => { sockets.add(socket); socket.resume(); socket.on("close", () => sockets.delete(socket)); });
    await new Promise<void>((resolve) => blackhole.listen(path, () => resolve()));
    const started = Date.now();
    await expect(startRegisteredShell({ client: "codex", redisUrl: `${path}?db=15`, startupTimeoutMs: 80, cleanupTimeoutMs: 100 })).rejects.toThrow(/timed out|timeout|connect|Redis/u);
    expect(Date.now() - started).toBeLessThan(1_000);
    try { await vi.waitFor(() => expect(sockets.size).toBe(0), { timeout: 1000 }); }
    finally {
      for (const socket of sockets) socket.destroy();
      await new Promise<void>((resolve) => blackhole.close(() => resolve()));
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it.each(["reject", "timeout"])("retires the registered session after transport startup %s", async (mode) => {
    const redis = new Redis(URL15);
    const before = new Set(await redis.hkeys(SESSION_KEYS.registry));
    let name: string | undefined; let sessionId: string | undefined;
    const transport: Transport = {
      async start() {
        const added = (await redis.hkeys(SESSION_KEYS.registry)).filter((candidate) => !before.has(candidate));
        expect(added).toHaveLength(1); name = added[0]!;
        sessionId = (await redis.smembers(SESSION_KEYS.agentSessions(name)))[0];
        expect(sessionId).toBeTruthy();
        if (mode === "timeout") return new Promise<void>(() => {});
        throw new Error("transportfailed");
      },
      async close() { transport.onclose?.(); }, async send() {},
    };
    try {
      await expect(startRegisteredShell({ client: "codex", redisUrl: URL15, startupTimeoutMs: 100, cleanupTimeoutMs: 200 }, undefined, () => transport))
        .rejects.toThrow(mode === "timeout" ? /timed out/ : /transportfailed/);
      expect(name).toBeTruthy();
      expect(await redis.scard(SESSION_KEYS.agentSessions(name!))).toBe(0);
      expect(await redis.exists(SESSION_KEYS.lease(sessionId!))).toBe(0);
      expect(await redis.exists(SESSION_KEYS.session(sessionId!))).toBe(0);
    } finally {
      if (name) { await redis.hdel(SESSION_KEYS.registry, name); await redis.del(SESSION_KEYS.queue(name), SESSION_KEYS.agent(name), SESSION_KEYS.mailboxMeta(name), SESSION_KEYS.heartbeat(name), SESSION_KEYS.agentSessions(name)); }
      await redis.quit();
    }
  });

  it("retires its session even when transport close never resolves", async () => {
    const redis = new Redis(URL15);
    const hanging: Transport = { start: async () => {}, close: () => new Promise<void>(() => {}), send: async () => {} };
    const shell = await startRegisteredShell({ client: "codex", redisUrl: URL15, startupTimeoutMs: 200, cleanupTimeoutMs: 50 }, undefined, () => hanging);
    try {
      await expect(shell.close()).rejects.toThrow(/cleanup timed out/);
      await shell.closed;
      expect(await redis.scard(SESSION_KEYS.agentSessions(shell.agentName))).toBe(0);
      expect(await redis.exists(SESSION_KEYS.lease(shell.sessionId))).toBe(0);
    } finally {
      await redis.hdel(SESSION_KEYS.registry, shell.agentName);
      await redis.del(SESSION_KEYS.agent(shell.agentName), SESSION_KEYS.queue(shell.agentName), SESSION_KEYS.mailboxMeta(shell.agentName));
      await redis.quit();
    }
  });
});
