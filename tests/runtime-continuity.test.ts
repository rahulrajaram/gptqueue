/**
 * ID-5 runtime continuity for clients without a bound runtime mailbox
 * (core/runtime-continuity.ts): a restarted client for the same host runtime
 * (OpenCode session, Claude session/process, agy conversation) still answers
 * tasks it received before the restart; a different runtime under the same
 * name is refused with RECIPIENT_REGISTRATION_CHANGED.
 */
import { discoveryRecord, interactiveMetadata } from "../src/core/agent-discovery.js";
import { randomUUID } from "node:crypto";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { Redis } from "ioredis";
import { SESSION_KEYS } from "../src/core/keys.js";
import { runtimeContinuityKey, type RuntimeContinuityIdentity } from "../src/core/runtime-continuity.js";
import { RedisClient } from "../src/mcp-server/redis-client.js";
import { sendMessage, sendMessageSchema } from "../src/mcp-server/tools/send-message.js";
import { claudeRuntimeContinuity } from "../src/claude/mcp-record.js";
import { channelClaudeDirectory, CLAUDE_DIRECTORY_META_KEY, channelRuntimeIdentity, registerAgent, registerAgentSchema, RUNTIME_IDENTITY_META_KEY } from "../src/mcp-server/tools/register-agent.js";
import { localRuntimeIdentity, runtimeIdentityMeta } from "../src/mcp-server/daemon-proxy.js";
import { flushTestKeys } from "./helpers/redis-test-utils.js";
import { testRedisUrl } from "./helpers/test-redis.js";

const url = testRedisUrl();

describe("runtime continuity across a restart (ID-5)", () => {
  let redis: Redis;
  const clients: RedisClient[] = [];
  const actor = (identity?: RuntimeContinuityIdentity, background = true) => {
    const client = new RedisClient(null, url, { backgroundRefresh: background });
    if (identity) client.setRuntimeContinuity(identity);
    clients.push(client);
    return client;
  };
  const send = async (client: RedisClient, params: Record<string, unknown>) =>
    (await sendMessage(client, sendMessageSchema.parse(params))).structuredContent;
  const tick = () => new Promise((resolve) => setTimeout(resolve, 5)); // distinct registered_at
  beforeEach(async () => { redis = new Redis(url); await flushTestKeys(redis, url); });
  afterEach(async () => {
    for (const client of clients.splice(0)) client.forceDisconnect();
    await flushTestKeys(redis, url); await redis.quit();
  });

  /** requester -> replier task, then the replier's process restarts (close, fresh registration). */
  const restarted = async (before: RuntimeContinuityIdentity | undefined, after: RuntimeContinuityIdentity | undefined) => {
    const requester = actor();
    await requester.register("both", `requester-${randomUUID().slice(0, 8)}`);
    const name = `replier-${randomUUID().slice(0, 8)}`;
    const first = actor(before);
    await first.register("both", name);
    const sent = await send(requester, { to: name, type: "task", content: "work" });
    const taskId = sent.message_id as string;
    await first.closeCurrentSession();
    await tick();
    const second = actor(after);
    await second.register("both", name);
    return { requester: requester.requireRegistered(), name, taskId, second };
  };

  const identities: Array<[string, RuntimeContinuityIdentity]> = [
    ["opencode", { client: "opencode", runtimeId: `ses_${randomUUID()}`, workingDirectory: "/work/a" }],
    ["claude", claudeRuntimeContinuity({ GPTQ_CLAUDE_SESSION_RECORD: "1", CLAUDE_SESSION_ID: randomUUID() }, "/work/b")!],
    ["agy", { client: "agy", runtimeId: randomUUID(), workingDirectory: "/work/c" }],
  ];

  it.each(identities)("a restarted %s client answers and settles its pre-restart task", async (_label, identity) => {
    const { requester, taskId, second } = await restarted(identity, identity);
    expect((await send(second, { to: requester, type: "result", content: "done", in_reply_to: taskId })).status).toBe("sent");
    expect(await redis.llen(SESSION_KEYS.queue(requester))).toBe(1);
    expect(await redis.get(SESSION_KEYS.taskAnswered(taskId))).not.toBeNull();
  });

  it.each([
    ["a different runtime", { client: "opencode", runtimeId: "other", workingDirectory: "/work/a" }],
    ["no declared runtime", undefined],
  ] as const)("refuses %s under the same name, writing nothing", async (_label, after) => {
    const identity: RuntimeContinuityIdentity = { client: "opencode", runtimeId: `ses_${randomUUID()}`, workingDirectory: "/work/a" };
    const { requester, taskId, second } = await restarted(identity, after);
    await expect(send(second, { to: requester, type: "result", content: "forged", in_reply_to: taskId }))
      .rejects.toMatchObject({ code: "RECIPIENT_REGISTRATION_CHANGED" });
    expect(await redis.llen(SESSION_KEYS.queue(requester))).toBe(0);
    expect(await redis.get(SESSION_KEYS.taskAnswered(taskId))).toBeNull();
  });

  it("a borrowed connection (agy MCP on the sentinel's session) inherits the restarted owner's continuity", async () => {
    const identity: RuntimeContinuityIdentity = { client: "agy", runtimeId: randomUUID(), workingDirectory: "/work/c" };
    const { requester, taskId, second: sentinel } = await restarted(identity, identity);
    const borrowed = actor(undefined, false);
    await borrowed.reconnectSession(sentinel.sessionId!);
    expect((await send(borrowed, { to: requester, type: "error", content: "failed", in_reply_to: taskId, session_id: sentinel.sessionId })).status).toBe("sent");
    expect(await redis.get(SESSION_KEYS.taskAnswered(taskId))).not.toBeNull();
  });

  it("records expiring keys outside the runtime-mailbox namespace and never displaces a bound runtime proof", async () => {
    const identity: RuntimeContinuityIdentity = { client: "opencode", runtimeId: `ses_${randomUUID()}`, workingDirectory: "/w" };
    const client = actor(identity);
    await client.register("both", "continuity-ttl");
    const key = runtimeContinuityKey(identity, "continuity-ttl");
    expect(key.startsWith("gptq:runtime-continuity:")).toBe(true);
    expect(await redis.ttl(key)).toBeGreaterThan(0);
    expect(await redis.ttl(SESSION_KEYS.runtimeProof("continuity-ttl"))).toBeGreaterThan(0);
    expect(JSON.parse((await redis.get(SESSION_KEYS.runtimeProof("continuity-ttl")))!)).toMatchObject({ key, registration: await redis.hget(SESSION_KEYS.registry, "continuity-ttl") });

    // A bound runtime-mailbox proof written after registration (codex/pi bind) survives a continuity refresh.
    const native = JSON.stringify({ key: SESSION_KEYS.runtimeMailbox("codex", randomUUID()), value: "{}", registration: "x" });
    await redis.set(SESSION_KEYS.runtimeProof("continuity-ttl"), native);
    await client.reconnectSession(client.sessionId!); // re-records continuity
    expect(await redis.get(SESSION_KEYS.runtimeProof("continuity-ttl"))).toBe(native);
  });

  it("two agents registered from one runtime identity both keep sending (per-agent keys)", async () => {
    const identity: RuntimeContinuityIdentity = { client: "claude", runtimeId: `session:${randomUUID()}`, workingDirectory: "/w" };
    const peer = actor();
    await peer.register("both", "shared-runtime-peer");
    const first = actor(identity);
    await first.register("both", "shared-runtime-a");
    const second = actor(identity);
    await second.register("both", "shared-runtime-b");
    expect(runtimeContinuityKey(identity, "shared-runtime-a")).not.toBe(runtimeContinuityKey(identity, "shared-runtime-b"));
    for (const [client, type] of [[first, "status"], [second, "status"], [first, "result"], [second, "task"]] as const) {
      expect((await send(client, { to: "shared-runtime-peer", type, content: "still here" })).status).toBe("sent");
    }
  });

  it.each(["provisional", "published", "registered"] as const)(
    "register publishes a name only with usable continuity (task sent once %s)", async (phase) => {
      const requester = actor(), first = actor(), second = actor();
      await requester.register("both", "requester");
      const params = registerAgentSchema.parse({ name: "replier", role: "both", description: "d", runtime_identity: { client: "http", runtime_id: "r" } });
      const sendTask = async (content: string) => (await send(requester, { to: "replier", type: "task", content })).message_id as string;
      let taskId = "";
      // provisional: after createSession's registry write, before publication.
      const sessions = first.sessions, publish = sessions.publishRegistration.bind(sessions);
      sessions.publishRegistration = async (...args) => {
        if (phase === "provisional") taskId = await sendTask("provisional");
        return publish(...args);
      };
      // published: after publication, before the client finishes registering.
      const box = first["mailbox"], ensure = box.ensureMailbox.bind(box);
      box.ensureMailbox = async (name: string) => {
        if (phase === "published") taskId = await sendTask("concurrent");
        await ensure(name);
      };
      await registerAgent(first, params);
      if (phase === "registered") taskId = await sendTask("after");
      await first.closeCurrentSession();
      await tick();
      await registerAgent(second, { ...params, runtime_identity: { client: "http", runtime_id: "other" } });
      await expect(send(second, { to: "requester", type: "result", content: "ok", in_reply_to: taskId }))
        .rejects.toMatchObject({ code: "RECIPIENT_REGISTRATION_CHANGED" });
    });

  it("a stale or missing continuity record never fails the sender proof (ID-2 rests on the session)", async () => {
    const identity: RuntimeContinuityIdentity = { client: "opencode", runtimeId: `ses_${randomUUID()}`, workingDirectory: "/w" };
    const peer = actor();
    await peer.register("both", "stale-peer");
    const client = actor(identity);
    await client.register("both", "stale-sender");
    const key = runtimeContinuityKey(identity, "stale-sender");
    await redis.set(key, JSON.stringify({ agent: "someone-else", working_directory: "/w" }));
    expect((await send(client, { to: "stale-peer", type: "task", content: "mismatched" })).status).toBe("sent");
    await redis.del(key);
    expect((await send(client, { to: "stale-peer", type: "result", content: "missing", in_reply_to: randomUUID() })).status).toBe("sent");
    expect(await redis.llen(SESSION_KEYS.queue("stale-peer"))).toBe(2);
  });

  it("derives the Claude runtime from its session id, else its process, and only under Claude", () => {
    expect(claudeRuntimeContinuity({}, "/w")).toBeNull();
    expect(claudeRuntimeContinuity({ GPTQ_CLAUDE_SESSION_RECORD: "1", CLAUDE_CODE_SESSION_ID: "abc" }, "/w"))
      .toEqual({ client: "claude", runtimeId: "session:abc", workingDirectory: "/w" });
    expect(claudeRuntimeContinuity({ GPTQ_CLAUDE_SESSION_RECORD: "1", GPTQ_CLAUDE_PID: String(process.pid) }, "/w")?.runtimeId)
      .toMatch(new RegExp(`^process:${process.pid}:`, "u"));
  });

  describe("register_agent runtime_identity (clients that cannot declare a host identity)", () => {
    const register = (client: RedisClient, name: string, runtime_identity?: Record<string, unknown>, meta?: Record<string, unknown>) =>
      registerAgent(client, registerAgentSchema.parse({ name, role: "both", description: "d", ...(runtime_identity ? { runtime_identity } : {}) }), channelRuntimeIdentity(meta));
    it("validates discovery paths and falls back when Claude omits its directory", async () => {
      const windows = "C:\\project\\repo";
      const metadata = interactiveMetadata("claude", windows, "example");
      expect(discoveryRecord({ name: "example", role: "both", online: true, metadata }))
        .toMatchObject({ working_directory: windows, label: expect.stringMatching(/^repo-claude-/u) });
      const parse = (path: string) => channelClaudeDirectory({ [CLAUDE_DIRECTORY_META_KEY]: path });
      for (const path of ["relative", "\\relative", "C:relative", "/a\nb", "/a\u0085b", "/a\u2028b", "/a\u202eb"]) expect(parse(path)).toBeUndefined();
      for (const path of ["/repo", "C:\\repo", "\\\\host\\share"]) expect(parse(path)).toBe(path);
      const client = actor();
      const spy = vi.spyOn(client, "register");
      await registerAgent(client, registerAgentSchema.parse({ role: "both", name: "fallback-dir", description: "d" }),
        channelRuntimeIdentity({ [RUNTIME_IDENTITY_META_KEY]: { client: "claude", runtime_id: "session:abc" } }), "/repo");
      expect(spy.mock.calls[0]?.[3]).toMatchObject({ working_directory: "/repo" });
    });

    const captureStderr = async (run: () => Promise<void>): Promise<string> => {
      const writes: string[] = [];
      const spy = vi.spyOn(process.stderr, "write").mockImplementation((chunk: string | Uint8Array) => { writes.push(String(chunk)); return true; });
      try { await run(); } finally { spy.mockRestore(); }
      return writes.join("");
    };

    /** As `restarted`, but the replier declares its runtime only through register_agent. */
    const restartedViaTool = async (before?: Record<string, unknown>, after?: Record<string, unknown>) => {
      const requester = actor();
      await requester.register("both", `requester-${randomUUID().slice(0, 8)}`);
      const name = `tool-replier-${randomUUID().slice(0, 8)}`;
      const first = actor();
      await register(first, name, before);
      const taskId = (await send(requester, { to: name, type: "task", content: "work" })).message_id as string;
      await first.closeCurrentSession();
      await tick();
      const second = actor();
      await register(second, name, after);
      return { requester: requester.requireRegistered(), taskId, second };
    };

    it("a fresh registration with the same runtime_identity answers its pre-restart task, logged as supplied continuity", async () => {
      const identity = { client: "my-http", runtime_id: `run-${randomUUID()}`, working_directory: "/w" };
      const { requester, taskId, second } = await restartedViaTool(identity, identity);
      const log = await captureStderr(async () => {
        expect((await send(second, { to: requester, type: "result", content: "done", in_reply_to: taskId })).status).toBe("sent");
      });
      expect(log).toContain('"event":"reply_continuity_supplied"');
      expect(log).toContain(`"in_reply_to":"${taskId}"`);
      expect(await redis.get(SESSION_KEYS.taskAnswered(taskId))).not.toBeNull();
    });

    it("a supplied identity copying a host-declared runtime can never satisfy ID-5 for it", async () => {
      const host: RuntimeContinuityIdentity = { client: "opencode", runtimeId: `ses_${randomUUID()}`, workingDirectory: "/work/a" };
      const requester = actor();
      await requester.register("both", `requester-${randomUUID().slice(0, 8)}`);
      const name = `host-copy-${randomUUID().slice(0, 8)}`;
      const original = actor(host);
      await original.register("both", name);
      const taskId = (await send(requester, { to: name, type: "task", content: "work" })).message_id as string;
      await original.closeCurrentSession();
      await tick();
      const impostor = actor();
      await register(impostor, name, { client: "opencode", runtime_id: host.runtimeId, working_directory: host.workingDirectory });
      expect(runtimeContinuityKey({ ...host, origin: "supplied" }, name)).not.toBe(runtimeContinuityKey(host, name));
      await expect(send(impostor, { to: requester.requireRegistered(), type: "result", content: "x", in_reply_to: taskId }))
        .rejects.toMatchObject({ code: "RECIPIENT_REGISTRATION_CHANGED" });
      expect(await redis.get(SESSION_KEYS.taskAnswered(taskId))).toBeNull();
    });

    it("a refused registration (AGENT_NAME_HELD) does not re-point the held name's continuity", async () => {
      const holder = actor();
      await register(holder, "held-elsewhere");
      const client = actor();
      await register(client, "keeps-continuity", { client: "my-http", runtime_id: "original" });
      const before = await redis.get(SESSION_KEYS.runtimeProof("keeps-continuity"));
      await expect(register(client, "held-elsewhere", { client: "my-http", runtime_id: "intruder" })).rejects.toMatchObject({ code: "AGENT_NAME_HELD" });
      await client.reconnectSession(client.sessionId!); // re-records continuity for the held name
      expect(await redis.get(SESSION_KEYS.runtimeProof("keeps-continuity"))).toBe(before);
    });

    it("the host channel (daemon-mode thin client) is host-declared: it matches direct-mode Claude and wins over a supplied identity", async () => {
      const direct = claudeRuntimeContinuity({ GPTQ_CLAUDE_SESSION_RECORD: "1", CLAUDE_SESSION_ID: randomUUID() }, "/w")!;
      const meta = { [RUNTIME_IDENTITY_META_KEY]: { client: "claude", runtime_id: direct.runtimeId, working_directory: "/w" } };
      const client = actor();
      const log = await captureStderr(async () => { await register(client, "channel-wins", { client: "my-http", runtime_id: "model" }, meta); });
      expect(log).toContain('"event":"runtime_identity_ignored"');
      const proof = JSON.parse((await redis.get(SESSION_KEYS.runtimeProof("channel-wins")))!) as { key: string };
      expect(proof.key).toBe(runtimeContinuityKey(direct, "channel-wins"));
      // Only a valid claude identity is accepted on the channel; anything else is ignored, never an error.
      const ignored = await captureStderr(async () => {
        expect(channelRuntimeIdentity({ [RUNTIME_IDENTITY_META_KEY]: { client: "opencode", runtime_id: "x" } })).toBeUndefined();
        expect(channelRuntimeIdentity({ [RUNTIME_IDENTITY_META_KEY]: { client: "claude", runtime_id: "has space" } })).toBeUndefined();
      });
      expect(ignored).toContain("runtime_identity_channel_ignored");
      expect(channelRuntimeIdentity(undefined)).toBeUndefined();
      expect(channelRuntimeIdentity({ other: 1 })).toBeUndefined();
    });

    it.each([
      ["a different runtime_id", { client: "my-http", runtime_id: "other" }],
      ["a different working_directory", { client: "my-http", runtime_id: "same", working_directory: "/elsewhere" }],
      ["no runtime_identity", undefined],
    ] as const)("refuses %s after a registration that declared one", async (_label, after) => {
      const { requester, taskId, second } = await restartedViaTool({ client: "my-http", runtime_id: "same" }, after);
      await expect(send(second, { to: requester, type: "result", content: "x", in_reply_to: taskId }))
        .rejects.toMatchObject({ code: "RECIPIENT_REGISTRATION_CHANGED" });
      expect(await redis.get(SESSION_KEYS.taskAnswered(taskId))).toBeNull();
    });

    it("without any runtime_identity the reply is accepted and logged unverified, as before", async () => {
      const writes: string[] = [];
      const spy = vi.spyOn(process.stderr, "write").mockImplementation((chunk: string | Uint8Array) => { writes.push(String(chunk)); return true; });
      try {
        const { requester, taskId, second } = await restartedViaTool(undefined, undefined);
        expect((await send(second, { to: requester, type: "result", content: "done", in_reply_to: taskId })).status).toBe("sent");
      } finally { spy.mockRestore(); }
      expect(writes.join("")).toContain('"event":"reply_registration_unverified"');
    });

    it("a host-declared identity wins over one supplied on register_agent", async () => {
      const host: RuntimeContinuityIdentity = { client: "opencode", runtimeId: `ses_${randomUUID()}`, workingDirectory: "/h" };
      const client = actor(host);
      const log = await captureStderr(async () => { await register(client, "host-wins", { client: "my-http", runtime_id: "model-supplied" }); });
      expect(log).toContain('"event":"runtime_identity_ignored"');
      const proof = JSON.parse((await redis.get(SESSION_KEYS.runtimeProof("host-wins")))!) as { key: string };
      expect(proof.key).toBe(runtimeContinuityKey(host, "host-wins"));
    });

    it("a supplied identity persists across a later register_agent that omits it", async () => {
      const client = actor();
      const identity = { client: "my-http", runtime_id: "persist" };
      await register(client, "persist-a", identity);
      await register(client, "persist-b");
      const proof = JSON.parse((await redis.get(SESSION_KEYS.runtimeProof("persist-b")))!) as { key: string };
      expect(proof.key).toBe(runtimeContinuityKey({ client: "my-http", runtimeId: "persist", workingDirectory: "", origin: "supplied" }, "persist-b"));
    });

    it("the schema accepts the documented shape and rejects junk", () => {
      const parse = (runtime_identity: unknown) => registerAgentSchema.safeParse({ name: "n", role: "both", description: "d", runtime_identity }).success;
      expect(parse({ client: "claude", runtime_id: "session:2f1c-ab" })).toBe(true);
      expect(parse({ client: "my_http-1", runtime_id: "process:123:456", working_directory: "/home/u/project dir" })).toBe(true);
      expect(parse({ client: "x", runtime_id: "r".repeat(256), working_directory: "" })).toBe(true);
      for (const junk of [
        null, "claude", [], {},
        { client: "claude" },
        { runtime_id: "r" },
        { client: "Claude", runtime_id: "r" },
        { client: "1abc", runtime_id: "r" },
        { client: "c".repeat(33), runtime_id: "r" },
        { client: "claude", runtime_id: "" },
        { client: "claude", runtime_id: "has space" },
        { client: "claude", runtime_id: "tab\there" },
        { client: "claude", runtime_id: "naïve" },
        { client: "claude", runtime_id: "r".repeat(257) },
        { client: "claude", runtime_id: 42 },
        { client: "claude", runtime_id: "r", working_directory: "/a\nb" },
        { client: "claude", runtime_id: "r", working_directory: "/".repeat(4097) },
        { client: "claude", runtime_id: "r", working_directory: "/a\u0085b" },
        { client: "claude", runtime_id: "r", working_directory: "/a\u2028b" },
        { client: "claude", runtime_id: "r", working_directory: "/a\u202eb" },
        { client: "claude", runtime_id: "r", working_directory: "/a\u2066b" },
        { client: "claude", runtime_id: "r", secret: "unknown fields are refused" },
      ]) expect(parse(junk), JSON.stringify(junk)).toBe(false);
      expect(registerAgentSchema.safeParse({ name: "n", role: "both", description: "d" }).success).toBe(true);
    });

    it("the daemon-mode thin client sends its Claude identity on register_agent only, and drops values the daemon would refuse", () => {
      const env = { GPTQ_CLAUDE_SESSION_RECORD: "1", CLAUDE_SESSION_ID: "abc" };
      const runtime = localRuntimeIdentity(["node", "index.js"], env, "/w");
      expect(runtime).toEqual({ client: "claude", runtime_id: "session:abc", working_directory: "/w" });
      expect(localRuntimeIdentity(["node", "index.js"], {}, "/w")).toBeNull();
      expect(localRuntimeIdentity(["node", "index.js"], { ...env, GPTQUEUE_WORKER: "1" }, "/w")).toBeNull();
      const spy = vi.spyOn(process.stderr, "write").mockImplementation(() => true);
      try {
        expect(localRuntimeIdentity(["node", "index.js"], { ...env, CLAUDE_SESSION_ID: "has space" }, "/w")).toBeNull();
        expect(localRuntimeIdentity(["node", "index.js"], { ...env, CLAUDE_SESSION_ID: "x".repeat(300) }, "/w")).toBeNull();
        expect(localRuntimeIdentity(["node", "index.js"], env, "/w\nx")).toBeNull();
        expect(spy.mock.calls.map(([chunk]) => String(chunk)).join("")).toContain("runtime_identity_dropped");
      } finally { spy.mockRestore(); }
      expect(runtimeIdentityMeta("register_agent", runtime)).toEqual({ [RUNTIME_IDENTITY_META_KEY]: runtime });
      expect(runtimeIdentityMeta("register_agent", null)).toBeUndefined();
      expect(runtimeIdentityMeta("send_message", runtime)).toBeUndefined();
    });
  });
});
