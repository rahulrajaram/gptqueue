/**
 * ID-5 runtime continuity for clients without a bound runtime mailbox
 * (core/runtime-continuity.ts): a restarted client for the same host runtime
 * (OpenCode session, Claude session/process, agy conversation) still answers
 * tasks it received before the restart; a different runtime under the same
 * name is refused with RECIPIENT_REGISTRATION_CHANGED.
 */
import { randomUUID } from "node:crypto";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { Redis } from "ioredis";
import { SESSION_KEYS } from "../src/core/keys.js";
import { runtimeContinuityKey, type RuntimeContinuityIdentity } from "../src/core/runtime-continuity.js";
import { RedisClient } from "../src/mcp-server/redis-client.js";
import { sendMessage, sendMessageSchema } from "../src/mcp-server/tools/send-message.js";
import { claudeRuntimeContinuity } from "../src/claude/mcp-record.js";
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
});
