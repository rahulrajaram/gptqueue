/**
 * Loopback hardening on the push path (docs/design/IDENTITY.md).
 *
 * ID-2: a presented session must hold the sender name for EVERY message type,
 * rechecked atomically in the push script; internal senders that present no
 * session (watchdog, DLQ notice, direct MailboxStore users, RedisClient.sendMessage)
 * are exempt.
 *
 * ID-5: a correlated result/error is refused with RECIPIENT_REGISTRATION_CHANGED
 * when the replier's registration differs from the one the task was ledgered
 * under, unless the replier proves the same verified native runtime mapping.
 * The refusal writes nothing and does not settle the request.
 */
import { randomUUID } from "node:crypto";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { Redis } from "ioredis";
import { MailboxStore, type TaskAdmissionIdentity } from "../src/core/mailbox-store.js";
import { SESSION_KEYS, SYSTEM_SENDER } from "../src/core/keys.js";
import type { QueueMessage } from "../src/core/types.js";
import { RedisClient } from "../src/mcp-server/redis-client.js";
import { sendMessage, sendMessageSchema } from "../src/mcp-server/tools/send-message.js";
import { stableToolError } from "../src/mcp-server/tool-result.js";
import { flushTestKeys } from "./helpers/redis-test-utils.js";
import { testRedisUrl } from "./helpers/test-redis.js";

const url = testRedisUrl();
const TYPES = ["task", "result", "error", "status", "ping"] as const;

describe("push-path identity proof (ID-2) and replier continuity (ID-5)", () => {
  let redis: Redis;
  let store: MailboxStore;
  const clients: RedisClient[] = [];
  const actor = () => { const client = new RedisClient(null, url); clients.push(client); return client; };
  beforeEach(async () => { redis = new Redis(url); await flushTestKeys(redis, url); store = new MailboxStore(redis, redis, 50); });
  afterEach(async () => {
    for (const client of clients.splice(0)) client.forceDisconnect();
    await flushTestKeys(redis, url); await redis.quit();
  });

  const msg = (from: string, to: string, type: QueueMessage["type"], inReplyTo?: string): QueueMessage => ({
    id: randomUUID(), from, to, timestamp: new Date().toISOString(), type,
    payload: { content: `${type} body`, ...(inReplyTo ? { in_reply_to: inReplyTo } : {}) },
  });
  const registrationValue = (name: string, version: number) =>
    JSON.stringify({ name, registered_at: new Date(version * 1000).toISOString() });
  /** A live session holding `name`, written the way registration leaves it. */
  const liveSession = async (name: string, registration = registrationValue(name, 1)): Promise<string> => {
    const sid = randomUUID();
    await redis.hset(SESSION_KEYS.session(sid), "agent_name", name);
    await redis.set(SESSION_KEYS.lease(sid), "alive", "EX", 60);
    await redis.sadd(SESSION_KEYS.agentSessions(name), sid);
    await redis.hset(SESSION_KEYS.registry, name, registration);
    return sid;
  };
  /** Every key a delivery to `to` (or settlement of `taskId`) could write. */
  const snapshot = async (to: string, taskId?: string) => ({
    queue: await redis.lrange(SESSION_KEYS.queue(to), 0, -1),
    events: await redis.xlen(SESSION_KEYS.inboxEvents(to)),
    meta: await redis.hgetall(SESSION_KEYS.mailboxMeta(to)),
    ...(taskId ? {
      ledger: await redis.get(SESSION_KEYS.taskLedger(taskId)),
      answered: await redis.get(SESSION_KEYS.taskAnswered(taskId)),
      outstanding: await redis.get(SESSION_KEYS.outstanding(to, taskId)),
    } : {}),
  });

  describe("ID-2", () => {
    it.each(TYPES)("refuses a %s sent under a name the presented session does not hold, writing nothing", async (type) => {
      const sid = await liveSession("holder");
      await liveSession("victim");
      await liveSession("recipient");
      const identity: TaskAdmissionIdentity = { sessionId: sid };
      const before = await snapshot("recipient");
      const forged = msg("victim", "recipient", type, type === "result" || type === "error" ? randomUUID() : undefined);
      await expect(store.sendWithOutcome(forged, 1, identity)).rejects.toMatchObject({ code: "SESSION_UNAVAILABLE" });
      await expect(store.sendIdempotent(forged, "victim", "k", 1, identity)).rejects.toMatchObject({ code: "SESSION_UNAVAILABLE" });
      expect(await snapshot("recipient")).toEqual(before);
      expect(await redis.exists(SESSION_KEYS.idempotencyFor("victim", "recipient", "k"))).toBe(0);
      expect(await redis.exists(SESSION_KEYS.taskLedger(forged.id))).toBe(0);
    });

    it.each(TYPES)("delivers a %s from the session's own name, plain and idempotent", async (type) => {
      const sid = await liveSession("holder");
      await liveSession("recipient");
      const identity: TaskAdmissionIdentity = { sessionId: sid };
      expect((await store.sendWithOutcome(msg("holder", "recipient", type), 1, identity)).status).toBe("sent");
      expect((await store.sendIdempotent(msg("holder", "recipient", type), "holder", `k-${type}`, 1, identity)).status).toBe("sent");
      expect(await redis.llen(SESSION_KEYS.queue("recipient"))).toBe(2);
    });

    it("refuses a reply once the session's lease is gone, even under its own name", async () => {
      const sid = await liveSession("holder");
      await liveSession("recipient");
      await redis.del(SESSION_KEYS.lease(sid));
      await expect(store.sendWithOutcome(msg("holder", "recipient", "result", randomUUID()), 1, { sessionId: sid }))
        .rejects.toMatchObject({ code: "SESSION_UNAVAILABLE" });
      expect(await redis.llen(SESSION_KEYS.queue("recipient"))).toBe(0);
    });

    it("the tool-facing RedisClient send methods present the connection's own session for every type", async () => {
      const client = actor();
      await client.register("both", "proof-sender");
      await liveSession("proof-recipient");
      for (const type of TYPES) {
        await expect(client.sendMessageWithOutcome(msg("someone-else", "proof-recipient", type))).rejects.toMatchObject({ code: "SESSION_UNAVAILABLE" });
        await expect(client.sendMessageIdempotent(msg("someone-else", "proof-recipient", type), `f-${type}`)).rejects.toMatchObject({ code: "SESSION_UNAVAILABLE" });
        expect((await client.sendMessageWithOutcome(msg("proof-sender", "proof-recipient", type))).status).toBe("sent");
        expect((await client.sendMessageIdempotent(msg("proof-sender", "proof-recipient", type), `ok-${type}`)).status).toBe("sent");
      }
      expect(await redis.llen(SESSION_KEYS.queue("proof-recipient"))).toBe(TYPES.length * 2);
    });

    it("a session closed between binding and push cannot send any type", async () => {
      const client = actor();
      await client.register("both", "closing-sender");
      await liveSession("proof-recipient");
      const sid = client.sessionId!;
      await redis.srem(SESSION_KEYS.agentSessions("closing-sender"), sid); // e.g. reaped or taken over mid-call
      for (const type of TYPES) {
        await expect(client.sendMessageWithOutcome(msg("closing-sender", "proof-recipient", type))).rejects.toMatchObject({ code: "SESSION_UNAVAILABLE" });
      }
      expect(await redis.llen(SESSION_KEYS.queue("proof-recipient"))).toBe(0);
    });

    it.each(TYPES)("keeps the sessionless internal path open for a %s (watchdog, system notices)", async (type) => {
      await liveSession("recipient");
      expect((await store.sendWithOutcome(msg(SYSTEM_SENDER, "recipient", type), 1)).status).toBe("sent");
      expect((await store.sendIdempotent(msg(SYSTEM_SENDER, "recipient", type), SYSTEM_SENDER, `i-${type}`, 1)).status).toBe("sent");
      if (type === "task") {
        expect((await store.sendWatchdogTask(msg(SYSTEM_SENDER, "recipient", type), SYSTEM_SENDER, "w", { fireKey: "f", cap: 5 }, 1)).status).toBe("sent");
      }
    });

    it("refuses a runtime mapping presented without a session", async () => {
      await liveSession("recipient");
      const forged = msg(SYSTEM_SENDER, "recipient", "result");
      await expect(store.sendWithOutcome(forged, 1, { sessionId: "", runtimeMapping: { key: "k", value: "v" } }))
        .rejects.toMatchObject({ code: "SESSION_UNAVAILABLE" });
      expect(await redis.llen(SESSION_KEYS.queue("recipient"))).toBe(0);
    });
  });

  describe("ID-5", () => {
    /** requester -> replier task, ledgered under the replier's v1 registration. */
    /** With `runtime`, the replier has proved a runtime identity, so the ledger records it and ID-5 is enforceable. */
    const ledgered = async (runtime = true) => {
      const requesterSid = await liveSession("requester");
      const replierSid = await liveSession("replier", registrationValue("replier", 1));
      if (runtime) {
        const key = SESSION_KEYS.runtimeMailbox("pi", randomUUID());
        const value = JSON.stringify({ agent: "replier", working_directory: "/r" });
        await redis.set(key, value);
        await redis.set(SESSION_KEYS.runtimeProof("replier"), JSON.stringify({ key, value, registration: registrationValue("replier", 1) }));
      }
      const task = msg("requester", "replier", "task");
      expect((await store.sendWithOutcome(task, 1, { sessionId: requesterSid })).status).toBe("sent");
      expect(JSON.parse((await redis.get(SESSION_KEYS.taskLedger(task.id)))!).to_registration_value).toBe(registrationValue("replier", 1));
      return { task, replierSid };
    };

    it.each(["result", "error"] as const)("refuses a %s from a re-registered replier with RECIPIENT_REGISTRATION_CHANGED, writing nothing", async (type) => {
      const { task } = await ledgered();
      const takeoverSid = await liveSession("replier", registrationValue("replier", 2));
      const before = await snapshot("requester", task.id);
      expect(before.outstanding).toBe("replier");
      const reply = msg("replier", "requester", type, task.id);
      await expect(store.sendWithOutcome(reply, 1, { sessionId: takeoverSid })).rejects.toMatchObject({ code: "RECIPIENT_REGISTRATION_CHANGED" });
      await expect(store.sendIdempotent(reply, "replier", "answer", 1, { sessionId: takeoverSid })).rejects.toMatchObject({ code: "RECIPIENT_REGISTRATION_CHANGED" });
      // Sessionless callers get the same refusal: the check is about the name's registration.
      await expect(store.sendWithOutcome(reply, 1)).rejects.toMatchObject({ code: "RECIPIENT_REGISTRATION_CHANGED" });
      expect(await snapshot("requester", task.id)).toEqual(before);
      expect(before.answered).toBeNull();
      expect(await redis.exists(SESSION_KEYS.idempotencyFor("replier", "requester", "answer"))).toBe(0);
    });

    it.each(["result", "error"] as const)("accepts and logs a %s from a re-registered replier when the task ledgered no runtime (pre-ID-5 behaviour)", async (type) => {
      const { task } = await ledgered(false);
      expect(JSON.parse((await redis.get(SESSION_KEYS.taskLedger(task.id)))!).to_runtime_mapping_key).toBeUndefined();
      const takeoverSid = await liveSession("replier", registrationValue("replier", 2));
      const logged: string[] = [];
      const spy = vi.spyOn(process.stderr, "write").mockImplementation((chunk: string | Uint8Array) => { logged.push(String(chunk)); return true; });
      try {
        expect((await store.sendWithOutcome(msg("replier", "requester", type, task.id), 1, { sessionId: takeoverSid })).status).toBe("sent");
      } finally { spy.mockRestore(); }
      expect(await redis.get(SESSION_KEYS.taskAnswered(task.id))).not.toBeNull();
      expect(logged.map((line) => JSON.parse(line) as Record<string, unknown>)).toContainEqual(expect.objectContaining({
        event: "reply_registration_unverified", sender: "replier", recipient: "requester", in_reply_to: task.id }));
    });

    it.each(["result", "error"] as const)("delivers and settles a %s from the unchanged registration", async (type) => {
      const { task, replierSid } = await ledgered();
      expect((await store.sendWithOutcome(msg("replier", "requester", type, task.id), 1, { sessionId: replierSid })).status).toBe("sent");
      expect(await redis.llen(SESSION_KEYS.queue("requester"))).toBe(1);
      expect(await redis.get(SESSION_KEYS.taskAnswered(task.id))).not.toBeNull();
    });

    it("accepts a re-registration that proves the ledgered native runtime mapping (late-reply continuity rule)", async () => {
      const mappingKey = SESSION_KEYS.runtimeMailbox("pi", randomUUID());
      const mappingValue = JSON.stringify({ agent: "replier", working_directory: "/w" });
      await redis.set(mappingKey, mappingValue);
      const requesterSid = await liveSession("requester");
      await liveSession("replier", registrationValue("replier", 1));
      await redis.set(SESSION_KEYS.runtimeProof("replier"), JSON.stringify({ key: mappingKey, value: mappingValue, registration: registrationValue("replier", 1) }));
      const task = msg("requester", "replier", "task");
      await store.sendWithOutcome(task, 1, { sessionId: requesterSid });
      expect(JSON.parse((await redis.get(SESSION_KEYS.taskLedger(task.id)))!)).toMatchObject({ to_runtime_mapping_key: mappingKey });
      const resumedSid = await liveSession("replier", registrationValue("replier", 2));
      const reply = msg("replier", "requester", "result", task.id);
      // Stale proof (still names v1) or no mapping presented: refused.
      await expect(store.sendWithOutcome(reply, 1, { sessionId: resumedSid, runtimeMapping: { key: mappingKey, value: mappingValue } }))
        .rejects.toMatchObject({ code: "RECIPIENT_REGISTRATION_CHANGED" });
      await redis.set(SESSION_KEYS.runtimeProof("replier"), JSON.stringify({ key: mappingKey, value: mappingValue, registration: registrationValue("replier", 2) }));
      await expect(store.sendWithOutcome(reply, 1, { sessionId: resumedSid })).rejects.toMatchObject({ code: "RECIPIENT_REGISTRATION_CHANGED" });
      expect(await redis.llen(SESSION_KEYS.queue("requester"))).toBe(0);
      expect((await store.sendWithOutcome(reply, 1, { sessionId: resumedSid, runtimeMapping: { key: mappingKey, value: mappingValue } })).status).toBe("sent");
      expect(await redis.get(SESSION_KEYS.taskAnswered(task.id))).not.toBeNull();
    });

    it("surfaces the typed refusal through the send_message tool and leaves the request open", async () => {
      const requester = actor();
      await requester.register("both", "tool-requester");
      const replier = actor();
      replier.setRuntimeContinuity({ client: "opencode", runtimeId: "ses_original", workingDirectory: "/w" });
      await replier.register("both", "tool-replier");
      const send = (client: RedisClient, params: Record<string, unknown>) => sendMessage(client, sendMessageSchema.parse(params));
      const sent = (await send(requester, { to: "tool-replier", type: "task", content: "work" })).structuredContent;
      const taskId = sent.message_id as string;
      await replier.closeCurrentSession();
      await new Promise((resolve) => setTimeout(resolve, 5)); // distinct registered_at
      const takeover = actor();
      takeover.setRuntimeContinuity({ client: "opencode", runtimeId: "ses_other", workingDirectory: "/w" });
      await takeover.register("both", "tool-replier");
      expect(await redis.hget(SESSION_KEYS.registry, "tool-replier")).not.toBe(JSON.parse((await redis.get(SESSION_KEYS.taskLedger(taskId)))!).to_registration_value);
      const before = await snapshot("tool-requester", taskId);
      const error = await send(takeover, { to: "tool-requester", type: "result", content: "forged", in_reply_to: taskId }).catch((e: unknown) => e);
      expect(error).toMatchObject({ code: "RECIPIENT_REGISTRATION_CHANGED" });
      expect((stableToolError(error).structuredContent as { error: { code: string; retryable: boolean } }).error)
        .toMatchObject({ code: "RECIPIENT_REGISTRATION_CHANGED", retryable: false });
      expect(await snapshot("tool-requester", taskId)).toEqual(before);
      expect(before.answered).toBeNull();
      // An uncorrelated message from the new holder is ordinary mail and still goes through.
      expect((await send(takeover, { to: "tool-requester", type: "status", content: "hello" })).structuredContent.status).toBe("sent");
    });

    it("returns the same typed refusal on the late-reply path (requester also re-registered)", async () => {
      const send = (client: RedisClient, params: Record<string, unknown>) => sendMessage(client, sendMessageSchema.parse(params));
      const requester = actor();
      await requester.register("both", "late-requester");
      const replier = actor();
      replier.setRuntimeContinuity({ client: "opencode", runtimeId: "ses_late", workingDirectory: "/w" });
      await replier.register("both", "late-replier");
      const taskId = (await send(requester, { to: "late-replier", type: "task", content: "work" })).structuredContent.message_id as string;
      await requester.closeCurrentSession();
      await replier.closeCurrentSession();
      await new Promise((resolve) => setTimeout(resolve, 5));
      const requesterAgain = actor();
      await requesterAgain.register("both", "late-requester"); // routes the reply through the late path
      const takeover = actor();
      takeover.setRuntimeContinuity({ client: "opencode", runtimeId: "ses_someone_else", workingDirectory: "/w" });
      await takeover.register("both", "late-replier");
      const before = await snapshot("late-requester", taskId);
      await expect(send(takeover, { to: "late-requester", type: "result", content: "forged", in_reply_to: taskId }))
        .rejects.toMatchObject({ code: "RECIPIENT_REGISTRATION_CHANGED" });
      expect(await snapshot("late-requester", taskId)).toEqual(before);
    });
  });
});
