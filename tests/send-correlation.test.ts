/**
 * S8: the task ledger and the answered marker are written by the same
 * bounded-push script call that delivers the message, so delivery and
 * correlation cannot diverge, and an idempotent replay rewrites neither.
 */
import { testRedisUrl } from "./helpers/test-redis.js";
import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { Redis } from "ioredis";
import { MailboxStore } from "../src/core/mailbox-store.js";
import { SESSION_KEYS } from "../src/core/keys.js";
import type { QueueMessage } from "../src/core/types.js";
import { assertPrivateTestRedis } from "./helpers/redis-test-utils.js";
import { sessionFingerprint } from "../src/core/session-tag.js";

const REDIS_URL = testRedisUrl();
assertPrivateTestRedis(REDIS_URL, "send-correlation");

describe("send-path correlation records (S8)", () => {
  let redis: Redis;
  const keys: string[] = [];
  beforeAll(() => { redis = new Redis(REDIS_URL); });
  afterAll(async () => { if (keys.length > 0) await redis.del(...keys); redis.disconnect(); });

  /** A MailboxStore whose connection records every command it issues. */
  const recorded = () => {
    const calls: string[] = [];
    const proxy = new Proxy(redis, {
      get(target, prop, receiver) {
        const value = Reflect.get(target, prop, receiver) as unknown;
        if (typeof value !== "function") return value;
        return (...args: unknown[]) => { calls.push(String(prop)); return (value as (...a: unknown[]) => unknown).apply(target, args); };
      },
    });
    return { store: new MailboxStore(proxy, proxy, 10), calls };
  };
  const names = () => {
    const a = `corr-a-${randomUUID().slice(0, 8)}`;
    const b = `corr-b-${randomUUID().slice(0, 8)}`;
    keys.push(...[a, b].flatMap((n) => [SESSION_KEYS.queue(n), SESSION_KEYS.mailboxMeta(n), SESSION_KEYS.inboxEvents(n)]));
    return { a, b };
  };
  const msg = (from: string, to: string, type: QueueMessage["type"], content: string, inReplyTo?: string): QueueMessage => {
    const id = randomUUID();
    keys.push(SESSION_KEYS.taskLedger(id), SESSION_KEYS.outstanding(from, id), SESSION_KEYS.taskAnswered(id));
    return { id, from, to, timestamp: new Date().toISOString(), type, payload: { content, ...(inReplyTo ? { in_reply_to: inReplyTo } : {}) } };
  };

  it("a task send writes the queue entry and the ledger in one script call", async () => {
    const { a, b } = names();
    const { store, calls } = recorded();
    const task = msg(a, b, "task", "first line\nsecond \"quoted\" line");
    expect(await store.send(task)).toBe(true);
    expect(calls).toEqual(["mget", "hget", "eval"]);
    expect(JSON.parse((await redis.get(SESSION_KEYS.taskLedger(task.id)))!)).toEqual({ task_id: task.id, from: a, to: b, original_to: b, subject: "first line second \"quoted\" line", sent_at: task.timestamp });
    expect(await redis.ttl(SESSION_KEYS.taskLedger(task.id))).toBeGreaterThan(604800 - 60);
  });

  it("an owner's reply writes the answered marker in the same script call; a non-owner's does not", async () => {
    const { a, b } = names();
    const { store, calls } = recorded();
    const task = msg(a, b, "task", "do it");
    await store.send(task);
    calls.length = 0;
    const stranger = msg("corr-stranger", a, "result", "not mine", task.id);
    await store.send(stranger);
    expect(await redis.exists(SESSION_KEYS.taskAnswered(task.id))).toBe(0);
    await store.send(msg(b, a, "result", "done", task.id));
    expect(calls).toEqual(["eval", "eval"]);
    expect(Date.parse((await redis.get(SESSION_KEYS.taskAnswered(task.id)))!)).not.toBeNaN();
    expect(await redis.exists(SESSION_KEYS.taskLedger(stranger.id))).toBe(0);
  });

  it("refuses a retired task address without creating a ledger or forwarding", async () => {
    const { a, b } = names();
    const old = `corr-old-${randomUUID().slice(0, 8)}`;
    keys.push(SESSION_KEYS.forward(old));
    await redis.set(SESSION_KEYS.forward(old), `to:${b}`);
    const task = msg(a, old, "task", "forwarded");
    const { store } = recorded();
    await expect(store.send(task)).rejects.toMatchObject({ code: "RECIPIENT_UNAVAILABLE" });
    expect(await redis.exists(SESSION_KEYS.taskLedger(task.id))).toBe(0);
    expect(await redis.llen(SESSION_KEYS.queue(b))).toBe(0);
  });

  it("an idempotent duplicate leaves both records unchanged", async () => {
    const { a, b } = names();
    const { store } = recorded();
    const key = `idem-${randomUUID()}`;
    keys.push(SESSION_KEYS.idempotencyFor(a, b, key), SESSION_KEYS.idempotencyFor(b, a, key));
    const task = msg(a, b, "task", "original subject");
    expect((await store.sendIdempotent(task, a, key)).status).toBe("sent");
    const ledger = await redis.get(SESSION_KEYS.taskLedger(task.id));
    expect(ledger).not.toBeNull();
    const replay = { ...task, payload: { content: "a different subject" } };
    expect((await store.sendIdempotent(replay, a, key)).status).toBe("duplicate");
    expect(await redis.get(SESSION_KEYS.taskLedger(task.id))).toBe(ledger);

    const reply = msg(b, a, "result", "done", task.id);
    expect((await store.sendIdempotent(reply, b, key)).status).toBe("sent");
    const answered = await redis.get(SESSION_KEYS.taskAnswered(task.id));
    expect(answered).not.toBeNull();
    await redis.set(SESSION_KEYS.taskAnswered(task.id), "sentinel", "KEEPTTL");
    expect((await store.sendIdempotent(reply, b, key)).status).toBe("duplicate");
    expect(await redis.get(SESSION_KEYS.taskAnswered(task.id))).toBe("sentinel");
  });

  it("atomically snapshots a verified session and runtime mapping, and refuses stale bindings", async () => {
    const { a, b } = names();
    const sid = randomUUID();
    const sessionKey = SESSION_KEYS.session(sid);
    const leaseKey = SESSION_KEYS.lease(sid);
    const mappingKey = SESSION_KEYS.runtimeMailbox("pi", randomUUID());
    const sessionsKey = SESSION_KEYS.agentSessions(a);
    const mappingValue = JSON.stringify({ agent: a, working_directory: "/example" });
    keys.push(sessionKey, leaseKey, mappingKey, sessionsKey);
    await redis.hset(sessionKey, "agent_name", a);
    await redis.hset(SESSION_KEYS.registry, a, "registered");
    await redis.hset(SESSION_KEYS.registry, b, '{"registered_at":"recipient-v1"}');
    await redis.sadd(sessionsKey, sid);
    await redis.set(leaseKey, "alive");
    await redis.set(mappingKey, mappingValue);
    const { store } = recorded();
    const identity = { sessionId: sid, runtimeMapping: { key: mappingKey, value: mappingValue } };
    const task = msg(a, b, "task", "verified");
    expect((await store.sendWithOutcome(task, 1, identity)).status).toBe("sent");
    expect(JSON.parse((await redis.get(SESSION_KEYS.taskLedger(task.id)))!)).toMatchObject({
      task_id: task.id, from: a, to: b, original_to: b, from_session_tag: sessionFingerprint(sid),
      to_registration_value: '{"registered_at":"recipient-v1"}',
      from_runtime_mapping_key: mappingKey, from_runtime_mapping_value: mappingValue,
    });
    await redis.hset(SESSION_KEYS.registry, b, '{"registered_at":"recipient-v2"}');
    expect(JSON.parse((await redis.get(SESSION_KEYS.taskLedger(task.id)))!).to_registration_value).toBe('{"registered_at":"recipient-v1"}');
    expect(await redis.ttl(SESSION_KEYS.taskLedger(task.id))).toBeGreaterThan(604800 - 60);
    expect((await redis.get(SESSION_KEYS.taskLedger(task.id)))!).not.toContain(sid);

    const stale = msg(a, b, "task", "stale");
    await redis.set(mappingKey, JSON.stringify({ agent: "replacement", working_directory: "/example" }));
    await expect(store.sendWithOutcome(stale, 1, identity)).rejects.toMatchObject({ code: "SESSION_UNAVAILABLE" });
    expect(await redis.llen(SESSION_KEYS.queue(b))).toBe(1);
    expect(await redis.exists(SESSION_KEYS.taskLedger(stale.id))).toBe(0);

    await redis.set(mappingKey, mappingValue);
    await redis.hset(sessionKey, "agent_name", "replacement");
    const rebound = msg(a, b, "task", "rebound");
    await expect(store.sendWithOutcome(rebound, 1, identity)).rejects.toMatchObject({ code: "SESSION_UNAVAILABLE" });
    expect(await redis.exists(SESSION_KEYS.taskLedger(rebound.id))).toBe(0);
    await redis.hset(sessionKey, "agent_name", a);

    const retryKey = `idem-${randomUUID()}`;
    keys.push(SESSION_KEYS.idempotencyFor(a, b, retryKey));
    const first = msg(a, b, "task", "before transition");
    expect((await store.sendIdempotent(first, a, retryKey, 1, identity)).status).toBe("sent");
    await redis.del(leaseKey);
    expect((await store.sendIdempotent(msg(a, b, "task", "retry", first.id), a, retryKey, 1, identity)).status).toBe("duplicate");
    expect(await redis.llen(SESSION_KEYS.queue(b))).toBe(2);
    await redis.hdel(SESSION_KEYS.registry, a, b);
  });
});
