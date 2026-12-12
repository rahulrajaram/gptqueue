import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { Redis } from "ioredis";
import { testRedisUrl } from "./helpers/test-redis.js";
import { flushTestKeys } from "./helpers/redis-test-utils.js";
import { SESSION_KEYS } from "../src/core/keys.js";
import { applyExactRetirement, planExactRetirement, preflightExactRetirement, undoExactRetirement } from "../src/core/exact-retirement.js";
import type { ExactRetirementPlan } from "../src/core/exact-retirement.js";
import { SessionStore } from "../src/core/session-store.js";
import { MailboxStore } from "../src/core/mailbox-store.js";

const url = testRedisUrl();
const readyPlan = async (redis: Redis, plan: ExactRetirementPlan): Promise<ExactRetirementPlan> => {
  const result = await preflightExactRetirement(redis, plan);
  expect(result).toMatch(/^ready:[0-9a-f]{40}$/u);
  return { ...plan, state: result.slice(6) };
};
describe("exact reversible mailbox retirement", () => {
  let redis: Redis;
  beforeEach(async () => { redis = new Redis(url); await flushTestKeys(redis, url); });
  afterEach(async () => { await flushTestKeys(redis, url); await redis.quit(); });

  it("preflights, retires, refuses a near-name mutation, and restores exact history", async () => {
    const name = `claude-retired-${Date.now()}`;
    const near = `${name}-near`;
    const raw = JSON.stringify({ name, role: "both", registered_at: "2026-01-01T00:00:00.000Z", legacy: { keep: true } });
    const nearRaw = JSON.stringify({ name: near, role: "both" });
    await redis.hset(SESSION_KEYS.registry, name, raw, near, nearRaw);
    await redis.sadd(SESSION_KEYS.agentSessions(name), "legacy-session");
    await redis.hset(SESSION_KEYS.session("legacy-session"), "agent_name", name, "created_at", "2026-01-01T00:00:00.000Z");
    await redis.xadd(SESSION_KEYS.inboxTrace(name), "*", "event", "history", "correlation", "kept");
    await redis.set(SESSION_KEYS.forward(`unrelated-${name}`), `to:${near}`);
    const plan = await readyPlan(redis, (await planExactRetirement(redis, name))!);
    expect(await redis.hget(SESSION_KEYS.registry, name)).toBe(raw);
    expect(await applyExactRetirement(redis, plan)).toBe("applied");
    const sessions = new SessionStore(redis);
    await expect(sessions.createSession(name, "both")).rejects.toMatchObject({ code: "AGENT_NAME_RETIRED" });
    await expect(sessions.publishRegistration(name, "new-owner")).rejects.toMatchObject({ code: "AGENT_NAME_RETIRED" });
    expect(await sessions.undoRegistryWrite({ agent_name: name, written: raw })).toBe(false);
    expect(await redis.hget(SESSION_KEYS.registry, name)).toBeNull();
    expect(await redis.hget(SESSION_KEYS.registry, near)).toBe(nearRaw);
    expect(await redis.get(SESSION_KEYS.forward(name)).then(v => v)).toBe("retired");
    expect(await undoExactRetirement(redis, plan)).toBe("restored");
    expect(await redis.hget(SESSION_KEYS.registry, name)).toBe(raw);
    expect(await redis.hget(SESSION_KEYS.registry, near)).toBe(nearRaw);
    expect(await redis.get(SESSION_KEYS.forward(`unrelated-${name}`))).toBe(`to:${near}`);
    expect(await redis.xrange(SESSION_KEYS.inboxTrace(name), "-", "+")).toHaveLength(1);
    expect(await redis.hget(SESSION_KEYS.session("legacy-session"), "agent_name")).toBe(name);
  });

  it("blocks non-empty mailbox state, stale generations and reverse routes", async () => {
    const name = `claude-occupied-${Date.now()}`;
    await redis.hset(SESSION_KEYS.registry, name, JSON.stringify({ name, role: "both", registered_at: "old" }));
    await redis.rpush(SESSION_KEYS.queue(name), "pending");
    const plan = (await planExactRetirement(redis, name))!;
    expect(await preflightExactRetirement(redis, plan)).toBe("mail_waiting");
    await redis.del(SESSION_KEYS.queue(name));
    await redis.set(SESSION_KEYS.forward(`reverse-${name}`), `to:${name}`);
    expect(await preflightExactRetirement(redis, plan)).toBe("reverse_route_reference");
    await redis.del(SESSION_KEYS.forward(`reverse-${name}`));
    await redis.hset(SESSION_KEYS.registry, name, JSON.stringify({ name, role: "changed" }));
    expect(await applyExactRetirement(redis, { ...plan, state: "0".repeat(40) })).toBe("generation_changed");
  });

  it("fails closed on changed retirement state during undo", async () => {
    const name = `claude-undo-${Date.now()}`;
    const raw = JSON.stringify({ name, role: "both" });
    await redis.hset(SESSION_KEYS.registry, name, raw);
    const plan = await readyPlan(redis, (await planExactRetirement(redis, name))!);
    expect(await applyExactRetirement(redis, plan)).toBe("applied");
    await redis.set(SESSION_KEYS.forward(name), "to:another");
    expect(await undoExactRetirement(redis, plan)).toBe("retirement_changed");
    expect(await redis.hget(SESSION_KEYS.registry, name)).toBeNull();
  });

  it("blocks an incoming outstanding obligation and a send that arrives after preflight", async () => {
    const name = `claude-race-${Date.now()}`;
    await redis.hset(SESSION_KEYS.registry, name, JSON.stringify({ name, role: "both" }));
    const plan = (await planExactRetirement(redis, name))!;
    await redis.set(SESSION_KEYS.outstanding("neighbor", "task-1"), name);
    expect(await preflightExactRetirement(redis, plan)).toBe("incoming_outstanding");
    await redis.del(SESSION_KEYS.outstanding("neighbor", "task-1"));
    const ready = await readyPlan(redis, plan);
    await redis.rpush(SESSION_KEYS.queue(name), "arrived-after-preflight");
    expect(await applyExactRetirement(redis, ready)).toBe("mail_waiting");
    expect(await redis.hget(SESSION_KEYS.registry, name)).not.toBeNull();
  });

  it("checks the audit stream before any apply or restore mutation", async () => {
    const name = `claude-audit-${Date.now()}`;
    const raw = JSON.stringify({ name, role: "both" });
    await redis.hset(SESSION_KEYS.registry, name, raw);
    const plan = (await planExactRetirement(redis, name))!;
    await redis.set(SESSION_KEYS.identityAudit, "wrong type");
    expect(await applyExactRetirement(redis, { ...plan, state: "0".repeat(40) })).toBe("unexpected_key_type");
    expect(await redis.hget(SESSION_KEYS.registry, name)).toBe(raw);
    expect(await redis.exists(SESSION_KEYS.retired(name))).toBe(0);
    await redis.del(SESSION_KEYS.identityAudit);
    const ready = await readyPlan(redis, plan);
    expect(await applyExactRetirement(redis, ready)).toBe("applied");
    await redis.set(SESSION_KEYS.identityAudit, "wrong type");
    expect(await undoExactRetirement(redis, plan)).toBe("unexpected_key_type");
    expect(await redis.hget(SESSION_KEYS.registry, name)).toBeNull();
    expect(await redis.exists(SESSION_KEYS.retired(name))).toBe(1);
  });

  it("refuses an exact reverse reference and allows a near-name target", async () => {
    const name = `claude-route-${Date.now()}`;
    await redis.hset(SESSION_KEYS.registry, name, JSON.stringify({ name }));
    const plan = (await planExactRetirement(redis, name))!;
    await redis.set(SESSION_KEYS.forward("prior"), `to:${name}-near`);
    await readyPlan(redis, plan);
    await redis.set(SESSION_KEYS.forward("prior"), `to:${name}`);
    expect(await preflightExactRetirement(redis, plan)).toBe("reverse_route_reference");
  });

  it("rejects an already resolved send after apply and refuses undo after history changes", async () => {
    const name = `claude-delivery-${Date.now()}`;
    await redis.hset(SESSION_KEYS.registry, name, JSON.stringify({ name }));
    const plan = await readyPlan(redis, (await planExactRetirement(redis, name))!);
    const subscriber = new Redis(url);
    try {
      const mailbox = new MailboxStore(redis, subscriber, 10);
      const resolved = { id: "resolved-before-apply", from: "neighbor", to: name, timestamp: new Date().toISOString(), type: "task" as const, payload: { content: "test" } };
      expect(await applyExactRetirement(redis, plan)).toBe("applied");
      await expect(mailbox.send(resolved)).rejects.toMatchObject({ code: "RECIPIENT_RETIRED" });
      expect(await redis.llen(SESSION_KEYS.queue(name))).toBe(0);
      await redis.xadd(SESSION_KEYS.inboxTrace(name), "*", "event", "late-history");
      expect(await undoExactRetirement(redis, plan)).toBe("state_changed");
      expect(await redis.hget(SESSION_KEYS.registry, name)).toBeNull();
    } finally { await subscriber.quit(); }
  });

  it("refuses undo when a new registration appears", async () => {
    const name = `claude-reregister-${Date.now()}`;
    const raw = JSON.stringify({ name, role: "both" });
    await redis.hset(SESSION_KEYS.registry, name, raw);
    const plan = await readyPlan(redis, (await planExactRetirement(redis, name))!);
    expect(await applyExactRetirement(redis, plan)).toBe("applied");
    await redis.hset(SESSION_KEYS.registry, name, "new-owner");
    expect(await undoExactRetirement(redis, plan)).toBe("state_changed");
    expect(await redis.hget(SESSION_KEYS.registry, name)).toBe("new-owner");
  });

  it("requires the preflight state generation before apply", async () => {
    const name = `claude-state-${Date.now()}`;
    const raw = JSON.stringify({ name });
    await redis.hset(SESSION_KEYS.registry, name, raw);
    const plan = await readyPlan(redis, (await planExactRetirement(redis, name))!);
    await redis.xadd(SESSION_KEYS.inboxTrace(name), "*", "event", "changed-after-preflight");
    expect(await applyExactRetirement(redis, plan)).toBe("state_changed");
    expect(await redis.hget(SESSION_KEYS.registry, name)).toBe(raw);
    expect(await redis.exists(SESSION_KEYS.retired(name))).toBe(0);
  });
});
