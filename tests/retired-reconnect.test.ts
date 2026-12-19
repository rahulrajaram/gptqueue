/**
 * An explicitly retired name (core/exact-retirement.ts) must not be made live
 * again by any resume path: a reconnect by session_id, the borrowed reconnect
 * (ensureSession) a daemon or HTTP client makes, the heartbeat or lease
 * refresh of a process that stalled through the retirement, or a runtime
 * binding. Each refusal writes nothing, so the retirement stays exactly
 * undoable, and after the undo a reconnect works again.
 * Private test Redis only (tests/helpers/test-redis.ts).
 */
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { Redis } from "ioredis";
import { testRedisUrl } from "./helpers/test-redis.js";
import { flushTestKeys } from "./helpers/redis-test-utils.js";
import { SESSION_KEYS } from "../src/core/keys.js";
import { applyExactRetirement, planExactRetirement, preflightExactRetirement, undoExactRetirement } from "../src/core/exact-retirement.js";
import type { ExactRetirementPlan } from "../src/core/exact-retirement.js";
import { RedisClient } from "../src/mcp-server/redis-client.js";
import { ActivationStore } from "../src/registered-shell/activation-store.js";

const url = testRedisUrl();
let redis: Redis;
const clients: RedisClient[] = [];
const client = (): RedisClient => {
  const c = new RedisClient(null, url);
  clients.push(c);
  return c;
};

beforeEach(async () => { redis = new Redis(url); await flushTestKeys(redis, url); });
afterEach(async () => {
  for (const c of clients.splice(0)) await c.shutdown().catch(() => undefined);
  await flushTestKeys(redis, url);
  await redis.quit();
});

const settle = () => new Promise((resolve) => setTimeout(resolve, 150));

/** A registered, offline name with one session record, then retired exactly. */
async function retiredName(label: string): Promise<{ name: string; sid: string; plan: ExactRetirementPlan }> {
  const name = `retired-${label}-${Date.now()}`;
  const sid = `sid-${label}-${Date.now()}`;
  await redis.hset(SESSION_KEYS.registry, name, JSON.stringify({ name, role: "both", registered_at: "2026-01-01T00:00:00.000Z" }));
  await redis.sadd(SESSION_KEYS.agentSessions(name), sid);
  await redis.hset(SESSION_KEYS.session(sid), "session_id", sid, "agent_name", name, "role", "both",
    "created_at", "2026-01-01T00:00:00.000Z", "last_seen", "2026-01-01T00:00:00.000Z");
  const plan = (await planExactRetirement(redis, name))!;
  const ready = await preflightExactRetirement(redis, plan);
  expect(ready).toMatch(/^ready:/u);
  const readyPlan = { ...plan, state: ready.slice(6) };
  expect(await applyExactRetirement(redis, readyPlan)).toBe("applied");
  return { name, sid, plan: readyPlan };
}

/** A process that registered `name` and then stalled (timers stopped, liveness lapsed) while the name was retired. */
async function stalledThenRetired(holder: RedisClient, name: string): Promise<{ sid: string; plan: ExactRetirementPlan }> {
  const { session_id: sid } = await holder.register("both", name);
  holder.stopBackgroundRefresh();
  await settle(); // let the in-flight first lease renewal and beat land before they lapse
  await redis.del(SESSION_KEYS.lease(sid), SESSION_KEYS.heartbeat(name));
  const plan = (await planExactRetirement(redis, name))!;
  const ready = await preflightExactRetirement(redis, plan);
  expect(ready).toMatch(/^ready:/u);
  const readyPlan = { ...plan, state: ready.slice(6) };
  expect(await applyExactRetirement(redis, readyPlan)).toBe("applied");
  return { sid, plan: readyPlan };
}

/** Every key a resume could write, as raw bytes, to prove a refusal wrote nothing. */
const liveness = async (name: string, sid: string) => ({
  session: await redis.dumpBuffer(SESSION_KEYS.session(sid)),
  members: (await redis.smembers(SESSION_KEYS.agentSessions(name))).sort(),
  lease: await redis.exists(SESSION_KEYS.lease(sid)),
  heartbeat: await redis.exists(SESSION_KEYS.heartbeat(name)),
  binding: await redis.exists(SESSION_KEYS.runtimeBinding(name)),
});

describe("a retired name cannot be resumed", () => {
  it("refuses a borrowed reconnect (ensureSession) and writes nothing", async () => {
    const { name, sid, plan } = await retiredName("borrowed");
    const before = await liveness(name, sid);
    const borrower = client();
    await expect(borrower.ensureSession(sid)).rejects.toMatchObject({ code: "AGENT_NAME_RETIRED", details: { name } });
    expect(borrower.registered).toBe(false);
    expect(borrower.sessionId).toBeNull();
    await settle();
    expect(await liveness(name, sid)).toEqual(before);
    expect(before.lease).toBe(0);
    expect(before.heartbeat).toBe(0);
    expect(await undoExactRetirement(redis, plan)).toBe("restored");
  });

  it("refuses a reconnect by session_id and writes nothing", async () => {
    const { name, sid, plan } = await retiredName("by-id");
    const before = await liveness(name, sid);
    const resumer = client();
    await expect(resumer.reconnectSession(sid)).rejects.toMatchObject({ code: "AGENT_NAME_RETIRED" });
    expect(resumer.registered).toBe(false);
    await settle();
    expect(await liveness(name, sid)).toEqual(before);
    expect(await undoExactRetirement(redis, plan)).toBe("restored");
  });

  it("a process that stalled through the retirement cannot revive it by heartbeat or lease refresh", async () => {
    const name = `retired-stalled-${Date.now()}`;
    const holder = client();
    const { sid, plan: readyPlan } = await stalledThenRetired(holder, name);
    const before = await liveness(name, sid);

    // The stalled process wakes: its heartbeat beat and lease renewal both run.
    (holder as unknown as { startHeartbeat(): void }).startHeartbeat();
    expect(await holder.sessions.refreshLease(sid)).toBe(false);
    expect(await holder.sessions.pruneExpiredSessions(name)).toBe(0);
    holder.sessions.startLeaseRefresh(sid);
    await settle();
    expect(await liveness(name, sid)).toEqual(before);
    expect(before.heartbeat).toBe(0);
    expect(before.lease).toBe(0);
    holder.stopBackgroundRefresh();
    // Nothing moved, so the exact undo still holds.
    expect(await undoExactRetirement(redis, readyPlan)).toBe("restored");
  });

  it("refuses a cached ensureSession on a client that already holds the session", async () => {
    const name = `retired-cached-${Date.now()}`;
    const holder = client();
    const { sid, plan } = await stalledThenRetired(holder, name);
    expect(holder.sessionId).toBe(sid);
    const before = await liveness(name, sid);
    await expect(holder.ensureSession(sid)).rejects.toMatchObject({ code: "AGENT_NAME_RETIRED", details: { name } });
    await settle();
    expect(await liveness(name, sid)).toEqual(before);
    expect(await undoExactRetirement(redis, plan)).toBe("restored");
    // Restored: the same cached binding is accepted again.
    await expect(holder.ensureSession(sid)).resolves.toBeUndefined();
  });

  it.each([
    ["closeCurrentSession (close_session, HTTP onclose)", (c: RedisClient) => c.closeCurrentSession()],
    ["releaseOwnedRegistration (teardown, agy shutdown)", (c: RedisClient) => c.releaseOwnedRegistration()],
  ] as const)("a stalled holder's %s keeps the retirement exactly undoable", async (_label, close) => {
    const name = `retired-close-${Date.now()}`;
    const holder = client();
    const { sid, plan } = await stalledThenRetired(holder, name);
    const before = await liveness(name, sid);
    await close(holder);
    expect(holder.registered).toBe(false);
    expect(await liveness(name, sid)).toEqual(before);
    expect(await undoExactRetirement(redis, plan)).toBe("restored");
    expect(await redis.hget(SESSION_KEYS.session(sid), "agent_name")).toBe(name);
  });

  it("refuses a stalled holder's rename away from the retired name, moving nothing", async () => {
    const name = `retired-rename-${Date.now()}`;
    const holder = client();
    const { sid, plan } = await stalledThenRetired(holder, name);
    const before = await liveness(name, sid);
    const meta = await redis.dumpBuffer(SESSION_KEYS.mailboxMeta(name));
    await expect(holder.register("both", `${name}-new`)).rejects.toMatchObject({ code: "AGENT_NAME_RETIRED" });
    expect(await redis.hexists(SESSION_KEYS.registry, `${name}-new`)).toBe(0);
    await settle();
    expect(await liveness(name, sid)).toEqual(before);
    expect(await redis.dumpBuffer(SESSION_KEYS.mailboxMeta(name))).toEqual(meta);
    expect(await undoExactRetirement(redis, plan)).toBe("restored");
  });

  it("a stalled holder cannot re-register its retired name (same-name control)", async () => {
    const name = `retired-same-${Date.now()}`;
    const holder = client();
    const { sid, plan } = await stalledThenRetired(holder, name);
    const before = await liveness(name, sid);
    await expect(holder.register("both", name)).rejects.toMatchObject({ code: "AGENT_NAME_RETIRED" });
    expect(await liveness(name, sid)).toEqual(before);
    expect(await undoExactRetirement(redis, plan)).toBe("restored");
  });

  /** Retire `name` exactly, now; returns the applied plan. */
  const retireNow = async (name: string): Promise<ExactRetirementPlan> => {
    const plan = (await planExactRetirement(redis, name))!;
    const ready = await preflightExactRetirement(redis, plan);
    expect(ready).toMatch(/^ready:/u);
    const readyPlan = { ...plan, state: ready.slice(6) };
    expect(await applyExactRetirement(redis, readyPlan)).toBe("applied");
    return readyPlan;
  };

  /** A holder of `name` whose liveness lapsed, so the name is retirable mid-rename. */
  const lapsedHolder = async (name: string) => {
    const holder = client();
    const { session_id: sid } = await holder.register("both", name);
    holder.stopBackgroundRefresh();
    await settle();
    await redis.del(SESSION_KEYS.lease(sid), SESSION_KEYS.heartbeat(name));
    return { holder, sid, store: holder["sessionStore"] };
  };

  it("a retirement between the rename check and the migration refuses the rename and preserves undo", async () => {
    const name = `retired-mid-rename-${Date.now()}`;
    const { holder, sid, store } = await lapsedHolder(name);
    const live = store.liveSessionsExcept.bind(store);
    let plan: ExactRetirementPlan | undefined;
    let before: Awaited<ReturnType<typeof liveness>> | undefined;
    let meta: Buffer | null = null;
    store.liveSessionsExcept = async (...args) => {
      plan = await retireNow(name);
      before = await liveness(name, sid);
      meta = await redis.dumpBuffer(SESSION_KEYS.mailboxMeta(name));
      return live(...args);
    };
    await expect(holder.register("both", `${name}-new`)).rejects.toMatchObject({ code: "AGENT_NAME_RETIRED", details: { name } });
    expect(await redis.hexists(SESSION_KEYS.registry, `${name}-new`)).toBe(0);
    expect(await redis.scard(SESSION_KEYS.agentSessions(`${name}-new`))).toBe(0);
    await settle();
    expect(await liveness(name, sid)).toEqual(before);
    expect(await redis.dumpBuffer(SESSION_KEYS.mailboxMeta(name))).toEqual(meta);
    expect(await undoExactRetirement(redis, plan!)).toBe("restored");
  });

  it("a retirement between the migration and the old-name cleanup keeps every snapshot record", async () => {
    const name = `retired-cleanup-${Date.now()}`;
    const { holder, sid, store } = await lapsedHolder(name);
    const close = store.closeSession.bind(store);
    let plan: ExactRetirementPlan | undefined;
    let before: Awaited<ReturnType<typeof liveness>> | undefined;
    let meta: Buffer | null = null;
    store.closeSession = async (target) => {
      if (target === sid && plan === undefined) {
        plan = await retireNow(name);
        before = await liveness(name, sid);
        meta = await redis.dumpBuffer(SESSION_KEYS.mailboxMeta(name));
      }
      return close(target);
    };
    // The mailbox already moved, so the rename itself completes.
    await expect(holder.register("both", `${name}-new`)).resolves.toMatchObject({ name: `${name}-new` });
    expect(plan).toBeDefined();
    expect(await liveness(name, sid)).toEqual(before);
    expect(meta).not.toBeNull();
    expect(await redis.dumpBuffer(SESSION_KEYS.mailboxMeta(name))).toEqual(meta);
    expect(await undoExactRetirement(redis, plan!)).toBe("restored");
    expect(await redis.hget(SESSION_KEYS.session(sid), "agent_name")).toBe(name);
  });

  it("refuses a registered-shell runtime binding, and a lapsed one is not re-acquired", async () => {
    const { name, sid, plan } = await retiredName("binding");
    const before = await liveness(name, sid);
    const store = new ActivationStore(redis, name);
    const binding = { client: "codex", runtime_id: "rt-1", working_directory: "/tmp" } as never;
    await expect(store.attach(binding)).rejects.toMatchObject({ code: "AGENT_NAME_RETIRED" });
    expect(await store.renew()).toBe("lost");
    expect(await liveness(name, sid)).toEqual(before);
    expect(await undoExactRetirement(redis, plan)).toBe("restored");
  });

  it("is reversible: after undo-retirement a reconnect by session_id succeeds and goes live", async () => {
    const { name, sid, plan } = await retiredName("undo");
    const first = client();
    await expect(first.reconnectSession(sid)).rejects.toMatchObject({ code: "AGENT_NAME_RETIRED" });
    expect(await undoExactRetirement(redis, plan)).toBe("restored");

    const resumer = client();
    expect(await resumer.reconnectSession(sid)).toBe(name);
    expect(resumer.agentName).toBe(name);
    expect(resumer.ownsRegistration).toBe(false);
    await settle();
    expect(await redis.exists(SESSION_KEYS.heartbeat(name))).toBe(1);
    expect(await redis.exists(SESSION_KEYS.lease(sid))).toBe(1);
    expect(await redis.sismember(SESSION_KEYS.agentSessions(name), sid)).toBe(1);
  });
});
