/**
 * Session-cleanup ownership.
 *
 * The daemon's per-session RedisClient and the proxy's teardown must release
 * ONLY the registrations the connection actually holds:
 *
 *   - OWNED:    created by `register()` (or granted by a fenced continuity
 *               `adoptIdentity()`). Automatic teardown closes it: the agent goes
 *               offline and the name is free, while the mailbox is preserved.
 *   - BORROWED: resumed via `reconnectSession()` / `ensureSession()` with a
 *               caller-supplied session id. The registration belongs to whoever
 *               created it; teardown must close NOTHING and only stop refreshing.
 *   - owned A then borrowed B: A must not leak (it is ours) and B must not be
 *               closed (it is not).
 *
 * `registered` alone cannot answer this, because reconnectSession sets the name
 * and id from Redis. These are unit tests against the private test Redis; no live
 * session or supervision bus is touched.
 */
import { beforeEach, afterEach, describe, expect, it } from "vitest";
import { Redis } from "ioredis";
import { RedisClient } from "../src/mcp-server/redis-client.js";
import { testRedisUrl } from "./helpers/test-redis.js";
import { SESSION_KEYS } from "../src/core/keys.js";
import { flushTestKeys } from "./helpers/redis-test-utils.js";

const TEST_REDIS_URL = testRedisUrl();
let redis: Redis;

beforeEach(async () => {
  redis = new Redis(TEST_REDIS_URL, { maxRetriesPerRequest: 3 });
  await flushTestKeys(redis, TEST_REDIS_URL);
});
afterEach(async () => {
  await redis.quit().catch(() => {});
});

const clients: RedisClient[] = [];
function client(): RedisClient {
  const c = new RedisClient(null, TEST_REDIS_URL);
  clients.push(c);
  return c;
}
afterEach(async () => {
  for (const c of clients.splice(0)) await c.shutdown().catch(() => {});
});

// Key builders come from the single source of truth (src/core/keys.ts).
const heartbeatAlive = async (name: string) => (await redis.exists(SESSION_KEYS.heartbeat(name))) === 1;
const sessionExists = async (id: string) => (await redis.exists(SESSION_KEYS.session(id))) === 1;
const mailboxExists = async (name: string) =>
  (await redis.exists(SESSION_KEYS.mailboxMeta(name))) === 1 || (await redis.exists(SESSION_KEYS.queue(name))) === 1;

describe("session cleanup ownership", () => {
  it("OWNED: a registration this connection created is reported owned and is released on teardown", async () => {
    const owner = client();
    const reg = await owner.register("both", "own-a");
    expect(owner.registered).toBe(true);
    expect(owner.ownsRegistration, "a register() registration is owned").toBe(true);
    expect(await heartbeatAlive("own-a")).toBe(true);

    const released = await owner.releaseOwnedRegistration();
    expect(released).toBe("own-a");
    expect(await heartbeatAlive("own-a"), "offline immediately (name freed)").toBe(false);
    expect(await sessionExists(reg.session_id), "session record closed").toBe(false);
    expect(await mailboxExists("own-a"), "mailbox preserved").toBe(true);
    expect(owner.ownsRegistration).toBe(false);
  });

  it("BORROWED: a resumed caller-supplied session is NOT owned and teardown releases nothing", async () => {
    const holder = client();
    const reg = await holder.register("both", "borrow-a");

    // A second connection resumes the SAME session by id: it borrowed it.
    const borrower = client();
    await borrower.reconnectSession(reg.session_id);
    expect(borrower.registered, "registered is true for a borrowed session").toBe(true);
    expect(borrower.ownsRegistration, "but it is NOT owned").toBe(false);

    const released = await borrower.releaseOwnedRegistration();
    expect(released, "no registration released").toBeNull();
    expect(await sessionExists(reg.session_id), "the holder's session is intact").toBe(true);
    expect(await heartbeatAlive("borrow-a"), "the holder stays online").toBe(true);

    // The real owner can still close its own registration.
    expect(await holder.releaseOwnedRegistration()).toBe("borrow-a");
    expect(await heartbeatAlive("borrow-a")).toBe(false);
  });

  it("OWNED A then BORROWED B: teardown releases A (no leak) and leaves B alone", async () => {
    const holderB = client();
    const regB = await holderB.register("both", "mix-b");

    const mixed = client();
    const regA = await mixed.register("both", "mix-a"); // owned
    expect(mixed.ownsRegistration).toBe(true);
    await mixed.reconnectSession(regB.session_id); // now borrowed
    expect(mixed.ownsRegistration).toBe(false);

    const released = await mixed.releaseOwnedRegistration();
    expect(released, "the owned registration is released").toBe("mix-a");
    expect(await heartbeatAlive("mix-a"), "A is offline (not leaked)").toBe(false);
    expect(await sessionExists(regA.session_id), "A's session closed").toBe(false);

    expect(await heartbeatAlive("mix-b"), "B stays online: not ours to close").toBe(true);
    expect(await sessionExists(regB.session_id), "B's session intact").toBe(true);

    await holderB.releaseOwnedRegistration();
  });

  it("BORROWED only: teardown leaves the owner fully functional (name stays held, no reuse)", async () => {
    const holder = client();
    const reg = await holder.register("both", "keep-a");
    const borrower = client();
    await borrower.reconnectSession(reg.session_id);
    await borrower.releaseOwnedRegistration();
    await borrower.shutdown().catch(() => {});

    // The holder still owns the name: a third client cannot take it.
    const third = client();
    await expect(third.register("both", "keep-a")).rejects.toMatchObject({ code: "AGENT_NAME_HELD" });
    await third.shutdown().catch(() => {});
    expect(await holder.releaseOwnedRegistration()).toBe("keep-a");
  });

  it("NAME REUSE: after an owned release the same name is registrable at once", async () => {
    const first = client();
    await first.register("both", "reuse-a");
    expect(await first.releaseOwnedRegistration()).toBe("reuse-a");

    const second = client();
    const reg = await second.register("both", "reuse-a");
    expect(reg.name).toBe("reuse-a");
    expect(second.ownsRegistration).toBe(true);
    await second.releaseOwnedRegistration();
  });

  it("EXPLICIT close keeps baseline semantics: closeCurrentSession closes a borrowed session too", async () => {
    // Baseline behaviour is preserved for the explicit path; only AUTOMATIC
    // teardown is ownership-scoped. close_session must behave as it always has.
    const holder = client();
    const reg = await holder.register("both", "explicit-a");
    const borrower = client();
    await borrower.reconnectSession(reg.session_id);
    const closed = await borrower.closeCurrentSession();
    expect(closed).toBe("explicit-a");
    expect(await heartbeatAlive("explicit-a")).toBe(false);
  });

  it("a constructor name with no session is neither owned nor borrowed and releases nothing", async () => {
    const named = new RedisClient("preset-a", TEST_REDIS_URL);
    clients.push(named);
    expect(named.registered, "the name is set").toBe(true);
    expect(named.ownsRegistration).toBe(false);
    expect(await named.releaseOwnedRegistration()).toBeNull();
  });
});

describe("explicit close/unregister acts on the borrowed identity ONLY (A owned, B borrowed)", () => {
  const registryEntry = async (name: string) => redis.hget(SESSION_KEYS.registry, name);
  const queued = async (name: string) => redis.llen(SESSION_KEYS.queue(name));

  /** A owns registration A, then BORROWS another connection's session B. */
  async function ownedThenBorrowed(suffix: string) {
    const holder = client();
    const regB = await holder.register("both", `holder-b-${suffix}`);
    const mixed = client();
    const regA = await mixed.register("both", `owned-a-${suffix}`);
    // A has queued work, so "queue intact" is observable rather than assumed.
    // Planted directly: the assertion is about the queue surviving, not about
    // the send path (covered by the messaging suites).
    await redis.rpush(
      SESSION_KEYS.queue(`owned-a-${suffix}`),
      JSON.stringify({ id: `q-${suffix}`, from: "test", to: `owned-a-${suffix}`, type: "task", payload: { content: "for A" } }),
    );
    await mixed.reconnectSession(regB.session_id);
    expect(mixed.ownsRegistration, "the held identity is borrowed, A is merely owned").toBe(false);
    return { holder, regB, mixed, regA, ownedName: `owned-a-${suffix}` };
  }

  /**
   * A is untouched by an operation aimed at B: its session, registry entry and
   * queue survive. Liveness is deliberately NOT asserted: one connection has one
   * heartbeat, a rebind moves it to B, so A's 30 s TTL lapses on its own — which
   * is the documented behaviour, not a product failure to test for.
   */
  async function expectOwnedAStillRegistered(regA: { session_id: string }, ownedName: string) {
    expect(await sessionExists(regA.session_id), "A's session is untouched").toBe(true);
    expect(await registryEntry(ownedName), "A's registry entry intact").toBeTruthy();
    expect(await queued(ownedName), "A's queue is intact").toBe(1);
  }

  async function expectOwnedAAfterTeardown(regA: { session_id: string }, ownedName: string) {
    expect(await sessionExists(regA.session_id), "teardown closed A's session").toBe(false);
    expect(await heartbeatAlive(ownedName), "A is offline").toBe(false);
    expect(await mailboxExists(ownedName), "A's mailbox is retained").toBe(true);
    expect(await queued(ownedName), "and A's queue is retained (non-destructive)").toBe(1);
  }

  it("close_session on B closes B only, and teardown then releases A without destroying its mail", async () => {
    const { holder, regB, mixed, regA, ownedName } = await ownedThenBorrowed("close");

    expect(await mixed.closeCurrentSession(), "the close targets B").toBe("holder-b-close");

    // B closed, as baseline requires.
    expect(await sessionExists(regB.session_id)).toBe(false);
    expect(await heartbeatAlive("holder-b-close")).toBe(false);

    // A is UNTOUCHED by the explicit close, and still owned for teardown.
    await expectOwnedAStillRegistered(regA, ownedName);
    expect(mixed.ownsRegistration, "A's record is retained for teardown").toBe(true);

    // The transport teardown is what releases A, non-destructively.
    expect(await mixed.releaseOwnedRegistration()).toBe(ownedName);
    await expectOwnedAAfterTeardown(regA, ownedName);

    await holder.releaseOwnedRegistration();
  });

  it("unregister on B deletes B only, and teardown then releases A without destroying its mail", async () => {
    const { holder, regB, mixed, regA, ownedName } = await ownedThenBorrowed("unregister");

    await mixed.unregister();

    // B deleted (destructive for the targeted identity only).
    expect(await sessionExists(regB.session_id)).toBe(false);
    expect(await registryEntry("holder-b-unregister"), "B's registry entry deleted").toBeNull();
    expect(await queued("holder-b-unregister"), "B's queue deleted").toBe(0);

    // A untouched by unregister: nothing of A's is deleted.
    await expectOwnedAStillRegistered(regA, ownedName);
    expect(mixed.ownsRegistration, "A's record is retained for teardown").toBe(true);

    expect(await mixed.releaseOwnedRegistration()).toBe(ownedName);
    await expectOwnedAAfterTeardown(regA, ownedName);

    await holder.releaseOwnedRegistration();
  });

  it("a newer registration wins at teardown and the superseded one is released, not clobbered", async () => {
    const { holder, mixed, regA, ownedName } = await ownedThenBorrowed("rotate");
    await mixed.closeCurrentSession(); // B closed, A retained

    // A NEW registration supersedes the owned record. It must (a) become the one
    // teardown releases and (b) release the superseded A non-destructively, so A
    // cannot keep its lease pinned. Name+session matching keeps the two apart.
    const regC = await mixed.register("both", "newer-c");
    expect(await sessionExists(regA.session_id), "the superseded A session is closed").toBe(false);
    expect(await registryEntry(ownedName), "A's registry entry is kept").toBeTruthy();
    expect(await queued(ownedName), "A's queue is kept").toBe(1);

    expect(await mixed.releaseOwnedRegistration(), "teardown releases the NEWER registration").toBe("newer-c");
    expect(await sessionExists(regC.session_id), "the newer registration is closed").toBe(false);
    expect(await heartbeatAlive("newer-c")).toBe(false);
    // A is not released a second time: it is no longer tracked.
    expect(await mixed.releaseOwnedRegistration()).toBeNull();
    await holder.releaseOwnedRegistration();
  });

  it("registering again after a borrow releases the superseded owned registration non-destructively", async () => {
    // Owned A -> borrow B -> register C. Without the fix, register() overwrote the
    // owned record, so teardown never released A: its session kept refreshing and
    // the name stayed pinned until the lease TTL.
    const holder = client();
    const regB = await holder.register("both", "supersede-b");
    const mixed = client();
    const regA = await mixed.register("both", "supersede-a");
    await redis.rpush(SESSION_KEYS.queue("supersede-a"), JSON.stringify({ id: "q1", from: "t", to: "supersede-a", type: "task", payload: {} }));
    await mixed.reconnectSession(regB.session_id);
    expect(mixed.ownsRegistration).toBe(false);

    const regC = await mixed.register("both", "supersede-c");
    expect(mixed.ownsRegistration, "C is the current owned registration").toBe(true);

    // A is released by the register call itself: session closed, heartbeat gone...
    expect(await sessionExists(regA.session_id), "A's session is closed, not leaked").toBe(false);
    expect(await heartbeatAlive("supersede-a"), "A is offline").toBe(false);
    // ...and non-destructively: registry, mailbox and queued mail survive.
    expect(await registryEntry("supersede-a"), "A's registry entry kept").toBeTruthy();
    expect(await mailboxExists("supersede-a"), "A's mailbox kept").toBe(true);
    expect(await redis.llen(SESSION_KEYS.queue("supersede-a")), "A's queue kept").toBe(1);

    // Teardown then releases C, not A.
    expect(await mixed.releaseOwnedRegistration()).toBe("supersede-c");
    expect(await sessionExists(regC.session_id)).toBe(false);
    await holder.releaseOwnedRegistration();
  });

  it("does not delete a rotated name's heartbeat when the superseded record is released", async () => {
    // X registers A (S1) -> borrows B -> A is ROTATED to a new owner S2 -> X
    // registers C. Releasing X's stale A record must not delete heartbeat(A):
    // that key is the live owner's liveness, and a thin-client owner has nothing
    // else refreshing it.
    const holder = client();
    const regB = await holder.register("both", "rot-b");
    const x = client();
    const regA = await x.register("both", "rot-a");
    await x.reconnectSession(regB.session_id);

    // Simulate the rotation with a task-local fixture: a second live session owns
    // the same name and has just refreshed the shared heartbeat.
    await redis.sadd(SESSION_KEYS.agentSessions("rot-a"), "rotated-successor-session");
    await redis.set(SESSION_KEYS.heartbeat("rot-a"), "alive", "EX", 30);

    await x.register("both", "rot-c");

    expect(await x.ownsRegistration, "C is now the owned registration").toBe(true);
    expect(await heartbeatAlive("rot-a"), "the rotated owner's heartbeat SURVIVES").toBe(true);
    expect(
      await redis.sismember(SESSION_KEYS.agentSessions("rot-a"), "rotated-successor-session"),
      "and its membership is untouched",
    ).toBe(1);
    expect(await sessionExists(regA.session_id), "X's own stale session is closed").toBe(false);

    // Teardown must be equally careful: releasing C leaves A's heartbeat alone.
    await x.releaseOwnedRegistration();
    expect(await heartbeatAlive("rot-a"), "teardown does not touch the rotated name").toBe(true);
    await redis.srem(SESSION_KEYS.agentSessions("rot-a"), "rotated-successor-session");
    await holder.releaseOwnedRegistration();
  });

  describe("retained same-name sessions", () => {
    const registryEntry = async (name: string) => redis.hget(SESSION_KEYS.registry, name);
    const queued = async (name: string) => redis.llen(SESSION_KEYS.queue(name));

    /** Register the same name twice on one connection: S1 retained, S2 current. */
    async function reRegistered(name: string) {
      const c = client();
      const first = await c.register("both", name);
      const second = await c.register("both", name);
      return { c, first, second };
    }

    it("keeps the earlier session alive after re-registration (established contract)", async () => {
      const { c, first, second } = await reRegistered("same-keep");
      expect(first.session_id).not.toBe(second.session_id);
      expect(await sessionExists(first.session_id), "S1 survives re-registration").toBe(true);
      expect(await redis.sismember(SESSION_KEYS.agentSessions("same-keep"), first.session_id)).toBe(1);
      expect(await redis.sismember(SESSION_KEYS.agentSessions("same-keep"), second.session_id)).toBe(1);
      await c.releaseOwnedRegistration();
    });

    it("teardown releases the retained session too, so the name is freed immediately", async () => {
      const { c, first, second } = await reRegistered("same-teardown");
      expect(await c.releaseOwnedRegistration()).toBe("same-teardown");

      // Both sessions closed: no stale member can block the heartbeat delete.
      expect(await sessionExists(second.session_id), "the current session is closed").toBe(false);
      expect(await sessionExists(first.session_id), "the retained session is released, not leaked").toBe(false);
      expect(await redis.exists(SESSION_KEYS.agentSessions("same-teardown"))).toBe(0);
      // The name is freed NOW rather than after the 30 s heartbeat TTL.
      expect(await heartbeatAlive("same-teardown"), "heartbeat deleted immediately").toBe(false);
      expect(await registryEntry("same-teardown"), "registry entry kept (non-destructive)").toBeTruthy();
      expect(await mailboxExists("same-teardown"), "mailbox kept").toBe(true);
    });

    it("an explicit close releases the retained session as well", async () => {
      const { c, first, second } = await reRegistered("same-close");
      expect(await c.closeCurrentSession()).toBe("same-close");
      expect(await sessionExists(second.session_id)).toBe(false);
      expect(await sessionExists(first.session_id), "no retained session left behind").toBe(false);
      expect(await heartbeatAlive("same-close"), "name freed immediately").toBe(false);
      expect(await mailboxExists("same-close"), "mailbox kept").toBe(true);
    });

    it("unregister deletes the retained session's record too", async () => {
      const { c, first, second } = await reRegistered("same-unregister");
      await redis.rpush(SESSION_KEYS.queue("same-unregister"), JSON.stringify({ id: "q", from: "t", to: "same-unregister", type: "task", payload: {} }));
      await c.unregister();
      expect(await sessionExists(second.session_id)).toBe(false);
      expect(await sessionExists(first.session_id), "retained session record deleted").toBe(false);
      expect(await registryEntry("same-unregister")).toBeNull();
      expect(await queued("same-unregister")).toBe(0);
    });

    it("fenced: a retained id handed to another agent is NOT closed", async () => {
      const { c, first } = await reRegistered("same-fence");
      // Simulate the id being recycled/handed over: its record no longer names us.
      await redis.hset(SESSION_KEYS.session(first.session_id), "agent_name", "someone-else");
      await c.releaseOwnedRegistration();
      expect(await sessionExists(first.session_id), "a successor's session is left alone").toBe(true);
      await c.closeCurrentSession().catch(() => {});
    });
  });
});
