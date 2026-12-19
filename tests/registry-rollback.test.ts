/**
 * Rename-rollback bookkeeping for the agent registry (R2 redesign).
 *
 * A rename publishes its destination's registry entry before migrating the
 * mailbox, and undoes that write if the migration fails. Registry values are
 * exactly what JavaScript wrote (JSON.stringify, never decoded in Lua); the
 * rollback state lives in two side hashes (SESSION_KEYS.registryPending and
 * registryRestore) that no public reader touches. These tests pin:
 *   - the R2 regression: metadata Lua cjson cannot decode (an unpaired
 *     surrogate) registers exactly as before, and a failing registry step
 *     leaves no orphaned session;
 *   - every interleaving of 2 and 3 overlapping failed renames, over a free
 *     name, a completed offline registration and a completed online owner;
 *   - a successful rename or registration overlapping failed attempts;
 *   - that no public reader returns the side hashes' data;
 *   - ID-5: a provisional registration's runtime evidence lives only in its
 *     pending side key, so failed attempts never alter a completed owner's
 *     runtime proof or continuity value, and tasks ledger that evidence only
 *     while it matches the exact current registration.
 */
import { testRedisUrl } from "./helpers/test-redis.js";
import { describe, it, expect, beforeEach, afterEach } from "vitest";
import { Redis } from "ioredis";
import { readdirSync, readFileSync, statSync } from "node:fs";
import { join } from "node:path";
import { randomUUID } from "node:crypto";
import { fileURLToPath } from "node:url";
import { flushTestKeys } from "./helpers/redis-test-utils.js";
import { MailboxStore, replierContinuity } from "../src/core/mailbox-store.js";
import type { QueueMessage } from "../src/mcp-server/types.js";
import { RedisClient } from "../src/mcp-server/redis-client.js";
import { AgentDiagnostics } from "../src/core/agent-diagnostics.js";
import { listAgents } from "../src/mcp-server/tools/list-agents.js";
import { SESSION_KEYS } from "../src/core/keys.js";
import { continuityRecord, type RuntimeContinuityIdentity } from "../src/core/runtime-continuity.js";
import { sendMessage, sendMessageSchema } from "../src/mcp-server/tools/send-message.js";

const TEST_REDIS_URL = testRedisUrl();
const N = "shared-new";

type Gate = Readonly<{
  start: () => Promise<{ attempt: Promise<unknown> }>;
  release: () => void;
}>;

/**
 * Register `who` under `oldName`, then make its rename onto N stop at the
 * migration step until released. A failing gate rejects there (driving the
 * rollback); a succeeding one runs the real migration.
 */
const gatedRename = async (
  who: RedisClient,
  oldName: string,
  outcome: "fail" | "succeed" = "fail",
  shared = true
): Promise<Gate> => {
  await who.register("both", oldName, oldName);
  const internals = who as unknown as { mailbox: MailboxStore };
  const realMigrate = internals.mailbox.migrateMessages.bind(internals.mailbox);
  let reached!: () => void;
  let release!: () => void;
  const atMigration = new Promise<void>((r) => { reached = r; });
  const released = new Promise<void>((r) => { release = r; });
  internals.mailbox.migrateMessages = (async (...args: Parameters<MailboxStore["migrateMessages"]>) => {
    reached();
    await released;
    if (outcome === "fail") throw new Error("migration failed");
    return realMigrate(...args);
  }) as MailboxStore["migrateMessages"];
  return {
    start: async () => {
      // Overlapping attempts onto one name model the opt-in shared policy;
      // exclusive names (D2) are pinned in their own tests below.
      const attempt = who.register("both", N, `${oldName} attempt`, undefined, { shared });
      attempt.catch(() => {});
      // An attempt refused before migration must fail the test, not hang it.
      await Promise.race([atMigration, attempt.then(() => { throw new Error("attempt finished before migration"); })]);
      return { attempt }; // wrapped: an async function would flatten it
    },
    release,
  };
};

type Step = Readonly<{ kind: "write" | "undo"; attempt: number }>;

/** Every order of k attempts' write and undo events with each write before its undo. */
const interleavings = (k: number): Step[][] => {
  const out: Step[][] = [];
  const walk = (states: number[], path: Step[]) => {
    if (states.every((s) => s === 2)) { out.push(path); return; }
    states.forEach((s, i) => {
      if (s === 2) return;
      const next = [...states];
      next[i] = s + 1;
      walk(next, [...path, { kind: s === 0 ? "write" : "undo", attempt: i }]);
    });
  };
  walk(Array(k).fill(0), []);
  return out;
};

/** Session ids whose record names `agent`, from a scan of this test db. */
const sessionsOf = async (redis: Redis, agent: string): Promise<string[]> => {
  const ids: string[] = [];
  let cursor = "0";
  do {
    const [next, keys] = await redis.scan(cursor, "MATCH", "gptq:session:*", "COUNT", 500);
    cursor = next;
    for (const key of keys) {
      if ((await redis.hget(key, "agent_name")) === agent) ids.push(key.slice("gptq:session:".length));
    }
  } while (cursor !== "0");
  return ids.sort();
};

const sideState = async (redis: Redis, name: string) => ({
  pending: await redis.hget(SESSION_KEYS.registryPending, name),
  restore: await redis.hget(SESSION_KEYS.registryRestore, name),
});

const initialStates = ["free", "completed offline", "completed online"] as const;
type InitialState = (typeof initialStates)[number];

describe("registry rollback bookkeeping (R2)", () => {
  let redis: Redis;
  const live: RedisClient[] = [];
  const tracked = () => {
    const c = new RedisClient(null, TEST_REDIS_URL);
    live.push(c);
    return c;
  };
  const shutdownAll = async () => {
    for (const c of live.splice(0)) await c.shutdown();
  };

  beforeEach(async () => {
    redis = new Redis(TEST_REDIS_URL, { maxRetriesPerRequest: 3 });
    await flushTestKeys(redis, TEST_REDIS_URL);
  });

  afterEach(async () => {
    await shutdownAll();
    await flushTestKeys(redis, TEST_REDIS_URL);
    await redis.quit();
  });

  /** Set up N in `state`; returns the owner's live session id, if any. */
  const prepare = async (state: InitialState): Promise<string | null> => {
    if (state === "free") return null;
    const owner = tracked();
    const { session_id } = await owner.register("both", N, "existing owner", undefined, { shared: true });
    if (state === "completed online") return session_id;
    await owner.closeCurrentSession();
    return null;
  };

  it("re-registering with a description Lua cjson cannot decode stores the baseline value (R2)", async () => {
    const client = tracked();
    const first = await client.register("both", N, "ok");
    const surrogate = "\uD800";

    const second = await client.register("both", N, surrogate);

    const raw = await redis.hget(SESSION_KEYS.registry, N);
    const stored = JSON.parse(raw!);
    expect(stored.description).toBe(surrogate);
    // Exactly what register() has always written: JSON.stringify of its registration.
    expect(raw).toBe(JSON.stringify({ name: N, role: "both", description: surrogate, registered_at: stored.registered_at, pid: process.pid }));
    // Re-registering a name has always kept its earlier session; nothing else exists.
    const both = [first.session_id, second.session_id].sort();
    expect(await sessionsOf(redis, N)).toEqual(both);
    expect((await redis.smembers(SESSION_KEYS.agentSessions(N))).sort()).toEqual(both);
  });

  it("a failing registry step leaves no session, lease or membership behind (R2)", async () => {
    const client = tracked();
    await client.register("both", "old-name", "first");
    // A wrong-typed registry makes the registry step fail before any write.
    await redis.set(SESSION_KEYS.registry, "not-a-hash");

    await expect(client.register("both", N, "second")).rejects.toThrow(/WRONGTYPE/);

    expect(await sessionsOf(redis, N)).toEqual([]);
    expect(await redis.exists(SESSION_KEYS.agentSessions(N))).toBe(0);
    let leases = 0;
    let cursor = "0";
    do {
      const [next, keys] = await redis.scan(cursor, "MATCH", "gptq:lease:*", "COUNT", 500);
      cursor = next;
      leases += keys.length;
    } while (cursor !== "0");
    expect(leases).toBe(1); // only old-name's own session
    expect(client.agentName).toBe("old-name");
  });

  // Exhaustive: every interleaving of k overlapping failed renames' writes
  // and undos (each write before its own undo), over each initial state.
  for (const state of initialStates) {
    for (const k of [2, 3]) {
      const schedules = interleavings(k);
      it(`every one of the ${schedules.length} interleavings of ${k} failed renames onto a ${state} name restores it exactly (R2)`, async () => {
        let writesFirst = 0;
        const unwindOrders = new Set<string>();
        for (const schedule of schedules) {
          await flushTestKeys(redis, TEST_REDIS_URL);
          const ownerSession = await prepare(state);
          const before = await redis.hget(SESSION_KEYS.registry, N);
          const gates = await Promise.all(Array.from({ length: k }, (_, i) => gatedRename(tracked(), `old-${i}`)));
          const attempts: Promise<unknown>[] = [];
          for (const step of schedule) {
            if (step.kind === "write") {
              attempts[step.attempt] = (await gates[step.attempt]!.start()).attempt;
            } else {
              gates[step.attempt]!.release();
              await expect(attempts[step.attempt]).rejects.toThrow(/migration failed/);
            }
          }
          if (schedule.slice(0, k).every((s) => s.kind === "write")) {
            writesFirst += 1;
            unwindOrders.add(schedule.slice(k).map((s) => s.attempt).join(","));
          }

          const label = `${state}: ${schedule.map((s) => `${s.kind[0]}${s.attempt}`).join(" ")}`;
          expect(await redis.hget(SESSION_KEYS.registry, N), label).toBe(before);
          expect(await sideState(redis, N), label).toEqual({ pending: null, restore: null });
          expect(await sessionsOf(redis, N), label).toEqual(ownerSession ? [ownerSession] : []);
          expect(await redis.smembers(SESSION_KEYS.agentSessions(N)), label).toEqual(ownerSession ? [ownerSession] : []);
          await shutdownAll();
        }
        // Fully overlapping schedules (every write before any undo) cover
        // every write order times every one of the k! unwind orders.
        const factorial = k === 2 ? 2 : 6;
        expect(writesFirst).toBe(factorial * factorial);
        expect(unwindOrders.size).toBe(factorial);
      }, 120_000);
    }
  }

  for (const state of initialStates) {
    for (const order of ["winner publishes first", "losers unwind first"] as const) {
      it(`a successful rename overlapping failed ones onto a ${state} name wins: ${order} (R2)`, async () => {
        await prepare(state);
        const loserA = await gatedRename(tracked(), "old-a");
        const winner = await gatedRename(tracked(), "old-w", "succeed");
        const loserB = await gatedRename(tracked(), "old-b");
        const a = (await loserA.start()).attempt;
        const w = (await winner.start()).attempt;
        const b = (await loserB.start()).attempt;
        const finish = async (gate: Gate, attempt: Promise<unknown>, wins: boolean) => {
          gate.release();
          if (wins) await expect(attempt).resolves.toMatchObject({ name: N });
          else await expect(attempt).rejects.toThrow(/migration failed/);
        };
        if (order === "winner publishes first") {
          await finish(winner, w, true);
          await finish(loserA, a, false);
          await finish(loserB, b, false);
        } else {
          await finish(loserB, b, false);
          await finish(loserA, a, false);
          await finish(winner, w, true);
        }

        const raw = await redis.hget(SESSION_KEYS.registry, N);
        expect(JSON.parse(raw!)).toMatchObject({ name: N, description: "old-w attempt", pid: process.pid });
        expect(await sideState(redis, N)).toEqual({ pending: null, restore: null });
      });
    }
  }

  for (const order of ["registration completes first", "rollback lands between the registration's write and its publication", "rollback completes first"] as const) {
    it(`a plain registration overlapping a failed rename wins: ${order} (R2)`, async () => {
      const loser = await gatedRename(tracked(), "old-a");
      const a = (await loser.start()).attempt;
      const registrant = tracked();
      const sessions = registrant.sessions as unknown as { publishRegistration: (name: string, value: string) => Promise<void> };
      const realPublish = sessions.publishRegistration.bind(sessions);
      let reachedPublish!: () => void;
      let releasePublish!: () => void;
      const atPublish = new Promise<void>((r) => { reachedPublish = r; });
      const publishReleased = new Promise<void>((r) => { releasePublish = r; });
      sessions.publishRegistration = async (name, value) => {
        reachedPublish();
        await publishReleased;
        return realPublish(name, value);
      };
      const rollback = async () => {
        loser.release();
        await expect(a).rejects.toThrow(/migration failed/);
      };

      if (order === "rollback completes first") await rollback();
      const registering = registrant.register("both", N, "plain registration", undefined, { shared: true });
      registering.catch(() => {});
      await Promise.race([atPublish, registering.then(() => { throw new Error("registration finished before publication"); })]); // its provisional write has landed
      if (order.startsWith("rollback lands")) await rollback();
      releasePublish();
      await registering;
      if (order === "registration completes first") await rollback();

      const raw = await redis.hget(SESSION_KEYS.registry, N);
      expect(JSON.parse(raw!)).toMatchObject({ name: N, description: "plain registration", pid: process.pid });
      expect(await sideState(redis, N)).toEqual({ pending: null, restore: null });
    });
  }

  describe("under exclusive names (D2)", () => {
    it("a rename onto a live-held name is refused with AGENT_NAME_HELD and the old identity stays intact", async () => {
      const owner = tracked();
      const held = await owner.register("both", N, "exclusive owner");
      const before = await redis.hget(SESSION_KEYS.registry, N);
      const renamer = tracked();
      const old = await renamer.register("both", "old-x", "old");

      await expect(renamer.register("both", N, "rename")).rejects.toMatchObject({ code: "AGENT_NAME_HELD" });

      expect(renamer.agentName).toBe("old-x");
      expect(renamer.sessionId).toBe(old.session_id);
      expect(await redis.hget(SESSION_KEYS.registry, N)).toBe(before);
      expect(await redis.smembers(SESSION_KEYS.agentSessions(N))).toEqual([held.session_id]);
      expect(await redis.smembers(SESSION_KEYS.agentSessions("old-x"))).toEqual([old.session_id]);
      expect(await sideState(redis, N)).toEqual({ pending: null, restore: null });
    });

    it("a rename onto a free name still succeeds", async () => {
      const renamer = tracked();
      await renamer.register("both", "old-x", "old");
      await expect(renamer.register("both", N, "rename")).resolves.toMatchObject({ name: N });
      expect(renamer.agentName).toBe(N);
      expect(await redis.hget(SESSION_KEYS.registry, "old-x")).toBeNull();
    });

    it("a plain registration during an in-flight rename is refused; after the rename fails the name is free again", async () => {
      const loser = await gatedRename(tracked(), "old-a", "fail", false);
      const a = (await loser.start()).attempt;
      const rival = tracked();
      await expect(rival.register("both", N, "plain")).rejects.toMatchObject({ code: "AGENT_NAME_HELD" });
      const second = await gatedRename(tracked(), "old-b", "fail", false);
      await expect(second.start()).rejects.toMatchObject({ code: "AGENT_NAME_HELD" });

      loser.release();
      await expect(a).rejects.toThrow(/migration failed/);
      expect(await redis.hget(SESSION_KEYS.registry, N)).toBeNull();
      expect(await sideState(redis, N)).toEqual({ pending: null, restore: null });
      expect(await sessionsOf(redis, N)).toEqual([]);

      await expect(rival.register("both", N, "plain")).resolves.toMatchObject({ name: N });
      expect(JSON.parse((await redis.hget(SESSION_KEYS.registry, N))!)).toMatchObject({ description: "plain" });
    });
  });

  it("a completed registration publishes the plain JSON value and clears the name's rollback state (R2)", async () => {
    await redis.hset(SESSION_KEYS.registryPending, N, "stale-pending");
    await redis.hset(SESSION_KEYS.registryRestore, N, "stale-restore");
    const client = tracked();

    await client.register("both", N, "fresh");

    const raw = await redis.hget(SESSION_KEYS.registry, N);
    expect(raw).toBe(JSON.stringify({ name: N, role: "both", description: "fresh", registered_at: JSON.parse(raw!).registered_at, pid: process.pid }));
    expect(await sideState(redis, N)).toEqual({ pending: null, restore: null });
  });

  it("no public reader returns the rollback side hashes' data (R2)", async () => {
    // Retirement may check type and field presence to refuse in-flight
    // registrations. Keep value reads outside this exception.
    const retirement = "src/core/exact-retirement.ts";
    const allowed = new Set(["src/core/keys.ts", "src/core/session-store.ts", "src/mcp-server/redis-client.ts", "src/core/registry-reaper.ts", retirement]);
    const root = fileURLToPath(new URL("..", import.meta.url)).replace(/\/$/, "");
    const retirementSource = readFileSync(join(root, retirement), "utf-8");
    const otherAccess = retirementSource.replace(
      /(?:typeok\('gptq:registry:(?:pending|restore)','hash'\)|redis\.call\('HEXISTS','gptq:registry:(?:pending|restore)',name\))/g,
      "",
    );
    expect(otherAccess).not.toMatch(/registryPending|registryRestore|gptq:registry:/);
    const walk = (dir: string): string[] =>
      readdirSync(dir).flatMap((entry) => {
        const path = join(dir, entry);
        return statSync(path).isDirectory() ? walk(path) : [path];
      });
    const offenders = walk(join(root, "src"))
      .map((path) => path.slice(root.length + 1))
      .filter((rel) => /registryPending|registryRestore|gptq:registry:/.test(readFileSync(join(root, rel), "utf-8")))
      .filter((rel) => !allowed.has(rel));
    expect(offenders).toEqual([]);

    // Behaviour: with an in-flight attempt over a completed owner, the
    // restore hash holds the owner's value; no public read may show it.
    const owner = tracked();
    await owner.register("both", N, "completed-owner-only-in-restore", undefined, { shared: true });
    await tracked().sessions.createSession(N, "both", "in-flight attempt", undefined, { shared: true });
    expect(await redis.hget(SESSION_KEYS.registryRestore, N)).toContain("completed-owner-only-in-restore");
    const diagnostics = new AgentDiagnostics(redis);
    const reads = {
      list_agents: await listAgents(owner),
      get_agent_details: await diagnostics.details(N),
      find_agents: await diagnostics.find({ query: N }),
    };
    expect(JSON.stringify(reads.find_agents)).toContain("in-flight attempt");
    for (const [tool, result] of Object.entries(reads)) {
      expect(JSON.stringify(result), tool).not.toMatch(/completed-owner-only-in-restore|registry:pending|registry:restore/);
    }
  });

  describe("pending runtime proof (ID-5)", () => {
    const id: RuntimeContinuityIdentity = { client: "opencode", runtimeId: "stable", workingDirectory: "/original" };
    const at = (workingDirectory: string): RuntimeContinuityIdentity => ({ ...id, workingDirectory });

    /** Register a declared, shared completed owner of N; returns its proof and continuity record. */
    const declaredOwner = async () => {
      const owner = tracked();
      owner.setRuntimeContinuity(id);
      await owner.register("both", N, "owner", undefined, { shared: true });
      const before = await redis.get(SESSION_KEYS.runtimeProof(N));
      const { key, value } = JSON.parse(before!) as { key: string; value: string };
      return { before, key, value };
    };

    /** Send a task to N and return its ledger. */
    const taskLedger = async (requester: RedisClient, idempotent = false) => {
      const sent = await sendMessage(requester, sendMessageSchema.parse({
        to: N, type: "task", content: "work", ...(idempotent ? { idempotency_key: `pending-proof-${randomUUID()}` } : {}),
      }));
      return JSON.parse((await redis.get(SESSION_KEYS.taskLedger(sent.structuredContent.message_id as string)))!) as Record<string, unknown>;
    };

    /** `replier` answers task `taskId` from "pending-requester" with a result. */
    const reply = (replier: RedisClient, taskId: string, idempotent: boolean) =>
      sendMessage(replier, sendMessageSchema.parse({
        to: "pending-requester", type: "result", content: "done", in_reply_to: taskId,
        ...(idempotent ? { idempotency_key: `pending-reply-${randomUUID()}` } : {}),
      }));

    /** The result for `taskId` was delivered to the requester's queue. */
    const delivered = async (taskId: string) =>
      (await redis.lrange(SESSION_KEYS.queue("pending-requester"), 0, -1))
        .some((raw) => (JSON.parse(raw) as QueueMessage).payload.in_reply_to === taskId);

    const resultFrom = (from: string, taskId: string): QueueMessage =>
      ({ id: randomUUID(), from, to: "pending-requester", type: "result", timestamp: new Date().toISOString(),
        payload: { content: "done", in_reply_to: taskId } }) as QueueMessage;

    it.each([false, true])("a task sent during a declared rename that rolls back stays answerable by the restored owner (idempotent %s)", async (idempotent) => {
      await declaredOwner();
      const owner = live[live.length - 1]!;
      const requester = tracked();
      await requester.register("both", "pending-requester");
      const a = tracked();
      a.setRuntimeContinuity(at("/attempt-a"));
      const ga = await gatedRename(a, "old-a");
      const aa = await ga.start();
      const ledger = await taskLedger(requester, idempotent);
      expect(ledger).toMatchObject({ to_runtime_mapping_key: continuityRecord(at("/attempt-a"), N).key });
      expect(typeof ledger.to_runtime_attempt).toBe("string");

      ga.release(); await expect(aa.attempt).rejects.toThrow(/migration failed/);
      // The attempt never published: no marker, so its pending proof binds nothing.
      expect(await redis.exists(SESSION_KEYS.runtimeAttemptPublished(ledger.to_runtime_attempt as string))).toBe(0);
      expect(await replierContinuity(redis, resultFrom(N, ledger.task_id as string))).toBe("unverified");

      // The restored owner is a different runtime, yet answers with generic unverified semantics.
      await expect(reply(owner, ledger.task_id as string, idempotent)).resolves.toBeDefined();
      expect(await delivered(ledger.task_id as string)).toBe(true);
    });

    it.each([false, true])("a task sent during a declared registration of a free name that rolls back stays answerable by a later holder (idempotent %s)", async (idempotent) => {
      const requester = tracked();
      await requester.register("both", "pending-requester");
      const a = tracked();
      a.setRuntimeContinuity(at("/attempt-a"));
      const ga = await gatedRename(a, "old-a");
      const aa = await ga.start();
      const ledger = await taskLedger(requester, idempotent);
      expect(typeof ledger.to_runtime_attempt).toBe("string");
      ga.release(); await expect(aa.attempt).rejects.toThrow(/migration failed/);
      expect(await redis.hget(SESSION_KEYS.registry, N)).toBeNull();

      const later = tracked();
      later.setRuntimeContinuity({ client: "opencode", runtimeId: "later-holder", workingDirectory: "/later" });
      await later.register("both", N, "later holder", undefined, { shared: true });
      expect(await replierContinuity(redis, resultFrom(N, ledger.task_id as string))).toBe("unverified");
      await expect(reply(later, ledger.task_id as string, idempotent)).resolves.toBeDefined();
      expect(await delivered(ledger.task_id as string)).toBe(true);
    });

    it.each([false, true])("a task sent during a declared rename that publishes stays strictly enforced after its holder restarts (idempotent %s)", async (idempotent) => {
      const requester = tracked();
      await requester.register("both", "pending-requester");
      const w = tracked();
      w.setRuntimeContinuity(at("/winner"));
      const gw = await gatedRename(w, "old-w", "succeed");
      const ww = await gw.start();
      const ledger = await taskLedger(requester, idempotent);
      const attempt = ledger.to_runtime_attempt as string;
      expect(typeof attempt).toBe("string");
      expect(await redis.exists(SESSION_KEYS.runtimeAttemptPublished(attempt))).toBe(0);

      gw.release(); await expect(ww.attempt).resolves.toMatchObject({ name: N });
      // Marked atomically with publication, bounded by the ledger lifetime.
      const ttl = await redis.ttl(SESSION_KEYS.runtimeAttemptPublished(attempt));
      expect(ttl).toBeGreaterThan(0);
      expect(ttl).toBeLessThanOrEqual(604800);

      // The winner's process goes away; a different runtime then holds N.
      await w.shutdown();
      const other = tracked();
      other.setRuntimeContinuity({ client: "opencode", runtimeId: "after-restart", workingDirectory: "/other" });
      await other.register("both", N, "other holder", undefined, { shared: true });
      expect(await redis.exists(SESSION_KEYS.runtimeAttemptPublished(attempt))).toBe(1);
      expect(await replierContinuity(redis, resultFrom(N, ledger.task_id as string))).toBe("refused");
      await expect(reply(other, ledger.task_id as string, idempotent)).rejects.toMatchObject({ code: "RECIPIENT_REGISTRATION_CHANGED" });
      expect(await delivered(ledger.task_id as string)).toBe(false);
    });

    it.each([true, false])("failed overlapping attempts restore completed proof, second declared %s", async (secondDeclares) => {
      const { before, key, value } = await declaredOwner();
      const a = tracked(), b = tracked();
      a.setRuntimeContinuity(at("/attempt-a"));
      if (secondDeclares) b.setRuntimeContinuity(at("/attempt-b"));
      const ga = await gatedRename(a, "old-a"), gb = await gatedRename(b, "old-b");
      const aa = await ga.start(), bb = await gb.start();
      ga.release(); await expect(aa.attempt).rejects.toThrow(/migration failed/);
      gb.release(); await expect(bb.attempt).rejects.toThrow(/migration failed/);
      expect(await redis.get(SESSION_KEYS.runtimeProof(N))).toBe(before);
      expect(await redis.get(key)).toBe(value);
      expect(await redis.get(SESSION_KEYS.runtimeProofPending(N))).toBeNull();
    });

    it.each([true, false])("unwinding in write order also leaves the completed proof untouched, second declared %s", async (secondDeclares) => {
      const { before, key, value } = await declaredOwner();
      const a = tracked(), b = tracked();
      a.setRuntimeContinuity(at("/attempt-a"));
      if (secondDeclares) b.setRuntimeContinuity(at("/attempt-b"));
      const ga = await gatedRename(a, "old-a"), gb = await gatedRename(b, "old-b");
      const aa = await ga.start(), bb = await gb.start();
      gb.release(); await expect(bb.attempt).rejects.toThrow(/migration failed/);
      ga.release(); await expect(aa.attempt).rejects.toThrow(/migration failed/);
      expect(await redis.get(SESSION_KEYS.runtimeProof(N))).toBe(before);
      expect(await redis.get(key)).toBe(value);
      expect(await redis.get(SESSION_KEYS.runtimeProofPending(N))).toBeNull();
    });

    it.each([false, true])("a task sent to an in-flight declared rename ledgers its pending evidence only (idempotent %s)", async (idempotent) => {
      const { before, key, value } = await declaredOwner();
      const requester = tracked();
      await requester.register("both", "pending-requester");
      const a = tracked();
      a.setRuntimeContinuity(at("/attempt-a"));
      const ga = await gatedRename(a, "old-a");
      const aa = await ga.start();
      const pending = continuityRecord(at("/attempt-a"), N);
      // The provisional write publishes nothing to the completed proof or mapping.
      expect(pending.key).toBe(key);
      expect(await redis.get(key)).toBe(value);
      expect(await redis.get(SESSION_KEYS.runtimeProof(N))).toBe(before);

      expect(await taskLedger(requester, idempotent)).toMatchObject({
        to_registration_value: await redis.hget(SESSION_KEYS.registry, N),
        to_runtime_mapping_key: pending.key,
        to_runtime_mapping_value: pending.value,
      });

      ga.release(); await expect(aa.attempt).rejects.toThrow(/migration failed/);
      expect(await redis.get(SESSION_KEYS.runtimeProofPending(N))).toBeNull();
      expect(await redis.get(SESSION_KEYS.runtimeProof(N))).toBe(before);
      expect(await redis.get(key)).toBe(value);
    });

    it.each([false, true])("generic registrations never pick up stale pending evidence (idempotent %s)", async (idempotent) => {
      const requester = tracked();
      await requester.register("both", "pending-requester");
      const a = tracked(), b = tracked();
      a.setRuntimeContinuity(at("/attempt-a"));
      const ga = await gatedRename(a, "old-a"), gb = await gatedRename(b, "old-b");
      const aa = await ga.start();
      expect(await redis.get(SESSION_KEYS.runtimeProofPending(N))).not.toBeNull();
      const bb = await gb.start(); // generic: replaces and clears the declared attempt's evidence
      expect(await redis.get(SESSION_KEYS.runtimeProofPending(N))).toBeNull();
      expect(await taskLedger(requester, idempotent)).not.toHaveProperty("to_runtime_mapping_key");

      // Evidence for any registration other than the exact current one is never ledgered.
      const stale = continuityRecord(at("/attempt-a"), N);
      await redis.set(SESSION_KEYS.runtimeProofPending(N), JSON.stringify({ ...stale, registration: "not-the-current-registration" }));
      expect(await taskLedger(requester, idempotent)).not.toHaveProperty("to_runtime_mapping_key");

      ga.release(); await expect(aa.attempt).rejects.toThrow(/migration failed/);
      gb.release(); await expect(bb.attempt).rejects.toThrow(/migration failed/);
      expect(await redis.hget(SESSION_KEYS.registry, N)).toBeNull();
      expect(await redis.get(stale.key)).toBeNull();
      expect(await redis.get(SESSION_KEYS.runtimeProof(N))).toBeNull();
    });

    it("a successful declared rename records its proof and continuity only at publication", async () => {
      const { before, key, value } = await declaredOwner();
      const w = tracked();
      w.setRuntimeContinuity(at("/winner"));
      const gw = await gatedRename(w, "old-w", "succeed");
      const ww = await gw.start();
      expect(await redis.get(key)).toBe(value);
      expect(await redis.get(SESSION_KEYS.runtimeProof(N))).toBe(before);

      gw.release(); await expect(ww.attempt).resolves.toMatchObject({ name: N });
      const winner = continuityRecord(at("/winner"), N);
      expect(await redis.get(winner.key)).toBe(winner.value);
      expect(JSON.parse((await redis.get(SESSION_KEYS.runtimeProof(N)))!)).toEqual({
        key: winner.key, value: winner.value, registration: await redis.hget(SESSION_KEYS.registry, N),
      });
      expect(await redis.get(SESSION_KEYS.runtimeProofPending(N))).toBeNull();
    });
  });
});
