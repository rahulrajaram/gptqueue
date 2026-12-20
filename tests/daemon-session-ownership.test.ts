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
import { beforeEach, afterEach, describe, expect, it, vi } from "vitest";
import { Redis } from "ioredis";
import { RedisClient } from "../src/mcp-server/redis-client.js";
import { bindSession } from "../src/mcp-server/tools/session-binding.js";
import { testRedisUrl } from "./helpers/test-redis.js";
import { SessionStore } from "../src/core/session-store.js";
import { MailboxStore } from "../src/core/mailbox-store.js";
import { SESSION_KEYS } from "../src/core/keys.js";
import { continuityRecord } from "../src/core/runtime-continuity.js";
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
function client(options?: { readonly backgroundRefresh?: boolean }): RedisClient {
  const c = new RedisClient(null, TEST_REDIS_URL, options);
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

async function withinDeadline<T>(pending: Promise<T>): Promise<T> {
  let watchdog: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([
      pending,
      new Promise<never>((_, reject) => {
        watchdog = setTimeout(() => reject(new Error("Session fixture exceeded its deadline")), 3_000);
      }),
    ]);
  } finally {
    clearTimeout(watchdog);
  }
}

function pauseOnce() {
  let signal!: () => void;
  let release!: () => void;
  const reached = new Promise<void>((resolve) => { signal = resolve; });
  const gate = new Promise<void>((resolve) => { release = resolve; });
  return {
    pause: () => { signal(); return gate; },
    release,
    waitFor: (pending: Promise<unknown>) => withinDeadline(Promise.race([
      reached,
      pending.then(() => { throw new Error("Operation finished before reaching the fixture gate"); }),
    ])),
  };
}

function pauseRuntimeProof(reader: RedisClient, gates: ReadonlyMap<string, ReturnType<typeof pauseOnce>>) {
  const connection = reader.adapterConnection;
  const get = connection.get.bind(connection);
  const seen = new Set<string>();
  return vi.spyOn(connection, "get").mockImplementation(async (key) => {
    const value = await get(key);
    if (typeof key !== "string") return value;
    const gate = gates.get(key);
    if (gate && !seen.has(key)) {
      seen.add(key);
      await gate.pause();
    }
    return value;
  });
}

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

  it("commits a rename after reconnecting to its source before mailbox migration", async () => {
    const owner = client();
    const original = await owner.register("both", "rename-source");
    const observer = vi.fn();
    owner.onIdentityChange(observer);

    let signalMigrationStarted!: () => void;
    let releaseMigration!: () => void;
    const migrationStarted = new Promise<void>((resolve) => { signalMigrationStarted = resolve; });
    const gate = new Promise<void>((resolve) => { releaseMigration = resolve; });
    const migrateMessages = MailboxStore.prototype.migrateMessages;
    const migration = vi.spyOn(MailboxStore.prototype, "migrateMessages").mockImplementationOnce(
      async function (this: MailboxStore, ...args) {
        signalMigrationStarted();
        await gate;
        return migrateMessages.apply(this, args);
      },
    );

    const renaming = owner.register("both", "rename-target");
    try {
      await Promise.race([
        migrationStarted,
        renaming.then(() => { throw new Error("Rename finished before the gated migration"); }),
      ]);
      expect(await owner.reconnectSession(original.session_id)).toBe(original.name);
      expect(observer).toHaveBeenLastCalledWith(original.name, original.session_id);
      releaseMigration();

      const renamed = await renaming;
      expect(renamed.name).toBe("rename-target");
      expect(owner.agentName).toBe(renamed.name);
      expect(owner.sessionId).toBe(renamed.session_id);
      expect(owner.ownsRegistration).toBe(true);
      expect(observer).toHaveBeenLastCalledWith(renamed.name, renamed.session_id);
      expect(await sessionExists(original.session_id)).toBe(false);
      expect(await sessionExists(renamed.session_id)).toBe(true);
    } finally {
      releaseMigration();
      await renaming.catch(() => {});
      migration.mockRestore();
    }
  });

  it("keeps the reconnected heartbeat live when a paused rename fails", async () => {
    const owner = client();
    const original = await owner.register("both", "rename-source");
    const target = await client().register("both", "rename-target");
    const gate = pauseOnce();
    const liveSessionsExcept = owner.sessions.liveSessionsExcept.bind(owner.sessions);
    const coHolders = vi.spyOn(owner.sessions, "liveSessionsExcept").mockImplementationOnce(async (...args) => {
      const holders = await liveSessionsExcept(...args);
      await gate.pause();
      return holders;
    });
    const intervals = vi.spyOn(globalThis, "setInterval");
    const clear = vi.spyOn(globalThis, "clearInterval");

    const renaming = owner.register("both", target.name);
    try {
      await gate.waitFor(renaming);
      await withinDeadline(owner.reconnectSession(original.session_id));
      const timer = owner["heartbeatTimer"];
      const heartbeat = intervals.mock.results.findIndex(({ value }) => value === timer);
      expect(heartbeat).toBeGreaterThanOrEqual(0);
      gate.release();

      await expect(withinDeadline(renaming)).rejects.toMatchObject({ code: "AGENT_NAME_HELD" });
      expect(clear).not.toHaveBeenCalledWith(timer);
      await withinDeadline(redis.del(SESSION_KEYS.heartbeat(original.name)));
      const tick = intervals.mock.calls[heartbeat]![0] as () => Promise<void>;
      await withinDeadline(tick());
      expect(await withinDeadline(heartbeatAlive(original.name))).toBe(true);
    } finally {
      gate.release();
      try {
        await withinDeadline(renaming.catch(() => {}));
      } finally {
        clear.mockRestore();
        intervals.mockRestore();
        coHolders.mockRestore();
      }
    }
  });

  it("restores a paused heartbeat after reconnecting without background refresh and failing the rename", async () => {
    const owner = client({ backgroundRefresh: false });
    const original = await owner.register("both", "rename-source");
    const target = await client().register("both", "rename-target");
    const gate = pauseOnce();
    const createSession = owner.sessions.createSession.bind(owner.sessions);
    const creation = vi.spyOn(owner.sessions, "createSession").mockImplementationOnce(async (...args) => {
      await gate.pause();
      return createSession(...args);
    });
    const intervals = vi.spyOn(globalThis, "setInterval");

    const renaming = owner.register("both", target.name, undefined, undefined, { shared: false });
    try {
      await gate.waitFor(renaming);
      expect(owner["heartbeatTimer"]).toBeNull();
      expect(await withinDeadline(owner.reconnectSession(original.session_id))).toBe(original.name);
      expect(owner["heartbeatTimer"]).toBeNull();
      gate.release();

      await expect(withinDeadline(renaming)).rejects.toMatchObject({ code: "AGENT_NAME_HELD" });
      const heartbeat = intervals.mock.results.findIndex(({ value }) => value === owner["heartbeatTimer"]);
      expect(heartbeat).toBeGreaterThanOrEqual(0);
      await withinDeadline(redis.del(SESSION_KEYS.heartbeat(original.name)));
      const tick = intervals.mock.calls[heartbeat]![0] as () => Promise<void>;
      await withinDeadline(tick());
      expect(await withinDeadline(heartbeatAlive(original.name))).toBe(true);
    } finally {
      gate.release();
      try {
        await withinDeadline(renaming.catch(() => {}));
      } finally {
        intervals.mockRestore();
        creation.mockRestore();
      }
    }
  });

  it("shares the reads and publication for simultaneous reconnects to the same session", async () => {
    const session = await withinDeadline(client().register("both", "simultaneous-resume"));
    const borrower = client();
    const observer = vi.fn();
    borrower.onIdentityChange(observer);
    const gate = pauseOnce();
    const getSession = borrower.sessions.getSession.bind(borrower.sessions);
    const sessionRead = vi.spyOn(borrower.sessions, "getSession").mockImplementationOnce(async (id) => {
      await gate.pause();
      return getSession(id);
    });
    const retirementRead = vi.spyOn(borrower.sessions, "isRetired");

    const first = borrower.reconnectSession(session.session_id);
    const second = borrower.reconnectSession(session.session_id);
    const both = Promise.all([first, second]);
    try {
      await gate.waitFor(both);
      gate.release();
      await expect(withinDeadline(both)).resolves.toEqual([session.name, session.name]);
      expect(sessionRead.mock.calls).toEqual([[session.session_id]]);
      expect(retirementRead.mock.calls).toEqual([[session.name]]);
      expect(observer.mock.calls).toEqual([[session.name, session.session_id]]);
    } finally {
      gate.release();
      await withinDeadline(Promise.allSettled([first, second])).catch(() => {});
      sessionRead.mockRestore();
      retirementRead.mockRestore();
    }
  });

  it.each([
    ["ensureSession", "same"],
    ["ensureSession", "unrelated"],
    ["reconnectSession", "same"],
    ["reconnectSession", "unrelated"],
  ] as const)(
    "%s fences a pending resume when the connection binds to a %s session",
    async (resume, binding) => {
      const requested = await client().register("both", "resume-requested");
      const replacement = binding === "same"
        ? requested
        : await client().register("both", "resume-replacement");
      const borrower = client();
      expect(borrower.sessionId).toBeNull();

      let signalReadStarted!: () => void;
      let releaseRead!: () => void;
      const readStarted = new Promise<void>((resolve) => { signalReadStarted = resolve; });
      const gate = new Promise<void>((resolve) => { releaseRead = resolve; });
      const getSession = borrower.sessions.getSession.bind(borrower.sessions);
      const sessionRead = vi.spyOn(borrower.sessions, "getSession").mockImplementationOnce(async (id) => {
        const session = await getSession(id);
        signalReadStarted();
        await gate;
        return session;
      });

      const pending = borrower[resume](requested.session_id);
      try {
        await Promise.race([
          readStarted,
          pending.then(() => { throw new Error("Resume finished before the gated read"); }),
        ]);
        await borrower[resume](replacement.session_id);
        releaseRead();

        if (binding === "same") {
          await expect(pending).resolves.toBe(resume === "ensureSession" ? undefined : requested.name);
        } else {
          await expect(pending).rejects.toMatchObject({ code: "SESSION_UNAVAILABLE" });
        }
        expect(sessionRead.mock.calls).toEqual([[requested.session_id], [replacement.session_id]]);
        expect(borrower.sessionId).toBe(replacement.session_id);
        expect(borrower.agentName).toBe(binding === "same" ? "resume-requested" : "resume-replacement");
        expect(borrower.ownsRegistration).toBe(false);
      } finally {
        releaseRead();
        await pending.catch(() => {});
        sessionRead.mockRestore();
      }
    },
  );

  it.each([
    ["ensureSession", "A → B"],
    ["ensureSession", "A → B → A"],
    ["reconnectSession", "A → B"],
    ["reconnectSession", "A → B → A"],
  ] as const)(
    "%s preserves the newer lease and continuity after %s when the first A finishes late",
    async (resume, sequence) => {
      const identity = { client: "opencode", runtimeId: "resume-continuity", workingDirectory: "/test" };
      const ownerA = client();
      const ownerB = client();
      ownerA.setRuntimeContinuity(identity);
      ownerB.setRuntimeContinuity(identity);
      const a = await ownerA.register("both", "continuity-a");
      const b = await ownerB.register("both", "continuity-b");
      const mappingA = continuityRecord(identity, a.name);
      const mappingB = continuityRecord(identity, b.name);
      const borrower = client();
      const connection = borrower.adapterConnection;
      const get = connection.get.bind(connection);
      const lease = vi.spyOn(borrower.sessions, "startLeaseRefresh");
      const notify = vi.fn();
      borrower.onIdentityChange(notify);

      let signalContinuityRead!: (value: string | null) => void;
      let releaseContinuity!: () => void;
      const continuityRead = new Promise<string | null>((resolve) => { signalContinuityRead = resolve; });
      const gate = new Promise<void>((resolve) => { releaseContinuity = resolve; });
      let gateFirstRead = true;
      const read = vi.spyOn(connection, "get").mockImplementation(async (key) => {
        const value = await get(key);
        if (key === mappingA.key && gateFirstRead) {
          gateFirstRead = false;
          signalContinuityRead(value);
          await gate;
        }
        return value;
      });

      const pending = borrower[resume](a.session_id);
      try {
        const value = await Promise.race([
          continuityRead,
          pending.then(() => { throw new Error("Resume finished before the gated continuity read"); }),
        ]);
        expect(value).toBe(mappingA.value);
        expect(borrower.sessionId).toBe(a.session_id);
        await borrower[resume](b.session_id);
        const returnsToA = sequence === "A → B → A";
        if (returnsToA) {
          // The first A already read this mapping. The replacement A must see its removal.
          await redis.del(mappingA.key);
          await borrower[resume](a.session_id);
        }
        releaseContinuity();

        if (returnsToA) {
          await expect(pending).resolves.toBe(resume === "ensureSession" ? undefined : a.name);
        } else {
          await expect(pending).rejects.toMatchObject({ code: "SESSION_UNAVAILABLE" });
        }
        const current = returnsToA ? a : b;
        expect(borrower.sessionId).toBe(current.session_id);
        expect(borrower.agentName).toBe(current.name);
        expect(borrower.ownsRegistration).toBe(false);
        expect(lease.mock.calls).toEqual(returnsToA ? [[b.session_id], [a.session_id]] : [[b.session_id]]);
        expect(notify.mock.calls).toEqual(returnsToA ? [[b.name, b.session_id], [a.name, a.session_id]] : [[b.name, b.session_id]]);
        expect(borrower).toHaveProperty("verifiedRuntimeMapping", returnsToA ? null : { agent: b.name, ...mappingB });
      } finally {
        releaseContinuity();
        await pending.catch(() => {});
        read.mockRestore();
        lease.mockRestore();
      }
    },
  );

  it("waits for a committed reconnect's continuity before ensuring the same session", async () => {
    const owner = client();
    const identity = { client: "opencode", runtimeId: "cached-resume", workingDirectory: "/test" };
    owner.setRuntimeContinuity(identity);
    const { name, session_id } = await owner.register("both", "cached-resume");
    const mapping = continuityRecord(identity, name);
    const borrower = client();
    const connection = borrower.adapterConnection;
    const get = connection.get.bind(connection);
    let signalProofRead!: () => void;
    let releaseProof!: () => void;
    const proofRead = new Promise<void>((resolve) => { signalProofRead = resolve; });
    const gate = new Promise<void>((resolve) => { releaseProof = resolve; });
    const read = vi.spyOn(connection, "get").mockImplementation(async (key) => {
      if (key === SESSION_KEYS.runtimeProof(name)) {
        signalProofRead();
        await gate;
      }
      return get(key);
    });
    const reconnecting = borrower.reconnectSession(session_id);
    let ensuring: Promise<void> | undefined;
    try {
      await Promise.race([
        proofRead,
        reconnecting.then(() => { throw new Error("Reconnect finished before the gated proof read"); }),
      ]);
      expect(borrower.sessionId).toBe(session_id);
      expect(borrower).toHaveProperty("verifiedRuntimeMapping", null);
      const ensured = vi.fn();
      ensuring = borrower.ensureSession(session_id).then(() => {
        ensured();
      });
      // Drain any cached reads queued ahead of the ping and their continuations.
      await connection.ping();
      await new Promise<void>((resolve) => { setImmediate(resolve); });
      expect(ensured).not.toHaveBeenCalled();

      releaseProof();
      await expect(reconnecting).resolves.toBe(name);
      await expect(ensuring).resolves.toBeUndefined();
      expect(borrower).toHaveProperty("verifiedRuntimeMapping", { agent: name, ...mapping });
    } finally {
      releaseProof();
      await Promise.allSettled([reconnecting, ensuring]);
      read.mockRestore();
    }
  });

  it("finishes registration refresh and notification after a concurrent reconnect is refused", async () => {
    const candidate = await client().register("both", "refused-during-register");
    const owner = client();
    const observer = vi.fn();
    owner.onIdentityChange(observer);
    const mailboxGate = pauseOnce();
    const proofGate = pauseOnce();
    const ensureMailbox = MailboxStore.prototype.ensureMailbox;
    const mailbox = vi.spyOn(MailboxStore.prototype, "ensureMailbox").mockImplementationOnce(
      async function (this: MailboxStore, ...args) {
        await mailboxGate.pause();
        return ensureMailbox.apply(this, args);
      },
    );
    const proof = pauseRuntimeProof(owner, new Map([[SESSION_KEYS.runtimeProof(candidate.name), proofGate]]));
    const lease = vi.spyOn(owner.sessions, "startLeaseRefresh");
    const intervals = vi.spyOn(globalThis, "setInterval");

    const registering = owner.register("both", "registration-in-progress");
    try {
      await mailboxGate.waitFor(registering);
      const reconnecting = owner.reconnectSession(candidate.session_id);
      await proofGate.waitFor(reconnecting);
      await redis.set(SESSION_KEYS.retired(candidate.name), "1");
      proofGate.release();
      await expect(withinDeadline(reconnecting)).rejects.toMatchObject({ code: "AGENT_NAME_RETIRED" });
      mailboxGate.release();

      const { name, session_id } = await withinDeadline(registering);
      expect(owner.agentName).toBe(name);
      expect(owner.sessionId).toBe(session_id);
      expect(owner.ownsRegistration).toBe(true);
      expect(lease).toHaveBeenCalledWith(session_id);
      expect(observer.mock.calls).toEqual([[name, session_id]]);
      const heartbeatTimer = (owner as unknown as { heartbeatTimer: unknown }).heartbeatTimer;
      const heartbeat = intervals.mock.results.findIndex(({ value }) => value === heartbeatTimer);
      expect(heartbeat).toBeGreaterThanOrEqual(0);
      await owner.adapterConnection.ping();
      await redis.del(SESSION_KEYS.heartbeat(name));
      const tick = intervals.mock.calls[heartbeat]![0] as () => Promise<void>;
      await tick();
      expect(await heartbeatAlive(name)).toBe(true);
    } finally {
      proofGate.release();
      mailboxGate.release();
      intervals.mockRestore();
      lease.mockRestore();
      proof.mockRestore();
      mailbox.mockRestore();
    }
  });

  it("starts both registration timers after a same-session reconnect with background refresh disabled", async () => {
    const owner = client({ backgroundRefresh: false });
    const gate = pauseOnce();
    const mailbox = owner["mailbox"];
    const ensureMailbox = mailbox.ensureMailbox.bind(mailbox);
    const paused = vi.spyOn(mailbox, "ensureMailbox").mockImplementationOnce(async (name) => {
      await gate.pause();
      return ensureMailbox(name);
    });
    const registering = owner.register("both", "registration-timers");
    let reconnecting: Promise<string> | undefined;
    try {
      await gate.waitFor(registering);
      const sessionId = owner.sessionId!;
      reconnecting = owner.reconnectSession(sessionId);
      await expect(withinDeadline(reconnecting)).resolves.toBe("registration-timers");
      expect(owner.sessions).toHaveProperty("refreshTimer", null);
      expect(owner).toHaveProperty("heartbeatTimer", null);
      gate.release();
      await expect(withinDeadline(registering)).resolves.toEqual({ name: "registration-timers", session_id: sessionId });
      expect(owner.sessions).toHaveProperty("refreshSessionId", sessionId);
      expect(owner.sessions).toHaveProperty("refreshTimer", expect.anything());
      expect(owner).toHaveProperty("heartbeatTimer", expect.anything());
    } finally {
      gate.release();
      await withinDeadline(Promise.allSettled([registering, reconnecting])).catch(() => {});
      paused.mockRestore();
    }
  });

  it.each(["A", "B"] as const)("keeps the new runtime proof when runtime %s replies first", async (first) => {
    const owner = client();
    const name = "runtime-replacement";
    const identity = (runtimeId: string) => ({ client: "opencode", runtimeId, workingDirectory: "/test" });
    const register = (runtimeId: string) => owner.register("both", name, undefined, undefined, {
      runtimeIdentity: { identity: identity(runtimeId), source: "registration" },
    });
    const original = await withinDeadline(register("A"));
    owner.stopBackgroundRefresh();
    const publication = pauseOnce();
    const publish = owner.sessions.publishRegistration.bind(owner.sessions);
    const paused = vi.spyOn(owner.sessions, "publishRegistration").mockImplementationOnce(async (...args) => {
      await publication.pause();
      return publish(...args);
    });
    const mappings = { A: continuityRecord(identity("A"), name), B: continuityRecord(identity("B"), name) };
    const gates = { A: pauseOnce(), B: pauseOnce() };
    const connection = owner.adapterConnection;
    const evaluate = connection.eval.bind(connection);
    const replies = vi.spyOn(connection, "eval").mockImplementation(async (...args) => {
      // Complete each Redis write before withholding its reply from the client.
      const reply = await evaluate(...args);
      const runtime = args[2] === mappings.A.key ? "A" : args[2] === mappings.B.key ? "B" : undefined;
      if (runtime && args[7] === SESSION_KEYS.runtimeProof(name)) {
        expect(reply).toBe(1);
        await gates[runtime].pause();
      }
      return reply;
    });
    const registering = register("B");
    let reconnecting: Promise<string> | undefined;
    try {
      await publication.waitFor(registering);
      const sessionId = owner.sessionId!;
      expect(sessionId).not.toBe(original.session_id);
      reconnecting = owner.reconnectSession(sessionId);
      await gates.A.waitFor(reconnecting);
      publication.release();
      await gates.B.waitFor(registering);
      gates[first].release();
      await withinDeadline<unknown>(first === "A" ? reconnecting : registering);
      gates[first === "A" ? "B" : "A"].release();
      await expect(withinDeadline(reconnecting)).resolves.toBe(name);
      await expect(withinDeadline(registering)).resolves.toEqual({ name, session_id: sessionId });
      expect(owner).toHaveProperty("verifiedRuntimeMapping", { agent: name, ...mappings.B });
    } finally {
      publication.release();
      gates.A.release();
      gates.B.release();
      await withinDeadline(Promise.allSettled([registering, reconnecting])).catch(() => {});
      replies.mockRestore();
      paused.mockRestore();
    }
  });

  it.each([
    ["A then B", "A then B"],
    ["A then B", "B then A"],
    ["B then A", "A then B"],
    ["B then A", "B then A"],
  ] as const)(
    "keeps runtime identity aligned with the held registration when commits run %s and publications %s",
    async (commitOrder, publishOrder) => {
      const owner = client();
      const nameA = "runtime-order-a";
      const nameB = "runtime-order-b";
      const identityA = { client: "opencode", runtimeId: "runtime-order-A", workingDirectory: "/test" };
      const identityB = { client: "opencode", runtimeId: "runtime-order-B", workingDirectory: "/test" };
      const gates = { A: { create: pauseOnce(), publish: pauseOnce() }, B: { create: pauseOnce(), publish: pauseOnce() } };
      const create = owner.sessions.createSession.bind(owner.sessions);
      const createSpy = vi.spyOn(owner.sessions, "createSession").mockImplementation(async (name, ...rest) => {
        await gates[name === nameA ? "A" : "B"].create.pause();
        return create(name, ...rest);
      });
      const publish = owner.sessions.publishRegistration.bind(owner.sessions);
      const publishSpy = vi.spyOn(owner.sessions, "publishRegistration").mockImplementation(async (name, ...rest) => {
        await gates[name === nameA ? "A" : "B"].publish.pause();
        return publish(name, ...rest);
      });
      const committing = {
        A: owner.register("both", nameA, undefined, undefined, {
          runtimeIdentity: { identity: identityA, source: "registration" },
        }),
        B: owner.register("both", nameB, undefined, undefined, {
          runtimeIdentity: { identity: identityB, source: "registration" },
        }),
      };
      let after: Promise<{ name: string; session_id: string }> | undefined;
      try {
        await gates.A.create.waitFor(committing.A);
        await gates.B.create.waitFor(committing.B);
        const firstCommit = commitOrder === "A then B" ? "A" as const : "B" as const;
        const secondCommit = firstCommit === "A" ? "B" as const : "A" as const;
        gates[firstCommit].create.release();
        await gates[firstCommit].publish.waitFor(committing[firstCommit]);
        gates[secondCommit].create.release();
        await gates[secondCommit].publish.waitFor(committing[secondCommit]);

        const firstPublish = publishOrder === "A then B" ? "A" as const : "B" as const;
        const secondPublish = firstPublish === "A" ? "B" as const : "A" as const;
        gates[firstPublish].publish.release();
        await withinDeadline(committing[firstPublish]);
        gates[secondPublish].publish.release();
        const [resultA, resultB] = await withinDeadline(Promise.all([committing.A, committing.B]));

        const results = { A: resultA, B: resultB };
        const heldName = secondCommit === "A" ? nameA : nameB;
        const heldIdentity = secondCommit === "A" ? identityA : identityB;
        expect(owner.agentName).toBe(heldName);
        expect(owner.sessionId).toBe(results[secondCommit].session_id);
        expect(owner.ownsRegistration).toBe(true);
        for (const label of ["A", "B"] as const) {
          const name = label === "A" ? nameA : nameB;
          const identity = label === "A" ? identityA : identityB;
          const proof = JSON.parse((await withinDeadline(redis.get(SESSION_KEYS.runtimeProof(name)))) ?? "null");
          expect(proof).toMatchObject({
            ...continuityRecord(identity, name),
            registration: await withinDeadline(redis.hget(SESSION_KEYS.registry, name)),
          });
        }
        after = owner.register("both", "runtime-order-after");
        const afterRegistration = await withinDeadline(after);
        const afterProof = JSON.parse(
          (await withinDeadline(redis.get(SESSION_KEYS.runtimeProof(afterRegistration.name)))) ?? "null",
        );
        expect(afterProof).toMatchObject(continuityRecord(heldIdentity, afterRegistration.name));
      } finally {
        gates.A.create.release();
        gates.B.create.release();
        gates.A.publish.release();
        gates.B.publish.release();
        createSpy.mockRestore();
        publishSpy.mockRestore();
        await withinDeadline(Promise.allSettled([committing.A, committing.B, ...(after ? [after] : [])])).catch(() => {});
      }
    },
  );

  it.each(["before publication", "after publication", "during proof lookup", "before the refresh reply"] as const)(
    "inherits a declared runtime proof after reconnecting during registration (%s)", async (timing) => {
      const owner = client();
      const identity = { client: "opencode", runtimeId: "register-reconnect", workingDirectory: "/test" };
      const registeredName = "runtime-before-reconnect";
      const gate = pauseOnce();
      const mailbox = owner["mailbox"];
      const ensureMailbox = mailbox.ensureMailbox.bind(mailbox);
      const publishRegistration = owner.sessions.publishRegistration.bind(owner.sessions);
      const paused = timing === "after publication"
        ? vi.spyOn(mailbox, "ensureMailbox").mockImplementationOnce(async (name) => {
          await gate.pause();
          return ensureMailbox(name);
        })
        : vi.spyOn(owner.sessions, "publishRegistration").mockImplementationOnce(async (...args) => {
          await gate.pause();
          return publishRegistration(...args);
        });
      const proofGate = pauseOnce();
      const delayRefresh = timing === "before the refresh reply";
      const proofRead = timing === "during proof lookup" || delayRefresh
        ? pauseRuntimeProof(owner, new Map([[SESSION_KEYS.runtimeProof(registeredName), proofGate]]))
        : undefined;
      const refreshGate = pauseOnce();
      const connection = owner.adapterConnection;
      const evalScript = connection.eval.bind(connection);
      const runtimeMapping = continuityRecord(identity, registeredName);
      const refreshReply = delayRefresh
        ? vi.spyOn(connection, "eval").mockImplementation(async (...args) => {
          const reply = await evalScript(...args);
          if (args[2] === runtimeMapping.key) {
            expect(reply).toBe(1);
            await refreshGate.pause();
          }
          return reply;
        })
        : undefined;
      const registering = owner.register("both", registeredName, undefined, undefined, {
        runtimeIdentity: { identity, source: "registration" },
      });
      let reconnecting: Promise<string> | undefined;
      try {
        await gate.waitFor(registering);
        const sessionId = owner.sessionId!;
        reconnecting = owner.reconnectSession(sessionId);
        if (proofRead) {
          await proofGate.waitFor(reconnecting);
          if (delayRefresh) expect(await withinDeadline(redis.get(SESSION_KEYS.runtimeProof(registeredName)))).toBeNull();
        } else {
          await expect(withinDeadline(reconnecting)).resolves.toBe(registeredName);
          expect(owner.ownsRegistration).toBe(false);
        }
        gate.release();
        if (delayRefresh) {
          await refreshGate.waitFor(registering);
          proofGate.release();
          await expect(withinDeadline(reconnecting)).resolves.toBe(registeredName);
          expect(owner).toHaveProperty("verifiedRuntimeMapping", null);
          refreshGate.release();
        }
        await expect(withinDeadline(registering)).resolves.toEqual({ name: registeredName, session_id: sessionId });
        proofGate.release();
        await expect(withinDeadline(reconnecting)).resolves.toBe(registeredName);
        expect(owner.ownsRegistration).toBe(false);
        expect(owner).toHaveProperty("verifiedRuntimeMapping", { agent: registeredName, ...runtimeMapping });

        const { name } = await withinDeadline(owner.register("both", "runtime-after-reconnect"));
        const proof = await withinDeadline(redis.get(SESSION_KEYS.runtimeProof(name)));
        expect(JSON.parse(proof ?? "null")).toMatchObject(continuityRecord(identity, name));
      } finally {
        gate.release();
        proofGate.release();
        refreshGate.release();
        await withinDeadline(Promise.allSettled([registering, reconnecting])).catch(() => {});
        refreshReply?.mockRestore();
        proofRead?.mockRestore();
        paused.mockRestore();
      }
    },
  );

  it("does not restart refresh or notify when reconnect validation succeeds after shutdown", async () => {
    const { session_id } = await withinDeadline(client().register("both", "shutdown-during-reconnect"));
    const borrower = client({ backgroundRefresh: true });
    const observer = vi.fn();
    borrower.onIdentityChange(observer);
    const gate = pauseOnce();
    const connection = borrower.adapterConnection;
    const evalScript = connection.eval.bind(connection);
    const paused = vi.spyOn(connection, "eval").mockImplementationOnce(async (...args) => {
      const reply = await evalScript(...args);
      expect(reply).toBe(1);
      await gate.pause();
      return reply;
    });
    const reconnecting = borrower.reconnectSession(session_id);
    const settled = reconnecting.catch(() => {});
    try {
      await gate.waitFor(reconnecting);
      await withinDeadline(borrower.shutdown(500));
      gate.release();
      await withinDeadline(settled);
      expect(borrower).toHaveProperty("heartbeatTimer", null);
      expect(borrower.sessions).toHaveProperty("refreshTimer", null);
      expect(observer).not.toHaveBeenCalled();
    } finally {
      gate.release();
      await withinDeadline(settled).catch(() => {});
      paused.mockRestore();
      borrower.forceDisconnect();
    }
  });

  it("refuses to reconnect to the held session after its name membership is removed", async () => {
    const owner = client();
    const refresh = vi.spyOn(owner.sessions, "refreshLease");
    try {
      const { name, session_id } = await owner.register("both", "missing-membership");
      owner.sessions.stopLeaseRefresh();
      await refresh.mock.results[0]!.value;
      expect(await redis.srem(SESSION_KEYS.agentSessions(name), session_id)).toBe(1);
      expect(await redis.hget(SESSION_KEYS.session(session_id), "agent_name")).toBe(name);
      expect(await redis.sismember(SESSION_KEYS.agentSessions(name), session_id)).toBe(0);

      await expect(withinDeadline(owner.reconnectSession(session_id))).rejects.toMatchObject({
        code: "SESSION_UNAVAILABLE",
      });
    } finally {
      refresh.mockRestore();
    }
  });

  it("binds an explicit session while another reconnect is paused at continuity lookup", async () => {
    const owner = client({ backgroundRefresh: false });
    const a = await owner.register("both", "bind-a");
    const b = await client({ backgroundRefresh: false }).register("both", "bind-b");
    const gate = pauseOnce();
    const proof = pauseRuntimeProof(owner, new Map([[SESSION_KEYS.runtimeProof(b.name), gate]]));
    const reconnecting = owner.reconnectSession(b.session_id);
    try {
      await gate.waitFor(reconnecting);
      expect(await withinDeadline(bindSession(owner, a.session_id))).toEqual({
        agent: a.name,
        sessionId: a.session_id,
      });
      gate.release();
      await expect(withinDeadline(reconnecting)).resolves.toBe(b.name);
    } finally {
      gate.release();
      proof.mockRestore();
      await withinDeadline(reconnecting).catch(() => {});
    }
  });

  it.each([
    ["closeCurrentSession", "same"],
    ["closeCurrentSession", "different"],
    ["unregister", "same"],
    ["unregister", "different"],
  ] as const)("%s preserves only a different session reconnected before deletion (%s session)", async (end, target) => {
    const holder = client({ backgroundRefresh: false });
    const original = await holder.register("both", "ending-a");
    const sameSession = target === "same";
    const resumed = sameSession
      ? original
      : await client({ backgroundRefresh: false }).register("both", "ending-b");
    const reader = client();
    await withinDeadline(reader.reconnectSession(original.session_id));

    // Pause before close removes membership or unregister deletes the record.
    const gate = pauseOnce();
    const connection = reader.adapterConnection;
    const evalScript = connection.eval.bind(connection);
    const deletionKey = end === "unregister"
      ? SESSION_KEYS.session(original.session_id)
      : SESSION_KEYS.agentSessions(original.name);
    const deletion = vi.spyOn(connection, "eval").mockImplementation(async (...args) => {
      if (args[1] === (end === "unregister" ? 13 : 3) && args[2] === deletionKey) await gate.pause();
      return evalScript(...args);
    });
    const ending = reader[end]();
    try {
      await gate.waitFor(ending);
      await expect(withinDeadline(reader.reconnectSession(resumed.session_id))).resolves.toBe(resumed.name);
      const heartbeatTimer = reader["heartbeatTimer"];
      const leaseTimer = reader.sessions["refreshTimer"];
      expect(heartbeatTimer).toBeTruthy();
      expect(leaseTimer).toBeTruthy();

      gate.release();
      await expect(withinDeadline<string | void>(ending)).resolves.toBe(end === "unregister" ? undefined : original.name);
      expect(await withinDeadline(sessionExists(original.session_id))).toBe(false);
      expect(reader.agentName).toBe(sameSession ? null : resumed.name);
      expect(reader.sessionId).toBe(sameSession ? null : resumed.session_id);
      expect(reader["heartbeatTimer"]).toBe(sameSession ? null : heartbeatTimer);
      expect(reader.sessions["refreshTimer"]).toBe(sameSession ? null : leaseTimer);
      if (!sameSession) expect(await withinDeadline(sessionExists(resumed.session_id))).toBe(true);
    } finally {
      gate.release();
      deletion.mockRestore();
      await withinDeadline<string | void>(ending).catch(() => {});
    }
  });

  it("preserves the published registration when two overlapping reconnects are refused", async () => {
    const b = await client().register("both", "overlap-b");
    const c = await client().register("both", "overlap-c");
    const owner = client();
    const a = await owner.register("both", "overlap-a");
    const observer = vi.fn();
    owner.onIdentityChange(observer);
    const bGate = pauseOnce();
    const cGate = pauseOnce();
    const proof = pauseRuntimeProof(owner, new Map([
      [SESSION_KEYS.runtimeProof(b.name), bGate],
      [SESSION_KEYS.runtimeProof(c.name), cGate],
    ]));
    const allowedFailure = { code: expect.stringMatching(/^(AGENT_NAME_RETIRED|SESSION_UNAVAILABLE)$/) };

    const reconnectingB = owner.reconnectSession(b.session_id);
    try {
      await bGate.waitFor(reconnectingB);
      const reconnectingC = owner.reconnectSession(c.session_id);
      await cGate.waitFor(reconnectingC);
      await redis.set(SESSION_KEYS.retired(c.name), "1");
      cGate.release();
      await expect(withinDeadline(reconnectingC)).rejects.toMatchObject(allowedFailure);

      await redis.set(SESSION_KEYS.retired(b.name), "1");
      bGate.release();
      await expect(withinDeadline(reconnectingB)).rejects.toMatchObject(allowedFailure);
      expect(owner.agentName).toBe(a.name);
      expect(owner.sessionId).toBe(a.session_id);
      expect(owner.ownsRegistration).toBe(true);
      expect(observer).not.toHaveBeenCalled();
    } finally {
      cGate.release();
      bGate.release();
      proof.mockRestore();
    }
  });

  it("rejects a superseded fresh reconnect so the newer valid candidate can publish", async () => {
    const b = await withinDeadline(client().register("both", "fresh-superseded-b"));
    const c = await withinDeadline(client().register("both", "fresh-superseded-c"));
    const borrower = client();
    const observer = vi.fn();
    borrower.onIdentityChange(observer);
    const bGate = pauseOnce();
    const cGate = pauseOnce();
    const proof = pauseRuntimeProof(borrower, new Map([
      [SESSION_KEYS.runtimeProof(b.name), bGate],
      [SESSION_KEYS.runtimeProof(c.name), cGate],
    ]));

    const reconnectingB = borrower.reconnectSession(b.session_id);
    let reconnectingC: Promise<string> | undefined;
    try {
      await bGate.waitFor(reconnectingB);
      reconnectingC = borrower.reconnectSession(c.session_id);
      await cGate.waitFor(reconnectingC);
      // Both sessions remain valid; releasing the superseded B first must not
      // let it publish ahead of the still-pending newer candidate C.
      bGate.release();
      await expect(withinDeadline(reconnectingB)).rejects.toMatchObject({ code: "SESSION_UNAVAILABLE" });
      expect(observer).not.toHaveBeenCalled();
      cGate.release();
      await expect(withinDeadline(reconnectingC)).resolves.toBe(c.name);
      expect(borrower.agentName).toBe(c.name);
      expect(borrower.sessionId).toBe(c.session_id);
      expect(borrower.ownsRegistration).toBe(false);
      expect(observer.mock.calls).toEqual([[c.name, c.session_id]]);
    } finally {
      cGate.release();
      bGate.release();
      await withinDeadline(Promise.allSettled([reconnectingB, reconnectingC])).catch(() => {});
      proof.mockRestore();
    }
  });

  it("publishes a fresh reconnect after a later candidate fails retirement validation", async () => {
    const b = await withinDeadline(client().register("both", "fresh-overlap-b"));
    const c = await withinDeadline(client().register("both", "fresh-overlap-c"));
    const borrower = client();
    const observer = vi.fn();
    borrower.onIdentityChange(observer);
    const bGate = pauseOnce();
    const cGate = pauseOnce();
    const proof = pauseRuntimeProof(borrower, new Map([
      [SESSION_KEYS.runtimeProof(b.name), bGate],
      [SESSION_KEYS.runtimeProof(c.name), cGate],
    ]));

    const reconnectingB = borrower.reconnectSession(b.session_id);
    let reconnectingC: Promise<string> | undefined;
    try {
      await bGate.waitFor(reconnectingB);
      reconnectingC = borrower.reconnectSession(c.session_id);
      await cGate.waitFor(reconnectingC);
      await withinDeadline(redis.set(SESSION_KEYS.retired(c.name), "1"));
      cGate.release();
      await expect(withinDeadline(reconnectingC)).rejects.toMatchObject({ code: "AGENT_NAME_RETIRED" });
      bGate.release();
      await expect(withinDeadline(reconnectingB)).resolves.toBe(b.name);
      expect(borrower.agentName).toBe(b.name);
      expect(borrower.sessionId).toBe(b.session_id);
      expect(borrower.ownsRegistration).toBe(false);
      expect(observer.mock.calls).toEqual([[b.name, b.session_id]]);
    } finally {
      cGate.release();
      bGate.release();
      await withinDeadline(Promise.allSettled([reconnectingB, reconnectingC])).catch(() => {});
      proof.mockRestore();
    }
  });

  it.each(["shutdown", "forceDisconnect"] as const)(
    "publishes a null identity when releasing a borrowed session after %s", async (close) => {
      const session = await withinDeadline(client().register("both", "release-after-close"));
      const borrower = client();
      await withinDeadline(borrower.reconnectSession(session.session_id));
      const observer = vi.fn();
      borrower.onIdentityChange(observer);

      await withinDeadline(Promise.resolve(borrower[close]()));
      await expect(withinDeadline(borrower.releaseOwnedRegistration())).resolves.toBeNull();
      expect(observer.mock.calls).toEqual([[null, null]]);
      expect(borrower.agentName).toBeNull();
      expect(borrower.sessionId).toBeNull();
      expect(await withinDeadline(sessionExists(session.session_id))).toBe(true);
    },
  );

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

  describe("identity state after ending the current identity", () => {
    /** The documented identity state; no public accessor exists for it. */
    const stateOf = (c: RedisClient) => (c as unknown as { _ownership: "owned" | "borrowed" | null })._ownership;

    /** A guest session resumed by id, with no registration of its own. */
    async function borrowedOnly(name: string) {
      const owner = client();
      const session = await owner.register("both", name);
      const guest = client();
      await guest.reconnectSession(session.session_id);
      expect(stateOf(guest)).toBe("borrowed");
      return { guest };
    }

    it("close_session on a borrowed identity leaves no identity, not a stale borrowed", async () => {
      const { guest } = await borrowedOnly("borrow-close");
      expect(await guest.closeCurrentSession()).toBe("borrow-close");
      expect(guest.registered).toBe(false);
      expect(guest.ownsRegistration).toBe(false);
      expect(stateOf(guest), "'none' after a close, as the lifecycle doc states").toBeNull();
    });

    it("unregister on a borrowed identity leaves no identity, not a stale borrowed", async () => {
      const { guest } = await borrowedOnly("borrow-unregister");
      await guest.unregister();
      expect(guest.registered).toBe(false);
      expect(guest.ownsRegistration).toBe(false);
      expect(stateOf(guest), "'none' after an unregister, as the lifecycle doc states").toBeNull();
    });

    it("a retained owned registration survives either path as owned", async () => {
      const c = client();
      const owned = await c.register("both", "retain-owned-a");
      const holder = client();
      const b = await holder.register("both", "retain-borrowed-b");
      await c.reconnectSession(b.session_id);
      expect(stateOf(c)).toBe("borrowed");

      await c.closeCurrentSession();
      // The borrow is gone but A is still ours: "owned", never "none" or "borrowed".
      expect(stateOf(c), "the owned registration is retained for teardown").toBe("owned");
      expect(c.ownsRegistration).toBe(true);
      expect(await sessionExists(owned.session_id)).toBe(true);

      await c.releaseOwnedRegistration();
      expect(stateOf(c)).toBeNull();
      expect(await sessionExists(owned.session_id), "teardown still releases it").toBe(false);
    });
  });

  describe("fenced adoption of a borrowed provisional session", () => {
    async function prepareProvisional(c: RedisClient, holder: RedisClient) {
      const provisional = await holder.register("both", "adopt-provisional");

      // An idle target: a registry entry but no heartbeat, lease, claim or
      // runtime binding, so the occupancy guard sees it as free.
      await redis.hset(
        SESSION_KEYS.registry,
        "adopt-target",
        JSON.stringify({ name: "adopt-target", role: "both", registered_at: new Date().toISOString(), pid: 1 }),
      );
      const mappingKey = SESSION_KEYS.runtimeBinding("adopt-fixture-mapping");
      const expectedMapping = JSON.stringify({ agent: "adopt-target" });
      await redis.set(mappingKey, expectedMapping);

      return {
        sessionId: provisional.session_id,
        adopt: () => c.adoptIdentity("adopt-provisional", "adopt-target", mappingKey, expectedMapping),
      };
    }

    async function borrowProvisional(c: RedisClient, holder = client()) {
      const fixture = await prepareProvisional(c, holder);
      if (c !== holder) await c.reconnectSession(fixture.sessionId);
      return fixture;
    }

    it("completes both callers when another client adopts during a joined reconnect", async () => {
      const owner = client();
      const reader = client();
      const { sessionId, adopt } = await borrowProvisional(owner, owner);
      const proofGate = pauseOnce();
      const proof = pauseRuntimeProof(reader, new Map([
        [SESSION_KEYS.runtimeProof("adopt-provisional"), proofGate],
      ]));
      const observer = vi.fn();
      reader.onIdentityChange(observer);

      const reconnecting = reader.reconnectSession(sessionId);
      try {
        await proofGate.waitFor(reconnecting);
        const settled = vi.fn();
        const ensuring = reader.ensureSession(sessionId);
        void ensuring.then(settled, settled);
        // Drain cached Redis reads before adopting while continuity is paused.
        await reader.adapterConnection.ping();
        await new Promise<void>((resolve) => { setImmediate(resolve); });
        expect(settled).not.toHaveBeenCalled();

        await adopt();
        expect(await redis.hget(SESSION_KEYS.session(sessionId), "agent_name")).toBe("adopt-target");
        proofGate.release();

        await expect(withinDeadline(Promise.all([reconnecting, ensuring])))
          .resolves.toEqual(["adopt-target", undefined]);
        expect(reader.agentName).toBe("adopt-target");
        expect(reader.sessionId).toBe(sessionId);
        expect(reader.ownsRegistration).toBe(false);
        expect(observer).toHaveBeenCalledWith("adopt-target", sessionId);
        expect(observer.mock.calls.every(([name]) => name === "adopt-target")).toBe(true);
      } finally {
        proofGate.release();
        proof.mockRestore();
      }
    });

    it.each(["before reconnect", "during retirement check", "during continuity", "with refresh disabled"] as const)(
      "publishes the adopted name after cross-transport adoption %s",
      async (timing) => {
        const backgroundRefresh = timing !== "with refresh disabled";
        const owner = client({ backgroundRefresh });
        const reader = client({ backgroundRefresh });
        const { sessionId, adopt } = await borrowProvisional(owner, owner);
        if (!backgroundRefresh) owner.stopBackgroundRefresh();
        const observed: (string | null)[] = [];
        reader.onIdentityChange((name) => observed.push(name));
        const isRetired = reader.sessions.isRetired.bind(reader.sessions);
        const connection = reader.adapterConnection;
        const get = connection.get.bind(connection);
        const retirement = vi.spyOn(reader.sessions, "isRetired");
        const proofRead = vi.spyOn(connection, "get");
        try {
          if (timing === "before reconnect") await adopt();
          if (timing === "during retirement check") {
            retirement.mockImplementationOnce(async (name) => {
              expect(name).toBe("adopt-provisional");
              await adopt();
              expect(await heartbeatAlive("adopt-provisional")).toBe(false);
              return isRetired(name);
            });
          }
          if (timing === "during continuity" || !backgroundRefresh) {
            proofRead.mockImplementationOnce(async (key) => {
              expect(key).toBe(SESSION_KEYS.runtimeProof("adopt-provisional"));
              await adopt();
              if (!backgroundRefresh) {
                owner.stopBackgroundRefresh();
                await owner.adapterConnection.ping();
                await redis.del(SESSION_KEYS.heartbeat("adopt-target"), SESSION_KEYS.lease(sessionId));
              }
              return get(key);
            });
          }
          expect(await reader.reconnectSession(sessionId)).toBe("adopt-target");
          expect(await redis.hget(SESSION_KEYS.session(sessionId), "agent_name")).toBe("adopt-target");
          expect(reader.agentName).toBe("adopt-target");
          expect(reader.ownsRegistration).toBe(false);
          expect(observed).toEqual(["adopt-target"]);
          await connection.ping();
          expect(await heartbeatAlive("adopt-provisional")).toBe(false);
          if (!backgroundRefresh) {
            expect(await heartbeatAlive("adopt-target")).toBe(false);
            expect(await redis.exists(SESSION_KEYS.lease(sessionId))).toBe(0);
            expect(reader.sessions).toHaveProperty("refreshTimer", null);
            expect(reader).toHaveProperty("heartbeatTimer", null);
          }
        } finally {
          retirement.mockRestore();
          proofRead.mockRestore();
        }
      },
    );

    it("renews a current heartbeat and refuses the same tick after cross-transport adoption", async () => {
      const owner = client();
      const reader = client();
      const { sessionId, adopt } = await borrowProvisional(owner, owner);
      const interval = vi.spyOn(globalThis, "setInterval");
      let tick: () => unknown;
      try {
        expect(await reader.reconnectSession(sessionId)).toBe("adopt-provisional");
        const heartbeat = interval.mock.results.findIndex(({ value }) =>
          value === (reader as unknown as { heartbeatTimer: unknown }).heartbeatTimer);
        expect(heartbeat).toBeGreaterThanOrEqual(0);
        tick = interval.mock.calls[heartbeat]![0] as () => unknown;
      } finally {
        interval.mockRestore();
      }
      await redis.del(SESSION_KEYS.heartbeat("adopt-provisional"));
      await tick();
      expect(await heartbeatAlive("adopt-provisional")).toBe(true);

      const observed: (string | null)[] = [];
      reader.onIdentityChange((name) => observed.push(name));
      const connection = reader.adapterConnection;
      const evalScript = connection.eval.bind(connection);
      const cachedRead = vi.spyOn(connection, "eval").mockImplementationOnce(async (...args) => {
        const name = "adopt-provisional";
        expect(args.slice(-3)).toEqual(["", name, sessionId]);
        await adopt();
        expect(await heartbeatAlive(name)).toBe(false);
        await tick();
        expect(await heartbeatAlive(name)).toBe(false);
        const result = await evalScript(...args);
        expect(result).toBe(0);
        return result;
      });
      try {
        await reader.ensureSession(sessionId);
        expect(observed).toEqual(["adopt-target"]);
        expect(reader.agentName).toBe("adopt-target");
        expect(reader.ownsRegistration).toBe(false);
      } finally {
        cachedRead.mockRestore();
      }
    });

    it("keeps the adopted session lease refreshing when reconnect is paused during continuity", async () => {
      const c = client();
      const { sessionId, adopt } = await prepareProvisional(c, client());
      const connection = c.adapterConnection;
      const get = connection.get.bind(connection);
      let signalProofRead!: () => void;
      let releaseProof!: () => void;
      const proofRead = new Promise<void>((resolve) => { signalProofRead = resolve; });
      const gate = new Promise<void>((resolve) => { releaseProof = resolve; });
      const read = vi.spyOn(connection, "get").mockImplementation(async (key) => {
        if (key === SESSION_KEYS.runtimeProof("adopt-provisional")) {
          signalProofRead();
          await gate;
        }
        return get(key);
      });

      const reconnecting = c.reconnectSession(sessionId);
      try {
        await Promise.race([
          proofRead,
          reconnecting.then(() => { throw new Error("Reconnect finished before the gated proof read"); }),
        ]);
        expect(c.sessionId).toBe(sessionId);
        expect(c.agentName).toBe("adopt-provisional");
        expect(c.sessions).toHaveProperty("refreshTimer", null);
        await adopt();
        releaseProof();
        await expect(reconnecting).resolves.toBe("adopt-target");
        expect(c.ownsRegistration).toBe(true);
        expect(c.sessions).toHaveProperty("refreshSessionId", sessionId);
        expect(c.sessions).toHaveProperty("refreshTimer", expect.anything());
      } finally {
        releaseProof();
        await reconnecting.catch(() => {});
        read.mockRestore();
      }
    });

    it.each([
      { ownership: "borrowed", teardown: "after the reply" },
      { ownership: "owned", teardown: "after the reply" },
      { ownership: "borrowed", teardown: "during the delayed reply" },
      { ownership: "owned", teardown: "during the delayed reply" },
    ])("releases a $ownership source after reconnecting elsewhere with teardown $teardown", async ({ ownership, teardown }) => {
      const c = client();
      const replacement = await client().register("both", "adopt-replacement");
      const { sessionId, adopt } = await borrowProvisional(c, ownership === "owned" ? c : undefined);
      const observer = vi.fn();
      c.onIdentityChange(observer);

      let signalReply!: () => void;
      let releaseReply!: () => void;
      const replyReady = new Promise<void>((resolve) => { signalReply = resolve; });
      const gate = new Promise<void>((resolve) => { releaseReply = resolve; });
      const connection = c.adapterConnection;
      const evalScript = connection.eval.bind(connection);
      const evalSpy = vi.spyOn(connection, "eval").mockImplementationOnce(async (...args) => {
        const result = await evalScript(...args);
        expect(result).toBe(1);
        signalReply();
        await gate;
        return result;
      });

      const adopting = adopt();
      let releasing: Promise<string | null> | undefined;
      try {
        await Promise.race([replyReady, adopting.then(() => { throw new Error("Adoption finished before the gated reply"); })]);
        expect(await c.reconnectSession(replacement.session_id)).toBe(replacement.name);
        // The stale adoption reply will not start a target heartbeat. Seed one
        // to verify that teardown frees the target when it closes the last session.
        await redis.set(SESSION_KEYS.heartbeat("adopt-target"), "1", "EX", 60);
        const heartbeatTimer = c["heartbeatTimer"];
        if (teardown === "during the delayed reply") {
          releasing = c.releaseOwnedRegistration();
          expect(c["heartbeatTimer"]).toBe(heartbeatTimer);
        }
        releaseReply();
        if (!releasing) {
          await adopting;
          expect(c.agentName).toBe(replacement.name);
          expect(c.sessionId).toBe(replacement.session_id);
          expect(c.ownsRegistration).toBe(false);
          expect(c["heartbeatTimer"]).toBe(heartbeatTimer);
          expect(observer.mock.calls).toEqual([[replacement.name, replacement.session_id]]);
          expect(await redis.hget(SESSION_KEYS.session(sessionId), "agent_name")).toBe("adopt-target");
          releasing = c.releaseOwnedRegistration();
        }

        const [, released] = await Promise.all([adopting, releasing]);
        // The replacement is borrowed and the adopted session is retained for
        // cleanup, so there is no primary owned registration to return.
        expect(released).toBeNull();
        expect(await sessionExists(sessionId)).toBe(false);
        expect(await redis.sismember(SESSION_KEYS.agentSessions("adopt-target"), sessionId)).toBe(0);
        expect(await heartbeatAlive("adopt-target")).toBe(false);
        expect(await redis.hget(SESSION_KEYS.session(replacement.session_id), "agent_name")).toBe(replacement.name);
        expect(await redis.exists(SESSION_KEYS.lease(replacement.session_id))).toBe(1);
        expect(await heartbeatAlive(replacement.name)).toBe(true);
      } finally {
        releaseReply();
        await Promise.allSettled([adopting, releasing]);
        evalSpy.mockRestore();
      }
    });

    it("shuts down refresh timers while release waits for a stalled adoption reply", async () => {
      const c = client();
      const { sessionId, adopt } = await borrowProvisional(c, c);
      const heartbeatTimer = c["heartbeatTimer"];
      const leaseTimer = c.sessions["refreshTimer"];
      expect(heartbeatTimer).toBeTruthy();
      expect(leaseTimer).toBeTruthy();

      let signalReply!: () => void;
      const replyReady = new Promise<void>((resolve) => { signalReply = resolve; });
      // Redis commits the adoption, but the client never receives the reply.
      const stalledReply = new Promise<never>(() => {});
      const connection = c.adapterConnection;
      const evalScript = connection.eval.bind(connection);
      const evalSpy = vi.spyOn(connection, "eval").mockImplementationOnce(async (...args) => {
        expect(await evalScript(...args)).toBe(1);
        signalReply();
        return stalledReply;
      });
      const clear = vi.spyOn(globalThis, "clearInterval");
      const releaseSettled = vi.fn();
      let watchdog!: ReturnType<typeof setTimeout>;
      const deadline = new Promise<never>((_, reject) => {
        watchdog = setTimeout(() => reject(new Error("Stalled adoption test exceeded its deadline")), 3_000);
      });
      try {
        const adopting = adopt();
        await Promise.race([
          replyReady,
          adopting.then(() => { throw new Error("Adoption settled before the reply stalled"); }),
          deadline,
        ]);
        void c.releaseOwnedRegistration().then(releaseSettled, releaseSettled);
        await connection.ping();
        expect(releaseSettled).not.toHaveBeenCalled();
        expect(clear).not.toHaveBeenCalledWith(heartbeatTimer);
        expect(clear).not.toHaveBeenCalledWith(leaseTimer);

        await Promise.race([c.shutdown(500), deadline]);
        expect(clear).toHaveBeenCalledWith(heartbeatTimer);
        expect(clear).toHaveBeenCalledWith(leaseTimer);
        expect(c.sessions).toHaveProperty("refreshTimer", null);
        expect(await redis.hget(SESSION_KEYS.session(sessionId), "agent_name")).toBe("adopt-target");
        expect(await redis.sismember(SESSION_KEYS.agentSessions("adopt-target"), sessionId)).toBe(1);
        expect(await redis.exists(SESSION_KEYS.lease(sessionId))).toBe(1);
        expect(releaseSettled).not.toHaveBeenCalled();
      } finally {
        clearTimeout(watchdog);
        clear.mockRestore();
        evalSpy.mockRestore();
        c.forceDisconnect();
      }
    });

    it("does not restart refresh or notify when a committed adoption reply arrives after shutdown", async () => {
      const owner = client({ backgroundRefresh: true });
      const { adopt } = await borrowProvisional(owner, owner);
      const observer = vi.fn();
      owner.onIdentityChange(observer);
      const gate = pauseOnce();
      const connection = owner.adapterConnection;
      const evalScript = connection.eval.bind(connection);
      const paused = vi.spyOn(connection, "eval").mockImplementationOnce(async (...args) => {
        const reply = await evalScript(...args);
        expect(reply).toBe(1);
        await gate.pause();
        return reply;
      });
      const lease = vi.spyOn(owner.sessions, "startLeaseRefresh");
      const adopting = adopt();
      try {
        await gate.waitFor(adopting);
        await withinDeadline(owner.shutdown(500));
        gate.release();
        await withinDeadline(adopting);
        expect(lease).not.toHaveBeenCalled();
        expect(owner["heartbeatTimer"]).toBeNull();
        expect(observer).not.toHaveBeenCalled();
      } finally {
        gate.release();
        await withinDeadline(adopting).catch(() => {});
        lease.mockRestore();
        paused.mockRestore();
        owner.forceDisconnect();
      }
    });

    it("preserves the adopted binding and lease when a stale close reaches Redis", async () => {
      const c = client({ backgroundRefresh: true });
      const { sessionId, adopt } = await withinDeadline(borrowProvisional(c, c));
      const originalTimer = c.sessions["refreshTimer"];
      expect(originalTimer).toBeTruthy();

      const gate = pauseOnce();
      const connection = c.adapterConnection;
      const evalScript = connection.eval.bind(connection);
      const paused = vi.spyOn(connection, "eval").mockImplementation(async (...args) => {
        // Adoption still needs the provisional membership as proof of ownership.
        if (args[1] === 3 && args[2] === SESSION_KEYS.agentSessions("adopt-provisional") && args[5] === sessionId) {
          await gate.pause();
        }
        return evalScript(...args);
      });

      const close = c.closeCurrentSession();
      try {
        await gate.waitFor(close);
        expect(c.sessions["refreshTimer"]).toBeNull();
        await withinDeadline(adopt());
        const adoptedTimer = c.sessions["refreshTimer"];
        expect(adoptedTimer).toBeTruthy();
        expect(adoptedTimer).not.toBe(originalTimer);

        gate.release();
        await expect(withinDeadline(close)).resolves.toBe("adopt-provisional");
        expect(c.agentName).toBe("adopt-target");
        expect(c.sessionId).toBe(sessionId);
        expect(c.ownsRegistration).toBe(true);
        expect(await redis.hget(SESSION_KEYS.session(sessionId), "agent_name")).toBe("adopt-target");
        expect(await redis.sismember(SESSION_KEYS.agentSessions("adopt-target"), sessionId)).toBe(1);
        expect(await redis.sismember(SESSION_KEYS.agentSessions("adopt-provisional"), sessionId)).toBe(0);
        expect(await redis.exists(SESSION_KEYS.lease(sessionId))).toBe(1);
        expect(c.sessions["refreshSessionId"]).toBe(sessionId);
        expect(c.sessions["refreshTimer"]).toBe(adoptedTimer);
      } finally {
        gate.release();
        await withinDeadline(close).catch(() => {});
        paused.mockRestore();
        c.forceDisconnect();
      }
    });

    it("fences a store close that reaches Redis after the session moves to the adopted name", async () => {
      const c = client();
      const { sessionId, adopt } = await withinDeadline(borrowProvisional(c, c));
      const gate = pauseOnce();
      const connection = c.adapterConnection;
      const evalScript = connection.eval.bind(connection);
      const paused = vi.spyOn(connection, "eval").mockImplementation(async (...args) => {
        const [, keyCount, sessionKey, leaseKey, retiredKey, id, name] = args;
        if (keyCount === 3
          && sessionKey === SESSION_KEYS.session(sessionId)
          && leaseKey === SESSION_KEYS.lease(sessionId)
          && retiredKey === SESSION_KEYS.retired("adopt-provisional")
          && id === sessionId && name === "adopt-provisional") {
          await gate.pause();
        }
        return evalScript(...args);
      });

      // Close through the store so the provisional membership remains available for adoption.
      const close = c.sessions.closeSession(sessionId, "adopt-provisional");
      try {
        await gate.waitFor(close);
        await withinDeadline(adopt());

        gate.release();
        await expect(withinDeadline(close)).resolves.toBeNull();
        await expect(withinDeadline(c.sessions.getSession(sessionId))).resolves.toMatchObject({
          session_id: sessionId,
          agent_name: "adopt-target",
        });
      } finally {
        gate.release();
        await withinDeadline(close).catch(() => {});
        paused.mockRestore();
      }
    });

    it.each(["unchanged", "renamed by a peer"] as const)(
      "clears the prior registration's refresh timer when adopting with background refresh disabled and the prior name is %s",
      async (priorNameState) => {
        const c = client({ backgroundRefresh: false });
        const owned = await withinDeadline(c.register("both", "adopt-owned"));
        const timer = c.sessions["refreshTimer"];
        expect(timer).toBeTruthy();
        expect(c.sessions["refreshSessionId"]).toBe(owned.session_id);

        const { sessionId, adopt } = await withinDeadline(borrowProvisional(c));
        expect(c.sessionId).toBe(sessionId);
        expect(c.ownsRegistration).toBe(false);
        expect(c.sessions["refreshTimer"]).toBe(timer);
        expect(c.sessions["refreshSessionId"]).toBe(owned.session_id);

        const renamed = "adopt-owned-renamed";
        const ownedKey = SESSION_KEYS.session(owned.session_id);
        if (priorNameState === "renamed by a peer") {
          // Model a completed peer move while this client is borrowing B.
          await redis.hset(ownedKey, "agent_name", renamed);
          await redis.srem(SESSION_KEYS.agentSessions(owned.name), owned.session_id);
          await redis.sadd(SESSION_KEYS.agentSessions(renamed), owned.session_id);
        }

        await withinDeadline(adopt());
        expect(c.agentName).toBe("adopt-target");
        expect(c.ownsRegistration).toBe(true);
        expect(c.sessions["refreshTimer"]).toBeNull();
        expect(c.sessions["refreshSessionId"]).toBeNull();
        if (priorNameState === "renamed by a peer") {
          expect(await withinDeadline(redis.hget(ownedKey, "agent_name"))).toBe(renamed);
          expect(await withinDeadline(redis.sismember(SESSION_KEYS.agentSessions(renamed), owned.session_id))).toBe(1);
        } else {
          expect(await withinDeadline(sessionExists(owned.session_id))).toBe(false);
          expect(await withinDeadline(heartbeatAlive(owned.name))).toBe(false);
        }
      },
    );

    it("ends a reconnect to the prior registration while preserving ownership of the adopted session", async () => {
      const c = client({ backgroundRefresh: true });
      const owned = await withinDeadline(c.register("both", "adopt-owned"));
      const { sessionId, adopt } = await withinDeadline(borrowProvisional(c));

      const gate = pauseOnce();
      const connection = c.adapterConnection;
      const evalScript = connection.eval.bind(connection);
      const paused = vi.spyOn(connection, "eval").mockImplementation(async (...args) => {
        if (args[1] === 3 && args[2] === SESSION_KEYS.agentSessions(owned.name) && args[5] === owned.session_id) {
          await gate.pause();
        }
        return evalScript(...args);
      });

      const adopting = adopt();
      try {
        await gate.waitFor(adopting);
        expect(c.agentName).toBe("adopt-target");
        const timerBeforeReconnect = c.sessions["refreshTimer"];
        await expect(withinDeadline(c.reconnectSession(owned.session_id))).resolves.toBe(owned.name);
        expect(c.sessionId).toBe(owned.session_id);
        expect(c.sessions["refreshSessionId"]).toBe(owned.session_id);
        expect(c.sessions["refreshTimer"]).toBeTruthy();
        expect(c.sessions["refreshTimer"]).not.toBe(timerBeforeReconnect);

        gate.release();
        await withinDeadline(adopting);
        expect(await withinDeadline(sessionExists(owned.session_id))).toBe(false);
        expect(c.agentName).toBeNull();
        expect(c.sessionId).toBeNull();
        expect(c.sessions["refreshTimer"]).toBeNull();
        expect(c.sessions["refreshSessionId"]).toBeNull();
        expect(await withinDeadline(sessionExists(sessionId))).toBe(true);
        await expect(withinDeadline(c.releaseOwnedRegistration())).resolves.toBe("adopt-target");
        expect(await withinDeadline(sessionExists(sessionId))).toBe(false);
      } finally {
        gate.release();
        await withinDeadline(adopting).catch(() => {});
        paused.mockRestore();
      }
    });

    it("releases a registration this connection already owned, so nothing is orphaned", async () => {
      const c = client();
      const owned = await c.register("both", "adopt-owned");
      const { adopt } = await borrowProvisional(c);
      await adopt();
      expect(c.ownsRegistration, "the adopted registration is owned").toBe(true);

      // Teardown releases the adopted registration AND the earlier owned one: the
      // adoption transferred only the source, so A must not be left orphaned with
      // its session record and membership alive and no owner to free its name.
      await c.releaseOwnedRegistration();
      expect(await sessionExists(owned.session_id), "the earlier owned registration is released").toBe(false);
      expect(await redis.sismember(SESSION_KEYS.agentSessions("adopt-owned"), owned.session_id)).toBe(0);
      expect(await heartbeatAlive("adopt-owned"), "its name is freed now, not on the TTL").toBe(false);
      expect(await registryEntry("adopt-owned"), "non-destructive: the mailbox outlives the session").toBeTruthy();
    });

    it("retains ownership when cached validation overlaps local adoption", async () => {
      const c = client();
      const { sessionId, adopt } = await borrowProvisional(c);
      const connection = c.adapterConnection;
      const evalScript = connection.eval.bind(connection);
      let readStarted!: () => void;
      let releaseRead!: () => void;
      const started = new Promise<void>((resolve) => { readStarted = resolve; });
      const gate = new Promise<void>((resolve) => { releaseRead = resolve; });
      const cachedRead = vi.spyOn(connection, "eval").mockImplementationOnce(async (...args) => {
        expect(args.slice(-3)).toEqual(["", "adopt-provisional", sessionId]);
        readStarted();
        await gate;
        const result = await evalScript(...args);
        expect(result).toBe(0);
        expect(await redis.hget(SESSION_KEYS.session(sessionId), "agent_name")).toBe("adopt-target");
        return result;
      });

      const ensuring = c.ensureSession(sessionId);
      try {
        await Promise.race([started, ensuring.then(() => { throw new Error("ensureSession finished before the gated read"); })]);
        await adopt();
        releaseRead();
        await expect(ensuring).resolves.toBeUndefined();
        expect(c.agentName).toBe("adopt-target");
        expect(c.ownsRegistration).toBe(true);
        expect(await c.releaseOwnedRegistration()).toBe("adopt-target");
        expect(await sessionExists(sessionId)).toBe(false);
      } finally {
        releaseRead();
        await ensuring.catch(() => {});
        cachedRead.mockRestore();
      }
    });

    it.each([
      ["ensureSession", "cached read"],
      ["ensureSession", "reconnect retirement read"],
      ["reconnectSession", "reconnect retirement read"],
    ] as const)(
      "%s rechecks retirement and retains ownership when local adoption overlaps the %s",
      async (resume, window) => {
        const c = client();
        const { sessionId, adopt } = await borrowProvisional(c);
        let readStarted!: () => void;
        let releaseRead!: () => void;
        const started = new Promise<void>((resolve) => { readStarted = resolve; });
        const gate = new Promise<void>((resolve) => { releaseRead = resolve; });
        const isRetired = c.sessions.isRetired.bind(c.sessions);
        const connection = c.adapterConnection;
        const evalScript = connection.eval.bind(connection);
        const cachedRead = resume === "ensureSession" ? vi.spyOn(connection, "eval") : undefined;
        const retirement = window === "reconnect retirement read"
          ? vi.spyOn(c.sessions, "isRetired")
          : undefined;
        if (window === "cached read") {
          cachedRead?.mockImplementationOnce(async (...args) => {
            expect(args.slice(-3)).toEqual(["", "adopt-provisional", sessionId]);
            const result = await evalScript(...args);
            expect(result).toBe(1);
            readStarted();
            await gate;
            return result;
          });
        } else {
          cachedRead?.mockResolvedValueOnce(0);
        }
        retirement?.mockImplementationOnce(async (name) => {
          const retired = await isRetired(name);
          readStarted();
          await gate;
          return retired;
        });

        const pending = c[resume](sessionId).catch((error: unknown) => error);
        try {
          await Promise.race([started, pending.then(() => { throw new Error("Resume finished before the gated read"); })]);
          await adopt();
          await redis.set(SESSION_KEYS.retired("adopt-target"), "1");
          releaseRead();
          expect(await pending).toMatchObject({ code: "AGENT_NAME_RETIRED", details: { name: "adopt-target" } });
          expect(c.agentName).toBe("adopt-target");
          expect(c.ownsRegistration).toBe(true);
          await redis.del(SESSION_KEYS.retired("adopt-target"));
          await expect(c.ensureSession(sessionId)).resolves.toBeUndefined();
          expect(await c.releaseOwnedRegistration()).toBe("adopt-target");
          expect(await sessionExists(sessionId)).toBe(false);
        } finally {
          releaseRead();
          await pending;
          retirement?.mockRestore();
          cachedRead?.mockRestore();
        }
      },
    );
  });

  describe("final teardown retries a transient close", () => {
    it("releases the owned session in the same teardown call after one failure", async () => {
      const c = client();
      const owned = await c.register("both", "teardown-retry");
      // The transport's onclose calls releaseOwnedRegistration() ONCE and then
      // shuts down, so the retry has to happen inside that call.
      const spy = vi.spyOn(SessionStore.prototype, "closeSession").mockRejectedValueOnce(new Error("transient redis failure"));
      try {
        expect(await c.releaseOwnedRegistration()).toBe("teardown-retry");
        expect(spy, "the close was attempted again, not swallowed").toHaveBeenCalledTimes(2);
        expect(await sessionExists(owned.session_id), "released by the retry, in this same teardown").toBe(false);
        expect(await redis.sismember(SESSION_KEYS.agentSessions("teardown-retry"), owned.session_id)).toBe(0);
      } finally {
        spy.mockRestore();
      }
    });

    it("stays bounded when every attempt fails, then a later close still releases it", async () => {
      const c = client();
      const owned = await c.register("both", "teardown-giveup");
      const spy = vi.spyOn(SessionStore.prototype, "closeSession").mockRejectedValue(new Error("redis down"));
      try {
        await c.releaseOwnedRegistration();
        expect(spy.mock.calls.length, "bounded: exactly the configured attempts, no unbounded loop").toBe(3);
      } finally {
        spy.mockRestore();
      }
      // Every attempt failed, so the entry is retained rather than dropped...
      expect(await sessionExists(owned.session_id), "a total failure leaves it for later").toBe(true);
      // ...and that retention is reachable: the next close releases it.
      await c.releaseOwnedRegistration();
      expect(await sessionExists(owned.session_id), "a later teardown and not a forgotten leak").toBe(false);
      expect(await redis.sismember(SESSION_KEYS.agentSessions("teardown-giveup"), owned.session_id)).toBe(0);
    });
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

    it("a transient lookup failure at final teardown is retried and the retained session released", async () => {
      const { c, first } = await reRegistered("same-retry");
      // Teardown runs once and the transport then shuts down, so the lookup must
      // be retried inside this call, exactly like the close.
      const spy = vi.spyOn(SessionStore.prototype, "getSession").mockRejectedValueOnce(new Error("transient redis failure"));
      try {
        expect(await c.releaseOwnedRegistration()).toBe("same-retry");
        expect(spy, "the lookup was attempted again, not re-retained").toHaveBeenCalledTimes(2);
        expect(await sessionExists(first.session_id), "released by the retry, in this same teardown").toBe(false);
        expect(await redis.sismember(SESSION_KEYS.agentSessions("same-retry"), first.session_id)).toBe(0);
        expect(await heartbeatAlive("same-retry"), "the name is freed now").toBe(false);
      } finally {
        spy.mockRestore();
      }
    });

    it("a lookup that fails on every teardown attempt stays bounded and tracked for a later close", async () => {
      const { c, first } = await reRegistered("same-lookup-down");
      const spy = vi.spyOn(SessionStore.prototype, "getSession").mockRejectedValue(new Error("redis down"));
      try {
        await c.releaseOwnedRegistration();
        expect(spy.mock.calls.length, "bounded: exactly the configured attempts").toBe(3);
      } finally {
        spy.mockRestore();
      }
      expect(await sessionExists(first.session_id), "a total failure does not drop it from tracking").toBe(true);
      await c.releaseOwnedRegistration();
      expect(await sessionExists(first.session_id), "a later teardown releases it").toBe(false);
    });

    it("an interactive close makes one lookup attempt and keeps the retained session for teardown", async () => {
      const { c, first } = await reRegistered("same-close-once");
      const spy = vi.spyOn(SessionStore.prototype, "getSession").mockRejectedValueOnce(new Error("transient redis failure"));
      try {
        await c.closeCurrentSession();
        expect(spy, "interactive paths do not retry").toHaveBeenCalledTimes(1);
        expect(await sessionExists(first.session_id), "kept, not dropped").toBe(true);
      } finally {
        spy.mockRestore();
      }
      await c.releaseOwnedRegistration();
      expect(await sessionExists(first.session_id), "teardown releases what the close kept").toBe(false);
      expect(await redis.sismember(SESSION_KEYS.agentSessions("same-close-once"), first.session_id)).toBe(0);
    });

    it("unregister deletes the name's records exactly once, after closing retained sessions", async () => {
      const { c, first, second } = await reRegistered("same-once");
      const del = vi.spyOn(
        c as unknown as { deleteRegistration: (name: string, sessionId: string) => Promise<void> },
        "deleteRegistration",
      );
      try {
        await c.unregister();
        // One name-keyed delete only: retained ids share that one registry/mailbox,
        // so a per-entry delete could race a mailbox recreated between deletes.
        expect(del, "the targeted name is deleted once, not once per retained session").toHaveBeenCalledTimes(1);
        expect(del.mock.calls[0], "for the CURRENT session, with retained ones already closed").toEqual([
          "same-once",
          second.session_id,
        ]);
        expect(await sessionExists(first.session_id), "the retained session was closed by the cleanup").toBe(false);
      } finally {
        del.mockRestore();
      }
    });

    it("unregister removes every key of the targeted name, retained session included", async () => {
      const { c, first, second } = await reRegistered("same-full");
      await redis.rpush(
        SESSION_KEYS.queue("same-full"),
        JSON.stringify({ id: "q-full", from: "t", to: "same-full", type: "task", payload: {} }),
      );
      await c.unregister();

      // Nothing of the name survives: not just the session records, but every
      // name-keyed structure (the same-name mailbox really is deleted by target).
      expect(await redis.hget(SESSION_KEYS.registry, "same-full")).toBeNull();
      for (const [label, key] of [
        ["queue", SESSION_KEYS.queue("same-full")],
        ["mailbox meta", SESSION_KEYS.mailboxMeta("same-full")],
        ["heartbeat", SESSION_KEYS.heartbeat("same-full")],
        ["inbox events", SESSION_KEYS.inboxEvents("same-full")],
      ] as const) {
        expect(await redis.exists(key), `${label} removed`).toBe(0);
      }
      for (const [label, id] of [["retained", first.session_id], ["current", second.session_id]] as const) {
        expect(await redis.exists(SESSION_KEYS.session(id)), `${label} session removed`).toBe(0);
        expect(await redis.exists(SESSION_KEYS.lease(id)), `${label} lease removed`).toBe(0);
      }
      expect(await redis.scard(SESSION_KEYS.agentSessions("same-full"))).toBe(0);
    });

    it("unregister never destroys a DIFFERENT name this connection still retains", async () => {
      const c = client();
      // Two registrations of one name: the earlier session is retained under that
      // name (a rename of an owned name with co-holders is refused, so borrow).
      const earlier = await c.register("both", "retain-other");
      expect((await c.register("both", "retain-other")).session_id).not.toBe(earlier.session_id);
      const holder = client();
      const borrowed = await holder.register("both", "retain-borrowed");
      await c.reconnectSession(borrowed.session_id);
      await c.register("both", "retain-current");
      await c.unregister();

      // Destructive only for the targeted name: the retained OTHER name keeps its
      // registry entry and mailbox, which this unregister never targeted.
      expect(await registryEntry("retain-current")).toBeNull();
      expect(await mailboxExists("retain-current")).toBe(false);
      expect(await registryEntry("retain-other"), "a different name is not destroyed").toBeTruthy();
      expect(await mailboxExists("retain-other"), "its mailbox survives").toBe(true);
      expect(await sessionExists(earlier.session_id), "but its session is released").toBe(false);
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
