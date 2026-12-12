/**
 * Decision P1 (docs/design/PRIORITIES.md): claim_tasks returns every waking
 * entry ahead of any quiet entry, arrival order within each class. The cap,
 * admission and wake timing are unchanged, and receive_message (BLPOP) stays
 * strictly FIFO. The system under test is the real claims-batch-claim.lua with
 * waking-admission-lib.lua composed in front, on the run's private Redis.
 */
import { testRedisUrl } from "./helpers/test-redis.js";
import { randomUUID } from "node:crypto";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { Redis } from "ioredis";
import { TaskClaimStore, type ClaimInput } from "../src/core/task-claim-store.js";
import { MailboxStore } from "../src/core/mailbox-store.js";
import { CLAIM_KEYS, SESSION_KEYS } from "../src/core/keys.js";
import type { QueueMessage } from "../src/core/types.js";
import { flushTestKeys } from "./helpers/redis-test-utils.js";

const url = testRedisUrl();
const T0 = "2030-01-01T00:00:00.000Z";
const LATER = "2030-01-01T00:10:00.000Z";

describe("claim_tasks waking-first ordering (P1)", () => {
  let redis: Redis;
  let store: TaskClaimStore;
  let actor: string;

  beforeEach(async () => {
    redis = new Redis(url);
    await flushTestKeys(redis, url);
    store = new TaskClaimStore(redis, { clock: "caller" });
    actor = `p1-${randomUUID().slice(0, 8)}`;
  });
  afterEach(async () => {
    await flushTestKeys(redis, url);
    await redis.quit();
  });

  const message = (id: string, type: QueueMessage["type"], extra: Record<string, string> = {}, from = "peer"): QueueMessage => ({
    id, from, to: actor, timestamp: T0, type, payload: { content: id, ...extra },
  });
  const task = (id: string) => message(id, "task");
  const status = (id: string) => message(id, "status");
  const ping = (id: string) => message(id, "ping");
  /** A result answering the actor's own outstanding request `request`, from `from`. */
  const result = (id: string, request: string, from = "peer") => message(id, "result", { in_reply_to: request }, from);
  const own = (request: string, from = "peer") => redis.set(SESSION_KEYS.outstanding(actor, request), from, "EX", 600);

  const enqueue = (...messages: QueueMessage[]) =>
    redis.rpush(SESSION_KEYS.queue(actor), ...messages.map((m) => JSON.stringify(m)));
  const ids = (raw: readonly string[]) => raw.map((entry) => (JSON.parse(entry) as QueueMessage).id);
  const inboxIds = async () => ids(await redis.lrange(SESSION_KEYS.queue(actor), 0, -1));
  const claim = async (max_batch: number, extra: Partial<ClaimInput> = {}) => {
    const res = await store.claim({ actor_id: actor, session_id: "s1", max_batch, ttl_seconds: 60, now: T0, ...extra });
    if (!res.ok) throw new Error(res.error.message);
    return res.claim;
  };
  const claimIds = async (max_batch: number, extra: Partial<ClaimInput> = {}) => {
    const c = await claim(max_batch, extra);
    return c === null ? null : ids(c.tasks);
  };

  /** The worked example in PRIORITIES.md: 10 entries, 3 waking. */
  const workedExample = async () => {
    await own("R");
    await enqueue(status("s1"), task("A"), status("s2"), result("res", "R"), status("s3"),
      status("s4"), task("B"), ping("p1"), status("s5"), status("s6"));
  };

  it("worked example: max_batch 4 returns task A, result->R, task B, status", async () => {
    await workedExample();
    expect(await claimIds(4)).toEqual(["A", "res", "B", "s1"]);
    // The rest keep their arrival order.
    expect(await inboxIds()).toEqual(["s2", "s3", "s4", "p1", "s5", "s6"]);
  });

  it("worked example: a reply whose outstanding key expired is quiet", async () => {
    await workedExample();
    await redis.del(SESSION_KEYS.outstanding(actor, "R"));
    expect(await claimIds(4)).toEqual(["A", "B", "s1", "s2"]);
    expect(await inboxIds()).toEqual(["res", "s3", "s4", "p1", "s5", "s6"]);
  });

  it("a reply from someone other than the outstanding owner is quiet", async () => {
    await own("R", "expected");
    await enqueue(status("s1"), result("res", "R", "intruder"), task("A"));
    expect(await claimIds(2)).toEqual(["A", "s1"]);
  });

  it("draining in small batches yields all waking (FIFO) and then all quiet (FIFO)", async () => {
    await own("R1");
    await own("R2");
    await enqueue(status("s1"), task("A"), ping("p1"), result("r1", "R1"), status("s2"),
      task("B"), status("s3"), result("r2", "R2"), task("C"), status("s4"));
    const order: string[] = [];
    for (;;) {
      const batch = await claimIds(3);
      if (batch === null) break;
      order.push(...batch);
    }
    expect(order).toEqual(["A", "r1", "B", "r2", "C", "s1", "p1", "s2", "s3", "s4"]);
    expect(await redis.llen(SESSION_KEYS.queue(actor))).toBe(0);
  });

  it("max_batch smaller than the waking count takes the earliest waking and leaves the rest in order", async () => {
    await enqueue(status("s1"), task("A"), status("s2"), task("B"), task("C"), status("s3"), task("D"), task("E"));
    expect(await claimIds(2)).toEqual(["A", "B"]);
    expect(await inboxIds()).toEqual(["s1", "s2", "C", "s3", "D", "E"]);
    expect(await claimIds(4)).toEqual(["C", "D", "E", "s1"]);
    expect(await inboxIds()).toEqual(["s2", "s3"]);
  });

  it("a waking-only or quiet-only inbox is plain FIFO, and an empty inbox is an empty batch", async () => {
    await enqueue(task("A"), task("B"), task("C"));
    expect(await claimIds(2)).toEqual(["A", "B"]);
    await enqueue(status("s1"), status("s2"));
    expect(await claimIds(16)).toEqual(["C", "s1", "s2"]);
    expect(await claim(1)).toBeNull();
  });

  it("with byte-identical quiet entries queued, claims the waking ones plus one copy and leaves the other copy", async () => {
    const dup = JSON.stringify(status("same"));
    await redis.rpush(SESSION_KEYS.queue(actor), dup, JSON.stringify(task("A")), dup, JSON.stringify(task("B")));
    expect(await claimIds(3)).toEqual(["A", "B", "same"]);
    expect(await redis.lrange(SESSION_KEYS.queue(actor), 0, -1)).toEqual([dup]);
  });

  it("an undecodable entry is claimed as waking, as admission counts it", async () => {
    await enqueue(status("s1"));
    await redis.rpush(SESSION_KEYS.queue(actor), "{not json");
    await enqueue(task("A"));
    const c = await claim(2);
    expect(c!.tasks).toEqual(["{not json", JSON.stringify(task("A"))]);
    expect(await inboxIds()).toEqual(["s1"]);
  });

  it("recovery re-queues an expired claim at the tail and the next claim is still waking-first", async () => {
    await enqueue(task("A"), status("s1"), task("B"), status("s2"));
    const first = await claim(3, { ttl_seconds: 1 });
    expect(ids(first!.tasks)).toEqual(["A", "B", "s1"]);
    expect(await inboxIds()).toEqual(["s2"]);
    await enqueue(status("s3"), task("C"));
    // Lazy recovery runs inside claim(): A, B, s1 re-enter at the tail in claim order.
    expect(await store.recoverExpired({ actor_id: actor, now: LATER })).toEqual({ ok: true, recovered: 3, deadlettered: 0 });
    expect(await inboxIds()).toEqual(["s2", "s3", "C", "A", "B", "s1"]);
    expect(await claimIds(4, { now: LATER })).toEqual(["C", "A", "B", "s2"]);
    expect(await inboxIds()).toEqual(["s3", "s1"]);
  });

  it("release puts tasks back and the next claim is still waking-first", async () => {
    await enqueue(status("s1"), task("A"), status("s2"));
    const c = await claim(2);
    expect(ids(c!.tasks)).toEqual(["A", "s1"]);
    const released = await store.release({ actor_id: actor, session_id: "s1", claim_id: c!.claim_id });
    expect(released.ok).toBe(true);
    expect(await claimIds(2)).toEqual(["A", "s2"]);
  });

  it("the outstanding-claims ceiling is unchanged and refuses before selecting anything", async () => {
    await enqueue(status("s1"), task("A"));
    expect(await claimIds(1, { max_concurrent_claims: 1 })).toEqual(["A"]);
    const refused = await store.claim({ actor_id: actor, session_id: "s1", max_batch: 1, ttl_seconds: 60, now: T0, max_concurrent_claims: 1 });
    expect(refused.ok).toBe(false);
    expect(await inboxIds()).toEqual(["s1"]);
    expect(await redis.zcard(CLAIM_KEYS.index(actor))).toBe(1);
  });

  it("a waking entry past the scan window (only lossless writers can put one there) waits for the head to drain", async () => {
    const quiet = Array.from({ length: 1025 }, (_, i) => JSON.stringify(status(`q${i}`)));
    await redis.rpush(SESSION_KEYS.queue(actor), ...quiet, JSON.stringify(task("late")));
    expect(await claimIds(2)).toEqual(["q0", "q1"]);
    // Now `late` is at position 1023, inside the window.
    expect(await claimIds(1)).toEqual(["late"]);
  });
});

describe("P1 leaves the cap and receive_message unchanged", () => {
  let redis: Redis;
  let subscriber: Redis;
  let mailbox: MailboxStore;
  let store: TaskClaimStore;
  let actor: string;

  beforeEach(async () => {
    redis = new Redis(url);
    subscriber = new Redis(url);
    await flushTestKeys(redis, url);
    mailbox = new MailboxStore(redis, subscriber, 10);
    store = new TaskClaimStore(redis, { clock: "caller" });
    actor = `p1c-${randomUUID().slice(0, 8)}`;
  });
  afterEach(async () => {
    await flushTestKeys(redis, url);
    await Promise.all([redis.quit(), subscriber.quit()]);
  });

  const message = (id: string, type: QueueMessage["type"]): QueueMessage => ({
    id, from: "peer", to: actor, timestamp: T0, type, payload: { content: id },
  });

  it("an eleventh task is admitted and an eleventh status refused full, as before; claim depth accounting is exact", async () => {
    const entries = [message("s1", "status"), message("A", "task"), message("s2", "status"), message("s3", "status"),
      message("s4", "status"), message("B", "task"), message("s5", "status"), message("s6", "status"),
      message("C", "task"), message("s7", "status")];
    await redis.rpush(SESSION_KEYS.queue(actor), ...entries.map((m) => JSON.stringify(m)));
    expect(await mailbox.sendWithOutcome(message("D", "task"), 1)).toEqual({ status: "sent", messageId: "D" });
    expect(await mailbox.sendWithOutcome(message("s8", "status"), 1)).toEqual({ status: "full", messageId: "s8", reason: "full" });
    const c = await store.claim({ actor_id: actor, session_id: "s1", max_batch: 5, ttl_seconds: 60, now: T0 });
    expect(c.ok && c.claim?.tasks.map((raw) => (JSON.parse(raw) as QueueMessage).id)).toEqual(["A", "B", "C", "D", "s1"]);
    expect(await redis.llen(SESSION_KEYS.queue(actor))).toBe(6);
    // Six queued, all quiet: quiet mail is admitted again below max_size.
    expect((await mailbox.sendWithOutcome(message("s8", "status"), 1)).status).toBe("sent");
  });

  it("receive_message is strictly FIFO: it pops the head even when waking mail is queued behind it", async () => {
    await redis.rpush(SESSION_KEYS.queue(actor), JSON.stringify(message("s1", "status")),
      JSON.stringify(message("A", "task")), JSON.stringify(message("s2", "status")));
    const got: string[] = [];
    for (let i = 0; i < 3; i++) got.push((await mailbox.receive(actor, 1))!.id);
    expect(got).toEqual(["s1", "A", "s2"]);
  });
});
