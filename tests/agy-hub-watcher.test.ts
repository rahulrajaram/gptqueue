import { randomUUID } from "node:crypto";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { expect, it, vi } from "vitest";
import { checkHubInbox, classifyReceipt, hubConfig, HubDrift, hubPoller, PinUnavailable } from "../src/agy/hub-watcher.js";
import { hubJournalDirs, probeAgyInbox, readDeliveryJournal } from "../src/agy/state.js";
import { CLAIM_KEYS, SESSION_KEYS } from "../src/core/keys.js";
import { TaskClaimStore } from "../src/core/task-claim-store.js";
import { RedisClient } from "../src/mcp-server/redis-client.js";
import { sendMessage } from "../src/mcp-server/tools/send-message.js";
import { testRedisUrl } from "./helpers/test-redis.js";

it("backs off each unavailable binding independently and stops on shared trust failure", async () => {
  const check = vi.fn(async (_id: string) => "quiet" as const)
    .mockRejectedValueOnce(new PinUnavailable())
    .mockRejectedValueOnce(new Error("timeout"));
  const poll = hubPoller(check);
  expect(await poll("one", 0)).toBe("pin unavailable");
  expect(await poll("two", 0)).toBe("probe failed");
  expect(await poll("three", 1)).toBe("quiet");
  expect(await poll("one", 4900)).toBeNull();
  expect(await poll("two", 4900)).toBeNull();
  expect(check).toHaveBeenCalledTimes(3);
  expect(await poll("one", 5000)).toBe("quiet");
  expect(await poll("two", 5000)).toBe("quiet");
  check.mockRejectedValueOnce(new HubDrift());
  await expect(poll("three", 5000)).rejects.toThrow(HubDrift);
});

it("uses the same reservation order with or without an XDG runtime directory", () => {
  const expected = ["/run/user/25/gptqueue-agy", "/tmp/gptqueue-agy-25"];
  for (const dir of expected) expect(hubJournalDirs(dir, 25)).toEqual(expected);
  expect(hubJournalDirs("/isolated", 25)).toEqual(["/isolated"]);
});

it("never accepts duplicate mailbox bindings or daemon path traversal", () => {
  const pin = { mailbox: "agy-pin", registered_at: new Date().toISOString() };
  const config = { daemon: "ls_ab12.json", pid: 3, port: 3000, version: "2.38.0", start: "1", pins: { [randomUUID()]: pin } };
  expect(hubConfig.safeParse(config).success).toBe(true);
  expect(hubConfig.safeParse({ ...config, daemon: "../ls_ab12.json" }).success).toBe(false);
  expect(hubConfig.safeParse({ ...config, pins: { ...config.pins, [randomUUID()]: pin } }).success).toBe(false);
});

it("fails closed on ambiguous dispatch and never echoes native diagnostics", () => {
  const log = vi.spyOn(console, "error").mockImplementation(() => {});
  try {
    expect(classifyReceipt(0, '{"response":{}}', "")).toBe("accepted");
    expect(classifyReceipt(1, '{"error":"unknown sender private-info"}', "private-info")).toBe("refused");
    expect(classifyReceipt(null, "incomplete", "private-info")).toBe("uncertain");
    expect(JSON.stringify(log.mock.calls)).not.toContain("private-info");
  } finally { log.mockRestore(); }
});

it("checks idle only on demand, rechecks registration and coalesces concurrent wakes across both hook paths", async () => {
  const dirs = [1, 2].map(() => mkdtempSync(join(tmpdir(), "hub-test-")));
  const id = randomUUID();
  const mailbox = "agy-test-" + id;
  const owner = new RedisClient(null, testRedisUrl());
  const peer = new RedisClient(null, testRedisUrl());
  const redis = owner.adapterConnection;
  try {
    await owner.register("both", mailbox);
    await peer.register("both", "peer-" + id);
    const { registered_at } = JSON.parse((await redis.hget(SESSION_KEYS.registry, mailbox))!);
    const pin = { mailbox, registered_at };
    const post = (type: "status" | "task") => sendMessage(peer, { type, to: mailbox, content: "test" });
    const idle = vi.fn(async () => true);
    const notify = vi.fn(async () => "uncertain" as const);
    const check = (dry = false) => checkHubInbox(redis, { idle: async () => await idle() ? () => () => notify() : null }, dirs, id, pin, dry);
    await post("status");
    expect(await check()).toBe("quiet");
    expect(idle).not.toHaveBeenCalled();
    await post("task");
    idle.mockResolvedValueOnce(false);
    expect(await check()).toBe("busy");
    expect(await check(true)).toBe("ready");
    expect(notify).not.toHaveBeenCalled();
    idle.mockImplementationOnce(async () => { await post("task"); return true; });
    expect(await check()).toBe("changed");
    expect(await Promise.all([check(), check()])).toContain("uncertain");
    expect(notify).toHaveBeenCalledTimes(1);

    for (const dir of dirs) expect(readDeliveryJournal(dir, id, mailbox).last_delivered_event_id).toBeTruthy();
    await post("status");
    expect(await check()).toBe("quiet");
    expect(notify).toHaveBeenCalledTimes(1);
    await post("task");
    idle.mockImplementationOnce(async () => { await owner.closeCurrentSession(); return true; });
    await expect(check()).rejects.toThrow(HubDrift);
    expect(notify).toHaveBeenCalledTimes(1);
  } finally {
    peer.forceDisconnect();
    owner.forceDisconnect();
    for (const dir of dirs) rmSync(dir, { recursive: true, force: true });
  }
});

it("wakes once for expired actionable work without recovering or ACKing it as the owner", async () => {
  const dir = mkdtempSync(join(tmpdir(), "hub-recovery-"));
  const id = randomUUID();
  const mailbox = "agy-test-" + id;
  const owner = new RedisClient(null, testRedisUrl());
  const peer = new RedisClient(null, testRedisUrl());
  try {
    const { session_id } = await owner.register("both", mailbox);
    const redis = owner.adapterConnection;
    const { registered_at } = JSON.parse((await redis.hget(SESSION_KEYS.registry, mailbox))!);
    await peer.register("both", "peer-" + id);
    const notify = vi.fn(async () => "accepted" as const);
    const check = () => checkHubInbox(redis, { idle: async () => () => notify }, [dir], id, { mailbox, registered_at });
    const claims = new TaskClaimStore(redis, { clock: "caller" });
    const index = CLAIM_KEYS.index(mailbox);
    const now = Date.now();
    const claim = (at: number) => claims.claim({
      actor_id: mailbox, session_id, ttl_seconds: 30, max_batch: 1, now: new Date(at).toISOString(),
    });
    for (const type of ["status", "task"] as const) {
      await sendMessage(peer, { type, to: mailbox, content: "test" });
      const batch = await claim(now - 60_000);
      if (!batch.ok || !batch.claim) throw new Error("missing claim");
      const cli = await probeAgyInbox(redis, mailbox, session_id);
      expect(cli).toMatchObject({ ok: true, snapshot: { expired_claims: type === "task" ? 1 : 0 } });
      expect(await check()).toBe(type === "task" ? "accepted" : "quiet");
      expect(await check()).toBe("quiet");
      expect(await redis.zcard(index)).toBeGreaterThan(0);
    }
    expect(notify).toHaveBeenCalledTimes(1);
    const recovered = await claim(now);
    if (!recovered.ok || !recovered.claim) throw new Error("missing recovery");
    const snapshot = await probeAgyInbox(redis, mailbox, session_id);
    expect(snapshot).toMatchObject({ ok: true, snapshot: { expiring_claim_key: null } });
    // An obsolete score must not supersede a fresh claim or renewal.
    await redis.zadd(index, 1, recovered.claim.claim_id);
    expect(await check()).toBe("quiet");
  } finally {
    owner.forceDisconnect();
    peer.forceDisconnect();
    rmSync(dir, { recursive: true, force: true });
  }
});
