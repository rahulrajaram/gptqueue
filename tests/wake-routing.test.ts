import { designateSuccessor, publishRoute, liveKey } from "../src/core/wake-route.js";
import { RedisClient } from "../src/mcp-server/redis-client.js";
import { randomUUID } from "node:crypto";
import { describe, expect, it, beforeEach, afterEach, vi } from "vitest";
import { Redis } from "ioredis";
import { testRedisUrl } from "./helpers/test-redis.js";
import { flushTestKeys } from "./helpers/redis-test-utils.js";
import { AgentDiagnostics } from "../src/core/agent-diagnostics.js";
import { SESSION_KEYS as K } from "../src/core/keys.js";
import { MailboxStore } from "../src/core/mailbox-store.js";

describe("wake-aware task admission", () => {
  const url = testRedisUrl();
  const cwd = "/workspace/shared";
  let redis: Redis;
  const bind = (name: string) => redis.set(K.runtimeBinding(name), JSON.stringify({
    client: "codex", runtime_id: name, working_directory: cwd, epoch: randomUUID(),
  }), "EX", 60);
  const task = (to: string) => ({ id: randomUUID(), from: "sender", to, type: "task" as const,
    timestamp: new Date().toISOString(), payload: { content: "test" } });
  const send = (msg: ReturnType<typeof task>, key: string) =>
    new MailboxStore(redis, redis, 10).sendIdempotent(msg, msg.from, key, 1);
  beforeEach(async () => {
    redis = new Redis(url);
    await flushTestKeys(redis, url);
    for (const name of ["first", "second"]) {
      await redis.hset(K.registry, name, JSON.stringify({ name, role: "both", registered_at: new Date().toISOString(),
        metadata: { client: "codex", working_directory: cwd, protocol_version: "1",
          tool_names: ["get_runtime_status", "bind_runtime", "claim_tasks"] } }));
      await redis.set(K.heartbeat(name), "alive", "EX", 60);
      await bind(name);
    }
  });
  afterEach(async () => { await flushTestKeys(redis, url); await redis.quit(); });

  it("keeps two bound matches ambiguous and delivers only to the selected name", async () => {
    expect((await new AgentDiagnostics(redis).find({ cwd, online: true })).resolution).toBe("ambiguous");
    const chosen = task("second");
    expect(await send(chosen, "one")).toMatchObject({ status: "sent" });
    expect(await redis.llen(K.queue("first"))).toBe(0);
    expect(JSON.parse((await redis.lindex(K.queue("second"), 0))!).id).toBe(chosen.id);
  });

  it("returns the original receipt after unbind", async () => {
    const original = task("second");
    expect(await send(original, "retry")).toMatchObject({ status: "sent" });
    await redis.del(K.runtimeBinding("second"));
    expect(await send(task("second"), "retry")).toMatchObject({ status: "duplicate", messageId: original.id });
    expect(await redis.llen(K.queue("second"))).toBe(1);
  });

  it("rejects fresh work without residue until rebind", async () => {
    const msg = task("second");
    await redis.del(K.runtimeBinding(msg.to));
    expect((await new AgentDiagnostics(redis).details(msg.to)).readiness).toBe("unbound");
    await expect(send(msg, "fresh")).rejects.toMatchObject({ code: "RECIPIENT_UNAVAILABLE" });
    expect(await redis.exists(K.queue(msg.to), K.queue("first"), K.outstanding(msg.from, msg.id),
      K.taskLedger(msg.id), K.idempotencyFor(msg.from, msg.to, "fresh"), K.inboxEvents(msg.to))).toBe(0);
    await bind(msg.to);
    expect(await send(task(msg.to), "fresh")).toMatchObject({ status: "sent" });
  });

  const epoch = async () => JSON.parse((await redis.hget(K.registry, "second"))!).registered_at as string;

  it("excludes archives, preserves mail, and treats an explicit successor as advisory", async () => {
    const at = await epoch();
    const d = new AgentDiagnostics(redis);
    const client = new RedisClient(null, url);
    try {
      const original = task("second");
      await send(original, "kept");
      await publishRoute(redis, "second", at, "archived");
      await designateSuccessor(redis, "second", at, "first");
      expect(await d.details("second")).toMatchObject({ readiness: "archived", successor: "first" });
      expect((await d.find({ cwd })).matches.map(m => m.name)).toEqual(["first"]);
      expect((await client.listAgentsPage()).items.map(m => m.name)).toEqual(["first"]);
      expect(await send(task("second"), "kept")).toMatchObject({ status: "duplicate", messageId: original.id });
      await expect(send(task("second"), "new")).rejects.toMatchObject({ details: { reason: "archived" } });
      expect(await redis.llen(K.queue("first"))).toBe(0);
      expect(await redis.llen(K.queue("second"))).toBe(1);
      expect(await publishRoute(redis, "second", "old", "codex")).toBe(0);
      await publishRoute(redis, "second", at, "codex");
      expect(await send(task("second"), "new")).toMatchObject({ status: "sent" });
    } finally { await client.shutdown(); }
  });

  it.each(["registration_changed", "binding_changed"])("rejects %s during atomic admission", async reason => {
    const store = new MailboxStore(redis, redis, 10);
    const original = redis.eval.bind(redis);
    const spy = vi.spyOn(redis, "eval").mockImplementationOnce(async (...args: Parameters<typeof original>) => {
      if (reason === "binding_changed") await bind("second");
      else await redis.hdel(K.registry, "second");
      return original(...args);
    });
    try {
      await expect(store.sendWithOutcome(task("second"), 1)).rejects.toMatchObject({ details: { reason } });
      expect(await redis.llen(K.queue("second"))).toBe(0);
    } finally { spy.mockRestore(); }
  });

  it("expires an AGY watcher, fences archives and leaves quiet delivery available", async () => {
    const at = await epoch();
    await redis.del(K.runtimeBinding("second"));
    await publishRoute(redis, "second", at, "agy");
    await expect(send(task("second"), "first")).rejects.toMatchObject({ details: { reason: "stale_owner" } });
    await redis.sadd(K.agentSessions("second"), "owner", "other");
    await redis.set(K.lease("owner"), "1", "EX", 60);
    await redis.hset(K.session("owner"), "agent_name", "second");
    await expect(send(task("second"), "first")).rejects.toMatchObject({ details: { reason: "ambiguous_owner" } });
    await redis.srem(K.agentSessions("second"), "other");
    expect(await send(task("second"), "first")).toMatchObject({ status: "sent" });
    await redis.del(liveKey("second"));
    await expect(send(task("second"), "expired")).rejects.toMatchObject({ details: { reason: "disconnected" } });
    await publishRoute(redis, "second", at, "archived");
    await publishRoute(redis, "second", at, "disconnected");
    expect(await publishRoute(redis, "second", at, "agy")).toBe(0);
    await expect(send(task("second"), "blocked")).rejects.toMatchObject({ details: { reason: "archived" } });
    const store = new MailboxStore(redis, redis, 10);
    expect(await store.send({ ...task("second"), type: "status" })).toBe(true);
    await publishRoute(redis, "second", at, "agy", undefined, true);
    expect(await send(task("second"), "blocked")).toMatchObject({ status: "sent" });
  });

  it.each([{ delivery: "polling", client: "codex" }, { client: "bridge" }])("keeps %j available without a binding", async metadata => {
    await redis.hset(K.registry, "second", JSON.stringify({ name: "second", metadata }));
    await redis.del(K.runtimeBinding("second"));
    expect(await send(task("second"), "poll")).toMatchObject({ status: "sent" });
  });
});
