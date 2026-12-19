import { planExactRetirement, preflightExactRetirement, applyExactRetirement, undoExactRetirement } from "../src/core/exact-retirement.js";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { randomUUID } from "node:crypto";
import { Redis } from "ioredis";
import { RedisClient } from "../src/mcp-server/redis-client.js";
import { restoreRuntimeMailbox } from "../src/registered-shell/runtime-mailbox.js";
import type { RuntimeBinding } from "../src/registered-shell/runtime.js";
import { claimTasks } from "../src/mcp-server/tools/claim-tasks.js";
import { sendMessage, sendMessageSchema } from "../src/mcp-server/tools/send-message.js";
import { SESSION_KEYS } from "../src/core/keys.js";
import { InboxEvents } from "../src/core/inbox-events.js";
import { MailboxStore } from "../src/core/mailbox-store.js";
import { flushTestKeys } from "./helpers/redis-test-utils.js";
import { testRedisUrl } from "./helpers/test-redis.js";

const url = testRedisUrl();
const binding = (): RuntimeBinding => ({ client: "codex", runtime_id: randomUUID(), epoch: "one", working_directory: "/workspace" });
const payload = (result: Awaited<ReturnType<typeof sendMessage>>) => result.structuredContent;

describe("verified delayed correlated replies", () => {
  let redis: Redis;
  const clients: RedisClient[] = [];
  const actor = () => { const client = new RedisClient(null, url); clients.push(client); return client; };
  const send = async (client: RedisClient, params: Record<string, unknown>) =>
    payload(await sendMessage(client, sendMessageSchema.parse(params)));
  beforeEach(async () => { redis = new Redis(url); await flushTestKeys(redis, url); });
  afterEach(async () => {
    vi.restoreAllMocks();
    for (const client of clients.splice(0)) client.forceDisconnect();
    await flushTestKeys(redis, url); await redis.quit();
  });

  it.each([true, false])("reads the adopted inbox on an existing transport (explicit session: %s)", async (explicit) => {
    const runtime = binding();
    const owner = actor();
    const target = "returning-owner";
    await owner.register("both", target);
    await restoreRuntimeMailbox(owner, runtime);
    await owner.closeCurrentSession();

    const original = actor();
    const { session_id } = await original.register("both", "startup-address");
    const adopter = actor();
    await adopter.reconnectSession(session_id);
    expect(await restoreRuntimeMailbox(adopter, { ...runtime, epoch: "two" })).toBe(target);
    const sender = actor();
    await sender.register("both", "sender");
    const sent = await send(sender, { to: target, type: "task", content: "delivery" });
    const result = await claimTasks(original, { max_batch: 1, ttl_seconds: 60, ...(explicit ? { session_id } : {}) });
    expect(result.structuredContent).toMatchObject({ claimed: true, claim: { actor_id: target } });
    expect(JSON.parse((result.structuredContent.claim as { tasks: string[] }).tasks[0]!)).toMatchObject({ id: sent.message_id, to: target });
    expect(original.agentName).toBe(target);
  });

  it.each([
    { type: "result", evidence: "published runtime proof" },
    { type: "error", evidence: "published runtime proof" },
    { type: "result", evidence: "a provisional attempt awaiting publication" },
  ] as const)("delivers one $type after both sides continue with $evidence, with exact ownership and name reuse protection", async ({ type, evidence }) => {
    const requesterBinding = binding(), responderBinding = binding();
    const requesterAddress = `requester-${randomUUID()}`;
    const responderAddress = `responder-${randomUUID()}`;
    const originalRequester = actor();
    await originalRequester.register("both", requesterAddress);
    await restoreRuntimeMailbox(originalRequester, requesterBinding);
    await originalRequester.closeCurrentSession();
    const responder = actor();
    await responder.register("both", responderAddress);
    await restoreRuntimeMailbox(responder, responderBinding);
    const provisional = actor();
    const oldAddress = `provisional-${randomUUID()}`;
    await provisional.register("both", oldAddress);
    const sent = await send(provisional, { to: responderAddress, type: "task", content: "do work", idempotency_key: "request" });
    expect(sent.status).toBe("sent");
    const taskId = sent.message_id as string;
    const ledger = (await redis.get(SESSION_KEYS.taskLedger(taskId)))!;
    expect(ledger).not.toContain(provisional.sessionId!);
    expect(JSON.parse(ledger).to_runtime_mapping_key).toBe(SESSION_KEYS.runtimeMailbox(responderBinding.client, responderBinding.runtime_id));
    await responder.closeCurrentSession();
    expect(await restoreRuntimeMailbox(provisional, requesterBinding)).toBe(requesterAddress);
    const adoptionTarget = (await planExactRetirement(redis, requesterAddress))!;
    expect(await preflightExactRetirement(redis, adoptionTarget)).not.toMatch(/^ready:/u);
    const resumedResponder = actor();
    await resumedResponder.register("both", `startup-${randomUUID()}`);
    expect(await restoreRuntimeMailbox(resumedResponder, responderBinding)).toBe(responderAddress);
    const rogue = actor();
    await rogue.register("both", `rogue-${randomUUID()}`);
    expect((await send(rogue, { to: oldAddress, type: "result", content: "spoof", in_reply_to: taskId })).error).toMatchObject({ code: "unknown_recipient" });
    const unrelated = actor();
    await unrelated.register("both", oldAddress); // reuse of the exact old name
    const reply = { to: oldAddress, type, content: "done", metadata: { nested: [[], {}] }, in_reply_to: taskId, idempotency_key: "answer" };
    const mappingKey = SESSION_KEYS.runtimeMailbox(responderBinding.client, responderBinding.runtime_id);
    const mappingValue = (await redis.get(mappingKey))!;
    await redis.set(mappingKey, JSON.stringify({ agent: "unrelated", working_directory: responderBinding.working_directory }));
    // ID-5: the re-registered responder no longer proves the ledgered runtime: the typed refusal, as on the push path.
    await expect(send(resumedResponder, reply)).rejects.toMatchObject({ code: "RECIPIENT_REGISTRATION_CHANGED" });
    expect(await redis.llen(SESSION_KEYS.queue(requesterAddress))).toBe(0);
    await redis.set(mappingKey, mappingValue);
    const proofKey = SESSION_KEYS.runtimeProof(responderAddress);
    const proof = (await redis.get(proofKey))!;
    await redis.del(proofKey);
    await expect(send(resumedResponder, reply)).rejects.toMatchObject({ code: "RECIPIENT_REGISTRATION_CHANGED" });
    expect(await redis.llen(SESSION_KEYS.queue(requesterAddress))).toBe(0);
    await redis.set(proofKey, proof);
    if (evidence === "a provisional attempt awaiting publication") {
      const attempt = randomUUID();
      const marker = SESSION_KEYS.runtimeAttemptPublished(attempt);
      const ledgerKey = SESSION_KEYS.taskLedger(taskId);
      await redis.set(ledgerKey, JSON.stringify({ ...JSON.parse(ledger), to_runtime_attempt: attempt }), "KEEPTTL");
      expect(await redis.exists(marker)).toBe(0);
      expect((await send(resumedResponder, reply)).error).toMatchObject({ code: "unknown_recipient" });
      expect(await redis.llen(SESSION_KEYS.queue(requesterAddress))).toBe(0);
      expect(await redis.llen(SESSION_KEYS.queue(oldAddress))).toBe(0);
      expect(await redis.xlen(SESSION_KEYS.inboxEvents(requesterAddress))).toBe(0);
      expect(await redis.get(SESSION_KEYS.outstanding(oldAddress, taskId))).toBe(responderAddress);
      expect(await redis.get(SESSION_KEYS.outstanding(requesterAddress, taskId))).toBeNull();
      expect(await redis.get(SESSION_KEYS.taskAnswered(taskId))).toBeNull();
      expect(await redis.get(SESSION_KEYS.idempotencyFor(responderAddress, oldAddress, reply.idempotency_key))).toBeNull();
      await redis.set(marker, "1");
    }
    const first = await send(resumedResponder, reply);
    expect(first.status).toBe("sent");
    expect(first.to).toBe(requesterAddress);
    expect(await send(resumedResponder, reply)).toMatchObject({ status: "duplicate", message_id: first.message_id, to: requesterAddress });
    expect(await redis.llen(SESSION_KEYS.queue(requesterAddress))).toBe(1);
    expect(await redis.llen(SESSION_KEYS.queue(oldAddress))).toBe(0);
    expect(JSON.parse((await redis.lindex(SESSION_KEYS.queue(requesterAddress), 0))!).payload.metadata).toEqual(reply.metadata);
    const delivered = (await new InboxEvents(redis).pending(requesterAddress));
    expect(delivered).toHaveLength(1);
    expect(delivered[0]).toMatchObject({ from: responderAddress, to: requesterAddress, type, payload: { in_reply_to: taskId } });
    expect((await new MailboxStore(redis, redis).status(requesterAddress))[0]).toMatchObject({ waking_count: 1, quiet_count: 0 });
    expect(await redis.get(SESSION_KEYS.outstanding(requesterAddress, taskId))).toBe(responderAddress);
    expect(await redis.get(SESSION_KEYS.taskAnswered(taskId))).not.toBeNull();
    const tag = JSON.parse(ledger).from_session_tag as string;
    await redis.del(SESSION_KEYS.adoptedSession(oldAddress, tag));
    expect((await send(resumedResponder, { ...reply, idempotency_key: "expired-link" })).error).toMatchObject({ code: "unknown_recipient" });
    expect(await redis.llen(SESSION_KEYS.queue(requesterAddress))).toBe(1);
    expect((await send(resumedResponder, { ...reply, in_reply_to: randomUUID(), idempotency_key: "wrong-task" })).status).toBe("sent"); // ordinary mail to reused name
    expect(await redis.llen(SESSION_KEYS.queue(oldAddress))).toBe(1);
    expect((await send(rogue, { ...reply, idempotency_key: "rogue" })).status).toBe("sent"); // unrelated sender's ordinary result remains quiet
    expect(await redis.llen(SESSION_KEYS.queue(oldAddress))).toBe(2);
  });

  it("rejects ordinary new mail after exact release while delivering to the offline control", async () => {
    const sender = actor();
    await sender.register("both", "fixture-sender");
    const released = "released", offline = "offline-control";
    for (const name of [released, offline]) {
      await redis.hset(SESSION_KEYS.registry, name, JSON.stringify({ name, role: "both" }));
    }
    const plan = (await planExactRetirement(redis, released))!;
    const preview = await preflightExactRetirement(redis, plan);
    expect(preview).toMatch(/^ready:/u);
    expect(await applyExactRetirement(redis, { ...plan, state: preview.slice(6) })).toBe("applied");
    expect((await send(sender, { to: released, content: "new" })).error).toMatchObject({ code: "unknown_recipient" });
    expect((await send(sender, { to: offline, content: "new" })).status).toBe("sent");
    expect(await redis.llen(SESSION_KEYS.queue(released))).toBe(0);
    expect(await redis.llen(SESSION_KEYS.queue(offline))).toBe(1);
    expect(await undoExactRetirement(redis, plan)).toBe("restored");
    expect((await send(sender, { to: released, content: "after undo" })).status).toBe("sent");
  });

  it("keeps unknown retired names and unproved legacy correlations rejected", async () => {
    const responder = actor();
    await responder.register("both", `responder-${randomUUID()}`);
    await restoreRuntimeMailbox(responder, binding());
    const old = `old-${randomUUID()}`;
    const taskId = randomUUID();
    expect((await send(responder, { to: old, type: "result", content: "x", in_reply_to: taskId })).error).toMatchObject({ code: "unknown_recipient" });
    await redis.set(SESSION_KEYS.taskLedger(taskId), JSON.stringify({ from: old, to: responder.agentName, subject: "legacy", sent_at: new Date().toISOString() }), "EX", 604800);
    expect((await send(responder, { to: old, type: "error", content: "x", in_reply_to: taskId })).error).toMatchObject({ code: "unknown_recipient" });
    expect(await redis.exists(SESSION_KEYS.queue(old))).toBe(0);
  });

  it("returns the original id for a reply sent before adoption and retried afterward", async () => {
    const requesterBinding = binding(), responderBinding = binding();
    const current = `requester-${randomUUID()}`, responderName = `responder-${randomUUID()}`;
    const owner = actor(); await owner.register("both", current); await restoreRuntimeMailbox(owner, requesterBinding); await owner.closeCurrentSession();
    const responder = actor(); await responder.register("both", responderName); await restoreRuntimeMailbox(responder, responderBinding);
    const provisional = actor(); const old = `old-${randomUUID()}`; await provisional.register("both", old);
    const task = await send(provisional, { to: responderName, type: "task", content: "work" });
    const params = { to: old, type: "result", content: "done", in_reply_to: task.message_id, idempotency_key: "stable" };
    const first = await send(responder, params);
    expect(first.status).toBe("sent");
    expect((await provisional.receiveMessage(1))?.id).toBe(first.message_id);
    expect(await restoreRuntimeMailbox(provisional, requesterBinding)).toBe(current);
    const retry = await send(responder, params);
    expect(retry).toMatchObject({ status: "duplicate", message_id: first.message_id, to: old });
    expect(await redis.llen(SESSION_KEYS.queue(current))).toBe(0);
  });

  it("does not route to a new holder of the adopted requester's name", async () => {
    const requesterBinding = binding(), responderBinding = binding();
    const requesterName = `requester-${randomUUID()}`, responderName = `responder-${randomUUID()}`;
    const previous = actor(); await previous.register("both", requesterName); await restoreRuntimeMailbox(previous, requesterBinding); await previous.closeCurrentSession();
    const responder = actor(); await responder.register("both", responderName); await restoreRuntimeMailbox(responder, responderBinding);
    const requester = actor(); const old = `old-${randomUUID()}`; await requester.register("both", old);
    const task = await send(requester, { to: responderName, type: "task", content: "work" });
    expect(await restoreRuntimeMailbox(requester, requesterBinding)).toBe(requesterName);
    await requester.closeCurrentSession();
    const unrelated = actor(); await unrelated.register("both", requesterName);
    expect(await redis.get(SESSION_KEYS.runtimeProof(requesterName))).toBeNull();
    const reply = await send(responder, { to: old, type: "result", content: "done", in_reply_to: task.message_id });
    expect(reply.error).toMatchObject({ code: "unknown_recipient" });
    expect(await redis.llen(SESSION_KEYS.queue(requesterName))).toBe(0);
    expect(await redis.get(SESSION_KEYS.taskAnswered(task.message_id as string))).toBeNull();
  });

  it.each([false, true])("refuses requester replacement during ordinary push (idempotent=%s)", async (dedupe) => {
    const requester = actor(), responder = actor();
    const old = `old-${randomUUID()}`, responderName = `responder-${randomUUID()}`;
    await requester.register("both", old);
    await responder.register("both", responderName);
    const task = await send(requester, { to: responderName, type: "task", content: "work" });
    vi.spyOn(responder, "correlationRecipientChanged").mockImplementationOnce(async () => {
      await redis.hset(SESSION_KEYS.registry, old, "replacement-generation");
      return false;
    });
    const reply = await send(responder, { to: old, type: "result", content: "done",
      in_reply_to: task.message_id, ...(dedupe ? { idempotency_key: "stable" } : {}) });
    expect(reply.error).toMatchObject({ code: "unknown_recipient" });
    expect(await redis.llen(SESSION_KEYS.queue(old))).toBe(0);
  });

  it("atomically detects adoption after public recipient resolution", async () => {
    const requesterBinding = binding(), responderBinding = binding();
    const current = `requester-${randomUUID()}`, responderName = `responder-${randomUUID()}`;
    const previous = actor(); await previous.register("both", current); await restoreRuntimeMailbox(previous, requesterBinding); await previous.closeCurrentSession();
    const responder = actor(); await responder.register("both", responderName); await restoreRuntimeMailbox(responder, responderBinding);
    const requester = actor(); const old = `old-${randomUUID()}`; await requester.register("both", old);
    const task = await send(requester, { to: responderName, type: "task", content: "work" });
    vi.spyOn(responder, "correlationRecipientChanged").mockImplementationOnce(async () => {
      expect(await restoreRuntimeMailbox(requester, requesterBinding)).toBe(current);
      return false; // force the ordinary push to resolve the race in Lua
    });
    const reply = await send(responder, { to: old, type: "result", content: "done", in_reply_to: task.message_id });
    expect(reply).toMatchObject({ status: "sent", to: current });
    expect((await new InboxEvents(redis).pending(current))).toHaveLength(1);
    expect(await redis.llen(SESSION_KEYS.queue(old))).toBe(0);
  });
});
