/** Watchdog schema 2 (dormant with work, rules 6-7) against the run's private test Redis. */
import { testRedisUrl } from "./helpers/test-redis.js";
import { randomUUID } from "node:crypto";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { Redis } from "ioredis";
import { RedisClient } from "../src/mcp-server/redis-client.js";
import { claimTasks } from "../src/mcp-server/tools/claim-tasks.js";
import { acknowledgeTasks } from "../src/mcp-server/tools/acknowledge-tasks.js";
import { CLAIM_KEYS, SESSION_KEYS, SYSTEM_SENDER } from "../src/core/keys.js";
import { TurnStateStore } from "../src/core/turn-state.js";
import { runWatchdog, WATCHDOG_KEYS, type WatchdogReport, type WatchdogResult } from "../src/core/watchdog-shell.js";
import { taskLedgerKey } from "../src/core/task-ledger.js";
import { assertPrivateTestRedis } from "./helpers/redis-test-utils.js";
import type { QueueMessage } from "../src/core/types.js";

const REDIS_URL = testRedisUrl();
assertPrivateTestRedis(REDIS_URL, "watchdog-dormant-integration");
const OUTSTANDING_TTL_MS = 604800 * 1000;
const ago = (min: number): string => new Date(Date.now() - min * 60_000).toISOString();

const reportOf = (result: WatchdogResult): WatchdogReport => {
  if (result.exitCode !== 0 || !("leads" in result.output)) throw new Error(`watchdog did not report: ${JSON.stringify(result.output)}`);
  return result.output;
};

describe("watchdog schema 2 (dormant with work) against Redis", () => {
  let redis: Redis;
  let dir: string;
  const clients: RedisClient[] = [];
  const names: string[] = [];

  beforeAll(async () => {
    redis = new Redis(REDIS_URL);
    dir = await mkdtemp(join(tmpdir(), "gptq-watchdog-v2-"));
  });

  afterAll(async () => {
    for (const c of clients.splice(0)) { await c.unregister().catch(() => undefined); await c.shutdown(); }
    const keys: string[] = [];
    for (const n of names) {
      for (const raw of await redis.lrange(SESSION_KEYS.queue(n), 0, -1)) {
        const msg = JSON.parse(raw) as QueueMessage;
        keys.push(SESSION_KEYS.outstanding(msg.from, msg.id), taskLedgerKey(msg.id));
      }
      keys.push(SESSION_KEYS.queue(n), SESSION_KEYS.mailboxMeta(n), SESSION_KEYS.inboxEvents(n), SESSION_KEYS.turnState(n), CLAIM_KEYS.index(n), WATCHDOG_KEYS.sent(n));
      keys.push(...await redis.keys(`${WATCHDOG_KEYS.fired("")}*:${n}:*`));
    }
    if (keys.length > 0) await redis.del(...keys);
    redis.disconnect();
    await rm(dir, { recursive: true, force: true });
  });

  const name = (prefix: string): string => { const n = `${prefix}-${randomUUID().slice(0, 8)}`; names.push(n); return n; };
  const registered = async (prefix: string): Promise<{ name: string; client: RedisClient }> => {
    const client = new RedisClient(null, REDIS_URL);
    clients.push(client);
    const n = name(prefix);
    await client.register("both", n);
    return { name: n, client };
  };
  /** A real send; the message and (for tasks) its outstanding request are back-dated `ageMin` minutes. */
  const send = async (from: RedisClient, fromName: string, to: string, ageMin: number, type: QueueMessage["type"] = "task", content = "build the gateway") => {
    const id = randomUUID();
    expect(await from.sendMessage({ id, from: fromName, to, timestamp: ago(ageMin), type, payload: { content } })).toBe(true);
    if (type === "task") await redis.pexpire(SESSION_KEYS.outstanding(fromName, id), OUTSTANDING_TTL_MS - ageMin * 60_000);
    return id;
  };
  const idle = (agent: string, sinceMin: number) =>
    new TurnStateStore(redis).report(agent, { phase: "idle", at: ago(sinceMin), runtime: "claude", session_id: randomUUID() });
  const running = (agent: string, sinceMin: number) =>
    new TurnStateStore(redis).report(agent, { phase: "running", at: ago(sinceMin), runtime: "claude", session_id: randomUUID() });
  const writeConfig = async (groups: unknown[]): Promise<string> => {
    const path = join(dir, `${randomUUID()}.json`);
    await writeFile(path, JSON.stringify({ schema_version: 2, groups, thresholds_min: { dormant: 15, escalate_after: 15 }, max_actions_per_run: 20 }));
    return path;
  };
  const run = (configPath: string, stateHome: string, dryRun = false) =>
    runWatchdog({ configPath, dryRun, redisUrl: REDIS_URL, stateHome, configHome: join(dir, "no-alerts") });
  const systemTasks = async (mailbox: string) =>
    (await redis.lrange(SESSION_KEYS.queue(mailbox), 0, -1)).map((raw) => JSON.parse(raw) as QueueMessage).filter((m) => m.from === SYSTEM_SENDER);

  it("reminds the supervisor about a dormant lead with an open assignment, then escalates; quiet leads get nothing", async () => {
    const soa = await registered("wd2-soa");
    const manager = name("wd2-manager");
    const busy = await registered("wd2-busy");
    const free = await registered("wd2-free");
    const assignment = await send(soa.client, soa.name, busy.name, 40);
    // The lead claimed and acknowledged the task (so its inbox is empty), then went idle without replying.
    const claimed = await claimTasks(busy.client, { max_batch: 16, ttl_seconds: 300 });
    expect(claimed.isError).not.toBe(true);
    const claimId = (JSON.parse((claimed.content[0] as { text: string }).text) as { claim_id: string }).claim_id;
    expect((await acknowledgeTasks(busy.client, { claim_id: claimId })).isError).not.toBe(true);
    await idle(busy.name, 20);
    await idle(free.name, 600);
    const configPath = await writeConfig([{ soa: soa.name, leads: [busy.name, free.name], escalate_to: manager }]);
    const stateHome = join(dir, "state-assign");

    const first = reportOf(await run(configPath, stateHome));
    expect(first.schema).toBe(2);
    expect(first.leads).toEqual([
      expect.objectContaining({ lead: busy.name, soa: soa.name, sw4rm_state: "WAITING", state: expect.objectContaining({ kind: "dormant", turn: "idle", work: expect.objectContaining({ kind: "assignment", id: assignment }) }) }),
      expect.objectContaining({ lead: free.name, soa: soa.name, sw4rm_state: "RUNNABLE", state: { kind: "quiet", turn: "idle" } }),
    ]);
    expect(first.actions).toEqual([expect.objectContaining({ kind: "remind", rule: 6, to: soa.name, status: "done" })]);
    const reminders = await systemTasks(soa.name);
    expect(reminders).toHaveLength(1);
    expect(reminders[0]!.payload.content).toContain(JSON.stringify(assignment));

    // A second pass inside the escalation window does nothing.
    expect(reportOf(await run(configPath, stateHome)).actions).toEqual([]);

    // Age the reminder past escalate_after: the next pass escalates once, to the manager mailbox and the log.
    const remindKey = first.actions[0]!.fire_key;
    await redis.set(WATCHDOG_KEYS.fired(remindKey), JSON.stringify({ fired_at: ago(16), rule: 6 }), "EX", 3600);
    const third = reportOf(await run(configPath, stateHome));
    expect(third.actions).toEqual([expect.objectContaining({ kind: "escalate", rule: 7, to: manager, status: "done" })]);
    expect(await systemTasks(manager)).toHaveLength(1);
    const log = (await readFile(join(stateHome, "gptqueue", "watchdog", "escalations.jsonl"), "utf8")).trim().split("\n").map((l) => JSON.parse(l) as Record<string, unknown>);
    expect(log).toEqual([expect.objectContaining({ rule: 7, lead: busy.name, to: manager, operator_mailbox: "ok" })]);
    expect(reportOf(await run(configPath, stateHome)).actions).toEqual([]);
  });

  it("an answered assignment is closed; a running lead is never dormant", async () => {
    const soa = await registered("wd2-soa");
    const done = await registered("wd2-done");
    const working = await registered("wd2-working");
    const task = await send(soa.client, soa.name, done.name, 40);
    expect(await done.client.sendMessage({ id: randomUUID(), from: done.name, to: soa.name, timestamp: new Date().toISOString(), type: "result", payload: { content: "done", in_reply_to: task } })).toBe(true);
    await idle(done.name, 30);
    await send(soa.client, soa.name, working.name, 40);
    await running(working.name, 30);
    const configPath = await writeConfig([{ soa: soa.name, leads: [done.name, working.name], escalate_to: null }]);
    const report = reportOf(await run(configPath, join(dir, "state-answered"), true));
    expect(report.leads.map((l) => l.state.kind)).toEqual(["quiet", "running"]);
    expect(report.actions).toEqual([]);
  });

  it("a lead without turn state is dormant only on an unclaimed task, not on a status message", async () => {
    const soa = await registered("wd2-soa");
    const pi = name("wd2-pi");
    const quietPi = name("wd2-quietpi");
    const task = await send(soa.client, soa.name, pi, 25);
    await send(soa.client, soa.name, quietPi, 25, "status", "FYI only");
    const configPath = await writeConfig([{ soa: soa.name, leads: [pi, quietPi], escalate_to: null }]);
    const report = reportOf(await run(configPath, join(dir, "state-pi"), true));
    expect(report.leads).toEqual([
      expect.objectContaining({ lead: pi, sw4rm_state: "WAITING", state: expect.objectContaining({ kind: "dormant", turn: "unknown", work: expect.objectContaining({ kind: "inbox", id: task }) }) }),
      expect.objectContaining({ lead: quietPi, sw4rm_state: "AGENT_STATE_UNSPECIFIED", state: { kind: "quiet", turn: "unknown" } }),
    ]);
    expect(report.actions).toEqual([expect.objectContaining({ kind: "remind", rule: 6, to: soa.name, status: "planned" })]);
  });

  it("dates an inbox task by its server-side send time, not the sender's future timestamp", async () => {
    const soa = await registered("wd2-soa");
    const lead = name("wd2-skewed");
    const id = randomUUID();
    // The sender claims the task was sent 2 h in the future; the server enqueued it 20 min ago.
    expect(await soa.client.sendMessage({ id, from: soa.name, to: lead, timestamp: new Date(Date.now() + 2 * 3600_000).toISOString(), type: "task", payload: { content: "x" } })).toBe(true);
    await redis.pexpire(SESSION_KEYS.outstanding(soa.name, id), OUTSTANDING_TTL_MS - 20 * 60_000);
    const configPath = await writeConfig([{ soa: soa.name, leads: [lead], escalate_to: null }]);
    const report = reportOf(await run(configPath, join(dir, "state-skew"), true));
    const state = report.leads[0]!.state;
    expect(state).toMatchObject({ kind: "dormant", turn: "unknown", work: { kind: "inbox", id } });
    expect(Date.now() - Date.parse((state as { since: string }).since)).toBeGreaterThan(19 * 60_000);
    expect(report.actions.map((a) => a.rule)).toEqual([6]);
  });

  it("an unacknowledged claim held while idle is open work", async () => {
    const soa = await registered("wd2-soa");
    const holder = await registered("wd2-holder");
    // A task from someone other than the supervisor, so only the claim can make the lead dormant.
    const peer = await registered("wd2-peer");
    await send(peer.client, peer.name, holder.name, 30);
    const claimed = await claimTasks(holder.client, { max_batch: 16, ttl_seconds: 3600 });
    const claimId = (JSON.parse((claimed.content[0] as { text: string }).text) as { claim_id: string }).claim_id;
    // Back-date the claim record, as if it was taken 20 minutes ago.
    const record = JSON.parse((await redis.hget(CLAIM_KEYS.claims, claimId))!) as Record<string, unknown>;
    await redis.hset(CLAIM_KEYS.claims, claimId, JSON.stringify({ ...record, claimed_at: ago(20) }));
    await idle(holder.name, 18);
    const configPath = await writeConfig([{ soa: soa.name, leads: [holder.name], escalate_to: null }]);
    const report = reportOf(await run(configPath, join(dir, "state-claim"), true));
    expect(report.leads[0]!.state).toEqual(expect.objectContaining({ kind: "dormant", since: expect.any(String), work: expect.objectContaining({ kind: "claim", id: claimId }) }));
    expect(report.actions.map((a) => a.rule)).toEqual([6]);
    await acknowledgeTasks(holder.client, { claim_id: claimId });
  });

  it("a schema-2 config error exits 2", async () => {
    const path = join(dir, "bad-v2.json");
    await writeFile(path, JSON.stringify({ schema_version: 2, groups: [{ soa: "s", leads: ["a"] }, { soa: "t", leads: ["a"] }], thresholds_min: { dormant: 15, escalate_after: 15 }, max_actions_per_run: 5 }));
    const result = await runWatchdog({ configPath: path, dryRun: true, redisUrl: REDIS_URL, stateHome: join(dir, "x"), configHome: join(dir, "no-alerts") });
    expect(result).toEqual({ exitCode: 2, output: { error: "config_invalid", reason: expect.stringContaining("more than one group") } });
  });
});
