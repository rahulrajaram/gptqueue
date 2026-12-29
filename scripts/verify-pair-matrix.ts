// Run after npm run build with Node 24. This tests adapter ports, not models.
// Only the controller can start a private Redis. No live endpoint fallback.
import assert from "node:assert/strict";
import { spawn, execFileSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import { mkdirSync, mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { Redis } from "ioredis";
import { privateRedisEnv, privateRedisUrl, startOwnedRedis } from "./lib/owned-redis.mjs";
import { RedisClient } from "../dist/mcp-server/redis-client.js";
import { claimTasks } from "../dist/mcp-server/tools/claim-tasks.js";
import { acknowledgeTasks } from "../dist/mcp-server/tools/acknowledge-tasks.js";
import { sendMessage } from "../dist/mcp-server/tools/send-message.js";
import { SESSION_KEYS, CLAIM_KEYS } from "../dist/core/keys.js";
import { wakeScan } from "../dist/core/inbox-events.js";
import { checkHubInbox } from "../dist/agy/hub-watcher.js";
import { probeAgyInbox, emptyDeliveryJournal } from "../dist/agy/state.js";
import { decideSentinelWake } from "../dist/agy/sentinel.js";
import { createCodexRuntime } from "../dist/registered-shell/codex-runtime.js";
import { createPiRuntime, type Entry } from "../dist/registered-shell/pi-runtime.js";
import { createOpenCodeRuntime } from "../dist/registered-shell/opencode-runtime.js";
import { startInboxDispatcher } from "../dist/registered-shell/inbox-dispatcher.js";

const routes = ["hub", "agy", "codex", "pi", "opencode", "active-mcp"] as const;
type Route = (typeof routes)[number];
const modes = ["tmux", "headless"] as const;
const name = (side: string, mode: string, route: string) => [side, mode, route].join("-");
const channel = "matrix-receipts";
const send = async (c: RedisClient, to: string, nonce: string, task?: string) => {
  const params = { to, type: task ? "result" as const : "task" as const, content: nonce,
    in_reply_to: task, idempotency_key: "matrix-" + (task ?? nonce) };
  const first = (await sendMessage(c, params)).structuredContent;
  assert.equal(first.status, "sent");
  const again = (await sendMessage(c, params)).structuredContent;
  assert.equal(again.message_id, first.message_id);
  assert.equal(again.deduplicated, true);
  return String(first.message_id);
};

async function endpoint(url: string, route: Route, agent: string, control: Redis) {
  const c = new RedisClient(null, url);
  const { session_id } = await c.register("both", agent);
  const redis = c.adapterConnection;
  const id = randomUUID();
  const { registered_at } = JSON.parse((await redis.hget(SESSION_KEYS.registry, agent))!);
  let turns = 0;
  const abandoned = new Set<string>();
  const activate = async () => {
    const result = await claimTasks(c, { max_batch: 16, ttl_seconds: 2 });
    const claim = result.structuredContent.claim as { tasks: string[]; claim_id: string };
    assert(claim, "activation without mail");
    const work = claim.tasks.map(s => JSON.parse(s)).filter(m => m.type !== "status");
    assert.equal(work.length, 1, "empty, quiet or duplicate activation");
    const [m] = work;
    assert.equal(m.to, agent);
    assert.equal(m.type, agent.startsWith("receiver-") ? "task" : "result");
    turns++;
    const nonce = m.payload.content;
    if (m.type === "task" && nonce.startsWith("recover-") && !abandoned.has(m.id)) {
      abandoned.add(m.id);
      await control.rpush(channel, JSON.stringify({ abandoned: claim.claim_id, agent, nonce, message: m.id }));
      return;
    }
    const reply = m.type === "task" ? await send(c, m.from, nonce, m.id) : undefined;
    const ack = await acknowledgeTasks(c, { claim_id: claim.claim_id });
    assert.equal(ack.structuredContent.acknowledged, claim.tasks.length);
    await control.rpush(channel, JSON.stringify({ agent, from: m.from, nonce, message: m.id,
      parent: m.payload.in_reply_to, reply, claim: claim.claim_id, turns }));
  };
  let pending = Promise.resolve();
  const wake = () => {
    pending = pending.then(activate).catch(async e => { await control.rpush(channel,
      JSON.stringify({ failed: agent, error: String(e).slice(0, 180) })); });
    return pending;
  };
  const identity = { runtime_id: id, epoch: id, working_directory: process.cwd() };
  const entries: Entry[] = [];
  const start = async () => {
    switch (route) {
      case "codex":
        return createCodexRuntime({ ...identity, client: route }, { expectedAgent: agent, client: {
          close: async () => {}, request: async method => {
            switch (method) {
              case "thread/read": return { id, cwd: process.cwd(), status: { type: "idle" }, turns: [] };
              case "thread/resume": return {};
              case "thread/turns/list": return { data: [], nextCursor: null };
              case "mcpServer/tool/call": return { structuredContent: { agent } };
              case "turn/start": await wake(); return { turn: { id: randomUUID() } };
              default: throw new Error(method);
            }
          },
        } });
      case "pi":
        return createPiRuntime({ ...identity, client: route }, {
          getContext: () => ({ cwd: process.cwd(), isIdle: () => true, hasPendingMessages: () => false,
            sessionManager: { getSessionId: () => id, getEntries: () => entries } }),
          sendMessage: (p, options) => {
            assert(options.triggerTurn);
            const { details } = p as { details: { operation_id: string; runtime_id: string } };
            void wake().then(() => entries.push({ type: "custom", customType: "gptqueue-inbox-activation-completed",
              data: { ...details, turn_id: randomUUID() } }));
          },
        });
      case "opencode":
        return createOpenCodeRuntime({ ...identity, client: route }, {
          readIdentity: async () => identity, status: async () => "idle", history: async () => [],
          promptAsync: async () => { await wake(); },
        });
      default: return null;
    }
  };
  const adapter = await start();
  const dispatcher = adapter && await startInboxDispatcher(redis, agent, adapter, { intervalMs: 30 });
  const dir = join(process.env.HOME!, agent);
  mkdirSync(dir, { mode: 0o700 });
  let journal = emptyDeliveryJournal(id, agent);
  let stopped = false;
  const listen = async () => {
    while (!stopped && !dispatcher) {
      if (route === "hub") {
        await checkHubInbox(redis, { idle: async target => target !== id ? null :
          () => async () => { await wake(); return "accepted"; } }, [dir], id, { mailbox: agent, registered_at });
      } else if (route === "agy") {
        const r = await probeAgyInbox(redis, agent, session_id);
        assert(r.ok);
        const decision = decideSentinelWake(r.snapshot, journal, "RUN_STATE_IDLE");
        if (decision.kind === "wake") { journal = decision.nextJournal; await wake(); }
      } else if ((await wakeScan(redis, agent)).wakeEligible) {
        // Generic MCP has no native idle adapter. This is an active consumer only.
        await wake();
      }
      await delay(25);
    }
  };
  const listening = listen().catch(async e => { await control.rpush(channel, JSON.stringify({ failed: agent, error: String(e) })); });
  return { c, close: async () => {
    stopped = true;
    await listening;
    await dispatcher?.close();
    await adapter?.close();
    await pending;
    await c.closeCurrentSession();
    await c.shutdown();
  } };
}

async function worker(side: string, mode: string) {
  const url = privateRedisUrl(process.env.REDIS_URL);
  const reader = new Redis(url);
  const control = new Redis(url);
  const agents = new Map<string, Awaited<ReturnType<typeof endpoint>>>();
  const label = side + "-" + mode;
  try {
    assert.equal(Boolean(process.env.TMUX && process.stdout.isTTY), mode === "tmux");
    if (mode === "headless") assert(!process.env.TMUX && !process.stdout.isTTY);
    for (const route of routes) {
      const agent = name(side, mode, route);
      agents.set(agent, await endpoint(url, route, agent, control));
    }
    await control.rpush(channel, JSON.stringify({ ready: label }));
    for (;;) {
      const item = await reader.blpop(label, 90);
      if (!item || item[1] === "stop") break;
      const { from, to, nonce, quiet } = JSON.parse(item[1]);
      const c = agents.get(from)!.c;
      if (quiet) {
        const r = await sendMessage(c, { to, type: "status", content: nonce });
        assert.equal(r.structuredContent.status, "sent");
      } else {
        const id = await send(c, to, nonce);
        await control.rpush(channel, JSON.stringify({ sent: id, nonce }));
      }
    }
  } catch (e) {
    await control.rpush(channel, JSON.stringify({ failed: label, error: String(e).slice(0, 220) }));
    throw e;
  } finally {
    await Promise.all([...agents.values()].map(a => a.close()));
    await control.rpush(channel, JSON.stringify({ stopped: label }));
    reader.disconnect();
    control.disconnect();
  }
}

async function controller() {
  const dir = mkdtempSync(join(tmpdir(), "gptq-matrix-"));
  const owned = await startOwnedRedis({ root: dir, reap: false });
  const redis = new Redis(owned.url);
  const env = privateRedisEnv({ HOME: dir, PATH: dirname(process.execPath) + ":/usr/bin:/bin",
    SHELL: "/bin/sh", TMPDIR: dir, TERM: "xterm-256color" }, owned.url);
  const tmux = (...args: string[]) => execFileSync("/usr/bin/tmux", ["-S", join(dir, "tmux"), "-f", "/dev/null", ...args],
    { cwd: dir, env, stdio: "pipe", timeout: 5000 });
  const children = [];
  const labels: string[] = [];
  const finish = async () => {
    await delay(400);
    assert.equal(await redis.llen(channel), 0);
    for (const label of labels) await redis.rpush(label, "stop");
    const stopped = new Set<string>();
    for (const _ of labels) stopped.add((await read()).stopped);
    assert.deepEqual(stopped, new Set(labels));
  };
  const read = async () => {
    const result = await redis.blpop(channel, 10);
    assert(result, "missing receipt");
    const item = JSON.parse(result[1]);
    assert(!item.failed, JSON.stringify(item));
    return item;
  };
  let count = 0;
  try {
    for (const side of ["sender", "receiver"]) for (const mode of modes) {
      const label = side + "-" + mode;
      const args = [process.argv[1]!, "worker", side, mode];
      if (mode === "tmux") tmux("new-session", "-d", "-s", label, process.execPath, ...args);
      else children.push(spawn(process.execPath, args, { cwd: dir, env, stdio: ["ignore", "ignore", "inherit"] }));
      labels.push(label);
      assert.equal((await read()).ready, label);
    }
    if (process.argv[2] === "--recovery") {
      // Drop the initial lease at each idle receiver. Only its own adapter
      // can wake it to claim again. Never supply a second task as a nudge.
      const cases = modes.flatMap(mode => routes.filter(r => r !== "active-mcp").map(r => ({
        from: name("sender", mode, r), to: name("receiver", mode === "tmux" ? "headless" : "tmux", r),
        mode, nonce: "recover-" + randomUUID(),
      })));
      for (const c of cases) await redis.rpush("sender-" + c.mode, JSON.stringify(c));
      const receipts: Record<string, unknown>[] = [];
      for (let n = 0; n < cases.length * 4; n++) receipts.push(await read());
      for (const c of cases) {
        const rows = receipts.filter(e => e.nonce === c.nonce);
        const sent = rows.find(e => e.sent);
        const dropped = rows.find(e => e.abandoned);
        const task = rows.find(e => e.reply);
        const reply = rows.find(e => e.parent);
        assert(sent && dropped && task && reply);
        assert.equal(dropped.agent, c.to);
        assert.equal(task.agent, c.to);
        assert.equal(task.from, c.from);
        assert.equal(reply.agent, c.from);
        assert.equal(reply.from, c.to);
        assert.equal(dropped.message, sent.sent);
        assert.equal(task.message, sent.sent);
        assert.equal(reply.parent, sent.sent);
        assert.equal(reply.message, task.reply);
        assert.notEqual(task.claim, dropped.abandoned);
        assert.equal(task.turns, 2);
        assert.equal(reply.turns, 1);
        for (const key of [c.from, c.to]) {
          assert.equal(await redis.llen(SESSION_KEYS.queue(key)), 0);
          assert.equal(await redis.zcard(CLAIM_KEYS.index(key)), 0);
        }
        console.log(JSON.stringify({ ...c, task: task.message, abandoned: dropped.abandoned,
          taskAck: task.claim, resultAck: reply.claim, result: reply.message, status: "recovered" }));
      }
      await finish();
      console.log(JSON.stringify({ recovered: cases.length, extraTurns: 0, nativeModels: false }));
      return;
    }
    for (const side of ["sender", "receiver"]) for (const mode of modes) for (const r of routes) {
      const from = name(side, mode, r);
      const to = name(side === "sender" ? "receiver" : "sender", mode, r);
      await redis.rpush(side + "-" + mode, JSON.stringify({ from, to, quiet: true, nonce: randomUUID() }));
    }
    // All 24 quiet messages must arrive without triggering a turn.
    await delay(400);
    assert.equal(await redis.llen(channel), 0);
    const turns = new Map<string, number>();
    for (const sourceMode of modes) for (const targetMode of modes) {
      for (const source of routes) for (const target of routes) {
        const from = name("sender", sourceMode, source);
        const to = name("receiver", targetMode, target);
        const nonce = randomUUID();
        await redis.rpush("sender-" + sourceMode, JSON.stringify({ from, to, nonce }));
        const events = [await read(), await read(), await read()];
        const sent = events.find(e => e.sent);
        const task = events.find(e => e.agent === to);
        const reply = events.find(e => e.agent === from);
        assert(events.every(e => e.nonce === nonce));
        assert(sent && task && reply && task.claim && reply.claim && task.claim !== reply.claim);
        assert.equal(task.from, from);
        assert.equal(task.message, sent.sent);
        assert.equal(reply.from, to);
        assert.equal(reply.parent, sent.sent);
        assert.equal(reply.message, task.reply);
        for (const event of [task, reply]) {
          const expected = (turns.get(event.agent) ?? 0) + 1;
          assert.equal(event.turns, expected);
          turns.set(event.agent, expected);
          assert.equal(await redis.llen(SESSION_KEYS.queue(event.agent)), 0);
          assert.equal(await redis.zcard(CLAIM_KEYS.index(event.agent)), 0);
        }
        console.log(JSON.stringify({ from, to, task: task.message, result: reply.message,
          taskAck: task.claim, resultAck: reply.claim, status: "pass" }));
        count++;
      }
    }
    assert.equal(count, routes.length ** 2 * modes.length ** 2);
    await finish();
    console.log(JSON.stringify({ count, claimsAcknowledged: 2 * count, idleAdapters: (routes.length - 1) ** 2 * modes.length ** 2,
      extraTurns: 0, nativeModels: false, isolated: true }));
  } finally {
    for (const child of children) if (child.exitCode === null) child.kill();
    try { tmux("kill-server"); } catch { /* the last pane exited */ }
    redis.disconnect();
    await owned.close();
    rmSync(dir, { recursive: true, force: true });
  }
}

if (process.argv[2] === "worker") await worker(process.argv[3]!, process.argv[4]!);
else await controller();
