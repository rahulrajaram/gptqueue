import { execFile } from "node:child_process";
import { randomUUID } from "node:crypto";
import { mkdtempSync, readdirSync, readFileSync, rmSync, statSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { promisify } from "node:util";
import { beforeAll, describe, expect, it } from "vitest";
import { SESSION_KEYS } from "../src/core/keys.js";
import { publishRoute } from "../src/core/wake-route.js";
import { RedisClient } from "../src/mcp-server/redis-client.js";
import { sendMessage } from "../src/mcp-server/tools/send-message.js";
import {
  BridgeConfigSchema,
  authorizeSocketRequest,
  bridgeStateSemanticallyChanged,
  evaluateReconcile,
  initialBridgeState,
  parsePersistedState,
  recordClaimOwned,
  recordWakeAccepted,
  releaseClaimOwned,
  renderSystemdUnit,
  transitionRemotePhase,
  type BridgeConfig,
  type RemoteInboxSnapshot,
} from "../src/transports/bridge-state.js";
import { BridgeSupervisor } from "../src/transports/bridge-supervisor.js";
import { privateRedisEnv, testRedisUrl } from "./helpers/test-redis.js";
// @ts-expect-error untyped local ESM tooling module
import { ensureTestBuild } from "../scripts/lib/ensure-test-build.mjs";

const execFileAsync = promisify(execFile);

beforeAll(async () => {
  await ensureTestBuild(process.cwd());
}, 180_000);

const makeSampleConfig = (overrides: Partial<BridgeConfig> = {}): BridgeConfig =>
  BridgeConfigSchema.parse({
    version: 1,
    name: "sample-bridge",
    state_dir: "/tmp/gptqueue-sample-bridge",
    local: {
      mailbox: "local-agent",
      caller_id: "caller-token-1",
      runtime_kind: "generic",
      redis_url: "redis://127.0.0.1:6379/0",
    },
    remote: {
      role_mailbox: "remote-role-mailbox",
      runtime_id: "stable-runtime-1",
      allowed_peers: ["remote-peer-a"],
      guest_bin: "/usr/local/bin/gptqueue",
      runner: ["/bin/sh", "-c"],
    },
    policy: {
      reconcile_interval_ms: 1000,
      rewake_cooldown_ms: 5000,
      max_wake_attempts: 2,
      max_owned_claims: 2,
      reconnect_initial_ms: 200,
      reconnect_max_ms: 1000,
      request_timeout_ms: 5000,
    },
    ...overrides,
  });

const makeSnapshot = (overrides: Partial<RemoteInboxSnapshot> = {}): RemoteInboxSnapshot =>
  Object.freeze({
    depth: 1,
    generation: "a".repeat(64),
    oldest_timestamp: "2027-01-01T00:00:00.000Z",
    oldest_age_ms: 1500,
    head_sender: "remote-peer-a",
    head_id: randomUUID(),
    head_type: "task",
    unrelated_count: 0,
    active_claims: 0,
    dlq_depth: 0,
    ...overrides,
  });

describe("bridge-state pure state machine and threat-model policy", () => {
  it("validates configuration bounds strictly", () => {
    expect(() =>
      BridgeConfigSchema.parse({
        version: 1,
        name: "bad",
        state_dir: "relative/path",
        local: { mailbox: "a", caller_id: "c", runtime_kind: "generic" },
        remote: { role_mailbox: "b", runtime_id: "r", allowed_peers: ["p"], runner: ["/bin/sh"] },
      }),
    ).toThrow();
    expect(() =>
      BridgeConfigSchema.parse({
        version: 1,
        name: "bad-agy",
        state_dir: "/tmp/x",
        local: { mailbox: "a", caller_id: "c", runtime_kind: "agy" },
        remote: { role_mailbox: "b", runtime_id: "r", allowed_peers: ["p"], runner: ["/bin/sh"] },
      }),
    ).toThrow(/conversation_id/);
    expect(() =>
      BridgeConfigSchema.parse({
        version: 1,
        name: "bad-peers",
        state_dir: "/tmp/x",
        local: { mailbox: "a", caller_id: "c", runtime_kind: "generic" },
        remote: { role_mailbox: "b", runtime_id: "r", allowed_peers: [], runner: ["/bin/sh"] },
      }),
    ).toThrow();
    // Auto-generated gptqueue-shell-* names are valid for local.mailbox and allowed_peers,
    // while remote.role_mailbox must remain outside the generated prefix.
    const generatedShellConfig = BridgeConfigSchema.parse({
      version: 1,
      name: "pair-example",
      state_dir: "/tmp/pair-example",
      local: {
        mailbox: "gptqueue-shell-agy-proj-11111111-1111-1111-1111-111111111111",
        caller_id: "11111111-1111-1111-1111-111111111111",
        runtime_kind: "agy",
        conversation_id: "11111111-1111-1111-1111-111111111111",
      },
      remote: {
        role_mailbox: "bridge-role-example",
        runtime_id: "11111111-1111-1111-1111-111111111111",
        allowed_peers: ["gptqueue-shell-codex-proj-22222222-2222-2222-2222-222222222222"],
        runner: ["/bin/sh"],
      },
    });
    expect(generatedShellConfig.local.mailbox).toContain("gptqueue-shell-agy-");
    expect(() =>
      BridgeConfigSchema.parse({
        version: 1,
        name: "bad-role",
        state_dir: "/tmp/x",
        local: { mailbox: "a", caller_id: "c", runtime_kind: "generic" },
        remote: {
          role_mailbox: "gptqueue-shell-agy-collides",
          runtime_id: "r",
          allowed_peers: ["p"],
          runner: ["/bin/sh"],
        },
      }),
    ).toThrow();
  });

  it("resets wake budget on local session restart so crash-after-wake-ACK never strands mail", () => {
    const config = makeSampleConfig();
    let state = transitionRemotePhase(initialBridgeState(1000), "connected", "ready", 1000);
    const snap = makeSnapshot();

    // Session 1 gets woken (attempt 1).
    const first = evaluateReconcile(state, snap, { state: "ready", session_id: "sess-1" }, config, 1000);
    expect(first.action.kind).toBe("send_wake");
    if (first.action.kind !== "send_wake") throw new Error("expected send_wake");
    expect(first.action.attempt).toBe(1);
    state = recordWakeAccepted(
      first.state,
      {
        generation: snap.generation!,
        local_session_id: "sess-1",
        attempts: 1,
        generation_attempts: 1,
        last_wake_at_ms: 1000,
        last_message_id: "msg-1",
      },
      1000,
    );

    // Within cooldown on same session -> noop.
    const duringCooldown = evaluateReconcile(state, snap, { state: "ready", session_id: "sess-1" }, config, 2000);
    expect(duringCooldown.action.kind).toBe("noop");

    // Local crashes before claiming and restarts with sess-2 -> immediate re-wake (attempt 1), epoch bumped!
    const afterRestart = evaluateReconcile(state, snap, { state: "ready", session_id: "sess-2" }, config, 2500);
    expect(afterRestart.state.local_epoch).toBe(2);
    expect(afterRestart.action.kind).toBe("send_wake");
    if (afterRestart.action.kind === "send_wake") {
      expect(afterRestart.action.attempt).toBe(1);
      expect(afterRestart.action.local_session_id).toBe("sess-2");
    }
  });

  it("bounds wake retries and emits wake_budget_exhausted alert without spamming", () => {
    const config = makeSampleConfig();
    let state = transitionRemotePhase(initialBridgeState(1000), "connected", "ready", 1000);
    const snap = makeSnapshot();

    const r1 = evaluateReconcile(state, snap, { state: "ready", session_id: "sess-1" }, config, 1000);
    expect(r1.action.kind).toBe("send_wake");
    state = recordWakeAccepted(
      r1.state,
      { generation: snap.generation!, local_session_id: "sess-1", attempts: 1, generation_attempts: 1, last_wake_at_ms: 1000, last_message_id: "m1" },
      1000,
    );

    const r2 = evaluateReconcile(state, snap, { state: "ready", session_id: "sess-1" }, config, 7000);
    expect(r2.action.kind).toBe("send_wake");
    if (r2.action.kind === "send_wake") expect(r2.action.attempt).toBe(2);
    state = recordWakeAccepted(
      r2.state,
      { generation: snap.generation!, local_session_id: "sess-1", attempts: 2, generation_attempts: 2, last_wake_at_ms: 7000, last_message_id: "m2" },
      7000,
    );

    // Exhausted (max_wake_attempts = 2) -> alert once, then noop.
    const r3 = evaluateReconcile(state, snap, { state: "ready", session_id: "sess-1" }, config, 20_000);
    expect(r3.state.blocked_reason).toBe("wake_budget_exhausted");
    expect(r3.action.kind).toBe("alert");

    const r4 = evaluateReconcile(r3.state, snap, { state: "ready", session_id: "sess-1" }, config, 30_000);
    expect(r4.action.kind).toBe("noop");
    expect(r4.state.blocked_reason).toBe("wake_budget_exhausted");
  });

  it("holds archived local sessions and blocks unrelated queue heads explicitly", () => {
    const config = makeSampleConfig();
    const connected = transitionRemotePhase(initialBridgeState(1000), "connected", "ready", 1000);
    const snap = makeSnapshot();

    const archived = evaluateReconcile(
      connected,
      snap,
      { state: "archived", reason: "wake_route_archived" },
      config,
      2000,
    );
    expect(archived.state.blocked_reason).toBe("local_archived");
    expect(archived.action).toMatchObject({ kind: "alert", reason: "local_archived" });

    const foreign = evaluateReconcile(
      connected,
      makeSnapshot({ head_sender: "unapproved-stranger" }),
      { state: "ready", session_id: "sess-1" },
      config,
      2000,
    );
    expect(foreign.state.blocked_reason).toBe("unrelated_head");
    expect(foreign.action).toMatchObject({
      kind: "alert",
      reason: "unrelated_head",
      head_sender: "unapproved-stranger",
    });
  });

  it("enforces bounded owned_claims capacity and strict socket authorization", () => {
    const config = makeSampleConfig();
    let state = transitionRemotePhase(initialBridgeState(1000), "connected", "ready", 1000);
    state = evaluateReconcile(state, makeSnapshot({ depth: 0, generation: null }), { state: "ready", session_id: "s1" }, config, 1000).state;

    const c1 = randomUUID();
    const c2 = randomUUID();
    const c3 = randomUUID();
    const r1 = recordClaimOwned(state, c1, "t1", 2, 1000);
    expect(r1.ok).toBe(true);
    if (!r1.ok) throw new Error();
    const r2 = recordClaimOwned(r1.value, c2, "t2", 2, 1001);
    expect(r2.ok).toBe(true);
    if (!r2.ok) throw new Error();
    const r3 = recordClaimOwned(r2.value, c3, "t3", 2, 1002);
    expect(r3.ok).toBe(false);

    // Releasing frees capacity.
    state = releaseClaimOwned(r2.value, c1, 1003);
    expect(recordClaimOwned(state, c3, "t3", 2, 1004).ok).toBe(true);

    // Authorization checks.
    expect(authorizeSocketRequest("wrong", { op: "status" }, state, config)).toEqual({
      ok: false,
      error: { code: "unauthorized_caller" },
    });
    expect(authorizeSocketRequest("caller-token-1", { op: "send", to: "stranger", content: "hi", idempotency_key: "k1" }, state, config)).toEqual({
      ok: false,
      error: { code: "pair_only", reason: "recipient_not_in_allowed_peers" },
    });
    expect(authorizeSocketRequest("caller-token-1", { op: "ack", claim_id: c1 }, state, config)).toEqual({
      ok: false,
      error: { code: "unowned_claim" },
    });
    expect(authorizeSocketRequest("caller-token-1", { op: "ack", claim_id: c2 }, state, config).ok).toBe(true);

    // Persisted state round-trip respects bounds.
    const reloaded = parsePersistedState(JSON.parse(JSON.stringify(state)), 1, 2000);
    expect(reloaded.corrupt).toBe(false);
    expect(Object.keys(reloaded.state.owned_claims).length).toBeLessThanOrEqual(1);
    expect(bridgeStateSemanticallyChanged(state, { ...state, updated_at_ms: state.updated_at_ms + 5000 })).toBe(false);
    expect(bridgeStateSemanticallyChanged(state, { ...state, blocked_reason: "local_archived" })).toBe(true);

    const unit = renderSystemdUnit(config, "/usr/bin/node", "/opt/gptqueue/bin/gptqueue", "/etc/bridge.json");
    expect(unit).toContain("UMask=0077");
    expect(unit).toContain("LimitCORE=0");
    expect(unit).toContain("Restart=on-failure");
  });
});

describe("BridgeSupervisor live Redis and real process restart integration", () => {
  it("recovers unclaimed mail after wake-ACK + local crash/restart, preserves quiet traffic, and enforces pair-only + archive + lock guards", async () => {
    const dir = mkdtempSync(join(tmpdir(), "bridge-sup-"));
    const stateDir = join(dir, "state");
    const redisUrl = testRedisUrl();
    const bin = resolve("bin/gptqueue");
    const localMailbox = `local-agent-${randomUUID().slice(0, 8)}`;
    const roleMailbox = `bridge-role-${randomUUID().slice(0, 8)}`;
    const peerMailbox = `remote-peer-${randomUUID().slice(0, 8)}`;
    const strangerMailbox = `stranger-${randomUUID().slice(0, 8)}`;
    const callerId = `caller-${randomUUID().slice(0, 8)}`;
    const runnerPath = join(dir, "mock-runner.sh");
    const pidFile = join(dir, "remote-child.pid");

    writeFileSync(
      runnerPath,
      `#!/bin/sh
echo $$ > "${pidFile}"
exec "$@"
`,
      { mode: 0o700 },
    );

    const config = BridgeConfigSchema.parse({
      version: 1,
      name: `test-bridge-${randomUUID().slice(0, 8)}`,
      state_dir: stateDir,
      local: {
        mailbox: localMailbox,
        caller_id: callerId,
        runtime_kind: "generic",
        redis_url: redisUrl,
      },
      remote: {
        role_mailbox: roleMailbox,
        runtime_id: `runtime-${randomUUID().slice(0, 8)}`,
        allowed_peers: [peerMailbox],
        guest_bin: bin,
        runner: ["/usr/bin/env", `REDIS_URL=${redisUrl}`, runnerPath],
      },
      policy: {
        reconcile_interval_ms: 500,
        rewake_cooldown_ms: 60_000,
        max_wake_attempts: 3,
        max_owned_claims: 16,
        reconnect_initial_ms: 200,
        reconnect_max_ms: 1000,
        request_timeout_ms: 5000,
      },
    });

    const localClient1 = new RedisClient(null, redisUrl);
    const localClient2 = new RedisClient(null, redisUrl);
    const peerClient = new RedisClient(null, redisUrl);
    const strangerClient = new RedisClient(null, redisUrl);
    const logs: string[] = [];
    const supervisor = new BridgeSupervisor(config, { log: (line) => logs.push(line) });
    const socketPath = join(stateDir, "control");

    const runBridgeClient = async (caller: string, payload: object) => {
      try {
        const { stdout } = await execFileAsync(
          process.execPath,
          [bin, "bridge-client", "--socket", socketPath, "--caller", caller, JSON.stringify(payload)],
          { env: privateRedisEnv({ ...process.env }, redisUrl), timeout: 10_000 },
        );
        return { exitCode: 0, body: JSON.parse(stdout.trim()) };
      } catch (error) {
        const errObj = error as { code?: number; stdout?: string };
        return {
          exitCode: errObj.code ?? 1,
          body: errObj.stdout ? JSON.parse(errObj.stdout.trim()) : null,
        };
      }
    };

    try {
      await localClient1.register("both", localMailbox);
      await peerClient.register("both", peerMailbox);
      await strangerClient.register("both", strangerMailbox);

      // Single-instance lock check: second supervisor on same state_dir fails immediately.
      expect(() => new BridgeSupervisor(config)).toThrow(/lock held/i);

      await supervisor.start();
      await expect.poll(() => supervisor.getState().remote_state, { timeout: 10_000 }).toBe("ready");

      // 1. Remote consenting peer sends a task -> local agent receives wake #1.
      const task1 = (await sendMessage(peerClient, { type: "task", to: roleMailbox, content: "work-item-1" })).structuredContent;
      await expect.poll(async () => localClient1.getQueueDepth(), { timeout: 10_000 }).toBe(1);
      expect(supervisor.getState().wake?.local_session_id).toBe(localClient1.sessionId);

      // 2. SIMULATE CRASH AFTER WAKE ACK BEFORE REMOTE CLAIM:
      //    localClient1 dies without claiming remote task; localClient2 starts with a new session_id!
      await localClient1.closeCurrentSession();
      await localClient1.shutdown();
      await localClient2.register("both", localMailbox);

      // Supervisor detects the new local session, resets wake budget, and wakes localClient2!
      await expect.poll(async () => localClient2.getQueueDepth(), { timeout: 10_000 }).toBe(2);
      expect(supervisor.getState().local_epoch).toBeGreaterThanOrEqual(2);
      expect(supervisor.getState().wake?.local_session_id).toBe(localClient2.sessionId);

      // 3. Stale/forked caller rejected; valid caller claims, replies, and acks via bridge-client!
      const badCaller = await runBridgeClient("forked-caller-id", { op: "pending" });
      expect(badCaller.exitCode).toBe(1);
      expect(badCaller.body).toMatchObject({ status: "error", error: { code: "unauthorized_caller" } });

      const unownedAck = await runBridgeClient(callerId, { op: "ack", claim_id: randomUUID() });
      expect(unownedAck.exitCode).toBe(1);
      expect(unownedAck.body).toMatchObject({ status: "error", error: { code: "unowned_claim" } });

      const claimed = await runBridgeClient(callerId, { op: "claim", ttl_seconds: 300 });
      expect(claimed.exitCode).toBe(0);
      expect(claimed.body.claimed).toBe(true);
      expect(JSON.parse(claimed.body.task).id).toBe(task1.message_id);

      const replied = await runBridgeClient(callerId, {
        op: "reply",
        claim_id: claimed.body.claim_id,
        type: "result",
        content: "completed-1",
      });
      expect(replied.exitCode).toBe(0);
      expect(replied.body.message_id).toBeTruthy();

      const acked = await runBridgeClient(callerId, { op: "ack", claim_id: claimed.body.claim_id });
      expect(acked.exitCode).toBe(0);
      expect(acked.body.acknowledged).toBe(1);
      expect(await peerClient.getQueueDepth()).toBe(1);

      // 4. Bidirectional send: consenting peer succeeds, non-consenting stranger fails pair_only.
      const goodSend = await runBridgeClient(callerId, {
        op: "send",
        to: peerMailbox,
        content: "outbound-from-host",
        idempotency_key: "out-1",
      });
      expect(goodSend.exitCode).toBe(0);
      expect(await peerClient.getQueueDepth()).toBe(2);

      const badSend = await runBridgeClient(callerId, {
        op: "send",
        to: strangerMailbox,
        content: "should-not-cross",
        idempotency_key: "bad-1",
      });
      expect(badSend.exitCode).toBe(1);
      expect(badSend.body).toMatchObject({ status: "error", error: { code: "pair_only" } });
      expect(await strangerClient.getQueueDepth()).toBe(0);

      // 5. Quiet traffic preservation & zero idle disk-write amplification.
      const wakesBeforeQuiet = await localClient2.getQueueDepth();
      await sendMessage(peerClient, { type: "status", to: roleMailbox, content: "quiet-progress" });
      await supervisor.reconcile();
      const statePath = join(stateDir, "state.json");
      const mtimeBeforeIdle = statSync(statePath).mtimeMs;
      await new Promise((r) => setTimeout(r, 1200));
      expect(await localClient2.getQueueDepth()).toBe(wakesBeforeQuiet);
      // Repeated idle reconcile ticks without semantic state transitions must not rewrite state.json.
      expect(statSync(statePath).mtimeMs).toBe(mtimeBeforeIdle);

      // 6. Remote bridge process disconnect & automatic reconnect!
      const childPid = Number(readFileSync(pidFile, "utf8").trim());
      expect(Number.isInteger(childPid) && childPid > 0).toBe(true);
      process.kill(childPid, "SIGTERM");
      await expect.poll(() => Number(readFileSync(pidFile, "utf8").trim()), { timeout: 10_000 }).not.toBe(childPid);
      await expect.poll(() => supervisor.getState().remote_state, { timeout: 10_000 }).toBe("ready");
      const newChildPid = Number(readFileSync(pidFile, "utf8").trim());
      expect(newChildPid).not.toBe(childPid);

      // 7. Unrelated sender at queue head is detected, blocked, and NEVER claimed!
      //    Drain quiet status first via remote queue clear so stranger is at head.
      await peerClient.adapterConnection.del(SESSION_KEYS.queue(roleMailbox));
      await sendMessage(strangerClient, { type: "task", to: roleMailbox, content: "unapproved-injection" });
      await expect.poll(() => supervisor.getState().blocked_reason, { timeout: 10_000 }).toBe("unrelated_head");
      expect(supervisor.getState().head_sender).toBe(strangerMailbox);
      expect(supervisor.getState().oldest_pending_age_ms).not.toBeNull();
      const strangerClaim = await runBridgeClient(callerId, { op: "claim", ttl_seconds: 60 });
      expect(strangerClaim.exitCode).toBe(1);
      expect(strangerClaim.body).toMatchObject({ status: "error", error: { code: "pair_only" } });

      // 8. Archive hold: archived local session is NEVER woken and rejects socket mutations.
      await peerClient.adapterConnection.del(SESSION_KEYS.queue(roleMailbox));
      const regRaw = await localClient2.adapterConnection.hget(SESSION_KEYS.registry, localMailbox);
      const registeredAt = JSON.parse(regRaw!).registered_at as string;
      await publishRoute(localClient2.adapterConnection, localMailbox, registeredAt, "archived");
      const wakesBeforeArchive = await localClient2.getQueueDepth();
      await sendMessage(peerClient, { type: "task", to: roleMailbox, content: "while-archived" });
      await expect.poll(() => supervisor.getState().blocked_reason, { timeout: 10_000 }).toBe("local_archived");
      expect(await localClient2.getQueueDepth()).toBe(wakesBeforeArchive);
      const archivedClaim = await runBridgeClient(callerId, { op: "claim", ttl_seconds: 60 });
      expect(archivedClaim.exitCode).toBe(1);
      expect(archivedClaim.body).toMatchObject({ status: "error", error: { code: "local_archived" } });

      // 9. Bounded disk state: no per-notice file sprawl inside stateDir!
      const files = readdirSync(stateDir).sort();
      expect(files.every((f) => ["bridge.lock", "control", "state.json"].includes(f))).toBe(true);
    } finally {
      await supervisor.stop();
      await localClient2.closeCurrentSession().catch(() => undefined);
      await localClient2.shutdown().catch(() => undefined);
      await peerClient.closeCurrentSession().catch(() => undefined);
      await peerClient.shutdown().catch(() => undefined);
      await strangerClient.closeCurrentSession().catch(() => undefined);
      await strangerClient.shutdown().catch(() => undefined);
      rmSync(dir, { recursive: true, force: true });
    }
  }, 45_000);
});
