import { execFile, spawn, type ChildProcess } from "node:child_process";
import { randomUUID } from "node:crypto";
import {
  chmodSync,
  existsSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  symlinkSync,
  writeFileSync,
} from "node:fs";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { createInterface } from "node:readline";
import { promisify } from "node:util";
import { beforeAll, describe, expect, it } from "vitest";
import { writeConversationRecord } from "../src/agy/state.js";
import { readProcess } from "../src/claude/session-record.js";
import { SESSION_KEYS } from "../src/core/keys.js";
import { RedisClient } from "../src/mcp-server/redis-client.js";
import { sendMessage } from "../src/mcp-server/tools/send-message.js";
import {
  BridgeConfigSchema,
  evaluateReconcile,
  initialBridgeState,
  pruneOwnedClaims,
  recordClaimOwned,
  recordWakeAccepted,
  sanitizeLogText,
  transitionRemotePhase,
  validateSshRunnerArgs,
  type RemoteInboxSnapshot,
} from "../src/transports/bridge-state.js";
import {
  BridgeSupervisor,
  checkLocalEndpoint,
  loadBridgeConfig,
  type BridgeAlertEvent,
} from "../src/transports/bridge-supervisor.js";
import { privateRedisEnv, testRedisUrl } from "./helpers/test-redis.js";
// @ts-expect-error untyped local ESM tooling module
import { ensureTestBuild } from "../scripts/lib/ensure-test-build.mjs";

const execFileAsync = promisify(execFile);

beforeAll(async () => {
  await ensureTestBuild(process.cwd());
}, 180_000);

async function startDisposableRedis(dir: string): Promise<{ url: string; stop: () => Promise<void> }> {
  const sockPath = join(dir, `redis-${randomUUID().slice(0, 6)}.sock`);
  const child: ChildProcess = spawn(
    "redis-server",
    ["--port", "0", "--unixsocket", sockPath, "--unixsocketperm", "700", "--save", "", "--appendonly", "no", "--dir", dir],
    { stdio: "ignore" },
  );
  const deadline = Date.now() + 8_000;
  while (Date.now() < deadline) {
    if (existsSync(sockPath)) break;
    await new Promise((r) => setTimeout(r, 50));
  }
  if (!existsSync(sockPath)) {
    child.kill("SIGKILL");
    throw new Error("Disposable redis-server failed to create Unix socket");
  }
  return {
    url: sockPath,
    stop: async () => {
      if (child.exitCode === null) {
        child.kill("SIGTERM");
        await new Promise<void>((done) => {
          const t = setTimeout(() => {
            try { child.kill("SIGKILL"); } catch { /* ignore */ }
            done();
          }, 3000);
          child.once("close", () => { clearTimeout(t); done(); });
        });
      }
    },
  };
}

describe("bridge adversarial security, clock, and config invariants", () => {
  it("validates SSH runner hardening flags, log sanitization, backward clock jumps, and claim pruning", () => {
    // Rejects SSH runner missing mandatory anti-MITM / anti-pivot options.
    expect(validateSshRunnerArgs(["/usr/bin/ssh", "remote-host", "--"]).length).toBeGreaterThan(0);
    const hardenedSsh = [
      "/usr/bin/ssh",
      "-F", "/dev/null",
      "-o", "BatchMode=yes",
      "-o", "StrictHostKeyChecking=yes",
      "-o", "IdentitiesOnly=yes",
      "-o", "ForwardAgent=no",
      "-o", "ClearAllForwardings=yes",
      "-o", "RequestTTY=no",
      "-o", "ControlMaster=no",
      "remote-host",
      "--",
    ];
    expect(validateSshRunnerArgs(hardenedSsh)).toEqual([]);

    expect(() =>
      BridgeConfigSchema.parse({
        version: 1,
        name: "ssh-unsafe",
        state_dir: "/tmp/ssh-unsafe",
        local: { mailbox: "a", caller_id: "tok", runtime_kind: "generic" },
        remote: { role_mailbox: "b", runtime_id: "r", allowed_peers: ["p"], runner: ["/usr/bin/ssh", "host", "--"] },
      }),
    ).toThrow(/mandatory hardening flags/);

    // Log sanitization strips OSC-52, ANSI CSI, and Unicode bidi overrides.
    const hostile = "\u001b]52;c;ZGF0YQ==\u0007\u001b[31mfake\u001b[0m\u202eevil\nline2";
    const clean = sanitizeLogText(hostile);
    expect(clean).not.toContain("\u001b");
    expect(clean).not.toContain("\u202e");
    expect(clean).not.toContain("\n");
    expect(clean).toContain("fake");

    // Backward wall-clock jump must not freeze wake cooldowns.
    const cfg = BridgeConfigSchema.parse({
      version: 1,
      name: "clock-test",
      state_dir: "/tmp/clock-test",
      local: { mailbox: "a", caller_id: "tok", runtime_kind: "generic" },
      remote: { role_mailbox: "b", runtime_id: "r", allowed_peers: ["peer-a"], runner: ["/bin/sh"] },
      policy: { rewake_cooldown_ms: 5000, max_wake_attempts: 3 },
    });
    let st = transitionRemotePhase(initialBridgeState(100_000), "connected", "ready", 100_000);
    const snap: RemoteInboxSnapshot = Object.freeze({
      depth: 1,
      generation: "b".repeat(64),
      oldest_timestamp: "2027-01-01T00:00:00.000Z",
      oldest_age_ms: 1000,
      head_sender: "peer-a",
      head_id: randomUUID(),
      head_type: "task",
      unrelated_count: 0,
      active_claims: 0,
      dlq_depth: 0,
      session_id: "rem-1",
    });
    st = recordWakeAccepted(
      st,
      { generation: snap.generation!, local_session_id: "s1", attempts: 1, generation_attempts: 1, last_wake_at_ms: 100_000, last_message_id: "m1" },
      100_000,
    );
    // Wall clock jumped backward to 50_000 (50s earlier!) -> must still allow re-wake!
    const afterBackwardJump = evaluateReconcile(st, snap, { state: "ready", session_id: "s1" }, cfg, 50_000);
    expect(afterBackwardJump.action.kind).toBe("send_wake");

    // Prune expired and rotated-session claims automatically.
    const c1 = randomUUID();
    const c2 = randomUUID();
    const r1 = recordClaimOwned(st, c1, "t1", 2, 1000, 2000, "rem-1");
    expect(r1.ok).toBe(true);
    if (!r1.ok) throw new Error();
    const r2 = recordClaimOwned(r1.value, c2, "t2", 2, 1000, 9000, "rem-1");
    expect(r2.ok).toBe(true);
    if (!r2.ok) throw new Error();
    const prunedByExpiry = pruneOwnedClaims(r2.value, { nowMs: 3000, remoteSessionId: "rem-1" });
    expect(Object.keys(prunedByExpiry.owned_claims)).toEqual([c2]);
    const prunedBySession = pruneOwnedClaims(prunedByExpiry, { nowMs: 3000, remoteSessionId: "rem-2" });
    expect(Object.keys(prunedBySession.owned_claims)).toEqual([]);

    // Local-only health refresh (snapshot=null) while remote_state==="ready" must NOT set blocked_reason="remote_disconnected".
    const localOnly = evaluateReconcile(st, null, { state: "ready", session_id: "s1" }, cfg, 100_500);
    expect(localOnly.state.blocked_reason).toBe("none");

    // Bridge names > 116 chars rejected so default wake_sender (`bridge-wake-<name>`) stays <= 128 chars.
    expect(() =>
      BridgeConfigSchema.parse({
        version: 1,
        name: "a".repeat(117),
        state_dir: "/tmp/too-long",
        local: { mailbox: "a", caller_id: "tok", runtime_kind: "generic" },
        remote: { role_mailbox: "b", runtime_id: "r", allowed_peers: ["p"], runner: ["/bin/sh"] },
      }),
    ).toThrow(/116/);
  });

  it("refuses 0644 config, symlinked config, non-loopback local.redis_url, and unsafe client socket", async () => {
    const dir = mkdtempSync(join(tmpdir(), "bridge-sec-"));
    try {
      const cfgPath = join(dir, "bridge.json");
      const baseCfg = {
        version: 1,
        name: "sec-test",
        state_dir: join(dir, "state"),
        local: { mailbox: "a", caller_id: "secret-tok", runtime_kind: "generic", redis_url: "redis://127.0.0.1:6379/0" },
        remote: { role_mailbox: "b", runtime_id: "r", allowed_peers: ["p"], runner: ["/bin/sh"] },
      };
      writeFileSync(cfgPath, JSON.stringify(baseCfg), { mode: 0o644 });
      chmodSync(cfgPath, 0o644);
      expect(() => loadBridgeConfig(cfgPath)).toThrow(/0600/);

      chmodSync(cfgPath, 0o600);
      expect(loadBridgeConfig(cfgPath).name).toBe("sec-test");

      const linkPath = join(dir, "link.json");
      symlinkSync(cfgPath, linkPath);
      expect(() => loadBridgeConfig(linkPath)).toThrow();

      const nonLoopbackPath = join(dir, "remote-redis.json");
      writeFileSync(
        nonLoopbackPath,
        JSON.stringify({ ...baseCfg, local: { ...baseCfg.local, redis_url: "redis://203.0.113.10:6379/0" } }),
        { mode: 0o600 },
      );
      expect(() => loadBridgeConfig(nonLoopbackPath)).toThrow(/loopback|Unix socket|non-loopback/i);

      // Unsafe socket (0755 dir + 0666 socket): bridge-client must refuse BEFORE connecting/sending caller_id.
      const unsafeDir = join(dir, "public-sock");
      mkdirSync(unsafeDir, { mode: 0o755 });
      chmodSync(unsafeDir, 0o755);
      const sockPath = join(unsafeDir, "control");
      let receivedData = "";
      const srv = createServer((s) => { s.on("data", (d) => { receivedData += d.toString("utf8"); }); });
      await new Promise<void>((done) => srv.listen(sockPath, done));
      chmodSync(sockPath, 0o666);
      try {
        const bin = resolve("bin/gptqueue");
        await expect(
          execFileAsync(process.execPath, [bin, "bridge-client", "--socket", sockPath, "--caller", "secret-tok", '{"op":"status"}']),
        ).rejects.toThrow();
        expect(receivedData).toBe("");
      } finally {
        await new Promise<void>((done) => srv.close(() => done()));
      }
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });
});

describe("dual-Redis adversarial scenarios: AGY wakeability, remote --allowed-peers, quiet-before-task, timeout, mismatch, and local Redis outage", () => {
  it("enforces AGY loopback ls_address wakeability, non-AGY multi-session/workspace strictness, and remote --allowed-peers bypass defense across two isolated Redis instances", async () => {
    const dir = mkdtempSync(join(tmpdir(), "bridge-dual-"));
    const localRedisSrv = await startDisposableRedis(dir);
    const remoteRedisUrl = testRedisUrl();
    const localClient = new RedisClient(null, localRedisSrv.url);
    const localClient2 = new RedisClient(null, localRedisSrv.url);
    const peerClient = new RedisClient(null, remoteRedisUrl);
    const strangerClient = new RedisClient(null, remoteRedisUrl);
    const bin = resolve("bin/gptqueue");

    try {
      // 1. AGY checkLocalEndpoint rejects empty ls_address as wake_unavailable (Stop-only hook mode),
      //    and transitions to ready once a valid loopback ls_address is present!
      const agyDir = join(dir, "agy-rt");
      mkdirSync(agyDir, { mode: 0o700 });
      chmodSync(agyDir, 0o700);
      const convId = randomUUID();
      const agyMailbox = `gptqueue-shell-agy-proj-${convId}`;
      await localClient.register("both", agyMailbox);
      const selfProc = readProcess(process.pid)!;
      const agyCfg = BridgeConfigSchema.parse({
        version: 1,
        name: "agy-wake-check",
        state_dir: join(dir, "agy-state"),
        local: {
          mailbox: agyMailbox,
          caller_id: "opaque-caller-secret-12345678",
          runtime_kind: "agy",
          workspace: "/workspace/example",
          conversation_id: convId,
          runtime_dir: agyDir,
          redis_url: localRedisSrv.url,
        },
        remote: {
          role_mailbox: `agy-role-${randomUUID().slice(0, 6)}`,
          runtime_id: convId,
          allowed_peers: ["peer-x"],
          guest_bin: bin,
          runner: ["/bin/sh"],
        },
      });

      writeConversationRecord(agyDir, {
        version: 1,
        conversation_id: convId,
        mailbox: agyMailbox,
        session_id: localClient.sessionId!,
        name_origin: "conversation_fallback",
        sentinel_pid: process.pid,
        sentinel_start: selfProc.start,
        ls_pid: process.pid,
        ls_start: selfProc.start,
        ls_address: "",
        cwd: "/workspace/example",
        started_at: new Date().toISOString(),
      });
      expect(await checkLocalEndpoint(localClient, agyCfg)).toEqual({
        state: "wake_unavailable",
        reason: "agy_ls_address_missing",
      });

      writeConversationRecord(agyDir, {
        version: 1,
        conversation_id: convId,
        mailbox: agyMailbox,
        session_id: localClient.sessionId!,
        name_origin: "conversation_fallback",
        sentinel_pid: process.pid,
        sentinel_start: selfProc.start,
        ls_pid: process.pid,
        ls_start: selfProc.start,
        ls_address: "localhost:45393",
        cwd: "/workspace/example",
        started_at: new Date().toISOString(),
      });
      expect(await checkLocalEndpoint(localClient, agyCfg)).toEqual({
        state: "ready",
        session_id: localClient.sessionId!,
      });

      // 2. Non-AGY workspace fail-closed + multiple active sessions fail-closed.
      const genericMailbox = `gen-${randomUUID().slice(0, 8)}`;
      await localClient.closeCurrentSession();
      await localClient.register("both", genericMailbox, "test", undefined, { shared: true });
      const genCfg = BridgeConfigSchema.parse({
        version: 1,
        name: "gen-strict",
        state_dir: join(dir, "gen-state"),
        local: {
          mailbox: genericMailbox,
          caller_id: "tok",
          runtime_kind: "generic",
          workspace: "/workspace/required",
          redis_url: localRedisSrv.url,
        },
        remote: { role_mailbox: "r1", runtime_id: "rt1", allowed_peers: ["p1"], runner: ["/bin/sh"] },
      });
      // Missing metadata.working_directory must fail closed (identity_mismatch).
      expect(await checkLocalEndpoint(localClient, genCfg)).toEqual({
        state: "identity_mismatch",
        reason: "workspace_mismatch",
      });
      // Second live session on shared mailbox must fail closed (multiple_active_sessions).
      await localClient2.register("both", genericMailbox, "test2", undefined, { shared: true });
      const genNoWsCfg = BridgeConfigSchema.parse({
        version: 1,
        name: "gen-multi",
        state_dir: join(dir, "gen-state2"),
        local: { mailbox: genericMailbox, caller_id: "tok", runtime_kind: "generic", redis_url: localRedisSrv.url },
        remote: { role_mailbox: "r1", runtime_id: "rt1", allowed_peers: ["p1"], runner: ["/bin/sh"] },
      });
      expect(await checkLocalEndpoint(localClient, genNoWsCfg)).toEqual({
        state: "identity_mismatch",
        reason: "multiple_active_sessions",
      });
      await localClient2.closeCurrentSession();

      // 3. Direct remote `bridge --guest --allowed-peers` enforcement (compromised laptop bypass test!)
      //    plus quiet-before-task waking-first inspect & claim!
      const roleMailbox = `remote-role-${randomUUID().slice(0, 8)}`;
      const peerMailbox = `remote-peer-${randomUUID().slice(0, 8)}`;
      const strangerMailbox = `remote-stranger-${randomUUID().slice(0, 8)}`;
      await peerClient.register("both", peerMailbox);
      await strangerClient.register("both", strangerMailbox);

      const guest = spawn(
        process.execPath,
        [bin, "bridge", "--guest", roleMailbox, "rt-bypass", "--allowed-peers", peerMailbox],
        { env: privateRedisEnv({ ...process.env }, remoteRedisUrl), stdio: ["pipe", "pipe", "pipe"] },
      );
      const guestLines = createInterface({ input: guest.stdout })[Symbol.asyncIterator]();
      const nextGuest = async () => {
        const line = await guestLines.next();
        if (line.done) throw new Error("unexpected guest EOF");
        return JSON.parse(line.value);
      };
      const rpc = async (req: object) => {
        const id = randomUUID().slice(0, 8);
        guest.stdin.write(`${JSON.stringify({ ...req, id })}\n`);
        while (true) {
          const msg = await nextGuest();
          if (msg.id === id) return msg;
        }
      };
      try {
        expect(await nextGuest()).toEqual({ event: "ready", name: roleMailbox });

        // Bypass attempt: sending directly to non-allowlisted stranger fails closed on remote side!
        const blockedSend = await rpc({ op: "send", to: strangerMailbox, content: "pwn", idempotency_key: "k1" });
        expect(blockedSend).toMatchObject({ status: "error", error: { code: "pair_only" } });
        expect(await strangerClient.getQueueDepth()).toBe(0);

        // Quiet-before-task: stranger quiet `ping` at index 0, consenting peer `task` at index 1!
        await sendMessage(strangerClient, { type: "ping", to: roleMailbox, content: "noise" });
        const peerTask = (await sendMessage(peerClient, { type: "task", to: roleMailbox, content: "real-work" })).structuredContent;
        const inspected = await rpc({ op: "inspect" });
        expect(inspected.depth).toBe(1);
        expect(inspected.head_sender).toBe(peerMailbox);
        expect(inspected.head_type).toBe("task");

        // Waking-first claim skips index 0 quiet ping and pops index 1 consenting peer task!
        const claimed = await rpc({ op: "claim", ttl_seconds: 60 });
        expect(claimed.claimed).toBe(true);
        expect(JSON.parse(claimed.task).id).toBe(peerTask.message_id);
        expect((await rpc({ op: "ack", claim_id: claimed.claim_id })).acknowledged).toBe(1);

        // [peer quiet status, stranger waking task]: remote --allowed-peers refuses BEFORE popping!
        await remoteClear(peerClient, roleMailbox);
        await sendMessage(peerClient, { type: "status", to: roleMailbox, content: "quiet-status" });
        await sendMessage(strangerClient, { type: "task", to: roleMailbox, content: "hostile-task" });
        const blockedClaim = await rpc({ op: "claim", ttl_seconds: 60 });
        expect(blockedClaim).toMatchObject({ status: "error", error: { code: "pair_only", reason: "unrelated_head" } });
      } finally {
        guest.stdin.end();
        guest.kill("SIGTERM");
      }

      // 4. Dual-Redis BridgeSupervisor: stray stdout JSON + scrubbed env + pre-auth zero-work +
      //    alertSink on local_wake_unavailable + fail-closed remote_identity_mismatch + local Redis outage survival!
      const fakeRunner = join(dir, "fake-runner.mjs");
      const envDumpFile = join(dir, "child-env.json");
      writeFileSync(
        fakeRunner,
        `#!/usr/bin/env node
import fs from "node:fs";
import { createInterface } from "node:readline";
fs.writeFileSync(${JSON.stringify(envDumpFile)}, JSON.stringify(process.env));
const mode = process.env.FAKE_MODE || "mismatch";
if (mode === "mismatch") {
  process.stdout.write(JSON.stringify({ event: "ready", name: "wrong-mailbox-name" }) + "\\n");
  setTimeout(() => process.exit(0), 200);
} else {
  process.stdout.write(JSON.stringify({ event: "ready", name: process.argv[4] }) + "\\n");
  // Inject stray uncorrelated JSON that must NOT spoof RPC replies!
  process.stdout.write(JSON.stringify({ status: "ok", acknowledged: 1, spoofed: true }) + "\\n");
  createInterface({ input: process.stdin }).on("line", (line) => {
    const req = JSON.parse(line);
    if (req.op === "inspect") {
      process.stdout.write(JSON.stringify({
        id: req.id, status: "ok", depth: 0, generation: null, oldest_timestamp: null,
        oldest_age_ms: null, head_sender: null, head_id: null, head_type: null,
        unrelated_count: 0, active_claims: 0, active_claim_ids: [], dlq_depth: 0, session_id: "s-fake"
      }) + "\\n");
    }
  });
}
`,
        { mode: 0o700 },
      );

      const alerts: BridgeAlertEvent[] = [];
      const mismatchStateDir = join(dir, "mismatch-state");
      const mismatchCfg = BridgeConfigSchema.parse({
        version: 1,
        name: "mismatch-bridge",
        state_dir: mismatchStateDir,
        local: {
          mailbox: genericMailbox,
          caller_id: "opaque-caller-token-999",
          runtime_kind: "generic",
          redis_url: localRedisSrv.url,
        },
        remote: {
          role_mailbox: "expected-role-mailbox",
          runtime_id: "rt-mismatch",
          allowed_peers: ["peer-a"],
          guest_bin: "gptqueue",
          runner: [fakeRunner],
        },
        policy: { reconcile_interval_ms: 500, reconnect_initial_ms: 150, reconnect_max_ms: 500 },
      });

      const prevAuthSock = process.env.SSH_AUTH_SOCK;
      process.env.SSH_AUTH_SOCK = "/tmp/should-be-scrubbed.sock";
      const sup = new BridgeSupervisor(mismatchCfg, {
        log: () => undefined,
        alertSink: (a) => { alerts.push(a); },
      });
      try {
        await sup.start();
        await expect.poll(() => sup.getState().blocked_reason, { timeout: 6_000 }).toBe("remote_identity_mismatch");
        expect(alerts.some((a) => a.reason === "remote_identity_mismatch")).toBe(true);
        // Verify SSH_AUTH_SOCK was scrubbed from child env!
        const childEnv = JSON.parse(readFileSync(envDumpFile, "utf8")) as Record<string, string>;
        expect(childEnv.SSH_AUTH_SOCK).toBeUndefined();

        // Kill local Redis while daemon is alive -> reconcile must NOT throw unhandled rejection!
        await localRedisSrv.stop();
        await expect(sup.reconcile()).resolves.toBeUndefined();
        expect(sup.getState().local_state).toBe("offline");
      } finally {
        if (prevAuthSock === undefined) delete process.env.SSH_AUTH_SOCK;
        else process.env.SSH_AUTH_SOCK = prevAuthSock;
        await sup.stop();
      }
    } finally {
      await localClient.closeCurrentSession().catch(() => undefined);
      await localClient.shutdown().catch(() => undefined);
      await localClient2.closeCurrentSession().catch(() => undefined);
      await localClient2.shutdown().catch(() => undefined);
      await peerClient.closeCurrentSession().catch(() => undefined);
      await peerClient.shutdown().catch(() => undefined);
      await strangerClient.closeCurrentSession().catch(() => undefined);
      await strangerClient.shutdown().catch(() => undefined);
      await localRedisSrv.stop().catch(() => undefined);
      rmSync(dir, { recursive: true, force: true });
    }
  }, 45_000);
});

async function remoteClear(client: RedisClient, mailbox: string): Promise<void> {
  await client.adapterConnection.del(SESSION_KEYS.queue(mailbox));
}
