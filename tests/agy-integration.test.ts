import { spawn } from "node:child_process";
import { once } from "node:events";
import { createServer, type Server } from "node:http";
import { createServer as createTcpServer } from "node:net";
import { chmodSync, cpSync, existsSync, lstatSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { InMemoryTransport } from "@modelcontextprotocol/sdk/inMemory.js";
import { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import { Redis } from "ioredis";
import { afterEach, describe, expect, it } from "vitest";
import { AGY_MCP_INSTRUCTIONS } from "../src/agy/mcp.js";
import { GPTQUEUE_INSTRUCTIONS } from "../src/transports/setup-tools.js";
import { runAgyAttachCli } from "../src/agy/attach.js";
import { matchesCliPin, reserveCliReminder, upgradeLeaseClear } from "../src/agy/cli-upgrade.js";
import { runAgyHook } from "../src/agy/hook.js";
import { createAgyClientRouter, registerAgyMcpTools } from "../src/agy/mcp.js";
import { startAgySentinel, type SentinelHandle } from "../src/agy/sentinel.js";
import {
  acquireAttachLock,
  probeAgyInbox,
  attachLockPath,
  conversationRecordPath,
  ensureAgyRuntimeDir,
  readConversationRecord,
  noteIdentityDelivery,
  writeConversationRecord,
} from "../src/agy/state.js";
import { CLAIM_KEYS, SESSION_KEYS } from "../src/core/keys.js";
import { TurnStateStore } from "../src/core/turn-state.js";
import { RedisClient } from "../src/mcp-server/redis-client.js";
import { sendMessage } from "../src/mcp-server/tools/send-message.js";
// @ts-expect-error untyped .mjs module
import { computeManifest, stageRelease, verifyRelease } from "../scripts/lib/runtime-release.mjs";
import { testRedisUrl } from "./helpers/test-redis.js";

const REDIS_URL = testRedisUrl();
const REPO_ROOT = resolve(process.cwd());
const ATTACH_BIN = join(REPO_ROOT, "bin/gptqueue-agy-attach");

type MockLsState = {
  runState: string;
  projectId: string;
  statusOverride: number | null;
  expectedCsrf: string;
  requests: number;
};

const cleanupTasks: Array<() => Promise<void>> = [];

afterEach(async () => {
  while (cleanupTasks.length > 0) {
    const fn = cleanupTasks.pop();
    if (fn) await fn().catch(() => undefined);
  }
});

const startMockLs = async (initial: Partial<MockLsState> = {}) => {
  const state: MockLsState = {
    runState: "RUN_STATE_IDLE",
    projectId: "proj-test-001",
    statusOverride: null,
    expectedCsrf: "csrf-secret-test-token",
    requests: 0,
    ...initial,
  };

  const server: Server = createServer((req, res) => {
    state.requests += 1;
    let body = "";
    req.on("data", (c) => {
      body += String(c);
    });
    req.on("end", () => {
      if (req.headers["x-antigravity-csrf-token"] !== state.expectedCsrf) {
        res.writeHead(401, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ error: "unauthenticated" }));
        return;
      }
      if (state.statusOverride !== null) {
        res.writeHead(state.statusOverride, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ status: state.statusOverride }));
        return;
      }
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(
        JSON.stringify({
          state: { runState: state.runState },
          metadata: { projectId: state.projectId },
        }),
      );
    });
  });

  await new Promise<void>((resolveListen) => server.listen(0, "127.0.0.1", () => resolveListen()));
  const address = server.address();
  if (!address || typeof address === "string") throw new Error("Failed to bind mock LS");
  const lsAddress = `127.0.0.1:${address.port}`;

  cleanupTasks.push(
    () =>
      new Promise<void>((r) => {
        server.close(() => r());
      }),
  );

  return { lsAddress, state, server };
};

const makeFakeAgyBin = (dir: string, logPath: string): string => {
  const binPath = join(dir, "fake-agy");
  const script = `#!/usr/bin/env node
import { appendFileSync } from "node:fs";
appendFileSync(${JSON.stringify(logPath)}, JSON.stringify({
  argv: process.argv.slice(2),
  ls: process.env.ANTIGRAVITY_LS_ADDRESS,
  cid: process.env.ANTIGRAVITY_CONVERSATION_ID,
  pid: process.env.ANTIGRAVITY_PROJECT_ID,
  hasCsrf: Boolean(process.env.ANTIGRAVITY_CSRF_TOKEN),
}) + "\\n");
process.stdout.write(JSON.stringify({ response: { sendMessage: { ok: true } } }) + "\\n");
`;
  writeFileSync(binPath, script, { mode: 0o755 });
  chmodSync(binPath, 0o755);
  return binPath;
};

const waitUntil = async (pred: () => Promise<boolean> | boolean, timeoutMs = 4_000): Promise<void> => {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await pred()) return;
    await delay(40);
  }
  throw new Error(`Condition did not hold within ${timeoutMs}ms`);
};

describe("AGY end-to-end acceptance & integration suite", () => {
  it("T1.1 + T4.4: concurrent attaches in the same repo get distinct non-colliding mailboxes, omit CSRF on disk, and reuse idempotently", async () => {
    const scratch = mkdtempSync(join(tmpdir(), "gptq-agy-int-"));
    chmodSync(scratch, 0o700);
    cleanupTasks.push(async () => rmSync(scratch, { recursive: true, force: true }));

    const repoDir = join(scratch, "demo-workspace");
    mkdtempSync(join(scratch, "unused-"));
    writeFileSync(join(scratch, "placeholder"), "");
    const rtDir = join(scratch, "rt");
    const wakeLog = join(scratch, "wakes.jsonl");
    const fakeAgy = makeFakeAgyBin(scratch, wakeLog);
    const { lsAddress } = await startMockLs();

    // Create sample directory
    const { mkdirSync } = await import("node:fs");
    mkdirSync(repoDir, { recursive: true });

    const baseEnv: NodeJS.ProcessEnv = {
      ...process.env,
      REDIS_URL,
      GPTQ_AGY_RUNTIME_DIR: rtDir,
      GPTQ_AGY_BIN: fakeAgy,
      GPTQ_AGY_POLL_MS: "250",
      GPTQ_AGY_SETTLE_MS: "50",
      ANTIGRAVITY_LS_ADDRESS: lsAddress,
      ANTIGRAVITY_CSRF_TOKEN: "csrf-secret-test-token",
      ANTIGRAVITY_PROJECT_ID: "proj-test-001",
    };

    const cidA = "11111111-1111-4111-8111-111111111111";
    const cidB = "22222222-2222-4222-8222-222222222222";

    const [resA, resB] = await Promise.all([
      runAgyAttachCli([], ATTACH_BIN, { ...baseEnv, ANTIGRAVITY_CONVERSATION_ID: cidA }, repoDir),
      runAgyAttachCli([], ATTACH_BIN, { ...baseEnv, ANTIGRAVITY_CONVERSATION_ID: cidB }, repoDir),
    ]);

    expect(resA.exitCode, resA.stderr).toBe(0);
    expect(resB.exitCode, resB.stderr).toBe(0);
    const bodyA = JSON.parse(resA.stdout);
    const bodyB = JSON.parse(resB.stdout);

    cleanupTasks.push(async () => {
      try { process.kill(bodyA.sentinel_pid, "SIGTERM"); } catch { /* gone */ }
      try { process.kill(bodyB.sentinel_pid, "SIGTERM"); } catch { /* gone */ }
      await delay(150);
    });

    expect(bodyA.status).toBe("connected");
    expect(bodyB.status).toBe("connected");
    expect(bodyA.mailbox).not.toBe(bodyB.mailbox);
    expect(bodyA.mailbox).toBe(`gptqueue-shell-agy-demo-workspace-${cidA}`);
    expect(bodyB.mailbox).toBe(`gptqueue-shell-agy-demo-workspace-${cidB}`);
    expect(bodyA.session_id).not.toBe(bodyB.session_id);

    // Record permissions 0600 and ZERO CSRF token persisted anywhere on disk
    const recPathA = conversationRecordPath(rtDir, cidA);
    expect(lstatSync(recPathA).mode & 0o777).toBe(0o600);
    expect(readFileSync(recPathA, "utf8")).not.toContain("csrf-secret-test-token");

    // Idempotent second attach for cidA returns already_connected with exact same session_id & sentinel_pid
    const againA = await runAgyAttachCli([], ATTACH_BIN, { ...baseEnv, ANTIGRAVITY_CONVERSATION_ID: cidA }, repoDir);
    expect(againA.exitCode).toBe(0);
    const againBody = JSON.parse(againA.stdout);
    expect(againBody.status).toBe("already_connected");
    expect(againBody.mailbox).toBe(bodyA.mailbox);
    expect(againBody.session_id).toBe(bodyA.session_id);
    expect(againBody.sentinel_pid).toBe(bodyA.sentinel_pid);
    const detach = () => runAgyAttachCli(["--detach", "--conversation", cidA], ATTACH_BIN, baseEnv, repoDir);
    expect((await detach()).exitCode).toBe(0);
    expect(readConversationRecord(rtDir, cidA)).toBeNull();
    const replacement = await runAgyAttachCli([], ATTACH_BIN, { ...baseEnv, ANTIGRAVITY_CONVERSATION_ID: cidA }, repoDir);
    expect(replacement.exitCode).toBe(0);
    expect(JSON.parse(replacement.stdout).sentinel_pid).not.toBe(bodyA.sentinel_pid);
    const live = readConversationRecord(rtDir, cidA)!;
    writeConversationRecord(rtDir, { ...live, ls_pid: process.pid, ls_start: "0" });
    const detached = await detach();
    expect(JSON.parse(detached.stdout).status).toBe("detached");
    expect(readConversationRecord(rtDir, cidA)).toBeNull();
  });

  it("T1.2 + T1.3 + T1.4 + T1.5: multiplexed AGY MCP isolates session_ids, rejects missing session_id without bleed, hides session_id on read tools, and restricts close_session/unregister_agent", async () => {
    const router = createAgyClientRouter(REDIS_URL);
    const mcpServer = new McpServer({ name: "gptqueue-agy-test", version: "1.0.0" });
    registerAgyMcpTools(mcpServer, router);

    const [serverTransport, clientTransport] = InMemoryTransport.createLinkedPair();
    await mcpServer.connect(serverTransport);
    const mcpClient = new Client({ name: "agy-test-client", version: "1.0.0" });
    await mcpClient.connect(clientTransport);

    const holderA = new RedisClient(null, REDIS_URL);
    const holderB = new RedisClient(null, REDIS_URL);
    const sender = new RedisClient(null, REDIS_URL);
    cleanupTasks.push(async () => {
      await mcpClient.close().catch(() => undefined);
      await mcpServer.close().catch(() => undefined);
      await router.shutdownAll();
      await holderA.closeCurrentSession().catch(() => undefined);
      await holderB.closeCurrentSession().catch(() => undefined);
      await sender.closeCurrentSession().catch(() => undefined);
      await Promise.all([holderA.shutdown(), holderB.shutdown(), sender.shutdown()]);
    });

    const regA = await holderA.register("both", "agy-conv-alpha");
    const regB = await holderB.register("both", "agy-conv-beta");
    const regSender = await sender.register("both", "agy-peer-sender");

    // T1.5: close_session and unregister_agent excluded from AGY MCP tool catalog by default
    const toolsList = await mcpClient.listTools();
    const toolNames = toolsList.tools.map((t) => t.name);
    expect(toolNames).not.toContain("close_session");
    expect(toolNames).not.toContain("unregister_agent");
    expect(toolNames).toEqual(
      expect.arrayContaining([
        "claim_tasks",
        "acknowledge_tasks",
        "acknowledge_messages",
        "renew_claim",
        "send_message",
        "list_agents",
        "get_queue_status",
        "get_delivery_status",
        "list_my_claims",
      ]),
    );

    // T1.3: claim_tasks without session_id fails with AGENT_NOT_REGISTERED
    const unauthBefore = await mcpClient.callTool({ name: "claim_tasks", arguments: {} });
    expect(unauthBefore.isError).toBe(true);
    expect(JSON.stringify(unauthBefore.content)).toContain("AGENT_NOT_REGISTERED");

    // Enqueue distinct messages to alpha and beta via MCP send_message(session_id: regSender.session_id)
    const sentAlpha = await mcpClient.callTool({
      name: "send_message",
      arguments: {
        session_id: regSender.session_id,
        expected_sender: "agy-peer-sender",
        to: "agy-conv-alpha",
        content: "alpha-only-payload",
        type: "task",
        idempotency_key: "idem-alpha-1",
      },
    });
    expect(sentAlpha.isError).toBeFalsy();

    const sentBeta = await mcpClient.callTool({
      name: "send_message",
      arguments: {
        session_id: regSender.session_id,
        expected_sender: "agy-peer-sender",
        to: "agy-conv-beta",
        content: "beta-only-payload",
        type: "task",
        idempotency_key: "idem-beta-1",
      },
    });
    expect(sentBeta.isError).toBeFalsy();

    // T1.2: Concurrent claim_tasks for alpha and beta claim strictly from their own mailboxes
    const [claimAlphaRes, claimBetaRes] = await Promise.all([
      mcpClient.callTool({ name: "claim_tasks", arguments: { session_id: regA.session_id, max_batch: 4 } }),
      mcpClient.callTool({ name: "claim_tasks", arguments: { session_id: regB.session_id, max_batch: 4 } }),
    ]);
    const alphaPayload = JSON.parse((claimAlphaRes.content as Array<{ text: string }>)[0]!.text);
    const betaPayload = JSON.parse((claimBetaRes.content as Array<{ text: string }>)[0]!.text);
    expect(alphaPayload.claim.actor_id).toBe("agy-conv-alpha");
    expect(JSON.parse(alphaPayload.claim.tasks[0]).payload.content).toBe("alpha-only-payload");
    expect(betaPayload.claim.actor_id).toBe("agy-conv-beta");
    expect(JSON.parse(betaPayload.claim.tasks[0]).payload.content).toBe("beta-only-payload");

    // T1.3 after active session calls: omitting session_id STILL fails instead of bleeding alpha/beta!
    const unauthAfter = await mcpClient.callTool({ name: "claim_tasks", arguments: {} });
    expect(unauthAfter.isError).toBe(true);
    expect(JSON.stringify(unauthAfter.content)).toContain("AGENT_NOT_REGISTERED");

    // renew_claim + list_my_claims + acknowledge_tasks honor per-call session_id
    const renewed = await mcpClient.callTool({
      name: "renew_claim",
      arguments: { session_id: regA.session_id, claim_id: alphaPayload.claim.claim_id, ttl_seconds: 600 },
    });
    expect(renewed.isError).toBeFalsy();

    const myClaims = await mcpClient.callTool({
      name: "list_my_claims",
      arguments: { session_id: regA.session_id },
    });
    expect(JSON.stringify(myClaims.content)).toContain(alphaPayload.claim.claim_id);

    const ackA = await mcpClient.callTool({
      name: "acknowledge_tasks",
      arguments: { session_id: regA.session_id, claim_id: alphaPayload.claim.claim_id },
    });
    expect(ackA.isError).toBeFalsy();

    const ackB = await mcpClient.callTool({
      name: "acknowledge_tasks",
      arguments: { session_id: regB.session_id, claim_id: betaPayload.claim.claim_id },
    });
    expect(ackB.isError).toBeFalsy();

    // get_agent_details works both pre-registration and with session_id (Finding 2 / REQ-04)
    const detailsWithSession = await mcpClient.callTool({
      name: "get_agent_details",
      arguments: { agent: "agy-conv-alpha", session_id: regA.session_id },
    });
    expect(detailsWithSession.isError).toBeFalsy();
    expect(JSON.parse((detailsWithSession.content as Array<{ text: string }>)[0]!.text)).toMatchObject({
      name: "agy-conv-alpha",
      online: true,
    });

    const detailsWithoutSession = await mcpClient.callTool({
      name: "get_agent_details",
      arguments: { agent: "agy-conv-alpha" },
    });
    expect(detailsWithoutSession.isError).toBeFalsy();

    const detailsBadSession = await mcpClient.callTool({
      name: "get_agent_details",
      arguments: { agent: "agy-conv-alpha", session_id: "nonexistent-session-id" },
    });
    expect(detailsBadSession.isError).toBe(true);
    expect(JSON.stringify(detailsBadSession.content)).toContain("SESSION_UNAVAILABLE");
    expect(JSON.stringify(detailsBadSession.content)).toContain("Discard inherited IDs");
    expect(AGY_MCP_INSTRUCTIONS).toContain("MUST connect to GPTQueue at startup");

    // register_agent honors injected router redisUrl (Finding 4)
    const registeredManual = await mcpClient.callTool({
      name: "register_agent",
      arguments: { name: "agy-manual-role", role: "both", description: "manual test role" },
    });
    expect(registeredManual.isError).toBeFalsy();
    const register = (name?: string, shared?: boolean) => mcpClient.callTool({ name: "register_agent",
      arguments: { name, shared, working_directory: "/example/demo", role: "both", description: "test" } });
    const generated = await Promise.all([register(), register()]);
    const names = generated.map(r => (r.structuredContent as { name: string }).name);
    expect(new Set(names).size).toBe(2);
    for (const name of names) expect(name).toMatch(/^gptqueue-shell-agy-demo-[a-f0-9-]{36}$/);
    expect((await register(String(names[0]))).isError).toBe(true);
    expect((await register("agy-manual-role", true)).isError).toBe(true);
    const race = await Promise.all([register("agy-test-exclusive"), register("agy-test-exclusive")]);
    expect(race.filter(r => !r.isError)).toHaveLength(1);
    expect(race.find(r => r.isError)?.structuredContent).toMatchObject({ error: { code: "AGENT_NAME_HELD" } });

    // T1.4: list_agents and get_queue_status never leak session_id
    const agentsRes = await mcpClient.callTool({ name: "list_agents", arguments: { name_prefix: "agy-conv-" } });
    const statusRes = await mcpClient.callTool({ name: "get_queue_status", arguments: { agent: "agy-conv-alpha" } });
    expect(JSON.stringify(agentsRes.content)).not.toContain(regA.session_id);
    expect(JSON.stringify(statusRes.content)).not.toContain(regA.session_id);

    // Finding 1 regression: while router stays alive, closing sentinel holderA must NOT leave any leaked heartbeatTimer recreating gptq:heartbeat:agy-conv-alpha!
    const probeRedis = new Redis(REDIS_URL);
    cleanupTasks.push(async () => { probeRedis.disconnect(); });
    await holderA.closeCurrentSession();
    expect(await probeRedis.exists(SESSION_KEYS.heartbeat("agy-conv-alpha"))).toBe(0);
    expect(await probeRedis.exists(SESSION_KEYS.lease(regA.session_id))).toBe(0);

    const detailsClosed = await mcpClient.callTool({
      name: "get_agent_details",
      arguments: { agent: "agy-conv-alpha" },
    });
    expect(JSON.parse((detailsClosed.content as Array<{ text: string }>)[0]!.text).online).toBe(false);

    // Shutting down MCP router must NOT close still-live sentinel-owned session regB
    await router.shutdownAll();
    expect(await probeRedis.exists(SESSION_KEYS.lease(regB.session_id))).toBe(1);
  });

  it("T2.1 + T2.2 + T2.3 + T2.4 + T2.5 + T3.1 + T4.5: sentinel wakes on IDLE, defers while RUNNING/CANCELLING, survives restart without duplicate wake, and coordinates journal + TurnState with Stop hook", async () => {
    const scratch = mkdtempSync(join(tmpdir(), "gptq-agy-wake-"));
    chmodSync(scratch, 0o700);
    cleanupTasks.push(async () => rmSync(scratch, { recursive: true, force: true }));

    const rtDir = ensureAgyRuntimeDir({ GPTQ_AGY_RUNTIME_DIR: join(scratch, "rt") });
    const wakeLog = join(scratch, "wakes.jsonl");
    writeFileSync(wakeLog, "");
    const fakeAgy = makeFakeAgyBin(scratch, wakeLog);
    const { lsAddress, state: lsState } = await startMockLs({ runState: "RUN_STATE_IDLE" });
    const cid = "33333333-3333-4333-8333-333333333333";

    let sentinel: SentinelHandle | null = await startAgySentinel({
      config: {
        runtimeDir: rtDir,
        conversationId: cid,
        lsAddress,
        lsPid: process.pid,
        lsStart: null,
        projectId: "",
        cwd: scratch,
        requestedMailbox: "agy-wake-target",
        requestedOrigin: "explicit",
        forceFallback: false,
        shared: false,
        redisUrl: REDIS_URL,
        livenessIntervalMs: 120,
        initialSettleMs: 20,
        agyBin: fakeAgy,
      },
      csrfToken: "csrf-secret-test-token",
    });
    cleanupTasks.push(async () => {
      if (sentinel) await sentinel.stop();
    });

    writeConversationRecord(rtDir, {
      version: 1,
      conversation_id: cid,
      mailbox: sentinel.mailbox,
      session_id: sentinel.sessionId,
      name_origin: sentinel.nameOrigin,
      sentinel_pid: process.pid,
      sentinel_start: "1",
      ls_pid: null,
      ls_start: null,
      ls_address: lsAddress,
      cwd: scratch,
      started_at: new Date().toISOString(),
    });

    const sender = new RedisClient(null, REDIS_URL);
    const redis = new Redis(REDIS_URL);
    cleanupTasks.push(async () => {
      await sender.closeCurrentSession().catch(() => undefined);
      await sender.shutdown();
      redis.disconnect();
    });
    const senderReg = await sender.register("both", "agy-wake-sender");

    // T2.1: Mail arrives while RUN_STATE_IDLE -> wakes within <1s with projectId & CSRF
    await sendMessage(sender, {
      session_id: senderReg.session_id,
      to: "agy-wake-target",
      content: "first idle wake task",
      type: "task",
      idempotency_key: "wake-1",
    });

    const readWakes = () =>
      readFileSync(wakeLog, "utf8")
        .split("\n")
        .filter(Boolean)
        .map((line) => JSON.parse(line) as { argv: string[]; pid: string; cid: string; hasCsrf: boolean });

    await waitUntil(() => readWakes().length === 1, 2_500);
    expect(readWakes()[0]).toMatchObject({
      cid,
      pid: "proj-test-001",
      hasCsrf: true,
    });
    expect(readWakes()[0]!.argv[0]).toBe("agentapi");
    expect(readWakes()[0]!.argv[1]).toBe("send-message");

    // T2.4: Simulate sentinel restart while task 1 is still unclaimed -> journal suppresses duplicate wake
    await sentinel.stop();
    sentinel = await startAgySentinel({
      config: {
        runtimeDir: rtDir,
        conversationId: cid,
        lsAddress,
        lsPid: process.pid,
        lsStart: null,
        projectId: "proj-test-001",
        cwd: scratch,
        requestedMailbox: "agy-wake-target",
        requestedOrigin: "explicit",
        forceFallback: false,
        shared: false,
        redisUrl: REDIS_URL,
        livenessIntervalMs: 120,
        initialSettleMs: 20,
        agyBin: fakeAgy,
      },
      csrfToken: "csrf-secret-test-token",
    });
    await delay(320);
    expect(readWakes().length).toBe(1);

    // T2.2 + T2.3: Switch LS to RUN_STATE_RUNNING, send task 2 -> sentinel defers; switch to CANCELLING -> still defers; switch to IDLE -> delivers!
    lsState.runState = "RUN_STATE_RUNNING";
    await sendMessage(sender, {
      session_id: senderReg.session_id,
      to: "agy-wake-target",
      content: "second deferred task",
      type: "task",
      idempotency_key: "wake-2",
    });
    await delay(300);
    expect(readWakes().length).toBe(1);

    lsState.runState = "RUN_STATE_CANCELLING";
    await delay(250);
    expect(readWakes().length).toBe(1);

    lsState.runState = "RUN_STATE_IDLE";
    await waitUntil(() => readWakes().length === 2, 2_500);

    // T2.5 + T3.1 + T4.5: Switch LS to RUN_STATE_RUNNING, send task 3, deliver via Stop hook -> Stop returns continue once, then allow + records TurnState(cid), and sentinel skips duplicate wake when IDLE!
    lsState.runState = "RUN_STATE_RUNNING";
    writeConversationRecord(rtDir, {
      version: 1,
      conversation_id: cid,
      mailbox: sentinel.mailbox,
      session_id: sentinel.sessionId,
      name_origin: sentinel.nameOrigin,
      sentinel_pid: process.pid,
      sentinel_start: "1",
      ls_pid: null,
      ls_start: null,
      ls_address: lsAddress,
      cwd: scratch,
      started_at: new Date().toISOString(),
    });

    await sendMessage(sender, {
      session_id: senderReg.session_id,
      to: "agy-wake-target",
      content: "third mid-turn task",
      type: "task",
      idempotency_key: "wake-3",
    });

    const hookEnv: NodeJS.ProcessEnv = {
      ...process.env,
      REDIS_URL,
      GPTQ_AGY_RUNTIME_DIR: rtDir,
    };
    const stopStdin = JSON.stringify({
      hookEventName: "Stop",
      conversationId: cid,
      cwd: scratch,
      fullyIdle: true,
      continuationActive: false,
      terminationReason: "NO_TOOL_CALL",
    });

    const stop1 = await runAgyHook(["stop"], stopStdin, join(REPO_ROOT, "bin"), hookEnv, {
      alive: () => true,
    });
    expect(stop1.exitCode).toBe(0);
    expect(JSON.parse(stop1.stdout)).toMatchObject({ decision: "continue" });

    const stop2 = await runAgyHook(["stop"], stopStdin, join(REPO_ROOT, "bin"), hookEnv, {
      alive: () => true,
    });
    expect(stop2.exitCode).toBe(0);
    expect(JSON.parse(stop2.stdout)).toEqual({ decision: "allow" });

    // T4.5: TurnStateStore recorded native conversationId under runtime "agy"
    const turnState = await new TurnStateStore(redis).read("agy-wake-target");
    expect(turnState).toMatchObject({
      agent: "agy-wake-target",
      phase: "idle",
      runtime: "agy",
      session_id: cid,
    });

    // Sentinel observes RUN_STATE_IDLE next, sees journal already holds task 3's event, and emits NO 3rd wake
    lsState.runState = "RUN_STATE_IDLE";
    await delay(350);
    expect(readWakes().length).toBe(2);
  });

  it("T3.2 + T4.2 + AC-5: Stop hook fails open within deadline on hung Redis, and sentinel closes session cleanly on 404 or LS pid exit", async () => {
    const scratch = mkdtempSync(join(tmpdir(), "gptq-agy-failopen-"));
    chmodSync(scratch, 0o700);
    cleanupTasks.push(async () => rmSync(scratch, { recursive: true, force: true }));

    // Blackhole TCP server that accepts connections and never replies (simulating hung Redis)
    const hungServer = createTcpServer((socket) => {
      cleanupTasks.push(async () => { socket.destroy(); });
    });
    await new Promise<void>((r) => hungServer.listen(0, "127.0.0.1", () => r()));
    cleanupTasks.push(() => new Promise<void>((r) => hungServer.close(() => r())));
    const hungPort = (hungServer.address() as { port: number }).port;

    const rtDir = ensureAgyRuntimeDir({ GPTQ_AGY_RUNTIME_DIR: join(scratch, "rt") });
    const cid = "44444444-4444-4444-8444-444444444444";
    writeConversationRecord(rtDir, {
      version: 1,
      conversation_id: cid,
      mailbox: "agy-hung-check",
      session_id: "sid-hung",
      name_origin: "default",
      sentinel_pid: process.pid,
      sentinel_start: "1",
      ls_pid: null,
      ls_start: null,
      ls_address: "127.0.0.1:41111",
      cwd: scratch,
      started_at: new Date().toISOString(),
    });

    const t0 = Date.now();
    const res = await runAgyHook(
      ["stop"],
      JSON.stringify({ hookEventName: "Stop", conversationId: cid, cwd: scratch }),
      join(REPO_ROOT, "bin"),
      { ...process.env, REDIS_URL: `redis://127.0.0.1:${hungPort}/0`, GPTQ_AGY_RUNTIME_DIR: rtDir },
      { alive: () => true, deadlineMs: 250 },
    );
    const elapsed = Date.now() - t0;
    expect(elapsed).toBeLessThan(1_200);
    expect(res.exitCode).toBe(0);
    expect(JSON.parse(res.stdout)).toEqual({ decision: "allow" });

    // AC-5 + T4.2: Sentinel exits cleanly and releases Redis session lease when LS pid terminates
    const { lsAddress } = await startMockLs();
    let lsAlive = true;
    const cidExit = "55555555-5555-4555-8555-555555555555";
    const sentinel = await startAgySentinel(
      {
        config: {
          runtimeDir: rtDir,
          conversationId: cidExit,
          lsAddress,
          lsPid: 424242,
          lsStart: "ticks-42",
          projectId: "p1",
          cwd: scratch,
          requestedMailbox: "agy-ls-exit-test",
          requestedOrigin: "explicit",
          forceFallback: false,
          shared: false,
          redisUrl: REDIS_URL,
          livenessIntervalMs: 100,
          initialSettleMs: 10,
        },
        csrfToken: "csrf-secret-test-token",
      },
      { alive: (pid, start) => (pid === 424242 && start === "ticks-42" ? lsAlive : true) },
    );

    const redis = new Redis(REDIS_URL);
    cleanupTasks.push(async () => { redis.disconnect(); });
    expect(await redis.exists(SESSION_KEYS.lease(sentinel.sessionId))).toBe(1);

    lsAlive = false;
    await sentinel.closed;
    expect(await redis.exists(SESSION_KEYS.lease(sentinel.sessionId))).toBe(0);
    expect(readConversationRecord(rtDir, cidExit)).toBeNull();
  });

  it("T5.2: release verifier smoke-checks gptqueue-agy-hook with synthetic camelCase JSON and empty PATH", async () => {
    const scratch = mkdtempSync(join(tmpdir(), "gptq-agy-rel-"));
    cleanupTasks.push(async () => rmSync(scratch, { recursive: true, force: true }));

    const staged = stageRelease({
      source: REPO_ROOT,
      prefix: scratch,
      shortSha: "0123456789",
      installDependencies: (dir: string) => {
        cpSync(join(REPO_ROOT, "node_modules"), join(dir, "node_modules"), {
          recursive: true,
          dereference: true,
        });
      },
    });
    void existsSync;
    void computeManifest;

    const verify = await verifyRelease(staged.tmp, { redisUrl: REDIS_URL });
    expect(verify.agyHook).toMatchObject({ ok: true, escapes: [] });
    expect(verify.imports.ok, JSON.stringify(verify.imports.problems)).toBe(true);
    expect(verify.ok).toBe(true);
  }, 60_000);
});

it("automatically attaches once across concurrent starts and retries without a model turn", async () => {
  const dir = mkdtempSync(join(tmpdir(), "gptq-hook-"));
  const cid = "90000000-1111-4111-8111-111111111111";
  cleanupTasks.push(async () => {
    const record = readConversationRecord(dir, cid);
    if (record) {
      try { process.kill(record.sentinel_pid, "SIGTERM"); } catch { /* exited */ }
      await delay(200);
    }
    rmSync(dir, { recursive: true, force: true });
  });
  const { lsAddress } = await startMockLs();
  const env = { ...process.env, GPTQUEUE_WORKER: "0", REDIS_URL, GPTQ_AGY_RUNTIME_DIR: dir,
    GPTQ_AGY_BIN: makeFakeAgyBin(dir, join(dir, "wakes")), ANTIGRAVITY_LS_ADDRESS: lsAddress,
    ANTIGRAVITY_CSRF_TOKEN: "fake-hook-token" };
  for (const cwd of [undefined, "relative", "/invalid\0path"]) {
    await runAgyHook(["session-start"], JSON.stringify({ conversationId: cid, cwd }), join(REPO_ROOT, "bin"), env);
    expect(readConversationRecord(dir, cid)).toBeNull();
  }
  const start = (overrides: NodeJS.ProcessEnv = {}) => runAgyHook(["session-start"],
    JSON.stringify({ conversationId: cid, cwd: dir }), join(REPO_ROOT, "bin"), { ...env, ...overrides });
  for (const overrides of [{ GPTQUEUE_WORKER: "1" }, { GPTQ_AGY_WATCH: "off" },
    { ANTIGRAVITY_CONVERSATION_ID: "different" }, { ANTIGRAVITY_CSRF_TOKEN: "" }]) {
    expect((await start(overrides)).stdout).not.toMatch(/run_command|fake-hook-token/);
    expect(readConversationRecord(dir, cid)).toBeNull();
  }
  const lock = await acquireAttachLock(dir, cid);
  try {
    const blocked = await runAgyAttachCli(["--detach", "--conversation", cid], ATTACH_BIN, env, dir);
    expect(blocked.exitCode).toBe(1);
    expect(JSON.parse(blocked.stderr).code).toBe("ATTACH_LOCK_UNAVAILABLE");
    const deadline = Date.now() + 150;
    await expect(runAgyAttachCli([], ATTACH_BIN, { ...env, ANTIGRAVITY_CONVERSATION_ID: cid }, dir, deadline))
      .rejects.toThrow(/Timed out acquiring attach lock/);
    expect(Date.now()).toBeLessThan(deadline + 500);
  } finally { lock.release(); }
  const results = await Promise.all([start(), start()]);
  const record = readConversationRecord(dir, cid);
  expect(record).toBeTruthy();
  for (const result of results) {
    expect(result.stdout).toContain(record!.session_id);
    expect(result.stdout).not.toMatch(/run_command|fake-hook-token/);
  }
  const replacement = await startMockLs();
  const invalid = await start({ ANTIGRAVITY_LS_ADDRESS: "invalid" });
  expect(invalid.stdout).not.toContain(record!.session_id);
  const partial = await start({ ANTIGRAVITY_LS_ADDRESS: replacement.lsAddress, ANTIGRAVITY_CSRF_TOKEN: "" });
  expect(partial.stdout).not.toContain(record!.session_id);
  const rename = await runAgyAttachCli(["--name", "agy-renamed"], ATTACH_BIN,
    { ...env, ANTIGRAVITY_CONVERSATION_ID: cid }, dir, Date.now() + 300);
  expect(rename.exitCode).toBe(1);
  const late = await runAgyAttachCli([], ATTACH_BIN, { ...env, ANTIGRAVITY_CONVERSATION_ID: cid,
    ANTIGRAVITY_LS_ADDRESS: replacement.lsAddress }, dir, Date.now() + 300);
  expect(late.exitCode).toBe(1);
  expect(readConversationRecord(dir, cid)?.sentinel_pid).toBe(record!.sentinel_pid);
  await start({ ANTIGRAVITY_LS_ADDRESS: replacement.lsAddress });
  const current = readConversationRecord(dir, cid);
  expect(current?.ls_address).toBe(replacement.lsAddress);
  expect(current?.sentinel_pid).not.toBe(record!.sentinel_pid);
});

it("recovers in the same hook when owner shutdown removes the record during renewal", async () => {
  const dir = mkdtempSync(join(tmpdir(), "gptq-renew-"));
  const cid = "shutdown-during-renewal";
  const env = { GPTQUEUE_WORKER: "0", REDIS_URL, GPTQ_AGY_RUNTIME_DIR: dir, GPTQ_AGY_LS_PID: String(process.pid) };
  const stale = { version: 1 as const, conversation_id: cid, mailbox: "agy-old", session_id: "retired-session",
    name_origin: "default" as const, sentinel_pid: 999999, sentinel_start: "1", ls_pid: null, ls_start: null,
    ls_address: "", cwd: dir, started_at: new Date().toISOString() };
  try {
    expect(writeConversationRecord(dir, stale)).toBe(true);
    let removed = false;
    const result = await runAgyHook(["pre-invocation"], JSON.stringify({ conversationId: cid, cwd: dir }),
      join(REPO_ROOT, "bin"), env, { alive: (pid) => {
        if (pid === stale.sentinel_pid && existsSync(attachLockPath(dir, cid))) {
          rmSync(conversationRecordPath(dir, cid));
          removed = true;
        }
        return true;
      } });
    expect(removed).toBe(true);
    const current = readConversationRecord(dir, cid);
    expect(current).toBeTruthy();
    expect(current!.session_id).not.toBe(stale.session_id);
    expect(result.stdout).toContain(current!.session_id);
  } finally {
    const current = readConversationRecord(dir, cid);
    if (current && current.session_id !== stale.session_id) {
      await runAgyAttachCli(["--detach", "--conversation", cid], ATTACH_BIN, env, dir);
    }
    rmSync(dir, { recursive: true, force: true });
  }
});

it("holds a registration without idle wake credentials only for a pinned owner", async () => {
  const dir = mkdtempSync(join(tmpdir(), "gptq-pin-"));
  const cid = "90000000-1111-4111-8111-222222222222";
  const env = { GPTQUEUE_WORKER: "0", REDIS_URL, GPTQ_AGY_RUNTIME_DIR: dir,
    GPTQ_AGY_LS_PID: String(process.pid), GPTQ_AGY_BIN: makeFakeAgyBin(dir, join(dir, "wakes")) };
  const start = () => runAgyHook(["session-start"], JSON.stringify({ conversationId: cid, cwd: dir }), join(REPO_ROOT, "bin"), env);
  try {
    const input = JSON.stringify({ conversationId: cid, cwd: dir });
    await runAgyHook(["stop"], input, join(REPO_ROOT, "bin"), env);
    const recovered = readConversationRecord(dir, cid);
    expect(recovered).toBeTruthy();
    const pre = await runAgyHook(["pre-invocation"], input, join(REPO_ROOT, "bin"), env);
    expect(pre.stdout).toContain(recovered!.session_id);
    expect((await runAgyHook(["pre-invocation"], input, join(REPO_ROOT, "bin"), env)).stdout).toBe("{}");
    const result = await start();
    expect(result.stdout).toContain("Idle wakes unavailable");
    const record = readConversationRecord(dir, cid);
    expect(record?.cwd).toBe(dir);
    expect(record?.ls_pid).toBe(process.pid);
    expect(record?.ls_address).toBe("");
    expect((await start()).stdout).toContain(record!.session_id);
    const redis = new Redis(REDIS_URL);
    const pinFile = join(dir, "pins.json");
    try {
      const owner = record!;
      expect(await upgradeLeaseClear(redis, owner)).toBe(true);
      expect(await upgradeLeaseClear(redis, { ...owner, sentinel_pid: -1 })).toBe(false);
      await redis.zadd(CLAIM_KEYS.index(owner.mailbox), Date.now(), "held");
      expect(await upgradeLeaseClear(redis, owner)).toBe(false);
      await redis.zrem(CLAIM_KEYS.index(owner.mailbox), "held");
      writeFileSync(pinFile, JSON.stringify({ [cid]: { pane: "%1", tty: "/dev/pts/1",
        pid: process.pid, start: owner.ls_start, mailbox: "wrong" } }), { mode: 0o600 });
      expect(matchesCliPin(owner, pinFile)).toBe(false);
      const attempt = await runAgyAttachCli([], ATTACH_BIN, { ...env, GPTQ_AGY_UPGRADE_PINS: pinFile,
        ANTIGRAVITY_CONVERSATION_ID: cid, ANTIGRAVITY_LS_ADDRESS: "127.0.0.1:1",
        ANTIGRAVITY_CSRF_TOKEN: "fixture" }, dir);
      expect(attempt.stderr).toContain("UPGRADE_REFUSED");
      expect(readConversationRecord(dir, cid)?.session_id).toBe(owner.session_id);
      expect(reserveCliReminder(dir, owner, "unsafe;file", dir)).toBeNull();
      const reminder = reserveCliReminder(dir, owner, pinFile, dir);
      expect(reminder).toContain("GPTQ_AGY_UPGRADE_PINS=" + pinFile);
      expect(reminder).not.toContain(owner.session_id);
      expect(reserveCliReminder(dir, owner, pinFile, dir)).toBeNull();
      const { lsAddress } = await startMockLs();
      const payload = { config: {
        runtimeDir: dir, conversationId: cid, lsAddress, lsPid: owner.ls_pid, lsStart: owner.ls_start,
        projectId: "", cwd: dir, requestedMailbox: owner.mailbox, requestedOrigin: "explicit" as const,
        forceFallback: false, shared: false, redisUrl: REDIS_URL, watchOwner: owner,
      }, csrfToken: "fixture" };
      await expect(startAgySentinel({ ...payload, config: { ...payload.config,
        watchOwner: { ...owner, mailbox: "wrong" } } })).rejects.toThrow("Registration changed");
      const helper = await startAgySentinel(payload);
      try { expect(helper.sessionId).toBe(owner.session_id); } finally { await helper.stop(); }
      expect(readConversationRecord(dir, cid)?.sentinel_pid).toBe(owner.sentinel_pid);
      expect(await upgradeLeaseClear(redis, owner)).toBe(true);
    } finally { redis.disconnect(); }
  } finally {
    const record = readConversationRecord(dir, cid);
    if (record) {
      try { process.kill(record.sentinel_pid, "SIGTERM"); } catch { /* exited */ }
      await delay(200);
    }
    rmSync(dir, { recursive: true, force: true });
  }
});

it("requires a confirmed idle conversation before retiring a sentinel with an incomplete process pin", async () => {
  const dir = mkdtempSync(join(tmpdir(), "gptq-idle-"));
  cleanupTasks.push(async () => rmSync(dir, { recursive: true, force: true }));
  const { lsAddress, state } = await startMockLs({ runState: "RUN_STATE_RUNNING" });
  const handle = await startAgySentinel({
    config: {
      runtimeDir: dir, conversationId: "90000000-1111-4111-8111-333333333333",
      lsAddress, lsPid: process.pid, lsStart: null, projectId: "", cwd: dir,
      requestedMailbox: "agy-idle-test", requestedOrigin: "explicit",
      forceFallback: false, shared: false, redisUrl: REDIS_URL,
      livenessIntervalMs: 100, initialSettleMs: 0, idleExitMs: 100,
      agyBin: makeFakeAgyBin(dir, join(dir, "wakes")),
    },
    csrfToken: "csrf-secret-test-token",
  });
  cleanupTasks.push(async () => handle.stop());
  const closed = handle.closed.then(() => true);
  for (const runState of ["RUN_STATE_RUNNING", "RUN_STATE_CANCELLING"]) {
    state.runState = runState;
    expect(await Promise.race([closed, delay(450, false)])).toBe(false);
  }
  expect(state.requests).toBeGreaterThan(0);
  state.runState = "RUN_STATE_IDLE";
  expect(await Promise.race([closed, delay(2500, false)])).toBe(true);
});

it.each(["gone", "mail"])("rechecks liveness and mail across the idle-exit probe (%s)", async (mode) => {
  const dir = mkdtempSync(join(tmpdir(), "gptq-exit-"));
  const redis = new Redis(REDIS_URL);
  cleanupTasks.push(async () => { redis.disconnect(); rmSync(dir, { recursive: true, force: true }); });
  const mailbox = "agy-exit-" + mode;
  let requests = 0;
  let notify!: () => void;
  const woke = new Promise<void>(resolve => { notify = resolve; });
  const handle = await startAgySentinel({
    config: {
      runtimeDir: dir, conversationId: "90000000-1111-4111-8111-444444444444",
      lsAddress: "127.0.0.1:1234", lsPid: null, lsStart: null, projectId: "fixture", cwd: dir,
      requestedMailbox: mailbox, requestedOrigin: "explicit", forceFallback: false,
      shared: false, redisUrl: REDIS_URL, livenessIntervalMs: 100,
      initialSettleMs: 300, idleExitMs: 200,
    },
    csrfToken: "fixture",
  }, {
    fetchImpl: async () => {
      // First call is the periodic check. The next is the idle-exit check.
      if (++requests === 2) {
        if (mode === "gone") return { ok: false, status: 404, json: async () => ({}) };
        await redis.rpush(SESSION_KEYS.queue(mailbox), JSON.stringify({
          id: "during-check", type: "task", from: "sender", to: mailbox, payload: { content: "fixture" },
        }));
      }
      return { ok: true, status: 200, json: async () => ({ state: { runState: "RUN_STATE_IDLE" } }) };
    },
    sendWake: async () => { notify(); return { ok: true, exitCode: 0 }; },
  });
  cleanupTasks.push(async () => handle.stop());
  const outcome = await Promise.race([handle.closed.then(() => "gone"), woke.then(() => "mail"), delay(3000, "timeout")]);
  expect(outcome).toBe(mode);
});

it("retains shared coordination guidance alongside AGY attachment instructions", () => {
  expect(AGY_MCP_INSTRUCTIONS).toContain(GPTQUEUE_INSTRUCTIONS);
  expect(AGY_MCP_INSTRUCTIONS).toContain("gptqueue-agy-attach");
});

it("retires a stale attachment receipt when the conversation record is replaced", () => {
  const dir = mkdtempSync(join(tmpdir(), "gq-receipt-"));
  const record = { version: 1 as const, conversation_id: "test-receipt", mailbox: "test-actor", session_id: "old",
    name_origin: "default" as const, sentinel_pid: 123, sentinel_start: "1", ls_pid: null, ls_start: null,
    ls_address: "127.0.0.1:40000", cwd: dir, started_at: new Date().toISOString() };
  try {
    expect(writeConversationRecord(dir, record)).toBe(true);
    expect(noteIdentityDelivery(dir, record)).toBe(true);
    expect(noteIdentityDelivery(dir, record)).toBe(false);
    expect(writeConversationRecord(dir, { ...record, session_id: "replacement" })).toBe(true);
    expect(noteIdentityDelivery(dir, record)).toBe(true);
  } finally { rmSync(dir, { recursive: true, force: true }); }
});


it.runIf(process.platform === "linux")("registers a shared daemon hook and retires inactive conversations independently", async () => {
  const dir = mkdtempSync(join(tmpdir(), "gptq-server-"));
  // Match the shared server argv, with no PID override or model involved.
  writeFileSync(join(dir, "remote-control"), `
    const { execFileSync } = require("node:child_process");
    process.on("message", ({ event, id, watch }) => {
      const input = JSON.stringify({ conversationId: id, rootConversationId: id, cwd: process.cwd() });
      execFileSync(process.execPath, [process.env.HOOK, event], { input, env: { ...process.env, GPTQ_AGY_WATCH: watch } });
      process.send("done");
    });
  `);
  const host = spawn(process.execPath, ["remote-control", "serve", "--help"], {
    argv0: "agy", cwd: dir, stdio: ["ignore", "ignore", "inherit", "ipc"],
    env: { PATH: process.env.PATH, HOME: dir, HOOK: join(REPO_ROOT, "bin/gptqueue-agy-hook"),
      GPTQ_AGY_RUNTIME_DIR: dir, REDIS_URL, GPTQ_AGY_IDLE_EXIT_MS: "2500", GPTQ_AGY_POLL_MS: "100" },
  });
  const hook = async (id: string, event = "session-start", watch = "on") => {
    const done = once(host, "message");
    host.send({ id, event, watch });
    await done;
  };
  const first = "shared-first";
  const second = "shared-second";
  try {
    await hook(first);
    const a = readConversationRecord(dir, first);
    expect(a?.ls_pid).toBe(host.pid);
    expect(a?.ls_address).toBe("");
    await hook(second);
    const b = readConversationRecord(dir, second);
    expect(b).toBeTruthy();
    expect(b?.mailbox).not.toBe(a?.mailbox);
    const before = lstatSync(conversationRecordPath(dir, second)).mtimeMs;
    await delay(1300);
    await hook(second, "pre-invocation", "off");
    expect(lstatSync(conversationRecordPath(dir, second)).mtimeMs).toBeGreaterThan(before);
    await waitUntil(() => !readConversationRecord(dir, first));
    expect(readConversationRecord(dir, second)?.session_id).toBe(b?.session_id);
    const renewal = await acquireAttachLock(dir, second);
    try {
      // Simulate a hook holding the lock through the original idle deadline.
      await delay(2700);
      expect(readConversationRecord(dir, second)?.session_id).toBe(b?.session_id);
    } finally {
      renewal.release();
    }
    await waitUntil(() => !readConversationRecord(dir, second));
    await hook(first, "pre-invocation", "off");
    expect(readConversationRecord(dir, first)).toBeNull();
    await hook(first, "pre-invocation");
    const recovered = readConversationRecord(dir, first);
    expect(recovered?.ls_pid).toBe(host.pid);
    expect(recovered?.session_id).not.toBe(a?.session_id);
  } finally {
    host.kill();
    await waitUntil(() => !readConversationRecord(dir, first) && !readConversationRecord(dir, second));
    rmSync(dir, { recursive: true, force: true });
  }
}, 25000);

it("filters quiet AGY backlog, validates reply ownership and deduplicates tasks without stream entries", async () => {
  const redis = new Redis(REDIS_URL);
  const mailbox = "agy-wake-test-" + process.pid;
  const key = SESSION_KEYS.queue(mailbox);
  const owner = SESSION_KEYS.outstanding(mailbox, "req");
  const post = (type: string, id: string) => redis.rpush(key, JSON.stringify({
    type, id, from: "sender", to: mailbox, payload: { content: "test", in_reply_to: "req" },
  }));
  const probe = async () => {
    const result = await probeAgyInbox(redis, mailbox, null);
    if (!result.ok) throw new Error(result.message);
    return result.snapshot;
  };
  try {
    await redis.set(owner, "other");
    for (const type of ["status", "ping", "result", "error"]) await post(type, type);
    await redis.rpush(key, "bad json");
    expect(await probe()).toMatchObject({ unclaimed: 5, wake_eligible: 0, previews: [] });
    await post("task", "first");
    const first = await probe();
    expect(first).toMatchObject({ wake_eligible: 1, previews: [{ id: "first" }] });
    expect(first.latest_event_id).toBeTruthy();
    await post("status", "quiet");
    expect((await probe()).latest_event_id).toBe(first.latest_event_id);
    await post("task", "second");
    expect((await probe()).latest_event_id).not.toBe(first.latest_event_id);
    await redis.set(owner, "sender");
    expect((await probe()).wake_eligible).toBe(4);
  } finally {
    await redis.del(key, owner);
    redis.disconnect();
  }
});

it("reserves one Hub reminder for an exact live pin without disclosing or assuming its session", async () => {
  const dir = mkdtempSync(join(tmpdir(), "hub-pin-"));
  const owner = new RedisClient(null, REDIS_URL);
  const peer = new RedisClient(null, REDIS_URL);
  const mailbox = "agy-hub-" + process.pid;
  try {
    const { session_id } = await owner.register("both", mailbox);
    await peer.register("both", "hub-peer-" + process.pid);
    const { registered_at } = JSON.parse((await owner.adapterConnection.hget(SESSION_KEYS.registry, mailbox))!);
    const event = (op: string, at = registered_at, root = "hub-id") => runAgyHook([op],
      JSON.stringify({ conversationId: "hub-id", rootConversationId: root }), join(REPO_ROOT, "bin"),
      { GPTQUEUE_WORKER: "0", REDIS_URL, GPTQ_AGY_RUNTIME_DIR: dir,
        GPTQ_AGY_HUB_BINDINGS: JSON.stringify({ "hub-id": { mailbox, registered_at: at } }) });
    await sendMessage(peer, { to: mailbox, content: "quiet", type: "status" });
    expect((await event("stop")).stdout).toBe('{"decision":"allow"}');
    await sendMessage(peer, { to: mailbox, content: "never inject this", type: "task" });
    expect((await event("pre-invocation", "stale")).stdout).toBe("{}");
    expect((await event("pre-invocation", registered_at, "other")).stdout).toBe("{}");
    const results = await Promise.all([event("pre-invocation"), event("stop")]);
    expect(results.filter(r => r.stdout.includes("claim_tasks"))).toHaveLength(1);
    expect(JSON.stringify(results)).not.toContain(session_id);
    expect(JSON.stringify(results)).not.toContain("never inject this");
    expect((await event("session-start")).stdout).toBe("{}");
    await sendMessage(peer, { to: mailbox, content: "new", type: "task" });
    expect(JSON.parse((await event("stop")).stdout).decision).toBe("continue");
    expect(await owner.getQueueDepth()).toBe(3);
    await owner.closeCurrentSession();
    await owner.register("both", mailbox);
    await sendMessage(peer, { to: mailbox, content: "another", type: "task" });
    expect((await event("pre-invocation")).stdout).toBe("{}");
  } finally {
    owner.forceDisconnect();
    peer.forceDisconnect();
    rmSync(dir, { recursive: true, force: true });
  }
});

it("isolates forked roots with inherited roles and registers a fresh shell on its first invocation", async () => {
  const dir = mkdtempSync(join(tmpdir(), "gptq-fork-"));
  const ids = ["parent-root", "fork-root", "fresh-root"];
  const env = { GPTQUEUE_WORKER: "0", REDIS_URL, GPTQ_AGY_RUNTIME_DIR: dir, HOME: dir,
    GPTQ_AGY_LS_PID: String(process.pid), GPTQ_AGENT_NAME: "agy-test-parent" };
  const hook = (conversationId: string, event = "session-start", rootConversationId = conversationId) =>
    runAgyHook([event], JSON.stringify({ conversationId, rootConversationId, workspacePaths: [dir] }),
      join(REPO_ROOT, "bin"), env);
  const router = createAgyClientRouter(REDIS_URL);
  const server = new McpServer({ name: "agy-server", version: "1" });
  const client = new Client({ name: "agy-client", version: "1" });
  try {
    registerAgyMcpTools(server, router);
    const [a, b] = InMemoryTransport.createLinkedPair();
    await server.connect(a);
    await client.connect(b);
    await hook("parent-root");
    const parent = readConversationRecord(dir, "parent-root")!;
    expect(parent?.mailbox).toBe(env.GPTQ_AGENT_NAME);
    expect((await hook("fork-root", "session-start", "parent-root")).stdout).not.toContain(parent.session_id);
    expect(readConversationRecord(dir, "fork-root")).toBeNull();
    const first = await hook("fork-root");
    const child = readConversationRecord(dir, "fork-root")!;
    expect(first.stdout).toContain(child.session_id);
    expect(first.stdout).not.toContain(parent.session_id);
    await hook("fresh-root", "pre-invocation");
    const records = ids.map(id => readConversationRecord(dir, id)!);
    expect(new Set(records.map(r => r.mailbox)).size).toBe(3);
    expect(new Set(records.map(r => r.session_id)).size).toBe(3);
    await hook("fork-root");
    expect(readConversationRecord(dir, "fork-root")?.session_id).toBe(child.session_id);
    const send = { to: parent.mailbox, type: "task", content: "probe", idempotency_key: "fork-probe" };
    const missing = await client.callTool({ name: "send_message", arguments: send });
    expect(missing.isError).toBe(true);
    expect(JSON.stringify(missing.content)).toContain("Discard inherited IDs");
    for (const type of [undefined, "task"]) {
      const omitted = await client.callTool({ name: "send_message", arguments: { ...send, type, session_id: parent.session_id } });
      expect(omitted.structuredContent).toMatchObject({ error: { code: "EXPECTED_SENDER_REQUIRED" } });
    }
    const inherited = await client.callTool({ name: "send_message",
      arguments: { ...send, expected_sender: child.mailbox, session_id: parent.session_id } });
    expect(inherited.structuredContent).toMatchObject({ error: { code: "SENDER_MISMATCH" } });
    const sent = await client.callTool({ name: "send_message",
      arguments: { ...send, expected_sender: child.mailbox, session_id: child.session_id } });
    expect(sent.isError).toBeFalsy();
    const message_id = (sent.structuredContent as { message_id: string }).message_id;
    const delivery = async (status: string) => {
      const result = await client.callTool({ name: "get_delivery_status",
        arguments: { agent: parent.mailbox, message_id, session_id: child.session_id } });
      expect(result.structuredContent).toEqual({ agent: parent.mailbox, message_id, status,
        snapshot: "bounded_non_atomic", evidence_at: expect.any(String) });
    };
    await delivery("queued");
    const claim = (session_id: string) => client.callTool({ name: "claim_tasks", arguments: { session_id } });
    expect((await claim(child.session_id)).structuredContent).toMatchObject({ claimed: false });
    const received = (await claim(parent.session_id)).structuredContent as { claim: { claim_id: string; tasks: string[] } };
    expect(received.claim.tasks.map(t => JSON.parse(t).from)).toEqual([child.mailbox]);
    await delivery("claimed");
    const reply = await client.callTool({ name: "send_message", arguments: {
      session_id: parent.session_id, to: child.mailbox, content: "done", type: "result", in_reply_to: message_id,
    } });
    expect(reply.isError).toBeFalsy();
    const ack = await client.callTool({ name: "acknowledge_tasks",
      arguments: { session_id: parent.session_id, claim_id: received.claim.claim_id } });
    expect(ack.isError).toBeFalsy();
    await delivery("acknowledged");
    expect((await claim(parent.session_id)).structuredContent).toMatchObject({ claimed: false });
    expect((await claim(records[2]!.session_id)).structuredContent).toMatchObject({ claimed: false });
    const answer = (await claim(child.session_id)).structuredContent as { claim: { claim_id: string; tasks: string[] } };
    expect(answer.claim.tasks.map(t => JSON.parse(t).payload.in_reply_to)).toEqual([message_id]);
    expect((await client.callTool({ name: "acknowledge_tasks",
      arguments: { session_id: child.session_id, claim_id: answer.claim.claim_id } })).isError).toBeFalsy();
  } finally {
    await client.close();
    await server.close();
    await router.shutdownAll();
    for (const id of ids) {
      if (readConversationRecord(dir, id)) await runAgyAttachCli(["--detach", "--conversation", id], ATTACH_BIN, env, dir);
    }
    rmSync(dir, { recursive: true, force: true });
  }
}, 30000);
