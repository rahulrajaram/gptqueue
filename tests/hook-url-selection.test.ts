import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it, vi } from "vitest";

const { evalMock, getMock } = vi.hoisted(() => ({
  evalMock: vi.fn<(script: string, keyCount: number, ...args: (string | number)[]) => Promise<unknown>>(),
  getMock: vi.fn(async (_key: string) => null),
}));

vi.mock("../src/claude/inbox-probe.js", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../src/claude/inbox-probe.js")>();
  return {
    ...actual,
    probeClient: vi.fn(() => ({
      eval: evalMock,
      get: getMock,
      disconnect: vi.fn(),
    })),
  };
});

import { probeClient } from "../src/claude/inbox-probe.js";
import { runClaudeHook } from "../src/claude/hook.js";
import { publishSessionRecord, readProcess } from "../src/claude/session-record.js";
import { runAgyHook } from "../src/agy/hook.js";
import { ensureAgyRuntimeDir, writeConversationRecord } from "../src/agy/state.js";
import { SESSION_KEYS } from "../src/core/keys.js";
import { TURN_STATE_TTL_SECONDS } from "../src/core/turn-state.js";

const dirs: string[] = [];
const tempDir = async () => {
  const dir = await mkdtemp(join(tmpdir(), "gptqueue-hook-url-"));
  dirs.push(dir);
  return dir;
};

afterEach(async () => {
  evalMock.mockReset();
  vi.clearAllMocks();
  vi.unstubAllEnvs();
  await Promise.all(dirs.splice(0).map((dir) => rm(dir, { recursive: true, force: true })));
});

const fallbackUrl = "redis://127.0.0.1:6379/0";
const claudeSession = "claude-test-session";
const claudeEnv = (runtimeDir: string, redisUrl?: string): NodeJS.ProcessEnv => ({
  HOME: runtimeDir,
  GPTQ_CLAUDE_RUNTIME_DIR: join(runtimeDir, "claude-runtime"),
  GPTQ_CLAUDE_LEGACY_SCAN: "off",
  GPTQ_CLAUDE_RECORD_WAIT_MS: "0",
  GPTQ_CLAUDE_WATCH: "off",
  ...(redisUrl === undefined ? {} : { REDIS_URL: redisUrl }),
});

const invokeClaude = (runtimeDir: string, redisUrl?: string) => runClaudeHook(
  ["session-start"],
  JSON.stringify({ session_id: claudeSession, cwd: runtimeDir }),
  runtimeDir,
  claudeEnv(runtimeDir, redisUrl),
);

const expectTurn = (call: number, agent: string, runtime: string, sessionId: string, phase: "running" | "idle") => {
  expect(evalMock).toHaveBeenNthCalledWith(call, expect.any(String), 1, SESSION_KEYS.turnState(agent), "", expect.any(String), TURN_STATE_TTL_SECONDS);
  expect(JSON.parse(String(evalMock.mock.calls[call - 1]?.[4]))).toMatchObject({
    agent,
    phase,
    runtime,
    session_id: sessionId,
    source: "hook",
  });
};

const invokeAgy = async (runtimeDir: string, redisUrl?: string) => {
  const env: NodeJS.ProcessEnv = {
    HOME: runtimeDir,
    GPTQ_AGY_RUNTIME_DIR: join(runtimeDir, "agy-runtime"),
    GPTQUEUE_WORKER: "0",
    ...(redisUrl === undefined ? {} : { REDIS_URL: redisUrl }),
  };
  const agyDir = ensureAgyRuntimeDir(env);
  const conversationId = "conversation-1";
  const mailbox = "agy-test-mailbox";
  expect(writeConversationRecord(agyDir, {
    version: 1,
    conversation_id: conversationId,
    mailbox,
    session_id: "agy-test-session",
    name_origin: "default",
    sentinel_pid: process.pid,
    sentinel_start: "1",
    ls_pid: null,
    ls_start: null,
    ls_address: "127.0.0.1:40000",
    cwd: runtimeDir,
    started_at: new Date().toISOString(),
  })).toBe(true);
  evalMock
    .mockResolvedValueOnce(1)
    // Empty AGY snapshot, including eligibility, newest message and expired claims.
    .mockResolvedValueOnce([0, 0, "", [], [], [], 0, "", []])
    .mockResolvedValueOnce(1);
  const invoke = (event: "pre-invocation" | "stop") =>
    runAgyHook([event], JSON.stringify({ conversationId }), runtimeDir, env, { alive: () => true, deadlineMs: 1000 });
  const preInvocation = await invoke("pre-invocation");
  expect(preInvocation.exitCode).toBe(0);
  const identity = JSON.parse(preInvocation.stdout ?? "{}").injectSteps[0].systemMessage.systemMessage;
  expect(identity).toContain(mailbox);
  expect(identity).toContain("agy-test-session");
  expectTurn(1, mailbox, "agy", conversationId, "running");
  expect(await invoke("stop")).toEqual({ stdout: JSON.stringify({ decision: "allow" }), exitCode: 0 });
  expectTurn(3, mailbox, "agy", conversationId, "idle");
  expect(probeClient).toHaveBeenCalledTimes(3);
  expect(evalMock).toHaveBeenCalledTimes(3);
};

const implementations = [
  ["Claude", invokeClaude],
  ["AGY", invokeAgy],
] as const;

describe.each(implementations)("%s hook Redis URL selection", (_name, invoke) => {
  const injectedUrl = "/run/injected/redis.sock?db=4";
  it.each([
    { scenario: "missing", redisUrl: undefined, expectedUrl: fallbackUrl },
    { scenario: "empty", redisUrl: "", expectedUrl: fallbackUrl },
    { scenario: "set", redisUrl: injectedUrl, expectedUrl: injectedUrl },
  ])("passes the resolved URL to probeClient when injected REDIS_URL is $scenario", async ({ redisUrl, expectedUrl }) => {
    vi.stubEnv("REDIS_URL", "/run/process-env/redis.sock?db=9");
    evalMock.mockRejectedValue(new Error("Unexpected Redis eval in URL selection tests"));
    await invoke(await tempDir(), redisUrl);
    expect(probeClient).toHaveBeenCalled();
    for (const [url, options] of vi.mocked(probeClient).mock.calls) {
      expect(url).toBe(expectedUrl);
      expect(options).toMatchObject({ source: "REDIS_URL" });
    }
  });
});

it("uses the injected socket URL for Claude's AskUserQuestion guard and turn reporting", async () => {
  const runtimeDir = await tempDir();
  const redisUrl = "/run/claude/redis.sock?db=4";
  vi.stubEnv("REDIS_URL", "/run/process-env/redis.sock?db=9");
  const env = claudeEnv(runtimeDir, redisUrl);
  const mailbox = "claude-test-mailbox";
  publishSessionRecord(readProcess(process.pid)!, mailbox, "gptqueue-test-session", env);
  evalMock
    .mockResolvedValueOnce([1, "1-0", [], []])
    .mockResolvedValueOnce(1)
    .mockResolvedValueOnce([0, "", [], []])
    .mockResolvedValueOnce(1);

  const invoke = (event: string, extra = {}) => runClaudeHook(
    [event],
    JSON.stringify({ session_id: claudeSession, cwd: runtimeDir, ...extra }),
    runtimeDir,
    env,
  );
  const ask = await invoke("pre-tool-use", { tool_name: "AskUserQuestion" });
  expect(ask.exitCode).toBe(0);
  expect(JSON.parse(ask.stdout ?? "{}")).toMatchObject({
    hookSpecificOutput: { hookEventName: "PreToolUse", permissionDecision: "deny" },
  });
  expect(await invoke("user-prompt-submit")).toEqual({ stdout: null, exitCode: 0 });
  expectTurn(2, mailbox, "claude", claudeSession, "running");
  expect(await invoke("stop")).toEqual({ stdout: null, exitCode: 0 });
  expectTurn(4, mailbox, "claude", claudeSession, "idle");
  expect(probeClient).toHaveBeenCalledTimes(4);
  for (const [url, options] of vi.mocked(probeClient).mock.calls) {
    expect(url).toBe(redisUrl);
    expect(options).toMatchObject({ source: "REDIS_URL" });
  }
});
