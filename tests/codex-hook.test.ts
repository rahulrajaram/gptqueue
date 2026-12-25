import { spawn } from "node:child_process";
import { mkdtemp, readFile, readdir, rm, stat, utimes, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it, vi } from "vitest";
import { bindCodexHook } from "../src/registered-shell/codex-hook.js";
import { createHookLog } from "../src/registered-shell/lifecycle-log.js";

const dirs: string[] = [];
afterEach(async () => { vi.unstubAllEnvs(); await Promise.all(dirs.splice(0).map((dir) => rm(dir, { recursive: true, force: true }))); });
const readLog = async (dir: string) => {
  const files = await readdir(dir);
  expect(files).toHaveLength(1);
  const text = await readFile(join(dir, files[0]!), "utf8");
  return { text, records: text.trim().split("\n").filter(Boolean).map((line) => JSON.parse(line) as Record<string, unknown>) };
};

const session = "123e4567-e89b-12d3-a456-426614174000";
const event = (overrides: Record<string, unknown> = {}) => ({ session_id: session, cwd: "/workspace/project", hook_event_name: "SessionStart", ...overrides });

/**
 * F10: STRICT RPC mock — records every request and asserts the exact method,
 * thread, server, tool, and bind_runtime argument set (client, runtime_id,
 * epoch, working_directory). The previous loose mock ignored the method and
 * most params, so a wrong method, server, or bad client/epoch would pass.
 */
interface RecordedCall {
  method: string;
  params: Record<string, unknown>;
  signal: AbortSignal;
}
const call = (responses: unknown[]) => {
  const calls: RecordedCall[] = [];
  return {
    calls,
    request: async (method: string, params: unknown, signal: AbortSignal) => {
      calls.push({ method, params: params as Record<string, unknown>, signal });
      const result = responses.length > 1 ? responses.shift() : responses[0];
      if (result instanceof Error) throw result;
      return result;
    },
  };
};

const expectedBindParams = {
  threadId: session,
  server: "gptqueue-shared",
  tool: "bind_runtime",
  arguments: {
    client: "codex",
    runtime_id: session,
    epoch: session,
    working_directory: "/workspace/project",
  },
};

describe("Codex runtime hook", () => {
  it("binds through the MCP call after transient failures, with the exact RPC contract", async () => {
    const rpc = call([new Error("not ready"), { isError: false, structuredContent: { activation_ready: true } }]);
    await expect(bindCodexHook(event(), rpc as never, { retryMs: 1, timeoutMs: 100 })).resolves.toBe(true);
    expect(rpc.calls).toHaveLength(2);
    expect(rpc.calls[0]).toEqual({ method: "mcpServer/tool/call", params: expectedBindParams, signal: expect.any(AbortSignal) });
    expect(rpc.calls[1]).toEqual({ method: "mcpServer/tool/call", params: expectedBindParams, signal: expect.any(AbortSignal) });
  });

  it.each([session, "another-thread"])("defers only a confirmed source-busy refusal on the exact thread (%s)", async (id) => {
    const refused = { isError: true, structuredContent: { error: { message: "Continuity adoption refused (-6): source_busy, first blocker outbound_activity" } } };
    const probe = { structuredContent: {
      status: "ok", readiness: "awaiting_adoption", dispatcher: "off",
      runtime: { client: "codex", runtime_id: id, epoch: id }, continuity: { reason: "source_busy" },
    } };
    const rpc = call([refused, probe, { structuredContent: { activation_ready: true } }]);
    const onUnavailable = vi.fn();
    const bound = await bindCodexHook(event(), rpc as never, { onUnavailable, retryMs: 1, timeoutMs: 1000 });
    expect(rpc.calls[1]?.params).toEqual({ threadId: session, server: "gptqueue-shared", tool: "get_runtime_status", arguments: {} });
    expect(bound).toBe(id !== session);
    expect(rpc.calls).toHaveLength(id === session ? 2 : 3);
    if (id === session) expect(onUnavailable).toHaveBeenCalledWith("awaiting_adoption");
  });

  it("returns false for errors and wrong structured readiness, still with the exact RPC contract", async () => {
    const failing = call([new Error("down")]);
    await expect(bindCodexHook(event(), failing as never, { retryMs: 1, timeoutMs: 10 })).resolves.toBe(false);
    expect(failing.calls[0]?.method).toBe("mcpServer/tool/call");
    expect(failing.calls[0]?.params).toEqual(expectedBindParams);

    const notReady = call([{ isError: false, structuredContent: { activation_ready: false } }]);
    await expect(bindCodexHook(event(), notReady as never, { retryMs: 1, timeoutMs: 10 })).resolves.toBe(false);
    expect(notReady.calls[0]?.params).toEqual(expectedBindParams);
  });

  it("rejects invalid identity events before any RPC", async () => {
    const badSession = call([]);
    await expect(bindCodexHook(event({ session_id: "not-a-uuid" }), badSession as never)).rejects.toThrow();
    expect(badSession.calls).toHaveLength(0);
    const badCwd = call([]);
    await expect(bindCodexHook(event({ cwd: "relative" }), badCwd as never)).rejects.toThrow();
    expect(badCwd.calls).toHaveLength(0);
  });

  it("fails closed for malformed or oversized child input without echoing secrets", async () => {
    const run = (input: string) => new Promise<{ code: number | null; stderr: string }>((resolve) => {
      const child = spawn(process.execPath, ["bin/gptqueue-codex-hook"], { cwd: process.cwd(), stdio: ["pipe", "ignore", "pipe"] }); let stderr = "";
      child.stderr.on("data", (chunk) => { stderr += String(chunk); }); child.on("close", (code) => resolve({ code, stderr })); child.stdin.end(input);
    });
    // Every spawned hook logs: keep the invalid-input runs out of the real ~/.local/state/gptqueue/logs.
    const scratchLogDir = await mkdtemp(join(tmpdir(), "gptqueue-hooklog-")); dirs.push(scratchLogDir);
    vi.stubEnv("GPTQ_LOG_DIR", scratchLogDir);
    const redactionFixture = "redis://user:secret@example.test/15";
    const invalidJson = await run("{not-json");
    expect(invalidJson.code).not.toBe(0);
    expect(invalidJson.stderr).toContain("invalid_hook_or_transport");
    const malformed = await run(JSON.stringify({ session_id: "bad", cwd: redactionFixture, hook_event_name: "SessionStart" }));
    expect(malformed.code).not.toBe(0); expect(malformed.stderr).not.toContain(redactionFixture);
    const oversized = await run("x".repeat(70_000));
    expect(oversized.code).not.toBe(0); expect(oversized.stderr).not.toContain("x".repeat(100));
    const invalidLogDir = await mkdtemp(join(tmpdir(), "gptqueue-hooklog-")); dirs.push(invalidLogDir);
    vi.stubEnv("GPTQ_LOG_DIR", invalidLogDir);
    const invalidJsonLogged = await run("{not-json");
    expect(invalidJsonLogged.code).not.toBe(0);
    const records = (await readLog(invalidLogDir)).records;
    expect(records.filter((record) => record.event === "hook_binding_outcome").at(-1)?.outcome).toBe("invalid_hook_input");
    expect(JSON.stringify(records)).not.toContain("not-json");
  }, 60_000); // spawns several cold node processes; the 15 s default is too tight on a loaded host

  it("retains durable attempt and outcome diagnostics for both hook events without leaking payloads", async () => {
    for (const hookEventName of ["SessionStart", "UserPromptSubmit"] as const) {
      const dir = await mkdtemp(join(tmpdir(), "gptqueue-hooklog-")); dirs.push(dir);
      const log = createHookLog("codex", session, hookEventName, { dir });
      const rpc = call([new Error("connect ECONNREFUSED redis://user:secret@host"), { isError: false, structuredContent: { activation_ready: true } }]);
      expect(await bindCodexHook(event({ hook_event_name: hookEventName }), rpc as never, { retryMs: 1, timeoutMs: 5_000, log })).toBe(true);
      await log.close();
      const { text, records } = await readLog(dir);
      const attempts = records.filter((record) => record.event === "hook_binding_attempt");
      const outcomes = records.filter((record) => record.event === "hook_binding_outcome");
      expect(attempts).toHaveLength(2);
      expect(attempts.map((record) => record.attempt)).toEqual([1, 2]);
      expect(outcomes.at(-1)?.outcome).toBe("ready");
      expect(outcomes.at(-2)?.outcome).toBe("transport_error");
      for (const record of records) {
        expect(record.schema_version).toBe(1);
        expect(record.session_id).toBe(session);
        expect(record.hook_event).toBe(hookEventName);
      }
      expect(text).not.toContain("secret");
      expect(text).not.toContain("ECONNREFUSED");
      expect((await stat(join(dir, (await readdir(dir))[0]!))).mode & 0o777).toBe(0o600);
    }
  });

  it("R3: appends same-day invocations for one session to a single log file", async () => {
    const dir = await mkdtemp(join(tmpdir(), "gptqueue-hooklog-")); dirs.push(dir);
    const now = () => new Date("2026-11-15T10:00:00Z");
    const first = createHookLog("codex", session, "SessionStart", { dir, now });
    first.emit("hook_binding_started", {});
    await first.close();
    const second = createHookLog("codex", session, "UserPromptSubmit", { dir, now });
    second.emit("hook_binding_outcome", { outcome: "ready" });
    await second.close();
    // One file per prompt used to accumulate forever; now every same-day invocation appends.
    const files = await readdir(dir);
    expect(files).toEqual([`hook-codex-${session}-2026-11-15.jsonl`]);
    const records = (await readFile(join(dir, files[0]!), "utf8")).trim().split("\n").filter(Boolean)
      .map((line) => JSON.parse(line) as Record<string, unknown>);
    expect(records.map((record) => record.hook_event)).toEqual(["SessionStart", "UserPromptSubmit"]);
    expect(records.map((record) => record.event)).toEqual(["hook_binding_started", "hook_binding_outcome"]);
  });

  it("R3: deletes its own log files older than the retention window and leaves everything else", async () => {
    const dir = await mkdtemp(join(tmpdir(), "gptqueue-hooklog-")); dirs.push(dir);
    const old = new Date("2026-10-01T00:00:00Z");
    const own = join(dir, `hook-codex-${session}-2026-09-30.jsonl`);
    await writeFile(own, "{}\n"); await utimes(own, old, old);
    const otherClient = join(dir, "hook-claude-00000000-0000-0000-0000-000000000000-2026-09-30.jsonl");
    await writeFile(otherClient, "{}\n"); await utimes(otherClient, old, old);
    const unrelated = join(dir, "notes.txt");
    await writeFile(unrelated, "x"); await utimes(unrelated, old, old);
    const log = createHookLog("codex", session, "SessionStart", { dir, now: () => new Date("2026-11-15T10:00:00Z") });
    log.emit("hook_binding_started", {});
    await log.close();
    const remaining = (await readdir(dir)).sort();
    expect(remaining).toEqual([
      "hook-claude-00000000-0000-0000-0000-000000000000-2026-09-30.jsonl",
      `hook-codex-${session}-2026-11-15.jsonl`,
      "notes.txt",
    ]);
  });

  it("records not_ready timeouts and legacy outcomes durably", async () => {
    const dir = await mkdtemp(join(tmpdir(), "gptqueue-hooklog-")); dirs.push(dir);
    const log = createHookLog("codex", session, "SessionStart", { dir });
    const notReady = call([{ isError: false, structuredContent: { activation_ready: false } }]);
    expect(await bindCodexHook(event(), notReady as never, { retryMs: 1, timeoutMs: 20, log })).toBe(false);
    await log.close();
    expect((await readLog(dir)).records.filter((record) => record.event === "hook_binding_outcome").at(-1)?.outcome).toBe("timeout");

    const legacyDir = await mkdtemp(join(tmpdir(), "gptqueue-hooklog-")); dirs.push(legacyDir);
    const legacyLog = createHookLog("codex", session, "UserPromptSubmit", { dir: legacyDir });
    const legacy = call([{ isError: true, content: [{ type: "text", text: "Tool bind_runtime not found" }] }]);
    expect(await bindCodexHook(event({ hook_event_name: "UserPromptSubmit" }), legacy as never, { log: legacyLog })).toBe(false);
    await legacyLog.close();
    const legacyOutcome = (await readLog(legacyDir)).records.filter((record) => record.event === "hook_binding_outcome").at(-1);
    expect(legacyOutcome?.outcome).toBe("legacy_connection_requires_reconnect");
    expect(legacyOutcome?.attempt).toBe(1);
    await log.close();
  });

  it("records timeout when the deadline elapsed before the abort signal callback", async () => {
    vi.useFakeTimers();
    try {
      const rpc = call([{ isError: false, structuredContent: { activation_ready: false } }]);
      const pending = bindCodexHook(event(), rpc as never, { retryMs: 100, timeoutMs: 50 });
      await vi.advanceTimersByTimeAsync(50);
      await expect(pending).resolves.toBe(false);
      expect(rpc.calls).toHaveLength(1);
    } finally { vi.useRealTimers(); }
  });

  it("reports a legacy loaded connection without retrying or echoing payloads, with the exact RPC contract", async () => {
    const request = vi.fn(async (_method: string, _params: unknown) => ({ isError: true, content: [{ type: "text", text: "Tool bind_runtime not found" }] }));
    const unavailable = vi.fn();
    expect(await bindCodexHook({ session_id: session, cwd: "/tmp", hook_event_name: "UserPromptSubmit" },
      { request, close: async () => {} }, { onUnavailable: unavailable })).toBe(false);
    expect(request).toHaveBeenCalledTimes(1);
    expect(request.mock.calls[0]?.[0]).toBe("mcpServer/tool/call");
    expect(request.mock.calls[0]?.[1]).toEqual({
      threadId: session, server: "gptqueue-shared", tool: "bind_runtime",
      arguments: { client: "codex", runtime_id: session, epoch: session, working_directory: "/tmp" },
    });
    expect(unavailable).toHaveBeenCalledWith("legacy_connection_requires_reconnect");
  });

  it("backs off exponentially and deduplicates repeated transport_error retries", async () => {
    const dir = await mkdtemp(join(tmpdir(), "gptqueue-hooklog-")); dirs.push(dir);
    const log = createHookLog("codex", session, "SessionStart", { dir });
    const timestamps: number[] = [];
    const t0 = Date.now();
    const rpc = {
      request: async () => {
        timestamps.push(Date.now() - t0);
        throw new Error("connect ECONNREFUSED");
      },
      close: async () => undefined,
    };
    await expect(bindCodexHook(event(), rpc as never, { retryMs: 20, maxRetryMs: 160, timeoutMs: 500, log })).resolves.toBe(false);
    await log.close();
    // Exponential backoff (20, 40, 80, 160, 160ms) yields far fewer attempts than flat 20ms (~25).
    expect(timestamps.length).toBeGreaterThanOrEqual(4);
    expect(timestamps.length).toBeLessThanOrEqual(8);
    const { records } = await readLog(dir);
    const attempts = records.filter((record) => record.event === "hook_binding_attempt");
    const outcomes = records.filter((record) => record.event === "hook_binding_outcome");
    expect(attempts).toHaveLength(1);
    expect(outcomes).toHaveLength(2);
    expect(outcomes[0]).toMatchObject({ attempt: 1, outcome: "transport_error" });
    expect(outcomes[1]).toMatchObject({ outcome: "timeout", suppressed_retries: timestamps.length - 1 });
    expect(outcomes[1]).not.toHaveProperty("cause");
  });

  it("logs outcome transitions with accurate suppressed_retries counts", async () => {
    const dir = await mkdtemp(join(tmpdir(), "gptqueue-hooklog-")); dirs.push(dir);
    const log = createHookLog("codex", session, "SessionStart", { dir });
    const rpc = call([
      new Error("down"),
      new Error("down"),
      new Error("down"),
      { isError: false, structuredContent: { activation_ready: false } },
      { isError: false, structuredContent: { activation_ready: false } },
      { isError: false, structuredContent: { activation_ready: true } },
    ]);
    await expect(bindCodexHook(event(), rpc as never, { retryMs: 1, maxRetryMs: 2, timeoutMs: 5_000, log })).resolves.toBe(true);
    await log.close();
    const { records } = await readLog(dir);
    const attempts = records.filter((record) => record.event === "hook_binding_attempt");
    const outcomes = records.filter((record) => record.event === "hook_binding_outcome");
    expect(attempts.map((r) => r.attempt)).toEqual([1, 4, 6]);
    expect(outcomes).toHaveLength(3);
    expect(outcomes[0]).toMatchObject({ attempt: 1, outcome: "transport_error" });
    expect(outcomes[0]?.suppressed_retries).toBeUndefined();
    expect(outcomes[1]).toMatchObject({ attempt: 4, outcome: "not_ready", suppressed_retries: 2 });
    expect(outcomes[2]).toMatchObject({ attempt: 6, outcome: "ready", suppressed_retries: 1 });
  });

  it("skips retention directory scan when appending to an existing same-day log file", async () => {
    const dir = await mkdtemp(join(tmpdir(), "gptqueue-hooklog-")); dirs.push(dir);
    const now = () => new Date("2026-11-15T10:00:00Z");
    const first = createHookLog("codex", session, "SessionStart", { dir, now });
    first.emit("hook_binding_started", {});
    await first.close();

    // Plant an expired file AFTER today's daily log already exists.
    const old = new Date("2026-10-01T00:00:00Z");
    const expired = join(dir, `hook-codex-${session}-2026-09-30.jsonl`);
    await writeFile(expired, "{}\n"); await utimes(expired, old, old);

    // Same day append: should NOT re-scan/prune.
    const second = createHookLog("codex", session, "UserPromptSubmit", { dir, now });
    second.emit("hook_binding_outcome", { outcome: "ready" });
    await second.close();
    expect((await readdir(dir)).sort()).toEqual([
      `hook-codex-${session}-2026-09-30.jsonl`,
      `hook-codex-${session}-2026-11-15.jsonl`,
    ]);

    const daily = join(dir, `hook-codex-${session}-2026-11-15.jsonl`);
    await utimes(daily, now(), now());
    // Next day's fresh log file DOES prune the expired file.
    const nextDay = createHookLog("codex", session, "SessionStart", { dir, now: () => new Date("2026-11-16T10:00:00Z") });
    nextDay.emit("hook_binding_started", {});
    await nextDay.close();
    expect((await readdir(dir)).sort()).toEqual([
      `hook-codex-${session}-2026-11-15.jsonl`,
      `hook-codex-${session}-2026-11-16.jsonl`,
    ]);
  });
});

it("diagnoses changing transport failures without disclosing RPC contents and recovers automatically", async () => {
  const rpc = call([Object.assign(new Error("/private/path"), { code: "ENOENT" }),
    new Error("Codex RPC rejected: private payload"), new Error("Codex handshake timeout"), new Error("Codex app-server closed"), { structuredContent: { activation_ready: true } }]);
  const rows: unknown[] = [];
  expect(await bindCodexHook(event(), rpc as never, { retryMs: 1000, maxRetryMs: 1, timeoutMs: 500,
    log: { emit: (type, fields) => { if (type === "hook_binding_outcome") rows.push(fields); }, close: async () => {} },
  })).toBe(true);
  expect(rows).toMatchObject([
    { cause: "socket_missing", terminal: false }, { cause: "rpc_rejected", terminal: false },
    { cause: "handshake_failed", terminal: false }, { cause: "disconnected", terminal: false },
    { outcome: "ready", terminal: true },
  ]);
  expect(rows[4]).not.toHaveProperty("cause");
  expect(JSON.stringify(rows)).not.toContain("private");
});

it("attributes a deadline abort during a request to the RPC timeout", async () => {
  const rows: unknown[] = [];
  const rpc = { close: async () => undefined, request: async (_method: string, _input: unknown, signal: AbortSignal) =>
    new Promise<never>((_, reject) => signal.addEventListener("abort", () => reject(new Error("Codex RPC aborted")), { once: true })) };
  expect(await bindCodexHook(event(), rpc, { timeoutMs: 50,
    log: { emit: (type, fields) => { if (type === "hook_binding_outcome") rows.push(fields); }, close: async () => {} },
  })).toBe(false);
  expect(rows.at(-1)).toMatchObject({ outcome: "timeout", terminal: true, cause: "rpc_timeout" });
});

it("pairs an in-flight retry timeout with its attempt", async () => {
  const rows: unknown[] = [];
  let first = true;
  const rpc = { close: async () => undefined, request: async (_method: string, _input: unknown, signal: AbortSignal) => {
    if (first) { first = false; throw new Error("connect ECONNREFUSED"); }
    return new Promise<never>((_, reject) => signal.addEventListener("abort", () => reject(new Error("aborted")), { once: true }));
  } };
  expect(await bindCodexHook(event(), rpc, { timeoutMs: 200, retryMs: 1,
    log: { emit: (type, fields) => { rows.push({ type, ...fields }); }, close: async () => {} },
  })).toBe(false);
  expect(rows.slice(-2)).toMatchObject([
    { type: "hook_binding_attempt", attempt: 2 },
    { type: "hook_binding_outcome", attempt: 2, outcome: "timeout", terminal: true, cause: "rpc_timeout" },
  ]);
});
