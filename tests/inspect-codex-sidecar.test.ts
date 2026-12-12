import { describe, expect, it, vi } from "vitest";
import { SESSION_KEYS } from "../src/core/keys.js";
import { inspectCodexSidecar, parseInspectCodexSidecarArgs } from "../src/core/inspect-codex-sidecar.js";

type Reads = Parameters<typeof inspectCodexSidecar>[2];

const mailbox = "fixture-mailbox";
const threadId = "fixture-thread";
const pid = 12;
const daemonPid = 10;
const cwd = "/fixture";
const nsPid = "pid:[100]";
const sessionId = "fixture-session";

const fixture = () => {
  const state = { ids: [threadId], matching: [threadId], shared: "0", lease: true, startTicks: "1234",
    mapping: null as string | null, binding: null as string | null,
    runtime: null as unknown, secondPage: false, otherCwd: [] as string[] };
  const pin = vi.fn(async () => ({
    pid, ppid: daemonPid, nsPid, startTicks: state.startTicks,
    argv: ["node", "/fixture/bin/gptqueue-session", "--client", "codex", "--redis-url", "redis://fixture"],
  }));
  const rpc = vi.fn(async (method: string, params: Record<string, unknown>): Promise<Record<string, unknown>> => {
    switch (method) {
      case "thread/loaded/list":
        return state.secondPage
          ? params.cursor === "next" ? { data: state.ids.slice(1), nextCursor: null }
            : { data: state.ids.slice(0, 1), nextCursor: "next" }
          : { data: state.ids, nextCursor: null };
      case "thread/read": return { thread: { id: params.threadId,
        cwd: state.otherCwd.includes(String(params.threadId)) ? "/other" : cwd } };
      case "mcpServer/tool/call": return { structuredContent: { status: "ok",
        agent: state.matching.includes(String(params.threadId)) ? mailbox : "other", runtime: state.runtime } };
      default: throw new Error("unexpected RPC");
    }
  });
  const redis = {
    hget: vi.fn(async (): Promise<string | null> => JSON.stringify({ name: mailbox, pid, metadata: { client: "codex", working_directory: cwd } })),
    get: vi.fn(async (key: string) => key === SESSION_KEYS.runtimeMailbox("codex", threadId) ? state.mapping : state.binding),
    scard: vi.fn(async () => 1),
    smembers: vi.fn(async () => [sessionId]),
    exists: vi.fn(async () => Number(state.lease)),
    hgetall: vi.fn(async () => ({ session_id: sessionId, agent_name: mailbox, pid: String(pid), pidns: nsPid, shared: state.shared })),
  };
  const reads = { daemonPid, pin, redis, rpc } as unknown as Reads;
  return { state, pin, rpc, redis, inspect: (probeRuntime = true) => inspectCodexSidecar(pid, mailbox, reads, AbortSignal.timeout(2000), probeRuntime) };
};

describe("read-only Codex sidecar inspection", () => {
  it("defaults to candidate evidence without an MCP tool call", async () => {
    const f = fixture();
    await expect(f.inspect(false)).resolves.toMatchObject({ status: "unverified", candidate_thread_ids: [threadId],
      reason: "runtime_probe_not_requested" });
    expect(f.rpc.mock.calls.every(([method]) => method !== "mcpServer/tool/call")).toBe(true);
  });

  it("accepts named options in any order and rejects duplicates", () => {
    expect(parseInspectCodexSidecarArgs(["--probe-runtime", "--socket", "/probe.sock", "12",
      "--redis-url", "redis://fixture", mailbox]))
      .toEqual({ probeRuntime: true, pid, mailbox, socketArg: "/probe.sock", redisUrl: "redis://fixture" });
    expect(parseInspectCodexSidecarArgs(["12", mailbox, "--redis-url", "redis://fixture",
      "--socket", "/a", "--socket", "/b"])).toBeNull();
  });

  it("refuses a bound mailbox regardless of whether Redis or the native tool reports it", async () => {
    const f = fixture();
    f.state.binding = "{}";
    await expect(f.inspect()).rejects.toThrow("mailbox is already bound");
    f.state.binding = null;
    f.state.runtime = { runtime_id: threadId };
    await expect(f.inspect()).rejects.toThrow("sidecar already reports a runtime binding");
  });

  it("refuses missing or mismatched registry evidence", async () => {
    const f = fixture();
    f.redis.hget.mockResolvedValueOnce(null);
    await expect(f.inspect()).rejects.toThrow();
    f.redis.hget.mockResolvedValueOnce(JSON.stringify({ name: mailbox, pid: 99,
      metadata: { client: "codex", working_directory: cwd } }));
    await expect(f.inspect()).rejects.toThrow("registry mailbox, PID or working directory does not match");
  });

  it.each(["parent", "argv"])("refuses a misleading sidecar %s", async (kind) => {
    const f = fixture();
    f.pin.mockResolvedValueOnce({ pid, ppid: kind === "parent" ? 99 : daemonPid, nsPid, startTicks: "1234",
      argv: kind === "argv" ? ["node", "/fixture/other"] :
        ["node", "/fixture/bin/gptqueue-session", "--client", "codex", "--redis-url", "redis://fixture"] });
    await expect(f.inspect()).rejects.toThrow("not a pinned Codex sidecar");
  });

  it("enumerates both pages and skips native probes for a different cwd", async () => {
    const f = fixture();
    f.state.ids = [threadId, "second"];
    f.state.otherCwd = ["second"];
    f.state.secondPage = true;
    await expect(f.inspect()).resolves.toMatchObject({ status: "mapped", thread_id: threadId });
    expect(f.rpc).toHaveBeenCalledWith("thread/loaded/list", { limit: 32, cursor: "next" }, expect.any(AbortSignal));
    expect(f.rpc.mock.calls.filter(([method, params]) => method === "mcpServer/tool/call" && params.threadId === "second"))
      .toHaveLength(0);
  });

  it("refuses an incomplete inventory", async () => {
    const f = fixture();
    const data = Array.from({ length: 32 }, (_, i) => `fixture-${i}`);
    f.rpc.mockResolvedValueOnce({ data });
    await expect(f.inspect(false)).rejects.toThrow("inventory is incomplete");
    expect(f.rpc.mock.calls.every(([method]) => method !== "mcpServer/tool/call")).toBe(true);
  });

  it("maps only an exact native mailbox with one pinned exclusive session", async () => {
    const f = fixture();
    await expect(f.inspect()).resolves.toMatchObject({ thread_id: threadId, mailbox, pid, daemon_pid: daemonPid,
      start_ticks: "1234", pid_namespace: nsPid });
    expect(f.pin).toHaveBeenCalledTimes(2);
    expect(f.rpc.mock.calls.map(([method]) => method)).toEqual([
      "thread/loaded/list", "thread/read", "mcpServer/tool/call", "mcpServer/tool/call", "thread/loaded/list",
    ]);
    expect(f.rpc).toHaveBeenCalledWith("mcpServer/tool/call", {
      threadId, server: "gptqueue-shared", tool: "get_runtime_status", arguments: {},
    }, expect.any(AbortSignal));
  });

  it.each(["shared", "unleased"])("refuses %s ownership", async (kind) => {
    const f = fixture();
    if (kind === "shared") f.state.shared = "1";
    else f.state.lease = false;
    await expect(f.inspect()).rejects.toThrow(/live|exclusive/);
    expect(f.rpc).not.toHaveBeenCalled();
  });

  it("refuses two native matches even when their working directories agree", async () => {
    const f = fixture();
    f.state.ids = [threadId, "second"];
    f.state.matching = [threadId, "second"];
    await expect(f.inspect()).rejects.toThrow("expected exactly one loaded thread");
  });

  it("refuses PID reuse before returning evidence", async () => {
    const f = fixture();
    f.pin.mockImplementationOnce(async () => ({
      pid, ppid: daemonPid, nsPid, startTicks: "old", argv: ["node", "/fixture/bin/gptqueue-session", "--client", "codex", "--redis-url", "redis://fixture"],
    }));
    await expect(f.inspect()).rejects.toThrow("ownership or loaded inventory changed");
  });

  it("refuses a durable mapping pointing to a different mailbox", async () => {
    const f = fixture();
    f.state.mapping = JSON.stringify({ agent: "other", working_directory: cwd });
    await expect(f.inspect()).rejects.toThrow("durable thread mapping names a different owner");
  });
});
