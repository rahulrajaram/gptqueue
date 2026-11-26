import { describe, expect, it, vi } from "vitest";
import { SESSION_KEYS } from "../src/core/keys.js";
import { inspectCodexSidecar } from "../src/core/inspect-codex-sidecar.js";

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
    mapping: null as string | null };
  const pin = vi.fn(async () => ({
    pid, ppid: daemonPid, nsPid, startTicks: state.startTicks,
    argv: ["node", "/fixture/bin/gptqueue-session", "--client", "codex", "--redis-url", "redis://fixture"],
  }));
  const rpc = vi.fn(async (method: string, params: Record<string, unknown>) => {
    switch (method) {
      case "thread/loaded/list": return { data: state.ids, nextCursor: null };
      case "thread/read": return { thread: { id: params.threadId, cwd } };
      case "mcpServer/tool/call": return { structuredContent: { status: "ok",
        agent: state.matching.includes(String(params.threadId)) ? mailbox : "other", runtime: null } };
      default: throw new Error("unexpected RPC");
    }
  });
  const redis = {
    hget: vi.fn(async () => JSON.stringify({ name: mailbox, pid, metadata: { client: "codex", working_directory: cwd } })),
    get: vi.fn(async (key: string) => key === SESSION_KEYS.runtimeMailbox("codex", threadId) ? state.mapping : null),
    scard: vi.fn(async () => 1),
    smembers: vi.fn(async () => [sessionId]),
    exists: vi.fn(async () => Number(state.lease)),
    hgetall: vi.fn(async () => ({ session_id: sessionId, agent_name: mailbox, pid: String(pid), pidns: nsPid, shared: state.shared })),
  };
  const reads = { daemonPid, pin, redis, rpc } as unknown as Reads;
  return { state, pin, rpc, redis, inspect: () => inspectCodexSidecar(pid, mailbox, reads, AbortSignal.timeout(2000)) };
};

describe("read-only Codex sidecar inspection", () => {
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
