import { isAbsolute, resolve } from "node:path";
import { Redis } from "ioredis";
import { z } from "zod";
import { discoverCodexDaemon, assertDaemonIdentity, isGptqueueSessionSidecarArgv, readProcessPin } from "../registered-shell/codex-daemon.js";
import { defaultCodexSocketPath, CodexSocketClient } from "../registered-shell/codex-socket.js";
import { SESSION_KEYS } from "./keys.js";
import { explicitRedisEndpoint, parseLoadedListResult, type ProcPinRef } from "./retire-thread.js";

const USAGE = "usage: gptqueue inspect-codex-sidecar <pid> <mailbox> --redis-url <url> [--socket <path>]";
const LIMIT = 128;
const TIMEOUT_MS = 20_000;
const registrySchema = z.object({
  name: z.string(),
  pid: z.number(),
  metadata: z.object({ client: z.literal("codex"), working_directory: z.string() }),
});
const statusSchema = z.object({ status: z.literal("ok"), agent: z.string(), runtime: z.unknown() });
const mappingSchema = z.object({ agent: z.string(), working_directory: z.string() });
const threadSchema = z.object({ id: z.string(), cwd: z.string() });

type SidecarReads = Readonly<{
  redis: Pick<Redis, "exists" | "get" | "hget" | "hgetall" | "scard" | "smembers">;
  daemonPid: number;
  pin: (pid: number, signal: AbortSignal) => Promise<ProcPinRef | null>;
  rpc: (method: string, params: Record<string, unknown>, signal: AbortSignal) => Promise<Record<string, unknown>>;
}>;

/** Positively correlate one unbound live sidecar to one exact loaded thread. Reads only. */
export const inspectCodexSidecar = async (
  pid: number, mailbox: string, reads: SidecarReads, signal: AbortSignal,
) => {
  const { redis } = reads;
  const owner = async () => {
    signal.throwIfAborted();
    const process = await reads.pin(pid, signal);
    if (process?.pid !== pid || process.ppid !== reads.daemonPid || !process.nsPid ||
        !process.argv || !isGptqueueSessionSidecarArgv(process.argv)) {
      throw new Error("PID is not a pinned Codex sidecar of the selected daemon");
    }
    const registry = registrySchema.parse(JSON.parse(await redis.hget(SESSION_KEYS.registry, mailbox) ?? "null"));
    if (registry.name !== mailbox || registry.pid !== pid || !isAbsolute(registry.metadata.working_directory)) {
      throw new Error("registry mailbox, PID or working directory does not match");
    }
    const sessionKey = SESSION_KEYS.agentSessions(mailbox);
    if (await redis.scard(sessionKey) > LIMIT) throw new Error("mailbox session inventory exceeds limit");
    const ids = await redis.smembers(sessionKey);
    if (ids.length > LIMIT) throw new Error("mailbox session inventory exceeds limit");
    const live: string[] = [];
    for (const id of ids) {
      signal.throwIfAborted();
      if (await redis.exists(SESSION_KEYS.lease(id))) live.push(id);
    }
    if (live.length !== 1) throw new Error("mailbox does not have exactly one live session");
    const sessionId = live[0]!;
    const session = await redis.hgetall(SESSION_KEYS.session(sessionId));
    if (session.session_id !== sessionId || session.agent_name !== mailbox || session.shared !== "0" ||
        session.pid !== String(pid) || session.pidns !== process.nsPid) {
      throw new Error("live mailbox session does not match the exclusive pinned sidecar");
    }
    if (await redis.get(SESSION_KEYS.runtimeBinding(mailbox)) !== null) throw new Error("mailbox is already bound");
    return { cwd: resolve(registry.metadata.working_directory), sessionId, startTicks: process.startTicks,
      pidNamespace: process.nsPid };
  };
  const threadIds = async () => {
    const ids = new Set<string>();
    let cursor: string | null = null;
    const cursors = new Set<string>();
    do {
      signal.throwIfAborted();
      const page = parseLoadedListResult(await reads.rpc("thread/loaded/list",
        { limit: 32, ...(cursor === null ? {} : { cursor }) }, signal), 32);
      if (typeof page === "string") throw new Error(page);
      for (const id of page.ids) {
        if (ids.has(id) || !id) throw new Error("duplicate or invalid loaded thread ID");
        ids.add(id);
      }
      if (ids.size > LIMIT) throw new Error("loaded thread inventory exceeds limit");
      if (page.complete) return [...ids].sort();
      cursor = page.cursor;
      if (!cursor || cursors.has(cursor) || cursors.size >= LIMIT) throw new Error("loaded thread inventory is incomplete");
      cursors.add(cursor);
    } while (cursor !== null);
    throw new Error("loaded thread inventory is incomplete");
  };
  const threadStatus = async (threadId: string) => {
    const response = await reads.rpc("mcpServer/tool/call", {
      threadId, server: "gptqueue-shared", tool: "get_runtime_status", arguments: {},
    }, signal);
    if (response.isError) throw new Error("could not read exact-thread MCP runtime status");
    return statusSchema.parse(response.structuredContent);
  };

  const before = await owner();
  const initialIds = await threadIds();
  const matches: string[] = [];
  for (const threadId of initialIds) {
    signal.throwIfAborted();
    const response = await reads.rpc("thread/read", { threadId, includeTurns: false }, signal);
    const thread = threadSchema.parse(response.thread ?? response);
    if (thread.id !== threadId || !isAbsolute(thread.cwd)) throw new Error("thread identity or working directory disagrees");
    if (resolve(thread.cwd) !== before.cwd) continue;
    const status = await threadStatus(threadId);
    if (status.agent !== mailbox) continue;
    if (status.runtime !== null) throw new Error("thread's sidecar already reports a runtime binding");
    matches.push(threadId);
  }
  if (matches.length !== 1) throw new Error("expected exactly one loaded thread reporting the unbound mailbox");
  const threadId = matches[0]!;
  const rawMapping = await redis.get(SESSION_KEYS.runtimeMailbox("codex", threadId));
  if (rawMapping !== null) {
    const mapping = mappingSchema.parse(JSON.parse(rawMapping));
    if (mapping.agent !== mailbox || resolve(mapping.working_directory) !== before.cwd) {
      throw new Error("durable thread mapping names a different owner");
    }
  }
  const current = await threadStatus(threadId);
  if (current.agent !== mailbox || current.runtime !== null ||
      JSON.stringify(await threadIds()) !== JSON.stringify(initialIds) ||
      JSON.stringify(await owner()) !== JSON.stringify(before)) {
    throw new Error("sidecar ownership or loaded inventory changed during inspection");
  }
  signal.throwIfAborted();
  return { status: "mapped", thread_id: threadId, mailbox, pid, daemon_pid: reads.daemonPid,
    start_ticks: before.startTicks, pid_namespace: before.pidNamespace, working_directory: before.cwd,
    evidence: ["exact_thread_runtime_status", "unique_exclusive_live_mailbox_session", "pinned_daemon_child"] } as const;
};

export const inspectCodexSidecarMain = async (argv: readonly string[]): Promise<number> => {
  if (argv.includes("--help") || argv.includes("-h")) {
    process.stdout.write(`${USAGE}\n`);
    return 0;
  }
  const [pidArg, mailbox, redisFlag, redisUrl, socketFlag, socketArg, ...extra] = argv;
  const pid = Number(pidArg);
  if (!pidArg || !/^\d+$/.test(pidArg) || !Number.isSafeInteger(pid) || pid <= 0 || !mailbox ||
      mailbox.startsWith("--") || redisFlag !== "--redis-url" || !redisUrl || !explicitRedisEndpoint(redisUrl) ||
      (socketFlag !== undefined && (socketFlag !== "--socket" || !socketArg || !isAbsolute(socketArg))) || extra.length) {
    process.stderr.write(`${USAGE}\n`);
    return 2;
  }
  const socket = socketArg ?? defaultCodexSocketPath();
  const signal = AbortSignal.timeout(TIMEOUT_MS);
  const redis = new Redis(redisUrl, { connectTimeout: 2000, commandTimeout: 4000,
    maxRetriesPerRequest: 0, retryStrategy: () => null });
  redis.on("error", () => undefined);
  const client = new CodexSocketClient(socket, 4000);
  try {
    const daemon = await discoverCodexDaemon({ socketPath: socket, signal });
    const generation = await client.connectGeneration(signal);
    const result = await inspectCodexSidecar(pid, mailbox, {
      redis, daemonPid: daemon.pid,
      pin: (target, abortSignal) => readProcessPin("/proc", target, abortSignal),
      rpc: (method, params, abortSignal) => client.requestOnGeneration(method, params, abortSignal, generation),
    }, signal);
    await assertDaemonIdentity(daemon, { signal });
    process.stdout.write(`${JSON.stringify(result)}\n`);
    return 0;
  } catch (error) {
    process.stderr.write(`${JSON.stringify({ status: "refused", reason: error instanceof Error ? error.message : String(error) })}\n`);
    return 1;
  } finally {
    redis.disconnect();
    await client.close();
  }
};
