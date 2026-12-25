import { z } from "zod";
import type { Redis } from "ioredis";
import { setTimeout as delay } from "node:timers/promises";
import { isAbsolute } from "node:path";
import { CodexSocketClient } from "./codex-socket.js";
import { createHookLog, type HookBindingLog } from "./lifecycle-log.js";
import type { CodexRpcClient } from "./codex-runtime.js";
import { runCodexStop } from "./codex-stop-gate.js";
import { probeClient } from "../claude/inbox-probe.js";
import { checkResolvedRedisUrl } from "../core/redis-url.js";
import { SESSION_KEYS } from "../core/keys.js";
import { TurnStateStore } from "../core/turn-state.js";

const eventSchema = z.object({
  session_id: z.string().uuid(),
  cwd: z.string().refine(isAbsolute),
  hook_event_name: z.enum(["SessionStart", "UserPromptSubmit", "Stop"]),
  stop_hook_active: z.boolean().optional(),
  turn_id: z.string().optional(),
});
type CodexHookEvent = z.infer<typeof eventSchema>;

/**
 * A bound thread's new prompt starts a turn: record the agent as running. Best
 * effort. `at` is the prompt event's time, captured when the hook process
 * started and before binding (S2): this hook runs asynchronously, so it can
 * finish after the turn's Stop recorded idle, and a later timestamp here would
 * wrongly flip a finished turn back to running. `redisUrl` is the configured
 * sidecar URL; when neither it nor `client` is given the REDIS_URL/db 0
 * fallback applies (R1).
 */
export const recordRunning = async (event: CodexHookEvent, at: string, client?: Redis, redisUrl?: string): Promise<void> => {
  const redis = client ?? probeClient(redisUrl, { source: redisUrl ? "--redis-url" : "REDIS_URL" });
  try {
    const raw = await redis.get(SESSION_KEYS.runtimeMailbox("codex", event.session_id));
    const agent = raw === null ? null : (JSON.parse(raw) as { agent?: unknown }).agent;
    if (typeof agent !== "string" || agent.length === 0) return;
    await new TurnStateStore(redis).report(agent, {
      phase: "running", at, runtime: "codex", session_id: event.session_id, turn_id: event.turn_id ?? null,
    });
  } finally {
    if (client === undefined) redis.disconnect();
  }
};

export type HookBindingOutcome =
  | "ready" | "not_ready" | "legacy_connection_requires_reconnect"
  | "timeout" | "transport_error" | "awaiting_adoption";

// Classify without persisting paths, RPC payloads or exception messages.
const transportCause = (error: unknown): string => {
  switch ((error as NodeJS.ErrnoException | null)?.code) {
    case "ENOENT": return "socket_missing";
    case "ECONNREFUSED": return "connection_refused";
    case "EACCES": case "EPERM": return "permission_denied";
    case "ECONNRESET": case "EPIPE": return "disconnected";
  }
  if (!(error instanceof Error)) return "unknown_transport";
  if (error.message.startsWith("Codex RPC rejected:")) return "rpc_rejected";
  if (/handshake/iu.test(error.message)) return "handshake_failed";
  if (/timeout/iu.test(error.message)) return "rpc_timeout";
  if (error.message === "Codex app-server closed" || /disconnected/iu.test(error.message)) return "disconnected";
  return "unknown_transport";
};

/** A null logger keeps the binding path unchanged when diagnostics are disabled. */
const noopLog: HookBindingLog = { emit: () => undefined, close: async () => undefined };

/**
 * The daemon routes this call through the exact thread's own MCP connection.
 * Retries use capped exponential backoff and emit durable hook logs on the
 * first attempt, outcome transitions, and terminal outcomes (counting any
 * suppressed identical retries) with safe codes only. Logging failures never
 * interrupt binding.
 */
export const bindCodexHook = async (
  event: unknown, rpc: CodexRpcClient,
  options: Readonly<{
    server?: string; timeoutMs?: number; retryMs?: number; maxRetryMs?: number;
    onUnavailable?: (code: string) => void; log?: HookBindingLog;
  }> = {},
): Promise<boolean> => {
  const input = eventSchema.parse(event);
  const log = options.log ?? noopLog;
  const baseRetryMs = options.retryMs ?? 250;
  const maxRetryMs = Math.max(0, options.maxRetryMs ?? 5_000);
  const deadline = Date.now() + (options.timeoutMs ?? 30_000);
  const signal = AbortSignal.timeout(options.timeoutMs ?? 30_000);
  let attempt = 0;
  let outcome: HookBindingOutcome = "timeout";
  let lastLoggedOutcome: HookBindingOutcome | null = null;
  let suppressedRetries = 0;
  let cause: string | undefined;
  let lastCause: string | undefined;
  let requestTimedOut = false;
  const emitOutcome = (attemptNum: number, nextOutcome: HookBindingOutcome, terminal: boolean): void => {
    if (attemptNum === 1 || terminal || nextOutcome !== lastLoggedOutcome || cause !== lastCause) {
      if (attemptNum > 1 && (nextOutcome !== "timeout" || requestTimedOut)) {
        log.emit("hook_binding_attempt", { attempt: attemptNum });
      }
      log.emit("hook_binding_outcome", {
        attempt: attemptNum,
        outcome: nextOutcome,
        terminal,
        ...(cause ? { cause } : {}),
        ...(suppressedRetries > 0 ? { suppressed_retries: suppressedRetries } : {}),
      });
      lastLoggedOutcome = nextOutcome;
      lastCause = cause;
      suppressedRetries = 0;
    } else {
      suppressedRetries += 1;
    }
  };
  while (!signal.aborted) {
    if (Date.now() >= deadline) { outcome = "timeout"; break; }
    attempt += 1;
    if (attempt === 1) log.emit("hook_binding_attempt", { attempt });
    try {
      const result = await rpc.request("mcpServer/tool/call", {
        threadId: input.session_id, server: options.server ?? "gptqueue-shared", tool: "bind_runtime",
        arguments: { client: "codex", runtime_id: input.session_id, epoch: input.session_id, working_directory: input.cwd },
      }, signal);
      cause = undefined;
      const content = Array.isArray(result.content) ? result.content : [];
      if (result.isError && content.some(item => item?.type === "text" &&
          typeof item.text === "string" && /Tool bind_runtime not found/u.test(item.text))) {
        options.onUnavailable?.("legacy_connection_requires_reconnect");
        outcome = "legacy_connection_requires_reconnect";
        emitOutcome(attempt, outcome, true);
        return false;
      }
      const status = result.structuredContent as Record<string, unknown> | undefined;
      // Existing sidecars return a generic tool error for an adoption refusal.
      // Confirm the classified state on this thread before leaving retries to its binding supervisor.
      if (result.isError && typeof status?.error === "object" && status.error !== null &&
          String((status.error as Record<string, unknown>).message).startsWith("Continuity adoption refused (")) {
        const probe = await rpc.request("mcpServer/tool/call", {
          threadId: input.session_id, server: options.server ?? "gptqueue-shared", tool: "get_runtime_status", arguments: {},
        }, signal);
        const waiting = z.object({
          status: z.literal("ok"), readiness: z.literal("awaiting_adoption"), dispatcher: z.literal("off"),
          runtime: z.object({ client: z.literal("codex"), runtime_id: z.literal(input.session_id), epoch: z.literal(input.session_id) }),
          continuity: z.object({ reason: z.literal("source_busy") }),
        }).safeParse(probe.structuredContent);
        if (!probe.isError && waiting.success) {
          options.onUnavailable?.("awaiting_adoption");
          emitOutcome(attempt, "awaiting_adoption", true);
          return false;
        }
      }
      if (!result.isError && status?.activation_ready === true) {
        outcome = "ready";
        emitOutcome(attempt, outcome, true);
        return true;
      }
      outcome = "not_ready";
    } catch (error) {
      cause = signal.aborted ? "rpc_timeout" : transportCause(error);
      if (signal.aborted) { requestTimedOut = true; outcome = "timeout"; break; }
      outcome = "transport_error";
    }
    emitOutcome(attempt, outcome, false);
    const retryDelayMs = Math.min(maxRetryMs, baseRetryMs * 2 ** Math.min(attempt - 1, 10));
    await delay(retryDelayMs, undefined, { signal }).catch(() => undefined);
  }
  if (signal.aborted || Date.now() >= deadline) outcome = "timeout";
  if (outcome === "timeout" && !requestTimedOut) cause = undefined;
  emitOutcome(attempt, outcome, true);
  return false;
};

export const runCodexHook = async (options: Readonly<{ redisUrl?: string }> = {}): Promise<void> => {
  const startedAt = new Date().toISOString(); // the event's time, before any binding work (S2)
  let input = "";
  for await (const chunk of process.stdin) {
    input += String(chunk);
    if (Buffer.byteLength(input) > 65_536) throw new Error("Hook input exceeds size limit");
  }
  let parsed: CodexHookEvent | undefined;
  try {
    parsed = eventSchema.parse(JSON.parse(input));
  } catch {
    // Identity never parsed: log without echoing any raw payload.
    const log = createHookLog("codex", "unparsed", "invalid");
    log.emit("hook_binding_outcome", { outcome: "invalid_hook_input" });
    await log.close();
    throw new Error("invalid_hook_or_transport");
  }
  if (parsed.hook_event_name === "Stop") {
    // Synchronous, per turn, on every daemon thread: no binding work and no per-turn log file.
    // A hung Redis must not hold the turn: every command gives up after 3 s and the gate fails open.
    // Probe the configured sidecar URL (R1); without one the REDIS_URL/db 0 fallback applies.
    // A malformed URL fails the gate open (logged), never reaching ioredis's localhost fallback.
    const redisUrl = checkResolvedRedisUrl(options.redisUrl, process.env, "redis://127.0.0.1:6379/0");
    if (!redisUrl.ok) {
      console.error(`[gptqueue] ${JSON.stringify({ event: "redis_url_invalid", message: redisUrl.reason })}`);
      process.stdout.write("{}");
      return;
    }
    const redis = probeClient(redisUrl.url, { commandTimeoutMs: 3000 });
    try {
      process.stdout.write(await runCodexStop(parsed, redis));
    } finally {
      redis.disconnect();
    }
    return;
  }
  const log = createHookLog("codex", parsed.session_id, parsed.hook_event_name);
  const rpc = new CodexSocketClient();
  try {
    log.emit("hook_binding_started", {});
    let code = "codex_binding_unavailable";
    if (!await bindCodexHook(parsed, rpc, { onUnavailable: value => { code = value; }, log })) {
      log.emit("hook_exit", { code });
      if (code !== "awaiting_adoption") {
        console.error('[gptqueue] ' + JSON.stringify({ event: 'runtime_binding_failed', code }));
        process.exitCode = 1;
      }
    } else if (parsed.hook_event_name === "UserPromptSubmit") {
      await recordRunning(parsed, startedAt, undefined, options.redisUrl).catch(() => log.emit("turn_state_unrecorded", {}));
    }
  } finally {
    try { await rpc.close(); } finally { await log.close(); }
  }
};
