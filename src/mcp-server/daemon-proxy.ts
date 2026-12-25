/**
 * Daemon-mode stdio MCP server: a thin client with NO Redis connection.
 *
 * Opt-in via GPTQUEUE_DAEMON_URL. When set, `gptqueue-server` still speaks
 * MCP over stdio to its agent, but every tool call is forwarded over loopback
 * HTTP to a gptqueue daemon (src/transports/http.ts), which owns Redis. The
 * tools themselves run inside the daemon against a real RedisClient; this
 * process only proxies MCP.
 *
 * Design record: docs/DAEMON-SLICE-1.md
 *   - D1 (transport): reuse the daemon's existing Streamable HTTP MCP endpoint.
 *   - D2 (liveness):  the daemon tracks and expires client sessions; this
 *                     process holds no lease or heartbeat timer of its own.
 *   - D3 (unreachable): an explicitly selected daemon that cannot be reached
 *                     fails startup with a clear error. It NEVER falls back to
 *                     a direct Redis connection.
 *   - S1 (scope):     loopback only. A non-loopback URL is refused, and HTTP
 *                     redirects are never followed.
 */

import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";
import { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import { StdioServerTransport } from "@modelcontextprotocol/sdk/server/stdio.js";
import { VERSION } from "../version.js";
import type { JSONRPCMessage } from "@modelcontextprotocol/sdk/types.js";
import { GPTQUEUE_INSTRUCTIONS, TOOL_CATALOG, registerCatalogTool, type ToolCatalogEntry } from "../transports/setup-tools.js";
import { toJsonSchemaCompat } from "@modelcontextprotocol/sdk/server/zod-json-schema-compat.js";
import { resolveDaemonUrl } from "./daemon-mode.js";
import { isWorkerSession } from "../claude/worker-mode.js";
import {
  claudeRuntimeContinuity,
  isRetryableRegistrationError,
  registerClaudeAware,
  startClaudeSessionRecord,
  type ClaudeRecordHandle,
  type IdentitySource,
  type NameOrigin,
  type Registrar,
} from "../claude/mcp-record.js";
import { GptQueueError } from "./errors.js";
import {
  createClientIdentityChannel,
  IDENTITY_SUBSCRIBE_METHOD,
  type IdentityNotification,
} from "./identity-channel.js";
import { stableToolError } from "./tool-result.js";
import { runtimeIdentityArgument, type RuntimeIdentityArgument } from "../core/runtime-continuity.js";
import { CLAUDE_DIRECTORY_META_KEY, RUNTIME_IDENTITY_META_KEY, runtimeIdentitySchema } from "./tools/register-agent.js";

export { daemonModeFromEnv, resolveDaemonUrl, DAEMON_URL_ENV } from "./daemon-mode.js";

/* -------------------------------------------------------------------------
 * Deadline model for a forwarded tool call
 *
 * receive_message may block for up to RECEIVE_TIMEOUT_MAX_S seconds, or -- with
 * `timeout: 0` -- "until a message arrives", which is UNBOUNDED in time.
 *
 * The SDK client's request() always arms a finite setTimeout and offers no way
 * to disable it: an omitted `timeout` falls back to its 60 s default, and Node
 * clamps very large values to 1 ms. So an unbounded wait cannot be expressed
 * through request(). It is therefore forwarded BELOW request(), on the
 * transport, with no timer at all (see forwardUnbounded). A bounded call keeps
 * using request() with a deadline strictly longer than the tool's own bound, so
 * it can never cut off a healthy caller.
 *
 * A fixed cap on the unbounded case would silently end a healthy caller's wait,
 * so there is deliberately none. The unbounded wait ends on exactly one of:
 * the response arriving, the caller aborting (AbortSignal), this process
 * shutting down, or the transport closing/erroring (daemon gone).
 * ------------------------------------------------------------------------- */
export const RECEIVE_TIMEOUT_MAX_S = 60;
export const PROXY_REQUEST_TIMEOUT_MS = (RECEIVE_TIMEOUT_MAX_S + 30) * 1_000;

/** The one tool whose schema defines an unbounded wait, and the argument that selects it. */
export const isUnboundedWait = (name: string, args: Record<string, unknown>): boolean =>
  name === "receive_message" && args.timeout !== undefined && Number(args.timeout) === 0;

/**
 * One AbortSignal that fires when EITHER input fires (or has already fired).
 *
 * Uses the platform's native composition. The previous hand-rolled version added
 * one `abort` listener to each input per forwarded call and never removed them,
 * so the process-lifetime shutdown signal accumulated a listener per call (a
 * probe measured 100 retained listeners after 100 calls). AbortSignal.any uses
 * the spec's dependent-signal links, which are not user listeners and do not
 * accumulate on the long-lived input.
 */
export function chainSignals(a: AbortSignal, b: AbortSignal): AbortSignal {
  return AbortSignal.any([a, b]);
}

/**
 * The error every daemon-mode transport failure becomes: a coded, RETRYABLE
 * GptQueueError, rendered through stableToolError exactly like any other tool
 * error, so the agent sees {status:"error", error:{code:"DAEMON_UNAVAILABLE",
 * retryable:true, message}} -- never a bare "fetch failed" and never a
 * Redis error. Redis stays behind the daemon; there is no fallback.
 */
export function daemonUnavailableError(detail: string): GptQueueError {
  return new GptQueueError(
    "DAEMON_UNAVAILABLE",
    `gptqueue daemon unavailable (${detail}). Daemon mode does not fall back to a direct Redis ` +
      `connection; Redis stays behind the daemon. The call did not complete; retry once the daemon is reachable.`,
    { mode: "daemon" }
  );
}

/**
 * The daemon no longer recognises this proxy's session.
 *
 * A surviving proxy keeps its HTTP session id; after a daemon restart every
 * non-initialization call with it is answered 404. That is NOT the same as a
 * transient outage: the call may have been executed before the daemon died, so
 * it is never replayed. The caller is told to restart the proxy.
 */
export function daemonSessionExpiredError(): GptQueueError {
  return new GptQueueError(
    "DAEMON_SESSION_EXPIRED",
    "the daemon no longer recognises this proxy's session (the daemon probably restarted). " +
      "This proxy cannot continue on that session: restart gptqueue-server to reconnect. " +
      "The call was NOT retried because its outcome is unknown.",
    { mode: "daemon" }
  );
}

/** True when a forwarded failure means the daemon forgot this session (HTTP 404). */
export function isSessionExpiredError(error: unknown): boolean {
  const code = (error as { code?: unknown } | null)?.code;
  if (code === 404) return true;
  const message = error instanceof Error ? error.message : String(error);
  return /session expired or unknown/i.test(message);
}

/** Render a forwarded-call failure the way every gptqueue tool renders its errors. */
export function daemonFailureAsToolResult(error: unknown): ReturnType<typeof stableToolError> {
  if (isSessionExpiredError(error)) return stableToolError(daemonSessionExpiredError());
  if (error instanceof GptQueueError) return stableToolError(error);
  const detail = error instanceof Error ? error.message : String(error);
  return stableToolError(daemonUnavailableError(detail));
}

/**
 * Correlates raw JSON-RPC responses for calls forwarded below request().
 *
 * ID NAMESPACE. The SDK allocates numeric request ids per Client (0, 1, 2, ...)
 * within one MCP session. A raw call that also used numbers would share that
 * space, so two concurrent operations could receive each other's results -- for
 * a destructive receive, lost mail. Raw calls therefore use STRING ids with a
 * reserved prefix: JSON-RPC 2.0 and the SDK's RequestId (string | number) allow
 * them, and the SDK never allocates a string, so the namespaces are disjoint by
 * construction. Verified end-to-end: the daemon echoes a string id back
 * verbatim, concurrently with SDK numeric ids.
 *
 * CANCELLATION. Aborting a raw call does exactly what the SDK's request() does:
 * it drops the local handler, sends `notifications/cancelled` for that exact
 * requestId (the daemon aborts the tool, releasing a blocking receive), and
 * rejects. Listeners are removed on every exit path. Abort is never delayed by
 * an in-flight transport.send: the local promise is settled immediately and the
 * cancellation is queued.
 */
const RAW_ID_PREFIX = "gptqueue-raw:";

export interface RawResponseTap {
  /**
   * Consume a message if it is a raw reply. Returns true when it was ours, so
   * the caller does NOT pass it to the SDK: the SDK maps ids with Number(), so a
   * string id becomes NaN, misses every handler and triggers its
   * "unknown message ID" error -- which would look like a connection fault.
   */
  consume: (message: unknown) => boolean;
  /** Send a raw tools/call and await its response. No deadline. */
  call: (transport: { send: (message: JSONRPCMessage, options?: { relatedRequestId?: string | number; resumptionToken?: string; onresumptiontoken?: (t: string) => void }) => Promise<void> }, params: { name: string; arguments: Record<string, unknown> }, signal: AbortSignal) => Promise<unknown>;
  /** Fail every pending raw call (transport closed or errored). */
  failAll: (error: Error) => void;
}

interface PendingRaw {
  resolve: (v: unknown) => void;
  reject: (e: Error) => void;
  signal: AbortSignal;
  onAbort: () => void;
  settled: boolean;
}

export function createRawResponseTap(): RawResponseTap {
  const pending = new Map<string, PendingRaw>();
  let nextRawId = 1;
  /** Remove a pending entry and its listener exactly once. */
  const drop = (id: string): PendingRaw | undefined => {
    const entry = pending.get(id);
    if (!entry) return undefined;
    pending.delete(id);
    entry.signal.removeEventListener("abort", entry.onAbort);
    return entry;
  };
  /** Settle one entry once; a late or duplicate response is ignored. */
  const settle = (entry: PendingRaw | undefined, fn: (e: PendingRaw) => void) => {
    if (!entry || entry.settled) return;
    entry.settled = true;
    fn(entry);
  };
  return {
    consume: (message) => {
      if (typeof message !== "object" || message === null || !("id" in message)) return false;
      const id = (message as { id: unknown }).id;
      if (typeof id !== "string" || !id.startsWith(RAW_ID_PREFIX)) return false; // never touch SDK (numeric) responses
      const entry = drop(id);
      if (!entry) return true; // ours (already settled): still consume
      const m = message as { result?: unknown; error?: { code: number; message: string; data?: unknown } };
      if (m.error) {
        const err = new Error(m.error.message) as Error & { code: number; data?: unknown };
        err.code = m.error.code;
        err.data = m.error.data;
        settle(entry, (e) => e.reject(err));
      } else {
        settle(entry, (e) => e.resolve(m.result));
      }
      return true;
    },
    call: async (transport, params, signal) => {
      signal.throwIfAborted();
      const id = `${RAW_ID_PREFIX}${nextRawId++}`;
      const promise = new Promise<unknown>((resolve, reject) => {
        const onAbort = () => {
          // Mirror the SDK: drop the handler, tell the daemon, then reject.
          const entry = drop(id);
          if (!entry) return;
          void transport
            .send({ jsonrpc: "2.0", method: "notifications/cancelled", params: { requestId: id, reason: String(signal.reason ?? "aborted") } } as JSONRPCMessage)
            .catch(() => {});
          settle(entry, (e) => e.reject(signal.reason instanceof Error ? signal.reason : new Error(String(signal.reason))));
        };
        pending.set(id, { resolve, reject, signal, onAbort, settled: false });
        signal.addEventListener("abort", onAbort, { once: true });
      });
      // The send is awaited only to surface *its own* failure; an abort that
      // races it settles the promise immediately (onAbort does not wait here).
      try {
        await transport.send({ jsonrpc: "2.0", id, method: "tools/call", params } as JSONRPCMessage);
      } catch (error) {
        const entry = drop(id);
        settle(entry, (e) => e.reject(error instanceof Error ? error : new Error(String(error))));
      }
      return promise;
    },
    failAll: (error) => {
      // Snapshot the ids first: `drop` mutates the map, and iterating the live
      // key iterator while deleting would be unsafe.
      const ids = Array.from(pending.keys());
      for (const id of ids) {
        const entry = drop(id);
        settle(entry, (e) => e.reject(error));
      }
    },
  };
}

/** Write one structured event line to stderr (never stdout: that is the MCP channel). */
export function logDaemonEvent(event: string, fields: Record<string, unknown> = {}): void {
  process.stderr.write(`${JSON.stringify({ event, mode: "daemon", ...fields })}\n`);
}

/** True when the error looks like a failure to reach the daemon. */
export function isUnreachableError(error: unknown): boolean {
  const message = error instanceof Error ? error.message : String(error);
  return /fetch failed|ECONNREFUSED|ECONNRESET|ENOTFOUND|EAI_AGAIN|socket hang up|unexpected redirect|redirect/i.test(message);
}

/** The D3 error: names the daemon and the mode, states there is no fallback. */
export function unreachableDaemonError(url: URL, cause: unknown): Error {
  const detail = cause instanceof Error ? cause.message : String(cause);
  const error = new Error(
    `gptqueue daemon unreachable at ${url.origin} (GPTQUEUE_DAEMON_URL). ` +
      `Daemon mode does not fall back to a direct Redis connection; Redis stays behind the daemon. ` +
      `Start the daemon (gptqueue-http) or unset GPTQUEUE_DAEMON_URL for direct mode. Cause: ${detail}`
  );
  error.name = "GPTQueueDaemonUnreachable";
  return error;
}

/**
 * Build (but do not connect) the loopback-only client transport for a daemon URL.
 * `redirect: "error"` turns any redirect into a hard failure, so nothing can
 * move the daemon hop off loopback (S1).
 */
export function createDaemonTransport(url: URL): StreamableHTTPClientTransport {
  return new StreamableHTTPClientTransport(url, {
    requestInit: { redirect: "error" },
  });
}

export interface DaemonConnection {
  client: Client;
  transport: StreamableHTTPClientTransport;
  /** Raw forwarder for unbounded calls (installed before connect, so it survives the SDK's chaining). */
  tap: RawResponseTap;
}

/** Connect to the daemon and perform the MCP handshake. Throws if unreachable. */
export async function connectToDaemon(url: URL, identity?: IdentityTracker): Promise<DaemonConnection> {
  const client = new Client({ name: "gptqueue-stdio-thin", version: VERSION });
  const transport = createDaemonTransport(url);
  const tap = createRawResponseTap();
  try {
    await client.connect(transport);
  } catch (error) {
    throw unreachableDaemonError(url, error);
  }
  // Wrap AFTER connect: transport.onmessage is then the SDK's own dispatcher.
  // A raw reply is consumed here and never reaches it, so a successful raw
  // response cannot surface as the SDK's "unknown message ID" error (which the
  // proxy would otherwise treat as transport loss and use to fail peers).
  const sdkOnMessage = transport.onmessage;
  transport.onmessage = (message: JSONRPCMessage) => {
    if (tap.consume(message)) return;
    sdkOnMessage?.(message);
  };
  if (identity) {
    // Private opt-in channel: the daemon relays this session's REAL identity
    // transitions (register / rebind / adopt / close / unregister) as MCP
    // notifications. No tool is added and no tool-result shape changes, so an
    // agent never sees internal metadata.
    const channel = createClientIdentityChannel(client as never);
    channel.onIdentity((notification) => identity.apply(notification));
    await (client.notification as unknown as (n: { method: string; params: Record<string, never> }) => Promise<void>)({
      method: IDENTITY_SUBSCRIBE_METHOD,
      params: {},
    });
  }
  return { client, transport, tap };
}

/** Recursively key-sorted JSON: two schemas differing only in key order are equal. */
export function canonicalJson(value: unknown): string {
  if (Array.isArray(value)) return `[${value.map(canonicalJson).join(",")}]`;
  if (value !== null && typeof value === "object") {
    const entries = Object.entries(value as Record<string, unknown>).sort(([a], [b]) => a.localeCompare(b));
    return `{${entries.map(([k, v]) => `${JSON.stringify(k)}:${canonicalJson(v)}`).join(",")}}`;
  }
  return JSON.stringify(value ?? null);
}

/**
 * The wire-visible shape of an input schema: its type, its sorted required
 * list, and each property's own schema. Envelope details that differ only by
 * how a schema was produced (`$schema`, `additionalProperties`, key order) are
 * not wire semantics, so they are excluded deliberately -- comparing them made
 * every tool look mismatched while comparing nothing would miss a real change.
 */
export function schemaFingerprint(schema: unknown): string {
  const s = (schema ?? {}) as { type?: unknown; required?: unknown; properties?: Record<string, unknown> };
  const properties = Object.fromEntries(
    Object.keys(s.properties ?? {}).sort().map((key) => [key, (s.properties ?? {})[key]])
  );
  const required = Array.isArray(s.required) ? [...(s.required as unknown[])].sort() : [];
  return canonicalJson({ type: s.type ?? "object", required, properties });
}

/** The daemon's advertised tool catalog over MCP (all pages), with wire schemas. */
export async function fetchDaemonCatalog(client: Client): Promise<{ name: string; inputSchema?: unknown }[]> {
  const tools: { name: string; inputSchema?: unknown }[] = [];
  let cursor: string | undefined;
  do {
    const page = await client.listTools(cursor ? { cursor } : undefined);
    tools.push(...page.tools.map((t) => ({ name: t.name, inputSchema: t.inputSchema })));
    cursor = page.nextCursor;
  } while (cursor);
  return tools;
}

/**
 * Differences between this build's catalog and the daemon's, by NAME and by
 * WIRE-VISIBLE INPUT SCHEMA.
 *
 * Comparing names alone let a daemon whose same-named tool takes a different
 * input pass startup, after which the proxy advertises the LOCAL schema while
 * the daemon validates the remote one. The comparison is on the canonical JSON
 * of each schema, so a changed property, type or required list is caught.
 */
export function catalogDifferences(
  remote: readonly { name: string; inputSchema?: unknown }[],
  local: readonly ToolCatalogEntry[] = TOOL_CATALOG
): string[] {
  const remoteByName = new Map(remote.map((tool) => [tool.name, tool]));
  const differences: string[] = [];
  for (const entry of local) {
    const found = remoteByName.get(entry.name);
    if (!found) {
      differences.push(`missing on daemon: ${entry.name}`);
      continue;
    }
    if (schemaFingerprint(toJsonSchemaCompat(entry.schema)) !== schemaFingerprint(found.inputSchema)) {
      differences.push(`schema mismatch: ${entry.name}`);
    }
  }
  const localNames = new Set(local.map((entry) => entry.name));
  for (const tool of remote) if (!localNames.has(tool.name)) differences.push(`extra on daemon: ${tool.name}`);
  return differences;
}

/**
 * Register every catalog tool as a forwarder. Names, descriptions, schemas and
 * annotations come from TOOL_CATALOG -- the SAME source the daemon registers
 * from -- so the stdio catalog is equivalent by construction, not by copy.
 * The proxy does not re-validate or transform arguments: the daemon does.
 * One deliberate addition: register_agent carries the local runtime identity in
 * request `_meta` (runtimeIdentityMeta); its arguments are still forwarded as-is.
 */
export type ToolForwarder = (name: string, args: Record<string, unknown>, callerSignal: AbortSignal) => Promise<unknown>;
export function registerProxiedTools(server: McpServer, forward: ToolForwarder): void {
  for (const entry of TOOL_CATALOG) {
    // `extra.signal` is the agent's cancellation (client cancelled the call, or
    // its stdio session ended). It MUST reach the forwarder so an in-flight call
    // -- above all a blocking receive_message -- is released, never orphaned.
    registerCatalogTool(server, entry, async (args, extra) => (await forward(entry.name, args, extra.signal)) as never);
  }
}

/**
 * ID-5 in daemon mode: the daemon cannot see the Claude session or process
 * this thin client runs under, so the thin client sends it on every
 * register_agent call as request `_meta` (RUNTIME_IDENTITY_META_KEY), a
 * private host channel that is not part of the model-visible schema. The
 * daemon adopts it as host-declared -- the same identity direct mode declares
 * (claudeRuntimeContinuity), so continuity also holds across a switch between
 * direct and daemon mode -- and, as in direct mode, it wins over a
 * model-supplied `runtime_identity`. Undefined for every other tool and when
 * this client knows no runtime.
 */
export function runtimeIdentityMeta(name: string, runtime: RuntimeIdentityArgument | null, claudeDirectory?: string): Record<string, unknown> | undefined {
  if (name !== "register_agent") return undefined;
  if (runtime) return { [RUNTIME_IDENTITY_META_KEY]: runtime };
  return claudeDirectory ? { [CLAUDE_DIRECTORY_META_KEY]: claudeDirectory } : undefined;
}

/**
 * The runtime identity this thin client declares, or null: worker sessions
 * and non-Claude hosts declare none, and a value the daemon would not accept
 * (an over-long or non-ASCII CLAUDE_SESSION_ID, a working directory with
 * control characters) is dropped and logged rather than sent, so it can never
 * make the daemon refuse startup registration.
 */
export function localRuntimeIdentity(argv: readonly string[], env: NodeJS.ProcessEnv, cwd: string = process.cwd()): RuntimeIdentityArgument | null {
  if (!argv[2] && isWorkerSession(env)) return null;
  const identity = claudeRuntimeContinuity(env, cwd);
  if (!identity) return null;
  const parsed = runtimeIdentitySchema.safeParse(runtimeIdentityArgument(identity));
  if (parsed.success) return runtimeIdentityArgument(identity);
  logDaemonEvent("runtime_identity_dropped", { reason: parsed.error.issues.map((issue) => issue.path.join(".")).join(",") });
  return null;
}

/**
 * The name to auto-register at startup, with EXACTLY the rule direct mode uses
 * (src/mcp-server/stdio.ts): a name given as the first CLI argument is an
 * explicit choice and always wins; otherwise GPTQ_AGENT_NAME is used unless
 * this is a headless worker session, which is never auto-registered from its
 * inherited environment. null means start unregistered.
 */
export function startupRegistrationName(argv: readonly string[], env: NodeJS.ProcessEnv): string | null {
  const workerSession = !argv[2] && isWorkerSession(env);
  return argv[2] || (workerSession ? null : env.GPTQ_AGENT_NAME) || null;
}

/**
 * A daemon tool error (isError result) as a throwable carrying `code` and
 * `details`, so the shared Claude-aware registration helper can classify it
 * exactly as it classifies a direct-Redis GptQueueError (isNameHeld reads
 * `code`; the held-name wait reads `details.holder_liveness_verifiable` and
 * `details.holder_lease_ttl_ms`).
 */
export function daemonToolError(body: unknown): Error & { code?: string; details?: Record<string, unknown> } {
  const payload = body as { error?: { code?: string; message?: string; details?: Record<string, unknown> } } | null;
  const err = new Error(payload?.error?.message ?? "daemon tool error") as Error & { code?: string; details?: Record<string, unknown> };
  if (payload?.error?.code) err.code = payload.error.code;
  if (payload?.error?.details) err.details = payload.error.details;
  return err;
}

/** Parse the single text part every gptqueue tool returns. */
function toolBody(result: { content?: { text?: string }[] }): unknown {
  try { return JSON.parse(result.content?.[0]?.text ?? "null"); } catch { return null; }
}

/**
 * The registration surface the shared Claude-aware helper drives, backed by the
 * daemon's register_agent tool instead of a local RedisClient.
 *
 * `shared` mirrors direct mode: register_agent takes `shared: true`, defaulting
 * to GPTQ_AGENT_SHARED=1, so a shared-name startup succeeds where an exclusive
 * one would fail AGENT_NAME_HELD.
 */
export function createDaemonRegistrar(
  client: Client,
  env: NodeJS.ProcessEnv,
  runtime: RuntimeIdentityArgument | null = null
): Registrar {
  const shared = env.GPTQ_AGENT_SHARED === "1";
  return {
    async register(role: string, name: string): Promise<{ name: string; session_id: string }> {
      const _meta = runtimeIdentityMeta("register_agent", runtime, env.GPTQ_CLAUDE_SESSION_RECORD === "1" ? process.cwd() : undefined);
      const result = (await client.callTool(
        { name: "register_agent", arguments: { name, role, description: "", ...(shared ? { shared: true } : {}) }, ...(_meta ? { _meta } : {}) },
        undefined,
        { timeout: PROXY_REQUEST_TIMEOUT_MS }
      )) as { isError?: boolean; content?: { text?: string }[] };
      const body = toolBody(result);
      if (result.isError === true) throw daemonToolError(body);
      const parsed = body as { name?: string; session_id?: string } | null;
      if (!parsed?.name || !parsed?.session_id) {
        throw new Error(`register_agent returned an unexpected payload: ${JSON.stringify(body).slice(0, 200)}`);
      }
      return { name: parsed.name, session_id: parsed.session_id };
    },
  };
}

/**
 * Identity this thin client knows it holds, tracked from supported tool
 * outputs only (register_agent returns {name, session_id}; close_session ends it;
 * a claim reports the actor_id in effect after a borrow). It satisfies
 * `IdentitySource`, so the existing Claude session-record publisher works
 * unchanged -- that publisher is a local filesystem writer and needs no Redis.
 */
export interface IdentityTracker extends IdentitySource {
  set(name: string | null, sessionId: string | null): void;
  /**
   * Apply an authoritative transition relayed by the daemon. `generation` is
   * monotonic per session, so an out-of-order or duplicate notification is
   * ignored rather than reviving a stale identity.
   */
  apply(notification: IdentityNotification): void;
}
export function createIdentityTracker(): IdentityTracker {
  let name: string | null = null;
  let sessionId: string | null = null;
  let generation = -1;
  const observers: Array<(name: string | null, sessionId: string | null) => void> = [];
  const identitySet = (nextName: string | null, nextSessionId: string | null) => {
    if (nextName === name && nextSessionId === sessionId) return;
    name = nextName;
    sessionId = nextSessionId;
    for (const observer of observers) { try { observer(name, sessionId); } catch { /* advisory */ } }
  };
  return {
    get agentName() { return name; },
    get sessionId() { return sessionId; },
    onIdentityChange(observer) { observers.push(observer); },
    set: identitySet,
    apply(notification) {
      if (notification.generation <= generation) return; // stale or duplicate
      generation = notification.generation;
      identitySet(notification.name, notification.session_id);
    },
  };
}

/**
 * Explicitly end the daemon-side MCP session with DELETE /mcp.
 *
 * The SDK client's close() does NOT send this (it only aborts locally), so
 * without this call the daemon would learn of a graceful shutdown only when
 * its disconnect sweep notices the missing stream -- leaving the session, its
 * agent identity and its Redis connections alive for that long. Sending DELETE
 * here makes a graceful close release everything immediately, which is direct
 * mode's contract ("take the name back at once"). Never follows a redirect
 * (loopback only) and is bounded so it can never block exit.
 */
export async function endDaemonSession(url: URL, sessionId: string, timeoutMs = 1_000): Promise<boolean> {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeoutMs);
  timer.unref();
  try {
    const response = await fetch(url, {
      method: "DELETE",
      headers: { "mcp-session-id": sessionId, "mcp-protocol-version": "2025-06-18" },
      signal: controller.signal,
      redirect: "error",
    });
    return response.ok;
  } catch {
    return false;
  } finally {
    clearTimeout(timer);
  }
}

/**
 * Run `attempt` with a BOUNDED retry over transient failures.
 *
 * Direct mode retries registration in the background after it has already
 * answered initialize; this process must finish startup before it can serve, so
 * its retry is bounded: a transient blip is retried with capped backoff, and a
 * persistent failure ends startup with the last error rather than hanging. A
 * non-retryable failure (a held name, a mismatched catalog) throws at once.
 *
 * `alreadyDone` is the duplicate guard: if an earlier attempt actually succeeded
 * but its reply was lost, it reports that result, so a retry never creates a
 * second registration for the same name.
 */
export async function withBoundedRetry<T>(
  attempt: () => Promise<T>,
  options: {
    attempts: number;
    baseMs: number;
    maxMs: number;
    isRetryable: (error: unknown) => boolean;
    alreadyDone?: () => T | null;
    onRetry?: (error: unknown, attempt: number, delayMs: number) => void;
    sleep?: (ms: number) => Promise<void>;
  }
): Promise<T> {
  const sleep = options.sleep ?? ((ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms)));
  let lastError: unknown = null;
  for (let n = 1; n <= options.attempts; n += 1) {
    const done = options.alreadyDone?.();
    if (done !== undefined && done !== null) return done;
    try {
      return await attempt();
    } catch (error) {
      lastError = error;
      if (!options.isRetryable(error) || n === options.attempts) throw error;
      const delayMs = Math.min(options.maxMs, options.baseMs * 2 ** (n - 1));
      options.onRetry?.(error, n, delayMs);
      await sleep(delayMs);
    }
  }
  throw lastError ?? new Error("retry loop exhausted without an attempt");
}

/**
 * The registration this client ALREADY holds, if any.
 *
 * Startup registration only runs while the connection is unregistered, so a
 * non-null relayed identity means an earlier attempt succeeded and only its reply
 * was lost. Deliberately NAME-AGNOSTIC: registerClaudeAware may legitimately land
 * on a FALLBACK name (the requested name was held), and re-running it under the
 * requested name would create a second, orphaned registration.
 */
export function alreadyRegisteredIdentity(identity: {
  agentName: string | null;
  sessionId: string | null;
}): { name: string; session_id: string; origin: NameOrigin } | null {
  const name = identity.agentName;
  if (name === null) return null;
  return { name, session_id: identity.sessionId ?? "", origin: "requested" };
}

/**
 * Run the stdio server in daemon mode. Returns once the stdio transport is
 * connected; the process then stays alive until the agent goes away (stdin end,
 * SIGINT/SIGTERM, or transport close), at which point shutdown() runs and the
 * process exits. Callers must not treat a resolved promise as "the session has
 * ended".
 */
export async function startStdioServerInDaemonMode(
  url: URL,
  options: { argv?: readonly string[]; env?: NodeJS.ProcessEnv } = {}
): Promise<void> {
  logDaemonEvent("daemon_mode_starting", { daemon: `${url.origin}${url.pathname}` });

  // Identity is tracked from the daemon's own transitions, so create it first.
  const argv = options.argv ?? process.argv;
  const env = options.env ?? process.env;
  const identity = createIdentityTracker();

  // D3: fail startup clearly when the daemon is unreachable. No Redis fallback.
  const { client, transport, tap } = await connectToDaemon(url, identity);

  // Catalog equivalence, checked against the live daemon rather than assumed.
  const remote = await fetchDaemonCatalog(client);
  const differences = catalogDifferences(remote);
  if (differences.length > 0) {
    throw new Error(
      `gptqueue daemon at ${url.origin} presents an incompatible tool catalog than this client ` +
        `(${differences.join("; ")}). Refusing to proxy a mismatched catalog; use a matching daemon build.`
    );
  }
  logDaemonEvent("daemon_connected", { tools: remote.length, daemon_version: client.getServerVersion()?.version ?? null });

  // Automatic registration at startup, matching direct mode's observable
  // contract (see startupRegistrationName). Registered THROUGH the daemon, so
  // the identity lives in the daemon session this process owns. A final failure
  // is a clean non-zero exit, as in direct mode -- never a silent unregistered start.
  const initialName = startupRegistrationName(argv, env);

  // Claude session record: a LOCAL filesystem publisher for hooks, driven by an
  // IdentitySource. It needs no Redis, so the thin client maintains it exactly
  // as direct mode does (published on register, on rebind via a borrowed
  // session, and on close).
  const workerSession = !argv[2] && isWorkerSession(env);
  const claudeRecord: ClaudeRecordHandle | null = workerSession ? null : startClaudeSessionRecord(identity, env);
  // ID-5: the Claude runtime this process speaks for, supplied on every registration.
  const runtime = localRuntimeIdentity(argv, env);

  if (initialName) {
    const registrar = createDaemonRegistrar(client, env, runtime);
    // Startup registration retries TRANSIENT failures with capped backoff, as
    // direct mode does, instead of dying on the first blip. It is BOUNDED here
    // (direct mode retries in the background after answering initialize, while
    // this process has to finish startup before it can serve), so an
    // unreachable daemon still fails clearly and promptly rather than hanging.
    try {
      const registration = await withBoundedRetry(
        () => registerClaudeAware(registrar, initialName, env, undefined, (origin: NameOrigin) => claudeRecord?.setOrigin(origin)),
        {
          attempts: 5,
          baseMs: 250,
          maxMs: 4_000,
          isRetryable: isRetryableRegistrationError,
          // Duplicate guard: an earlier attempt may have registered server-side
          // while its reply was lost; the relayed identity tells us.
          alreadyDone: () => alreadyRegisteredIdentity(identity),
          onRetry: (error, n, delayMs) => logDaemonEvent("startup_registration_retry", {
            name: initialName,
            attempt: n,
            delay_ms: delayMs,
            message: (error as Error).message.slice(0, 300),
          }),
        }
      );
      identity.set(registration.name, registration.session_id);
      logDaemonEvent("startup_registered", { name: registration.name, origin: registration.origin });
    } catch (error) {
      // Same documented event as direct mode: the specific registration failure,
      // with its code, before the outer daemon-mode failure is logged.
      logDaemonEvent("startup_registration_failed", {
        name: initialName,
        code: (error as { code?: string }).code ?? null,
        message: (error as Error).message.slice(0, 500),
      });
      throw error;
    }
  }

  // Set once the daemon reports that it no longer knows this session.
  let sessionLost = false;
  // Own shutdown signal: every in-flight forwarded call is released on shutdown.
  const shutdownController = new AbortController();

  const server = new McpServer({ name: "gptqueue", version: VERSION }, { instructions: GPTQUEUE_INSTRUCTIONS });
  registerProxiedTools(server, async (name, args, callerSignal) => {
    if (sessionLost) return daemonFailureAsToolResult(daemonSessionExpiredError());
    // Forward verbatim; register_agent also carries the local runtime identity
    // in _meta (runtimeIdentityMeta). Tool errors (isError) are results, not
    // exceptions, and pass through unchanged so the agent sees exactly what
    // direct mode returns.
    const signal = chainSignals(callerSignal, shutdownController.signal);
    const _meta = runtimeIdentityMeta(name, runtime, !workerSession && env.GPTQ_CLAUDE_SESSION_RECORD === "1" ? process.cwd() : undefined);
    // The daemon owns channel_declared logging; forward the original args
    // unchanged so that it remains the single emitter.
    try {
      const result = isUnboundedWait(name, args)
        // timeout: 0 -- no deadline. Ends on arrival, caller abort, shutdown, or
        // transport loss (the handlers installed below fail the pending call).
        ? await tap.call(transport, { name, arguments: args }, signal)
        : await client.callTool({ name, arguments: args, ...(_meta ? { _meta } : {}) }, undefined, { signal, timeout: PROXY_REQUEST_TIMEOUT_MS });
      return result;
    } catch (error) {
      // A failed hop to the daemon. The caller's own cancellation and our
      // shutdown are the two legitimate non-failures: let them through as-is.
      if (callerSignal.aborted) throw error;
      if (shutdownController.signal.aborted) throw error;
      if (isSessionExpiredError(error)) {
        // The session is gone for good; remember it so later calls fail fast
        // with the same instruction instead of re-sending doomed requests.
        sessionLost = true;
        logDaemonEvent("daemon_session_expired", { message: (error as Error).message.slice(0, 300) });
        return daemonFailureAsToolResult(error);
      }
      // Everything else is daemon unavailability: surface it as a coded,
      // retryable tool error in the standard shape -- never a bare transport
      // message, never a Redis error, and never a fallback.
      return daemonFailureAsToolResult(error);
    }
  });

  // Transport loss mid-call: surface ONE clear error to every pending
  // unbounded call. (Bounded calls are rejected by the SDK itself on close.)
  const onTransportLost = (detail: string) => tap.failAll(daemonUnavailableError(detail));
  const chainedOnClose = transport.onclose;
  transport.onclose = () => { onTransportLost("connection closed"); chainedOnClose?.(); };
  const chainedOnError = transport.onerror;
  transport.onerror = (error) => { onTransportLost(error instanceof Error ? error.message : String(error)); chainedOnError?.(error); };

  let shuttingDown = false;
  async function shutdown(): Promise<void> {
    if (shuttingDown) return;
    shuttingDown = true;
    // Remove the local Claude session record first, exactly as direct mode does.
    claudeRecord?.remove();
    // Release every in-flight forwarded call first.
    shutdownController.abort(new Error("gptqueue daemon mode: shutting down"));
    // NOTE: no automatic close_session here. The daemon owns cleanup and scopes
    // it to registrations it actually holds (releaseOwnedRegistration on
    // transport close): closing blindly from the proxy could tear down a
    // session this client merely resumed rather than created. An agent that
    // wants the baseline explicit-close behaviour still calls close_session
    // itself, which is proxied unchanged.
    // End the daemon session explicitly: the SDK client's close() aborts
    // locally and never sends DELETE, so without this the daemon would hold the
    // session (and its Redis connections) until its disconnect sweep ran.
    const sid = transport.sessionId;
    if (sid) await endDaemonSession(url, sid);
    await client.close().catch(() => {});
    logDaemonEvent("daemon_mode_stopped");
    process.exit(0);
  }
  process.on("SIGINT", shutdown);
  process.on("SIGTERM", shutdown);
  process.stdin.on("end", shutdown);
  process.stdin.on("close", shutdown);

  const stdio = new StdioServerTransport();
  await server.connect(stdio);
  server.server.onclose = () => void shutdown();
}
