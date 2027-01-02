#!/usr/bin/env node

/**
 * Streamable HTTP transport for gptqueue.
 *
 * Starts an Express server with the MCP Streamable HTTP transport.
 * Each HTTP client gets its own MCP session and transport instance.
 * This replaces the need for supergateway or other stdio bridges.
 *
 * Usage:
 *   gptqueue-http [--port <port>]
 *   gptqueue-http --help | -h | --version
 *
 * `--help` / `-h` and `--version` are answered and the process exits 0 before
 * any listener binds or any Redis connection is made, so they are safe to run
 * without Redis or a free port. Argument handling is otherwise unchanged:
 * every other argument is ignored exactly as before. See ./http-args.ts.
 */

import { createHash, randomUUID, timingSafeEqual } from "node:crypto";
import { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import { StreamableHTTPServerTransport } from "@modelcontextprotocol/sdk/server/streamableHttp.js";
import { createMcpExpressApp } from "@modelcontextprotocol/sdk/server/express.js";
import { isInitializeRequest } from "@modelcontextprotocol/sdk/types.js";
import { RedisClient } from "../mcp-server/redis-client.js";
import { GPTQUEUE_INSTRUCTIONS, registerTools } from "./setup-tools.js";
import { VERSION } from "../version.js";
import { HTTP_USAGE, parseHttpArgs } from "./http-args.js";
import { sessionTag as sessionLogTag } from "../core/session-tag.js";
import { createServerIdentityChannel } from "../mcp-server/identity-channel.js";
import { observeResponseCommit, SessionActivityTracker } from "./session-activity.js";
import { checkResolvedRedisUrl } from "../core/redis-url.js";

/** A session id is a bearer credential: logs carry only a short, non-reversible tag. */
export { sessionLogTag };

/**
 * Resolve the command line: print help/version (exit 0) or return the run
 * config. Runs before any environment variable is consulted or a listener
 * binds, so help and version need no Redis and no free port.
 */
function resolveArgs(
  argv: readonly string[],
  envPort: string | undefined
): { kind: "run"; port: number } | never {
  const parsed = parseHttpArgs(argv, envPort);
  if (parsed.kind === "help") {
    process.stdout.write(HTTP_USAGE);
    process.exit(0);
  }
  if (parsed.kind === "version") {
    process.stdout.write(`${VERSION}\n`);
    process.exit(0);
  }
  return parsed;
}

// ---------------------------------------------------------------------------
// Bind host + token auth (security boundary)
//
// Local single-host deployments bind the loopback interface by default. A
// non-loopback bind is only allowed when a shared Bearer token has been
// configured; otherwise the server REFUSES to start, because exposing an
// unauthenticated MCP surface to every reachable host is unsafe.
// ---------------------------------------------------------------------------
const { port } = resolveArgs(process.argv.slice(2), process.env.GPTQ_HTTP_PORT);

/** Host to bind. Defaults to loopback unless GPTQUEUE_HOST is provided. */
function resolveHost(): string {
  return process.env.GPTQUEUE_HOST || "127.0.0.1";
}

/** True when the host is a loopback address so token auth is optional. */
function isLoopbackHost(host: string): boolean {
  return host === "127.0.0.1" || host === "localhost" || host === "::1";
}

const httpToken = process.env.GPTQUEUE_HTTP_TOKEN || "";
const tokenActive = httpToken.length > 0;
const host = resolveHost();

if (!isLoopbackHost(host) && !tokenActive) {
  console.error(
    `[gptqueue-http] REFUSING TO START: binding to non-loopback host "${host}" ` +
      `requires GPTQUEUE_HTTP_TOKEN to be set, but it is unset or empty. ` +
      `Exposing an unauthenticated MCP server to a non-loopback address lets any ` +
      `reachable host call every tool. Set GPTQUEUE_HTTP_TOKEN to a shared secret ` +
      `to bind non-loopback, or leave GPTQUEUE_HOST unset to bind 127.0.0.1.`
  );
  process.exit(1);
}

// Validate REDIS_URL once at startup: sessions build their RedisClient lazily,
// and ioredis would silently connect a malformed URL to localhost:6379.
const startupRedisUrl = checkResolvedRedisUrl(undefined, process.env, "redis://127.0.0.1:6379");
if (!startupRedisUrl.ok) {
  console.error(`[gptqueue-http] REFUSING TO START: ${startupRedisUrl.reason}`);
  process.exit(1);
}

/** Constant-time token comparison (timing-safe regardless of length). */
function tokenMatches(expected: string, provided: string): boolean {
  const a = createHash("sha256").update(expected).digest();
  const b = createHash("sha256").update(provided).digest();
  return timingSafeEqual(a, b);
}

/** Extract the `Bearer <token>` value from an Authorization header, or null. */
function extractBearerToken(req: {
  headers: { authorization?: string };
}): string | null {
  const auth = req.headers.authorization;
  if (!auth) return null;
  const m = /^Bearer\s+(.+)$/i.exec(auth);
  const captured = m?.[1];
  return typeof captured === "string" && captured.length > 0
    ? captured.trim()
    : null;
}

const LOOPBACK_HOST_HEADER_RE = /^(?:127\.0\.0\.1|localhost|\[::1\])(?::\d{1,5})?$/i;
const LOOPBACK_ORIGIN_RE = /^https?:\/\/(?:127\.0\.0\.1|localhost|\[::1\])(?::\d{1,5})?$/i;

const app = createMcpExpressApp();

// Defend loopback MCP endpoints against browser DNS-rebinding and cross-origin
// simple-POST SSRF (for example text/plain <form> posts from an untrusted tab).
app.use("/mcp", (req: unknown, res: unknown, next: unknown) => {
  const reqTyped = req as {
    method?: string;
    headers: { host?: string; origin?: string; "content-type"?: string };
  };
  const resTyped = res as { status: (s: number) => { json: (b: unknown) => void } };
  const nextTyped = next as () => void;

  if (isLoopbackHost(host) && reqTyped.headers.host && !LOOPBACK_HOST_HEADER_RE.test(reqTyped.headers.host)) {
    resTyped.status(403).json({
      jsonrpc: "2.0",
      id: null,
      error: { code: -32002, message: "Forbidden: invalid Host header for loopback server" },
    });
    return;
  }
  if (reqTyped.headers.origin && !LOOPBACK_ORIGIN_RE.test(reqTyped.headers.origin)) {
    resTyped.status(403).json({
      jsonrpc: "2.0",
      id: null,
      error: { code: -32002, message: "Forbidden: cross-origin browser request rejected" },
    });
    return;
  }
  if (reqTyped.method === "POST") {
    const ct = (reqTyped.headers["content-type"] ?? "").toLowerCase();
    if (!ct.includes("application/json")) {
      resTyped.status(415).json({
        jsonrpc: "2.0",
        id: null,
        error: { code: -32002, message: "Unsupported Media Type: POST /mcp requires application/json" },
      });
      return;
    }
  }
  nextTyped();
});

// Gate every /mcp request behind the token when it is configured. `/health` is
// intentionally excluded so process managers can still liveness-check the
// server without a credential. Failures never reach tool execution.
if (tokenActive) {
  app.use("/mcp", (req: unknown, res: unknown, next: unknown) => {
    const reqTyped = req as { headers: { authorization?: string } };
    const resTyped = res as {
      status: (s: number) => { json: (b: unknown) => void };
    };
    const nextTyped = next as () => void;
    const provided = extractBearerToken(reqTyped);
    if (provided !== null && tokenMatches(httpToken, provided)) {
      nextTyped();
      return;
    }
    resTyped.status(401).json({
      jsonrpc: "2.0",
      id: null,
      error: {
        code: -32001,
        message: "Unauthorized: missing or invalid Bearer token",
      },
    });
  });
}

// Store transports by session ID
// A Map, not an object literal: session ids come from a client header, and a
// lookup like `constructor` must not resolve to an inherited property.
const transports = new Map<string, StreamableHTTPServerTransport>();

/** In-flight session teardowns (owned-registration release, then Redis shutdown). */
const pendingTeardowns = new Set<Promise<unknown>>();

/**
 * Upper bound on how long a signal-driven shutdown waits for those teardowns.
 * Comfortably above one release's bounded retries on a healthy Redis, short
 * enough that a dead Redis still lets the process exit promptly.
 */
const SHUTDOWN_TEARDOWN_DEADLINE_MS = 5_000;

/** Set once a signal starts shutdown; new sessions are refused from then on. */
let shuttingDown = false;

// ---------------------------------------------------------------------------
// Session limits
//
// Each session owns a RedisClient (two connections plus lease-refresh and
// heartbeat timers). A client that vanishes without DELETE would hold them,
// and keep its agent leased online, until the process exits. A session with
// no open request (an SSE GET stream counts as open) for
// GPTQUEUE_HTTP_IDLE_TIMEOUT_MS (default 1 hour; 0 disables) is closed; the
// client's next call gets the spec'd 404 and re-initializes. At most
// GPTQUEUE_HTTP_MAX_SESSIONS (default 256) sessions exist at once; further
// initialize requests get 503.
// ---------------------------------------------------------------------------
const envInt = (name: string, fallback: number): number => {
  const parsed = parseInt(process.env[name] ?? "", 10);
  return Number.isFinite(parsed) && parsed >= 0 ? parsed : fallback;
};
const idleTimeoutMs = envInt("GPTQUEUE_HTTP_IDLE_TIMEOUT_MS", 60 * 60 * 1000);
const maxSessions = envInt("GPTQUEUE_HTTP_MAX_SESSIONS", 256);

// ---------------------------------------------------------------------------
// Connection-aware session liveness (daemon mode, D2)
//
// A thin client keeps a standing SSE stream open on GET /mcp for the whole
// life of its session (the MCP SDK client opens it on connect and reconnects
// it if it drops). That stream is the client's liveness signal: it costs the
// client no timer, and its absence is observable here. A session is
// "connected" while its stream is open. When the stream closes and no request
// is in flight, the session has GPTQUEUE_HTTP_DISCONNECT_GRACE_MS to reconnect
// before it is closed -- which shuts down its RedisClient and so stops the
// heartbeat and lease refresh: the agent goes OFFLINE and its name is freed.
//
// A quiet but live client keeps its stream open and is never touched. A client
// that dies abruptly (SIGKILL, OOM) loses its stream and expires within the
// grace period. Sessions that never open a stream (plain HTTP clients that
// only POST) are unaffected here and keep the idle-timeout behaviour below.
// ---------------------------------------------------------------------------
const disconnectGraceMs = envInt("GPTQUEUE_HTTP_DISCONNECT_GRACE_MS", 5_000);

/**
 * Per-session liveness state lives in ./session-activity.ts, where the rules are
 * unit-tested without sockets or timers.
 *
 * Liveness has already settled (D2): the daemon tracks each connected client
 * session and expires disconnected ones. A thin client keeps one standing SSE
 * stream open; that accepted stream is its liveness. A session whose accepted
 * stream closes has GPTQUEUE_HTTP_DISCONNECT_GRACE_MS (default 5000; 0 DISABLES
 * the disconnect sweep) to reconnect before it is closed, which shuts down its
 * RedisClient and so stops the heartbeat and lease refresh: the agent goes
 * offline and its name is freed. A quiet but live client keeps its stream open
 * and is never touched. A client that never opens a stream (a plain POST-only
 * HTTP client) is not treated as disconnected; it keeps the idle timeout.
 */
const activity = new SessionActivityTracker();

/** Close a session and release everything it holds (its RedisClient included). */
function expireSession(sid: string, reason: string): void {
  const transport = transports.get(sid);
  activity.forget(sid);
  if (!transport) return;
  console.log(`[gptqueue-http] closing ${reason} session ${sessionLogTag(sid)}`);
  transport.close().catch(() => {});
}

if (disconnectGraceMs > 0) {
  setInterval(() => {
    for (const sid of activity.disconnectedPast(Date.now(), disconnectGraceMs)) expireSession(sid, "disconnected");
  }, Math.min(Math.max(Math.floor(disconnectGraceMs / 2), 250), 2_000)).unref();
}

if (idleTimeoutMs > 0) {
  setInterval(() => {
    for (const sid of activity.idlePast(Date.now(), idleTimeoutMs)) expireSession(sid, "idle");
  }, Math.min(Math.max(Math.floor(idleTimeoutMs / 2), 250), 60_000)).unref();
}

// Create a fresh MCP server + RedisClient per session
function createSessionServer(): { server: McpServer; redisClient: RedisClient } {
  const redisClient = new RedisClient(null);
  const server = new McpServer({
    name: "gptqueue",
    version: VERSION,
  }, { instructions: GPTQUEUE_INSTRUCTIONS });
  registerTools(server, redisClient);
  // Relay THIS session's real identity transitions to the client that owns it.
  // The signal is RedisClient.onIdentityChange, so it covers register, a rebind
  // (reconnectSession/ensureSession), adoption, close and unregister -- not
  // guessed tool-result fields. Opt-in: the client subscribes, and only its own
  // name/session id is ever sent. No tool and no tool-result shape is involved,
  // so nothing internal can leak into a public result.
  const channel = createServerIdentityChannel(server.server as never, () => ({
    name: redisClient.agentName,
    session_id: redisClient.sessionId,
  }));
  redisClient.onIdentityChange((name, sessionId) => channel.sendIdentity({ name, session_id: sessionId }));
  return { server, redisClient };
}

// POST /mcp -- handle tool calls and initialization
app.post("/mcp", async (req, res) => {
  const sessionId = req.headers["mcp-session-id"] as string | undefined;

  const existing = sessionId ? transports.get(sessionId) : undefined;
  if (sessionId && existing) {
    // Existing session
    activity.trackRequest(sessionId, res, Date.now());
    await existing.handleRequest(req, res, req.body);
    return;
  }

  if (isInitializeRequest(req.body)) {
    // A session opened while shutdown drains the others would be cut off by
    // process.exit without its release, so refuse it; the client can retry
    // against the restarted server.
    if (shuttingDown) {
      res.status(503).json({
        jsonrpc: "2.0",
        error: { code: -32000, message: "server is shutting down; retry after it restarts" },
        id: (req.body as { id?: unknown }).id ?? null,
      });
      return;
    }
    if (transports.size >= maxSessions) {
      res.status(503).json({
        error: `session limit reached (${maxSessions}); close idle sessions or raise GPTQUEUE_HTTP_MAX_SESSIONS`,
      });
      return;
    }
    // New (or re-)session: an initialize with a stale/unknown session id
    // (e.g. after a server restart) starts a fresh session; the client
    // adopts the new id from the response header. This makes server
    // restarts self-healing for clients that cache their session id.
    const { server, redisClient } = createSessionServer();

    const transport = new StreamableHTTPServerTransport({
      sessionIdGenerator: () => randomUUID(),
      onsessioninitialized: (sid) => {
        transports.set(sid, transport);
        activity.ensureSession(sid, Date.now());
      },
    });

    transport.onclose = () => {
      const sid = transport.sessionId;
      if (sid) transports.delete(sid);
      if (sid) activity.forget(sid);
      // Release this session's agent identity BEFORE hanging up. shutdown()
      // alone only stops the heartbeat/lease refreshers and leaves the keys to
      // expire on their own TTL (HEARTBEAT_TTL, 30 s), during which the agent
      // still reads as online and its name stays held (AGENT_NAME_HELD).
      //
      // Scoped to OWNERSHIP: reconnectSession can load a caller-supplied session
      // id, so `registered` being true does not mean this connection created the
      // registration. releaseOwnedRegistration closes only what this connection
      // registered or adopted (freeing the name, keeping the mailbox) and leaves
      // a borrowed or rotated-successor registration for its real owner.
      const release = redisClient.releaseOwnedRegistration().catch(() => null);
      // Tracked so a signal-driven shutdown waits for it before process.exit;
      // neither step rejects, so the teardown promise always settles.
      const teardown = release.finally(() => redisClient.shutdown().catch(() => {}));
      pendingTeardowns.add(teardown);
      void teardown.finally(() => pendingTeardowns.delete(teardown));
    };

    await server.connect(transport);
    await transport.handleRequest(req, res, req.body);
    return;
  }

  if (sessionId) {
    // Unknown/expired session with a non-initialize request: the MCP spec
    // reserves 404 for this so spec-compliant clients re-initialize.
    res.status(404).json({
      error: "session expired or unknown; re-initialize to obtain a new session",
    });
    return;
  }

  res.status(400).json({
    error:
      "Bad request: no mcp-session-id header and the body is not an initialize request. Send an initialize request first.",
  });
});

// GET /mcp -- SSE stream for server-initiated messages. For a thin client this
// is its standing liveness stream (see "Connection-aware session liveness").
app.get("/mcp", async (req, res) => {
  const sessionId = req.headers["mcp-session-id"] as string | undefined;
  const transport = sessionId ? transports.get(sessionId) : undefined;
  if (!sessionId || !transport) {
    res.status(404).json({ error: "Session not found" });
    return;
  }
  const attempt = activity.attemptStream(sessionId, res, Date.now());
  // Acceptance is observed at header commit, not polled: a streaming response
  // must write its headers, so no sample can be missed however long it takes.
  observeResponseCommit(res as unknown as Record<string, unknown>, () =>
    attempt.acceptIfStreaming(String(res.getHeader("content-type") ?? ""), res.writableEnded === true));
  const handled = transport.handleRequest(req, res);
  await handled;
});

// DELETE /mcp -- close session
app.delete("/mcp", async (req, res) => {
  const sessionId = req.headers["mcp-session-id"] as string | undefined;
  const transport = sessionId ? transports.get(sessionId) : undefined;
  if (!sessionId || !transport) {
    res.status(404).json({ error: "Session not found" });
    return;
  }
  await transport.handleRequest(req, res);
});

// Health check
app.get("/health", (_req, res) => {
  res.json({
    status: "ok",
    sessions: transports.size,
  });
});

// Opt-in Unix-domain-socket listen mode (GPTQUEUE_HTTP_SOCKET). When set, the
// server listens on that filesystem socket path instead of TCP host:port.
// Intended for network-less confined environments (e.g. sandboxed harness
// runners) where TCP loopback is unavailable; wire behavior on /mcp and
// /health is otherwise identical.
const udsSocketPath = process.env.GPTQUEUE_HTTP_SOCKET || "";

if (udsSocketPath) {
  app.listen(udsSocketPath, () => {
    console.log(`gptqueue HTTP server listening on unix:${udsSocketPath}`);
    console.log(`  token auth: ${tokenActive ? "active" : "disabled"}`);
    console.log(`  MCP endpoint: http://unix:${udsSocketPath}/mcp`);
    console.log(`  Health check: http://unix:${udsSocketPath}/health`);
  });
} else {
  const listener = app.listen(port, host, () => {
    // Report the bound port: with --port 0 the OS assigns one (identical
    // output for any explicit port).
    const address = listener.address();
    const bound = address !== null && typeof address === "object" ? address.port : port;
    console.log(`gptqueue HTTP server listening on ${host}:${bound}`);
    console.log(`  token auth: ${tokenActive ? "active" : "disabled"}`);
    console.log(`  MCP endpoint: http://${host}:${bound}/mcp`);
    console.log(`  Health check: http://${host}:${bound}/health`);
  });
}

// Graceful shutdown. Closing a transport fires its onclose, which STARTS the
// session's owned-registration release (bounded retries in
// releaseOwnedRegistration). Exiting before that settles would leave the agent
// name held until the heartbeat TTL, so wait for every in-flight teardown --
// bounded overall, so an unreachable Redis cannot hang exit forever.
async function shutdown() {
  if (shuttingDown) return;
  shuttingDown = true;
  for (const [sid, transport] of transports) {
    await transport.close().catch(() => {});
    transports.delete(sid);
  }
  if (pendingTeardowns.size > 0) {
    const settled = await Promise.race([
      Promise.allSettled(pendingTeardowns).then(() => true),
      new Promise<false>((resolve) => setTimeout(resolve, SHUTDOWN_TEARDOWN_DEADLINE_MS, false).unref()),
    ]);
    if (!settled) {
      process.stderr.write(`${JSON.stringify({
        event: "shutdown_teardown_timeout",
        pending: pendingTeardowns.size,
        deadline_ms: SHUTDOWN_TEARDOWN_DEADLINE_MS,
      })}\n`);
    }
  }
  process.exit(0);
}
process.on("SIGINT", () => void shutdown());
process.on("SIGTERM", () => void shutdown());
