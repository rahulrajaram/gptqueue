import { createRouter, configSchema } from "../src/transports/hot-swap.js";
import { createServer as relayServer, createConnection } from "node:net";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { privateRedisEnv, REDIS_ENDPOINT_ENV, testRedisUrl } from "./helpers/test-redis.js";
import { describe, it, expect, vi, beforeAll, afterAll, beforeEach } from "vitest";
import type { AddressInfo } from "node:net";
import { createServer, type Server } from "node:http";
import { spawn, type ChildProcess } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { once } from "node:events";
import { Redis } from "ioredis";
import { flushTestKeys } from "./helpers/redis-test-utils.js";
import { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import { StreamableHTTPServerTransport } from "@modelcontextprotocol/sdk/server/streamableHttp.js";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";
import { isInitializeRequest } from "@modelcontextprotocol/sdk/types.js";
import { RedisClient } from "../src/mcp-server/redis-client.js";
import { HTTP_USAGE, parseHttpArgs } from "../src/transports/http-args.js";
import { VERSION } from "../src/version.js";
import { SESSION_KEYS } from "../src/core/keys.js";

// Mirrors src/transports/http.ts sessionLogTag: logs must carry a tag, never the bearer session id.
const sessionLogTag = (sid: string): string =>
  `sid-sha256:${createHash("sha256").update(sid).digest("hex").slice(0, 12)}`;
import { registerTools } from "../src/transports/setup-tools.js";
// Shared, lock-serialized build helper: one verified dist build per unchanged
// source revision across all test files in a run (harness patch).
// @ts-expect-error untyped local ESM tooling module
import { ensureTestBuild } from "../scripts/lib/ensure-test-build.mjs";

const TEST_REDIS_URL = testRedisUrl();
/** OS-assigned port of the in-process server (no fixed port: concurrent runs never collide). */
let testPort = 0;
// Root of the repo (tests/ -> repo root), used to spawn the built server.
const ROOT = new URL("..", import.meta.url).pathname;

// MCP initialize JSON-RPC body used for raw HTTP assertions.
const JSON_HEADERS = {
  "content-type": "application/json",
  accept: "application/json, text/event-stream",
};
const INIT_BODY = JSON.stringify({
  jsonrpc: "2.0",
  id: 1,
  method: "initialize",
  params: {
    protocolVersion: "2025-03-26",
    capabilities: {},
    clientInfo: { name: "auth-probe", version: "1.0.0" },
  },
});

// Module-level build guard (mirrors tests/helpers/integration-server.ts) so the
// spawned-server tests always run against a fresh dist build.
let buildPromise: Promise<void> | null = null;
function ensureBuilt(): Promise<void> {
  if (!buildPromise) {
    buildPromise = (async () => {
      await ensureTestBuild(ROOT);
    })();
  }
  return buildPromise;
}


interface Spawned {
  child: ChildProcess;
  port: number;
  url: string;
  stdout: string;
  stderr: string;
}

/**
 * Spawn the real built HTTP server with an explicit env on an OS-assigned port
 * (`--port 0`); the bound port is read from its startup line.
 */
async function spawnHttpServer(
  env: Record<string, string>,
  nodeArgs: string[] = []
): Promise<Spawned> {
  await ensureBuilt();
  const child = spawn(
    process.execPath,
    [...nodeArgs, "dist/transports/http.js", "--port", "0"],
    {
      cwd: ROOT,
      env: privateRedisEnv({ ...process.env, ...env }, TEST_REDIS_URL),
      stdio: ["ignore", "pipe", "pipe"],
    }
  );
  const rec = { stdout: "", stderr: "" };
  child.stdout?.on("data", (d: Buffer) => {
    rec.stdout = (rec.stdout + d.toString()).slice(-8000);
  });
  child.stderr?.on("data", (d: Buffer) => {
    rec.stderr = (rec.stderr + d.toString()).slice(-8000);
  });
  const deadline = Date.now() + 10_000;
  let port: number | undefined;
  while (port === undefined) {
    const bound = /gptqueue HTTP server listening on \S+:(\d+)/u.exec(rec.stdout)?.[1];
    if (bound !== undefined) port = Number(bound);
    else if (child.exitCode !== null || Date.now() > deadline) {
      child.kill("SIGKILL");
      throw new Error(`server did not report a bound port (exit=${child.exitCode})\nSTDOUT:\n${rec.stdout}\nSTDERR:\n${rec.stderr}`);
    } else await new Promise((res) => setTimeout(res, 50));
  }
  // Return the SAME live object the data handlers mutate, so captured output
  // keeps accumulating after spawn (a spread copy would freeze stdout/stderr at
  // spawn time).
  return Object.assign(rec, {
    child,
    port,
    url: `http://127.0.0.1:${port}`,
  });
}

async function waitHealthy(s: Spawned, timeoutMs = 10_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (s.child.exitCode !== null) {
      throw new Error(
        `server exited early (code=${s.child.exitCode})
STDOUT:\n${s.stdout}
STDERR:\n${s.stderr}`
      );
    }
    try {
      const r = await fetch(`${s.url}/health`, {
        signal: AbortSignal.timeout(1000),
      });
      if (r.ok) return;
    } catch {
      /* not ready yet */
    }
    await new Promise((res) => setTimeout(res, 150));
  }
  throw new Error(`server not healthy in ${timeoutMs}ms\nSTDERR:\n${s.stderr}`);
}

async function killChild(s: Spawned): Promise<void> {
  if (s.child.exitCode === null) {
    s.child.kill("SIGKILL");
    await new Promise((res) => setTimeout(res, 150));
  }
}

/** Poll the spawned server's captured stdout until it contains `marker`. */
async function waitForStdout(
  s: Spawned,
  marker: string,
  timeoutMs = 5000
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (s.stdout.includes(marker)) return;
    if (s.child.exitCode !== null) {
      throw new Error(
        `server exited before logging '${marker}' (code=${s.child.exitCode})\nSTDERR:\n${s.stderr}`
      );
    }
    await new Promise((res) => setTimeout(res, 100));
  }
  throw new Error(
    `stdout never contained '${marker}' within ${timeoutMs}ms.\nSTDOUT:\n${s.stdout}\nSTDERR:\n${s.stderr}`
  );
}

/**
 * Run the built server to completion with the given argv and wait for its exit
 * code. A server that fails to exit is SIGKILLed so the suite never hangs.
 * With `redis: false` every Redis endpoint variable is removed from the child's
 * environment, so the child cannot reach any Redis by any supported name.
 */
async function runHttpServerToExit(
  args: string[],
  env: Record<string, string>,
  { redis = true }: { redis?: boolean } = {}
): Promise<{ code: number | null; stdout: string; stderr: string }> {
  await ensureBuilt();
  const base = { ...process.env, ...env };
  if (!redis) for (const name of REDIS_ENDPOINT_ENV) delete base[name];
  const child = spawn(process.execPath, ["dist/transports/http.js", ...args], {
    cwd: ROOT,
    env: redis ? privateRedisEnv(base, TEST_REDIS_URL) : base,
    stdio: ["ignore", "pipe", "pipe"],
  });
  const rec = { stdout: "", stderr: "" };
  child.stdout?.on("data", (d: Buffer) => (rec.stdout += d.toString()));
  child.stderr?.on("data", (d: Buffer) => (rec.stderr += d.toString()));
  const code = await new Promise<number | null>((resolve) => {
    child.on("exit", (c) => resolve(c));
    // Safety net: never hang the suite if the child fails to exit.
    setTimeout(() => {
      child.kill("SIGKILL");
      resolve(child.exitCode);
    }, 8000).unref?.();
  });
  return { code, ...rec };
}


describe("HTTP transport (NXT-018)", () => {
  let httpServer: Server;
  let cleanup: Redis;
  const transports: Record<string, StreamableHTTPServerTransport> = {};
  const redisClients: RedisClient[] = [];

  beforeAll(async () => {
    // Start a minimal HTTP server with MCP Streamable HTTP transport
    const { createMcpExpressApp } = await import(
      "@modelcontextprotocol/sdk/server/express.js"
    );
    const app = createMcpExpressApp();

    app.post("/mcp", async (req: any, res: any) => {
      const sessionId = req.headers["mcp-session-id"] as string | undefined;

      if (sessionId && transports[sessionId]) {
        await transports[sessionId].handleRequest(req, res, req.body);
        return;
      }

      if (!sessionId && isInitializeRequest(req.body)) {
        const redisClient = new RedisClient(null, TEST_REDIS_URL);
        redisClients.push(redisClient);
        const server = new McpServer({ name: "gptqueue-test", version: "1.0.0" });
        registerTools(server, redisClient);

        const transport = new StreamableHTTPServerTransport({
          sessionIdGenerator: () => randomUUID(),
          onsessioninitialized: (sid: string) => {
            transports[sid] = transport;
          },
        });

        transport.onclose = () => {
          const sid = transport.sessionId;
          if (sid) delete transports[sid];
          redisClient.shutdown().catch(() => {});
        };

        await server.connect(transport);
        await transport.handleRequest(req, res, req.body);
        return;
      }

      res.status(400).json({ error: "Bad request" });
    });

    app.get("/mcp", async (req: any, res: any) => {
      const sessionId = req.headers["mcp-session-id"] as string | undefined;
      if (!sessionId || !transports[sessionId]) {
        res.status(404).json({ error: "Session not found" });
        return;
      }
      await transports[sessionId].handleRequest(req, res);
    });

    app.delete("/mcp", async (req: any, res: any) => {
      const sessionId = req.headers["mcp-session-id"] as string | undefined;
      if (!sessionId || !transports[sessionId]) {
        res.status(404).json({ error: "Session not found" });
        return;
      }
      await transports[sessionId].handleRequest(req, res);
    });

    httpServer = createServer(app);
    await new Promise<void>((resolve) => httpServer.listen(0, "127.0.0.1", resolve));
    testPort = (httpServer.address() as AddressInfo).port;
  }, 60_000); // dynamic SDK import + listen; slow under full-suite load

  afterAll(async () => {
    for (const transport of Object.values(transports)) {
      await transport.close();
    }
    for (const rc of redisClients) {
      await rc.shutdown().catch(() => {});
    }
    await new Promise<void>((resolve) => httpServer.close(() => resolve()));
  });

  beforeEach(async () => {
    cleanup = new Redis(TEST_REDIS_URL, { maxRetriesPerRequest: 3 });
    await flushTestKeys(cleanup, TEST_REDIS_URL);
    await cleanup.quit();
  });

  it("connects via HTTP, registers, lists agents", async () => {
    const clientTransport = new StreamableHTTPClientTransport(
      new URL(`http://127.0.0.1:${testPort}/mcp`)
    );
    const client = new Client({ name: "test-client", version: "1.0.0" });
    await client.connect(clientTransport);

    // Register
    const regResult = await client.callTool({
      name: "register_agent",
      arguments: {
        name: "http-agent-1",
        role: "both",
        description: "HTTP test agent",
      },
    });
    const regParsed = JSON.parse((regResult.content as any)[0].text);
    expect(regParsed.status).toBe("registered");
    expect(regParsed.name).toBe("http-agent-1");
    expect(regParsed.session_id).toBeTruthy();

    // List agents
    const listResult = await client.callTool({
      name: "list_agents",
      arguments: { name_prefix: "http-agent-1" },
    });
    const agents = JSON.parse((listResult.content as any)[0].text);
    expect(agents.find((a: any) => a.name === "http-agent-1")).toBeDefined();

    await client.close();
  });

  it("sends and receives messages over HTTP between two clients", async () => {
    // Client A
    const transportA = new StreamableHTTPClientTransport(
      new URL(`http://127.0.0.1:${testPort}/mcp`)
    );
    const clientA = new Client({ name: "client-a", version: "1.0.0" });
    await clientA.connect(transportA);

    await clientA.callTool({
      name: "register_agent",
      arguments: { name: "http-sender", role: "publisher", description: "sends" },
    });

    // Client B
    const transportB = new StreamableHTTPClientTransport(
      new URL(`http://127.0.0.1:${testPort}/mcp`)
    );
    const clientB = new Client({ name: "client-b", version: "1.0.0" });
    await clientB.connect(transportB);

    await clientB.callTool({
      name: "register_agent",
      arguments: { name: "http-receiver", role: "consumer", description: "receives" },
    });

    // Send from A to B
    const sendResult = await clientA.callTool({
      name: "send_message",
      arguments: {
        to: "http-receiver",
        content: "hello over HTTP",
        type: "task",
      },
    });
    const sendParsed = JSON.parse((sendResult.content as any)[0].text);
    expect(sendParsed.status).toBe("sent");

    // Receive on B
    const recvResult = await clientB.callTool({
      name: "receive_message",
      arguments: { timeout: 3 },
    });
    const msg = JSON.parse((recvResult.content as any)[0].text);
    expect(msg.payload.content).toBe("hello over HTTP");
    expect(msg.from).toBe("http-sender");

    await clientA.close();
    await clientB.close();
  });
});

describe("HTTP session recovery (stale session after server restart)", () => {
  let s: Spawned;

  beforeAll(async () => {
    s = await spawnHttpServer({});
    await waitHealthy(s);
  }, 60_000); // spawns the HTTP server process; slow under full-suite load

  afterAll(async () => {
    await killChild(s);
  });

  const post = async (body: string, headers: Record<string, string> = {}) => {
    const r = await fetch(`${s.url}/mcp`, {
      method: "POST",
      headers: { ...JSON_HEADERS, ...headers },
      body,
      signal: AbortSignal.timeout(5000),
    });
    const text = await r.text();
    let parsed: { error?: string; result?: unknown } = {};
    try {
      parsed = JSON.parse(text);
    } catch {
      // Streamable responses may be SSE-framed; extract the last data line.
      const dataLine = text
        .split("\n")
        .filter((l) => l.startsWith("data:"))
        .at(-1);
      parsed = dataLine ? JSON.parse(dataLine.slice(5).trim()) : { error: text };
    }
    return {
      status: r.status,
      sid: r.headers.get("mcp-session-id"),
      body: parsed,
    };
  };

  it("re-initializing with a stale session id starts a fresh session", async () => {
    // Establish a real session, then use a fabricated session id this server
    // instance never issued to simulate a client surviving a server restart.
    const r1 = await fetch(`${s.url}/mcp`, {
      method: "POST",
      headers: JSON_HEADERS,
      body: INIT_BODY,
    });
    expect(r1.status).toBe(200);
    const staleId = r1.headers.get("mcp-session-id") ?? "defunct-session";
    const neverIssued = `${staleId}-dead`;

    // A tools/call on an unknown session is the spec'd 404 re-initialize signal.
    const rejected = await post(
      JSON.stringify({
        jsonrpc: "2.0",
        id: 2,
        method: "tools/call",
        params: { name: "list_agents", arguments: {} },
      }),
      { "mcp-session-id": neverIssued }
    );
    expect(rejected.status).toBe(404);
    expect(rejected.body.error).toContain("re-initialize");

    // An initialize carrying the stale id still succeeds and mints a new id,
    // so clients that cache their session id self-heal after a restart.
    const recovered = await post(
      INIT_BODY,
      { "mcp-session-id": neverIssued }
    );
    expect(recovered.status).toBe(200);
    expect(recovered.sid).toMatch(/[0-9a-f-]{36}/);
  });

  it("tools/call with no session header gets an instructive 400", async () => {
    const r = await post(
      JSON.stringify({
        jsonrpc: "2.0",
        id: 3,
        method: "tools/call",
        params: { name: "list_agents", arguments: {} },
      })
    );
    expect(r.status).toBe(400);
    expect(r.body.error).toContain("initialize");
  });
});

describe("HTTP transport security (loopback bind + Bearer token)", () => {
  it("binds loopback by default; health + MCP work tokenless", async () => {
    const s = await spawnHttpServer({});
    try {
      await waitHealthy(s);
      // Startup log states the bind host and that token auth is disabled.
      await waitForStdout(s, "listening on 127.0.0.1:");
      expect(s.stdout).toContain("127.0.0.1");
      expect(s.stdout).toContain("token auth: disabled");

      const health = await fetch(`${s.url}/health`);
      expect(health.ok).toBe(true);
      expect((await health.json()).status).toBe("ok");

      // A request to 127.0.0.1 reaches the MCP endpoint (initialize accepted).
      const init = await fetch(`${s.url}/mcp`, {
        method: "POST",
        headers: JSON_HEADERS,
        body: INIT_BODY,
      });
      expect(init.status).toBeGreaterThanOrEqual(200);
      expect(init.status).toBeLessThan(300);
    } finally {
      await killChild(s);
    }
  });

  it("enforces Bearer token: missing/wrong 401, correct token executes a tool", async () => {
    const bearer = "itest-bearer-local-01";
    const s = await spawnHttpServer({ GPTQUEUE_HTTP_TOKEN: bearer });
    try {
      await waitHealthy(s);
      await waitForStdout(s, "token auth: active");
      expect(s.stdout).toContain("token auth: active");

      // /health stays unauthenticated (liveness for process managers).
      const health = await fetch(`${s.url}/health`);
      expect(health.ok).toBe(true);

      // Missing token -> 401 with a JSON-RPC error body.
      const missing = await fetch(`${s.url}/mcp`, {
        method: "POST",
        headers: JSON_HEADERS,
        body: INIT_BODY,
      });
      expect(missing.status).toBe(401);
      const missingBody = (await missing.json()) as {
        error?: { code?: number };
      };
      expect(missingBody.error?.code).toBe(-32001);

      // Wrong token -> 401.
      const wrong = await fetch(`${s.url}/mcp`, {
        method: "POST",
        headers: { ...JSON_HEADERS, authorization: "Bearer wrong-token" },
        body: INIT_BODY,
      });
      expect(wrong.status).toBe(401);

      // Correct token -> passes the guard and a tool actually executes.
      const clientTransport = new StreamableHTTPClientTransport(
        new URL(`${s.url}/mcp`),
        { requestInit: { headers: { authorization: `Bearer ${bearer}` } } }
      );
      const client = new Client({ name: "auth-client", version: "1.0.0" });
      await client.connect(clientTransport);
      const regResult = await client.callTool({
        name: "register_agent",
        arguments: {
          name: "auth-agent",
          role: "both",
          description: "auth token test",
        },
      });
      const parsed = JSON.parse((regResult.content as any)[0].text);
      expect(parsed.status).toBe("registered");
      expect(parsed.name).toBe("auth-agent");
      await client.close();
    } finally {
      await killChild(s);
    }
  });

  it("on a non-loopback host without a token, refuses to start (exit non-zero, clear message)", async () => {
    // GPTQUEUE_HOST set to a non-loopback; token explicitly emptied so the
    // host env can never leak a value into this refusal test.
    const { code, stdout, stderr } = await runHttpServerToExit(
      ["--port", "0"],
      { GPTQUEUE_HOST: "0.0.0.0", GPTQUEUE_HTTP_TOKEN: "" }
    );

    expect(code).not.toBe(0);
    expect(stderr).toContain("REFUSING TO START");
    expect(stdout).not.toContain("listening");
  });

  it("on a non-loopback host with a token, starts and enforces the token", async () => {
    const bearer = "itest-bearer-nonloop-02";
    const s = await spawnHttpServer({
      GPTQUEUE_HOST: "0.0.0.0",
      GPTQUEUE_HTTP_TOKEN: bearer,
    });
    try {
      await waitHealthy(s);
      await waitForStdout(s, "listening on 0.0.0.0:");
      expect(s.stdout).toContain("0.0.0.0");
      expect(s.stdout).toContain("token auth: active");

      // /health is unauthenticated even on non-loopback with token active.
      const health = await fetch(`${s.url}/health`);
      expect(health.ok).toBe(true);

      // Missing token -> 401.
      const missing = await fetch(`${s.url}/mcp`, {
        method: "POST",
        headers: JSON_HEADERS,
        body: INIT_BODY,
      });
      expect(missing.status).toBe(401);

      // Correct token -> accepted.
      const ok = await fetch(`${s.url}/mcp`, {
        method: "POST",
        headers: { ...JSON_HEADERS, authorization: `Bearer ${bearer}` },
        body: INIT_BODY,
      });
      expect(ok.status).toBeGreaterThanOrEqual(200);
      expect(ok.status).toBeLessThan(300);
    } finally {
      await killChild(s);
    }
  });
});

describe("HTTP session cap (GPTQUEUE_HTTP_MAX_SESSIONS)", () => {
  let s: Spawned;

  beforeAll(async () => {
    s = await spawnHttpServer({ GPTQUEUE_HTTP_MAX_SESSIONS: "2" });
    await waitHealthy(s);
  }, 60_000); // spawns the HTTP server process; slow under full-suite load

  afterAll(async () => {
    await killChild(s);
  });

  it("refuses initialize with 503 once the cap is reached, and admits again after a close", async () => {
    const init = () => fetch(`${s.url}/mcp`, { method: "POST", headers: JSON_HEADERS, body: INIT_BODY });
    const first = await init(); await first.text();
    const second = await init(); await second.text();
    expect([first.status, second.status]).toEqual([200, 200]);
    const third = await init();
    expect(third.status).toBe(503);
    expect(((await third.json()) as { error: string }).error).toContain("GPTQUEUE_HTTP_MAX_SESSIONS");

    const closed = await fetch(`${s.url}/mcp`, { method: "DELETE", headers: { "mcp-session-id": first.headers.get("mcp-session-id")! } });
    await closed.text();
    const again = await init(); await again.text();
    expect(again.status).toBe(200);
  });
});

describe("HTTP idle-session sweep (GPTQUEUE_HTTP_IDLE_TIMEOUT_MS)", () => {
  let s: Spawned;

  beforeAll(async () => {
    s = await spawnHttpServer({ GPTQUEUE_HTTP_IDLE_TIMEOUT_MS: "600" });
    await waitHealthy(s);
  });

  afterAll(async () => {
    await killChild(s);
  });

  const sessions = async () =>
    ((await (await fetch(`${s.url}/health`)).json()) as { sessions: number }).sessions;
  const initialize = async () => {
    const r = await fetch(`${s.url}/mcp`, { method: "POST", headers: JSON_HEADERS, body: INIT_BODY });
    await r.text();
    expect(r.status).toBe(200);
    const sid = r.headers.get("mcp-session-id")!;
    const ack = await fetch(`${s.url}/mcp`, {
      method: "POST",
      headers: { ...JSON_HEADERS, "mcp-session-id": sid },
      body: JSON.stringify({ jsonrpc: "2.0", method: "notifications/initialized" }),
    });
    await ack.text();
    return sid;
  };
  const until = async (check: () => Promise<boolean>, timeoutMs = 5000) => {
    for (const deadline = Date.now() + timeoutMs; Date.now() < deadline;) {
      if (await check()) return;
      await new Promise((r) => setTimeout(r, 100));
    }
    throw new Error("condition timed out");
  };

  it("closes a session with no open request once it has been idle past the timeout", async () => {
    const sid = await initialize();
    await until(async () => (await sessions()) === 0);
    await waitForStdout(s, `closing idle session ${sessionLogTag(sid)}`);
    expect(s.stdout).not.toContain(sid);
    const r = await fetch(`${s.url}/mcp`, {
      method: "POST",
      headers: { ...JSON_HEADERS, "mcp-session-id": sid },
      body: JSON.stringify({ jsonrpc: "2.0", id: 2, method: "tools/call", params: { name: "list_agents", arguments: {} } }),
    });
    expect(r.status).toBe(404);
  });

  it("treats inherited property names as unknown sessions and survives the sweep", async () => {
    for (const bogus of ["constructor", "__proto__", "toString"]) {
      const post = await fetch(`${s.url}/mcp`, {
        method: "POST",
        headers: { ...JSON_HEADERS, "mcp-session-id": bogus },
        body: JSON.stringify({ jsonrpc: "2.0", id: 9, method: "tools/call", params: { name: "list_agents", arguments: {} } }),
      });
      await post.text();
      expect(post.status).toBe(404);
      for (const method of ["GET", "DELETE"]) {
        const r = await fetch(`${s.url}/mcp`, { method, headers: { "mcp-session-id": bogus } });
        await r.text();
        expect(r.status).toBe(404);
      }
    }
    // Several sweep intervals (600 ms timeout) later, the server is still up.
    await new Promise((r) => setTimeout(r, 1500));
    expect(s.child.exitCode).toBeNull();
    expect((await fetch(`${s.url}/health`)).ok).toBe(true);
  });

  it("keeps a session whose SSE stream is open, then sweeps it after the stream closes", async () => {
    const sid = await initialize();
    const stream = new AbortController();
    const sse = await fetch(`${s.url}/mcp`, {
      method: "GET",
      headers: { accept: "text/event-stream", "mcp-session-id": sid },
      signal: stream.signal,
    });
    expect(sse.status).toBe(200);
    await new Promise((r) => setTimeout(r, 1800));
    expect(s.stdout).not.toContain(`closing idle session ${sessionLogTag(sid)}`);

    stream.abort();
    await waitForStdout(s, `closing idle session ${sessionLogTag(sid)}`);
    expect(s.stdout).not.toContain(sid);
  });
});

describe("HTTP signal shutdown releases owned registrations", () => {
  it("SIGTERM waits for the owned-registration release before exiting", async () => {
    const s = await spawnHttpServer({});
    const redis = new Redis(TEST_REDIS_URL, { maxRetriesPerRequest: 3 });
    const name = `http-sigterm-${randomUUID().slice(0, 8)}`;
    try {
      await waitHealthy(s);
      const client = new Client({ name: "sigterm-probe", version: "1.0.0" });
      await client.connect(new StreamableHTTPClientTransport(new URL(`${s.url}/mcp`)));
      const reg = await client.callTool({
        name: "register_agent",
        arguments: { name, role: "both", description: "SIGTERM teardown probe" },
      });
      const regParsed = JSON.parse((reg.content as any)[0].text);
      expect(regParsed.status).toBe("registered");
      const sessionId = regParsed.session_id as string;
      expect(await redis.exists(SESSION_KEYS.heartbeat(name))).toBe(1);
      expect(await redis.exists(SESSION_KEYS.session(sessionId))).toBe(1);

      // The client never closes: only the server's signal path can release it.
      const exited = new Promise<number | null>((res) => s.child.once("exit", (code) => res(code)));
      s.child.kill("SIGTERM");
      expect(await exited).toBe(0);

      // Released at exit, not left for the heartbeat TTL to expire.
      expect(await redis.exists(SESSION_KEYS.heartbeat(name))).toBe(0);
      expect(await redis.exists(SESSION_KEYS.session(sessionId))).toBe(0);
      expect(await redis.sismember(SESSION_KEYS.agentSessions(name), sessionId)).toBe(0);
    } finally {
      await killChild(s);
      await redis.quit().catch(() => {});
    }
  }, 60_000); // spawns the HTTP server process; slow under full-suite load

  it("SIGTERM logs a teardown timeout and exits with a pending adoption", async () => {
    const marker = "test: injected pending adoption";
    const redisModule = new URL("../dist/mcp-server/redis-client.js", import.meta.url).href;
    const preload = `
      import { RedisClient } from ${JSON.stringify(redisModule)};
      const release = RedisClient.prototype.releaseOwnedRegistration;
      RedisClient.prototype.releaseOwnedRegistration = function () {
        this.pendingAdoptions.add(new Promise(() => {}));
        process.stderr.write(${JSON.stringify(marker + "\n")});
        return release.call(this);
      };
    `;
    const s = await spawnHttpServer({}, [
      "--import",
      `data:text/javascript,${encodeURIComponent(preload)}`,
    ]);

    try {
      await waitHealthy(s);
      const init = await fetch(`${s.url}/mcp`, {
        method: "POST",
        headers: JSON_HEADERS,
        body: INIT_BODY,
        signal: AbortSignal.timeout(10_000),
      });
      await init.text();
      expect(init.ok).toBe(true);
      expect(init.headers.get("mcp-session-id")).toBeTruthy();

      // Wait for close so the child's stderr has drained before checking the logs.
      const closed = once(s.child, "close", { signal: AbortSignal.timeout(15_000) });
      s.child.kill("SIGTERM");
      expect(await closed).toEqual([0, null]);
      const lines = s.stderr.split(/\r?\n/u);
      expect(lines).toContain(marker);
      const timeout = lines.find((line) => line.startsWith('{"event":"shutdown_teardown_timeout"'));
      expect(timeout).toBeDefined();
      const event = JSON.parse(timeout!);
      expect(event.deadline_ms).toBe(5000);
      expect(event.pending).toBeGreaterThanOrEqual(1);
    } finally {
      if (s.child.exitCode === null && s.child.signalCode === null) {
        const closed = once(s.child, "close", { signal: AbortSignal.timeout(5_000) });
        s.child.kill("SIGKILL");
        await closed;
      }
    }
  }, 60_000);
});

describe("HTTP transport argv parsing (pure parser)", () => {
  // --port keeps the exact semantics of the original `parsePort()` (984048b):
  // first literal --port token, parseInt(_, 10), fall back to GPTQ_HTTP_PORT
  // then the default. This suite pins those semantics so the help/version fix
  // cannot drift into a behavior change.

  it("no arguments: run on the default port", () => {
    expect(parseHttpArgs([], undefined)).toEqual({ kind: "run", port: 3001 });
  });

  it("--port N sets the port; explicit 0 asks the OS for a port", () => {
    expect(parseHttpArgs(["--port", "8080"], undefined)).toEqual({ kind: "run", port: 8080 });
    expect(parseHttpArgs(["--port", "0"], undefined)).toEqual({ kind: "run", port: 0 });
    // Precedence over the environment is preserved.
    expect(parseHttpArgs(["--port", "9000"], "7000")).toEqual({ kind: "run", port: 9000 });
  });

  it("an EMPTY --port value falls back to the default, unlike an explicit 0", () => {
    // "" is falsy: the original skipped it and read GPTQ_HTTP_PORT / default.
    // This distinction is load-bearing: "" must never be read as port 0.
    expect(parseHttpArgs(["--port", ""], undefined)).toEqual({ kind: "run", port: 3001 });
    expect(parseHttpArgs(["--port", ""], "7000")).toEqual({ kind: "run", port: 7000 });
    expect(parseHttpArgs(["--port"], undefined)).toEqual({ kind: "run", port: 3001 });
    expect(parseHttpArgs(["--port"], "7000")).toEqual({ kind: "run", port: 7000 });
  });

  it("--port value is read with parseInt(_, 10), as it always was (no new validation)", () => {
    expect(parseHttpArgs(["--port", "8080abc"], undefined)).toEqual({ kind: "run", port: 8080 });
    expect(parseHttpArgs(["--port", "1.5"], undefined)).toEqual({ kind: "run", port: 1 });
    // Non-numeric falls back to the environment / default.
    expect(parseHttpArgs(["--port", "abc"], undefined)).toEqual({ kind: "run", port: 3001 });
    expect(parseHttpArgs(["--port", "abc"], "7000")).toEqual({ kind: "run", port: 7000 });
  });

  it("only the FIRST --port token is consulted, even when it yields no port", () => {
    // `indexOf("--port")` never looked at a later token. A later valid value
    // must not rescue an empty first one.
    expect(parseHttpArgs(["--port", "9000", "--port", "7000"], undefined)).toEqual({ kind: "run", port: 9000 });
    expect(parseHttpArgs(["--port", "", "--port", "9000"], undefined)).toEqual({ kind: "run", port: 3001 });
    expect(parseHttpArgs(["--port", "", "--port", "9000"], "7000")).toEqual({ kind: "run", port: 7000 });
  });

  it("GPTQ_HTTP_PORT is read with parseInt as before; blank or unset means the default", () => {
    expect(parseHttpArgs([], "7000")).toEqual({ kind: "run", port: 7000 });
    expect(parseHttpArgs([], "")).toEqual({ kind: "run", port: 3001 });
    expect(parseHttpArgs([], "7000abc")).toEqual({ kind: "run", port: 7000 });
    // A purely non-numeric env value yields NaN, which `listen` rejects -- as before.
    expect(parseHttpArgs([], "abc")).toEqual({ kind: "run", port: NaN });
  });

  it("--help and -h are a help request wherever they appear", () => {
    expect(parseHttpArgs(["--help"], undefined)).toEqual({ kind: "help" });
    expect(parseHttpArgs(["-h"], undefined)).toEqual({ kind: "help" });
    expect(parseHttpArgs(["--port", "8080", "--help"], undefined)).toEqual({ kind: "help" });
  });

  it("a help or version flag is never consumed as the --port value", () => {
    // The reported defect: `--port --help` read `--help` as a port, got NaN, fell
    // back to the default and started the server -- so help was swallowed.
    expect(parseHttpArgs(["--port", "--help"], undefined)).toEqual({ kind: "help" });
    expect(parseHttpArgs(["--port", "-h"], undefined)).toEqual({ kind: "help" });
    expect(parseHttpArgs(["--port", "--version"], undefined)).toEqual({ kind: "version" });
    // Also with an environment port set: the flag still wins over the fallback.
    expect(parseHttpArgs(["--port", "--help"], "7000")).toEqual({ kind: "help" });
    expect(parseHttpArgs(["--port", "--version"], "7000")).toEqual({ kind: "version" });
  });

  it("--version is a version request", () => {
    expect(parseHttpArgs(["--version"], undefined)).toEqual({ kind: "version" });
    expect(parseHttpArgs(["--port", "8080", "--version"], undefined)).toEqual({ kind: "version" });
  });

  it("help wins over version when both are given, in either order", () => {
    // Documented priority: help > version > everything else. Order-independent,
    // so `--version --help` cannot print the version instead of the usage.
    expect(parseHttpArgs(["--help", "--version"], undefined)).toEqual({ kind: "help" });
    expect(parseHttpArgs(["--version", "--help"], undefined)).toEqual({ kind: "help" });
    expect(parseHttpArgs(["--version", "-h"], undefined)).toEqual({ kind: "help" });
    expect(parseHttpArgs(["--port", "--version", "--help"], undefined)).toEqual({ kind: "help" });
  });

  it("help and version win over an otherwise valid port, and over unknown arguments", () => {
    expect(parseHttpArgs(["--port", "8080", "--version"], "7000")).toEqual({ kind: "version" });
    expect(parseHttpArgs(["--bogus", "--help"], undefined)).toEqual({ kind: "help" });
    expect(parseHttpArgs(["--typo", "--version"], undefined)).toEqual({ kind: "version" });
  });

  it("an unknown argument is ignored and the server runs, exactly as before", () => {
    // Operator ruling (2026-12-05): this change is limited to help/version.
    // Unknown arguments keep their pre-change behavior -- ignored, not an error.
    for (const argv of [["--bogus"], ["extra"], ["-x"], ["--port=8080"], ["--port", "8080", "--typo"]]) {
      expect(parseHttpArgs(argv, undefined)).toEqual({ kind: "run", port: argv[0] === "--port" ? 8080 : 3001 });
    }
    // --port=N was never supported and is ignored: the env/default port is used.
    expect(parseHttpArgs(["--port=8080"], "7000")).toEqual({ kind: "run", port: 7000 });
  });

  it("the usage text names every option and environment variable the server reads", () => {
    for (const token of ["--port", "-h, --help", "--version", "GPTQUEUE_HOST", "GPTQ_HTTP_PORT", "GPTQUEUE_HTTP_TOKEN", "GPTQUEUE_HTTP_SOCKET"]) {
      expect(HTTP_USAGE).toContain(token);
    }
    // The port variable the server actually reads (http.ts passes
    // process.env.GPTQ_HTTP_PORT). Advertising a variable nothing reads sends
    // operators to a silently ignored setting.
    expect(HTTP_USAGE).not.toContain("GPTQUEUE_HTTP_PORT");
  });

  it("the usage text documents the precedence rule it implements", () => {
    // The defect was partly a documentation gap: nothing said a flag after
    // --port is still a flag, or which of help/version wins.
    expect(HTTP_USAGE).toMatch(/recognised anywhere/u);
    expect(HTTP_USAGE).toMatch(/--port --help/u);
    expect(HTTP_USAGE).toMatch(/help wins over\s+version/u);
  });
});

describe("HTTP transport --help / -h / --version (exit 0, no Redis, no listener)", () => {
  // No Redis is reachable under this env: every endpoint variable is removed.
  const noRedis = { redis: false } as const;

  it.each([["--help"], ["-h"]])("%s prints usage and exits 0 without Redis or a listener", async (flag) => {
    const { code, stdout, stderr } = await runHttpServerToExit([flag], {}, noRedis);
    expect(code).toBe(0);
    expect(stdout).toBe(HTTP_USAGE);
    expect(stderr).toBe("");
    // Help must never start the server.
    expect(stdout).not.toContain("listening");
  });

  it("--version prints the package version and exits 0 without Redis or a listener", async () => {
    const { code, stdout, stderr } = await runHttpServerToExit(["--version"], {}, noRedis);
    expect(code).toBe(0);
    expect(stdout).toBe(`${VERSION}\n`);
    expect(stderr).toBe("");
  });

  it("an unknown argument is ignored: the server starts on the resolved port, as before", async () => {
    // Mirrors the operator ruling: argument handling beyond help/version is
    // unchanged. Read the startup line only, then kill; never leave a listener.
    await ensureBuilt();
    const child = spawn(process.execPath, ["dist/transports/http.js", "--bogus"], {
      cwd: ROOT,
      env: privateRedisEnv({ ...process.env, GPTQ_HTTP_PORT: "39502" }, TEST_REDIS_URL),
      stdio: ["ignore", "pipe", "pipe"],
    });
    let stdout = "";
    let stderr = "";
    child.stdout?.on("data", (d: Buffer) => (stdout += d.toString()));
    child.stderr?.on("data", (d: Buffer) => (stderr += d.toString()));
    try {
      const deadline = Date.now() + 10_000;
      while (!/listening on 127\.0\.0\.1:39502/u.test(stdout)) {
        if (child.exitCode !== null || Date.now() > deadline) {
          throw new Error(`server did not start with an ignored argument\nSTDOUT:\n${stdout}\nSTDERR:\n${stderr}`);
        }
        await new Promise((res) => setTimeout(res, 50));
      }
      expect(stderr).toBe("");
    } finally {
      child.kill("SIGKILL");
      await new Promise((res) => setTimeout(res, 150));
    }
  });

  it("--help takes precedence when a port is also given", async () => {
    const help = await runHttpServerToExit(["--port", "0", "--help"], {}, noRedis);
    expect(help.code).toBe(0);
    expect(help.stdout).toBe(HTTP_USAGE);
  });

  it.each([
    ["--port", "--help"],
    ["--port", "-h"],
  ])("%s prints usage and exits 0 instead of reading the flag as a port", async (...args) => {
    // The reported defect, against the real binary: this used to bind the default
    // port and keep running, swallowing the help request.
    const { code, stdout, stderr } = await runHttpServerToExit(args, {}, noRedis);
    expect(code).toBe(0);
    expect(stdout).toBe(HTTP_USAGE);
    expect(stderr).toBe("");
    expect(stdout).not.toContain("listening");
  });

  it("--port --version prints the version and exits 0 instead of reading the flag as a port", async () => {
    const { code, stdout, stderr } = await runHttpServerToExit(["--port", "--version"], {}, noRedis);
    expect(code).toBe(0);
    expect(stdout).toBe(`${VERSION}\n`);
    expect(stderr).toBe("");
    expect(stdout).not.toContain("listening");
  });

  it("help wins over version end to end, in either order", async () => {
    for (const args of [["--help", "--version"], ["--version", "--help"]]) {
      const { code, stdout } = await runHttpServerToExit(args, {}, noRedis);
      expect(code, args.join(" ")).toBe(0);
      expect(stdout, args.join(" ")).toBe(HTTP_USAGE);
    }
  });

  it("--port '' falls back to the default port while an explicit --port 0 is ephemeral (end to end)", async () => {
    // Pins the pre-change distinction the pure-parser suite covers, against the
    // real binary: an empty value is "not given" (default 3001), NOT port 0.
    // Use GPTQ_HTTP_PORT so "default" is a value nothing else uses; a real
    // listener must not be left behind, so only the startup line is read.
    const read = async (args: string[]) => {
      await ensureBuilt();
      const child = spawn(process.execPath, ["dist/transports/http.js", ...args], {
        cwd: ROOT,
        env: privateRedisEnv({ ...process.env, GPTQ_HTTP_PORT: "39501" }, TEST_REDIS_URL),
        stdio: ["ignore", "pipe", "pipe"],
      });
      let stdout = "";
      let stderr = "";
      child.stdout?.on("data", (d: Buffer) => (stdout += d.toString()));
      child.stderr?.on("data", (d: Buffer) => (stderr += d.toString()));
      const bound = await new Promise<number | null>((resolve) => {
        const deadline = Date.now() + 10_000;
        const tick = () => {
          const m = /gptqueue HTTP server listening on \S+:(\d+)/u.exec(stdout);
          if (m) return resolve(Number(m[1]));
          if (child.exitCode !== null || Date.now() > deadline) return resolve(null);
          setTimeout(tick, 50);
        };
        tick();
      });
      const code = child.exitCode;
      child.kill("SIGKILL");
      await new Promise((r) => setTimeout(r, 150));
      return { bound, code, stdout, stderr };
    };

    const empty = await read(["--port", ""]);
    expect(empty.bound).toBe(39501);
    expect(empty.stdout).toContain("listening on 127.0.0.1:39501");

    const zero = await read(["--port", "0"]);
    expect(zero.bound).not.toBeNull();
    expect(zero.bound).not.toBe(39501);
    expect(zero.bound).toBeGreaterThan(0);
  });

  it("--help exits 0 even with GPTQUEUE_HOST pointing at a non-loopback host and no token", async () => {
    // Help must not depend on configuration that would otherwise refuse to start.
    const { code, stdout, stderr } = await runHttpServerToExit(
      ["--help"],
      { GPTQUEUE_HOST: "0.0.0.0", GPTQUEUE_HTTP_TOKEN: "" },
      noRedis
    );
    expect(code).toBe(0);
    expect(stdout).toBe(HTTP_USAGE);
    expect(stderr).not.toContain("REFUSING TO START");
  });
});

it("keeps MCP claims, live waits and relay sockets on their owners across switch and rollback", async () => {
  const dir = mkdtempSync(join(tmpdir(), "gq-swap-"));
  const bearer = randomUUID();
  const env = { GPTQUEUE_HTTP_TOKEN: bearer, GPTQUEUE_HOST: "127.0.0.1" };
  const cleanup: (() => Promise<unknown> | void)[] = [];
  try {
    const backend = async (slot: string) => {
      const server = await spawnHttpServer(env);
      cleanup.push(() => killChild(server));
      const relay = join(dir, slot);
      const listener = relayServer(socket => {
        socket.on("error", () => socket.destroy());
        socket.on("data", data => socket.write(slot + ":" + data));
      }).listen(relay);
      await once(listener, "listening");
      cleanup.push(() => { listener.close(); });
      return { port: server.port, relay };
    };
    const blue = await backend("blue");
    const green = await backend("green");
    const listen = { port: 0, relay: join(dir, "front") };
    expect(() => configSchema.parse({ listen: blue, blue, green })).toThrow();
    const router = createRouter({ blue, green, listen }, bearer);
    await router.select("blue");
    router.http.listen(0, "127.0.0.1");
    await once(router.http, "listening");
    cleanup.push(() => { router.http.close(); router.http.closeAllConnections(); });
    router.relay.listen(listen.relay);
    await once(router.relay, "listening");
    cleanup.push(() => { router.relay.close(); });
    const endpoint = new URL(`http://127.0.0.1:${(router.http.address() as AddressInfo).port}/mcp`);
    const connect = async (slot: string) => {
      const client = new Client({ name: "swap-test", version: "1" });
      const transport = new StreamableHTTPClientTransport(endpoint, {
        requestInit: { headers: { authorization: "Bearer " + bearer } },
      });
      await client.connect(transport);
      cleanup.push(() => client.close());
      expect(transport.sessionId?.startsWith(slot + ".")).toBe(true);
      const call = async (name: string, args: Record<string, unknown>) => {
        const result = await client.callTool({ name, arguments: args });
        expect(result.isError).not.toBe(true);
        return JSON.parse((result.content as { text: string }[])[0]!.text);
      };
      const agent = "swap-" + randomUUID();
      expect((await call("register_agent", { name: agent, role: "both", description: "swap" })).status).toBe("registered");
      return { agent, call, transport };
    };
    const open = async () => {
      const socket = createConnection(listen.relay);
      cleanup.push(() => { socket.destroy(); });
      await once(socket, "connect");
      const echo = async () => {
        const reply = once(socket, "data");
        socket.write("echo");
        return String((await reply)[0]);
      };
      return Object.assign(echo, { close: () => socket.end() });
    };
    const original = await open();
    expect(await original()).toBe("blue:echo");
    const a = await connect("blue");
    await a.call("send_message", { to: a.agent, type: "task", content: "held" });
    const held = await a.call("claim_tasks", {});
    expect(held.claimed).toBe(true);
    const baseline = await router.status("blue");
    const waiting = a.call("receive_message", { timeout: 10 });
    await vi.waitFor(async () => expect((await router.status("blue")).requests).toBeGreaterThan(baseline.requests));
    await router.select("green");
    expect((await router.status("blue")).drained).toBe(false);
    expect(await original()).toBe("blue:echo");
    const recent = await open();
    expect(await recent()).toBe("green:echo");
    const b = await connect("green");
    await b.call("send_message", { to: a.agent, type: "task", content: "across" });
    expect((await waiting).payload.content).toBe("across");
    expect((await a.call("acknowledge_tasks", { claim_id: held.claim.claim_id })).status).toBe("ok");
    expect((await a.call("claim_tasks", {})).claimed).toBe(false);
    await router.select("blue");
    expect(await recent()).toBe("green:echo");
    await connect("blue");
    expect((await b.call("claim_tasks", {})).claimed).toBe(false);
    rmSync(green.relay);
    await expect(router.select("green")).rejects.toThrow();
    expect((await router.status("blue")).active).toBe(true);
    expect(await recent()).toBe("green:echo");
    await b.transport.terminateSession();
    expect((await router.status("green")).drained).toBe(false);
    recent.close();
    await vi.waitFor(async () => expect((await router.status("green")).drained).toBe(true), { timeout: 3000 });
  } finally {
    for (const close of cleanup.reverse()) await close();
    rmSync(dir, { recursive: true, force: true });
  }
}, 60000);

it("releases a failed health probe before reporting a rejected switch", async () => {
  const cancel = vi.fn();
  const failed = new Response(new ReadableStream({ cancel }), { status: 503 });
  const fetchProbe = vi.spyOn(globalThis, "fetch").mockResolvedValueOnce(failed);
  try {
    const router = createRouter({ listen: { port: 8101 }, blue: { port: 18101 }, green: { port: 18102 } });
    await expect(router.select("green")).rejects.toThrow("health check failed");
    expect(cancel).toHaveBeenCalledOnce();
  } finally { fetchProbe.mockRestore(); }
});
