import { createServer, request, type IncomingHttpHeaders } from "node:http";
import { createServer as createRelay, createConnection } from "node:net";
import { once } from "node:events";
import { isAbsolute, normalize } from "node:path";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";
import { z } from "zod";

const port = z.number().int().min(1).max(65535);
const socket = z.string().refine(isAbsolute).transform(value => normalize(value));
const target = z.object({ port, relay: socket.optional() }).strict();
export const configSchema = z.object({
  listen: target, blue: target, green: target,
}).strict().superRefine(({ listen, blue, green }, ctx) => {
  const slots = [listen, blue, green];
  const sockets = slots.map(s => s.relay).filter(s => s !== undefined);
  if (new Set(slots.map(s => s.port)).size !== 3 ||
      (sockets.length && (sockets.length !== 3 || new Set(sockets).size !== 3))) {
    ctx.addIssue({ code: "custom", message: "Use three distinct ports and either zero or three distinct relay paths" });
  }
});
export type Slot = "blue" | "green";
type Config = z.infer<typeof configSchema>;
const host = "127.0.0.1";
const session = "mcp-session-id";

// Do not forward connection-specific framing between the two HTTP hops.
function endToEnd(input: IncomingHttpHeaders) {
  const headers = { ...input };
  for (const field of ["connection", "keep-alive", "proxy-connection", "transfer-encoding",
    "upgrade", "te", "trailer", ...(input.connection ?? "").split(",")]) {
    delete headers[field.trim().toLowerCase()];
  }
  return headers;
}

async function health(port: number) {
  const response = await fetch(`http://${host}:${port}/health`, {
    signal: AbortSignal.timeout(2500), redirect: "error",
  });
  if (!response.ok) {
    await response.body?.cancel();
    throw new Error("health check failed");
  }
  return z.object({ status: z.literal("ok"), sessions: z.number().int().nonnegative() }).parse(await response.json());
}

async function preflight(candidate: Config[Slot], token: string) {
  await health(candidate.port);
  const url = new URL(`http://${host}:${candidate.port}/mcp`);
  if (token) {
    const denied = await fetch(url, { redirect: "error", signal: AbortSignal.timeout(2500) });
    await denied.body?.cancel();
    if (denied.status !== 401) throw new Error("candidate authentication is not enforced");
  }
  const client = new Client({ name: "gptqueue-preflight", version: "1" });
  const transport = new StreamableHTTPClientTransport(url, {
    requestInit: { headers: token ? { authorization: "Bearer " + token } : {} },
    fetch: (input, init) => fetch(input, { ...init, redirect: "error",
      signal: AbortSignal.any([AbortSignal.timeout(4000), ...(init?.signal ? [init.signal] : [])]) }),
  });
  try {
    await client.connect(transport, { timeout: 5000 });
    if (!transport.sessionId || client.getServerVersion()?.name !== "gptqueue") throw new Error("unexpected MCP server");
    const probe = await client.callTool({ name: "list_agents", arguments: { limit: 1 } }, undefined, { timeout: 4000 });
    if (probe.isError) throw new Error("candidate Redis lookup failed");
  } finally {
    try { if (transport.sessionId) await transport.terminateSession(); }
    finally { await client.close(); }
  }
  if (candidate.relay) {
    const probe = createConnection(candidate.relay);
    try { await once(probe, "connect", { signal: AbortSignal.timeout(2000) }); }
    finally { probe.destroy(); }
  }
}

/** Keep listeners stable. Each request or relay connection takes one routing snapshot. */
export function createRouter(config: Config, token = "") {
  let active: Slot | undefined;
  let checking = false;
  let revision = 0;
  const admitted = new Set<Slot>();
  const counts = { blue: { requests: 0, sockets: 0 }, green: { requests: 0, sockets: 0 } };
  const traffic = { blue: 0, green: 0 };
  const select = async (slot: Slot) => {
    if (checking) throw new Error("another switch is in progress");
    checking = true;
    try {
      await preflight(config[slot], token);
      admitted.add(slot);
      active = slot;
      revision++;
    } finally { checking = false; }
  };
  const status = async (slot: Slot) => {
    const before = revision;
    const started = traffic[slot];
    const quiet = !counts[slot].requests && !counts[slot].sockets;
    const snapshot = await health(config[slot].port);
    const drained = quiet && started === traffic[slot] && active !== undefined && before === revision && !checking && slot !== active &&
      !snapshot.sessions && !counts[slot].requests && !counts[slot].sockets;
    // Fence off late requests before telling the operator a slot can be retired.
    if (drained) admitted.delete(slot);
    return { ...snapshot, ...counts[slot], active: slot === active, drained };
  };
  const http = createServer((req, res) => {
    if (!active) { res.writeHead(503).end(); return; }
    if (req.url === "/health" && req.method === "GET") {
      void status(active).then(result => {
        res.writeHead(200, { "content-type": "application/json" }).end(JSON.stringify(result));
      }).catch(() => res.writeHead(503).end());
      return;
    }
    if (req.url?.split("?")[0] !== "/mcp") { res.writeHead(404).end(); return; }
    if (!["GET", "POST", "DELETE"].includes(req.method ?? "")) { res.writeHead(405).end(); return; }
    const headers = endToEnd(req.headers);
    // The public MCP transport ID is opaque. A slot tag preserves affinity across
    // TCP reconnects without retaining bearer credentials or a session registry.
    const sid = req.headers[session];
    let slot = active;
    if (typeof sid === "string") {
      const match = /^(blue|green)\.([a-f0-9-]{36})$/u.exec(sid);
      if (!match) { res.writeHead(404).end(); return; }
      slot = match[1] as Slot;
      if (!admitted.has(slot)) { res.writeHead(404).end(); return; }
      headers[session] = match[2]!;
    }
    const gauge = counts[slot];
    traffic[slot]++;
    gauge.requests++;
    const upstream = request({ host, port: config[slot].port, method: req.method, path: req.url,
      headers, agent: false }, reply => {
      const outgoing = endToEnd(reply.headers);
      const issued = reply.headers[session];
      if (typeof issued === "string") outgoing[session] = slot + "." + issued;
      res.writeHead(reply.statusCode ?? 502, outgoing);
      reply.on("error", () => res.destroy());
      reply.pipe(res);
    });
    upstream.on("error", () => {
      if (res.headersSent) res.destroy();
      else res.writeHead(502).end();
    });
    upstream.once("close", () => { gauge.requests--; });
    res.once("close", () => upstream.destroy());
    req.on("error", () => upstream.destroy());
    req.pipe(upstream);
  });
  const relay = createRelay({ allowHalfOpen: true }, client => {
    const slot = active;
    const path = slot && config[slot].relay;
    if (!slot || !path) { client.destroy(); return; }
    const gauge = counts[slot];
    traffic[slot]++;
    gauge.sockets++;
    const backend = createConnection({ path, allowHalfOpen: true });
    const close = () => { client.destroy(); backend.destroy(); };
    client.on("error", close).once("close", close);
    backend.on("error", close).once("close", () => { gauge.sockets--; close(); });
    client.pipe(backend).pipe(client);
  });
  return { http, relay, select, status };
}
