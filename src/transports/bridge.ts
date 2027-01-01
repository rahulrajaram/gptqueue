import { createHash } from "node:crypto";
import { execFile, spawn } from "node:child_process";
import { once } from "node:events";
import { createInterface } from "node:readline";
import { z } from "zod";
import { CLAIM_KEYS, DLQ_KEYS, SESSION_KEYS } from "../core/keys.js";
import { InboxEvents, parseQueueEntry } from "../core/inbox-events.js";
import { InactiveClaimError } from "../core/mailbox-store.js";
import { fixedShellName } from "../registered-shell/server.js";
import { RedisClient } from "../mcp-server/redis-client.js";
import { stableToolError } from "../mcp-server/tool-result.js";
import { registerAgent, registerAgentSchema } from "../mcp-server/tools/register-agent.js";
import { bindSession } from "../mcp-server/tools/session-binding.js";
import { claimTasks, claimTasksSchema } from "../mcp-server/tools/claim-tasks.js";
import { acknowledgeTasks } from "../mcp-server/tools/acknowledge-tasks.js";
import { releaseClaim } from "../mcp-server/tools/release-claim.js";
import { renewClaim } from "../mcp-server/tools/renew-claim.js";
import { sendMessage, sendMessageSchema } from "../mcp-server/tools/send-message.js";

const usage = `gptqueue bridge MAILBOX RUNTIME_ID [GUEST_BIN [HOST_WAKE_BIN]] -- PROGRAM [ARGS...]
Use absolute executable paths or "gptqueue" for GUEST_BIN. Keep stdin open.
One JSON object per line. Operations: pending, inspect, peek, send, claim, renew, reply, ack, release.
Events: ready, inbox. See README for fields and ownership requirements.`;

const claim_id = z.string().uuid();
const ttl_seconds = claimTasksSchema.shape.ttl_seconds;
const request = z.discriminatedUnion("op", [
  z.strictObject({ op: z.literal("pending") }),
  z.strictObject({ op: z.literal("inspect") }),
  z.strictObject({ op: z.literal("peek") }),
  z.strictObject({ op: z.literal("claim"), ttl_seconds }),
  z.strictObject({ op: z.literal("renew"), claim_id, ttl_seconds }),
  z.strictObject({ op: z.literal("ack"), claim_id }),
  z.strictObject({ op: z.literal("release"), claim_id }),
  z.strictObject({ op: z.literal("send"), to: sendMessageSchema.shape.to,
    content: z.string(), idempotency_key: sendMessageSchema.shape.idempotency_key.unwrap() }),
  z.strictObject({ op: z.literal("reply"), claim_id, content: z.string(),
    type: z.enum(["result", "error"]).default("result") }),
]);

async function dispatch(client: RedisClient, input: z.infer<typeof request>) {
  const { agent, sessionId } = await bindSession(client);
  switch (input.op) {
    case "pending": {
      const items = await new InboxEvents(client.adapterConnection).pendingDeliveries(agent);
      const keys = items.map(item => item.key);
      return { status: "ok", depth: keys.length, generation: keys.length
        ? createHash("sha256").update(JSON.stringify(keys)).digest("hex") : null };
    }
    case "inspect": {
      const events = new InboxEvents(client.adapterConnection);
      const [messages, items, rawHead, activeClaims, dlqDepth] = await Promise.all([
        events.pending(agent),
        events.pendingDeliveries(agent),
        client.adapterConnection.lrange(SESSION_KEYS.queue(agent), 0, 0),
        client.adapterConnection.zcard(CLAIM_KEYS.index(agent)),
        client.adapterConnection.llen(DLQ_KEYS.list(agent)),
      ]);
      const keys = items.map(item => item.key);
      const head = rawHead[0] ? parseQueueEntry(rawHead[0]) : null;
      let oldestMs: number | null = null;
      let oldestTimestamp: string | null = null;
      for (const message of messages) {
        const parsed = Date.parse(message.timestamp);
        if (Number.isFinite(parsed) && (oldestMs === null || parsed < oldestMs)) {
          oldestMs = parsed;
          oldestTimestamp = message.timestamp;
        }
      }
      const now = Date.now();
      return {
        status: "ok",
        depth: keys.length,
        generation: keys.length ? createHash("sha256").update(JSON.stringify(keys)).digest("hex") : null,
        oldest_timestamp: oldestTimestamp,
        oldest_age_ms: oldestMs === null ? null : Math.max(0, now - oldestMs),
        head_sender: head?.from ?? null,
        head_id: head?.id ?? null,
        head_type: head?.type ?? null,
        active_claims: activeClaims,
        dlq_depth: dlqDepth,
      };
    }
    case "peek": {
      const [head] = await client.adapterConnection.lrange(SESSION_KEYS.queue(agent), 0, 0);
      return { status: "ok", head: head ?? null };
    }
    case "claim": {
      const result = await claimTasks(client, { max_batch: 1, ttl_seconds: input.ttl_seconds });
      const data = result.structuredContent;
      if (!data.claim) return data;
      const claim = data.claim as { tasks: string[]; expires_at: string };
      return { status: "ok", claimed: true, claim_id: data.claim_id,
        expires_at: claim.expires_at, task: claim.tasks[0] };
    }
    case "renew": return (await renewClaim(client, input)).structuredContent;
    case "ack": return (await acknowledgeTasks(client, input)).structuredContent;
    case "release": return (await releaseClaim(client, input)).structuredContent;
    case "send": return (await sendMessage(client, { ...input, type: "task" })).structuredContent;
    case "reply": {
      const held = await client.taskClaim.get(input.claim_id);
      if (!held.ok || !held.claim || held.claim.session_id !== sessionId ||
          held.claim.actor_id !== agent || held.claim.tasks.length !== 1 ||
          Date.parse(held.claim.expires_at) <= Date.now()) {
        return { status: "error", error: { code: "no_active_claim" } };
      }
      const task = z.object({ id: z.string().uuid(), from: sendMessageSchema.shape.to,
        type: z.literal("task") }).parse(JSON.parse(held.claim.tasks[0]!));
      return (await sendMessage(client, { to: task.from, in_reply_to: task.id,
        type: input.type, content: input.content, idempotency_key: "bridge-reply-" + task.id }, input.claim_id)).structuredContent;
    }
  }
}

async function emit(value: unknown) {
  if (!process.stdout.write(JSON.stringify(value) + "\n")) await once(process.stdout, "drain");
}

async function guest(name: string, runtime_id: string) {
  const client = new RedisClient(null);
  const lines = createInterface({ input: process.stdin, crlfDelay: Infinity });
  const requests = lines[Symbol.asyncIterator]();
  let timer: NodeJS.Timeout | undefined;
  let pending: Promise<void> | undefined;
  let stopped = false;
  const stop = () => { stopped = true; lines.close(); };
  process.once("SIGTERM", stop);
  process.once("SIGINT", stop);
  try {
    await registerAgent(client, registerAgentSchema.parse({ name, role: "both", shared: false,
      description: "Host mailbox bridge", runtime_identity: { client: "bridge", runtime_id } }));
    await emit({ event: "ready", name });
    // Recover expired leases even when an interrupted claim left the queue empty.
    const events = new InboxEvents(client.adapterConnection);
    let notified = new Set<string>();
    async function watch() {
      await bindSession(client);
      const recovery = await client.taskClaim.recoverExpired({ actor_id: name, now: new Date().toISOString() });
      if (!recovery.ok) throw new Error(recovery.error.code);
      const deliveries = await events.pendingDeliveries(name);
      if (deliveries.some(item => !notified.has(item.key))) {
        await emit({ event: "inbox", depth: deliveries.length });
      }
      notified = new Set(deliveries.map(item => item.key));
    }
    await watch();
    timer = setInterval(() => {
      if (!pending) pending = watch().catch(() => { console.error("Mailbox watch failed"); process.exitCode = 1; stop(); })
        .finally(() => { pending = undefined; });
    }, 2000);
    while (!stopped) {
      const line = await requests.next();
      if (line.done) break;
      try {
        await emit(await dispatch(client, request.parse(JSON.parse(line.value))));
      } catch (error) {
        await emit(error instanceof InactiveClaimError
          ? { status: "error", error: { code: "no_active_claim" } }
          : error instanceof z.ZodError || error instanceof SyntaxError
          ? { status: "error", error: { code: "invalid_request" } }
          : stableToolError(error).structuredContent);
      }
    }
    return process.exitCode ? 1 : 0;
  } finally {
    clearInterval(timer);
    stop();
    await pending;
    try {
      if (client.ownsRegistration) await client.closeCurrentSession();
    } finally {
      await client.shutdown();
    }
  }
}

export async function bridgeMain(args: string[]): Promise<number> {
  if (args[0] === "--help") { console.log(usage); return 0; }
  const local = args[0] === "--guest";
  const separator = args.indexOf("--", 2);
  const [name, runtime, bin = "gptqueue", wake] = local ? args.slice(1) : args.slice(0, separator);
  const [runner, ...prefix] = args.slice(separator + 1);
  if ((local ? args.length !== 3 : separator < 2 || separator > 4 || !runner) ||
      !name || !fixedShellName({ GPTQ_AGENT_NAME: name }) || !runtime ||
      !/^[!-~]{1,256}$/.test(runtime) ||
      (bin !== "gptqueue" && !bin.startsWith("/")) || (wake !== undefined && !wake.startsWith("/"))) {
    console.error(usage);
    return 2;
  }
  if (local) return guest(name, runtime);
  const child = spawn(runner!, [...prefix, bin, "bridge", "--guest", name, runtime],
    { stdio: ["inherit", "pipe", "inherit"] });
  const closed = new Promise<number>(resolve => {
    child.once("error", error => { console.error(error.message); resolve(1); });
    child.once("close", code => resolve(code ?? 1));
  });
  const stop = () => child.kill("SIGTERM");
  process.once("SIGTERM", stop);
  process.once("SIGINT", stop);
  let waking = false;
  let again = false;
  const notify = () => {
    if (!wake) return;
    if (waking) { again = true; return; }
    waking = true;
    execFile(wake, [], { timeout: 5000 }, error => {
      waking = false;
      if (error) console.error("Bridge host wake failed");
      if (again) { again = false; notify(); }
    }).stdin?.end();
  };
  try {
    const lines = createInterface({ input: child.stdout, crlfDelay: Infinity });
    for await (const line of lines) {
      const item = JSON.parse(line);
      await emit(item);
      // Guest data never becomes a command, argument, environment value or stdin.
      if (item?.event === "inbox") notify();
    }
    const code = await closed;
    return code;
  } finally {
    if (child.exitCode === null) stop();
  }
}
