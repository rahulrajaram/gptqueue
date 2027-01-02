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
import { GptQueueError } from "../mcp-server/errors.js";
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
Guest mode: gptqueue bridge --guest MAILBOX RUNTIME_ID [--allowed-peers PEER1,PEER2,...]
Events: ready, inbox, fatal. See README for fields and ownership requirements.`;

const MAX_LINE_BYTES = 1024 * 1024;
const MAX_CONTENT_CHARS = 512 * 1024;
const claim_id = z.string().uuid();
const rpc_id = z.string().min(1).max(64).optional();
const ttl_seconds = claimTasksSchema.shape.ttl_seconds;
const request = z.discriminatedUnion("op", [
  z.strictObject({ op: z.literal("pending"), id: rpc_id }),
  z.strictObject({ op: z.literal("inspect"), id: rpc_id }),
  z.strictObject({ op: z.literal("peek"), id: rpc_id }),
  z.strictObject({ op: z.literal("claim"), ttl_seconds, id: rpc_id }),
  z.strictObject({ op: z.literal("renew"), claim_id, ttl_seconds, id: rpc_id }),
  z.strictObject({ op: z.literal("ack"), claim_id, id: rpc_id }),
  z.strictObject({ op: z.literal("release"), claim_id, id: rpc_id }),
  z.strictObject({
    op: z.literal("send"),
    to: sendMessageSchema.shape.to,
    content: z.string().max(MAX_CONTENT_CHARS),
    idempotency_key: sendMessageSchema.shape.idempotency_key.unwrap(),
    id: rpc_id,
  }),
  z.strictObject({
    op: z.literal("reply"),
    claim_id,
    content: z.string().max(MAX_CONTENT_CHARS),
    type: z.enum(["result", "error"]).default("result"),
    id: rpc_id,
  }),
]);

async function dispatch(
  client: RedisClient,
  input: z.infer<typeof request>,
  allowedPeers: ReadonlySet<string> | null,
) {
  const { agent, sessionId } = await bindSession(client);
  switch (input.op) {
    case "pending": {
      const items = await new InboxEvents(client.adapterConnection).pendingDeliveries(agent);
      const keys = items.map((item) => item.key);
      return {
        status: "ok",
        depth: keys.length,
        generation: keys.length ? createHash("sha256").update(JSON.stringify(keys)).digest("hex") : null,
      };
    }
    case "inspect": {
      const events = new InboxEvents(client.adapterConnection);
      const [messages, items, rawHead, activeClaims, dlqDepth, activeIds] = await Promise.all([
        events.pending(agent),
        events.pendingDeliveries(agent),
        client.adapterConnection.lrange(SESSION_KEYS.queue(agent), 0, 0),
        client.adapterConnection.zcard(CLAIM_KEYS.index(agent)),
        client.adapterConnection.llen(DLQ_KEYS.list(agent)),
        client.adapterConnection.zrange(CLAIM_KEYS.index(agent), 0, 63),
      ]);
      const keys = items.map((item) => item.key);
      // Prefer the first waking entry so quiet mail at index 0 never masks waking tasks.
      const wakingHead = messages[0] ?? null;
      const rawHeadEntry = rawHead[0] ? parseQueueEntry(rawHead[0]) : null;
      const effectiveHead = wakingHead ?? rawHeadEntry;
      let oldestMs: number | null = null;
      let oldestTimestamp: string | null = null;
      let unrelatedCount = 0;
      for (const message of messages) {
        if (allowedPeers && !allowedPeers.has(message.from)) unrelatedCount += 1;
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
        head_sender: effectiveHead?.from ?? null,
        head_id: effectiveHead?.id ?? null,
        head_type: effectiveHead?.type ?? null,
        unrelated_count: unrelatedCount,
        active_claims: activeClaims,
        active_claim_ids: activeIds,
        dlq_depth: dlqDepth,
        session_id: sessionId,
        server_now_ms: now,
      };
    }
    case "peek": {
      const [head] = await client.adapterConnection.lrange(SESSION_KEYS.queue(agent), 0, 0);
      return { status: "ok", head: head ?? null };
    }
    case "claim": {
      if (allowedPeers) {
        const events = new InboxEvents(client.adapterConnection);
        const waking = await events.pending(agent);
        const nextCandidate = waking[0] ?? parseQueueEntry((await client.adapterConnection.lrange(SESSION_KEYS.queue(agent), 0, 0))[0] ?? "");
        if (nextCandidate && !allowedPeers.has(nextCandidate.from)) {
          return { status: "error", error: { code: "pair_only", reason: "unrelated_head" } };
        }
      }
      const result = await claimTasks(client, { max_batch: 1, ttl_seconds: input.ttl_seconds });
      const data = result.structuredContent;
      if (!data.claim) return data;
      const claim = data.claim as { tasks: string[]; expires_at: string };
      const rawTask = claim.tasks[0]!;
      if (allowedPeers) {
        const parsedTask = parseQueueEntry(rawTask);
        if (!parsedTask || !allowedPeers.has(parsedTask.from) || parsedTask.to !== agent) {
          await releaseClaim(client, { claim_id: data.claim_id as string }).catch(() => undefined);
          return { status: "error", error: { code: "pair_only", reason: "claimed_peer_mismatch" } };
        }
      }
      const expiresMs = Date.parse(claim.expires_at);
      return {
        status: "ok",
        claimed: true,
        claim_id: data.claim_id,
        expires_at: claim.expires_at,
        ttl_remaining_ms: Number.isFinite(expiresMs) ? Math.max(0, expiresMs - Date.now()) : input.ttl_seconds * 1000,
        remote_session_id: sessionId,
        task: rawTask,
      };
    }
    case "renew": return (await renewClaim(client, { claim_id: input.claim_id, ttl_seconds: input.ttl_seconds })).structuredContent;
    case "ack": return (await acknowledgeTasks(client, { claim_id: input.claim_id })).structuredContent;
    case "release": return (await releaseClaim(client, { claim_id: input.claim_id })).structuredContent;
    case "send": {
      if (allowedPeers && !allowedPeers.has(input.to)) {
        return { status: "error", error: { code: "pair_only", reason: "recipient_not_in_allowed_peers" } };
      }
      return (await sendMessage(client, {
        to: input.to,
        content: input.content,
        idempotency_key: input.idempotency_key,
        type: "task",
      })).structuredContent;
    }
    case "reply": {
      const held = await client.taskClaim.get(input.claim_id);
      if (
        !held.ok ||
        !held.claim ||
        held.claim.session_id !== sessionId ||
        held.claim.actor_id !== agent ||
        held.claim.tasks.length !== 1
      ) {
        return { status: "error", error: { code: "no_active_claim" } };
      }
      const task = z
        .object({ id: z.string().uuid(), from: sendMessageSchema.shape.to, type: z.literal("task") })
        .parse(JSON.parse(held.claim.tasks[0]!));
      if (allowedPeers && !allowedPeers.has(task.from)) {
        return { status: "error", error: { code: "pair_only", reason: "recipient_not_in_allowed_peers" } };
      }
      return (
        await sendMessage(
          client,
          {
            to: task.from,
            in_reply_to: task.id,
            type: input.type,
            content: input.content,
            idempotency_key: "bridge-reply-" + task.id,
          },
          input.claim_id,
        )
      ).structuredContent;
    }
  }
}

async function emit(value: unknown) {
  if (!process.stdout.write(JSON.stringify(value) + "\n")) await once(process.stdout, "drain");
}

function withRpcId(value: unknown, id: string | undefined): unknown {
  return id !== undefined && value && typeof value === "object" && !Array.isArray(value)
    ? { ...(value as Record<string, unknown>), id }
    : value;
}

async function guest(name: string, runtime_id: string, allowedPeers: ReadonlySet<string> | null) {
  const client = new RedisClient(null);
  const lines = createInterface({ input: process.stdin, crlfDelay: Infinity });
  const requests = lines[Symbol.asyncIterator]();
  let timer: NodeJS.Timeout | undefined;
  let pending: Promise<void> | undefined;
  let stopped = false;
  const stop = () => {
    stopped = true;
    lines.close();
  };
  process.once("SIGTERM", stop);
  process.once("SIGINT", stop);
  try {
    try {
      await registerAgent(
        client,
        registerAgentSchema.parse({
          name,
          role: "both",
          shared: false,
          description: "Host mailbox bridge",
          runtime_identity: { client: "bridge", runtime_id },
        }),
      );
    } catch (error) {
      const code = error instanceof GptQueueError ? error.code : "registration_failed";
      const message = error instanceof Error ? error.message : String(error);
      console.error(message);
      await emit({ event: "fatal", code, name });
      return 1;
    }
    await emit({ event: "ready", name });
    // Recover expired leases even when an interrupted claim left the queue empty.
    const events = new InboxEvents(client.adapterConnection);
    let notified = new Set<string>();
    async function watch() {
      await bindSession(client);
      const recovery = await client.taskClaim.recoverExpired({ actor_id: name, now: new Date().toISOString() });
      if (!recovery.ok) throw new Error(recovery.error.code);
      const deliveries = await events.pendingDeliveries(name);
      if (deliveries.some((item) => !notified.has(item.key))) {
        await emit({ event: "inbox", depth: deliveries.length });
      }
      notified = new Set(deliveries.map((item) => item.key));
    }
    await watch();
    timer = setInterval(() => {
      if (!pending) {
        pending = watch()
          .catch(() => {
            console.error("Mailbox watch failed");
            process.exitCode = 1;
            stop();
          })
          .finally(() => {
            pending = undefined;
          });
      }
    }, 2000);
    while (!stopped) {
      const line = await requests.next();
      if (line.done) break;
      if (Buffer.byteLength(line.value, "utf8") > MAX_LINE_BYTES) {
        await emit({ status: "error", error: { code: "payload_too_large" } });
        continue;
      }
      let reqId: string | undefined;
      try {
        const raw: unknown = JSON.parse(line.value);
        if (raw && typeof raw === "object" && typeof (raw as { id?: unknown }).id === "string") {
          reqId = (raw as { id: string }).id;
        }
        const parsed = request.parse(raw);
        await emit(withRpcId(await dispatch(client, parsed, allowedPeers), parsed.id));
      } catch (error) {
        const body =
          error instanceof InactiveClaimError
            ? { status: "error", error: { code: "no_active_claim" } }
            : error instanceof z.ZodError || error instanceof SyntaxError
              ? { status: "error", error: { code: "invalid_request" } }
              : stableToolError(error).structuredContent;
        await emit(withRpcId(body, reqId));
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

function parseAllowedPeersArg(raw: string): ReadonlySet<string> | null {
  const peers = raw
    .split(",")
    .map((entry) => entry.trim())
    .filter((entry) => entry.length > 0);
  if (peers.length === 0 || peers.length > 32) return null;
  for (const peer of peers) {
    if (!sendMessageSchema.shape.to.safeParse(peer).success) return null;
  }
  return new Set(peers);
}

function isValidBridgeName(name: string | undefined): name is string {
  if (!name) return false;
  try {
    return fixedShellName({ GPTQ_AGENT_NAME: name }) === name;
  } catch {
    return false;
  }
}

export async function bridgeMain(args: string[]): Promise<number> {
  if (args[0] === "--help") {
    console.log(usage);
    return 0;
  }
  const local = args[0] === "--guest";
  if (local) {
    const [, name, runtime, flag, peerCsv] = args;
    const hasPeers = args.length === 5 && flag === "--allowed-peers" && typeof peerCsv === "string";
    const allowedPeers = hasPeers ? parseAllowedPeersArg(peerCsv) : null;
    if (
      (args.length !== 3 && !(hasPeers && allowedPeers !== null)) ||
      !isValidBridgeName(name) ||
      !runtime ||
      !/^[!-~]{1,256}$/.test(runtime)
    ) {
      console.error(usage);
      return 2;
    }
    return guest(name, runtime, allowedPeers);
  }

  const separator = args.indexOf("--", 2);
  const [name, runtime, bin = "gptqueue", wake] = args.slice(0, separator);
  const [runner, ...prefix] = args.slice(separator + 1);
  if (
    separator < 2 ||
    separator > 4 ||
    !runner ||
    !isValidBridgeName(name) ||
    !runtime ||
    !/^[!-~]{1,256}$/.test(runtime) ||
    (bin !== "gptqueue" && !bin.startsWith("/")) ||
    (wake !== undefined && !wake.startsWith("/"))
  ) {
    console.error(usage);
    return 2;
  }
  const child = spawn(runner!, [...prefix, bin, "bridge", "--guest", name, runtime], {
    stdio: ["inherit", "pipe", "inherit"],
  });
  const closed = new Promise<number>((resolve) => {
    child.once("error", (error) => {
      console.error(error.message);
      resolve(1);
    });
    child.once("close", (code) => resolve(code ?? 1));
  });
  const stop = () => child.kill("SIGTERM");
  process.once("SIGTERM", stop);
  process.once("SIGINT", stop);
  let waking = false;
  let again = false;
  const notify = () => {
    if (!wake) return;
    if (waking) {
      again = true;
      return;
    }
    waking = true;
    execFile(wake, [], { timeout: 5000 }, (error) => {
      waking = false;
      if (error) console.error("Bridge host wake failed");
      if (again) {
        again = false;
        notify();
      }
    }).stdin?.end();
  };
  try {
    const lines = createInterface({ input: child.stdout, crlfDelay: Infinity });
    for await (const line of lines) {
      let item: { event?: unknown };
      try {
        item = JSON.parse(line) as { event?: unknown };
      } catch {
        continue;
      }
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
