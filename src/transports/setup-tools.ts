/**
 * Shared tool registration for all transports.
 *
 * Both stdio and HTTP entrypoints call this to register
 * the same set of MCP tools on a server instance.
 */

import type { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import type { CallToolResult, ToolAnnotations } from "@modelcontextprotocol/sdk/types.js";
import { getObjectShape, type AnyObjectSchema } from "@modelcontextprotocol/sdk/server/zod-compat.js";
import type { RedisClient } from "../mcp-server/redis-client.js";
import { channelClaudeDirectory, channelRuntimeIdentity, registerAgentSchema, registerAgent } from "../mcp-server/tools/register-agent.js";
import { sendMessageSchema, sendMessage } from "../mcp-server/tools/send-message.js";
import { receiveMessageSchema, receiveMessage } from "../mcp-server/tools/receive-message.js";
import { LIST_AGENTS_DESCRIPTION, listAgents, listAgentsSchema } from "../mcp-server/tools/list-agents.js";
import { queueStatusSchema, getQueueStatus } from "../mcp-server/tools/queue-status.js";
import {
  unregisterAgent,
  unregisterAgentSchema,
} from "../mcp-server/tools/unregister-agent.js";
import {
  closeSession,
  closeSessionSchema,
} from "../mcp-server/tools/close-session.js";
import { custodyClaimSchema, custodyClaim } from "../mcp-server/tools/custody-claim.js";
import {
  custodyReleaseSchema,
  custodyRelease,
} from "../mcp-server/tools/custody-release.js";
import { custodyStatusSchema, custodyStatus } from "../mcp-server/tools/custody-status.js";
import { actorRegisterSchema, actorRegister } from "../mcp-server/tools/actor-register.js";
import { actorStatusSchema, actorStatus } from "../mcp-server/tools/actor-status.js";
import { claimTasksSchema, claimTasks } from "../mcp-server/tools/claim-tasks.js";
import {
  acknowledgeTasksSchema,
  acknowledgeTasks,
} from "../mcp-server/tools/acknowledge-tasks.js";
import { acknowledgeMessagesSchema, acknowledgeMessages } from "../mcp-server/tools/acknowledge-messages.js";
import { renewClaimSchema, renewClaim } from "../mcp-server/tools/renew-claim.js";
import { dlqStatusSchema, dlqStatus } from "../mcp-server/tools/dlq-status.js";
import { dlqRequeueSchema, dlqRequeue } from "../mcp-server/tools/dlq-requeue.js";
import { listMyClaimsSchema, listMyClaims } from "../mcp-server/tools/list-my-claims.js";
import { stableToolError } from "../mcp-server/tool-result.js";
import { InboxEvents } from "../core/inbox-events.js";
import { traceAcknowledged, traceClaimed, traceMessagesAcknowledged, traceReplySent } from "../mcp-server/tool-trace.js";

/**
 * Machine-readable MCP annotations mirroring the prose [safety: ...] prefixes.
 * Clients such as Codex classify tool calls for approval from these hints, not
 * from prose; keep each mapping in sync with the handler's actual state effects.
 */
const READ_ONLY = { readOnlyHint: true } as const;
const WRITABLE = { readOnlyHint: false } as const;
const DESTRUCTIVE = { readOnlyHint: false, destructiveHint: true } as const;
const IDEMPOTENT_WRITE = { readOnlyHint: false, idempotentHint: true } as const;

export const GPTQUEUE_INSTRUCTIONS =
  "Every interactive agent MUST connect to GPTQueue at startup. Use the registration provided by this connection or its current shell hook. If neither exists, call register_agent once with role both and a short description, following its naming rules. Keep the returned session_id private. Never reuse a parent or sibling session after a fork. If registration fails, report the error and stay unregistered until resolved. " +
  "GPTQueue is an external/shared Redis-backed coordination plane. Choose it instead of native in-session collaboration; do not operate both for the same workflow. Register before session-scoped calls, retain the returned session_id for stateless reconnection, use idempotency_key when retrying sends, and prefer close_session over destructive unregister_agent when preserving the mailbox matters. Agent names are exclusive: registering a name a live session holds fails with AGENT_NAME_HELD unless both registrants pass shared: true. receive_message is deprecated: it is at-most-once (a message popped by a session that then fails is lost); consume with claim_tasks and acknowledge_tasks instead.";

/** D3: receive_message keeps working but is deprecated as at-most-once. */
export const RECEIVE_MESSAGE_DESCRIPTION =
  "[safety: writable] DEPRECATED: at-most-once. Receives and consumes (destructively pops) the next message from this agent's GPTQueue inbox, strictly FIFO (the head, whatever its type); a message is lost if this session fails after the pop. Use claim_tasks and acknowledge_tasks for at-least-once delivery. Returns the message or timeout.";

export const REGISTER_AGENT_DESCRIPTION =
  "[safety: writable] Register this agent and create a new durable session. Names are exclusive by default: a name held by a live session is refused with AGENT_NAME_HELD (details: name, holder_session_tag, holder_liveness_verifiable, holder_lease_ttl_ms; the holder's session id is never disclosed); a dead holder is taken over with an audit event. Pass shared: true (on every registrant) to share a name. Re-registration is not idempotent: it creates a new session; renaming also migrates pending messages. Optional runtime_identity (client, runtime_id, working_directory) names the stable runtime behind this client so a fresh registration after a restart can still answer tasks received before it; it is not a secret or credential and persists for later calls on this connection.";

async function safeToolCall<T>(call: () => Promise<T>) {
  try {
    return await call();
  } catch (error) {
    return stableToolError(error);
  }
}


/**
 * The tool catalog as data: the single source of truth for each tool's name,
 * description, input schema and safety annotations.
 *
 * `registerTools` registers from it against a real RedisClient (direct mode
 * and inside the daemon), and the daemon-mode stdio proxy
 * (src/mcp-server/daemon-proxy.ts) registers the SAME entries with a
 * forwarding body, so the two catalogs cannot drift apart.
 *
 * `shape` vs `strict` matters: most tools pass `schema.shape` (a Zod raw
 * shape). `acknowledge_messages` must pass the whole strict schema or the SDK
 * would wrap the shape in a non-strict object and strip unknown fields.
 */
export interface ToolCatalogEntry {
  readonly name: string;
  readonly description: string;
  readonly schema: AnyObjectSchema;
  /** "shape": register `schema.shape`; "strict": register `schema` itself. */
  readonly registration: "shape" | "strict";
  readonly annotations: ToolAnnotations;
}

export const TOOL_CATALOG: readonly ToolCatalogEntry[] = Object.freeze([
  { name: "register_agent", description: REGISTER_AGENT_DESCRIPTION, schema: registerAgentSchema, registration: "shape", annotations: WRITABLE },
  { name: "send_message", description: "[safety: writable] Send a message to another GPTQueue inbox. Supply idempotency_key for safely retryable delivery. A full inbox fails with retryable QUEUE_FULL and a reason (waking_full, full or oversize).", schema: sendMessageSchema, registration: "shape", annotations: WRITABLE },
  { name: "receive_message", description: RECEIVE_MESSAGE_DESCRIPTION, schema: receiveMessageSchema, registration: "shape", annotations: WRITABLE },
  { name: "list_agents", description: LIST_AGENTS_DESCRIPTION + " Works before registration.", schema: listAgentsSchema, registration: "shape", annotations: READ_ONLY },
  { name: "get_queue_status", description: "[safety: readonly] Get queue depth, max_size and the waking/quiet entry counts and dead-lettered counts (dead_lettered_count, dead_lettered_dropped) for an agent or all agents. Works before registration.", schema: queueStatusSchema, registration: "shape", annotations: READ_ONLY },
  { name: "close_session", description: "[safety: writable] Close the current GPTQueue session while preserving its mailbox for reconnection.", schema: closeSessionSchema, registration: "shape", annotations: IDEMPOTENT_WRITE },
  { name: "unregister_agent", description: "[safety: destructive] Unregister this GPTQueue agent and permanently delete its queue data.", schema: unregisterAgentSchema, registration: "shape", annotations: DESTRUCTIVE },
  { name: "custody_claim", description: "[safety: writable] Claim custody of a worktree for this session. Handles initial claim, graceful re-claim, and successor takeover (forfeited worktrees require an inventory).", schema: custodyClaimSchema, registration: "shape", annotations: WRITABLE },
  { name: "custody_release", description: "[safety: writable] Release a held worktree, recording a structured handoff for the next custodian. Only the current custodian session may release.", schema: custodyReleaseSchema, registration: "shape", annotations: WRITABLE },
  { name: "custody_status", description: "[safety: readonly] Inspect a worktree's custody record, or list every stored record. Expired leases are forfeited lazily. Works before registration.", schema: custodyStatusSchema, registration: "shape", annotations: READ_ONLY },
  { name: "actor_register", description: "[safety: writable] Register a durable actor profile and launch contract in the shared actor directory, owned by the calling session. Purely additive alongside register_agent.", schema: actorRegisterSchema, registration: "shape", annotations: WRITABLE },
  { name: "actor_status", description: "[safety: readonly] Classify a durable actor's runtime presence (active/idle/starting/offline_* states) from its launch contract, live sessions, and any outstanding wake lease. Works before registration.", schema: actorStatusSchema, registration: "shape", annotations: READ_ONLY },
  { name: "claim_tasks", description: "[safety: writable] Atomically claim up to max_batch messages from your own durable inbox as an at-least-once delivery batch for the calling session. Waking mail (tasks, and replies to your own outstanding requests) comes before quiet mail (status, ping, stale replies), arrival order within each. Returns the claim (claim_id, tasks, expires_at) or an explicit empty-batch result when nothing is pending.", schema: claimTasksSchema, registration: "shape", annotations: WRITABLE },
  { name: "acknowledge_tasks", description: "[safety: writable] Acknowledge a claim_id returned by claim_tasks, confirming delivery of that batch. Only the claiming session may acknowledge its own claim; acknowledged tasks are not re-delivered.", schema: acknowledgeTasksSchema, registration: "shape", annotations: WRITABLE },
  { name: "acknowledge_messages", description: "[safety: writable] Acknowledge selected messages (message_ids, 1-16) of a claim_id held by this session, leaving the rest claimed with the same expiry. Use acknowledge_tasks to acknowledge a whole claim. A claim emptied this way is deleted. Empty, duplicate or unknown ids, or an ambiguous claim, are refused with nothing changed.", schema: acknowledgeMessagesSchema, registration: "strict", annotations: WRITABLE },
  { name: "renew_claim", description: "[safety: writable] Renew an outstanding claim_id returned by claim_tasks, extending its expiry by ttl_seconds (default 300, range 1-3600). Only the owning session may renew; the extension is capped by the claim's provisional lifetime budget so an endlessly-renewing runtime cannot hold a batch forever.", schema: renewClaimSchema, registration: "shape", annotations: WRITABLE },
  { name: "dlq_status", description: "[safety: readonly] List the calling agent's dead-letter queue (DLQ) entries, newest first. A message is dead-lettered after repeated unacknowledged recovery cycles (a provisional policy).", schema: dlqStatusSchema, registration: "shape", annotations: READ_ONLY },
  { name: "dlq_requeue", description: "[safety: writable] Move one dead-lettered message (by message_id from dlq_status) from the calling agent's DLQ back to the tail of its own inbox with a fresh recovery budget.", schema: dlqRequeueSchema, registration: "shape", annotations: WRITABLE },
  { name: "list_my_claims", description: "[safety: readonly] List the calling session's own outstanding (non-expired) claims with claim_id, lease timing and task count — the recovery surface after compaction, so a lost claim_id can still be renewed, replied to and acknowledged. No task payloads are returned.", schema: listMyClaimsSchema, registration: "shape", annotations: READ_ONLY },
]);

/** Look up one catalog entry by tool name. */
export const toolByName = (name: string): ToolCatalogEntry | undefined => TOOL_CATALOG.find((t) => t.name === name);

/**
 * Register one catalog entry on `server` with the given handler, honouring
 * shape-vs-strict. Shared by direct mode, the daemon, and the daemon-mode
 * stdio proxy, so every surface presents an identical catalog.
 */
export function registerCatalogTool(
  server: McpServer,
  entry: ToolCatalogEntry,
  handler: (params: Record<string, never>, extra: { signal: AbortSignal; _meta?: Record<string, unknown> }) => Promise<CallToolResult>
): void {
  if (entry.registration === "strict") {
    server.registerTool(entry.name, { description: entry.description, inputSchema: entry.schema, annotations: entry.annotations }, handler as never);
  } else {
    // The SDK's own accessor returns the raw shape for a Zod v3 or v4 object.
    server.tool(entry.name, entry.description, getObjectShape(entry.schema) ?? {}, entry.annotations, handler as never);
  }
}
export function registerTools(server: McpServer, redisClient: RedisClient): void {
  // Same trace stages as the registered-shell runtime tools (AC-3/LT-0 parity).
  const events = new InboxEvents(redisClient.adapterConnection);
  registerCatalogTool(server, toolByName("register_agent")!, async (params, extra) =>
    safeToolCall(() => registerAgent(redisClient, registerAgentSchema.parse(params), channelRuntimeIdentity(extra._meta), channelClaudeDirectory(extra._meta)))
  );

  registerCatalogTool(server, toolByName("send_message")!, async (params) => safeToolCall(async () => {
      const parsed = sendMessageSchema.parse(params);
      const result = await sendMessage(redisClient, parsed);
      const sender = redisClient.agentName;
      if (sender) await traceReplySent(events, sender, result.structuredContent as Record<string, unknown> | undefined, parsed);
      return result;
    })
  );

  registerCatalogTool(server, toolByName("receive_message")!, // The request signal ends the receive's blocking pop when the MCP client
    // cancels the call or its session closes.
    async (params, extra) =>
      safeToolCall(() => receiveMessage(redisClient, receiveMessageSchema.parse(params), extra.signal))
  );

  registerCatalogTool(server, toolByName("list_agents")!, async (params) => safeToolCall(() => listAgents(redisClient, listAgentsSchema.parse(params)))
  );

  registerCatalogTool(server, toolByName("get_queue_status")!, async (params) => safeToolCall(() => getQueueStatus(redisClient, queueStatusSchema.parse(params)))
  );

  registerCatalogTool(server, toolByName("close_session")!, async (params) => safeToolCall(() => closeSession(redisClient, closeSessionSchema.parse(params)))
  );

  registerCatalogTool(server, toolByName("unregister_agent")!, async (params) =>
      safeToolCall(() => unregisterAgent(redisClient, unregisterAgentSchema.parse(params)))
  );

  registerCatalogTool(server, toolByName("custody_claim")!, async (params) => safeToolCall(() => custodyClaim(redisClient, custodyClaimSchema.parse(params)))
  );

  registerCatalogTool(server, toolByName("custody_release")!, async (params) => safeToolCall(() => custodyRelease(redisClient, custodyReleaseSchema.parse(params)))
  );

  registerCatalogTool(server, toolByName("custody_status")!, async (params) => safeToolCall(() => custodyStatus(redisClient, custodyStatusSchema.parse(params)))
  );

  registerCatalogTool(server, toolByName("actor_register")!, async (params) => safeToolCall(() => actorRegister(redisClient, actorRegisterSchema.parse(params)))
  );

  registerCatalogTool(server, toolByName("actor_status")!, async (params) => safeToolCall(() => actorStatus(redisClient, actorStatusSchema.parse(params)))
  );

  registerCatalogTool(server, toolByName("claim_tasks")!, async (params) => safeToolCall(async () => {
      const result = await claimTasks(redisClient, claimTasksSchema.parse(params));
      const claim = (result.structuredContent as Record<string, unknown> | undefined)?.claim as Record<string, unknown> | null | undefined;
      if (claim && typeof claim.actor_id === "string") await traceClaimed(events, claim.actor_id, claim);
      return result;
    })
  );

  registerCatalogTool(
    server,
    toolByName("acknowledge_tasks")!,
    async (params) => safeToolCall(async () => {
      const parsed = acknowledgeTasksSchema.parse(params);
      const result = await acknowledgeTasks(redisClient, parsed);
      const agent = redisClient.agentName;
      if (!result.isError && agent) await traceAcknowledged(events, agent, parsed.claim_id);
      return result;
    })
  );

  // registerTool with the whole strict schema (not .shape): the SDK would
  // otherwise wrap the shape in a non-strict object and strip unknown fields.
  registerCatalogTool(server, toolByName("acknowledge_messages")!, async (params) => safeToolCall(async () => {
      const parsed = acknowledgeMessagesSchema.parse(params);
      const result = await acknowledgeMessages(redisClient, parsed);
      const agent = redisClient.agentName;
      if (!result.isError && agent) await traceMessagesAcknowledged(events, agent, parsed.claim_id, parsed.message_ids);
      return result;
    })
  );

  registerCatalogTool(
    server,
    toolByName("renew_claim")!,
    async (params) => safeToolCall(() => renewClaim(redisClient, renewClaimSchema.parse(params)))
  );

  registerCatalogTool(server, toolByName("dlq_status")!, async (params) => safeToolCall(() => dlqStatus(redisClient, dlqStatusSchema.parse(params)))
  );

  registerCatalogTool(server, toolByName("dlq_requeue")!, async (params) => safeToolCall(() => dlqRequeue(redisClient, dlqRequeueSchema.parse(params)))
  );

  registerCatalogTool(server, toolByName("list_my_claims")!, async (params) => safeToolCall(() => listMyClaims(redisClient, listMyClaimsSchema.parse(params)))
  );
}
