/**
 * Multiplexed stdio MCP server (`bin/gptqueue-agy-mcp`) for Antigravity CLI (`agy`).
 *
 * Architectural & security invariants (REQ-04, REQ-05, REQ-15, REQ-20):
 * 1. Starts unregistered by default so the shared Language Server MCP process
 *    never pre-empts or squats a conversation mailbox (`agy-<repo>`) before
 *    `gptqueue-agy-attach` runs.
 * 2. Isolates every caller-supplied `session_id` onto its own per-session
 *    `RedisClient` instance (with serialized per-session dispatch and no
 *    duplicate lease-refresh timer), while keeping `baseClient` unregistered.
 *    Omitting `session_id` on a session-bound tool ALWAYS hits `baseClient` and
 *    fails cleanly with `AGENT_NOT_REGISTERED` instead of leaking or inheriting
 *    another conversation's cached `session_id` (T1.2, T1.3).
 * 3. Restricts `close_session` and `unregister_agent` on the shared AGY MCP
 *    surface by default (unless `GPTQ_AGY_ALLOW_SESSION_MUTATION=1`, OPEN-1 /
 *    REQ-05 / T1.5) so one conversation cannot terminate another conversation's
 *    sentinel-owned session.
 * 4. On MCP server exit, disconnects borrowed per-`session_id` clients WITHOUT
 *    calling `closeCurrentSession()` so sentinel-owned sessions stay alive.
 */
import { randomUUID } from "node:crypto";
import { readFileSync } from "node:fs";
import { isAbsolute, resolve } from "node:path";
import { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import { StdioServerTransport } from "@modelcontextprotocol/sdk/server/stdio.js";
import { z } from "zod";
import { matchNamesFile } from "../claude/agent-name.js";
import { AgentDiagnostics } from "../core/agent-diagnostics.js";
import { InboxEvents } from "../core/inbox-events.js";
import { RedisClient } from "../mcp-server/redis-client.js";
import { stableToolError, toolResult } from "../mcp-server/tool-result.js";
import { bindSession } from "../mcp-server/tools/session-binding.js";
import { traceAcknowledged, traceClaimed, traceMessagesAcknowledged, traceReplySent } from "../mcp-server/tool-trace.js";
import { acknowledgeMessages, acknowledgeMessagesSchema } from "../mcp-server/tools/acknowledge-messages.js";
import { acknowledgeTasks, acknowledgeTasksSchema } from "../mcp-server/tools/acknowledge-tasks.js";
import { actorRegister, actorRegisterSchema } from "../mcp-server/tools/actor-register.js";
import { actorStatus, actorStatusSchema } from "../mcp-server/tools/actor-status.js";
import { claimTasks, claimTasksSchema } from "../mcp-server/tools/claim-tasks.js";
import { closeSession, closeSessionSchema } from "../mcp-server/tools/close-session.js";
import { custodyClaim, custodyClaimSchema } from "../mcp-server/tools/custody-claim.js";
import { custodyRelease, custodyReleaseSchema } from "../mcp-server/tools/custody-release.js";
import { custodyStatus, custodyStatusSchema } from "../mcp-server/tools/custody-status.js";
import { dlqRequeue, dlqRequeueSchema } from "../mcp-server/tools/dlq-requeue.js";
import { dlqStatus, dlqStatusSchema } from "../mcp-server/tools/dlq-status.js";
import { LIST_AGENTS_DESCRIPTION, listAgents, listAgentsSchema } from "../mcp-server/tools/list-agents.js";
import { listMyClaims, listMyClaimsSchema } from "../mcp-server/tools/list-my-claims.js";
import { getQueueStatus, queueStatusSchema } from "../mcp-server/tools/queue-status.js";
import { receiveMessage, receiveMessageSchema } from "../mcp-server/tools/receive-message.js";
import { registerAgent, registerAgentSchema } from "../mcp-server/tools/register-agent.js";
import { renewClaim, renewClaimSchema } from "../mcp-server/tools/renew-claim.js";
import { sendMessage, sendMessageSchema } from "../mcp-server/tools/send-message.js";
import { unregisterAgent, unregisterAgentSchema } from "../mcp-server/tools/unregister-agent.js";
import {
  GPTQUEUE_INSTRUCTIONS,
  RECEIVE_MESSAGE_DESCRIPTION,
} from "../transports/setup-tools.js";
import { VERSION } from "../version.js";
import { checkResolvedRedisUrl } from "../core/redis-url.js";
import {
  agyNamesFile,
  agyRuntimeDir,
  deriveConversationFallbackName,
  deriveDefaultAgyName,
  detectAgyWorkerAncestor,
  isValidFixedMailboxName,
} from "./argv.js";

export {
  agyNamesFile,
  agyRuntimeDir,
  classifyAgyArgv,
  deriveConversationFallbackName,
  deriveDefaultAgyName,
  detectAgyWorkerAncestor,
  isValidFixedMailboxName,
  isValidGeneratedMailboxName,
  isValidMailboxName,
  parseCmdlineBytes,
} from "./argv.js";

const CLAUDE_ENV_KEYS: readonly string[] = Object.freeze([
  "CLAUDE_SESSION_ID",
  "CLAUDE_CODE_SESSION_ID",
  "CLAUDE_PROJECT_DIR",
  "GPTQ_CLAUDE_PID",
  "CLAUDE_CODE_ENTRYPOINT",
  "GPTQ_CLAUDE_SESSION_RECORD",
]);

export type PreparedAgyEnvironment =
  | Readonly<{ mode: "worker"; env: NodeJS.ProcessEnv; warnings: readonly string[] }>
  | Readonly<{ mode: "invalid_explicit_name"; error: string; env: NodeJS.ProcessEnv; warnings: readonly string[] }>
  | Readonly<{
      mode: "multiplexed";
      suggestedMailbox: string;
      explicitName: string | null;
      env: NodeJS.ProcessEnv;
      warnings: readonly string[];
    }>;

/**
 * Pure environment sanitizer for `bin/gptqueue-agy-mcp`.
 * Strips inherited `CLAUDE_*` variables, validates any explicit `GPTQ_AGENT_NAME`,
 * and leaves `GPTQ_AGENT_NAME` unbound on the shared MCP process so startup never
 * pre-empts per-conversation `gptqueue-agy-attach` registration (REQ-15, REQ-20).
 */
export const prepareAgyEnvironment = (
  rawEnv: NodeJS.ProcessEnv,
  cwd: string = process.cwd(),
  deps: Readonly<{
    uid?: number | string;
    detectWorker?: () => boolean;
    readNamesFile?: (path: string) => string;
    topResolver?: (dir: string) => string;
  }> = {},
): PreparedAgyEnvironment => {
  const env: NodeJS.ProcessEnv = { ...rawEnv };
  const explicitName = env.GPTQ_AGENT_NAME ?? "";

  for (const key of CLAUDE_ENV_KEYS) {
    delete env[key];
  }

  env.REDIS_URL ||= "redis://127.0.0.1:6379/0";
  env.GPTQ_AGY_RUNTIME_DIR = agyRuntimeDir(env, deps.uid);
  const namesPath = agyNamesFile(env);
  env.GPTQ_AGY_NAMES_FILE = namesPath;

  const isAncestorWorker = (deps.detectWorker ?? detectAgyWorkerAncestor)();
  const isWorker =
    env.GPTQUEUE_WORKER === "1" ||
    (env.GPTQUEUE_WORKER !== "0" && explicitName === "" && isAncestorWorker);

  if (isWorker) {
    env.GPTQUEUE_WORKER = "1";
    delete env.GPTQ_AGENT_NAME;
    return Object.freeze({ mode: "worker", env, warnings: Object.freeze([]) });
  }

  if (explicitName !== "") {
    if (!isValidFixedMailboxName(explicitName)) {
      return Object.freeze({
        mode: "invalid_explicit_name",
        error: `GPTQ_AGENT_NAME '${explicitName}' is invalid, reserved, or uses reserved prefix 'gptqueue-shell-'`,
        env,
        warnings: Object.freeze([]),
      });
    }
    delete env.GPTQ_AGENT_NAME;
    return Object.freeze({
      mode: "multiplexed",
      suggestedMailbox: explicitName,
      explicitName,
      env,
      warnings: Object.freeze([]),
    });
  }

  let mapped: string | null = null;
  try {
    const readNames = deps.readNamesFile ?? ((p: string) => readFileSync(p, "utf8"));
    mapped = matchNamesFile(resolve(cwd), readNames(namesPath));
  } catch {
    mapped = null;
  }

  const warnings: string[] = [];
  if (mapped !== null && !isValidFixedMailboxName(mapped)) {
    warnings.push(`ignoring invalid agy-agent-names.tsv entry '${mapped}'`);
    mapped = null;
  }

  const suggestedMailbox = mapped ?? deriveDefaultAgyName(cwd, deps.topResolver);
  delete env.GPTQ_AGENT_NAME;
  return Object.freeze({
    mode: "multiplexed",
    suggestedMailbox,
    explicitName: null,
    env,
    warnings: Object.freeze(warnings),
  });
};

const READ_ONLY = { readOnlyHint: true } as const;
const WRITABLE = { readOnlyHint: false } as const;
const DESTRUCTIVE = { readOnlyHint: false, destructiveHint: true } as const;
const IDEMPOTENT_WRITE = { readOnlyHint: false, idempotentHint: true } as const;

const MAX_POOLED_SESSION_CLIENTS = 32;

export type AgyClientRouter = Readonly<{
  baseClient: RedisClient;
  createOwnedClient: () => RedisClient;
  withSessionClient: <T>(sessionId: string | undefined, fn: (client: RedisClient) => Promise<T>) => Promise<T>;
  recordOwnedSession: (sessionId: string, client: RedisClient) => void;
  shutdownAll: () => Promise<void>;
}>;

/**
 * Isolated per-`session_id` `RedisClient` router for a shared AGY MCP process.
 * - `sessionId === undefined` runs against the unregistered `baseClient` (unless
 *   an explicit `register_agent` call registered one directly in worker/manual mode),
 *   preventing cross-conversation `session_id` bleed (T1.2, T1.3).
 * - Borrowed sentinel `session_id`s never run a second lease-refresh timer and
 *   are NEVER closed via `closeCurrentSession()` when the MCP server exits.
 */
export const createAgyClientRouter = (redisUrl?: string): AgyClientRouter => {
  const baseClient = new RedisClient(null, redisUrl);
  const borrowed = new Map<string, RedisClient>();
  const owned = new Map<string, RedisClient>();
  const queues = new Map<string, Promise<unknown>>();

  const serialize = async <T>(key: string, work: () => Promise<T>): Promise<T> => {
    const prev = queues.get(key) ?? Promise.resolve();
    const next = prev.then(work, work);
    queues.set(
      key,
      next.then(
        () => undefined,
        () => undefined,
      ),
    );
    return next;
  };

  const getOrCreateBorrowed = (sessionId: string): RedisClient => {
    const ownedClient = owned.get(sessionId);
    if (ownedClient) return ownedClient;
    const existing = borrowed.get(sessionId);
    if (existing) {
      // Refresh LRU position
      borrowed.delete(sessionId);
      borrowed.set(sessionId, existing);
      return existing;
    }
    if (borrowed.size >= MAX_POOLED_SESSION_CLIENTS) {
      const oldestKey = borrowed.keys().next().value;
      if (oldestKey !== undefined) {
        const evicted = borrowed.get(oldestKey);
        borrowed.delete(oldestKey);
        void evicted?.shutdown().catch(() => undefined);
      }
    }
    const created = new RedisClient(null, redisUrl, { backgroundRefresh: false });
    borrowed.set(sessionId, created);
    return created;
  };

  const withSessionClient = async <T>(
    sessionId: string | undefined,
    fn: (client: RedisClient) => Promise<T>,
  ): Promise<T> => {
    if (!sessionId) {
      return serialize("__base__", () => fn(baseClient));
    }
    return serialize(sessionId, async () => {
      const client = getOrCreateBorrowed(sessionId);
      try {
        return await fn(client);
      } finally {
        if (!owned.has(sessionId)) {
          // Sentinel daemon owns lease & heartbeat refresh for attached conversations.
          client.stopBackgroundRefresh();
        }
      }
    });
  };

  const createOwnedClient = (): RedisClient => new RedisClient(null, redisUrl);

  const recordOwnedSession = (sessionId: string, client: RedisClient): void => {
    owned.set(sessionId, client);
  };

  const shutdownAll = async (): Promise<void> => {
    const tasks: Promise<unknown>[] = [];
    for (const client of owned.values()) {
      tasks.push(
        (async () => {
          if (client.registered) {
            await client.closeCurrentSession().catch(() => undefined);
          }
          await client.shutdown().catch(() => undefined);
        })(),
      );
    }
    for (const client of borrowed.values()) {
      tasks.push(client.shutdown().catch(() => undefined));
    }
    tasks.push(baseClient.shutdown().catch(() => undefined));
    borrowed.clear();
    owned.clear();
    await Promise.race([
      Promise.allSettled(tasks),
      new Promise<void>((r) => setTimeout(r, 1_500).unref()),
    ]);
  };

  return Object.freeze({
    baseClient,
    createOwnedClient,
    withSessionClient,
    recordOwnedSession,
    shutdownAll,
  });
};

const safeToolCall = async <T>(call: () => Promise<T>) => {
  try {
    return await call();
  } catch (error) {
    const result = stableToolError(error);
    const detail = result.structuredContent.error;
    if (!detail || typeof detail !== "object" || !("code" in detail) || !("message" in detail)) return result;
    if (detail.code !== "AGENT_NOT_REGISTERED" && detail.code !== "SESSION_UNAVAILABLE") return result;
    return toolResult({ status: "error", error: { ...detail,
      message: detail.message + " " + AGY_CONNECT } }, true);
  }
};

export type RegisterAgyToolsOptions = Readonly<{
  allowSessionMutation?: boolean;
  cwd?: string;
}>;

/**
 * Register the AGY MCP tool catalog onto `server`, routing every session-scoped
 * tool through `router.withSessionClient(params.session_id, ...)` and omitting
 * `close_session` / `unregister_agent` unless `allowSessionMutation` is enabled
 * (REQ-04, REQ-05, T1.5).
 */
export const registerAgyMcpTools = (
  server: McpServer,
  router: AgyClientRouter,
  options: RegisterAgyToolsOptions = {},
): void => {
  const events = new InboxEvents(router.baseClient.adapterConnection);

  const registration = registerAgentSchema.extend({
    name: registerAgentSchema.shape.name.refine(isValidFixedMailboxName, "Reserved or invalid AGY role name")
      .optional().describe("Omit for server-assigned identity. Only specify an explicitly assigned fixed role."),
    working_directory: z.string().max(4096).refine(dir => isAbsolute(dir) && !dir.includes("\0"))
      .optional().describe("Absolute conversation workspace for naming. Defaults to server directory."),
    shared: z.literal(false).optional(),
  });
  server.tool(
    "register_agent",
    "[safety: writable] Standalone registration only. Omit name for a unique AGY mailbox. A live fixed name is refused. Use the returned name as expected_sender.",
    registration.shape,
    WRITABLE,
    async (params) =>
      safeToolCall(async () => {
        const { working_directory, ...parsed } = registration.parse(params);
        // The workspace is a label only. Never execute Git in a caller-supplied path.
        const dir = working_directory ?? parsed.runtime_identity?.working_directory ?? options.cwd ?? process.cwd();
        const name = parsed.name ?? deriveConversationFallbackName(dir, randomUUID(), path => path);
        const dedicated = router.createOwnedClient();
        try {
          // The Redis session transaction checks occupancy and claims the name atomically.
          const result = await registerAgent(dedicated, { ...parsed, name, shared: false });
          if (dedicated.sessionId) router.recordOwnedSession(dedicated.sessionId, dedicated);
          return result;
        } finally {
          if (!dedicated.sessionId) await dedicated.shutdown().catch(() => undefined);
        }
      }),
  );

  const agySend = sendMessageSchema.extend({
    expected_sender: sendMessageSchema.shape.to.optional().describe(
      "Required for tasks (including omitted type). Exact mailbox from this conversation's own hook or registration. Never use a parent's identity.",
    ),
  });
  server.tool(
    "send_message",
    "[safety: writable] Tasks require expected_sender and session_id from this conversation. Replies return to that mailbox. Status and ping do not wake the recipient.",
    agySend.shape,
    WRITABLE,
    async (params) =>
      safeToolCall(async () => {
        const { expected_sender, ...parsed } = agySend.parse(params);
        return router.withSessionClient(parsed.session_id, async (client) => {
          const { agent } = await bindSession(client, parsed.session_id);
          if (parsed.type === "task" && !expected_sender) {
            return toolResult({ status: "error", error: { code: "EXPECTED_SENDER_REQUIRED",
              message: "Supply expected_sender from this conversation's own registration. " + AGY_CONNECT } }, true);
          }
          if (expected_sender !== undefined && expected_sender !== agent) {
            return toolResult({ status: "error", error: { code: "SENDER_MISMATCH",
              message: "Session does not match expected_sender. Nothing sent. " + AGY_CONNECT } }, true);
          }
          const result = await sendMessage(client, parsed);
          const sender = client.agentName;
          if (sender) {
            await traceReplySent(
              events,
              sender,
              result.structuredContent as Record<string, unknown> | undefined,
              parsed,
            );
          }
          return result;
        });
      }),
  );

  server.tool(
    "receive_message",
    RECEIVE_MESSAGE_DESCRIPTION,
    receiveMessageSchema.shape,
    WRITABLE,
    async (params, extra) =>
      safeToolCall(async () => {
        const parsed = receiveMessageSchema.parse(params);
        return router.withSessionClient(parsed.session_id, (client) =>
          receiveMessage(client, parsed, extra.signal),
        );
      }),
  );

  server.tool(
    "list_agents",
    `${LIST_AGENTS_DESCRIPTION} Works before registration.`,
    listAgentsSchema.shape,
    READ_ONLY,
    async (params) =>
      safeToolCall(() => listAgents(router.baseClient, listAgentsSchema.parse(params))),
  );

  server.tool(
    "get_queue_status",
    "[safety: readonly] Get queue depth, max_size, waking/quiet counts, and dead-letter counts. Works before registration.",
    queueStatusSchema.shape,
    READ_ONLY,
    async (params) =>
      safeToolCall(() => getQueueStatus(router.baseClient, queueStatusSchema.parse(params))),
  );

  if (options.allowSessionMutation === true) {
    server.tool(
      "close_session",
      "[safety: writable] Close the current GPTQueue session while preserving its mailbox.",
      closeSessionSchema.shape,
      IDEMPOTENT_WRITE,
      async (params) =>
        safeToolCall(async () => {
          const parsed = closeSessionSchema.parse(params);
          return router.withSessionClient(parsed.session_id, (client) => closeSession(client, parsed));
        }),
    );

    server.tool(
      "unregister_agent",
      "[safety: destructive] Unregister this GPTQueue agent and permanently delete its queue data.",
      unregisterAgentSchema.shape,
      DESTRUCTIVE,
      async (params) =>
        safeToolCall(async () => {
          const parsed = unregisterAgentSchema.parse(params);
          return router.withSessionClient(parsed.session_id, (client) => unregisterAgent(client, parsed));
        }),
    );
  }

  server.tool(
    "custody_claim",
    "[safety: writable] Claim custody of a worktree for this session.",
    custodyClaimSchema.shape,
    WRITABLE,
    async (params) =>
      safeToolCall(async () => {
        const parsed = custodyClaimSchema.parse(params);
        return router.withSessionClient(parsed.session_id, (client) => custodyClaim(client, parsed));
      }),
  );

  server.tool(
    "custody_release",
    "[safety: writable] Release a held worktree, recording a structured handoff.",
    custodyReleaseSchema.shape,
    WRITABLE,
    async (params) =>
      safeToolCall(async () => {
        const parsed = custodyReleaseSchema.parse(params);
        return router.withSessionClient(parsed.session_id, (client) => custodyRelease(client, parsed));
      }),
  );

  server.tool(
    "custody_status",
    "[safety: readonly] Inspect a worktree's custody record, or list stored records. Works before registration.",
    custodyStatusSchema.shape,
    READ_ONLY,
    async (params) =>
      safeToolCall(() => custodyStatus(router.baseClient, custodyStatusSchema.parse(params))),
  );

  server.tool(
    "actor_register",
    "[safety: writable] Register or update a durable actor profile in the actor directory.",
    actorRegisterSchema.shape,
    WRITABLE,
    async (params) =>
      safeToolCall(async () => {
        const parsed = actorRegisterSchema.parse(params);
        return router.withSessionClient((parsed as { session_id?: string }).session_id, (client) =>
          actorRegister(client, parsed),
        );
      }),
  );

  server.tool(
    "actor_status",
    "[safety: readonly] Inspect a durable actor's presence and directory profile.",
    actorStatusSchema.shape,
    READ_ONLY,
    async (params) =>
      safeToolCall(() => actorStatus(router.baseClient, actorStatusSchema.parse(params))),
  );

  server.tool(
    "claim_tasks",
    "[safety: writable] Atomically claim a batch of pending messages for at-least-once processing, waking mail (tasks, owned replies) before quiet mail, FIFO within each. Pass session_id from the conversation hook.",
    claimTasksSchema.shape,
    WRITABLE,
    async (params) =>
      safeToolCall(async () => {
        const parsed = claimTasksSchema.parse(params);
        return router.withSessionClient(parsed.session_id, async (client) => {
          const result = await claimTasks(client, parsed);
          const claim = (result.structuredContent as Record<string, unknown> | undefined)?.claim as
            | Record<string, unknown>
            | null
            | undefined;
          if (claim && typeof claim.actor_id === "string") {
            await traceClaimed(events, claim.actor_id, claim);
          }
          return result;
        });
      }),
  );

  server.tool(
    "acknowledge_tasks",
    "[safety: writable] Settle a claimed batch locally. This sends no reply. Answer tasks first with result/error and in_reply_to set to the task ID.",
    acknowledgeTasksSchema.shape,
    WRITABLE,
    async (params) =>
      safeToolCall(async () => {
        const parsed = acknowledgeTasksSchema.parse(params);
        return router.withSessionClient(parsed.session_id, async (client) => {
          const result = await acknowledgeTasks(client, parsed);
          const agent = client.agentName;
          if (!result.isError && agent) {
            await traceAcknowledged(events, agent, parsed.claim_id);
          }
          return result;
        });
      }),
  );

  server.registerTool(
    "acknowledge_messages",
    {
      description:
        "[safety: writable] Selectively acknowledge individual message_ids within a held claim_id. Pass session_id from the conversation hook.",
      inputSchema: acknowledgeMessagesSchema,
      annotations: WRITABLE,
    },
    async (params) =>
      safeToolCall(async () => {
        const parsed = acknowledgeMessagesSchema.parse(params);
        return router.withSessionClient(parsed.session_id, async (client) => {
          const result = await acknowledgeMessages(client, parsed);
          const agent = client.agentName;
          if (!result.isError && agent) {
            await traceMessagesAcknowledged(events, agent, parsed.claim_id, parsed.message_ids);
          }
          return result;
        });
      }),
  );

  server.tool(
    "renew_claim",
    "[safety: writable] Extend an active claim_id lease by ttl_seconds. Pass session_id from the conversation hook.",
    renewClaimSchema.shape,
    IDEMPOTENT_WRITE,
    async (params) =>
      safeToolCall(async () => {
        const parsed = renewClaimSchema.parse(params);
        return router.withSessionClient(parsed.session_id, (client) => renewClaim(client, parsed));
      }),
  );

  server.tool(
    "dlq_status",
    "[safety: readonly] Inspect dead-lettered messages for an agent.",
    dlqStatusSchema.shape,
    READ_ONLY,
    async (params) =>
      safeToolCall(async () => {
        const parsed = dlqStatusSchema.parse(params);
        return router.withSessionClient(parsed.session_id, (client) => dlqStatus(client, parsed));
      }),
  );

  server.tool(
    "dlq_requeue",
    "[safety: writable] Requeue one dead-lettered message back onto the caller's own mailbox.",
    dlqRequeueSchema.shape,
    WRITABLE,
    async (params) =>
      safeToolCall(async () => {
        const parsed = dlqRequeueSchema.parse(params);
        return router.withSessionClient(parsed.session_id, (client) => dlqRequeue(client, parsed));
      }),
  );

  server.tool(
    "list_my_claims",
    "[safety: readonly] List active claims held by the bound session_id.",
    listMyClaimsSchema.shape,
    READ_ONLY,
    async (params) =>
      safeToolCall(async () => {
        const parsed = listMyClaimsSchema.parse(params);
        return router.withSessionClient(parsed.session_id, (client) => listMyClaims(client, parsed));
      }),
  );

  server.registerTool(
    "get_delivery_status",
    {
      description: "[safety: readonly] Check one message at the recipient mailbox. Acknowledged means settled there. Check the reply separately. Missing history is inconclusive.",
      inputSchema: z.object({
        agent: sendMessageSchema.shape.to,
        message_id: z.string().min(1).max(200),
        session_id: z.string().min(1),
      }).strict(),
      annotations: READ_ONLY,
    },
    async ({ agent, message_id, session_id }) =>
      safeToolCall(() => router.withSessionClient(session_id, async client => {
        await bindSession(client, session_id);
        const { status, evidence_at, snapshot } = await new AgentDiagnostics(client.adapterConnection).delivery(agent, message_id);
        return toolResult({ agent, message_id, status, evidence_at, snapshot });
      })),
  );

  server.registerTool(
    "get_agent_details",
    {
      description:
        "[safety: readonly] Inspect an exact mailbox's registration, observed binding and queue counts. Works before registration or with session_id.",
      inputSchema: z
        .object({
          agent: z.string().min(1).max(500),
          session_id: z.string().optional(),
        })
        .strict(),
      annotations: READ_ONLY,
    },
    async ({ agent, session_id }) =>
      safeToolCall(() =>
        router.withSessionClient(session_id, async (client) => {
          if (session_id !== undefined) {
            await bindSession(client, session_id);
          }
          const diagnostics = new AgentDiagnostics(client.adapterConnection);
          const details = await diagnostics.details(agent);
          return toolResult({
            ...details,
            activation_ready: details.online ? null : details.activation_ready,
            readiness_evidence: "lease_observation_only",
          });
        }),
      ),
  );
};

const AGY_CONNECT = "Use only the current conversation's hook session_id on every session-bound call. " +
  "Tasks require expected_sender from the same fresh registration. If you have only inherited context, register independently before sending. " +
  "Discard inherited IDs on a fork. If missing, run gptqueue-agy-attach once in this conversation's own tool shell. " +
  "Without hooks, call register_agent once with working_directory and omit name. Never take over or share a parent's mailbox.";

export const AGY_MCP_INSTRUCTIONS = `${AGY_CONNECT}\n\n${GPTQUEUE_INSTRUCTIONS}`;

export const startAgyStdioServer = async (
  rawEnv: NodeJS.ProcessEnv = process.env,
  cwd: string = process.cwd(),
): Promise<void> => {
  const prepared = prepareAgyEnvironment(rawEnv, cwd);
  if (prepared.mode === "invalid_explicit_name") {
    process.stderr.write(
      `${JSON.stringify({ event: "agy_invalid_agent_name", message: prepared.error })}\n`,
    );
    process.exit(1);
  }

  for (const key of Object.keys(process.env)) {
    if (!(key in prepared.env)) {
      delete process.env[key];
    }
  }
  Object.assign(process.env, prepared.env);

  if (prepared.mode === "worker") {
    process.stderr.write(
      `${JSON.stringify({ event: "worker_session_unregistered", reason: "headless or non-chat agy invocation" })}\n`,
    );
  } else {
    for (const warning of prepared.warnings) {
      process.stderr.write(`${JSON.stringify({ event: "agy_names_warning", message: warning })}\n`);
    }
  }

  const redisUrl = checkResolvedRedisUrl(undefined, process.env, "redis://127.0.0.1:6379/0");
  if (!redisUrl.ok) {
    process.stderr.write(`${JSON.stringify({ event: "redis_url_invalid", message: redisUrl.reason })}\n`);
    process.exit(1);
  }
  const router = createAgyClientRouter(redisUrl.url);
  const server = new McpServer(
    { name: "gptqueue", version: VERSION },
    { instructions: AGY_MCP_INSTRUCTIONS },
  );
  registerAgyMcpTools(server, router, {
    cwd,
    allowSessionMutation: process.env.GPTQ_AGY_ALLOW_SESSION_MUTATION === "1",
  });

  let shuttingDown = false;
  const shutdown = async () => {
    if (shuttingDown) return;
    shuttingDown = true;
    await router.shutdownAll();
    process.exit(0);
  };

  process.on("SIGINT", () => void shutdown());
  process.on("SIGTERM", () => void shutdown());
  process.stdin.on("end", () => void shutdown());
  process.stdin.on("close", () => void shutdown());

  const transport = new StdioServerTransport();
  await server.connect(transport);
  server.server.onclose = () => void shutdown();
};
