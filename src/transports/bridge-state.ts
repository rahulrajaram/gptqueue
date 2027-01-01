/**
 * Pure, immutable state machine, configuration schema, and threat-model policy
 * rules for the supervised GPTQueue consenting-party bridge daemon.
 *
 * Design invariants:
 * - State is strictly bounded (`O(1)` disk and memory): one wake record and at
 *   most `policy.max_owned_claims` active claim entries. No per-notice file sprawl.
 * - Logical identity is decoupled from ephemeral PIDs and session leases.
 * - Local wake acceptance is tracked separately from remote claim/settlement and
 *   fenced to `(generation, local_session_id)` so crashes or restarts before claim
 *   never strand unchanged remote backlogs.
 * - Archived local sessions are never woken, unarchived, or rerouted.
 * - Only explicitly allowlisted consenting remote peers may be claimed or sent to.
 */
import { createHash } from "node:crypto";
import { z } from "zod";
import { fixedShellName } from "../registered-shell/server.js";
import { sendMessageSchema } from "../mcp-server/tools/send-message.js";
import { RUNTIME_ID_PATTERN, RUNTIME_WORKING_DIRECTORY_MAX, RUNTIME_WORKING_DIRECTORY_PATTERN } from "../core/runtime-continuity.js";
import { safeConversationKey } from "../agy/state.js";

const roleMailboxNameSchema = z.string().refine(
  (value) => {
    try {
      return fixedShellName({ GPTQ_AGENT_NAME: value }) === value;
    } catch {
      return false;
    }
  },
  { message: "Invalid exclusive role mailbox name (must not collide with generated gptqueue-shell- prefix)" },
);

const agentMailboxNameSchema = sendMessageSchema.shape.to;

const absolutePathSchema = z.string().min(1).max(RUNTIME_WORKING_DIRECTORY_MAX).refine(
  (value) => value.startsWith("/") && RUNTIME_WORKING_DIRECTORY_PATTERN.test(value),
  { message: "Must be a valid absolute path without control characters" },
);

const runtimeTokenSchema = z.string().regex(RUNTIME_ID_PATTERN, "Invalid runtime identifier");

const runnerExecutableSchema = z.string().min(1).max(RUNTIME_WORKING_DIRECTORY_MAX).refine(
  (value) => RUNTIME_WORKING_DIRECTORY_PATTERN.test(value) && !/\s/u.test(value),
  { message: "Invalid runner executable" },
);

export const BridgeRuntimeKindSchema = z.enum(["agy", "codex", "opencode", "generic"]);
export type BridgeRuntimeKind = z.infer<typeof BridgeRuntimeKindSchema>;

export const BridgePolicySchema = z.strictObject({
  reconcile_interval_ms: z.number().int().min(500).max(300_000).default(15_000),
  rewake_cooldown_ms: z.number().int().min(500).max(3_600_000).default(180_000),
  max_wake_attempts: z.number().int().min(1).max(10).default(3),
  max_owned_claims: z.number().int().min(1).max(64).default(64),
  reconnect_initial_ms: z.number().int().min(100).max(60_000).default(5_000),
  reconnect_max_ms: z.number().int().min(500).max(300_000).default(30_000),
  request_timeout_ms: z.number().int().min(500).max(60_000).default(10_000),
}).refine(
  (policy) => policy.reconnect_max_ms >= policy.reconnect_initial_ms,
  { message: "reconnect_max_ms must be >= reconnect_initial_ms" },
);

export const BridgeConfigSchema = z.strictObject({
  version: z.literal(1),
  name: roleMailboxNameSchema,
  state_dir: absolutePathSchema,
  local: z.strictObject({
    mailbox: agentMailboxNameSchema,
    caller_id: runtimeTokenSchema,
    runtime_kind: BridgeRuntimeKindSchema.default("generic"),
    workspace: absolutePathSchema.optional(),
    conversation_id: z.string().refine(
      (value) => safeConversationKey(value) === value,
      { message: "Invalid AGY conversation_id" },
    ).optional(),
    runtime_dir: absolutePathSchema.optional(),
    redis_url: z.string().min(1).default("redis://127.0.0.1:6379/0"),
    wake_sender: roleMailboxNameSchema.optional(),
  }).refine(
    (local) => local.runtime_kind !== "agy" || Boolean(local.conversation_id),
    { message: "local.conversation_id is required when local.runtime_kind is agy" },
  ),
  remote: z.strictObject({
    role_mailbox: roleMailboxNameSchema,
    runtime_id: runtimeTokenSchema,
    allowed_peers: z.array(agentMailboxNameSchema).min(1).max(32).transform(
      (peers) => Object.freeze([...new Set(peers)]),
    ),
    guest_bin: z.string().refine(
      (value) => value === "gptqueue" || (value.startsWith("/") && RUNTIME_WORKING_DIRECTORY_PATTERN.test(value)),
      { message: "guest_bin must be 'gptqueue' or an absolute path" },
    ).default("gptqueue"),
    runner: z.array(z.string().min(1)).min(1).max(32).refine(
      (argv) => runnerExecutableSchema.safeParse(argv[0]).success,
      { message: "runner[0] must be a valid executable path or command name" },
    ),
    wake_notice_template: z.string().min(1).max(2048).optional(),
  }),
  policy: BridgePolicySchema.default({
    reconcile_interval_ms: 15_000,
    rewake_cooldown_ms: 180_000,
    max_wake_attempts: 3,
    max_owned_claims: 64,
    reconnect_initial_ms: 5_000,
    reconnect_max_ms: 30_000,
    request_timeout_ms: 10_000,
  }),
});

export type BridgeConfig = Readonly<z.infer<typeof BridgeConfigSchema>>;

export type BridgePhase = "starting" | "connected" | "reconnecting" | "stopped";
export type LocalEndpointState = "unknown" | "ready" | "offline" | "archived" | "identity_mismatch";
export type RemoteEndpointState = "unknown" | "ready" | "disconnected" | "identity_mismatch";

export type BlockedReason =
  | "none"
  | "local_offline"
  | "local_archived"
  | "local_identity_mismatch"
  | "remote_disconnected"
  | "remote_identity_mismatch"
  | "unrelated_head"
  | "wake_budget_exhausted";

export type WakeRecord = Readonly<{
  generation: string;
  local_session_id: string;
  attempts: number;
  last_wake_at_ms: number;
  last_message_id: string;
}>;

export type OwnedClaimRecord = Readonly<{
  task_id: string;
  claimed_at_ms: number;
}>;

export type BridgeState = Readonly<{
  version: 1;
  phase: BridgePhase;
  local_state: LocalEndpointState;
  local_session_id: string | null;
  local_epoch: number;
  remote_state: RemoteEndpointState;
  pending_depth: number;
  pending_generation: string | null;
  oldest_pending_age_ms: number | null;
  head_sender: string | null;
  active_claims: number;
  dlq_depth: number;
  blocked_reason: BlockedReason;
  wake: WakeRecord | null;
  owned_claims: Readonly<Record<string, OwnedClaimRecord>>;
  updated_at_ms: number;
}>;

export type LocalHealthObservation =
  | Readonly<{ state: "ready"; session_id: string }>
  | Readonly<{ state: "offline" | "archived" | "identity_mismatch"; reason: string }>;

export type RemoteInboxSnapshot = Readonly<{
  depth: number;
  generation: string | null;
  oldest_timestamp: string | null;
  oldest_age_ms: number | null;
  head_sender: string | null;
  head_id: string | null;
  head_type: string | null;
  active_claims: number;
  dlq_depth: number;
}>;

export type ReconcileAction =
  | Readonly<{ kind: "noop" }>
  | Readonly<{
      kind: "send_wake";
      generation: string;
      local_session_id: string;
      attempt: number;
      idempotency_key: string;
      depth: number;
      oldest_age_ms: number | null;
    }>
  | Readonly<{
      kind: "alert";
      reason: Exclude<BlockedReason, "none">;
      depth: number;
      oldest_age_ms: number | null;
      head_sender: string | null;
    }>;

export type Result<T, E> =
  | Readonly<{ ok: true; value: T }>
  | Readonly<{ ok: false; error: E }>;

export const ok = <T>(value: T): Result<T, never> => Object.freeze({ ok: true, value });
export const err = <E>(error: E): Result<never, E> => Object.freeze({ ok: false, error });

export const wakeSenderName = (config: BridgeConfig): string =>
  config.local.wake_sender ?? `bridge-wake-${config.name}`;

export const initialBridgeState = (nowMs: number): BridgeState =>
  Object.freeze({
    version: 1,
    phase: "starting",
    local_state: "unknown",
    local_session_id: null,
    local_epoch: 0,
    remote_state: "unknown",
    pending_depth: 0,
    pending_generation: null,
    oldest_pending_age_ms: null,
    head_sender: null,
    active_claims: 0,
    dlq_depth: 0,
    blocked_reason: "none",
    wake: null,
    owned_claims: Object.freeze({}),
    updated_at_ms: nowMs,
  });

export const PersistedBridgeStateSchema = z.strictObject({
  version: z.literal(1),
  phase: z.enum(["starting", "connected", "reconnecting", "stopped"]),
  local_state: z.enum(["unknown", "ready", "offline", "archived", "identity_mismatch"]),
  local_session_id: z.string().nullable(),
  local_epoch: z.number().int().min(0),
  remote_state: z.enum(["unknown", "ready", "disconnected", "identity_mismatch"]),
  pending_depth: z.number().int().min(0),
  pending_generation: z.string().nullable(),
  oldest_pending_age_ms: z.number().int().min(0).nullable(),
  head_sender: z.string().nullable(),
  active_claims: z.number().int().min(0),
  dlq_depth: z.number().int().min(0),
  blocked_reason: z.enum([
    "none",
    "local_offline",
    "local_archived",
    "local_identity_mismatch",
    "remote_disconnected",
    "remote_identity_mismatch",
    "unrelated_head",
    "wake_budget_exhausted",
  ]),
  wake: z.strictObject({
    generation: z.string().min(1),
    local_session_id: z.string().min(1),
    attempts: z.number().int().min(1),
    last_wake_at_ms: z.number().int().min(0),
    last_message_id: z.string().min(1),
  }).nullable(),
  owned_claims: z.record(
    z.string().uuid(),
    z.strictObject({
      task_id: z.string().min(1),
      claimed_at_ms: z.number().int().min(0),
    }),
  ),
  updated_at_ms: z.number().int().min(0),
});

export const parsePersistedState = (raw: unknown, maxOwnedClaims: number, nowMs: number): BridgeState => {
  const parsed = PersistedBridgeStateSchema.safeParse(raw);
  if (!parsed.success) return initialBridgeState(nowMs);
  const entries = Object.entries(parsed.data.owned_claims).slice(0, maxOwnedClaims);
  const ownedClaims: Record<string, OwnedClaimRecord> = {};
  for (const [claimId, record] of entries) {
    ownedClaims[claimId] = Object.freeze({ ...record });
  }
  return Object.freeze({
    ...parsed.data,
    phase: "starting",
    remote_state: "unknown",
    wake: parsed.data.wake ? Object.freeze({ ...parsed.data.wake }) : null,
    owned_claims: Object.freeze(ownedClaims),
    updated_at_ms: nowMs,
  });
};

export const wakeIdempotencyKey = (
  bridgeName: string,
  generation: string,
  localSessionId: string,
  attempt: number,
): string =>
  `bridge-wake-${createHash("sha256").update(JSON.stringify([bridgeName, generation, localSessionId, attempt])).digest("hex")}`;

export const transitionRemotePhase = (
  state: BridgeState,
  phase: BridgePhase,
  remoteState: RemoteEndpointState,
  nowMs: number,
): BridgeState => {
  const blocked_reason: BlockedReason =
    remoteState === "disconnected"
      ? "remote_disconnected"
      : remoteState === "identity_mismatch"
        ? "remote_identity_mismatch"
        : state.blocked_reason === "remote_disconnected" || state.blocked_reason === "remote_identity_mismatch"
          ? "none"
          : state.blocked_reason;
  return Object.freeze({
    ...state,
    phase,
    remote_state: remoteState,
    blocked_reason,
    updated_at_ms: nowMs,
  });
};

export const evaluateReconcile = (
  state: BridgeState,
  snapshot: RemoteInboxSnapshot | null,
  localHealth: LocalHealthObservation,
  config: BridgeConfig,
  nowMs: number,
): Readonly<{ state: BridgeState; action: ReconcileAction }> => {
  const prevBlocked = state.blocked_reason;

  // Update local endpoint state and session epoch (fencing wakes to live session).
  const sessionChanged =
    localHealth.state === "ready" && localHealth.session_id !== state.local_session_id;
  const nextLocalSessionId =
    localHealth.state === "ready" ? localHealth.session_id : state.local_session_id;
  const nextLocalEpoch = sessionChanged ? state.local_epoch + 1 : state.local_epoch;
  // A fresh local session after crash/restart always gets a fresh wake budget.
  let nextWake: WakeRecord | null = sessionChanged ? null : state.wake;

  const baseDepth = snapshot?.depth ?? state.pending_depth;
  const baseGeneration = snapshot ? snapshot.generation : state.pending_generation;
  const baseOldestAge = snapshot ? snapshot.oldest_age_ms : state.oldest_pending_age_ms;
  const baseHeadSender = snapshot ? snapshot.head_sender : state.head_sender;
  const baseActiveClaims = snapshot?.active_claims ?? state.active_claims;
  const baseDlqDepth = snapshot?.dlq_depth ?? state.dlq_depth;

  if (snapshot && (snapshot.depth === 0 || snapshot.generation === null)) {
    nextWake = null;
  } else if (nextWake && baseGeneration && nextWake.generation !== baseGeneration) {
    nextWake = null;
  }

  // 1. Local endpoint gates (archive is a hard safety hold — never wake or unarchive).
  if (localHealth.state !== "ready") {
    const blocked_reason: BlockedReason =
      localHealth.state === "archived"
        ? "local_archived"
        : localHealth.state === "identity_mismatch"
          ? "local_identity_mismatch"
          : "local_offline";
    const nextState: BridgeState = Object.freeze({
      ...state,
      local_state: localHealth.state,
      local_session_id: nextLocalSessionId,
      local_epoch: nextLocalEpoch,
      pending_depth: baseDepth,
      pending_generation: baseGeneration,
      oldest_pending_age_ms: baseOldestAge,
      head_sender: baseHeadSender,
      active_claims: baseActiveClaims,
      dlq_depth: baseDlqDepth,
      blocked_reason,
      wake: nextWake,
      updated_at_ms: nowMs,
    });
    const action: ReconcileAction =
      baseDepth > 0 && blocked_reason !== prevBlocked
        ? Object.freeze({
            kind: "alert",
            reason: blocked_reason,
            depth: baseDepth,
            oldest_age_ms: baseOldestAge,
            head_sender: baseHeadSender,
          })
        : Object.freeze({ kind: "noop" });
    return Object.freeze({ state: nextState, action });
  }

  // 2. Remote bridge disconnected.
  if (!snapshot || state.remote_state !== "ready") {
    const blocked_reason: BlockedReason =
      state.remote_state === "identity_mismatch" ? "remote_identity_mismatch" : "remote_disconnected";
    return Object.freeze({
      state: Object.freeze({
        ...state,
        local_state: "ready",
        local_session_id: localHealth.session_id,
        local_epoch: nextLocalEpoch,
        blocked_reason,
        wake: nextWake,
        updated_at_ms: nowMs,
      }),
      action: Object.freeze({ kind: "noop" }),
    });
  }

  // 3. No waking messages pending (quiet traffic stays quiet).
  if (snapshot.depth === 0 || !snapshot.generation) {
    return Object.freeze({
      state: Object.freeze({
        ...state,
        local_state: "ready",
        local_session_id: localHealth.session_id,
        local_epoch: nextLocalEpoch,
        pending_depth: 0,
        pending_generation: null,
        oldest_pending_age_ms: null,
        head_sender: snapshot.head_sender,
        active_claims: snapshot.active_claims,
        dlq_depth: snapshot.dlq_depth,
        blocked_reason: "none",
        wake: null,
        updated_at_ms: nowMs,
      }),
      action: Object.freeze({ kind: "noop" }),
    });
  }

  // 4. Consenting-peer guard: unrelated sender at queue head must never be claimed or woken.
  if (snapshot.head_sender !== null && !config.remote.allowed_peers.includes(snapshot.head_sender)) {
    const blocked_reason: BlockedReason = "unrelated_head";
    const nextState: BridgeState = Object.freeze({
      ...state,
      local_state: "ready",
      local_session_id: localHealth.session_id,
      local_epoch: nextLocalEpoch,
      pending_depth: snapshot.depth,
      pending_generation: snapshot.generation,
      oldest_pending_age_ms: snapshot.oldest_age_ms,
      head_sender: snapshot.head_sender,
      active_claims: snapshot.active_claims,
      dlq_depth: snapshot.dlq_depth,
      blocked_reason,
      wake: nextWake,
      updated_at_ms: nowMs,
    });
    const action: ReconcileAction =
      blocked_reason !== prevBlocked || state.head_sender !== snapshot.head_sender
        ? Object.freeze({
            kind: "alert",
            reason: blocked_reason,
            depth: snapshot.depth,
            oldest_age_ms: snapshot.oldest_age_ms,
            head_sender: snapshot.head_sender,
          })
        : Object.freeze({ kind: "noop" });
    return Object.freeze({ state: nextState, action });
  }

  // 5. Evaluate bounded wake schedule for `(generation, local_session_id)`.
  const activeWake =
    nextWake !== null &&
    nextWake.generation === snapshot.generation &&
    nextWake.local_session_id === localHealth.session_id
      ? nextWake
      : null;

  if (activeWake && activeWake.attempts >= config.policy.max_wake_attempts) {
    const blocked_reason: BlockedReason = "wake_budget_exhausted";
    const nextState: BridgeState = Object.freeze({
      ...state,
      local_state: "ready",
      local_session_id: localHealth.session_id,
      local_epoch: nextLocalEpoch,
      pending_depth: snapshot.depth,
      pending_generation: snapshot.generation,
      oldest_pending_age_ms: snapshot.oldest_age_ms,
      head_sender: snapshot.head_sender,
      active_claims: snapshot.active_claims,
      dlq_depth: snapshot.dlq_depth,
      blocked_reason,
      wake: activeWake,
      updated_at_ms: nowMs,
    });
    const action: ReconcileAction =
      blocked_reason !== prevBlocked
        ? Object.freeze({
            kind: "alert",
            reason: blocked_reason,
            depth: snapshot.depth,
            oldest_age_ms: snapshot.oldest_age_ms,
            head_sender: snapshot.head_sender,
          })
        : Object.freeze({ kind: "noop" });
    return Object.freeze({ state: nextState, action });
  }

  const nextStateBase: BridgeState = Object.freeze({
    ...state,
    local_state: "ready",
    local_session_id: localHealth.session_id,
    local_epoch: nextLocalEpoch,
    pending_depth: snapshot.depth,
    pending_generation: snapshot.generation,
    oldest_pending_age_ms: snapshot.oldest_age_ms,
    head_sender: snapshot.head_sender,
    active_claims: snapshot.active_claims,
    dlq_depth: snapshot.dlq_depth,
    blocked_reason: "none",
    wake: nextWake,
    updated_at_ms: nowMs,
  });

  if (activeWake && nowMs - activeWake.last_wake_at_ms < config.policy.rewake_cooldown_ms) {
    return Object.freeze({ state: nextStateBase, action: Object.freeze({ kind: "noop" }) });
  }

  const attempt = activeWake ? activeWake.attempts + 1 : 1;
  return Object.freeze({
    state: nextStateBase,
    action: Object.freeze({
      kind: "send_wake",
      generation: snapshot.generation,
      local_session_id: localHealth.session_id,
      attempt,
      idempotency_key: wakeIdempotencyKey(config.name, snapshot.generation, localHealth.session_id, attempt),
      depth: snapshot.depth,
      oldest_age_ms: snapshot.oldest_age_ms,
    }),
  });
};

export const recordWakeAccepted = (
  state: BridgeState,
  wake: WakeRecord,
  nowMs: number,
): BridgeState =>
  Object.freeze({
    ...state,
    wake: Object.freeze({ ...wake }),
    updated_at_ms: nowMs,
  });

export const recordClaimOwned = (
  state: BridgeState,
  claimId: string,
  taskId: string,
  maxOwnedClaims: number,
  nowMs: number,
): Result<BridgeState, "claim_capacity_reached"> => {
  const existingKeys = Object.keys(state.owned_claims);
  if (!Object.hasOwn(state.owned_claims, claimId) && existingKeys.length >= maxOwnedClaims) {
    return err("claim_capacity_reached");
  }
  const nextOwned: Record<string, OwnedClaimRecord> = {
    ...state.owned_claims,
    [claimId]: Object.freeze({ task_id: taskId, claimed_at_ms: nowMs }),
  };
  return ok(Object.freeze({
    ...state,
    owned_claims: Object.freeze(nextOwned),
    updated_at_ms: nowMs,
  }));
};

export const releaseClaimOwned = (
  state: BridgeState,
  claimId: string,
  nowMs: number,
): BridgeState => {
  if (!Object.hasOwn(state.owned_claims, claimId)) return state;
  const nextOwned: Record<string, OwnedClaimRecord> = {};
  for (const [key, value] of Object.entries(state.owned_claims)) {
    if (key !== claimId) nextOwned[key] = value;
  }
  return Object.freeze({
    ...state,
    owned_claims: Object.freeze(nextOwned),
    updated_at_ms: nowMs,
  });
};

const uuidSchema = z.string().uuid();
const ttlSchema = z.number().int().min(1).max(3600).default(300);

export const BridgeSocketRequestSchema = z.discriminatedUnion("op", [
  z.strictObject({ op: z.literal("status") }),
  z.strictObject({ op: z.literal("pending") }),
  z.strictObject({ op: z.literal("inspect") }),
  z.strictObject({ op: z.literal("claim"), ttl_seconds: ttlSchema.optional() }),
  z.strictObject({ op: z.literal("renew"), claim_id: uuidSchema, ttl_seconds: ttlSchema.optional() }),
  z.strictObject({ op: z.literal("ack"), claim_id: uuidSchema }),
  z.strictObject({ op: z.literal("release"), claim_id: uuidSchema }),
  z.strictObject({
    op: z.literal("send"),
    to: agentMailboxNameSchema,
    content: z.string(),
    idempotency_key: z.string().min(1).max(256),
  }),
  z.strictObject({
    op: z.literal("reply"),
    claim_id: uuidSchema,
    content: z.string(),
    type: z.enum(["result", "error"]).default("result"),
  }),
]);

export type BridgeSocketRequest = z.infer<typeof BridgeSocketRequestSchema>;

export type BridgeDenyError = Readonly<{
  code:
    | "invalid_request"
    | "unauthorized_caller"
    | "pair_only"
    | "unowned_claim"
    | "local_not_ready"
    | "local_archived"
    | "remote_not_ready";
  reason?: string;
}>;

export const authorizeSocketRequest = (
  callerId: unknown,
  rawRequest: unknown,
  state: BridgeState,
  config: BridgeConfig,
): Result<BridgeSocketRequest, BridgeDenyError> => {
  if (typeof callerId !== "string" || callerId !== config.local.caller_id) {
    return err(Object.freeze({ code: "unauthorized_caller" }));
  }
  const parsed = BridgeSocketRequestSchema.safeParse(rawRequest);
  if (!parsed.success) {
    return err(Object.freeze({ code: "invalid_request" }));
  }
  const req = parsed.data;
  // Status is always readable by the verified caller so diagnostics work even when blocked.
  if (req.op === "status") return ok(req);

  if (state.local_state === "archived") {
    return err(Object.freeze({ code: "local_archived" }));
  }
  if (state.local_state !== "ready") {
    return err(Object.freeze({ code: "local_not_ready", reason: state.local_state }));
  }
  if (state.remote_state !== "ready") {
    return err(Object.freeze({ code: "remote_not_ready", reason: state.remote_state }));
  }

  switch (req.op) {
    case "pending":
    case "inspect":
    case "claim":
      return ok(req);
    case "send":
      return config.remote.allowed_peers.includes(req.to)
        ? ok(req)
        : err(Object.freeze({ code: "pair_only", reason: "recipient_not_in_allowed_peers" }));
    case "renew":
    case "reply":
    case "ack":
    case "release":
      return Object.hasOwn(state.owned_claims, req.claim_id)
        ? ok(req)
        : err(Object.freeze({ code: "unowned_claim" }));
    default: {
      const _exhaustive: never = req;
      return _exhaustive;
    }
  }
};

export const nextReconnectDelay = (currentMs: number, initialMs: number, maxMs: number): number =>
  currentMs <= 0 ? initialMs : Math.min(currentMs * 2, maxMs);

const systemdQuote = (value: string): string =>
  `"${value.replaceAll("\\", "\\\\").replaceAll("\"", "\\\"")}"`;

export const renderSystemdUnit = (
  config: BridgeConfig,
  nodeBin: string,
  gptqueueBin: string,
  configPath: string,
): string => [
  "[Unit]",
  `Description=GPTQueue supervised bridge (${config.name})`,
  "After=network.target",
  "",
  "[Service]",
  "Type=exec",
  `WorkingDirectory=${config.state_dir}`,
  `ExecStart=${systemdQuote(nodeBin)} ${systemdQuote(gptqueueBin)} bridge-daemon --config ${systemdQuote(configPath)}`,
  "Restart=on-failure",
  "RestartSec=10",
  "UMask=0077",
  "LimitCORE=0",
  "TimeoutStopSec=12",
  "",
  "[Install]",
  "WantedBy=default.target",
  "",
].join("\n");
