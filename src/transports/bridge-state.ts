/**
 * Pure, immutable state machine, configuration schema, and threat-model policy
 * rules for the supervised GPTQueue consenting-party bridge daemon.
 *
 * Invariants:
 * - O(1) bounded state: one wake record and at most `max_owned_claims` active entries.
 * - Logical identity is decoupled from ephemeral PIDs and session leases.
 * - Wake acceptance is fenced to `(generation, local_session_id)` with monotonic
 *   cooldowns and a cross-session cap so crashes or clock jumps never strand or spam.
 * - Non-wake-capable endpoints (`local_wake_unavailable`) and archived sessions
 *   (`local_archived`) are never treated as ready and never receive wake notices.
 * - Only explicitly allowlisted consenting remote peers may be claimed or sent to,
 *   enforced both locally and on the remote `--guest` process.
 */
import { createHash, timingSafeEqual } from "node:crypto";
import { basename } from "node:path";
import { z } from "zod";
import { safeConversationKey } from "../agy/state.js";
import {
  RUNTIME_ID_PATTERN,
  RUNTIME_WORKING_DIRECTORY_MAX,
  RUNTIME_WORKING_DIRECTORY_PATTERN,
} from "../core/runtime-continuity.js";
import { sendMessageSchema } from "../mcp-server/tools/send-message.js";
import { fixedShellName } from "../registered-shell/server.js";

const MAX_CONTENT_CHARS = 512 * 1024;
const ENV_VAR_NAME_RE = /^[A-Z_][A-Z0-9_]{0,63}$/u;

const roleMailboxNameSchema = z.string().refine(
  (value) => {
    try {
      return fixedShellName({ GPTQ_AGENT_NAME: value }) === value;
    } catch {
      return false;
    }
  },
  { message: "Invalid exclusive role mailbox name (must not collide with gptqueue-shell- prefix)" },
);

const agentMailboxNameSchema = sendMessageSchema.shape.to;

const absolutePathSchema = z.string().min(1).max(RUNTIME_WORKING_DIRECTORY_MAX).refine(
  (value) => value.startsWith("/") && RUNTIME_WORKING_DIRECTORY_PATTERN.test(value),
  { message: "Must be a valid absolute path without control characters" },
);

const runtimeTokenSchema = z.string().regex(RUNTIME_ID_PATTERN, "Invalid runtime identifier");

const runnerArgSchema = z.string().min(1).max(RUNTIME_WORKING_DIRECTORY_MAX).refine(
  (value) => RUNTIME_WORKING_DIRECTORY_PATTERN.test(value),
  { message: "Runner argument contains forbidden control or bidi characters" },
);

const runnerExecutableSchema = runnerArgSchema.refine(
  (value) => !/\s/u.test(value),
  { message: "Invalid runner executable" },
);

/** Required SSH hardening options when `remote.runner[0]` is `ssh`. */
const REQUIRED_SSH_OPTIONS: readonly (readonly [string, string])[] = Object.freeze([
  ["batchmode", "yes"],
  ["stricthostkeychecking", "yes"],
  ["identitiesonly", "yes"],
  ["forwardagent", "no"],
  ["clearallforwardings", "yes"],
  ["requesttty", "no"],
  ["controlmaster", "no"],
]);

/** Validate that an SSH runner argv includes mandatory anti-MITM and anti-pivot flags. */
export const validateSshRunnerArgs = (argv: readonly string[]): readonly string[] => {
  const exe = basename(argv[0] ?? "").toLowerCase();
  if (exe !== "ssh") return Object.freeze([]);
  const options = new Map<string, string>();
  for (let i = 1; i < argv.length; i += 1) {
    const token = argv[i] ?? "";
    if (token === "--") break;
    let optSpec: string | null = null;
    if (token === "-o" && i + 1 < argv.length) {
      optSpec = argv[i + 1] ?? null;
      i += 1;
    } else if (token.startsWith("-o") && token.length > 2) {
      optSpec = token.slice(2);
    }
    if (optSpec) {
      const eq = optSpec.indexOf("=");
      if (eq > 0) {
        options.set(optSpec.slice(0, eq).trim().toLowerCase(), optSpec.slice(eq + 1).trim().toLowerCase());
      }
    }
  }
  const missing: string[] = [];
  for (const [key, expected] of REQUIRED_SSH_OPTIONS) {
    if (options.get(key) !== expected) {
      missing.push(`${key}=${expected}`);
    }
  }
  return Object.freeze(missing);
};

export const BridgeRuntimeKindSchema = z.enum(["agy", "codex", "opencode", "generic"]);
export type BridgeRuntimeKind = z.infer<typeof BridgeRuntimeKindSchema>;

const BridgePolicyBaseSchema = z.strictObject({
  reconcile_interval_ms: z.number().int().min(500).max(300_000).default(15_000),
  rewake_cooldown_ms: z.number().int().min(500).max(3_600_000).default(180_000),
  max_wake_attempts: z.number().int().min(1).max(10).default(3),
  max_owned_claims: z.number().int().min(1).max(64).default(64),
  reconnect_initial_ms: z.number().int().min(100).max(60_000).default(5_000),
  reconnect_max_ms: z.number().int().min(500).max(300_000).default(30_000),
  sustained_uptime_ms: z.number().int().min(1_000).max(300_000).default(30_000),
  request_timeout_ms: z.number().int().min(500).max(60_000).default(10_000),
  max_socket_connections: z.number().int().min(1).max(64).default(16),
  alert_command: z.array(runnerArgSchema).min(1).max(16).refine(
    (argv) => argv[0]!.startsWith("/"),
    { message: "alert_command[0] must be an absolute path" },
  ).optional(),
});

export const BridgePolicySchema = BridgePolicyBaseSchema.refine(
  (policy) => policy.reconnect_max_ms >= policy.reconnect_initial_ms,
  { message: "reconnect_max_ms must be >= reconnect_initial_ms" },
);

const DEFAULT_BRIDGE_POLICY = Object.freeze(BridgePolicyBaseSchema.parse({}));

export const BridgeConfigSchema = z.strictObject({
  version: z.literal(1),
  name: roleMailboxNameSchema.refine(
    (value) => value.length <= 116,
    { message: "Bridge name must be at most 116 characters so default wake_sender stays within 128 characters" },
  ),
  state_dir: absolutePathSchema,
  local: z.strictObject({
    mailbox: agentMailboxNameSchema,
    caller_id: runtimeTokenSchema,
    caller_env: z.string().regex(ENV_VAR_NAME_RE, "Invalid caller_env variable name").default("GPTQUEUE_BRIDGE_CALLER_ID"),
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
    enforce_remote_allowed_peers: z.boolean().default(true),
    allow_insecure_ssh_runner: z.boolean().default(false),
    guest_bin: z.string().refine(
      (value) => value === "gptqueue" || (value.startsWith("/") && RUNTIME_WORKING_DIRECTORY_PATTERN.test(value)),
      { message: "guest_bin must be 'gptqueue' or an absolute path" },
    ).default("gptqueue"),
    runner: z.array(runnerArgSchema).min(1).max(32).refine(
      (argv) => runnerExecutableSchema.safeParse(argv[0]).success,
      { message: "runner[0] must be a valid executable path or command name" },
    ),
    wake_notice_template: z.string().min(1).max(2048).optional(),
  }).superRefine((remote, ctx) => {
    if (!remote.allow_insecure_ssh_runner) {
      const missing = validateSshRunnerArgs(remote.runner);
      if (missing.length > 0) {
        ctx.addIssue({
          code: z.ZodIssueCode.custom,
          path: ["runner"],
          message: `SSH runner missing mandatory hardening flags: ${missing.join(", ")}`,
        });
      }
    }
  }),
  policy: BridgePolicySchema.default(DEFAULT_BRIDGE_POLICY),
});

export type BridgeConfig = Readonly<z.infer<typeof BridgeConfigSchema>>;

const BridgePhaseSchema = z.enum(["starting", "connected", "reconnecting", "stopped"]);
const LocalEndpointStateSchema = z.enum([
  "unknown",
  "ready",
  "offline",
  "archived",
  "identity_mismatch",
  "wake_unavailable",
]);
const RemoteEndpointStateSchema = z.enum(["unknown", "ready", "disconnected", "identity_mismatch"]);
const BlockedReasonSchema = z.enum([
  "none",
  "local_offline",
  "local_archived",
  "local_identity_mismatch",
  "local_wake_unavailable",
  "remote_disconnected",
  "remote_identity_mismatch",
  "unrelated_head",
  "wake_budget_exhausted",
]);

export type BridgePhase = z.infer<typeof BridgePhaseSchema>;
export type LocalEndpointState = z.infer<typeof LocalEndpointStateSchema>;
export type RemoteEndpointState = z.infer<typeof RemoteEndpointStateSchema>;
export type BlockedReason = z.infer<typeof BlockedReasonSchema>;

const WakeRecordSchema = z.strictObject({
  generation: z.string().min(1),
  local_session_id: z.string().min(1),
  attempts: z.number().int().min(1),
  generation_attempts: z.number().int().min(1).default(1),
  last_wake_at_ms: z.number().int().min(0),
  last_message_id: z.string().min(1),
});

const OwnedClaimRecordSchema = z.strictObject({
  task_id: z.string().min(1),
  claimed_at_ms: z.number().int().min(0),
  expires_at_ms: z.number().int().min(0).default(0),
  remote_session_id: z.string().nullable().default(null),
});

export const PersistedBridgeStateSchema = z.strictObject({
  version: z.literal(1),
  phase: BridgePhaseSchema,
  local_state: LocalEndpointStateSchema,
  local_session_id: z.string().nullable(),
  local_epoch: z.number().int().min(0),
  remote_state: RemoteEndpointStateSchema,
  remote_session_id: z.string().nullable().default(null),
  pending_depth: z.number().int().min(0),
  pending_generation: z.string().nullable(),
  oldest_pending_age_ms: z.number().int().min(0).nullable(),
  head_sender: z.string().nullable(),
  unrelated_count: z.number().int().min(0).default(0),
  active_claims: z.number().int().min(0),
  dlq_depth: z.number().int().min(0),
  blocked_reason: BlockedReasonSchema,
  wake: WakeRecordSchema.nullable(),
  owned_claims: z.record(z.string().uuid(), OwnedClaimRecordSchema),
  updated_at_ms: z.number().int().min(0),
});

export type WakeRecord = Readonly<z.infer<typeof WakeRecordSchema>>;
export type OwnedClaimRecord = Readonly<z.infer<typeof OwnedClaimRecordSchema>>;
export type BridgeState = Readonly<Omit<z.infer<typeof PersistedBridgeStateSchema>, "wake" | "owned_claims">> &
  Readonly<{ wake: WakeRecord | null; owned_claims: Readonly<Record<string, OwnedClaimRecord>> }>;

export const RemoteInboxSnapshotSchema = z.object({
  status: z.literal("ok"),
  depth: z.number().int().min(0),
  generation: z.string().nullable(),
  oldest_timestamp: z.string().nullable(),
  oldest_age_ms: z.number().int().min(0).nullable(),
  head_sender: z.string().nullable(),
  head_id: z.string().nullable(),
  head_type: z.string().nullable(),
  unrelated_count: z.number().int().min(0).default(0),
  active_claims: z.number().int().min(0),
  active_claim_ids: z.array(z.string().uuid()).max(64).optional(),
  dlq_depth: z.number().int().min(0),
  session_id: z.string().optional(),
  server_now_ms: z.number().int().min(0).optional(),
});

export type RemoteInboxSnapshot = Readonly<Omit<z.infer<typeof RemoteInboxSnapshotSchema>, "status">>;

export type LocalHealthObservation =
  | Readonly<{ state: "ready"; session_id: string }>
  | Readonly<{ state: "offline" | "archived" | "identity_mismatch" | "wake_unavailable"; reason: string }>;

export type ReconcileAction =
  | Readonly<{ kind: "noop" }>
  | Readonly<{
      kind: "send_wake";
      generation: string;
      local_session_id: string;
      attempt: number;
      generation_attempt: number;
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

export type Result<T, E> = Readonly<{ ok: true; value: T }> | Readonly<{ ok: false; error: E }>;

export const ok = <T>(value: T): Result<T, never> => Object.freeze({ ok: true, value });
export const err = <E>(error: E): Result<never, E> => Object.freeze({ ok: false, error });

const NOOP: ReconcileAction = Object.freeze({ kind: "noop" });

export const wakeSenderName = (config: BridgeConfig): string =>
  config.local.wake_sender ?? `bridge-wake-${config.name}`;

/** Constant-time string comparison (SHA-256 normalized so lengths never leak). */
export const secretMatches = (expected: string, provided: string): boolean => {
  const a = createHash("sha256").update(expected, "utf8").digest();
  const b = createHash("sha256").update(provided, "utf8").digest();
  return timingSafeEqual(a, b);
};

/** Strip ANSI/OSC escapes, C0/C1 control chars, and Unicode bidi overrides from untrusted log text. */
export const sanitizeLogText = (raw: string, maxLen = 256): string =>
  raw
    // eslint-disable-next-line no-control-regex
    .replaceAll(/\u001b\][^\u0007\u001b]*(?:\u0007|\u001b\\)/gu, "")
    // eslint-disable-next-line no-control-regex
    .replaceAll(/\u001b\[[0-9;?]*[ -/]*[@-~]/gu, "")
    // eslint-disable-next-line no-control-regex
    .replaceAll(/[\u0000-\u001f\u007f-\u009f\u061c\u200e\u200f\u2028\u2029\u202a-\u202e\u2066-\u2069]/gu, " ")
    .replaceAll(/\s+/gu, " ")
    .trim()
    .slice(0, maxLen);

export const initialBridgeState = (nowMs: number): BridgeState =>
  Object.freeze({
    version: 1,
    phase: "starting",
    local_state: "unknown",
    local_session_id: null,
    local_epoch: 0,
    remote_state: "unknown",
    remote_session_id: null,
    pending_depth: 0,
    pending_generation: null,
    oldest_pending_age_ms: null,
    head_sender: null,
    unrelated_count: 0,
    active_claims: 0,
    dlq_depth: 0,
    blocked_reason: "none",
    wake: null,
    owned_claims: Object.freeze({}),
    updated_at_ms: nowMs,
  });

export const parsePersistedState = (
  raw: unknown,
  maxOwnedClaims: number,
  nowMs: number,
): Readonly<{ state: BridgeState; corrupt: boolean }> => {
  if (raw === null || raw === undefined) {
    return Object.freeze({ state: initialBridgeState(nowMs), corrupt: false });
  }
  const parsed = PersistedBridgeStateSchema.safeParse(raw);
  if (!parsed.success) {
    return Object.freeze({ state: initialBridgeState(nowMs), corrupt: true });
  }
  const ownedEntries = Object.entries(parsed.data.owned_claims)
    .slice(0, maxOwnedClaims)
    .map(([id, rec]) => [id, Object.freeze({ ...rec })] as const);
  // Clamp any future last_wake_at_ms caused by a backward NTP clock jump across restart.
  const wake = parsed.data.wake
    ? Object.freeze({
        ...parsed.data.wake,
        last_wake_at_ms: Math.min(parsed.data.wake.last_wake_at_ms, nowMs),
      })
    : null;
  return Object.freeze({
    corrupt: false,
    state: Object.freeze({
      ...parsed.data,
      phase: "starting",
      remote_state: "unknown",
      wake,
      owned_claims: Object.freeze(Object.fromEntries(ownedEntries)),
      updated_at_ms: nowMs,
    }),
  });
};

const stateSemanticKey = (state: BridgeState): string =>
  JSON.stringify({ ...state, updated_at_ms: 0, oldest_pending_age_ms: null });

/** True when two states differ on any semantic field (ignoring `updated_at_ms` and transient age tick). */
export const bridgeStateSemanticallyChanged = (prev: BridgeState, next: BridgeState): boolean =>
  stateSemanticKey(prev) !== stateSemanticKey(next);

export const wakeIdempotencyKey = (
  bridgeName: string,
  generation: string,
  localSessionId: string,
  attempt: number,
): string =>
  `bridge-wake-${createHash("sha256").update(JSON.stringify([bridgeName, generation, localSessionId, attempt])).digest("hex")}`;

const LOCAL_BLOCKED_MAP: Readonly<
  Record<Exclude<LocalHealthObservation["state"], "ready">, Exclude<BlockedReason, "none">>
> = Object.freeze({
  archived: "local_archived",
  identity_mismatch: "local_identity_mismatch",
  wake_unavailable: "local_wake_unavailable",
  offline: "local_offline",
});

/** Evict expired, dead-session, or remotely absent entries from `owned_claims`. */
export const pruneOwnedClaims = (
  state: BridgeState,
  opts: Readonly<{
    nowMs: number;
    remoteSessionId?: string | null;
    activeClaimIds?: readonly string[];
  }>,
): BridgeState => {
  const entries = Object.entries(state.owned_claims);
  if (entries.length === 0) return state;
  const activeSet = opts.activeClaimIds ? new Set(opts.activeClaimIds) : null;
  const kept = entries.filter(([claimId, rec]) => {
    if (rec.expires_at_ms > 0 && rec.expires_at_ms <= opts.nowMs) return false;
    if (opts.remoteSessionId && rec.remote_session_id && rec.remote_session_id !== opts.remoteSessionId) return false;
    if (activeSet && !activeSet.has(claimId)) return false;
    return true;
  });
  if (kept.length === entries.length) return state;
  return Object.freeze({
    ...state,
    owned_claims: Object.freeze(Object.fromEntries(kept)),
    updated_at_ms: opts.nowMs,
  });
};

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
  const next = Object.freeze({
    ...state,
    phase,
    remote_state: remoteState,
    blocked_reason,
    updated_at_ms: nowMs,
  });
  return remoteState === "disconnected" || remoteState === "identity_mismatch"
    ? pruneOwnedClaims(next, { nowMs })
    : next;
};

export const evaluateReconcile = (
  state: BridgeState,
  snapshot: RemoteInboxSnapshot | null,
  localHealth: LocalHealthObservation,
  config: BridgeConfig,
  nowMs: number,
  elapsedSinceLastWakeMs?: number,
): Readonly<{ state: BridgeState; action: ReconcileAction }> => {
  const pruned = pruneOwnedClaims(state, {
    nowMs,
    remoteSessionId: snapshot?.session_id ?? state.remote_session_id,
    activeClaimIds: snapshot?.active_claim_ids,
  });
  const sessionChanged = localHealth.state === "ready" && localHealth.session_id !== pruned.local_session_id;
  const pending_depth = snapshot?.depth ?? pruned.pending_depth;
  const pending_generation = snapshot ? snapshot.generation : pruned.pending_generation;
  const generationChanged =
    (snapshot !== null && (snapshot.depth === 0 || !snapshot.generation)) ||
    (pruned.wake !== null && pending_generation !== null && pruned.wake.generation !== pending_generation);

  // Preserve cross-session generation_attempts when the local session rotates on the same backlog
  // so oscillating sessions cannot trigger unbounded wake spam, while still granting a fresh
  // per-session attempt (resetting `attempts`) on restart!
  const priorGenAttempts = !generationChanged && pruned.wake ? pruned.wake.generation_attempts : 0;
  const wake: WakeRecord | null = generationChanged || sessionChanged ? null : pruned.wake;

  const base: BridgeState = Object.freeze({
    ...pruned,
    local_state: localHealth.state,
    local_session_id: localHealth.state === "ready" ? localHealth.session_id : pruned.local_session_id,
    local_epoch: sessionChanged ? pruned.local_epoch + 1 : pruned.local_epoch,
    remote_session_id: snapshot?.session_id ?? pruned.remote_session_id,
    pending_depth,
    pending_generation,
    oldest_pending_age_ms: snapshot ? snapshot.oldest_age_ms : pruned.oldest_pending_age_ms,
    head_sender: snapshot ? snapshot.head_sender : pruned.head_sender,
    unrelated_count: snapshot ? snapshot.unrelated_count : pruned.unrelated_count,
    active_claims: snapshot?.active_claims ?? pruned.active_claims,
    dlq_depth: snapshot?.dlq_depth ?? pruned.dlq_depth,
    blocked_reason: "none",
    wake,
    updated_at_ms: nowMs,
  });

  const block = (reason: Exclude<BlockedReason, "none">, shouldAlert: boolean) =>
    Object.freeze({
      state: Object.freeze({ ...base, blocked_reason: reason }),
      action: shouldAlert
        ? Object.freeze({
            kind: "alert" as const,
            reason,
            depth: base.pending_depth,
            oldest_age_ms: base.oldest_pending_age_ms,
            head_sender: base.head_sender,
          })
        : NOOP,
    });

  if (pruned.remote_state === "identity_mismatch") {
    return block("remote_identity_mismatch", pruned.blocked_reason !== "remote_identity_mismatch");
  }
  if (localHealth.state !== "ready") {
    const reason = LOCAL_BLOCKED_MAP[localHealth.state];
    const urgent =
      reason === "local_wake_unavailable"
        ? reason !== pruned.blocked_reason
        : base.pending_depth > 0 && reason !== pruned.blocked_reason;
    return block(reason, urgent);
  }
  if (pruned.remote_state !== "ready") {
    return block("remote_disconnected", false);
  }
  if (!snapshot) {
    // Local-only health refresh (e.g., from socket authorization): preserve remote blocked_reason.
    const preserved =
      pruned.blocked_reason === "local_offline" ||
      pruned.blocked_reason === "local_archived" ||
      pruned.blocked_reason === "local_identity_mismatch" ||
      pruned.blocked_reason === "local_wake_unavailable" ||
      pruned.blocked_reason === "remote_disconnected"
        ? "none"
        : pruned.blocked_reason;
    return Object.freeze({ state: Object.freeze({ ...base, blocked_reason: preserved }), action: NOOP });
  }
  if (snapshot.depth === 0 || !snapshot.generation) {
    return Object.freeze({ state: Object.freeze({ ...base, oldest_pending_age_ms: null, wake: null }), action: NOOP });
  }
  if (snapshot.head_sender === null || !config.remote.allowed_peers.includes(snapshot.head_sender)) {
    return block("unrelated_head", pruned.blocked_reason !== "unrelated_head" || pruned.head_sender !== snapshot.head_sender);
  }

  const maxGenAttempts = config.policy.max_wake_attempts * 3;
  const activeWake =
    wake && wake.generation === snapshot.generation && wake.local_session_id === localHealth.session_id ? wake : null;
  if (
    (activeWake && activeWake.attempts >= config.policy.max_wake_attempts) ||
    priorGenAttempts >= maxGenAttempts
  ) {
    return block("wake_budget_exhausted", pruned.blocked_reason !== "wake_budget_exhausted");
  }

  if (activeWake) {
    // Use monotonic elapsed when supplied; clamp backward wall-clock jumps to elapsed.
    const elapsed =
      elapsedSinceLastWakeMs !== undefined
        ? elapsedSinceLastWakeMs
        : nowMs < activeWake.last_wake_at_ms
          ? config.policy.rewake_cooldown_ms
          : nowMs - activeWake.last_wake_at_ms;
    if (elapsed < config.policy.rewake_cooldown_ms) {
      return Object.freeze({ state: base, action: NOOP });
    }
  }

  const attempt = activeWake ? activeWake.attempts + 1 : 1;
  const generation_attempt = priorGenAttempts + 1;
  return Object.freeze({
    state: base,
    action: Object.freeze({
      kind: "send_wake" as const,
      generation: snapshot.generation,
      local_session_id: localHealth.session_id,
      attempt,
      generation_attempt,
      idempotency_key: wakeIdempotencyKey(config.name, snapshot.generation, localHealth.session_id, attempt),
      depth: snapshot.depth,
      oldest_age_ms: snapshot.oldest_age_ms,
    }),
  });
};

export const recordWakeAccepted = (state: BridgeState, wake: WakeRecord, nowMs: number): BridgeState =>
  Object.freeze({ ...state, wake: Object.freeze({ ...wake }), updated_at_ms: nowMs });

export const recordClaimOwned = (
  state: BridgeState,
  claimId: string,
  taskId: string,
  maxOwnedClaims: number,
  nowMs: number,
  expiresAtMs = 0,
  remoteSessionId: string | null = null,
): Result<BridgeState, "claim_capacity_reached"> => {
  const pruned = pruneOwnedClaims(state, { nowMs, remoteSessionId });
  if (!Object.hasOwn(pruned.owned_claims, claimId) && Object.keys(pruned.owned_claims).length >= maxOwnedClaims) {
    return err("claim_capacity_reached");
  }
  return ok(Object.freeze({
    ...pruned,
    owned_claims: Object.freeze({
      ...pruned.owned_claims,
      [claimId]: Object.freeze({
        task_id: taskId,
        claimed_at_ms: nowMs,
        expires_at_ms: expiresAtMs,
        remote_session_id: remoteSessionId,
      }),
    }),
    updated_at_ms: nowMs,
  }));
};

export const updateClaimExpiry = (state: BridgeState, claimId: string, expiresAtMs: number, nowMs: number): BridgeState => {
  const existing = state.owned_claims[claimId];
  if (!existing) return state;
  return Object.freeze({
    ...state,
    owned_claims: Object.freeze({
      ...state.owned_claims,
      [claimId]: Object.freeze({ ...existing, expires_at_ms: expiresAtMs }),
    }),
    updated_at_ms: nowMs,
  });
};

export const releaseClaimOwned = (state: BridgeState, claimId: string, nowMs: number): BridgeState => {
  if (!Object.hasOwn(state.owned_claims, claimId)) return state;
  const remaining = Object.entries(state.owned_claims).filter(([key]) => key !== claimId);
  return Object.freeze({ ...state, owned_claims: Object.freeze(Object.fromEntries(remaining)), updated_at_ms: nowMs });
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
    content: z.string().max(MAX_CONTENT_CHARS),
    idempotency_key: z.string().min(1).max(128),
  }),
  z.strictObject({
    op: z.literal("reply"),
    claim_id: uuidSchema,
    content: z.string().max(MAX_CONTENT_CHARS),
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
    | "local_wake_unavailable"
    | "remote_not_ready";
  reason?: string;
}>;

/** Pre-auth check: verify caller token and parse request BEFORE any Redis or disk work. */
export const authenticateSocketEnvelope = (
  callerId: unknown,
  rawRequest: unknown,
  config: BridgeConfig,
): Result<BridgeSocketRequest, BridgeDenyError> => {
  if (typeof callerId !== "string" || !secretMatches(config.local.caller_id, callerId)) {
    return err(Object.freeze({ code: "unauthorized_caller" }));
  }
  const parsed = BridgeSocketRequestSchema.safeParse(rawRequest);
  if (!parsed.success) return err(Object.freeze({ code: "invalid_request" }));
  return ok(parsed.data);
};

export const authorizeSocketRequest = (
  callerId: unknown,
  rawRequest: unknown,
  state: BridgeState,
  config: BridgeConfig,
): Result<BridgeSocketRequest, BridgeDenyError> => {
  const authed = authenticateSocketEnvelope(callerId, rawRequest, config);
  if (!authed.ok) return authed;
  const req = authed.value;
  if (req.op === "status") return ok(req);
  if (state.local_state === "archived") return err(Object.freeze({ code: "local_archived" }));
  if (state.local_state === "wake_unavailable") return err(Object.freeze({ code: "local_wake_unavailable" }));
  if (state.local_state !== "ready") return err(Object.freeze({ code: "local_not_ready", reason: state.local_state }));
  if (state.remote_state !== "ready") return err(Object.freeze({ code: "remote_not_ready", reason: state.remote_state }));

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

export const nextReconnectDelay = (
  currentMs: number,
  initialMs: number,
  maxMs: number,
  jitterFactor = 0.25,
  rand: () => number = Math.random,
): number => {
  const base = currentMs <= 0 ? initialMs : Math.min(currentMs * 2, maxMs);
  const spread = Math.round(base * jitterFactor * (rand() * 2 - 1));
  return Math.max(initialMs, Math.min(maxMs, base + spread));
};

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
  "After=network-online.target",
  "Wants=network-online.target",
  "",
  "[Service]",
  "Type=exec",
  `WorkingDirectory=${config.state_dir}`,
  `ExecStart=${systemdQuote(nodeBin)} ${systemdQuote(gptqueueBin)} bridge-daemon --config ${systemdQuote(configPath)}`,
  "Restart=on-failure",
  "RestartSec=10",
  "UMask=0077",
  "LimitCORE=0",
  "NoNewPrivileges=yes",
  "PrivateTmp=yes",
  "ProtectSystem=strict",
  `ReadWritePaths=${config.state_dir}`,
  "RestrictAddressFamilies=AF_UNIX AF_INET AF_INET6",
  "MemoryMax=256M",
  "KillMode=control-group",
  "TimeoutStopSec=12",
  "",
  "[Install]",
  "WantedBy=default.target",
  "",
].join("\n");
