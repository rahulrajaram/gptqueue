/**
 * Runtime continuity for clients without a bound runtime mailbox (ID-5).
 *
 * Codex and Pi sidecars prove "same runtime" through their runtime-mailbox
 * mapping (registered-shell/runtime-mailbox.ts). Clients whose name is not
 * adopted through such a mapping (OpenCode, the Claude Code stdio server, the
 * agy sentinel) still restart and keep answering tasks they received before
 * the restart. They declare a stable host runtime identity, and this module
 * records the same two facts the push scripts already check:
 *
 *   - a continuity key `{agent, working_directory}` for (client, runtime_id), and
 *   - `gptq:runtime-proof:<agent>` naming that key, its value and the
 *     agent's current registry value.
 *
 * Both are written only when a registration is published. While it is
 * provisional its evidence lives in `gptq:runtime-proof-pending:<agent>`
 * (SessionStore), so a failed attempt never touches a completed owner's keys.
 * A task's ledger copies the proof, or that pending evidence while its
 * registration is the exact current registry value (bounded-push*.lua); a restarted replier
 * that re-records the same key and value passes the same_runtime check
 * instead of RECIPIENT_REGISTRATION_CHANGED. The identifiers are not secrets
 * (a Claude session id, an OpenCode session id, an agy conversation id, a
 * working directory): this prevents ACCIDENTAL cross-runtime replies under a
 * reused name, not a deliberate impersonation by a local process that knows
 * them (the loopback single-user trust model). Unlike runtime-mailbox mappings,
 * both keys expire (refreshed while the client lives), so they never pin a
 * name against the registry reaper or exact retirement.
 */
import { createHash } from "node:crypto";
import type { Redis } from "ioredis";
import { SESSION_KEYS } from "./keys.js";

/** Same lifetime as a task ledger: continuity older than any open ledger proves nothing. */
export const RUNTIME_CONTINUITY_TTL_SECONDS = 604800;

/**
 * A stable runtime identity, never inferred from the agent name. Declared by
 * the owning host (OpenCode backend, Claude stdio server or daemon-mode thin
 * client, agy sentinel), or supplied by a client on register_agent
 * (`origin: "supplied"`). A supplied identity is namespaced in both the
 * continuity key and value, so it can never equal, and so never satisfy ID-5
 * for, a host-declared runtime whose (public) identifiers it copies.
 */
export type RuntimeContinuityIdentity = Readonly<{
  client: string;
  runtimeId: string;
  workingDirectory: string;
  origin?: "supplied";
}>;

/**
 * Wire-format bounds for a runtime identity a client supplies on
 * register_agent (`runtime_identity`). Client kind: a short lowercase token
 * (`claude`, `opencode`, `my-http-client`). Runtime id: 1-256 printable ASCII
 * characters without whitespace (session/conversation ids, `process:<pid>:<start>`).
 * Working directory: optional, at most 4096 characters, no C0/C1 control,
 * line/paragraph separator or bidirectional-control characters.
 * These only keep the key and log lines well formed; the identity is never a
 * credential (see above).
 */
export const RUNTIME_CLIENT_PATTERN = /^[a-z][a-z0-9_-]{0,31}$/u;
export const RUNTIME_ID_PATTERN = /^[\x21-\x7e]{1,256}$/u;
export const RUNTIME_WORKING_DIRECTORY_MAX = 4096;
// eslint-disable-next-line no-control-regex
export const RUNTIME_WORKING_DIRECTORY_PATTERN = /^[^\u0000-\u001f\u007f-\u009f\u061c\u200e\u200f\u2028\u2029\u202a-\u202e\u2066-\u2069]*$/u;

/** register_agent's `runtime_identity` argument (snake_case wire shape). */
export type RuntimeIdentityArgument = Readonly<{ client: string; runtime_id: string; working_directory?: string }>;

/**
 * Wire shape -> internal identity; an omitted working directory is the empty
 * string. `supplied` (register_agent's argument) namespaces it; the daemon-mode
 * thin client's host channel passes false so it matches direct-mode Claude.
 */
export const runtimeIdentityFromArgument = (argument: RuntimeIdentityArgument, supplied: boolean): RuntimeContinuityIdentity =>
  Object.freeze({
    client: argument.client, runtimeId: argument.runtime_id, workingDirectory: argument.working_directory ?? "",
    ...(supplied ? { origin: "supplied" as const } : {}),
  });

/** Internal identity -> wire shape (used by the daemon-mode thin client). */
export const runtimeIdentityArgument = (identity: RuntimeContinuityIdentity): RuntimeIdentityArgument =>
  Object.freeze({ client: identity.client, runtime_id: identity.runtimeId, working_directory: identity.workingDirectory });

/**
 * Per (client, runtime, agent): two names registered from one runtime (for
 * example a Claude session that registers a second name) each keep their own
 * record, so neither overwrites the other's.
 */
export const runtimeContinuityKey = (identity: RuntimeContinuityIdentity, agent: string): string =>
  `gptq:runtime-continuity:${createHash("sha256").update(JSON.stringify(identity.origin === "supplied"
    ? [identity.client, identity.runtimeId, agent, "supplied"]
    : [identity.client, identity.runtimeId, agent])).digest("hex")}`;

/** The mapping value the push scripts compare byte for byte; deterministic for one agent and directory. */
export const runtimeContinuityValue = (agent: string, identity: RuntimeContinuityIdentity): string =>
  JSON.stringify(identity.origin === "supplied"
    ? { agent, working_directory: identity.workingDirectory, origin: "supplied" }
    : { agent, working_directory: identity.workingDirectory });

/** True for a continuity value recorded from a client-supplied identity. */
export const isSuppliedContinuityValue = (value: string): boolean => {
  try { return (JSON.parse(value) as { origin?: unknown } | null)?.origin === "supplied"; } catch { return false; }
};

/**
 * The one continuity writer, shared by the refresh below and by the registry
 * scripts in session-store.ts, so a registration can publish its value and its
 * runtime proof in one atomic step (a task ledgered in between would carry no
 * runtime, and a different runtime could then answer it as "unverified").
 * record_continuity(proof key, continuity key, value, registration, ttl)
 * returns 1 recorded, 2 a bound runtime-mailbox proof owns the agent (left
 * untouched), 3 the proof key is unusable (left untouched; continuity is best
 * effort and never fails the caller's other writes). Only completed
 * registrations record here; a provisional one keeps its evidence in
 * SESSION_KEYS.runtimeProofPending until its audited publication.
 */
export const continuityLua = `
local function record_continuity(proof_key, key, value, registration, ttl)
  local t = redis.call('TYPE', proof_key).ok
  if t ~= 'string' and t ~= 'none' then return 3 end
  local existing = redis.call('GET', proof_key)
  if existing then
    local ok, proof = pcall(cjson.decode, existing)
    if ok and type(proof) == 'table' and type(proof.key) == 'string'
        and string.sub(proof.key, 1, 21) == 'gptq:runtime-mailbox:' then return 2 end
  end
  local proof = {key = key, value = value, registration = registration}
  redis.call('SET', key, value, 'EX', ttl)
  redis.call('SET', proof_key, cjson.encode(proof), 'EX', ttl)
  return 1
end
`;

/**
 * KEYS: 1 continuity key, 2 session hash, 3 session lease, 4 agent sessions,
 * 5 registry, 6 runtime proof. ARGV: 1 value, 2 agent, 3 session id, 4 ttl.
 * Returns record_continuity's reply, or 0 when the session does not hold the
 * agent (nothing written).
 */
const RECORD_SCRIPT = `
${continuityLua}
if redis.call('HGET', KEYS[2], 'agent_name') ~= ARGV[2]
    or redis.call('EXISTS', KEYS[3]) ~= 1
    or redis.call('SISMEMBER', KEYS[4], ARGV[3]) ~= 1 then return 0 end
local registration = redis.call('HGET', KEYS[5], ARGV[2])
if not registration then return 0 end
return record_continuity(KEYS[6], KEYS[1], ARGV[1], registration, tonumber(ARGV[4]))
`;

export type ContinuityRecord = Readonly<{ key: string; value: string }>;

/** The continuity record `identity` keeps for `agent`. */
export const continuityRecord = (identity: RuntimeContinuityIdentity, agent: string): ContinuityRecord =>
  Object.freeze({ key: runtimeContinuityKey(identity, agent), value: runtimeContinuityValue(agent, identity) });

/** Record continuity for `agent` held by `sessionId`; null when nothing was recorded. */
export const recordRuntimeContinuity = async (
  redis: Redis, identity: RuntimeContinuityIdentity, agent: string, sessionId: string,
): Promise<ContinuityRecord | null> => {
  const record = continuityRecord(identity, agent);
  const result = await redis.eval(RECORD_SCRIPT, 6, record.key, SESSION_KEYS.session(sessionId), SESSION_KEYS.lease(sessionId),
    SESSION_KEYS.agentSessions(agent), SESSION_KEYS.registry, SESSION_KEYS.runtimeProof(agent),
    record.value, agent, sessionId, RUNTIME_CONTINUITY_TTL_SECONDS);
  if (result === 3) throw new Error(`runtime proof key for '${agent}' has the wrong type`);
  return result === 1 ? record : null;
};
