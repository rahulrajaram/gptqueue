import { routeKey, liveKey, routeState } from "../core/wake-route.js";
import { randomUUID } from "node:crypto";
import { Redis } from "ioredis";
import { HEARTBEAT_TTL, HEARTBEAT_INTERVAL } from "./types.js";
import type { QueueMessage } from "./types.js";
import { SESSION_KEYS, CLAIM_KEYS, DLQ_KEYS, DLQ_PROVISIONAL, SESSION_DEFAULTS } from "../core/keys.js";
import { sessionTag, sessionFingerprint } from "../core/session-tag.js";
import { auditClaudeSession, auditOrGapLua, auditRuntime, REGISTRATION_AUDIT_MAXLEN, type RegistrationAuditEvent } from "../core/registration-audit.js";
import { occupancyGuardLua, recheckHintLua } from "../core/occupancy-guard.js";
import { AdoptionRefusedError, parseGuardReply, RUNTIME_ADOPTION_REFUSALS } from "../core/adoption-refusal.js";
import { sweepProvisional } from "../core/provisional-sweeper.js";
import { MailboxStore, type QueueStatusEntry, type TaskAdmissionIdentity } from "../core/mailbox-store.js";
import { SessionStore } from "../core/session-store.js";
import { CustodyStore } from "../core/custody-store.js";
import { ActorDirectory } from "../core/actor-directory.js";
import { WakeLeaseStore } from "../core/wake-lease.js";
import { TaskClaimStore, purgeActorClaimsLua } from "../core/task-claim-store.js";
import { tryNotifyDeadLetters } from "../core/dlq-notice.js";
import { interactiveMetadata, discoveryNames, discoveryPage, discoveryRecord, type AgentDiscoveryMetadata, type AgentDiscoveryRecord, type DiscoveryPage, type DiscoveryPaging } from "../core/agent-discovery.js";
import { GptQueueError } from "./errors.js";
import { continuityLua, continuityRecord, recordRuntimeContinuity, RUNTIME_CONTINUITY_TTL_SECONDS, type ContinuityRecord, type RuntimeContinuityIdentity } from "../core/runtime-continuity.js";
import { resolveRedisUrl } from "../core/redis-url.js";
import { initialBinding, transitionBinding, type SessionBindingState, type Registration } from "./session-binding-state.js";

export type RuntimeIdentitySource = "host" | "channel" | "registration";
const RUNTIME_SOURCE_RANK: Readonly<Record<RuntimeIdentitySource, number>> = Object.freeze({ host: 3, channel: 2, registration: 1 });
/** A runtime identity carried by one register_agent call (see adoptRegistrationRuntimeIdentity). */
export type RegistrationRuntimeIdentity = Readonly<{ identity: RuntimeContinuityIdentity; source: "channel" | "registration" }>;

/** How often a live client re-records its runtime continuity (TTL: RUNTIME_CONTINUITY_TTL_SECONDS). */
const CONTINUITY_REFRESH_MS = 10 * 60 * 1000;

// A same-session reconnect may still have the previous identity when the
// registration's publication has already installed its replacement in Redis.
const RECORD_RECONNECT_CONTINUITY = `
${continuityLua}
if redis.call('HGET', KEYS[2], 'agent_name') ~= ARGV[2]
    or redis.call('EXISTS', KEYS[3]) ~= 1
    or redis.call('SISMEMBER', KEYS[4], ARGV[3]) ~= 1 then return 0 end
local registration = redis.call('HGET', KEYS[5], ARGV[2])
if not registration then return 0 end
if redis.call('TYPE', KEYS[6]).ok == 'string' then
  local ok, proof = pcall(cjson.decode, redis.call('GET', KEYS[6]))
  if ok and type(proof) == 'table' and proof.registration == registration
      and type(proof.key) == 'string' and string.sub(proof.key, 1, 24) == 'gptq:runtime-continuity:'
      and (proof.key ~= KEYS[1] or proof.value ~= ARGV[1]) then return 0 end
end
return record_continuity(KEYS[6], KEYS[1], ARGV[1], registration, tonumber(ARGV[4]))
`;

/**
 * Retire a name in ONE atomic step (RF5): close this client's session, then
 * delete the registry entry, mailbox, heartbeat and all durable claim state.
 * A registration of the same name lands wholly before it (a co-owner this
 * destructive unregister retires, as before) or wholly after it (a new owner
 * whose state nothing here touches); it can no longer fall in between and
 * lose its claims.
 *
 * KEYS: 1 session, 2 lease, 3 agent sessions, 4 registry, 5 inbox,
 *       6 mailbox meta, 7 heartbeat, 8 claims, 9 claims index, 10 DLQ,
 *       11 inbox events, 12 inbox trace
 * ARGV: 1 agent name, 2 session id ('' when there is none)
 */
/**
 * Bounded retry for the FINAL teardown release (record lookup and close). The
 * transport's onclose calls `releaseOwnedRegistration()` once and then shuts
 * down, so a single transient
 * failure there would strand the session record and its membership with nobody
 * left to release them — retention alone cannot help that caller. Each entry gets at
 * most three record-lookup attempts and three close attempts, each with two 50 ms
 * delays. Redis operation time is additional.
 */
const TEARDOWN_RELEASE_ATTEMPTS = 3;
const TEARDOWN_RELEASE_RETRY_MS = 50;

/**
 * Run `action` up to `attempts` times (at least once), pausing between tries.
 * Resolves to the value on success, or `{ ok: false }` once every attempt failed;
 * never rejects, so callers decide what a total failure means.
 */
async function withBoundedRetry<T>(
  attempts: number,
  action: () => Promise<T>,
): Promise<{ ok: true; value: T } | { ok: false }> {
  const limit = Math.max(1, attempts);
  for (let attempt = 1; ; attempt += 1) {
    try {
      return { ok: true, value: await action() };
    } catch {
      if (attempt >= limit) return { ok: false };
      await new Promise((resolve) => setTimeout(resolve, TEARDOWN_RELEASE_RETRY_MS));
    }
  }
}

const UNREGISTER_SCRIPT = `
${purgeActorClaimsLua}
if redis.call('EXISTS', KEYS[13]) == 1 then return -1 end
if ARGV[2] ~= '' then
  redis.call('DEL', KEYS[1], KEYS[2])
  redis.call('SREM', KEYS[3], ARGV[2])
end
redis.call('HDEL', KEYS[4], ARGV[1])
local removed = purge_actor_claims(KEYS[8], KEYS[9], KEYS[10], KEYS[11], KEYS[12], ARGV[1])
redis.call('DEL', KEYS[5], KEYS[6], KEYS[7])
return removed
`;

/**
 * Lua: move every envelope from KEYS[src] to KEYS[dst]'s tail, re-addressing
 * the top-level "to" from ARGV source to target by exact text substitution
 * (no cjson round trip, which would alter numbers and reject unpaired
 * surrogates). An envelope without that exact field moves unchanged.
 */
const forwardProvisionalLua = (src: string, dst: string, sourceArg: string, targetArg: string): string => `
      local fromField = '"to":' .. cjson.encode(${sourceArg})
      local toField = '"to":' .. cjson.encode(${targetArg})
      local pending = redis.call('LRANGE', ${src}, 0, -1)
      for _, raw in ipairs(pending) do
        local at = string.find(raw, fromField, 1, true)
        if at then raw = string.sub(raw, 1, at - 1) .. toField .. string.sub(raw, at + #fromField) end
        redis.call('RPUSH', ${dst}, raw)
        -- COR-F1: the sender's outstanding-reply owner follows the task, as in
        -- the provisional sweeper, so the target's reply still wakes the sender.
        local ok, msg = pcall(cjson.decode, raw)
        if ok and type(msg) == 'table' and msg.type == 'task' and type(msg.from) == 'string' and type(msg.id) == 'string' then
          local owner = '${SESSION_KEYS.outstanding("", "").slice(0, -1)}' .. msg.from .. ':' .. msg.id
          if redis.call('GET', owner) == ${sourceArg} then redis.call('SET', owner, ${targetArg}, 'KEEPTTL') end
        end
      end
      redis.call('DEL', ${src})
      -- COR-F2: a send that resolved the source before this step forwards to
      -- the target instead of landing in the deleted, unclaimed queue.
      redis.call('SET', '${SESSION_KEYS.forward("")}' .. ${sourceArg}, 'to:' .. ${targetArg}, 'EX', ${SESSION_DEFAULTS.FORWARD_TOMBSTONE_TTL_SECONDS})`;

/**
 * Shutdown retirement outcome. Only "retired" changed anything:
 * "mapping_changed" means the runtime mapping no longer names the refused
 * target, "claims_held" means the provisional name still holds a claim, and
 * "not_owner" means this client does not hold that provisional name.
 */
export type ProvisionalRetirement = "retired" | "claims_held" | "mapping_changed" | "not_owner";

type ParsedRegistration = Readonly<{ name: string; reg: Record<string, unknown> }>;

/** Registrations whose JSON is an object, in input order; corrupt ones are skipped. */
const parseRegistrations = (registry: ReadonlyArray<readonly [string, string]>): ParsedRegistration[] =>
  registry.flatMap(([name, json]) => {
    let parsed: unknown;
    try { parsed = JSON.parse(json); } catch { return []; }
    return parsed && typeof parsed === "object" && !Array.isArray(parsed)
      ? [Object.freeze({ name, reg: parsed as Record<string, unknown> })] : [];
  });

/**
 * Validate the binding and optionally refresh its legacy heartbeat.
 * KEYS: heartbeat, retired marker, optional session hash and name membership set.
 * ARGV: ttl (empty for validation only), optional name and session id.
 * Returns 1 for a valid binding, 0 for a stale binding, or -1 for retirement.
 */
const HEARTBEAT_SCRIPT = `
if #KEYS == 4 and (redis.call('HGET', KEYS[3], 'agent_name') ~= ARGV[2]
  or redis.call('SISMEMBER', KEYS[4], ARGV[3]) ~= 1) then return 0 end
if redis.call('EXISTS', KEYS[2]) == 1 then return -1 end
if ARGV[1] ~= '' then redis.call('SET', KEYS[1], 'alive', 'EX', ARGV[1]) end
return 1
`;

/**
 * adoptIdentity reply when the target name is explicitly retired; refused
 * before any write. Classified as "name_retired" (RUNTIME_ADOPTION_REFUSALS).
 */
const ADOPTION_TARGET_RETIRED = -7;

type RuntimeMapping = Readonly<{ agent: string; key: string; value: string }>;
type PendingResume = {
  sessionId: string;
  candidate: string | null;
  done: Promise<string>;
};

export class RedisClient {
  private redis: Redis;
  private subscriber: Redis;
  private closing = false;
  private connectionsForcedClosed = false;
  private heartbeatTimer: ReturnType<typeof setInterval> | null = null;
  private binding: SessionBindingState;
  // Registration proof can outlive a borrow of the exact held registration.
  private continuityFence = 0;
  private get _ownership(): SessionBindingState["ownership"] { return this.binding.ownership; }
  /** Set only after restoreRuntimeMailbox verified the service mapping. Rechecked by admission Lua. */
  private verifiedRuntimeMapping: RuntimeMapping | null = null;
  // Share queued starts only until the first caller begins validation.
  private readonly scheduledResumes = new Map<string, Promise<string>>();
  private pendingResume: PendingResume | null = null;
  private readonly pendingAdoptions = new Set<Promise<void>>();
  /** Host-declared runtime identity whose continuity this client records (core/runtime-continuity.ts). */
  private runtimeContinuity: RuntimeContinuityIdentity | null = null;
  /** Who declared runtimeContinuity; precedence host > channel > registration (RUNTIME_SOURCE_RANK). */
  private runtimeContinuitySource: RuntimeIdentitySource | null = null;
  private nextRuntimeCommit = 0;
  private adoptedRuntimeCommit = 0;
  private continuityRecordedAt = 0;
  private readonly mailbox: MailboxStore;
  private readonly sessionStore: SessionStore;
  private readonly custodyStore: CustodyStore;
  private readonly actorDirectoryStore: ActorDirectory;
  private readonly wakeLeaseStore: WakeLeaseStore;
  private readonly taskClaimStore: TaskClaimStore;
  readonly queueBound: number;
  /**
   * Observers told about every change to the identity this client holds
   * (name and session), after the change is committed. Used by runtime
   * adapters that publish "the name this session holds" (Claude hooks).
   * Observer failures never affect the identity operation.
   */
  private readonly identityObservers: Array<(name: string | null, sessionId: string | null) => void> = [];

  onIdentityChange(observer: (name: string | null, sessionId: string | null) => void): void {
    this.identityObservers.push(observer);
  }

  private notifyIdentity(): void {
    for (const observer of this.identityObservers) {
      if (this.closing && (this.binding.name !== null || this.binding.sessionId !== null)) return;
      try { observer(this.binding.name, this.binding.sessionId); } catch { /* observers are advisory */ }
    }
  }

  /** Internal adapter connection; lifecycle remains owned by this client. */
  get adapterConnection(): Redis {
    return this.redis;
  }

  get custody(): CustodyStore {
    return this.custodyStore;
  }

  get sessions(): SessionStore {
    return this.sessionStore;
  }

  get actorDirectory(): ActorDirectory {
    return this.actorDirectoryStore;
  }

  get wakeLease(): WakeLeaseStore {
    return this.wakeLeaseStore;
  }

  get taskClaim(): TaskClaimStore {
    return this.taskClaimStore;
  }

  get agentName(): string | null {
    return this.binding.name ?? this.pendingResume?.candidate ?? null;
  }

  get sessionId(): string | null {
    return this.binding.name === null && this.pendingResume?.candidate
      ? this.pendingResume.sessionId : this.binding.sessionId;
  }

  /** Internal runtime adapter hint; never treated as authority without Redis's atomic recheck. */
  noteVerifiedRuntimeMapping(agent: string, key: string, value: string): void {
    this.verifiedRuntimeMapping = { agent, key, value };
  }

  /**
   * ID-5: declare the stable host runtime this client speaks for (OpenCode
   * session, Claude process, agy conversation). Every registration then
   * records its continuity, refreshed on the heartbeat, so this runtime can
   * still answer tasks it received before a restart. Call before register().
   */
  setRuntimeContinuity(identity: RuntimeContinuityIdentity): void {
    this.runtimeContinuity = Object.freeze({ ...identity });
    this.runtimeContinuitySource = "host";
  }

  /**
   * ID-5: adopt the runtime identity a register_agent call carried, once that
   * registration has been published (a refused registration, e.g.
   * AGENT_NAME_HELD, changes nothing). "channel" is the daemon-mode thin
   * client's out-of-band Claude identity (host-declared, from request _meta);
   * "registration" is the caller's `runtime_identity` argument (namespaced,
   * see core/runtime-continuity.ts). A lower-ranked identity never displaces a
   * higher one (logged runtime_identity_ignored). The adopted identity
   * persists for this client: a later register_agent without one keeps it.
   * Continuity only: never sender proof.
   */
  private adoptRegistrationRuntimeIdentity(declared: RegistrationRuntimeIdentity | undefined, order: number): void {
    if (!declared) return;
    const current = this.runtimeContinuitySource;
    if (this.outranks(declared)) {
      process.stderr.write(`${JSON.stringify({ event: "runtime_identity_ignored", reason: `${current}_declared`, client: declared.identity.client })}\n`);
      return;
    }
    // Concurrent registrations can publish out of order. Stamp order at the
    // binding commit so, within a source, the newest committed registration wins.
    if (current === declared.source && order < this.adoptedRuntimeCommit) return;
    this.runtimeContinuity = Object.freeze({ ...declared.identity });
    this.runtimeContinuitySource = declared.source;
    this.adoptedRuntimeCommit = order;
  }

  /** True when the identity this client already holds outranks `declared` (RUNTIME_SOURCE_RANK). */
  private outranks(declared: RegistrationRuntimeIdentity): boolean {
    const current = this.runtimeContinuitySource;
    return current !== null && RUNTIME_SOURCE_RANK[current] > RUNTIME_SOURCE_RANK[declared.source];
  }

  /** The identity a registration carrying `declared` would record, without adopting it. */
  private registrationContinuity(name: string, declared: RegistrationRuntimeIdentity | undefined): ContinuityRecord | undefined {
    const identity = declared && !this.outranks(declared) ? declared.identity : this.runtimeContinuity;
    return identity ? continuityRecord(identity, name) : undefined;
  }

  private transition(event: Parameters<typeof transitionBinding>[1]): boolean {
    const next = transitionBinding(this.binding, event);
    const changed = next.generation !== this.binding.generation;
    if (changed) {
      if (event.type !== "borrow" || next.name !== this.binding.name || next.sessionId !== this.binding.sessionId) {
        this.continuityFence++;
      }
      this.pendingResume = null;
      this.verifiedRuntimeMapping = null;
    }
    this.binding = next;
    return changed;
  }

  /** Record (or refresh) this runtime's continuity for the held name; best effort. */
  private async refreshRuntimeContinuity(registrationFence?: number): Promise<void> {
    const identity = this.runtimeContinuity, agent = this.binding.name, sid = this.binding.sessionId;
    if (!identity || !agent || !sid
      || (registrationFence !== undefined && registrationFence !== this.continuityFence)) return;
    const generation = this.binding.generation;
    const mapping = await this.recordContinuity(identity, agent, sid);
    if (mapping === undefined || this.closing || this.runtimeContinuity !== identity) return;
    if (this.binding.generation !== generation) {
      // A reconnect may have read before publication. Fill the gap only while
      // this registration is still held and no other mapping has been installed.
      if (registrationFence !== this.continuityFence || !mapping || this.verifiedRuntimeMapping !== null) return;
    }
    this.continuityRecordedAt = Date.now();
    if (mapping) this.verifiedRuntimeMapping = mapping;
    else if (this.verifiedRuntimeMapping?.key.startsWith("gptq:runtime-continuity:")) this.verifiedRuntimeMapping = null;
  }

  private async recordContinuity(
    identity: RuntimeContinuityIdentity, agent: string, sessionId: string, reconnectingHeldSession = false,
  ): Promise<RuntimeMapping | null | undefined> {
    try {
      if (reconnectingHeldSession) {
        const record = continuityRecord(identity, agent);
        const result = await this.redis.eval(RECORD_RECONNECT_CONTINUITY, 6, record.key, SESSION_KEYS.session(sessionId),
          SESSION_KEYS.lease(sessionId), SESSION_KEYS.agentSessions(agent), SESSION_KEYS.registry, SESSION_KEYS.runtimeProof(agent),
          record.value, agent, sessionId, RUNTIME_CONTINUITY_TTL_SECONDS);
        if (result === 3) throw new Error(`runtime proof key for '${agent}' has the wrong type`);
        return result === 1 ? { agent, ...record } : null;
      }
      const recorded = await recordRuntimeContinuity(this.redis, identity, agent, sessionId);
      return recorded && { agent, ...recorded };
    } catch (error) {
      process.stderr.write(`${JSON.stringify({ event: "runtime_continuity_failed", agent, message: (error as Error).message })}\n`);
    }
  }

  /**
   * A resumed (borrowed) session presents the continuity its name's owner
   * recorded, only while that proof names the current registration and its
   * key still holds the value; the push scripts recheck all of it.
   */
  private async inheritRuntimeContinuity(agent: string): Promise<RuntimeMapping | undefined> {
    try {
      const [proofRaw, registration] = await Promise.all([
        this.redis.get(SESSION_KEYS.runtimeProof(agent)), this.redis.hget(SESSION_KEYS.registry, agent)]);
      const proof = JSON.parse(proofRaw ?? "null") as { key?: unknown; value?: unknown; registration?: unknown } | null;
      if (!proof || typeof proof.key !== "string" || typeof proof.value !== "string"
        || !proof.key.startsWith("gptq:runtime-continuity:") || proof.registration !== registration) return;
      if (await this.redis.get(proof.key) !== proof.value) return;
      return { agent, key: proof.key, value: proof.value };
    } catch { /* no continuity to present; sends still work without it */ }
  }

  private taskAdmissionIdentity(): TaskAdmissionIdentity | undefined {
    if (!this.binding.sessionId) return undefined;
    const mapping = this.verifiedRuntimeMapping;
    return { sessionId: this.binding.sessionId,
      ...(mapping?.agent === this.binding.name ? { runtimeMapping: { key: mapping.key, value: mapping.value } } : {}) };
  }

  get registered(): boolean {
    return this.binding.name !== null;
  }

  /** True only when this connection owns the registration it currently holds. */
  get ownsRegistration(): boolean {
    return this._ownership === "owned" && this.binding.owned !== null;
  }

  private readonly backgroundRefresh: boolean;
  private readonly claudeDirectory?: string;

  constructor(
    agentName: string | null,
    redisUrl?: string,
    options: { readonly backgroundRefresh?: boolean; readonly claudeDirectory?: string } = {},
  ) {
    this.binding = initialBinding(agentName);
    this.claudeDirectory = options.claudeDirectory;
    this.backgroundRefresh = options.backgroundRefresh ?? true;
    this.queueBound = parseInt(
      process.env.GPTQ_QUEUE_BOUND || String(SESSION_DEFAULTS.DEFAULT_QUEUE_BOUND),
      10
    );
    // Validated before ioredis sees it: ioredis silently falls back to
    // localhost:6379 for a URL it cannot parse (core/redis-url.ts).
    const url = resolveRedisUrl(redisUrl, process.env, "redis://127.0.0.1:6379", "the configured Redis URL");
    this.redis = new Redis(url, { maxRetriesPerRequest: 3 });
    this.subscriber = new Redis(url, { maxRetriesPerRequest: 3 });
    this.mailbox = new MailboxStore(this.redis, this.subscriber, this.queueBound);
    this.sessionStore = new SessionStore(this.redis);
    this.custodyStore = new CustodyStore(this.redis);
    this.actorDirectoryStore = new ActorDirectory(this.redis);
    this.wakeLeaseStore = new WakeLeaseStore(this.redis);
    this.taskClaimStore = new TaskClaimStore(this.redis);
  }

  requireRegistered(): string {
    if (!this.binding.name) {
      throw new GptQueueError(
        "AGENT_NOT_REGISTERED",
        "Agent not registered. Call register_agent first with a name."
      );
    }
    return this.binding.name;
  }

  /** Atomically attach this provisional session to an offline, exactly mapped mailbox. */
  adoptIdentity(
    source: string,
    target: string,
    mappingKey: string,
    expectedMapping: string,
    runtimeId?: string
  ): Promise<void> {
    const adoption = this.applyIdentityAdoption(source, target, mappingKey, expectedMapping, runtimeId)
      .finally(() => { this.pendingAdoptions.delete(adoption); });
    this.pendingAdoptions.add(adoption);
    // The caller still receives the rejection. Observe it even if the caller drops the promise.
    void adoption.catch(() => {});
    return adoption;
  }

  private async applyIdentityAdoption(
    source: string,
    target: string,
    mappingKey: string,
    expectedMapping: string,
    runtimeId?: string
  ): Promise<void> {
    const candidate = this.binding.name === null && this.pendingResume?.candidate === source
      ? this.pendingResume : null;
    const sourceSessionId = candidate?.sessionId ?? (this.binding.name === source ? this.binding.sessionId : null);
    const sourceGeneration = this.binding.generation;
    if (!sourceSessionId || source === target) throw new Error("Continuity source ownership mismatch");
    const wrapper = SESSION_KEYS.wrapperClaim;
    // The target-occupancy guard is generated from the SAME shared
    // signal table as applyContinuity's occupied() (core/occupancy-guard.ts):
    // runtime-binding, heartbeat, wrapper claim, live session leases, and
    // unacknowledged claims-index entries, enforced by one occupied_target()
    // call (review finding F5 — the claims-index check was previously
    // missing here entirely, letting the runtime path adopt a claimed target
    // the operator path would refuse). Source-side guards (-4, -6) are
    // runtime-path-specific (sole-session ownership, quiet source) and have
    // no operator-path counterpart.
    // The success path XADDs a runtime_continuity audit event to the
    // same bounded stream the operator path uses, so the identity transfer
    // that runs WITHOUT a human in the loop is audited like one that doesn't.
    // A refusal returns {code, first blocking signal, recheck hint ms}; the
    // conditions are unchanged, only reported (core/adoption-refusal.ts).
    const defaultRuntime = auditRuntime(undefined, process.env);
    const result = await this.redis.eval(`
      ${occupancyGuardLua("occupied_target")}
      ${recheckHintLua("recheck")}
      ${auditOrGapLua}
      if redis.call('EXISTS', KEYS[22]) == 1 then return ${ADOPTION_TARGET_RETIRED} end
      if redis.call('GET', KEYS[1]) ~= ARGV[4] then return -1 end
      local sourceRaw = redis.call('HGET', KEYS[2], ARGV[1])
      local targetRaw = redis.call('HGET', KEYS[2], ARGV[2])
      if not sourceRaw or not targetRaw then return -2 end
      local sourceReg = cjson.decode(sourceRaw)
      local targetReg = cjson.decode(targetRaw)
      if redis.call('HGET', KEYS[3], 'agent_name') ~= ARGV[1] or redis.call('EXISTS', KEYS[4]) ~= 1 then return -3 end
      if redis.call('SCARD', KEYS[5]) ~= 1 or redis.call('SISMEMBER', KEYS[5], ARGV[3]) ~= 1 then return -4 end
      local occupied = occupied_target(ARGV[2], KEYS[7])
      if occupied == 'claims_index' then return {-5, occupied, recheck_claim(KEYS[18])} end
      if occupied then return {-5, occupied, false} end
      if redis.call('ZCARD', KEYS[9]) > 0 then return {-6, 'claims_index', recheck_claim(KEYS[9])} end
      if redis.call('EXISTS', KEYS[10]) == 1 then return {-6, 'outbound_activity', recheck_ttl(KEYS[10])} end
      if redis.call('EXISTS', KEYS[11]) == 1 then return {-6, 'wrapper_claim', false} end
      -- Scripts do not roll back. A wrong type on any key below already failed
      -- the adoption before the registration audit existed, part-way through
      -- its writes; it is checked here instead, before the first write and
      -- under the same conditions (the target queue, its inbox events and the
      -- outstanding-owner keys only matter when the source queue holds work),
      -- so such a failure now changes nothing. The audit stream is not among
      -- them: it never fails an adoption (audit_or_gap below).
      local function want(key, a, b)
        local t = redis.call('TYPE', key).ok
        if t ~= a and t ~= b then return redis.error_reply('WRONGTYPE adoption key ' .. key .. ' is ' .. t) end
        return nil
      end
      for _, k in ipairs({KEYS[3], KEYS[14], KEYS[15]}) do local e = want(k, 'hash', 'none'); if e then return e end end
      for _, k in ipairs({KEYS[6], '${SESSION_KEYS.provisional}'}) do local e = want(k, 'set', 'none'); if e then return e end end
      do local e = want(KEYS[8], 'list', 'none'); if e then return e end end
      do local e = want(KEYS[13], 'stream', 'none'); if e then return e end end
      if redis.call('LLEN', KEYS[8]) > 0 then
        do local e = want(KEYS[16], 'list', 'none'); if e then return e end end
        do local e = want(KEYS[17], 'stream', 'none'); if e then return e end end
        local fromField = '"to":' .. cjson.encode(ARGV[1])
        for _, raw in ipairs(redis.call('LRANGE', KEYS[8], 0, -1)) do
          local at = string.find(raw, fromField, 1, true)
          if at then raw = string.sub(raw, 1, at - 1) .. '"to":' .. cjson.encode(ARGV[2]) .. string.sub(raw, at + #fromField) end
          local ok, msg = pcall(cjson.decode, raw)
          if ok and type(msg) == 'table' and msg.type == 'task' and type(msg.from) == 'string' and type(msg.id) == 'string' then
            local e = want('${SESSION_KEYS.outstanding("", "").slice(0, -1)}' .. msg.from .. ':' .. msg.id, 'string', 'none'); if e then return e end
          end
        end
      end
      -- Registration audit (F3): the session now holds the target name.
      local client = type(sourceReg.metadata) == 'table' and sourceReg.metadata.client or nil
      local runtime = ARGV[6]
      if client == 'codex' or client == 'pi' or client == 'claude' or client == 'agy' or client == 'opencode' then runtime = client
      elseif type(client) == 'string' and client ~= '' then runtime = 'unknown' end
      local cwd = ARGV[8]
      if type(sourceReg.metadata) == 'table' and type(sourceReg.metadata.working_directory) == 'string' then cwd = sourceReg.metadata.working_directory end
      targetReg.pid = sourceReg.pid
      targetReg.metadata = targetReg.metadata or {}
      if sourceReg.metadata then
        targetReg.metadata.protocol_version = sourceReg.metadata.protocol_version
        targetReg.metadata.tool_names = sourceReg.metadata.tool_names
      end
      redis.call('HSET', KEYS[3], 'agent_name', ARGV[2])
      redis.call('SREM', KEYS[5], ARGV[3])
      redis.call('SADD', KEYS[6], ARGV[3])
      redis.call('HSET', KEYS[2], ARGV[2], cjson.encode(targetReg))
      -- A completed target value: drop its rollback bookkeeping (R2).
      redis.call('HDEL', KEYS[14], ARGV[2])
      redis.call('HDEL', KEYS[15], ARGV[2])
      redis.call('HDEL', KEYS[2], ARGV[1])
      -- This live session itself crossed the provisional identity boundary.
      -- The tag is non-bearer; the mapping is checked again by late delivery.
      redis.call('SET', KEYS[21], cjson.encode({target=ARGV[2], mapping_key=KEYS[1], mapping_value=ARGV[4]}), 'EX', 604800)
      redis.call('DEL', KEYS[12])
      -- Work a peer sent to the provisional source name moves with the
      -- identity, in this same atomic step, to the bound mailbox's tail.
      local moved = redis.call('LLEN', KEYS[8])
      ${forwardProvisionalLua("KEYS[8]", "KEYS[16]", "ARGV[1]", "ARGV[2]")}
      if moved > 0 then redis.call('XADD', KEYS[17], '*', 'type', 'forwarded') end
      redis.call('SREM', '${SESSION_KEYS.provisional}', ARGV[1])
      redis.call('XADD', KEYS[13], 'MAXLEN', '~', 1000, '*', 'event', 'runtime_continuity', 'target', ARGV[2], 'source', ARGV[1], 'runtime_id', ARGV[5], 'session_tag', ARGV[10])
      -- Best-effort: an unusable audit key records an audit gap instead.
      audit_or_gap(KEYS[19], KEYS[20], ARGV[11], {'event', 'registered', 'name', ARGV[2], 'session_tag', ARGV[10],
        'runtime', runtime, 'pid', ARGV[7], 'cwd', cwd, 'claude_session', ARGV[9], 'via', 'adoption'})
      return 1
    `, 22, mappingKey, SESSION_KEYS.registry, SESSION_KEYS.session(sourceSessionId), SESSION_KEYS.lease(sourceSessionId),
      SESSION_KEYS.agentSessions(source), SESSION_KEYS.agentSessions(target), wrapper(target),
      SESSION_KEYS.queue(source), CLAIM_KEYS.index(source), SESSION_KEYS.outboundActivity(source), wrapper(source),
      SESSION_KEYS.heartbeat(source), SESSION_KEYS.continuityAudit, SESSION_KEYS.registryPending, SESSION_KEYS.registryRestore,
      SESSION_KEYS.queue(target), SESSION_KEYS.inboxEvents(target), CLAIM_KEYS.index(target), SESSION_KEYS.registrationAudit,
      SESSION_KEYS.registrationAuditGap, SESSION_KEYS.adoptedSession(source, sessionFingerprint(sourceSessionId)), SESSION_KEYS.retired(target), source, target, sourceSessionId, expectedMapping, runtimeId ?? "",
      defaultRuntime, String(process.pid), process.cwd(), auditClaudeSession(defaultRuntime, process.env), sessionTag(sourceSessionId),
      String(REGISTRATION_AUDIT_MAXLEN));
    // Throws a plain Error for an unexpected reply: infrastructure, never a refusal.
    const refusal = parseGuardReply(result, RUNTIME_ADOPTION_REFUSALS);
    if (refusal) throw new AdoptionRefusedError("Continuity adoption refused", refusal);
    const previousOwned = this.binding.owned;
    // A superseded candidate cannot authorize a local binding change by generation.
    if (!this.transition({
      type: "adopt", registration: { name: target, sessionId: sourceSessionId },
      generation: candidate && this.pendingResume !== candidate ? null : sourceGeneration,
    })) return;
    const adoptedGeneration = this.binding.generation;
    if (previousOwned !== null) await this.releaseIfSuperseded(previousOwned);
    if (this.closing || this.binding.generation !== adoptedGeneration) return;
    if (this.backgroundRefresh) this.sessionStore.startLeaseRefresh(sourceSessionId);
    this.startHeartbeat();
    this.notifyIdentity();
  }

  /**
   * Retire a provisional name whose adoption of `target` was refused.
   * In one atomic step its pending messages move to the bound mailbox's tail
   * and its registry entry is removed, so a peer can no longer discover it
   * and no send to it is accepted afterwards.
   *
   * Fenced on the runtime mapping (`mappingKey`): retirement is valid only
   * while that mapping still names `target`. If it changed (for example an
   * operator remapped the runtime to this provisional name), nothing changes
   * and the name, its registration and its work are kept. Also refused,
   * writing nothing, while the provisional name holds a claim: claimed work
   * stays durable under its claim and is recovered by the normal lease path.
   */
  async retireProvisionalMailbox(source: string, target: string, mappingKey: string): Promise<ProvisionalRetirement> {
    if (source === target || this.binding.name !== source) return "not_owner";
    const result = await this.redis.eval(`
      local raw = redis.call('GET', KEYS[6])
      if not raw then return -1 end
      local ok, mapping = pcall(cjson.decode, raw)
      if not ok or type(mapping) ~= 'table' or mapping.agent ~= ARGV[2] then return -1 end
      if redis.call('ZCARD', KEYS[2]) > 0 then return 0 end
      local moved = redis.call('LLEN', KEYS[1])
      ${forwardProvisionalLua("KEYS[1]", "KEYS[3]", "ARGV[1]", "ARGV[2]")}
      redis.call('HDEL', KEYS[4], ARGV[1])
      redis.call('SREM', '${SESSION_KEYS.provisional}', ARGV[1])
      if moved > 0 then redis.call('XADD', KEYS[5], '*', 'type', 'forwarded') end
      return 1
    `, 6, SESSION_KEYS.queue(source), CLAIM_KEYS.index(source), SESSION_KEYS.queue(target),
      SESSION_KEYS.registry, SESSION_KEYS.inboxEvents(target), mappingKey, source, target);
    switch (result) {
      case 1: return "retired";
      case 0: return "claims_held";
      case -1: return "mapping_changed";
      default: throw new Error(`Unexpected provisional retirement reply: ${JSON.stringify(result)}`);
    }
  }

  /** Refresh a cached address after this durable session was adopted by another transport. */
  async ensureSession(sessionId: string): Promise<void> {
    await this.resume(sessionId, true);
  }

  private assertConnectionOpen(): void {
    if (this.closing) throw new GptQueueError("SESSION_UNAVAILABLE", "Connection is closing.");
  }

  private async resume(sessionId: string, useCache: boolean): Promise<string> {
    this.assertConnectionOpen();
    if (this.pendingResume?.sessionId === sessionId) return this.pendingResume.done;
    const startKey = `${useCache ? "ensure" : "reconnect"}:${sessionId}`;
    const scheduled = this.scheduledResumes.get(startKey);
    if (scheduled) return scheduled;
    const pending: PendingResume = {
      sessionId,
      candidate: null,
      done: Promise.resolve().then(() => {
        this.scheduledResumes.delete(startKey);
        return this.resumeBinding(pending, useCache);
      }).finally(() => {
        if (this.pendingResume === pending) this.pendingResume = null;
      }).then((name) => {
        this.assertConnectionOpen();
        return name;
      }),
    };
    this.scheduledResumes.set(startKey, pending.done);
    return pending.done;
  }

  private async resumeBinding(pending: PendingResume, useCache: boolean): Promise<string> {
    this.assertConnectionOpen();
    const { sessionId } = pending;
    const changed = () => new GptQueueError("SESSION_UNAVAILABLE", "Connection changed session during the request.");
    const join = () => this.pendingResume !== pending && this.pendingResume?.sessionId === sessionId
      ? this.pendingResume.done : undefined;
    // One retry lets adoption or a concurrent resume settle.
    for (let attempt = 0; attempt < 2; attempt++) {
      const { name: held, sessionId: heldSessionId, generation } = this.binding;
      let staged = this.pendingResume === pending;
      const isCurrent = () => {
        this.assertConnectionOpen();
        // A staged resume is superseded while another candidate still holds
        // the slot; a cleared slot belongs to a candidate that settled or failed.
        if (this.binding.generation === generation
          && (!staged || this.pendingResume === pending || this.pendingResume === null)) return true;
        if (this.binding.sessionId === sessionId) return false;
        throw changed();
      };

      const joining = join();
      if (joining) return joining;
      if ((useCache || attempt > 0) && heldSessionId === sessionId && held) {
        const status = await this.checkHeartbeat(held, sessionId, false);
        if (!isCurrent()) continue;
        const joining = join();
        if (joining) return joining;
        this.assertNameNotRetired(held, status === -1);
        if (status === 1) return held;
      }

      const session = await this.sessionStore.getSession(sessionId);
      if (!isCurrent()) continue;
      if (!session) throw new GptQueueError("SESSION_UNAVAILABLE", "Session not found in Redis.");
      const name = session.agent_name;
      const retired = await this.sessionStore.isRetired(name);
      if (!isCurrent()) continue;
      const joiningAfterRead = join();
      if (joiningAfterRead) return joiningAfterRead;
      this.assertNameNotRetired(name, retired);

      // Fresh clients expose the candidate until they have a committed name.
      // Joiners share this promise through validation and any retry.
      pending.candidate = name;
      this.pendingResume = pending;
      staged = true;
      const sameBinding = held === name && heldSessionId === sessionId;
      const identity = this.runtimeContinuity;
      const mappingBeforeRead = this.verifiedRuntimeMapping;
      const recordsContinuity = this.backgroundRefresh && identity !== null;
      const mapping = recordsContinuity
        ? await this.recordContinuity(identity, name, sessionId, sameBinding)
        : await this.inheritRuntimeContinuity(name);
      if (!isCurrent()) continue;

      const status = await this.checkHeartbeat(name, sessionId, this.backgroundRefresh);
      if (!isCurrent()) continue;
      this.assertNameNotRetired(name, status === -1);
      if (status !== 1) {
        pending.candidate = null;
        continue;
      }

      // Publication can install proof while this same binding's reads are in flight.
      const publishedMapping = sameBinding
        && this.verifiedRuntimeMapping !== mappingBeforeRead ? this.verifiedRuntimeMapping : null;
      const currentMapping = identity === this.runtimeContinuity ? mapping : null;
      this.transition({ type: "borrow", registration: { name, sessionId } });
      this.verifiedRuntimeMapping = currentMapping ?? publishedMapping;
      if (recordsContinuity && identity === this.runtimeContinuity && mapping !== undefined) {
        this.continuityRecordedAt = Date.now();
      }
      if (this.backgroundRefresh) {
        this.sessionStore.startLeaseRefresh(sessionId);
        // Final validation already wrote the first legacy heartbeat.
        this.startHeartbeat(false);
      }
      this.notifyIdentity();
      return name;
    }
    throw changed();
  }

  /** Reconnect to an existing session without registering a new one. */
  async reconnectSession(sessionId: string): Promise<string> {
    return this.resume(sessionId, false);
  }

  private assertNameNotRetired(name: string, retired: boolean): void {
    if (retired) {
      throw new GptQueueError("AGENT_NAME_RETIRED",
        `Agent name '${name}' is explicitly retired. Restore it with gptqueue-doctor undo-retirement before resuming its session.`,
        { name });
    }
  }

  /** Stop both session lease refresh and legacy heartbeat timers (used by borrowed stateless clients). */
  stopBackgroundRefresh(): void {
    if (this.heartbeatTimer) {
      clearInterval(this.heartbeatTimer);
      this.heartbeatTimer = null;
    }
    this.sessionStore.stopLeaseRefresh();
  }

  async register(
    role: string,
    name: string,
    description?: string,
    metadata?: AgentDiscoveryMetadata,
    options: {
      readonly shared?: boolean;
      /**
       * A sidecar's per-startup provisional identity. Marked before its
       * session exists, so a crash at any point leaves it sweepable.
       */
      readonly provisional?: boolean;
      /** ID-5: a runtime identity from register_agent, adopted once this registration is published. */
      readonly runtimeIdentity?: RegistrationRuntimeIdentity;
    } = {}
  ): Promise<{ name: string; session_id: string }> {
    // Names are exclusive unless this registrant opts into sharing,
    // explicitly or through GPTQ_AGENT_SHARED=1 for processes that cannot
    // pass the flag.
    const shared = options.shared ?? process.env.GPTQ_AGENT_SHARED === "1";
    const { name: oldName, sessionId: oldSessionId, generation: initialGeneration } = this.binding;
    const initialContinuityFence = this.continuityFence;
    const renaming =
      oldSessionId !== null && oldName !== null && name !== oldName;
    let pausedHeartbeat = false;
    const restoreHeartbeat = () => {
      if (pausedHeartbeat && this.continuityFence === initialContinuityFence
        && this.heartbeatTimer === null && !this.closing) {
        this.startHeartbeat();
      }
    };

    // F2 (atomic, recoverable rename): the old session/registry state is
    // kept intact until the replacement session exists AND the mailbox
    // transfer has atomically completed. Ordering:
    //   1. create the new session — a failure changes nothing (the caller
    //      stays registered under the old name with the mailbox untouched);
    //   2. migrate the mailbox with one all-or-nothing Lua transfer — on
    //      failure the messages are provably still under the old name, the
    //      just-created session is rolled back, and the error propagates;
    //   3. only then retire the old session/registry/heartbeat state — a
    //      failure here cannot lose messages (worst case: stale old-name
    //      keys that lease expiry cleans up), so cleanup is best-effort.
    if (renaming) {
      // GQ-002: the old name may be shared with other live sessions (D2).
      // Its mailbox and registry entry belong to every live holder;
      // migrating and retiring them would strand each co-holder under a
      // name whose queue no longer exists (send_message:
      // unknown_recipient, claims on a permanently empty inbox). Refuse the
      // rename while any other live session holds it — nothing has changed
      // yet, so the old identity keeps serving untouched.
      // A retired old name: the migration and old-name cleanup below would
      // change records its undo snapshot covers. Refuse before anything moves;
      // close_session (which keeps them) and then register the new name.
      if (await this.sessionStore.isRetired(oldName!)) {
        throw new GptQueueError("AGENT_NAME_RETIRED",
          `Agent name '${oldName}' is explicitly retired; close this session, then register '${name}'.`, { name: oldName! });
      }
      const coHolders = await this.sessionStore.liveSessionsExcept(oldName!, oldSessionId);
      if (coHolders.length > 0) {
        throw new GptQueueError("AGENT_NAME_SHARED",
          `Agent name '${oldName}' still has ${coHolders.length} other live session(s); renaming it would take the shared mailbox away from them. Close or unregister the other session(s) first.`,
          { name: oldName!, co_holders: coHolders.length });
      }
      if (this.binding.generation === initialGeneration && this.heartbeatTimer) {
        clearInterval(this.heartbeatTimer);
        this.heartbeatTimer = null;
        pausedHeartbeat = true;
      }
    }


    // ID-5: the registry value is never visible without its runtime proof, from
    // the provisional write through publication (a task ledgered in between
    // would carry no runtime). The identity is adopted only once published.
    const continuity = this.registrationContinuity(name, options.runtimeIdentity);
    // ID-5: this attempt's nonce. Tasks ledgered from its pending evidence
    // enforce that runtime only once this same attempt's audited publication
    // marks it; a rolled-back attempt leaves them generic (unverified).
    const attempt = randomUUID();

    // Create a new session
    let session: Awaited<ReturnType<SessionStore["createSession"]>>;
    try {
      session = await this.sessionStore.createSession(
        name,
        role as "publisher" | "consumer" | "both",
        description,
        undefined,
        { shared, selfSessionId: oldSessionId, provisional: options.provisional, continuity, attempt }
      );
    } catch (error) {
      // D4: the old identity keeps serving — restore the heartbeat the
      // rename prologue stopped.
      restoreHeartbeat();
      throw error;
    }

    if (renaming) {
      try {
        // RF1: re-queue the old name's expired claims first so their tasks
        // move with the mailbox. The transfer then refuses atomically while
        // any claim remains (live, or expired since this recovery), so no
        // claimed task is stranded under the retired name. A recovery that
        // cannot place its tasks changes nothing (FIX1) and fails the rename.
        // R4a: new pending notices follow the rename before any enqueue, so
        // they address and wake the destination rather than the retired name.
        const recovery = await this.taskClaimStore.recoverExpired({ actor_id: oldName!, now: new Date().toISOString(), suppress_notify: true });
        if (!recovery.ok) throw new Error(recovery.error.message);
        // FIX5: the old name's DLQ, including any task that recovery just
        // quarantined, moves with the mailbox so the new name can requeue it.
        // Fenced atomically on the old name's retirement: one that landed after
        // the prologue's check moves nothing and rolls this rename back.
        await this.mailbox.migrateMessages(oldName!, name, CLAIM_KEYS.index(oldName!), DLQ_PROVISIONAL.DLQ_MAX_LENGTH, true);
      } catch (error) {
        // The transfer is all-or-nothing: every message is still under the
        // old name. Roll the new session back so the visible state is
        // unchanged, then surface the failure. D4: rollback steps must not
        // vanish silently — any failure is named in the thrown error, and
        // the old identity's heartbeat is restarted before rethrowing.
        const rollbackFailures: string[] = [];
        try {
          await this.sessionStore.closeSession(session.session_id);
        } catch {
          rollbackFailures.push(`closeSession(${session.session_id})`);
        }
        try {
          // RF3: the destination may be another live registration whose
          // entry session creation overwrote. Restore it, and never delete
          // a value written after this attempt's own.
          await this.sessionStore.undoRegistryWrite(session.registry_write);
        } catch {
          rollbackFailures.push(`registry:${name}`);
        }
        restoreHeartbeat();
        if (rollbackFailures.length > 0) {
          throw new Error(
            `${error instanceof Error ? error.message : String(error)} ` +
              `(rename rollback incomplete; new-name '${name}' may hold inconsistent session/registry state: ${rollbackFailures.join(", ")})`
          );
        }
        throw error;
      }

      // R4a: migration committed; notification failure cannot roll it back.
      await tryNotifyDeadLetters(this.redis, name);

      // Messages are safe under the new name; retire the old identity. Each
      // step is fenced atomically on exact retirement (closeSession keeps a
      // retired name's record and membership), so a retirement landing at any
      // point keeps every record its undo snapshot covers.
      await this.sessionStore.closeSession(oldSessionId!).catch(() => {});
      await this.redis.eval(
        "if redis.call('EXISTS', KEYS[4]) == 1 then return 0 end\n" +
          "redis.call('HDEL', KEYS[1], ARGV[1])\n" +
          "redis.call('DEL', KEYS[2], KEYS[3])\n" +
          "return 1",
        4,
        SESSION_KEYS.registry,
        SESSION_KEYS.mailboxMeta(oldName!),
        SESSION_KEYS.heartbeat(oldName!),
        SESSION_KEYS.retired(oldName!),
        oldName!
      ).catch(() => {});
    }

    // A registration this connection owned BEFORE this call must not be dropped
    // from tracking. Only the registration being renamed is carried forward by
    // the rename above; anything else (owned A, then borrow B, then register C)
    // is released non-destructively so teardown cannot leak it.
    const previousOwned = this.binding.owned;
    const renamedOwned = renaming && previousOwned !== null
      && previousOwned.name === oldName && previousOwned.sessionId === oldSessionId;

    this.transition({ type: "register", registration: { name, sessionId: session.session_id } });
    const runtimeCommitOrder = ++this.nextRuntimeCommit;
    const generation = this.binding.generation;
    const continuityFence = this.continuityFence;

    if (previousOwned !== null && !renamedOwned && previousOwned.name !== name) {
      await this.releaseIfSuperseded(previousOwned);
    }

    if (!metadata && this.claudeDirectory) {
      metadata = interactiveMetadata("claude", this.claudeDirectory, name);
    }
    // Legacy registry entry (for backward compat with old listAgents)
    const registration = {
      name,
      role,
      description: description || undefined,
      registered_at: new Date().toISOString(),
      pid: process.pid,
      ...(metadata ? {
        metadata: {
          label: metadata.label,
          uuid: metadata.uuid,
          client: metadata.client,
          working_directory: metadata.working_directory,
        },
      } : {}),
    };
    // A completed value: publishing it also drops the name's rollback
    // bookkeeping, so no failed attempt's undo can overwrite it (R2).
    // The registration audit event rides along; it is best-effort and never
    // fails this publish (an unusable audit key records an audit gap).
    await this.sessionStore.publishRegistration(name, JSON.stringify(registration), this.registrationAuditEvent(name, session.session_id, metadata), continuity, attempt);
    const previousIdentity = this.runtimeContinuity;
    this.adoptRegistrationRuntimeIdentity(options.runtimeIdentity, runtimeCommitOrder);
    const mapping = this.verifiedRuntimeMapping;
    if (continuityFence === this.continuityFence && this.runtimeContinuity && this.runtimeContinuity !== previousIdentity
      && mapping?.key.startsWith("gptq:runtime-continuity:")) {
      const currentRecord = continuityRecord(this.runtimeContinuity, name);
      if (mapping.key !== currentRecord.key || mapping.value !== currentRecord.value) this.verifiedRuntimeMapping = null;
    }
    await this.mailbox.ensureMailbox(name);
    if (this.closing || this.binding.name !== name || this.binding.sessionId !== session.session_id) {
      return { name, session_id: session.session_id };
    }
    // Session-fenced re-record: sets the sender mapping, logs a best-effort failure.
    await this.refreshRuntimeContinuity(continuityFence);

    if (this.closing || this.continuityFence !== continuityFence) return { name, session_id: session.session_id };
    const reconnected = this.binding.generation !== generation;
    if (!reconnected || !this.backgroundRefresh) {
      this.sessionStore.startLeaseRefresh(session.session_id);
      this.startHeartbeat();
    }
    if (reconnected) return { name, session_id: session.session_id };
    this.notifyIdentity();

    if (options.provisional) {
      // Opportunistic, bounded: retire provisional names whose sidecars died.
      await sweepProvisional(this.redis).catch(() => undefined);
    }
    return { name, session_id: session.session_id };
  }

  /** The registration audit event for a new session: values this process already has, and the session tag, never its id. */
  private registrationAuditEvent(name: string, sessionId: string, metadata?: AgentDiscoveryMetadata): RegistrationAuditEvent {
    const runtime = auditRuntime(metadata?.client, process.env);
    return {
      name, session_tag: sessionTag(sessionId), runtime, pid: process.pid, via: "register",
      cwd: metadata?.working_directory ?? process.cwd(), claude_session: auditClaudeSession(runtime, process.env),
    };
  }

  private async checkHeartbeat(name: string, sessionId: string | null, renew: boolean): Promise<number> {
    const keys = [SESSION_KEYS.heartbeat(name), SESSION_KEYS.retired(name)];
    const ttl = renew ? String(HEARTBEAT_TTL) : "";
    return (sessionId === null
      ? await this.redis.eval(HEARTBEAT_SCRIPT, keys.length, ...keys, ttl)
      : await this.redis.eval(HEARTBEAT_SCRIPT, keys.length + 2, ...keys,
        SESSION_KEYS.session(sessionId), SESSION_KEYS.agentSessions(name), ttl, name, sessionId)) as number;
  }

  private startHeartbeat(beatImmediately = true): void {
    if (this.closing) return;
    if (this.heartbeatTimer) clearInterval(this.heartbeatTimer);
    const name = this.requireRegistered();
    const sessionId = this.binding.sessionId;
    const beat = async () => {
      const binding = this.binding;
      if (this.heartbeatTimer !== timer || binding.name !== name || binding.sessionId !== sessionId) return;
      try {
        // Never revive a retired name: the refusal writes nothing, so the
        // retirement stays exactly undoable and a later undo lets this resume.
        const refreshed = await this.checkHeartbeat(name, sessionId, true);
        if (refreshed !== 1 || this.heartbeatTimer !== timer || this.binding.generation !== binding.generation) return;
        if (this.runtimeContinuity && Date.now() - this.continuityRecordedAt >= CONTINUITY_REFRESH_MS) {
          await this.refreshRuntimeContinuity();
        }
      } catch {
        // Swallow errors from closed connections during shutdown
      }
    };
    const timer = setInterval(beat, HEARTBEAT_INTERVAL * 1000);
    this.heartbeatTimer = timer;
    if (beatImmediately) void beat();
  }

  /**
   * End one registration's session and drop its heartbeat, KEEPING its registry
   * entry and mailbox: the non-destructive close applied to a specific identity.
   */
  private async closeRegistration(name: string, sessionId: string | null): Promise<void> {
    if (sessionId === null) {
      // Without a session id nothing proves this connection still holds the
      // name, so its heartbeat is left to its owner (and expires on its own TTL)
      // rather than deleted out from under another registration.
      return;
    }
    // Delete the heartbeat FIRST, while membership still proves ownership, and in
    // ONE atomic step so a rotation cannot slip between check and delete. After a
    // rotation (another owner resumed or re-registered this name) the heartbeat
    // belongs to that owner; deleting it would take a live agent offline.
    await this.releaseHeartbeatIfLastHolder(name, sessionId);
    await this.sessionStore.closeSession(sessionId, name);
  }

  /**
   * Release the owned registrations this connection no longer holds.
   *
   * Fenced: a session is released only while its record still names the agent we
   * tracked it under, so a recycled or handed-over session id is left alone. Only
   * this connection's own retained ids are touched, so a borrowed session or a
   * successor is never disturbed.
   *
   * Non-destructive ONLY: each entry's session and lease end and its membership
   * is removed, while the name's registry entry and mailbox stay. Retained ids
   * share ONE name-keyed registry/mailbox, so a destructive caller (unregister)
   * runs this first and then deletes those name records exactly once — deleting
   * per entry could race a mailbox recreated between the deletes.
   *
   * An entry is dropped only when its record is GONE or no longer ours. A
   * transient failure — of the record lookup or of the close — is retried up to
   * `attempts` times and then re-retains it: dropping it there would leave an
   * owned registration with no owner to release it — the leak this mechanism
   * exists to prevent.
   */
  private async releaseRetained(attempts = 1): Promise<void> {
    const retained = this.binding.retained;
    this.transition({ type: "drainRetained" });
    for (const entry of retained) {
      const lookup = await withBoundedRetry(attempts, () => this.sessionStore.getSession(entry.sessionId));
      if (!lookup.ok) {
        // Every lookup attempt failed: keep it for a later call rather than drop it.
        this.transition({ type: "retain", registration: entry });
        continue;
      }
      if (!lookup.value || lookup.value.agent_name !== entry.name) continue;
      await this.closeOwned(entry, attempts);
    }
  }

  /**
   * Close ONE owned registration, retrying a TRANSIENT failure up to `attempts`
   * times, and retaining it for a later call if every attempt fails (so neither
   * path ever forgets an owned registration).
   */
  private async closeOwned(entry: Registration, attempts: number): Promise<void> {
    const closed = await withBoundedRetry(attempts, () => this.closeRegistration(entry.name, entry.sessionId));
    if (!closed.ok) this.transition({ type: "retain", registration: entry });
  }

  /**
   * Release one owned registration that is no longer current, retaining it if the
   * release fails. The session this connection is currently on is the registration
   * itself (a rename or adoption in place), so it is never released here.
   */
  private async releaseIfSuperseded(entry: Registration): Promise<void> {
    if (entry.sessionId === this.binding.sessionId) return;
    this.sessionStore.stopLeaseRefresh(entry.sessionId);
    try {
      await this.closeRegistration(entry.name, entry.sessionId);
    } catch {
      this.transition({ type: "retain", registration: entry });
      return;
    }
    // A reconnect may have restarted refresh while the close was in flight.
    if (this.binding.name === entry.name && this.binding.sessionId === entry.sessionId) {
      this.endBinding(entry.name, entry.sessionId);
    }
  }

  /**
   * Release this session's hold on a name, deleting the name's heartbeat only when
   * this session was the LAST holder.
   *
   * A heartbeat is keyed by NAME, not by session, so it is shared liveness for
   * whoever currently holds the name. After a rotation another session also holds
   * it; deleting the key then would take that live owner offline. The step is
   * atomic and also detaches only OUR OWN membership, so it cannot disturb a
   * co-holder or a successor.
   */
  private async releaseHeartbeatIfLastHolder(name: string, sessionId: string): Promise<boolean> {
    // A retired name's membership is in its undo snapshot, and it has no
    // heartbeat to release: leave both alone.
    const deleted = await this.redis.eval(
      "if redis.call('EXISTS', KEYS[3]) == 1 then return 0 end\n" +
        "redis.call('SREM', KEYS[1], ARGV[1])\n" +
        "if redis.call('SCARD', KEYS[1]) > 0 then return 0 end\n" +
        "redis.call('DEL', KEYS[2])\n" +
        "return 1",
      3,
      SESSION_KEYS.agentSessions(name),
      SESSION_KEYS.heartbeat(name),
      SESSION_KEYS.retired(name),
      sessionId
    );
    return Number(deleted) === 1;
  }

  /** Full delete of one registration (destructive), preserving the old key set. */
  private async deleteRegistration(name: string, sessionId: string): Promise<void> {
    const removed = await this.redis.eval(
      UNREGISTER_SCRIPT,
      13,
      SESSION_KEYS.session(sessionId),
      SESSION_KEYS.lease(sessionId),
      SESSION_KEYS.agentSessions(name),
      SESSION_KEYS.registry,
      SESSION_KEYS.queue(name),
      SESSION_KEYS.mailboxMeta(name),
      SESSION_KEYS.heartbeat(name),
      CLAIM_KEYS.claims,
      CLAIM_KEYS.index(name),
      DLQ_KEYS.list(name),
      SESSION_KEYS.inboxEvents(name),
      SESSION_KEYS.inboxTrace(name),
      SESSION_KEYS.retired(name),
      name,
      sessionId
    );
    if (removed === -1) throw new GptQueueError("AGENT_NAME_RETIRED", `Agent name '${name}' is explicitly retired.`, { name });
  }

  private stopBindingRefresh(): void {
    if (this.heartbeatTimer) clearInterval(this.heartbeatTimer);
    this.heartbeatTimer = null;
    this.sessionStore.stopLeaseRefresh();
  }

  private endBinding(name: string, sessionId: string | null): void {
    if (!this.transition({ type: "end", name, sessionId })) return;
    this.stopBindingRefresh();
    this.notifyIdentity();
  }

  /** Close the current session but preserve the mailbox and registry entry. */
  async closeCurrentSession(): Promise<string> {
    const name = this.requireRegistered();
    const sessionId = this.binding.sessionId;
    this.stopBindingRefresh();

    // Retained same-name sessions belong to this connection too: release them
    // first so the name's heartbeat can actually be freed, then close the current.
    await this.releaseRetained();
    // Acts on the CURRENT identity only -- borrowed or owned.
    await this.closeRegistration(name, sessionId);

    this.endBinding(name, sessionId);
    return name;
  }

  /**
   * Full unregister: destructive BY NAME. Retained sessions of this connection are
   * closed first (their own session records and leases end), then the targeted
   * name's registry entry, queue, mailbox metadata and heartbeat are deleted in
   * exactly ONE step — the retained ids share that one name-keyed mailbox, and a
   * per-entry delete could race a mailbox recreated between deletes.
   */
  async unregister(): Promise<void> {
    const name = this.requireRegistered();
    const sessionId = this.binding.sessionId;
    this.stopBindingRefresh();

    // Retained sessions are this connection's own: end them first, then the ONE
    // destructive delete removes the targeted name's records (never per entry, so
    // an unregister cannot destroy a mailbox recreated between deletes).
    await this.releaseRetained();
    // Destructive for the TARGETED identity only; a different registration this
    // connection owns is retained and released non-destructively at teardown.
    await this.deleteRegistration(name, sessionId ?? "");

    this.endBinding(name, sessionId);
  }

  /**
   * Automatic-teardown release: close only a registration THIS connection owns.
   * A borrowed registration is left as its owner had it (only our refresh stops).
   * Returns the primary owned registration's name, or null when there is no
   * primary. Retained registrations are cleaned up without contributing a name.
   */
  async releaseOwnedRegistration(): Promise<string | null> {
    // Redis may have transferred ownership before the adoption reply updates our records.
    if (this.pendingAdoptions.size > 0) await Promise.allSettled(this.pendingAdoptions);
    const owned = this.binding.owned;
    if (this.heartbeatTimer) clearInterval(this.heartbeatTimer);
    this.heartbeatTimer = null;
    this.sessionStore.stopLeaseRefresh();

    this.transition({ type: "release" });
    const generation = this.binding.generation;

    // Release retained same-name sessions BEFORE the owned one, so the heartbeat
    // step sees no stale member and the name is freed immediately, not on a TTL.
    // Bounded retry: this is the final teardown, so a transient failure here has no
    // later caller to fall back on.
    await this.releaseRetained(TEARDOWN_RELEASE_ATTEMPTS);

    if (!owned) {
      if (this.binding.generation === generation) this.notifyIdentity();
      return null;
    }
    // Same bounded retry as above: teardown runs once (the transport then shuts
    // down), so a swallowed transient failure here would leave the owned session
    // and its membership alive with no owner left to release them.
    await this.closeOwned(owned, TEARDOWN_RELEASE_ATTEMPTS);
    if (this.binding.generation === generation) this.notifyIdentity();
    return owned.name;
  }

  async sendMessage(message: QueueMessage): Promise<boolean> {
    this.requireRegistered();
    // Unproven in-process injection API: no tool path uses it, and test
    // fixtures rely on it to inject mail from arbitrary senders. Tool sends
    // use sendMessageWithOutcome/sendMessageIdempotent, which present the
    // session for the push script's sender proof (ID-2).
    return this.mailbox.send(message);
  }

  /** sendMessage, reporting the refusal reason when the mailbox stayed full. */
  async sendMessageWithOutcome(message: QueueMessage) {
    this.requireRegistered();
    return this.mailbox.sendWithOutcome(message, 10, this.taskAdmissionIdentity());
  }

  async sendMessageIdempotent(message: QueueMessage, idempotencyKey: string, requiredClaimId?: string) {
    const sender = this.requireRegistered();
    return this.mailbox.sendIdempotent(message, sender, idempotencyKey, 10, this.taskAdmissionIdentity(), requiredClaimId);
  }

  async sendLateReply(message: QueueMessage, idempotencyKey?: string, requiredClaimId?: string) {
    this.requireRegistered();
    return this.mailbox.sendLateReply(message, this.taskAdmissionIdentity(), idempotencyKey, requiredClaimId);
  }

  /** Read-only preflight; the late script repeats all authority checks. */
  async correlationRecipientChanged(taskId: string, recipient: string, responder: string): Promise<boolean> {
    const raw = await this.redis.get(SESSION_KEYS.taskLedger(taskId));
    if (!raw) return false;
    let entry: unknown;
    try { entry = JSON.parse(raw); } catch { return false; }
    if (!entry || typeof entry !== "object") return false;
    const task = entry as Record<string, unknown>;
    if (task.from !== recipient || task.to !== responder) return false;
    if (typeof task.from_session_tag === "string" &&
        await this.redis.exists(SESSION_KEYS.adoptedSession(recipient, task.from_session_tag))) return true;
    if (typeof task.from_registration_value !== "string") return false;
    return await this.redis.hget(SESSION_KEYS.registry, recipient) !== task.from_registration_value;
  }

  async receiveMessage(timeout: number = 5, signal?: AbortSignal): Promise<QueueMessage | null> {
    const name = this.requireRegistered();
    return this.mailbox.receive(name, timeout, signal);
  }

  async listAgents(): Promise<AgentDiscoveryRecord[]> {
    const registry = await this.redis.hgetall(SESSION_KEYS.registry);
    return (await this.withPresence(parseRegistrations(Object.entries(registry)))).filter(r => r.routing !== "archived");
  }

  /**
   * One bounded page of discovery records in name order. Corrupt
   * registrations are dropped before the page and total are computed.
   * Presence is read for the whole filtered set only when online_only needs
   * it, otherwise just for the returned page.
   */
  async listAgentsPage(paging: DiscoveryPaging = {}): Promise<DiscoveryPage<AgentDiscoveryRecord>> {
    const registry = await this.redis.hgetall(SESSION_KEYS.registry);
    const names = discoveryNames(Object.keys(registry), paging.name_prefix);
    const valid = parseRegistrations(names.map((name) => [name, registry[name]!] as const));
    const markers = valid.length ? await this.redis.mget(valid.map(({ name }) => routeKey(name))) : [];
    const visible = valid.filter(({ reg }, i) => markers[i] !== "archived:" + reg.registered_at);
    if (!paging.online_only) {
      const page = discoveryPage(visible, paging);
      return Object.freeze({ ...page, items: Object.freeze((await this.withPresence(page.items)).filter(r => r.routing !== "archived")) });
    }
    const records = await this.withPresence(visible);
    return discoveryPage(records.filter(r => r.online && r.routing !== "archived"), paging);
  }

  /** Discovery records for already parsed registrations, in input order. */
  private async withPresence(entries: readonly ParsedRegistration[]): Promise<AgentDiscoveryRecord[]> {
    if (entries.length === 0) return [];
    // Prefer session-based presence; fall back to legacy heartbeat. Both are
    // batched across the requested names rather than read per agent.
    const names = entries.map(({ name }) => name);
    const [presences, heartbeats, markers, lives, bindings] = await Promise.all([

      this.sessionStore.getPresenceMany(names),
      this.redis.mget(names.map((name) => SESSION_KEYS.heartbeat(name))),
      this.redis.mget(names.map(routeKey)),
      this.redis.mget(names.map(liveKey)),
      this.redis.mget(names.map(SESSION_KEYS.runtimeBinding)),
    ]);
    return entries.map(({ name, reg }, i) => {
      const presence = presences[i]!;
      const legacyHeartbeat = heartbeats[i] ?? null;
      const routing = routeState(name, JSON.stringify(reg), markers[i] ?? null, lives[i] ?? null,
        bindings[i] ?? null, presence.online || legacyHeartbeat !== null);
      return Object.freeze({ routing, ...discoveryRecord({
        name,
        role: typeof reg.role === "string" ? reg.role : "",
        description: typeof reg.description === "string" ? reg.description : undefined,
        online: presence.online || legacyHeartbeat !== null,
        registered_at: reg.registered_at,
        pid: reg.pid,
        metadata: reg.metadata,
      }) });
    });
  }

  async getQueueStatus(
    agent?: string
  ): Promise<QueueStatusEntry[]> {
    return this.mailbox.status(agent);
  }

  async getQueueDepth(agent?: string): Promise<number> {
    const name = agent || this.requireRegistered();
    return this.mailbox.depth(name);
  }

  /**
   * Close both connections gracefully, but never wait past `timeoutMs`: a
   * wedged QUIT (unreachable server, blocked subscriber) falls back to an
   * immediate disconnect so process exit is never held hostage. Every
   * in-flight receive's own blocking connection is broken first.
   */
  async shutdown(timeoutMs = 2_000): Promise<void> {
    this.closing = true;
    this.stopBindingRefresh();
    this.mailbox.closeReceives();
    if (this.connectionsForcedClosed) return;
    // allSettled: one connection's QUIT failure must not skip the other's.
    const quit = Promise.allSettled([this.redis.quit(), this.subscriber.quit()]).then(() => false);
    let timer: ReturnType<typeof setTimeout> | undefined;
    const deadline = new Promise<boolean>((resolve) => {
      timer = setTimeout(() => resolve(true), timeoutMs);
      timer.unref();
    });
    const timedOut = await Promise.race([quit, deadline]);
    clearTimeout(timer);
    if (timedOut) this.forceDisconnect();
  }

  /** Immediately break every connection when a bounded caller must stop. */
  forceDisconnect(): void {
    if (this.connectionsForcedClosed) return;
    this.closing = true;
    this.connectionsForcedClosed = true;
    this.stopBindingRefresh();
    this.mailbox.closeReceives();
    this.redis.disconnect();
    this.subscriber.disconnect();
  }
}
