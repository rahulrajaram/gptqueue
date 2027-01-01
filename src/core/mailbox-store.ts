/**
 * MailboxStore: pure queue operations backed by Redis.
 *
 * This module owns send, receive, depth, bounded-push, and queue status.
 * It does NOT own agent identity, session state, or heartbeats.
 */

import { Redis } from "ioredis";
import { readFileSync } from "fs";
import { join } from "path";
import { SESSION_KEYS, SESSION_DEFAULTS, DLQ_KEYS, DLQ_NOTICE_KEYS, DLQ_PROVISIONAL, parseDeadLetterDropped } from "./keys.js";
import type { QueueMessage } from "./types.js";
import { LUA_DIR } from "./stored-read.js";
import { taskSubject } from "./task-ledger.js";
import { composeWatchdogPush } from "./watchdog-push.js";
import { GptQueueError } from "../mcp-server/errors.js";
import { sessionFingerprint } from "./session-tag.js";
import { isSuppliedContinuityValue } from "./runtime-continuity.js";

const eventKey = SESSION_KEYS.inboxEvents;
const outstandingKey = SESSION_KEYS.outstanding;
const outstandingKeyFor = (message: QueueMessage): string =>
  outstandingKey(message.type === "task" ? message.from : message.to, message.type === "task" ? message.id : message.payload.in_reply_to || message.id);

/**
 * COR-F2: follow a recipient's forwarding tombstone. A name adopted into its
 * bound mailbox forwards there (one hop: a bound mailbox is never itself
 * tombstoned; value "to:<target>"); a retired name ("retired") refuses with RECIPIENT_RETIRED, never "sent".
 */
const forwardedMessage = (message: QueueMessage, tombstone: string): QueueMessage => {
  const target = tombstone.startsWith("to:") ? tombstone.slice(3) : "";
  if (target === "" || target === message.to) {
    throw new GptQueueError("RECIPIENT_RETIRED",
      `Recipient '${message.to}' was a temporary startup identity that has been retired; resend to the agent's bound mailbox.`,
      { recipient: message.to });
  }
  if (message.type === "task") throw new GptQueueError("RECIPIENT_UNAVAILABLE",
    "Recipient changed during send. Verify the exact destination before retrying.",
    { recipient: message.to, reason: "recipient_changed" });
  return { ...message, to: target };
};

/** Why an ordinary send was refused (waking-admission-lib.lua). */
export type QueueFullReason = "waking_full" | "full" | "oversize";
/** Internal control signal: public send retries this exact correlation through the verified late path. */
export class RecipientChangedError extends Error {}
export class InactiveClaimError extends Error {}
const fullReason = (value: unknown): QueueFullReason =>
  value === "waking_full" || value === "oversize" ? value : "full";

/** The prefix of SESSION_KEYS.outstanding keys, passed to the admission Lua. */
export const OUTSTANDING_PREFIX = SESSION_KEYS.outstanding("", "").slice(0, -1);

const admissionLib: string = readFileSync(join(LUA_DIR, "waking-admission-lib.lua"), "utf-8");
/** A push script with the waking-admission functions composed in front. */
const withAdmission = (file: string): string => `${admissionLib}\n${readFileSync(join(LUA_DIR, file), "utf-8")}`;
// A bridge reply may have waited for capacity, a reconnect, or a verified
// recipient adoption. Guard every enqueue attempt on the Redis clock, in
// the same script as publication. Other senders keep their existing scripts.
const claimGuard = `${readFileSync(join(LUA_DIR, "claims-lib.lua"), "utf-8")}
do
  local id, session, requester = ARGV[#ARGV-2], ARGV[#ARGV-1], ARGV[#ARGV]
  local reply = cjson.decode(ARGV[1])
  local raw = redis.call('HGET', 'gptq:claims', id)
  local expiry = tonumber(redis.call('ZSCORE', 'gptq:claims-index:' .. reply.from, id))
  if not raw or not expiry or expiry <= server_ms() then return {-5, ''} end
  local claim = cjson.decode(raw)
  if claim.claim_id ~= id or claim.session_id ~= session or claim.actor_id ~= reply.from
     or ms_from_iso(claim.expires_at) ~= expiry or #claim.tasks ~= 1 then return {-5, ''} end
  local task = cjson.decode(claim.tasks[1])
  if task.type ~= 'task' or task.to ~= reply.from or task.from ~= requester
     or task.id ~= reply.payload.in_reply_to then return {-5, ''} end
end
`;
/** {waking, quiet} counts of one mailbox, by the same classification admission uses. */
const CLASS_COUNTS_SCRIPT = `${admissionLib}\nlocal waking, quiet = adm_counts(KEYS[1], ARGV[1], ARGV[2])\nreturn {waking, quiet}`;

const eligible = (message: QueueMessage): boolean =>
  message.type === "task" || (message.type === "result" || message.type === "error") && !!message.payload.in_reply_to;

/**
 * ID-2: the presented session no longer holds the sender name (or its runtime
 * mapping changed); the push script refused before writing anything.
 */
const senderBindingChanged = (message: QueueMessage): GptQueueError =>
  new GptQueueError("SESSION_UNAVAILABLE", `Sender binding for '${message.from}' changed before admission.`,
    { sender: message.from, type: message.type });

/**
 * ID-5: the replier's registration changed since the task it answers was
 * sent (and no verified same-runtime continuity applies). Nothing was written
 * and the request was not settled.
 */
const recipientRegistrationChanged = (message: QueueMessage): GptQueueError =>
  new GptQueueError("RECIPIENT_REGISTRATION_CHANGED",
    `'${message.from}' was re-registered after task '${message.payload.in_reply_to}' was sent to it; ` +
      "this registration cannot answer it. Nothing was delivered and the request stays open.",
    { sender: message.from, in_reply_to: message.payload.in_reply_to ?? "" });

/**
 * ID-5 standing of a correlated reply's sender, read-only (the push scripts
 * decide atomically; this only explains an outcome):
 * - "unchanged": not the task's recipient, no ledger, or same registration;
 * - "proved": re-registered, but presents the ledgered runtime with a current proof;
 * - "unverified": re-registered, and the task ledgered no runtime, or one from
 *   a provisional attempt that never published (accepted, logged);
 * - "refused": re-registered, the task ledgered a runtime this sender does not prove.
 */
export type ReplierContinuity = "unchanged" | "proved" | "unverified" | "refused";

export const replierContinuity = async (
  redis: Redis, message: QueueMessage, mapping?: Readonly<{ key: string; value: string }>,
): Promise<ReplierContinuity> => {
  const taskId = message.payload.in_reply_to;
  if ((message.type !== "result" && message.type !== "error") || !taskId) return "unchanged";
  let task: Record<string, unknown> | null = null;
  try { task = JSON.parse(await redis.get(SESSION_KEYS.taskLedger(taskId)) ?? "null") as Record<string, unknown> | null; } catch { return "unchanged"; }
  if (!task || typeof task !== "object" || task.to !== message.from || typeof task.to_registration_value !== "string") return "unchanged";
  const registration = await redis.hget(SESSION_KEYS.registry, message.from);
  if (registration === task.to_registration_value) return "unchanged";
  if (typeof task.to_runtime_mapping_key !== "string") return "unverified";
  // A runtime ledgered from provisional evidence binds only once that attempt published.
  const attempt = task.to_runtime_attempt;
  if (attempt !== undefined && (typeof attempt !== "string" || attempt === ""
    || await redis.exists(SESSION_KEYS.runtimeAttemptPublished(attempt)) !== 1)) return "unverified";
  if (!mapping || mapping.key !== task.to_runtime_mapping_key || mapping.value !== task.to_runtime_mapping_value) return "refused";
  let proof: Record<string, unknown> | null = null;
  try { proof = JSON.parse(await redis.get(SESSION_KEYS.runtimeProof(message.from)) ?? "null") as Record<string, unknown> | null; } catch { return "refused"; }
  return proof && proof.key === mapping.key && proof.value === mapping.value && proof.registration === registration
    && await redis.get(mapping.key) === mapping.value ? "proved" : "refused";
};

/**
 * Log an accepted reply from a re-registered replier: unverified (pre-ID-5
 * behaviour, nothing proves the runtime), or proved by a runtime identity the
 * CLIENT supplied on register_agent (non-secret, so worth an audit line).
 */
const logUnverifiedReply = (message: QueueMessage, flag: unknown, identity?: TaskAdmissionIdentity): void => {
  const fields = { sender: message.from, recipient: message.to, in_reply_to: message.payload.in_reply_to, message_id: message.id };
  if (flag === "unverified_registration_change") {
    process.stderr.write(`${JSON.stringify({ event: "reply_registration_unverified", ...fields })}\n`);
  } else if (flag === "proved_registration_change" && identity?.runtimeMapping && isSuppliedContinuityValue(identity.runtimeMapping.value)) {
    process.stderr.write(`${JSON.stringify({ event: "reply_continuity_supplied", ...fields })}\n`);
  }
};

/** Service-owned sender context (every message type); the Lua script rechecks it against live Redis state. */
export type TaskAdmissionIdentity = Readonly<{
  sessionId: string;
  runtimeMapping?: Readonly<{ key: string; value: string }>;
}>;


/** One get_queue_status entry (MailboxStore.status). */
export type QueueStatusEntry = {
  agent: string;
  depth: number;
  max_size: number;
  waking_count: number;
  quiet_count: number;
  /** Current DLQ length for this mailbox (0 when it has none); null when the DLQ key is unreadable. */
  dead_lettered_count: number | null;
  /** Entries the DLQ length bound has discarded; null when the counter is unreadable. */
  dead_lettered_dropped: number | null;
  dlq_notice_pending: number | null;
  dlq_notice_overflow: number | null;
};
/** Pipelined commands per mailbox in status(): LLEN, HGET, class counts, DLQ LLEN, drop GET. */
const STATUS_COMMANDS = 7;

export class MailboxStore {
  private readonly redis: Redis;
  private readonly subscriber: Redis;
  private readonly boundedPushScript: string;
  private readonly boundedPushIdempotentScript: string;
  private readonly lateReplyScript: string;
  private readonly watchdogPushScript: string;
  private readonly migrateMessagesScript: string;
  /** Blocking connections owned by in-flight receives, broken on client shutdown. */
  private readonly receiveConnections = new Set<Redis>();
  private receivesClosed = false;
  readonly queueBound: number;

  constructor(redis: Redis, subscriber: Redis, queueBound?: number) {
    this.redis = redis;
    this.subscriber = subscriber;
    this.queueBound =
      queueBound ??
      parseInt(
        process.env.GPTQ_QUEUE_BOUND ||
          String(SESSION_DEFAULTS.DEFAULT_QUEUE_BOUND),
        10
      );

    this.boundedPushScript = withAdmission("bounded-push.lua");
    this.boundedPushIdempotentScript = withAdmission("bounded-push-idempotent.lua");
    this.lateReplyScript = withAdmission("late-correlated-reply.lua");
    this.watchdogPushScript = composeWatchdogPush(this.boundedPushIdempotentScript);
    this.migrateMessagesScript = `${readFileSync(join(LUA_DIR, "dlq-notice-lib.lua"), "utf-8")}\n` + readFileSync(
      join(LUA_DIR, "migrate-messages.lua"),
      "utf-8"
    );
  }

  /** Push a message to a target agent's mailbox with bounded retry (a full mailbox is retried up to `maxAttempts` times). */
  async send(message: QueueMessage, maxAttempts = 10): Promise<boolean> {
    return (await this.sendWithOutcome(message, maxAttempts)).status === "sent";
  }

  /** send(), reporting the last refusal's reason when every attempt was refused. */
  private async routeSnapshot(message: QueueMessage): Promise<string> {
    if (message.type !== "task") return "";
    const [[binding, marker], registration] = await Promise.all([
      this.redis.mget(SESSION_KEYS.runtimeBinding(message.to), "gptq:wake-route:" + message.to),
      this.redis.hget(SESSION_KEYS.registry, message.to),
    ]);
    return JSON.stringify([binding ?? "", marker ?? "", registration ?? ""]);
  }

  async sendWithOutcome(
    message: QueueMessage,
    maxAttempts = 10,
    identity?: TaskAdmissionIdentity
  ): Promise<{ status: "sent"; messageId: string } | { status: "full"; messageId: string; reason: QueueFullReason }> {
    const expectedBinding = await this.routeSnapshot(message);
    let current = message;
    let reason: QueueFullReason = "full";
    let delay = 100;
    const maxDelay = 5000;

    for (let attempt = 0; attempt < maxAttempts; attempt++) {
      const raw = await this.redis.eval(
        this.boundedPushScript,
        7,
        SESSION_KEYS.queue(current.to),
        SESSION_KEYS.mailboxMeta(current.to),
        eventKey(current.to),
        outstandingKeyFor(current),
        SESSION_KEYS.forward(current.to),
        SESSION_KEYS.taskLedger(current.id),
        SESSION_KEYS.taskAnswered(current.payload.in_reply_to || current.id),
        JSON.stringify(current),
        this.queueBound,
        current.id,
        current.type,
        eligible(current) ? 1 : 0,
        current.type === "task" ? 1 : 0,
        current.to,
        current.from,
        taskSubject(current.payload.content),
        new Date().toISOString(),
        OUTSTANDING_PREFIX,
        identity?.sessionId ?? "",
        identity?.runtimeMapping?.key ?? "",
        identity?.runtimeMapping?.value ?? "",
        message.to,
        message.type === "task" && identity?.sessionId ? sessionFingerprint(identity.sessionId) : "", expectedBinding
      ) as [number, string, string?];
      if (raw[0] === 1) {
        logUnverifiedReply(current, raw[2], identity);
        return { status: "sent", messageId: current.id };
      }
      if (raw[0] === -3) throw new RecipientChangedError("Correlated recipient continued during send.");
      if (raw[0] === -4) throw recipientRegistrationChanged(current);
      if (raw[0] === -2) throw senderBindingChanged(current);
      if (raw[0] === -6) throw new GptQueueError("RECIPIENT_UNAVAILABLE",
        "Recipient cannot accept automatic tasks. Refresh discovery and verify the exact owner.",
        { recipient: current.to, reason: raw[1] });
      if (raw[0] === -1) {
        current = forwardedMessage(current, raw[1]);
        continue;
      }
      reason = fullReason(raw[2]);

      await new Promise((r) => setTimeout(r, delay));
      delay = Math.min(delay * 2, maxDelay);
    }
    return { status: "full", messageId: message.id, reason };
  }

  /**
   * Push once per (sender, recipient, caller key), returning the original id
   * on retries. Reusing a key for a different recipient is a different send.
   * Legacy sender-only keys written before this scoping are not consulted:
   * honoring one could drop a send to a new recipient, while ignoring one can
   * at worst duplicate a retry that straddles the upgrade (at-least-once).
   */
  async sendIdempotent(
    message: QueueMessage,
    sender: string,
    idempotencyKey: string,
    maxAttempts = 10,
    identity?: TaskAdmissionIdentity,
    requiredClaimId?: string
  ): Promise<{ status: "sent" | "duplicate"; messageId: string } | { status: "full"; messageId: string; reason: QueueFullReason }> {
    const expectedBinding = await this.routeSnapshot(message);
    let current = message;
    let reason: QueueFullReason = "full";
    let delay = 100;
    for (let attempt = 0; attempt < maxAttempts; attempt++) {
      const raw = await this.redis.eval(
        requiredClaimId ? claimGuard + this.boundedPushIdempotentScript : this.boundedPushIdempotentScript,
        8,
        SESSION_KEYS.queue(current.to),
        SESSION_KEYS.mailboxMeta(current.to),
        SESSION_KEYS.idempotencyFor(sender, current.to, idempotencyKey),
        eventKey(current.to),
        outstandingKeyFor(current),
        SESSION_KEYS.forward(current.to),
        SESSION_KEYS.taskLedger(current.id),
        SESSION_KEYS.taskAnswered(current.payload.in_reply_to || current.id),
        JSON.stringify(current),
        this.queueBound,
        current.id,
        86400,
        eligible(current) ? 1 : 0,
        current.type,
        current.type === "task" ? 1 : 0,
        current.to,
        current.from,
        taskSubject(current.payload.content),
        new Date().toISOString(),
        OUTSTANDING_PREFIX,
        identity?.sessionId ?? "",
        identity?.runtimeMapping?.key ?? "",
        identity?.runtimeMapping?.value ?? "",
        message.to,
        message.type === "task" && identity?.sessionId ? sessionFingerprint(identity.sessionId) : "", expectedBinding,
        ...(requiredClaimId ? [requiredClaimId, identity?.sessionId ?? "", message.to] : [])
      ) as [number, string, string?];
      if (raw[0] === -5) throw new InactiveClaimError();
      if (raw[0] === 1) {
        logUnverifiedReply(current, raw[2], identity);
        return { status: "sent", messageId: raw[1] };
      }
      if (raw[0] === 2) return { status: "duplicate", messageId: raw[1] };
      if (raw[0] === -3) throw new RecipientChangedError("Correlated recipient continued during send.");
      if (raw[0] === -4) throw recipientRegistrationChanged(current);
      if (raw[0] === -2) throw senderBindingChanged(current);
      if (raw[0] === -6) throw new GptQueueError("RECIPIENT_UNAVAILABLE",
        "Recipient cannot accept automatic tasks. Refresh discovery and verify the exact owner.",
        { recipient: current.to, reason: raw[1] });
      if (raw[0] === -1) {
        current = forwardedMessage(current, raw[1]);
        continue;
      }
      reason = fullReason(raw[2]);
      await new Promise((resolve) => setTimeout(resolve, delay));
      delay = Math.min(delay * 2, 5000);
    }
    return { status: "full", messageId: message.id, reason };
  }

  /** Fail-closed, correlation-specific delivery across a verified requester adoption. */
  async sendLateReply(message: QueueMessage, identity: TaskAdmissionIdentity | undefined,
    idempotencyKey?: string, requiredClaimId?: string): Promise<{ status: "sent" | "duplicate"; messageId: string; to: string } | { status: "rejected" | "full"; reason?: QueueFullReason }> {
    const taskId = message.payload.in_reply_to;
    if (!taskId || (message.type !== "result" && message.type !== "error")) return { status: "rejected" };
    // ID-5, as on the ordinary push path: a re-registered replier that cannot
    // prove the ledgered runtime gets the typed refusal, not "unknown recipient".
    const rejected = async (): Promise<{ status: "rejected" }> => {
      if (await replierContinuity(this.redis, message, identity?.runtimeMapping) === "refused") throw recipientRegistrationChanged(message);
      return { status: "rejected" };
    };
    if (!identity?.runtimeMapping) return rejected();
    const mapping = identity.runtimeMapping;
    const raw = await this.redis.get(SESSION_KEYS.taskLedger(taskId));
    // Read-only routing hint. Lua rechecks the ledger and every proof atomically.
    let tag: string | undefined;
    try { tag = JSON.parse(raw ?? "null")?.from_session_tag; } catch { /* legacy or malformed ledger */ }
    if (typeof tag !== "string" || !tag.startsWith("sid-sha256:")) return rejected();
    const linkKey = SESSION_KEYS.adoptedSession(message.to, tag);
    const linkRaw = await this.redis.get(linkKey);
    let target: unknown;
    try { target = JSON.parse(linkRaw ?? "null")?.target; } catch { /* incomplete adoption */ }
    if (typeof target !== "string") return rejected();
    const envelope = JSON.stringify({ ...message, to: target });
    let delay = 100;
    let reason: QueueFullReason = "full";
    for (let attempt = 0; attempt < 10; attempt++) {
      const result = await this.redis.eval(requiredClaimId ? claimGuard + this.lateReplyScript : this.lateReplyScript, 3,
        SESSION_KEYS.taskLedger(taskId),
        idempotencyKey ? SESSION_KEYS.idempotencyFor(message.from, message.to, idempotencyKey) : SESSION_KEYS.taskAnswered(taskId),
        linkKey,
        envelope, message.from, message.to, taskId, identity.sessionId,
        mapping.key, mapping.value, idempotencyKey ?? "", this.queueBound,
        new Date().toISOString(), OUTSTANDING_PREFIX,
        ...(requiredClaimId ? [requiredClaimId, identity.sessionId, message.to] : [])) as [number, string, string?];
      if (result[0] === -5) throw new InactiveClaimError();
      if (result[0] === 1 || result[0] === 2) return { status: result[0] === 1 ? "sent" : "duplicate", messageId: result[1], to: result[2] ?? message.to };
      if (result[0] !== 0) return rejected();
      reason = fullReason(result[2]);
      if (attempt < 9) await new Promise((resolve) => setTimeout(resolve, delay));
      delay = Math.min(delay * 2, 5000);
    }
    return { status: "full", reason };
  }

  /**
   * Watchdog reminder: the normal idempotent send plus per-recipient rate
   * admission in the same script, timed by Redis TIME (see core/watchdog-push.ts).
   * `limited` and `full` change nothing; `duplicate` returns the original id.
   */
  async sendWatchdogTask(
    message: QueueMessage,
    sender: string,
    idempotencyKey: string,
    rate: Readonly<{ fireKey: string; cap: number }>,
    maxAttempts = 10
  ): Promise<{ status: "sent" | "duplicate" | "limited"; messageId: string } | { status: "full"; messageId: string; reason: QueueFullReason }> {
    const expectedBinding = await this.routeSnapshot(message);
    let current = message;
    let reason: QueueFullReason = "full";
    let delay = 100;
    for (let attempt = 0; attempt < maxAttempts; attempt++) {
      const raw = await this.redis.eval(
        this.watchdogPushScript,
        9,
        SESSION_KEYS.queue(current.to),
        SESSION_KEYS.mailboxMeta(current.to),
        SESSION_KEYS.idempotencyFor(sender, current.to, idempotencyKey),
        eventKey(current.to),
        outstandingKeyFor(current),
        SESSION_KEYS.forward(current.to),
        SESSION_KEYS.taskLedger(current.id),
        SESSION_KEYS.taskAnswered(current.payload.in_reply_to || current.id),
        SESSION_KEYS.watchdogSent(current.to),
        JSON.stringify(current),
        this.queueBound,
        current.id,
        86400,
        eligible(current) ? 1 : 0,
        current.type,
        current.type === "task" ? 1 : 0,
        current.to,
        current.from,
        taskSubject(current.payload.content),
        new Date().toISOString(),
        OUTSTANDING_PREFIX,
        "", "", "", message.to, "",
        rate.fireKey,
        rate.cap, expectedBinding
      ) as [number, string, string?];
      if (raw[0] === 1) return { status: "sent", messageId: raw[1] };
      if (raw[0] === 2) return { status: "duplicate", messageId: raw[1] };
      if (raw[0] === 3) return { status: "limited", messageId: raw[1] };
      if (raw[0] === -6) throw new GptQueueError("RECIPIENT_UNAVAILABLE",
        "Recipient cannot accept automatic tasks. Refresh discovery and verify the exact owner.",
        { recipient: current.to, reason: raw[1] });
      if (raw[0] === -1) {
        current = forwardedMessage(current, raw[1]);
        continue;
      }
      reason = fullReason(raw[2]);
      await new Promise((resolve) => setTimeout(resolve, delay));
      delay = Math.min(delay * 2, 5000);
    }
    return { status: "full", messageId: message.id, reason };
  }

  /** Blocking pop from an agent's mailbox. */
  async receive(
    agentName: string,
    timeout: number = 5,
    signal?: AbortSignal
  ): Promise<QueueMessage | null> {
    const key = SESSION_KEYS.queue(agentName);
    // Every pop gets its own connection: a long or unbounded BLPOP (timeout 0
    // blocks until a message arrives) must never hold the shared subscriber
    // and stall other receives behind it.
    const result = await this.cancellablePop(key, timeout, signal);
    if (!result) return null;

    let message: QueueMessage;
    try {
      message = JSON.parse(result[1]) as QueueMessage;
    } catch {
      // BLPOP already removed it: park the unparseable payload in the DLQ so
      // it stays inspectable instead of vanishing inside a thrown error.
      await this.redis
        .multi()
        .lpush(DLQ_KEYS.list(agentName), result[1])
        .ltrim(DLQ_KEYS.list(agentName), 0, DLQ_PROVISIONAL.DLQ_MAX_LENGTH - 1)
        .exec();
      return null;
    }

    // One round trip: record the post-pop depth for get_queue_status.
    await this.redis.eval(
      "return redis.call('HSET', KEYS[2], 'current_size', redis.call('LLEN', KEYS[1]))",
      2,
      SESSION_KEYS.queue(agentName),
      SESSION_KEYS.mailboxMeta(agentName)
    );

    return message;
  }

  /**
   * Break every in-flight receive's blocking connection and refuse new ones.
   * The owning client calls this on shutdown: a receive whose caller passed no
   * signal is otherwise owned by nobody, and would stay parked in BLPOP and
   * later consume a message whose response can no longer be delivered.
   */
  closeReceives(): void {
    this.receivesClosed = true;
    for (const connection of this.receiveConnections) connection.disconnect();
    this.receiveConnections.clear();
  }

  private throwIfReceivesClosed(): void {
    if (this.receivesClosed) throw new Error("receive refused: the client is shutting down");
  }

  /** Own the blocking socket so cancelling one receive cannot affect another. */
  private async cancellablePop(
    key: string,
    timeout: number,
    signal: AbortSignal | undefined
  ): Promise<[string, string] | null> {
    signal?.throwIfAborted();
    this.throwIfReceivesClosed();
    const connection = this.subscriber.duplicate({
      lazyConnect: true,
      // A destructive pop must never be replayed after a connection failure.
      retryStrategy: () => null,
      autoResendUnfulfilledCommands: false,
      maxRetriesPerRequest: 0,
      enableOfflineQueue: false,
    });
    const cancel = () => connection.disconnect();
    signal?.addEventListener("abort", cancel, { once: true });
    this.receiveConnections.add(connection);
    try {
      await connection.connect();
      signal?.throwIfAborted();
      this.throwIfReceivesClosed();
      return await connection.blpop(key, timeout);
    } finally {
      this.receiveConnections.delete(connection);
      signal?.removeEventListener("abort", cancel);
      connection.disconnect();
    }
  }

  /** Get queue depth for a named agent. */
  async depth(agentName: string): Promise<number> {
    return this.redis.llen(SESSION_KEYS.queue(agentName));
  }

  /**
   * Get queue status for one or all agents. `dead_lettered_count` is the
   * mailbox's DLQ length (LLEN) and `dead_lettered_dropped` the DLQ drop
   * counter (GET); each is null when its key is unreadable (wrong type,
   * corrupt value) without affecting any other field or mailbox; both are plain reads that create no
   * key, and a missing key reads as 0.
   */
  async status(agentName?: string): Promise<QueueStatusEntry[]> {
    const targets = agentName
      ? [agentName]
      : Object.keys(await this.redis.hgetall(SESSION_KEYS.registry));

    if (targets.length === 0) return [];
    // One pipelined round trip for every agent's depth and bound.
    const pipe = this.redis.pipeline();
    for (const name of targets) {
      pipe.llen(SESSION_KEYS.queue(name)).hget(SESSION_KEYS.mailboxMeta(name), "max_size")
        .eval(CLASS_COUNTS_SCRIPT, 1, SESSION_KEYS.queue(name), name, OUTSTANDING_PREFIX)
        .llen(DLQ_KEYS.list(name)).get(DLQ_KEYS.dropped(name))
        .scard(DLQ_NOTICE_KEYS.pending(name)).get(DLQ_NOTICE_KEYS.overflow(name));
    }
    const results = (await pipe.exec()) ?? [];
    return targets.map((name, i) => {
      const at = i * STATUS_COMMANDS;
      const [depthError, depth] = results[at] ?? [null, 0];
      const [boundError, bound] = results[at + 1] ?? [null, null];
      const [countError, counts] = results[at + 2] ?? [null, [0, 0]];
      const [deadError, dead] = results[at + 3] ?? [null, 0];
      const [droppedError, dropped] = results[at + 4] ?? [null, null];
      const [pendingError, pending] = results[at + 5] ?? [null, 0];
      const [overflowError, overflow] = results[at + 6] ?? [null, null];
      if (depthError) throw depthError;
      if (boundError) throw boundError;
      if (countError) throw countError;
      const [waking, quiet] = counts as [number, number];
      return {
        agent: name,
        depth: Number(depth),
        max_size: parseInt(
          (bound as string | null) || String(SESSION_DEFAULTS.DEFAULT_QUEUE_BOUND),
          10
        ),
        waking_count: Number(waking),
        quiet_count: Number(quiet),
        // Isolated: a wrong-type DLQ key or counter makes only that field null.
        dead_lettered_count: deadError ? null : Number(dead),
        dead_lettered_dropped: droppedError ? null : parseDeadLetterDropped(dropped as string | null),
        dlq_notice_pending: pendingError ? null : Number(pending),
        dlq_notice_overflow: overflowError ? null : parseDeadLetterDropped(overflow as string | null),
      };
    });
  }

  /** Initialize mailbox metadata for an agent. */
  async ensureMailbox(agentName: string): Promise<void> {
    const metaKey = SESSION_KEYS.mailboxMeta(agentName);
    const exists = await this.redis.exists(metaKey);
    if (!exists) {
      await this.redis.hset(metaKey, {
        max_size: this.queueBound,
        created_at: new Date().toISOString(),
      });
    }
  }

  /** Delete a mailbox entirely (admin action). */
  async deleteMailbox(agentName: string): Promise<void> {
    await this.redis.del(
      SESSION_KEYS.queue(agentName),
      SESSION_KEYS.mailboxMeta(agentName),
      DLQ_NOTICE_KEYS.pending(agentName), DLQ_NOTICE_KEYS.overflow(agentName),
      DLQ_NOTICE_KEYS.window(agentName), DLQ_NOTICE_KEYS.collisions(agentName)
    );
  }

  /**
   * Migrate every message from one mailbox to another, atomically and in
   * order (review finding F2). A single Lua script moves the whole source
   * list to the destination tail: either every message has moved or none
   * has, so a failure or crash mid-migration can never strand or lose a
   * message the way the legacy per-message LPOP/RPUSH loop could. Returns
   * the number of messages transferred. With `sourceClaimsIndex`, the
   * transfer is refused while that index holds any claim; callers recover
   * expired claims first. With `deadLetterBound`, the source's dead-letter
   * queue moves too, in the same step, to the head of the destination's,
   * which is then trimmed to that bound (FIX5). With `fenceRetiredSource`,
   * the transfer is refused atomically (AGENT_NAME_RETIRED, nothing moved)
   * while the source name is explicitly retired.
   */
  async migrateMessages(
    fromAgent: string,
    toAgent: string,
    sourceClaimsIndex?: string,
    deadLetterBound?: number,
    fenceRetiredSource = false
  ): Promise<number> {
    const keys = [SESSION_KEYS.queue(fromAgent), SESSION_KEYS.queue(toAgent)];
    if (sourceClaimsIndex) keys.push(sourceClaimsIndex);
    const args: string[] = [];
    if (deadLetterBound !== undefined) {
      keys.push(DLQ_KEYS.list(fromAgent), DLQ_KEYS.list(toAgent));
      args.push(String(deadLetterBound));
    }
    if (fenceRetiredSource) {
      keys.push(SESSION_KEYS.retired(fromAgent));
      args[0] ??= "";
      args.push("retired_fence");
    }
    const raw = await this.redis.eval(this.migrateMessagesScript, keys.length, ...keys, ...args);
    const count = typeof raw === "number" ? raw : parseInt(String(raw), 10);
    if (count === -2) {
      throw new GptQueueError("AGENT_NAME_RETIRED",
        `Agent name '${fromAgent}' is explicitly retired; its mailbox was not moved.`, { name: fromAgent });
    }
    if (count === -1) {
      throw new Error(
        `cannot move '${fromAgent}' to '${toAgent}' while it has unexpired claimed tasks; acknowledge them, or wait for their claims to expire, first`
      );
    }
    return count;
  }
}
