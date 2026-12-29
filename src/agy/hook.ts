/**
 * Antigravity CLI (`agy`) lifecycle hook (`bin/gptqueue-agy-hook`) for
 * `SessionStart`, `PreInvocation`, and `Stop`.
 *
 * - Reads AGY's camelCase JSON payload on stdin (`conversationId`, `cwd`,
 *   `workspacePaths`, `hookEventName`, `fullyIdle`, `continuationActive`,
 *   `terminationReason`).
 * - Coordinates one-continuation-per-event deduplication with the detached wake
 *   sentinel via the shared `AgyDeliveryJournal` (`journal-<conversationId>.json`,
 *   REQ-02, REQ-17) without relying on unverified runtime reentry flags.
 * - Fails open with guaranteed valid JSON (`{"decision":"allow"}` on `Stop`,
 *   `{}` on `SessionStart` / `PreInvocation`) and exit code `0` on every
 *   timeout, journal failure, or unexpected error path (REQ-16).
 * - Reports `TurnStateStore` `running` / `idle` under `runtime: "agy"` and
 *   AGY's native `conversationId` (REQ-11).
 */
import { lutimesSync } from "node:fs";
import { dirname, isAbsolute, join, resolve } from "node:path";
import type { Redis } from "ioredis";
import { probeClient } from "../claude/inbox-probe.js";
import { checkResolvedRedisUrl } from "../core/redis-url.js";
import { processAlive, quoteAgent, unsafeRuntimeDir } from "../claude/session-record.js";
import { isExplicitWorker } from "../claude/worker-mode.js";
import { TurnStateStore, type TurnPhase } from "../core/turn-state.js";
import { matchesCliPin, reserveCliReminder, upgradeLeaseClear } from "./cli-upgrade.js";
import { agyRuntimeDir, detectAgyWorkerAncestor, isValidFixedMailboxName, validateLoopbackAddress } from "./argv.js";
import {
  acquireAttachLock,
  conversationRecordPath,
  noteIdentityDelivery,
  emptyDeliveryJournal,
  ensureAgyRuntimeDir,
  hubJournalDirs,
  isConversationRecordLive,
  probeAgyInbox,
  readConversationRecord,
  readDeliveryJournal,
  safeConversationKey,
  writeDeliveryJournal,
  type AgyConversationRecord,
  type AgyDeliveryJournal,
  type AgyInboxSnapshot,
  type AgyProbeOutcome,
} from "./state.js";

export type AgyHookEvent = "session-start" | "pre-invocation" | "stop";
export const AGY_CLI_EVENTS: readonly AgyHookEvent[] = Object.freeze([
  "session-start",
  "pre-invocation",
  "stop",
]);

export const DEFAULT_HOOK_DEADLINE_MS = 4_000;

export const hookBinDir = (scriptPath: string): string => dirname(resolve(scriptPath));

type RawAgyHookInput = {
  conversationId?: unknown;
  rootConversationId?: unknown;
  cwd?: unknown;
  workspacePaths?: unknown;
  hookEventName?: unknown;
  fullyIdle?: unknown;
  continuationActive?: unknown;
  terminationReason?: unknown;
};

export const parseAgyHookStdin = (stdin: string): RawAgyHookInput => {
  try {
    const parsed: unknown = JSON.parse(stdin || "{}");
    return typeof parsed === "object" && parsed !== null ? (parsed as RawAgyHookInput) : {};
  } catch {
    return {};
  }
};

export const normalizeAgyHookEvent = (
  cliArg: string | undefined,
  hookEventName: unknown,
): AgyHookEvent | null => {
  if (cliArg === "session-start" || cliArg === "pre-invocation" || cliArg === "stop") {
    return cliArg;
  }
  if (cliArg !== undefined && cliArg !== "") {
    return null;
  }
  switch (hookEventName) {
    case "SessionStart":
      return "session-start";
    case "PreInvocation":
      return "pre-invocation";
    case "Stop":
      return "stop";
    default:
      return null;
  }
};

const formatCounts = (s: AgyInboxSnapshot): string =>
  `${s.unclaimed} unclaimed (${s.wake_eligible} actionable), held here ${s.claimed_by_session}, held elsewhere ${s.claimed_by_others}${
    s.expired_claims > 0 ? ` (${s.expired_claims} expired and recoverable via claim_tasks)` : ""
  }`;

const CONSUME_GUIDANCE = (mailbox: string, sessionId: string): string =>
  `Pass session_id: "${sessionId}" on every gptqueue MCP tool call (claim_tasks, acknowledge_tasks, acknowledge_messages, renew_claim, send_message, list_my_claims) so calls target ${quoteAgent(
    mailbox,
  )}. For tasks use expected_sender: ${quoteAgent(mailbox)}. Consume queued mail with claim_tasks, reply to tasks with result or error and in_reply_to, then acknowledge_tasks with the claim_id (never receive_message).`;

export type AgyHookDecisionInput = Readonly<{
  event: Exclude<AgyHookEvent, "pre-invocation">;
  conversationId: string | null;
  record: AgyConversationRecord | null;
  probe: AgyProbeOutcome | null;
  journal: AgyDeliveryJournal;
  watchPolicy: "require" | "off";
  nowIso?: string;
}>;

export type AgyHookDecision =
  | Readonly<{ kind: "empty" }>
  | Readonly<{ kind: "inject"; systemMessage: string }>
  | Readonly<{ kind: "continue"; reason: string; nextJournal: AgyDeliveryJournal }>
  | Readonly<{ kind: "allow"; nextJournal: AgyDeliveryJournal | null; recordIdle: boolean }>;

/**
 * Pure decision function for `SessionStart` and `Stop` (REQ-02, REQ-16, REQ-17).
 * Uses `AgyDeliveryJournal` as the single deduplication authority across both
 * `Stop` continuations and detached sentinel idle wakes.
 */
export const decideAgyHook = (input: AgyHookDecisionInput): AgyHookDecision => {
  const nowIso = input.nowIso ?? new Date().toISOString();
  const { record, probe, journal } = input;

  switch (input.event) {
    case "session-start": {
      if (record === null) {
        if (input.watchPolicy === "off") return Object.freeze({ kind: "empty" });
        return Object.freeze({
          kind: "inject",
          systemMessage:
            "GPTQueue registration required. The automatic attachment is unavailable. A later lifecycle hook will retry. " +
            "Do not reuse a session_id from another conversation. If still missing, run gptqueue-agy-attach once in this conversation's shell.",
        });
      }
      const wake = record.ls_address ? "" : "Idle wakes unavailable. ";
      if (probe === null || !probe.ok) {
        const detail = probe === null ? "not probed" : `${probe.code}: ${probe.message}`;
        return Object.freeze({
          kind: "inject",
          systemMessage:
            `gptqueue: conversation bound to mailbox ${quoteAgent(record.mailbox)} (sentinel pid ${record.sentinel_pid}). ` +
            `${wake}Inbox check unavailable (${detail}). ${CONSUME_GUIDANCE(record.mailbox, record.session_id)}`,
        });
      }
      const s = probe.snapshot;
      const totalActionable = s.wake_eligible + s.claimed_by_session + s.expired_claims;
      return Object.freeze({
        kind: "inject",
        systemMessage:
          `gptqueue: conversation bound to mailbox ${quoteAgent(record.mailbox)} (sentinel pid ${record.sentinel_pid}, 0 background tasks). ` +
          `${wake}Inbox: ${formatCounts(s)}.` +
          (totalActionable > 0
            ? ` ${CONSUME_GUIDANCE(record.mailbox, record.session_id)}`
            : ` Pass session_id: "${record.session_id}" on every gptqueue MCP tool call and expected_sender: ${quoteAgent(record.mailbox)} on tasks.`),
      });
    }

    case "stop": {
      if (input.conversationId === null) {
        return Object.freeze({ kind: "allow", nextJournal: null, recordIdle: false });
      }

      if (record === null) {
        return Object.freeze({ kind: "allow", nextJournal: null, recordIdle: false });
      }

      if (probe === null || !probe.ok) {
        const code = probe === null ? "probe_skipped" : probe.code;
        const msg = probe === null ? "probe unavailable" : probe.message;
        if (!journal.error_reminded) {
          return Object.freeze({
            kind: "continue",
            nextJournal: Object.freeze({
              ...journal,
              error_reminded: true,
              updated_at: nowIso,
            }),
            reason:
              `gptqueue inbox check for ${quoteAgent(record.mailbox)} FAILED (${code}: ${msg}). ` +
              `The inbox state is unknown, not empty. Report that gptqueue is unreachable or retry once, then stop.`,
          });
        }
        return Object.freeze({ kind: "allow", nextJournal: null, recordIdle: false });
      }

      const s = probe.snapshot;
      const hasUnclaimed = s.wake_eligible > 0;
      const hasExpired = s.expired_claims > 0;
      const hasMyClaims = s.claimed_by_session > 0 && s.session_claim_key !== null;

      const newUnclaimed =
        hasUnclaimed &&
        (s.latest_event_id === null || s.latest_event_id !== journal.last_delivered_event_id);
      const newExpired = hasExpired && s.expired_key !== journal.last_expired_key;
      const newMyClaims = hasMyClaims && s.session_claim_key !== journal.last_delivered_claim_key;

      if (newUnclaimed || newExpired || newMyClaims) {
        const nextJournal: AgyDeliveryJournal = Object.freeze({
          ...journal,
          last_delivered_event_id: hasUnclaimed
            ? s.latest_event_id ?? `unclaimed:${s.unclaimed}`
            : journal.last_delivered_event_id,
          last_delivered_expired_count: hasExpired ? s.expired_claims : 0,
          last_expired_key: s.expired_key ?? null,
          last_delivered_claim_key: hasMyClaims ? s.session_claim_key : null,
          error_reminded: false,
          watch_reminded: false,
          updated_at: nowIso,
        });
        return Object.freeze({
          kind: "continue",
          nextJournal,
          reason:
            `gptqueue inbox for ${quoteAgent(record.mailbox)}: ${formatCounts(s)}. ` +
            `${CONSUME_GUIDANCE(record.mailbox, record.session_id)} ` +
            `Acknowledge or renew claims you already hold; if none need action right now, state why and stop.`,
        });
      }

      // Quiet or already reminded for the exact current event/claims: allow stop cleanly.
      const needsReset =
        journal.error_reminded ||
        journal.watch_reminded ||
        (!hasMyClaims && journal.last_delivered_claim_key !== null) ||
        (!hasExpired && journal.last_delivered_expired_count !== 0);
      const clearedJournal = needsReset
        ? Object.freeze({
            ...journal,
            last_delivered_expired_count: hasExpired ? journal.last_delivered_expired_count : 0,
            last_delivered_claim_key: hasMyClaims ? journal.last_delivered_claim_key : null,
            error_reminded: false,
            watch_reminded: false,
            updated_at: nowIso,
          })
        : null;

      return Object.freeze({
        kind: "allow",
        nextJournal: clearedJournal,
        recordIdle: true,
      });
    }

    default: {
      const exhaustive: never = input.event;
      throw new Error(`Unhandled AGY hook event: ${String(exhaustive)}`);
    }
  }
};

export const renderAgyHookDecision = (
  event: AgyHookEvent,
  decision: AgyHookDecision,
): string => {
  if (event === "pre-invocation") return "{}";
  switch (decision.kind) {
    case "empty":
      return "{}";
    case "inject":
      return JSON.stringify({
        injectSteps: [{ systemMessage: { systemMessage: decision.systemMessage } }],
      });
    case "continue":
      return JSON.stringify({
        decision: "continue",
        reason: decision.reason,
      });
    case "allow":
      return JSON.stringify({ decision: "allow" });
    default: {
      const exhaustive: never = decision;
      throw new Error(`Unhandled AGY hook decision: ${JSON.stringify(exhaustive)}`);
    }
  }
};

export const failOpenHookJson = (event: AgyHookEvent): string =>
  event === "stop" ? JSON.stringify({ decision: "allow" }) : "{}";

const reportAgyTurnPhase = async (
  redis: Redis,
  mailbox: string,
  conversationId: string,
  phase: TurnPhase,
  atIso: string,
): Promise<void> => {
  try {
    await new TurnStateStore(redis).report(mailbox, {
      phase,
      at: atIso,
      runtime: "agy",
      session_id: conversationId,
    });
  } catch {
    // TurnStateStore updates are advisory and never block a hook.
  }
};

export type AgyHookRunOptions = Readonly<{
  alive?: (pid: number, start?: string) => boolean;
  deadlineMs?: number;
}>;

/**
 * Execute one AGY hook invocation under a hard `deadlineMs` ceiling (REQ-16).
 * Always resolves with valid JSON `stdout` and `exitCode: 0` (except CLI usage
 * errors on unknown subcommands, which return `exitCode: 2`).
 */
export const runAgyHook = async (
  argv: readonly string[],
  stdin: string,
  binDir: string,
  env: NodeJS.ProcessEnv = process.env,
  options: AgyHookRunOptions = {},
): Promise<{ stdout: string; exitCode: number }> => {
  const raw = parseAgyHookStdin(stdin);
  const event = normalizeAgyHookEvent(argv[0], raw.hookEventName);
  if (event === null) {
    return { stdout: "", exitCode: 2 };
  }

  const parsedDeadline = Number(env.GPTQ_AGY_HOOK_DEADLINE_MS);
  const deadlineMs =
    options.deadlineMs ??
    (Number.isFinite(parsedDeadline) && parsedDeadline > 0 ? parsedDeadline : DEFAULT_HOOK_DEADLINE_MS);
  const startedAtIso = new Date().toISOString();

  // Headless worker sessions (`GPTQUEUE_WORKER=1` or `agy -p`): zero Redis I/O.
  if (isExplicitWorker(env) || (env.GPTQUEUE_WORKER !== "0" && detectAgyWorkerAncestor())) {
    return { stdout: failOpenHookJson(event), exitCode: 0 };
  }

  // A malformed REDIS_URL fails open (logged) rather than reaching ioredis,
  // which would silently fall back to localhost:6379.
  const redisUrl = checkResolvedRedisUrl(undefined, env, "redis://127.0.0.1:6379/0");
  if (!redisUrl.ok) {
    process.stderr.write(`${JSON.stringify({ event: "redis_url_invalid", message: redisUrl.reason })}\n`);
    return { stdout: failOpenHookJson(event), exitCode: 0 };
  }

  let activeRedis: Redis | null = null;
  let timedOut = false;
  let timer: ReturnType<typeof setTimeout> | undefined;

  const timeoutPromise = new Promise<{ stdout: string; exitCode: number }>((resolveTimeout) => {
    timer = setTimeout(() => {
      timedOut = true;
      try {
        activeRedis?.disconnect();
      } catch {
        // already closed
      }
      resolveTimeout({ stdout: failOpenHookJson(event), exitCode: 0 });
    }, deadlineMs);
    timer.unref?.();
  });

  const workPromise = (async (): Promise<{ stdout: string; exitCode: number }> => {
    let deliveryLock: Awaited<ReturnType<typeof acquireAttachLock>> | undefined;
    try {
      const rawCid =
        typeof raw.conversationId === "string" && raw.conversationId
          ? raw.conversationId
          : env.ANTIGRAVITY_CONVERSATION_ID ?? "";
      const conversationId = safeConversationKey(rawCid);
      if ((env.ANTIGRAVITY_CONVERSATION_ID && rawCid !== env.ANTIGRAVITY_CONVERSATION_ID) ||
          (raw.rootConversationId && raw.rootConversationId !== rawCid)) {
        return { stdout: failOpenHookJson(event), exitCode: 0 };
      }
      const alive = options.alive ?? processAlive;

      let runtimeDir: string | null = null;
      try {
        runtimeDir = ensureAgyRuntimeDir(env);
      } catch {
        runtimeDir = null;
      }

      const candidateRecord =
        runtimeDir !== null && conversationId !== null
          ? readConversationRecord(runtimeDir, conversationId)
          : null;
      let liveRecord = isConversationRecordLive(candidateRecord, alive) ? candidateRecord : null;
      // A Hub tool registration has no CLI sentinel. An operator may pin an
      // exact conversation to an existing registration for notifications.
      // Never borrow that session, attach a second mailbox or disclose its ID.
      if (!liveRecord && conversationId && runtimeDir && env.GPTQ_AGY_HUB_BINDINGS && env.GPTQ_AGY_WATCH !== "off") {
        const pins = JSON.parse(env.GPTQ_AGY_HUB_BINDINGS);
        if (Object.hasOwn(pins, conversationId)) {
          const { mailbox, registered_at } = pins[conversationId];
          const quiet = { stdout: failOpenHookJson(event), exitCode: 0 };
          if (!isValidFixedMailboxName(mailbox) || typeof registered_at !== "string" || !registered_at) return quiet;
          const dirs = hubJournalDirs(runtimeDir);
          const locks = [];
          try {
            for (const dir of dirs) {
              if (timedOut || unsafeRuntimeDir(dir)) return quiet;
              locks.push(await acquireAttachLock(dir, conversationId, { timeoutMs: 500 }));
              if (isConversationRecordLive(readConversationRecord(dir, conversationId), alive)) return quiet;
            }
            if (timedOut) return quiet;
            activeRedis = probeClient(redisUrl.url, { source: "REDIS_URL", commandTimeoutMs: Math.min(1500, deadlineMs) });
            const probe = await probeAgyInbox(activeRedis, mailbox, null, 0, registered_at);
            if (timedOut || !probe.ok) return quiet;
            const { wake_eligible, latest_event_id } = probe.snapshot;
            if (!wake_eligible || !latest_event_id) return quiet;
            const journals = dirs.map(dir => readDeliveryJournal(dir, conversationId, mailbox));
            if (journals.some(j => j.last_delivered_event_id === latest_event_id)) return quiet;
            for (const [i, journal] of journals.entries()) {
              if (!writeDeliveryJournal(dirs[i]!, {
                ...journal, last_delivered_event_id: latest_event_id, updated_at: startedAtIso,
              })) return quiet;
            }
            const message = `GPTQueue: ${wake_eligible} actionable in ${mailbox}. Use this conversation's existing session_id to claim_tasks. Handle peer requests once and acknowledge completed claims. Do not re-register or poll.`;
            return { stdout: JSON.stringify(event === "stop"
              ? { decision: "continue", reason: message }
              : { injectSteps: [{ systemMessage: { systemMessage: message } }] }), exitCode: 0 };
          } finally {
            for (const lock of locks.reverse()) lock.release();
          }
        }
      }
      const address = validateLoopbackAddress(env.ANTIGRAVITY_LS_ADDRESS);
      const configured = Boolean(env.ANTIGRAVITY_LS_ADDRESS || env.ANTIGRAVITY_CSRF_TOKEN);
      if (configured && (!address.ok || !env.ANTIGRAVITY_CSRF_TOKEN)) {
        return { stdout: failOpenHookJson(event), exitCode: 0 };
      }
      if (liveRecord && address.ok && liveRecord.ls_address !== address.value) {
        liveRecord = null;
      }
      // AGY runs global hooks in its config directory, not the conversation workspace.
      const path = raw.cwd ?? (Array.isArray(raw.workspacePaths) && raw.workspacePaths.length === 1
        ? raw.workspacePaths[0] : null);
      const workspace = typeof path === "string" && isAbsolute(path) && !path.includes("\0")
        ? resolve(path) : null;
      // WATCH=off prevents new attachments only. Serialize renewal with
      // retirement, then retry normal attachment if expiry won the lock.
      if (liveRecord && !liveRecord.ls_address && runtimeDir && conversationId && workspace) {
        const remaining = Date.parse(startedAtIso) + deadlineMs - Date.now();
        if (remaining <= 0) return { stdout: failOpenHookJson(event), exitCode: 0 };
        const lock = await acquireAttachLock(runtimeDir, conversationId, { timeoutMs: remaining });
        try {
          if (timedOut) return { stdout: failOpenHookJson(event), exitCode: 0 };
          const current = readConversationRecord(runtimeDir, conversationId);
          liveRecord = isConversationRecordLive(current, alive) ? current : null;
          if (liveRecord && !liveRecord.ls_address && liveRecord.cwd === workspace) {
            const now = new Date();
            try {
              lutimesSync(conversationRecordPath(runtimeDir, conversationId), now, now);
            } catch (error) {
              // Signal and owner-exit cleanup can remove the file even under
              // the attach lock. Discard the stale identity and retry below.
              if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
              liveRecord = null;
            }
          }
        } finally {
          lock.release();
        }
      }
      if (workspace && !liveRecord && conversationId && runtimeDir && env.GPTQ_AGY_WATCH !== "off") {
        const { runAgyAttachCli } = await import("./attach.js");
        // The attach lock serializes concurrent hooks. Never relay CLI output or errors.
        const result = await runAgyAttachCli([], join(binDir, "gptqueue-agy-attach"),
          { ...env, ANTIGRAVITY_CONVERSATION_ID: conversationId }, workspace,
          Date.parse(startedAtIso) + deadlineMs);
        if (result.exitCode === 0 && !timedOut) {
          const attached = readConversationRecord(runtimeDir, conversationId);
          if (isConversationRecordLive(attached, alive)) liveRecord = attached;
        }
      }

      if (event === "pre-invocation") {
        if (liveRecord !== null && conversationId !== null && !timedOut) {
          const redis = probeClient(redisUrl.url, { source: "REDIS_URL", commandTimeoutMs: Math.min(1_500, deadlineMs) });
          activeRedis = redis;
          try {
            await reportAgyTurnPhase(redis, liveRecord.mailbox, conversationId, "running", startedAtIso);
            const file = env.GPTQ_AGY_CLI_PINS;
            if (file && runtimeDir && !timedOut && workspace === liveRecord.cwd &&
                !liveRecord.ls_address && env.GPTQ_AGY_WATCH !== "off" &&
                liveRecord.conversation_id === conversationId && matchesCliPin(liveRecord, file) &&
                await upgradeLeaseClear(redis, liveRecord) && !timedOut) {
              const message = reserveCliReminder(runtimeDir, liveRecord, file, binDir);
              if (message) {
                return { stdout: JSON.stringify({ injectSteps: [{ systemMessage: { systemMessage: message } }] }), exitCode: 0 };
              }
            }
          } finally {
            redis.disconnect();
            activeRedis = null;
          }
        }
        // Stop can recover an attachment without injecting its new identity.
        if (liveRecord && runtimeDir && !timedOut && noteIdentityDelivery(runtimeDir, liveRecord)) {
          const systemMessage = `GPTQueue mailbox ${quoteAgent(liveRecord.mailbox)}. Pass session_id: "${liveRecord.session_id}" on session-bound GPTQueue calls and expected_sender: ${quoteAgent(liveRecord.mailbox)} on tasks.`;
          return { stdout: JSON.stringify({ injectSteps: [{ systemMessage: { systemMessage } }] }), exitCode: 0 };
        }
        return { stdout: "{}", exitCode: 0 };
      }

      // Atomic file replacement alone cannot serialize two readers of the old
      // journal. Hold the conversation lock from snapshot to reservation.
      if (event === "stop" && liveRecord && runtimeDir && conversationId) {
        deliveryLock = await acquireAttachLock(runtimeDir, conversationId, { timeoutMs: 500 });
        if (timedOut || readConversationRecord(runtimeDir, conversationId)?.session_id !== liveRecord.session_id) {
          return { stdout: failOpenHookJson(event), exitCode: 0 };
        }
      }
      const journalMailbox = liveRecord?.mailbox ?? "__unattached__";
      const journal =
        runtimeDir !== null && conversationId !== null
          ? readDeliveryJournal(runtimeDir, conversationId, journalMailbox)
          : emptyDeliveryJournal(conversationId ?? "unknown", journalMailbox, startedAtIso);

      let probe: AgyProbeOutcome | null = null;
      if (liveRecord !== null && !timedOut) {
        const redis = probeClient(redisUrl.url, { source: "REDIS_URL", commandTimeoutMs: Math.max(250, deadlineMs - 400) });
        activeRedis = redis;
        try {
          probe = await probeAgyInbox(redis, liveRecord.mailbox, liveRecord.session_id);
        } finally {
          redis.disconnect();
          activeRedis = null;
        }
      }

      if (timedOut) {
        return { stdout: failOpenHookJson(event), exitCode: 0 };
      }

      const decision = decideAgyHook({
        event,
        conversationId,
        record: liveRecord,
        probe,
        journal,
        watchPolicy: env.GPTQ_AGY_WATCH === "off" ? "off" : "require",
        nowIso: startedAtIso,
      });

      if (event === "stop") {
        if (decision.kind === "continue") {
          // Persist journal BEFORE emitting "continue"; fail open to "allow" if write fails (REQ-02, REQ-16).
          if (runtimeDir === null || !writeDeliveryJournal(runtimeDir, decision.nextJournal)) {
            return { stdout: JSON.stringify({ decision: "allow" }), exitCode: 0 };
          }
        } else if (decision.kind === "allow") {
          if (decision.nextJournal !== null && runtimeDir !== null) {
            writeDeliveryJournal(runtimeDir, decision.nextJournal);
          }
          deliveryLock?.release();
          if (decision.recordIdle && liveRecord !== null && conversationId !== null && !timedOut) {
            const redis = probeClient(redisUrl.url, { source: "REDIS_URL", commandTimeoutMs: 1_000 });
            activeRedis = redis;
            try {
              await reportAgyTurnPhase(redis, liveRecord.mailbox, conversationId, "idle", new Date().toISOString());
            } finally {
              redis.disconnect();
              activeRedis = null;
            }
          }
        }
      }

      if (!timedOut && liveRecord && runtimeDir && (decision.kind === "inject" ||
          (decision.kind === "continue" && decision.reason.includes(liveRecord.session_id)))) {
        noteIdentityDelivery(runtimeDir, liveRecord);
      }
      return { stdout: renderAgyHookDecision(event, decision), exitCode: 0 };
    } catch {
      return { stdout: failOpenHookJson(event), exitCode: 0 };
    } finally {
      deliveryLock?.release();
      try {
        activeRedis?.disconnect();
      } catch {
        // ignore
      }
    }
  })();

  try {
    return await Promise.race([workPromise, timeoutPromise]);
  } finally {
    if (timer) clearTimeout(timer);
    // Keep any stale runtime dir reference tidy without side effects.
    void agyRuntimeDir;
  }
};
