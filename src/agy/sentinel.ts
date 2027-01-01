import { publishRoute } from "../core/wake-route.js";
import { interactiveMetadata } from "../core/agent-discovery.js";
/**
 * Detached behind-the-scenes GPTQueue wake sentinel for one Antigravity CLI
 * (`agy`) conversation.
 *
 * - Receives `{ config, csrfToken }` over an ephemeral stdin pipe at startup so
 *   `csrfToken` never appears in argv, `/proc/<pid>/environ`, or state files.
 * - Registers a dedicated durable GPTQueue session (`session.pid === process.pid`)
 *   and emits a single JSON handshake line on FD 1 before closing stdout, giving
 *   `gptqueue-agy-attach` immediate confirmation without sleep-polling (REQ-03).
 * - Watches `gptq:inbox-events:<mailbox>` via `XREAD BLOCK` and re-evaluates on
 *   every poll tick (`livenessIntervalMs`), deferring wakes while `runState` is
 *   `RUN_STATE_RUNNING` or `RUN_STATE_CANCELLING` (REQ-07, REQ-12).
 * - Coordinates with `gptqueue-agy-hook` via the shared `AgyDeliveryJournal`
 *   persisted BEFORE `agy agentapi send-message` (REQ-10, REQ-17).
 * - Exits cleanly and closes its GPTQueue session when `(lsPid, lsStart)`
 *   terminates, `GetConversation` returns `404` (1st attempt), or `401`/`403` /
 *   transport failures reach `maxConsecutiveFailures` (REQ-01, AC-5).
 */
import { closeSync, lstatSync } from "node:fs";
import { Redis } from "ioredis";
import { isNameHeld } from "../claude/mcp-record.js";
import { processAlive, readProcess } from "../claude/session-record.js";
import { SESSION_KEYS } from "../core/keys.js";
import { RedisClient } from "../mcp-server/redis-client.js";
import { upgradeLeaseClear } from "./cli-upgrade.js";
import {
  deriveConversationFallbackName,
  isValidGeneratedMailboxName,
  resolveAgyBinary,
  validateLoopbackAddress,
} from "./argv.js";
import {
  queryConversationState,
  sendAgyWakeMessage,
  type AgyRunState,
  type FetchLike,
  type GetConversationOutcome,
  type WakeSendParams,
  type WakeSendResult,
} from "./ls-client.js";
import {
  acquireAttachLock,
  conversationRecordPath,
  probeAgyInbox,
  readConversationRecord,
  readDeliveryJournal,
  removeOwnConversationRecord,
  writeDeliveryJournal,
  type AgyDeliveryJournal,
  type AgyInboxSnapshot,
  type AgyConversationRecord,
  type AgyNameOrigin,
} from "./state.js";

export type SentinelConfig = Readonly<{
  watchOwner?: AgyConversationRecord;
  runtimeDir: string;
  conversationId: string;
  lsAddress: string;
  sharedServer?: boolean;
  lsPid: number | null;
  lsStart: string | null;
  projectId: string;
  cwd: string;
  requestedMailbox: string;
  requestedOrigin: Exclude<AgyNameOrigin, "conversation_fallback">;
  forceFallback: boolean;
  shared: boolean;
  redisUrl: string;
  livenessIntervalMs?: number;
  lsCheckIntervalMs?: number;
  idleExitMs?: number;
  maxConsecutiveFailures?: number;
  initialSettleMs?: number;
  agyBin?: string;
}>;

export type SentinelStdinPayload = Readonly<{
  config: SentinelConfig;
  csrfToken: string;
}>;

export type SentinelHandshake =
  | Readonly<{
      ok: true;
      mailbox: string;
      session_id: string;
      name_origin: AgyNameOrigin;
      sentinel_pid: number;
      sentinel_start: string;
    }>
  | Readonly<{
      ok: false;
      code: string;
      message: string;
    }>;

export type LivenessDecision =
  | Readonly<{ kind: "exit"; reason: "conversation_gone" | "ls_auth_failed" | "ls_unreachable"; consecutiveFailures: number }>
  | Readonly<{ kind: "continue"; runState: AgyRunState | null; projectId: string; consecutiveFailures: number }>;

/** Pure liveness transition over `GetConversation` outcome and failure counter (REQ-01). */
export const decideLsLiveness = (
  outcome: GetConversationOutcome,
  priorFailures: number,
  maxConsecutiveFailures: number = 3,
): LivenessDecision => {
  switch (outcome.kind) {
    case "gone":
      return Object.freeze({ kind: "exit", reason: "conversation_gone", consecutiveFailures: priorFailures + 1 });
    case "auth_failed": {
      const next = priorFailures + 1;
      return next >= maxConsecutiveFailures
        ? Object.freeze({ kind: "exit", reason: "ls_auth_failed", consecutiveFailures: next })
        : Object.freeze({ kind: "continue", runState: null, projectId: "", consecutiveFailures: next });
    }
    case "unreachable": {
      const next = priorFailures + 1;
      return next >= maxConsecutiveFailures
        ? Object.freeze({ kind: "exit", reason: "ls_unreachable", consecutiveFailures: next })
        : Object.freeze({ kind: "continue", runState: null, projectId: "", consecutiveFailures: next });
    }
    case "ok":
      return Object.freeze({
        kind: "continue",
        runState: outcome.runState,
        projectId: outcome.projectId,
        consecutiveFailures: 0,
      });
    default: {
      const exhaustive: never = outcome;
      throw new Error(`Unhandled GetConversation outcome: ${JSON.stringify(exhaustive)}`);
    }
  }
};

export type SentinelWakeDecision =
  | Readonly<{ kind: "quiet" }>
  | Readonly<{ kind: "already_delivered" }>
  | Readonly<{ kind: "defer_busy" }>
  | Readonly<{ kind: "wake"; nextJournal: AgyDeliveryJournal }>;

/**
 * Pure wake decision over `(snapshot, journal, runState)` (REQ-07, REQ-10, REQ-12, REQ-17).
 * Never marks an event delivered while `runState !== "RUN_STATE_IDLE"`.
 */
export const decideSentinelWake = (
  snapshot: AgyInboxSnapshot,
  journal: AgyDeliveryJournal,
  runState: AgyRunState | null,
  nowIso: string = new Date().toISOString(),
): SentinelWakeDecision => {
  const hasUnclaimed = snapshot.wake_eligible > 0;
  const hasExpired = snapshot.expired_claims > 0;
  const hasExpiring = snapshot.expiring_claim_key !== null;

  if (!hasUnclaimed && !hasExpired && !hasExpiring) {
    return Object.freeze({ kind: "quiet" });
  }

  const newUnclaimed =
    hasUnclaimed &&
    (snapshot.latest_event_id === null || snapshot.latest_event_id !== journal.last_delivered_event_id);
  const newExpired = hasExpired && snapshot.expired_key !== journal.last_expired_key;
  const newExpiring = hasExpiring && snapshot.expiring_claim_key !== journal.last_expiring_claim_key;

  if (!newUnclaimed && !newExpired && !newExpiring) {
    return Object.freeze({ kind: "already_delivered" });
  }

  if (runState !== "RUN_STATE_IDLE") {
    return Object.freeze({ kind: "defer_busy" });
  }

  const nextJournal: AgyDeliveryJournal = Object.freeze({
    ...journal,
    last_delivered_event_id: hasUnclaimed
      ? snapshot.latest_event_id ?? `unclaimed:${snapshot.unclaimed}`
      : journal.last_delivered_event_id,
    last_delivered_expired_count: hasExpired ? snapshot.expired_claims : 0,
    last_expired_key: snapshot.expired_key ?? null,
    last_expiring_claim_key: hasExpiring ? snapshot.expiring_claim_key : null,
    updated_at: nowIso,
  });

  return Object.freeze({ kind: "wake", nextJournal });
};

export type SentinelDeps = Readonly<{
  alive?: (pid: number, start?: string) => boolean;
  fetchImpl?: FetchLike;
  sendWake?: (params: WakeSendParams) => Promise<WakeSendResult>;
}>;

const readAllStdin = async (maxBytes: number = 65_536): Promise<string> => {
  let out = "";
  for await (const chunk of process.stdin) {
    out += String(chunk);
    if (Buffer.byteLength(out) > maxBytes) throw new Error("Sentinel stdin payload exceeds size limit");
  }
  return out;
};

const emitHandshakeAndCloseStdout = (payload: SentinelHandshake): void => {
  try {
    process.stdout.write(`${JSON.stringify(payload)}\n`);
  } catch {
    // parent pipe closed
  }
  try {
    closeSync(1);
  } catch {
    // stdout fd already closed
  }
};

export type SentinelHandle = Readonly<{
  mailbox: string;
  sessionId: string;
  nameOrigin: AgyNameOrigin;
  stop: () => Promise<void>;
  closed: Promise<void>;
}>;

/**
 * Start a live sentinel instance in-process (used both by the `--daemon` CLI
 * and directly by deterministic integration tests with injected `deps`).
 */
export const startAgySentinel = async (
  payload: SentinelStdinPayload,
  deps: SentinelDeps = {},
  onReady?: (handshake: Extract<SentinelHandshake, { ok: true }>) => void,
): Promise<SentinelHandle> => {
  const { config, csrfToken } = payload;
  const registrationOnly = config.lsAddress === "" && csrfToken === "" &&
    config.lsPid !== null && config.lsStart !== null &&
    (deps.alive ?? processAlive)(config.lsPid, config.lsStart);
  const validatedLs = registrationOnly
    ? { ok: true as const, value: "" }
    : validateLoopbackAddress(config.lsAddress);
  if (!validatedLs.ok) {
    throw Object.assign(new Error(validatedLs.error), { code: "INVALID_LS_ADDRESS" });
  }
  if (!csrfToken && !registrationOnly) {
    throw Object.assign(new Error("Missing ANTIGRAVITY_CSRF_TOKEN"), { code: "MISSING_CSRF_TOKEN" });
  }

  const alive = deps.alive ?? processAlive;
  const sendWake = deps.sendWake ?? sendAgyWakeMessage;
  const agyBin = config.agyBin ?? resolveAgyBinary(process.env);
  const pollMs = Math.max(100, config.livenessIntervalMs ?? 1_500);
  const maxFailures = Math.max(1, config.maxConsecutiveFailures ?? 3);

  const client = new RedisClient(null, config.redisUrl);
  // ID-5: a restarted sentinel for the same conversation proves the same
  // runtime; the conversation's MCP clients borrow its session and inherit it.
  client.setRuntimeContinuity({ client: "agy", runtimeId: config.conversationId, workingDirectory: config.cwd });
  const streamClient = new Redis(config.redisUrl, {
    maxRetriesPerRequest: 1,
    connectTimeout: 2_000,
    retryStrategy: (n) => Math.min(n * 200, 1_000),
  });
  streamClient.on("error", () => undefined);

  let mailbox = config.requestedMailbox;
  let sessionId = "";
  let nameOrigin: AgyNameOrigin = config.requestedOrigin;

  try {
    if (config.watchOwner) {
      const owner = config.watchOwner;
      if (owner.conversation_id !== config.conversationId || owner.mailbox !== mailbox || owner.ls_address ||
          owner.ls_pid !== config.lsPid || owner.ls_start !== config.lsStart ||
          !alive(owner.sentinel_pid, owner.sentinel_start) ||
          !await upgradeLeaseClear(client.adapterConnection, owner)) throw new Error("Registration changed");
      sessionId = owner.session_id;
      nameOrigin = owner.name_origin;
    } else if (config.forceFallback && config.requestedOrigin !== "explicit" && !config.shared) {
      const fallback = deriveConversationFallbackName(config.cwd, config.conversationId);
      if (!isValidGeneratedMailboxName(fallback)) {
        throw new Error(`Invalid generated fallback mailbox '${fallback}'`);
      }
      const reg = await client.register(
        "both",
        fallback,
        `agy interactive session in ${config.cwd}`,
        interactiveMetadata("agy", config.cwd, fallback),
        { shared: false, provisional: false },
      );
      mailbox = reg.name;
      sessionId = reg.session_id;
      nameOrigin = "conversation_fallback";
    } else {
      try {
        const reg = await client.register(
          "both",
          config.requestedMailbox,
          `agy interactive session in ${config.cwd}`,
          interactiveMetadata("agy", config.cwd, config.requestedMailbox),
          { shared: config.shared, provisional: false },
        );
        mailbox = reg.name;
        sessionId = reg.session_id;
      } catch (error) {
        if (!isNameHeld(error) || config.requestedOrigin === "explicit" || config.shared) {
          throw error;
        }
        const fallback = deriveConversationFallbackName(config.cwd, config.conversationId);
        if (!isValidGeneratedMailboxName(fallback)) {
          throw new Error(`Invalid generated fallback mailbox '${fallback}'`);
        }
        const reg = await client.register(
          "both",
          fallback,
          `agy interactive session in ${config.cwd}`,
          interactiveMetadata("agy", config.cwd, fallback),
          { shared: false, provisional: false },
        );
        mailbox = reg.name;
        sessionId = reg.session_id;
        nameOrigin = "conversation_fallback";
      }
    }
  } catch (error) {
    streamClient.disconnect();
    await client.shutdown().catch(() => undefined);
    throw error;
  }

  // Keep session lease and heartbeat actively refreshed while sentinel lives.
  if (!config.watchOwner) client.sessions.startLeaseRefresh(sessionId);

  const selfStart = readProcess(process.pid)?.start ?? "0";
  onReady?.({
    ok: true,
    mailbox,
    session_id: sessionId,
    name_origin: nameOrigin,
    sentinel_pid: process.pid,
    sentinel_start: selfStart,
  });

  let projectId = config.projectId || "";
  let consecutiveFailures = 0;
  let shuttingDown = false;
  let evaluating = false;
  let resolveClosed!: () => void;
  const closed = new Promise<void>((r) => {
    resolveClosed = r;
  });

  let shutdownPromise: Promise<void> | null = null;
  const shutdown = (): Promise<void> => {
    if (shutdownPromise !== null) return shutdownPromise;
    shuttingDown = true;
    shutdownPromise = (async () => {
      clearInterval(livenessTimer);
      try {
        streamClient.disconnect();
      } catch {
        // already closed
      }
      if (!config.watchOwner) removeOwnConversationRecord(config.runtimeDir, config.conversationId, process.pid, selfStart);
      if (client.registered) {
        await Promise.race([
          client.closeCurrentSession().catch(() => undefined),
          new Promise<void>((r) => setTimeout(r, 1_500).unref()),
        ]);
      }
      await Promise.race([
        client.shutdown().catch(() => undefined),
        new Promise<void>((r) => setTimeout(r, 1_000).unref()),
      ]);
      resolveClosed();
    })();
    return shutdownPromise;
  };

  const checkLsProcessAlive = (): boolean => {
    if (config.watchOwner && !alive(config.watchOwner.sentinel_pid, config.watchOwner.sentinel_start)) return false;
    if (config.lsPid !== null && config.lsStart !== null) {
      return alive(config.lsPid, config.lsStart);
    }
    return true;
  };

  const hasWork = (s: AgyInboxSnapshot) => s.wake_eligible > 0 || s.claimed_by_session > 0 ||
    s.claimed_by_others > 0 || s.expired_claims > 0 || s.expiring_claim_key !== null;

  const evaluateOnce = async (): Promise<void> => {
    if (shuttingDown || evaluating) return;
    evaluating = true;
    try {
      if (!checkLsProcessAlive()) {
        await shutdown();
        return;
      }
      if (registrationOnly) return;
      const probed = await probeAgyInbox(client.adapterConnection, mailbox, sessionId);
      if (!probed.ok) return;

      const journal = readDeliveryJournal(config.runtimeDir, config.conversationId, mailbox);
      // Fast pre-check before hitting LS HTTP if nothing new is actionable:
      const hasPending = hasWork(probed.snapshot);
      if (hasPending) {
        lastActivityMs = Date.now();
      }
      const precheck = decideSentinelWake(probed.snapshot, journal, "RUN_STATE_IDLE");
      const checkIdleExit = idleExitMs > 0 && (config.lsPid === null || config.lsStart === null) &&
        !hasPending && Date.now() - lastActivityMs >= idleExitMs;
      if (precheck.kind !== "wake" && !checkIdleExit) return;

      const lsOutcome = await queryConversationState(validatedLs.value, csrfToken, config.conversationId, {
        fetchImpl: deps.fetchImpl,
      });
      if (!await recordState(lsOutcome)) return;
      const liveness = decideLsLiveness(lsOutcome, consecutiveFailures, maxFailures);
      consecutiveFailures = liveness.consecutiveFailures;
      if (liveness.kind === "exit") {
        await shutdown();
        return;
      }
      if (!projectId && liveness.projectId) {
        projectId = liveness.projectId;
      }

      // Re-read journal & snapshot right at idle boundary to coordinate with Stop hook (REQ-12, REQ-17).
      const freshProbed = await probeAgyInbox(client.adapterConnection, mailbox, sessionId);
      if (!freshProbed.ok) return;
      if (checkIdleExit) {
        if (liveness.runState === "RUN_STATE_IDLE" && !hasWork(freshProbed.snapshot)) {
          await shutdown();
          return;
        }
        lastActivityMs = Date.now();
      }
      const lock = await acquireAttachLock(config.runtimeDir, config.conversationId, { timeoutMs: 0 }).catch(() => null);
      if (!lock) return; // A Stop or attachment is in flight. Recheck next tick.
      let freshJournal: AgyDeliveryJournal;
      let reserved: AgyDeliveryJournal;
      try {
        if (config.watchOwner) {
          const current = readConversationRecord(config.runtimeDir, config.conversationId);
          if (current?.wake_pid !== process.pid || current.wake_start !== selfStart ||
              current.session_id !== sessionId || !await upgradeLeaseClear(client.adapterConnection, config.watchOwner, false)) {
            await shutdown();
            return;
          }
        }
        freshJournal = readDeliveryJournal(config.runtimeDir, config.conversationId, mailbox);
        const decision = decideSentinelWake(freshProbed.snapshot, freshJournal, liveness.runState);
        if (decision.kind !== "wake" || shuttingDown) return;
        reserved = decision.nextJournal;
        if (!writeDeliveryJournal(config.runtimeDir, reserved)) return;
      } finally {
        lock.release();
      }

      lastActivityMs = Date.now();
      const sent = await sendWake({
        agyBin,
        lsAddress: validatedLs.value,
        csrfToken,
        projectId,
        conversationId: config.conversationId,
        mailbox,
        sessionId,
        snapshot: freshProbed.snapshot,
      });
      if (!sent.ok) {
        // Never undo another delivery that completed while the CLI was running.
        const retry = await acquireAttachLock(config.runtimeDir, config.conversationId, { timeoutMs: 500 });
        try {
          const current = readDeliveryJournal(config.runtimeDir, config.conversationId, mailbox);
          if (JSON.stringify(current) === JSON.stringify(reserved)) writeDeliveryJournal(config.runtimeDir, freshJournal);
        } finally {
          retry.release();
        }
      }
    } finally {
      evaluating = false;
    }
  };

  const reg = registrationOnly ? null : await client.adapterConnection.hget("gptq:registry", mailbox);
  const registeredAt = reg && JSON.parse(reg).registered_at;
  const recordState = async (state: GetConversationOutcome) => {
    if (!registeredAt) return false;
    return publishRoute(client.adapterConnection, mailbox, registeredAt,
      state.kind !== "ok" ? "disconnected" : state.archived ? "archived" : "agy", undefined, state.kind === "ok" && state.archived === false);
  };
  const lsCheckMs = Math.max(
    pollMs,
    config.lsCheckIntervalMs ?? (config.lsPid === null || config.lsStart === null ? 30_000 : pollMs),
  );
  const idleExitMs = config.idleExitMs !== undefined && config.idleExitMs > 0 ? config.idleExitMs : 0;
  // A shared server can outlive every terminal. Without a language-server
  // endpoint, only lifecycle hooks can confirm that this conversation is active.
  const sharedIdleMs = registrationOnly && config.sharedServer ? idleExitMs || 30 * 60_000 : 0;
  let lastActivityMs = Date.now();
  let lastLsCheckMs = 0;

  const livenessTimer = setInterval(() => {
    void (async () => {
      if (shuttingDown) return;
      if (!checkLsProcessAlive()) {
        await shutdown();
        return;
      }
      const now = Date.now();
      if (sharedIdleMs && now - lastActivityMs >= sharedIdleMs) {
        // Never queue expiry behind an active hook. The next tick retries.
        const lock = await acquireAttachLock(config.runtimeDir, config.conversationId,
          { timeoutMs: 0 }).catch(() => null);
        if (!lock) return;
        try {
          if (shuttingDown) return;
          const path = conversationRecordPath(config.runtimeDir, config.conversationId);
          const record = lstatSync(path, { throwIfNoEntry: false });
          if (record?.isFile()) lastActivityMs = Math.max(lastActivityMs, record.mtimeMs);
          if (Date.now() - lastActivityMs >= sharedIdleMs) {
            await shutdown();
            return;
          }
        } catch {
          // A transient filesystem error is not proof of inactivity.
        } finally {
          lock.release();
        }
      }
      if (registrationOnly || (lsCheckMs > pollMs && now - lastLsCheckMs < lsCheckMs)) {
        return;
      }
      lastLsCheckMs = now;
      const outcome = await queryConversationState(validatedLs.value, csrfToken, config.conversationId, {
        fetchImpl: deps.fetchImpl,
      });
      // A sticky archive may reject publication. Still run the liveness
      // policy so a vanished runtime cannot leave its sentinel behind.
      await recordState(outcome).catch(() => false);
      const decision = decideLsLiveness(outcome, consecutiveFailures, maxFailures);
      consecutiveFailures = decision.consecutiveFailures;
      if (decision.kind === "exit") {
        await shutdown();
        return;
      }
      if (!projectId && decision.projectId) {
        projectId = decision.projectId;
      }
      if (decision.runState === "RUN_STATE_IDLE") {
        await evaluateOnce();
      }
    })();
  }, pollMs);
  livenessTimer.unref?.();

  // Background Redis stream watch loop
  void (async () => {
    const settleMs = config.initialSettleMs ?? 400;
    if (settleMs > 0) {
      await new Promise<void>((r) => setTimeout(r, settleMs));
    }
    let after: string | null = null;
    while (!shuttingDown) {
      if (!checkLsProcessAlive()) {
        await shutdown();
        break;
      }
      await evaluateOnce();
      if (shuttingDown) break;
      try {
        after ??=
          (await streamClient.xrevrange(SESSION_KEYS.inboxEvents(mailbox), "+", "-", "COUNT", 1))[0]?.[0] ?? "0-0";
        const events = (await streamClient.xread(
          "BLOCK",
          pollMs,
          "STREAMS",
          SESSION_KEYS.inboxEvents(mailbox),
          after,
        )) as [string, [string, string[]][]][] | null;
        after = events?.[0]?.[1]?.at(-1)?.[0] ?? after;
      } catch {
        if (!shuttingDown) {
          await new Promise<void>((r) => setTimeout(r, Math.min(500, pollMs)));
        }
      }
    }
  })();

  return Object.freeze({
    mailbox,
    sessionId,
    nameOrigin,
    stop: shutdown,
    closed,
  });
};

export const runAgySentinelDaemon = async (): Promise<void> => {
  let raw = "";
  try {
    raw = await readAllStdin();
  } catch (error) {
    emitHandshakeAndCloseStdout({
      ok: false,
      code: "STDIN_READ_FAILED",
      message: error instanceof Error ? error.message : String(error),
    });
    process.exit(1);
  }

  let parsed: SentinelStdinPayload;
  try {
    parsed = JSON.parse(raw) as SentinelStdinPayload;
  } catch {
    emitHandshakeAndCloseStdout({
      ok: false,
      code: "INVALID_DAEMON_CONFIG",
      message: "Failed to parse sentinel daemon stdin JSON",
    });
    process.exit(1);
  }

  try {
    const handle = await startAgySentinel(parsed, {}, (handshake) => {
      emitHandshakeAndCloseStdout(handshake);
    });
    const onSignal = () => {
      void handle.stop().finally(() => process.exit(0));
    };
    process.once("SIGTERM", onSignal);
    process.once("SIGINT", onSignal);
    await handle.closed;
    process.exit(0);
  } catch (error) {
    const code = String((error as { code?: unknown })?.code ?? "SENTINEL_STARTUP_FAILED");
    emitHandshakeAndCloseStdout({
      ok: false,
      code,
      message: error instanceof Error ? error.message : String(error),
    });
    process.exit(1);
  }
};
