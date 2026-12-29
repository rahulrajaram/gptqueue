/**
 * Synchronous, non-blocking attachment CLI (`bin/gptqueue-agy-attach`) for
 * Antigravity CLI (`agy`) conversations.
 *
 * - Acquires a per-conversation exclusive lock (`acquireAttachLock`, REQ-06) so
 *   concurrent invocations never register duplicate fallback mailboxes or
 *   overwrite a live owner's record.
 * - Spawns a detached sentinel (`--daemon`), transfers `{ config, csrfToken }`
 *   over stdin, awaits the single-line JSON readiness handshake on stdout
 *   (event-driven, zero `setTimeout` polling loops, REQ-03), writes
 *   `conv-<conversationId>.json` (`0600`, no CSRF token), and exits `0`
 *   synchronously so `0` background `/tasks` remain open in AGY.
 */
import { setTimeout as delay } from "node:timers/promises";
import { spawn } from "node:child_process";
import { readFileSync } from "node:fs";
import { resolve } from "node:path";
import { matchNamesFile } from "../claude/agent-name.js";
import { probeClient } from "../claude/inbox-probe.js";
import { checkResolvedRedisUrl } from "../core/redis-url.js";
import { processAlive } from "../claude/session-record.js";
import { matchesCliPin, upgradeLeaseClear } from "./cli-upgrade.js";
import { queryConversationState } from "./ls-client.js";
import {
  agyNamesFile,
  deriveDefaultAgyName,
  findAgyLanguageServerAncestor,
  isValidFixedMailboxName,
  resolveAgyBinary,
  validateLoopbackAddress,
} from "./argv.js";
import { runAgySentinelDaemon, type SentinelHandshake, type SentinelStdinPayload } from "./sentinel.js";
import {
  acquireAttachLock,
  ensureAgyRuntimeDir,
  isConversationRecordLive,
  listLiveConversationRecords,
  probeAgyInbox,
  readConversationRecord,
  safeConversationKey,
  writeConversationRecord,
  type AgyConversationRecord,
  type AgyNameOrigin,
} from "./state.js";

export type ParsedAttachArgs =
  | Readonly<{ kind: "daemon" }>
  | Readonly<{ kind: "help" }>
  | Readonly<{ kind: "detach"; conversationId: string | null }>
  | Readonly<{ kind: "attach"; explicitName: string | null; redisUrl: string | null }>
  | Readonly<{ kind: "error"; message: string }>;

export const parseAttachArgs = (argv: readonly string[]): ParsedAttachArgs => {
  if (argv.includes("--detach")) {
    const rest = argv.filter((token) => token !== "--detach");
    const index = rest.indexOf("--conversation");
    const conversationId = index < 0 ? null : rest[index + 1];
    if (index >= 0) rest.splice(index, 2);
    if (argv.length !== rest.length + (index < 0 ? 1 : 3) ||
        (index >= 0 && (!conversationId || conversationId.startsWith("-"))) ||
        !(rest.length === 0 || (rest.length === 1 && rest[0] === "--client=agy") ||
          (rest.length === 2 && rest[0] === "--client" && rest[1] === "agy"))) {
      return Object.freeze({ kind: "error", message: "Expected --detach [--conversation <id>] [--client=agy]" });
    }
    return Object.freeze({ kind: "detach", conversationId: conversationId ?? null });
  }
  if (argv.includes("--daemon")) return Object.freeze({ kind: "daemon" });
  if (argv.includes("--help") || argv.includes("-h")) return Object.freeze({ kind: "help" });

  let explicitName: string | null = null;
  let redisUrl: string | null = null;

  for (let i = 0; i < argv.length; i += 1) {
    const token = argv[i] ?? "";
    if (token === "--client") {
      const val = argv[i + 1];
      if (val !== "agy") {
        return Object.freeze({ kind: "error", message: "--client for gptqueue-agy-attach must be agy" });
      }
      i += 1;
    } else if (token.startsWith("--client=")) {
      const val = token.slice("--client=".length);
      if (val !== "agy") {
        return Object.freeze({ kind: "error", message: "--client for gptqueue-agy-attach must be agy" });
      }
    } else if (token === "--name") {
      const val = argv[i + 1];
      if (!val || val.startsWith("-")) {
        return Object.freeze({ kind: "error", message: "--name requires a mailbox name" });
      }
      explicitName = val;
      i += 1;
    } else if (token.startsWith("--name=")) {
      explicitName = token.slice("--name=".length);
    } else if (token === "--redis-url") {
      const val = argv[i + 1];
      if (!val || val.startsWith("-")) {
        return Object.freeze({ kind: "error", message: "--redis-url requires a Redis URL" });
      }
      redisUrl = val;
      i += 1;
    } else if (token.startsWith("--redis-url=")) {
      // An explicitly empty value must not silently fall back to REDIS_URL or the default.
      const val = token.slice("--redis-url=".length);
      if (val === "") {
        return Object.freeze({ kind: "error", message: "--redis-url requires a Redis URL" });
      }
      redisUrl = val;
    } else {
      return Object.freeze({ kind: "error", message: `Unknown option '${token}'` });
    }
  }
  return Object.freeze({ kind: "attach", explicitName, redisUrl });
};

export type ResolvedMailboxTarget =
  | Readonly<{
      ok: true;
      mailbox: string;
      origin: Exclude<AgyNameOrigin, "conversation_fallback">;
    }>
  | Readonly<{ ok: false; error: string }>;

export const resolveRequestedMailbox = (
  cwd: string,
  explicitArg: string | null,
  env: NodeJS.ProcessEnv = process.env,
  deps: Readonly<{
    readNames?: (path: string) => string;
    topResolver?: (dir: string) => string;
  }> = {},
): ResolvedMailboxTarget => {
  const explicit = explicitArg ?? (env.GPTQ_AGENT_NAME ? env.GPTQ_AGENT_NAME : null);
  if (explicit !== null && explicit !== "") {
    if (!isValidFixedMailboxName(explicit)) {
      return Object.freeze({
        ok: false,
        error: `Mailbox name '${explicit}' is invalid, reserved, or uses the generated 'gptqueue-shell-' prefix`,
      });
    }
    return Object.freeze({ ok: true, mailbox: explicit, origin: "explicit" });
  }

  try {
    const readNames = deps.readNames ?? ((p: string) => readFileSync(p, "utf8"));
    const mapped = matchNamesFile(resolve(cwd), readNames(agyNamesFile(env)));
    if (mapped !== null && isValidFixedMailboxName(mapped)) {
      return Object.freeze({ ok: true, mailbox: mapped, origin: "names_file" });
    }
  } catch {
    // names file absent or unreadable
  }

  const derived = deriveDefaultAgyName(cwd, deps.topResolver);
  if (!isValidFixedMailboxName(derived)) {
    return Object.freeze({ ok: false, error: `Derived mailbox name '${derived}' is invalid` });
  }
  return Object.freeze({ ok: true, mailbox: derived, origin: "default" });
};

const spawnDetachedSentinel = async (
  scriptPath: string,
  stdinPayload: SentinelStdinPayload,
  env: NodeJS.ProcessEnv,
  timeoutMs: number = 8_000,
): Promise<SentinelHandshake> =>
  new Promise<SentinelHandshake>((resolveHandshake, rejectHandshake) => {
    const cleanEnv = { ...env };
    delete cleanEnv.ANTIGRAVITY_CSRF_TOKEN;
    delete cleanEnv.GPTQ_AGY_DAEMON_CSRF;
    delete cleanEnv.GPTQ_AGY_DAEMON_CFG;

    const child = spawn(process.execPath, [scriptPath, "--daemon"], {
      detached: true,
      stdio: ["pipe", "pipe", "ignore"],
      env: cleanEnv,
    });

    let settled = false;
    let buffer = "";
    const finish = (fn: () => void) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      try {
        child.stdout?.destroy();
      } catch {
        // ignore
      }
      child.unref();
      fn();
    };

    const timer = setTimeout(() => {
      try {
        child.kill("SIGTERM");
      } catch {
        // ignore
      }
      finish(() => rejectHandshake(new Error("Timed out awaiting AGY sentinel registration handshake")));
    }, timeoutMs);

    child.stdout?.on("data", (chunk: Buffer) => {
      buffer += chunk.toString("utf8");
      const newlineIdx = buffer.indexOf("\n");
      if (newlineIdx < 0) return;
      const line = buffer.slice(0, newlineIdx).trim();
      finish(() => {
        try {
          resolveHandshake(JSON.parse(line) as SentinelHandshake);
        } catch {
          rejectHandshake(new Error("Invalid handshake JSON from AGY sentinel"));
        }
      });
    });

    child.once("error", (error) => {
      finish(() => rejectHandshake(error));
    });

    child.once("exit", (code, signal) => {
      finish(() =>
        rejectHandshake(new Error(`AGY sentinel exited prematurely (${String(code ?? signal)}) before handshake`)),
      );
    });

    child.stdin?.on("error", () => undefined);
    child.stdin?.end(`${JSON.stringify(stdinPayload)}\n`);
  });

const probeQuickSummary = async (redisUrl: string, mailbox: string, sessionId: string) => {
  const redis = probeClient(redisUrl, { commandTimeoutMs: 2_000 });
  try {
    const res = await probeAgyInbox(redis, mailbox, sessionId);
    return res.ok
      ? {
          unclaimed: res.snapshot.unclaimed,
          claimed_by_session: res.snapshot.claimed_by_session,
          expired_claims: res.snapshot.expired_claims,
          messages: res.snapshot.previews,
        }
      : { unclaimed: 0, claimed_by_session: 0, expired_claims: 0, messages: [] };
  } finally {
    redis.disconnect();
  }
};

// Keep the attach lock until the old owner has finished releasing its lease.
const stopSentinel = async (record: AgyConversationRecord, deadline = Date.now() + 3_000): Promise<boolean> => {
  const alive = () => processAlive(record.sentinel_pid, record.sentinel_start);
  if (!alive()) return true;
  if (Date.now() >= deadline) return false;
  try { process.kill(record.sentinel_pid, "SIGTERM"); }
  catch { return !alive(); }
  while (alive()) {
    const remaining = deadline - Date.now();
    if (remaining <= 0) return false;
    await delay(Math.min(25, remaining));
  }
  return true;
};

const stopping = { stdout: "", stderr: '{"status":"error","code":"SENTINEL_STILL_RUNNING"}\n', exitCode: 1 };

export const ATTACH_USAGE =
  "Usage: gptqueue-agy-attach [--name <mailbox>] [--redis-url <redis://host:port/db>] | --detach [--conversation <id>]";

export const runAgyAttachCli = async (
  argv: readonly string[] = process.argv.slice(2),
  scriptPath: string = resolve(process.argv[1] ?? "."),
  env: NodeJS.ProcessEnv = process.env,
  cwd: string = resolve(process.cwd()),
  hookDeadline?: number,
): Promise<{ stdout: string; stderr: string; exitCode: number }> => {
  const parsed = parseAttachArgs(argv);
  if (parsed.kind === "daemon") {
    await runAgySentinelDaemon();
    return { stdout: "", stderr: "", exitCode: 0 };
  }
  if (parsed.kind === "help") {
    return { stdout: `${ATTACH_USAGE}\n`, stderr: "", exitCode: 0 };
  }
  if (parsed.kind === "detach") {
    const targetConv = parsed.conversationId ?? env.ANTIGRAVITY_CONVERSATION_ID ?? "";
    if (safeConversationKey(targetConv) === null) {
      return {
        stdout: "",
        stderr: `${JSON.stringify({ status: "error", code: "MISSING_CONVERSATION_ID", message: "Missing or invalid conversation ID for --detach." })}\n`,
        exitCode: 1,
      };
    }
    const runtimeDir = ensureAgyRuntimeDir(env);
    const lock = await acquireAttachLock(runtimeDir, targetConv).catch(() => null);
    if (!lock) {
      return { stdout: "", stderr: '{"status":"error","code":"ATTACH_LOCK_UNAVAILABLE"}\n', exitCode: 1 };
    }
    try {
      const existing = readConversationRecord(runtimeDir, targetConv);
      // Detach owns the sentinel even if its language server exited first.
      if (!existing || !processAlive(existing.sentinel_pid, existing.sentinel_start)) {
        return {
          stdout: `${JSON.stringify({ status: "not_attached", conversation_id: targetConv })}\n`,
          stderr: "",
          exitCode: 0,
        };
      }
      if (!await stopSentinel(existing)) return stopping;
      return {
        stdout: `${JSON.stringify({ status: "detached", conversation_id: targetConv, mailbox: existing.mailbox, sentinel_pid: existing.sentinel_pid })}\n`,
        stderr: "",
        exitCode: 0,
      };
    } finally {
      lock.release();
    }
  }
  if (parsed.kind === "error") {
    return {
      stdout: "",
      stderr: `${JSON.stringify({ status: "error", code: "INVALID_ARGS", message: parsed.message })}\n`,
      exitCode: 2,
    };
  }

  const conversationId = env.ANTIGRAVITY_CONVERSATION_ID ?? "";
  if (safeConversationKey(conversationId) === null) {
    return {
      stdout: "",
      stderr: `${JSON.stringify({
        status: "error",
        code: "MISSING_CONVERSATION_ID",
        message: "Missing or invalid ANTIGRAVITY_CONVERSATION_ID (run inside an agy conversation tool shell).",
      })}\n`,
      exitCode: 1,
    };
  }

  const lsPin = findAgyLanguageServerAncestor(process.pid, env);
  // Some lifecycle hosts omit the tool shell's LS environment. A pinned
  // interactive owner can still hold the lease and service Stop probes.
  const registrationOnly = hookDeadline !== undefined && lsPin !== null &&
    !env.ANTIGRAVITY_LS_ADDRESS && !env.ANTIGRAVITY_CSRF_TOKEN;
  const validatedLs = registrationOnly
    ? { ok: true as const, value: "" }
    : validateLoopbackAddress(env.ANTIGRAVITY_LS_ADDRESS);
  if (!validatedLs.ok) {
    return {
      stdout: "",
      stderr: `${JSON.stringify({
        status: "error",
        code: "INVALID_LS_ADDRESS",
        message: validatedLs.error,
      })}\n`,
      exitCode: 1,
    };
  }

  const csrfToken = env.ANTIGRAVITY_CSRF_TOKEN ?? "";
  if (!csrfToken && !registrationOnly) {
    return {
      stdout: "",
      stderr: `${JSON.stringify({
        status: "error",
        code: "MISSING_CSRF_TOKEN",
        message: "Missing ANTIGRAVITY_CSRF_TOKEN (run inside an agy conversation tool shell).",
      })}\n`,
      exitCode: 1,
    };
  }

  const target = resolveRequestedMailbox(cwd, parsed.explicitName, env);
  if (!target.ok) {
    return {
      stdout: "",
      stderr: `${JSON.stringify({
        status: "error",
        code: "INVALID_MAILBOX_NAME",
        message: target.error,
      })}\n`,
      exitCode: 1,
    };
  }

  const resolvedUrl = checkResolvedRedisUrl(parsed.redisUrl, env, "redis://127.0.0.1:6379/0");
  if (!resolvedUrl.ok) {
    return { stdout: "", stderr: `${JSON.stringify({ status: "error", code: "INVALID_REDIS_URL", message: resolvedUrl.reason })}\n`, exitCode: 2 };
  }
  const redisUrl = resolvedUrl.url;
  const runtimeDir = ensureAgyRuntimeDir(env);
  const lockBudget = Math.min(3_000, (hookDeadline ?? Infinity) - Date.now());
  if (lockBudget <= 0) return { stdout: "", stderr: "", exitCode: 1 };
  const lock = await acquireAttachLock(runtimeDir, conversationId, { timeoutMs: lockBudget });

  try {
    const existing = readConversationRecord(runtimeDir, conversationId);
    const pins = env.GPTQ_AGY_UPGRADE_PINS;
    if (pins) {
      const refused = { stdout: "", stderr: '{"status":"error","code":"UPGRADE_REFUSED"}\n', exitCode: 1 };
      if (hookDeadline !== undefined || parsed.explicitName || parsed.redisUrl || !csrfToken || !lsPin ||
          !isConversationRecordLive(existing, processAlive) || existing.conversation_id !== conversationId ||
          lsPin.pid !== existing.ls_pid || lsPin.startTicks !== existing.ls_start ||
          !matchesCliPin(existing, pins) || existing.cwd !== cwd || env.GPTQ_AGENT_SHARED === "1") return refused;
      const status = await queryConversationState(validatedLs.value, csrfToken, conversationId);
      if (status.kind !== "ok" || !status.runState) return refused;
      const redis = probeClient(redisUrl, { commandTimeoutMs: 1500 });
      try {
        if (!await upgradeLeaseClear(redis, existing) || !matchesCliPin(existing, pins)) return refused;
      } finally { redis.disconnect(); }
    }
    if (isConversationRecordLive(existing, processAlive)) {
      // Reuse the live sentinel when no conflicting explicit --name was requested,
      // AND its LS address still matches the current LS (REQ-01, REQ-06).
      const explicitMismatch = parsed.explicitName !== null && existing.mailbox !== parsed.explicitName;
      const lsChanged = existing.ls_address !== validatedLs.value;
      if (hookDeadline !== undefined && !explicitMismatch && (!lsChanged || registrationOnly)) {
        return { stdout: "", stderr: "", exitCode: 0 };
      }
      if (!explicitMismatch && !lsChanged) {
        const summary = await probeQuickSummary(redisUrl, existing.mailbox, existing.session_id);
        return {
          stdout: `${JSON.stringify(
            {
              status: "already_connected",
              conversation_id: conversationId,
              mailbox: existing.mailbox,
              session_id: existing.session_id,
              name_origin: existing.name_origin,
              sentinel_pid: existing.sentinel_pid,
              ...summary,
            },
            null,
            2,
          )}\n`,
          stderr: "",
          exitCode: 0,
        };
      }
      // Tear down replaced sentinel on LS restart or explicit rename before spawning fresh one.
      // Reserve time for a fresh handshake before interrupting a live owner.
      // A late hook leaves replacement to the next lifecycle event.
      const stopDeadline = hookDeadline === undefined ? undefined : hookDeadline - 1_000;
      if (stopDeadline !== undefined && stopDeadline - Date.now() < 500) {
        return { stdout: "", stderr: "", exitCode: 1 };
      }
      if (!pins && !await stopSentinel(existing, stopDeadline)) return stopping;
    }

    const shared = target.origin !== "default" && env.GPTQ_AGENT_SHARED === "1";
    const otherLive = listLiveConversationRecords(runtimeDir, processAlive).filter(
      (r) => r.conversation_id !== conversationId,
    );
    const upgrade = pins ? existing : null;
    const heldByOtherConversation = otherLive.some((r) => r.mailbox === target.mailbox);
    // A fork may inherit the launcher's fixed role. Only an automatic
    // hook with a known live sibling may fall back from an inherited name.
    // Direct --name requests and unrelated name collisions still fail.
    const inheritedRole = hookDeadline !== undefined && !parsed.explicitName && !shared &&
      target.origin === "explicit" && otherLive.some(r => r.mailbox === target.mailbox && r.cwd === cwd);
    const pollMs = Number(env.GPTQ_AGY_POLL_MS);

    const remaining = hookDeadline === undefined ? undefined : hookDeadline - Date.now() - 100;
    if (remaining !== undefined && remaining <= 0) return { stdout: "", stderr: "", exitCode: 1 };
    const handshake = await spawnDetachedSentinel(
      scriptPath,
      {
        config: {
          runtimeDir,
          conversationId,
          lsAddress: validatedLs.value,
          sharedServer: lsPin?.sharedServer,
          lsPid: lsPin?.pid ?? null,
          lsStart: lsPin?.startTicks ?? null,
          projectId: env.ANTIGRAVITY_PROJECT_ID ?? "",
          cwd,
          requestedMailbox: upgrade?.mailbox ?? target.mailbox,
          watchOwner: upgrade ?? undefined,
          requestedOrigin: upgrade ? "explicit" : inheritedRole ? "default" : target.origin,
          forceFallback: !upgrade && !shared && (target.origin === "default" ||
            (heldByOtherConversation && (target.origin === "names_file" || inheritedRole))),
          shared,
          redisUrl,
          livenessIntervalMs: Number.isFinite(pollMs) && pollMs >= 100 ? pollMs : 1_500,
          lsCheckIntervalMs:
            env.GPTQ_AGY_LS_CHECK_MS?.trim() && Number(env.GPTQ_AGY_LS_CHECK_MS) > 0 && Number.isFinite(Number(env.GPTQ_AGY_LS_CHECK_MS))
              ? Number(env.GPTQ_AGY_LS_CHECK_MS)
              : undefined,
          idleExitMs:
            env.GPTQ_AGY_IDLE_EXIT_MS !== undefined && Number.isFinite(Number(env.GPTQ_AGY_IDLE_EXIT_MS))
              ? Number(env.GPTQ_AGY_IDLE_EXIT_MS)
              : undefined,
          initialSettleMs: env.GPTQ_AGY_SETTLE_MS !== undefined ? Number(env.GPTQ_AGY_SETTLE_MS) : 400,
          agyBin: resolveAgyBinary(env),
        },
        csrfToken,
      },
      env,
      remaining,
    );

    if (!handshake.ok) {
      return {
        stdout: "",
        stderr: `${JSON.stringify({
          status: "error",
          code: handshake.code,
          message: handshake.message,
        })}\n`,
        exitCode: 1,
      };
    }

    const record: AgyConversationRecord = Object.freeze({
      version: 1,
      conversation_id: conversationId,
      mailbox: handshake.mailbox,
      session_id: handshake.session_id,
      name_origin: handshake.name_origin,
      sentinel_pid: handshake.sentinel_pid,
      sentinel_start: handshake.sentinel_start,
      ls_pid: lsPin?.pid ?? null,
      ls_start: lsPin?.startTicks ?? null,
      ls_address: validatedLs.value,
      cwd,
      started_at: new Date().toISOString(),
      ...(upgrade ? { ...upgrade, ls_address: validatedLs.value, wake_pid: handshake.sentinel_pid,
        wake_start: handshake.sentinel_start } : {}),
    });
    if (!writeConversationRecord(runtimeDir, record)) {
      try {
        process.kill(handshake.sentinel_pid, "SIGTERM");
      } catch {
        // ignore
      }
      return {
        stdout: "",
        stderr: `${JSON.stringify({
          status: "error",
          code: "RECORD_WRITE_FAILED",
          message: "Failed to persist conversation sentinel record safely",
        })}\n`,
        exitCode: 1,
      };
    }

    if (hookDeadline !== undefined) return { stdout: "", stderr: "", exitCode: 0 };
    const summary = await probeQuickSummary(redisUrl, handshake.mailbox, handshake.session_id);
    return {
      stdout: `${JSON.stringify(
        {
          status: "connected",
          conversation_id: conversationId,
          mailbox: handshake.mailbox,
          session_id: handshake.session_id,
          name_origin: handshake.name_origin,
          sentinel_pid: record.sentinel_pid,
          wake_pid: record.wake_pid,
          ...summary,
        },
        null,
        2,
      )}\n`,
      stderr: "",
      exitCode: 0,
    };
  } finally {
    lock.release();
  }
};
