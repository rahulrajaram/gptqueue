/**
 * Non-consuming inbox check; never pops, claims or acknowledges.
 *   gptqueue-inbox-peek [--name N] [--dir D] [--json]
 *       print the unclaimed count (or, with --json, every count and the identity)
 *   gptqueue-inbox-peek --list [--name N] [--dir D] [--limit K] [--json]
 *       list the unclaimed messages (queue order, at most K, default 50, max
 *       500) and the open claims, marking the mail that would wake the
 *       recipient (the dispatcher's own rule); see inbox-list.ts.
 *   gptqueue-inbox-peek --watch [--name N] [--session ID] [--timeout S] [--block-ms MS] [--wakes-only]
 *       wait until the inbox is non-empty (or, with --wakes-only, until mail
 *       would wake the recipient: a task, or a result/error answering this
 *       agent's own outstanding request — the same rule --list marks with
 *       "wakes"), print one JSON line, exit 0.
 *       Without --name it resolves this session's registered name from the
 *       session record, waiting up to GPTQ_CLAUDE_RECORD_WAIT_MS (default 40000).
 *       Exit 3 on timeout (0 = none), 4 when Redis stays unreachable (session mode only;
 *       with --name it retries at --interval forever, like the old script),
 *       5 when no session record appears, 6 when the Claude process the
 *       watcher serves has exited (checked every block period).
 *       With --session it also records its parent as its launcher and exits 7
 *       once that parent is gone (launched with & or disown, so its exit
 *       wakes nobody; checked at startup and every block period), and exits 8
 *       when a live watcher already serves this session.
 *   An explicit --dir D names the inbox derived from D (like the old script):
 *   it skips the session record and the legacy scan.
 *
 * The watcher waits on the recipient's inbox-events stream (XREAD BLOCK, the
 * stream every send appends to in the same Lua call as the RPUSH) and
 * re-checks LLEN after each wake or block timeout, so requeued/recovered mail
 * that emits no event is still seen within one block period. An expired
 * claim (claim-index score < Redis TIME) also counts as mail: nothing else
 * recovers a replaced session's expired claims while this session is idle,
 * and claim_tasks recovers them (COR-F3). With --session
 * it writes a pidfile the Stop hook uses to tell whether a watcher is running.
 */
import { Redis } from "ioredis";
import { rmSync } from "node:fs";
import { CLAIM_KEYS, SESSION_KEYS } from "../core/keys.js";
import { checkResolvedRedisUrl } from "../core/redis-url.js";
import { createHash } from "node:crypto";
import { InboxEvents, wakeScan } from "../core/inbox-events.js";
import { formatListing, LIST_LIMIT, listInbox } from "./inbox-list.js";
import { confirmLegacyLiveness, isConfirmed, probeClient, probeInbox, recordWaitMs, resolveIdentity, waitForIdentity, type Identity } from "./inbox-probe.js";
import { resolveAgentName } from "./agent-name.js";
import { adoptedAtStart, duplicateWatcher, ensureRuntimeDir, launcherIsParent, parentOf, processAlive, readProcess, readWatcherPid, watcherPidPath, writeWatcherPid, type ClaudeProcess } from "./session-record.js";

const USAGE = `Non-consuming gptqueue inbox check; never pops a message.
  gptqueue-inbox-peek [--name N] [--dir D] [--json]          print the pending count
  gptqueue-inbox-peek --list [--name N] [--dir D] [--limit K] [--json]
      list unclaimed messages in queue order (at most K: default 50, max 500)
      and open claims. "wakes" marks mail that would wake the recipient: a
      task, or a result/error answering its own outstanding request.
      Status mail never wakes. --list cannot be combined with --watch.
  gptqueue-inbox-peek --watch [--name N] [--session ID] [--interval S] [--timeout S] [--wakes-only]
      wait until the inbox is non-empty (with --wakes-only: until mail would
      wake the recipient — a task, or a result/error answering this agent's
      own outstanding request; status mail stays unclaimed and is batched at
      the next real wake), print one JSON line, exit 0.
      Exit 3 on timeout (0 = no timeout), 2 on bad arguments, 6 when this
      session's Claude process is gone.
      With --session, start it only with the session's background-task
      mechanism (run_in_background), never with & or disown. Exit 7
      ("watcher_orphaned") when the process that launched it has exited, so
      its exit would wake nobody; exit 8 ("watcher_already_running", with
      that watcher's pid) when a live watcher already serves this session.
  --dir D selects the inbox derived from D, ignoring this session's record.
`;

type PeekArgs = Readonly<{ intervalSec: number; name: string | null; dir: string | null; watch: boolean; json: boolean; session: string | null; timeoutSec: number; blockMs: number; list: boolean; limit: number; wakesOnly: boolean }>;

export const parsePeekArgs = (argv: readonly string[]): PeekArgs | string => {
  const out = { intervalSec: 30, name: null as string | null, dir: null as string | null, watch: false, json: false, session: null as string | null, timeoutSec: 0, blockMs: 5000, list: false, limit: null as number | null, wakesOnly: false };
  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i];
    const value = () => { const v = argv[++i]; if (v === undefined) throw new Error(`${arg} needs a value`); return v; };
    try {
      switch (arg) {
        case "--name": out.name = value(); break;
        case "--dir": out.dir = value(); break;
        case "--watch": out.watch = true; break;
        case "--json": out.json = true; break;
        case "--session": out.session = value(); break;
        case "--timeout": out.timeoutSec = Number(value()); break;
        case "--block-ms": out.blockMs = Number(value()); break;
        case "--interval": out.intervalSec = Number(value()); break; // legacy outage retry cadence; the watch itself is event-driven
        case "--list": out.list = true; break;
        case "--wakes-only": out.wakesOnly = true; break;
        case "--limit": { const v = value(); out.limit = /^\d+$/.test(v) ? Number(v) : NaN; break; }
        case "-h": case "--help": return "help";
        default: return `unknown argument: ${String(arg)}`;
      }
    } catch (error) { return (error as Error).message; }
  }
  if (!Number.isFinite(out.intervalSec) || out.intervalSec <= 0 || !Number.isFinite(out.timeoutSec) || out.timeoutSec < 0 || !Number.isFinite(out.blockMs) || out.blockMs < 10) return "invalid --timeout or --block-ms";
  if (out.list && out.watch) return "--list cannot be combined with --watch";
  if (out.wakesOnly && !out.watch) return "--wakes-only needs --watch";
  if (out.wakesOnly && out.list) return "--wakes-only cannot be combined with --list";
  if (out.limit !== null && !out.list) return "--limit needs --list";
  const limit = out.limit ?? LIST_LIMIT.default;
  if (!Number.isInteger(limit) || limit < 1 || limit > LIST_LIMIT.max) return `invalid --limit: a positive integer up to ${LIST_LIMIT.max}`;
  return Object.freeze({ ...out, limit });
};

const latestId = async (redis: Redis, agent: string): Promise<string> =>
  (await redis.xrevrange(SESSION_KEYS.inboxEvents(agent), "+", "-", "COUNT", 1))[0]?.[0] ?? "0-0";

/**
 * The name-free watcher waits this long for the session record: longer than
 * the MCP server's worst-case startup registration (lease TTL + 2 s = 32 s
 * for an old-format holder of the name), since the watcher runs in the background.
 */
export const WATCH_RECORD_WAIT_MS = 40_000;

/**
 * Redis-outage policy. Legacy invocations (explicit --name) keep the old
 * script's behaviour: retry at --interval and never exit on Redis errors.
 * The name-free session mode gives up after 30 s (exit 4) so the woken model
 * sees the outage.
 */
export const outagePolicy = (args: Pick<PeekArgs, "name" | "intervalSec">): Readonly<{ giveUpAfterMs: number | null; retryMs: number }> =>
  args.name !== null ? { giveUpAfterMs: null, retryMs: args.intervalSec * 1000 } : { giveUpAfterMs: 30_000, retryMs: 1000 };

/** Queue length and expired-claim count in one atomic read, against Redis TIME. */
const WATCH_SCRIPT = `
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
return { redis.call('LLEN', KEYS[1]), redis.call('ZCOUNT', KEYS[2], '-inf', '(' .. now) }
`;

export type WatchOutcome =
  | Readonly<{ kind: "mail"; pending: number; expired: number; wakeEligible: number }>
  | Readonly<{ kind: "orphaned" }>
  /** The watcher's launcher is no longer its parent (started with & or disown). */
  | Readonly<{ kind: "detached" }>
  | Readonly<{ kind: "timeout" }>
  | Readonly<{ kind: "unavailable"; message: string }>;

// Mark every actionable item in one transaction so concurrent lifecycle
// watchers cannot split a batch. A recovered message has a new generation,
// and each expired claim has its own ID even when the count is unchanged.
const markAutomaticWake = async (redis: Redis, agent: string, session: string): Promise<boolean> => {
  // This connection belongs to one watcher. If another process consumes or
  // recovers work during the snapshot, EXEC aborts and the watcher rescans.
  await redis.watch(SESSION_KEYS.queue(agent), CLAIM_KEYS.index(agent));
  try {
    return await commitAutomaticWake(redis, agent, session);
  } catch (error) {
    await redis.unwatch().catch(() => undefined);
    throw error;
  }
};

const commitAutomaticWake = async (redis: Redis, agent: string, session: string): Promise<boolean> => {
  const messages = await new InboxEvents(redis).pending(agent);
  const generations = messages.length ? await redis.mget(...messages.flatMap(({ id }) => [
    CLAIM_KEYS.recoverCount(agent, id), CLAIM_KEYS.requeueGeneration(agent, id),
  ])) : [];
  const claims = await redis.eval(`
    local t = redis.call('TIME')
    local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
    return redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', '(' .. now, 'WITHSCORES')
  `, 1, CLAIM_KEYS.index(agent)) as string[];
  const items = messages.map(({ id }, i) => ["mail", id, generations[2 * i] ?? "0", generations[2 * i + 1] ?? ""]);
  for (let i = 0; i < claims.length; i += 2) items.push(["claim", claims[i]!, claims[i + 1]!]);
  // EXEC clears WATCH even on contention. Never issue a fallible cleanup
  // command between committing the markers and reporting the wake.
  if (!items.length) { await redis.unwatch(); return false; }
  const batch = redis.multi();
  for (const item of items) {
    const key = createHash("sha256").update(JSON.stringify([session, agent, ...item])).digest("hex");
    batch.set(SESSION_KEYS.claudeWake(key), "1", "EX", 86400, "NX");
  }
  const results = await batch.exec();
  return results?.some(([, result]) => result === "OK") ?? false;
};

/** Wait for actionable mail without consuming it. */
export const watchInbox = async (url: string, agent: string, opts: Readonly<{ automaticSession?: string; timeoutSec: number; blockMs: number; wakesOnly?: boolean; signal?: AbortSignal; giveUpAfterMs: number | null; retryMs: number; ownerAlive?: () => boolean; launcherAttached?: () => boolean }>): Promise<WatchOutcome> => {
  const deadline = opts.timeoutSec > 0 ? Date.now() + opts.timeoutSec * 1000 : Infinity;
  const redis = new Redis(url, { maxRetriesPerRequest: 1, connectTimeout: 2000, retryStrategy: (n) => Math.min(n * 200, 1000) });
  redis.on("error", () => undefined);
  let failingSince: number | null = null;
  let after: string | null = null;
  try {
    while (!opts.signal?.aborted) {
      // LC-F2: a watcher whose Claude process is gone wakes nobody; exit instead of lingering.
      if (opts.ownerAlive && !opts.ownerAlive()) return { kind: "orphaned" };
      // A watcher whose launching shell is gone (& or disown) wakes nobody either.
      if (opts.launcherAttached && !opts.launcherAttached()) return { kind: "detached" };
      try {
        // Read the stream position BEFORE LLEN: the send appends both in one
        // Lua call, so a message is either counted or wakes the XREAD.
        after ??= await latestId(redis, agent);
        const [pending, expired] = await redis.eval(WATCH_SCRIPT, 2, SESSION_KEYS.queue(agent), CLAIM_KEYS.index(agent)) as [number, number];
        // --wakes-only narrows "mail" to what would wake the recipient (the
        // --list rule, over the whole queue): status mail stays unclaimed and
        // is batched at the next real wake. An expired claim still wakes
        // (COR-F3): nothing else recovers a replaced session's expired claims
        // while this session is idle, so ignoring them would strand the task.
        if (pending > 0 || expired > 0) {
          if (!opts.wakesOnly && !opts.automaticSession) return { kind: "mail", pending, expired, wakeEligible: pending };
          // Report the true wake-eligible count even when an expired claim
          // triggered the wake (COR-F3): run wakeScan first instead of
          // reporting wakeEligible=pending, which would mark status mail as
          // wake-eligible. The expired claim still wakes: if only expired
          // claims exist (wakeEligible 0), we still return mail.
          const scan = await wakeScan(redis, agent);
          if (scan.wakeEligible > 0 || expired > 0) {
            if (!opts.automaticSession || await markAutomaticWake(redis, agent, opts.automaticSession)) {
              return { kind: "mail", pending: scan.unclaimed, expired, wakeEligible: scan.wakeEligible };
            }
          }
        }
        const remaining = deadline - Date.now();
        if (remaining <= 0) return { kind: "timeout" };
        const result = await redis.xread("BLOCK", Math.max(1, Math.min(opts.blockMs, remaining)), "STREAMS", SESSION_KEYS.inboxEvents(agent), after) as [string, [string, string[]][]][] | null;
        after = result?.[0]?.[1]?.at(-1)?.[0] ?? after;
        failingSince = null;
      } catch (error) {
        failingSince ??= Date.now();
        if (opts.giveUpAfterMs !== null && Date.now() - failingSince > opts.giveUpAfterMs) return { kind: "unavailable", message: (error as Error).message };
        if (Date.now() >= deadline) return { kind: "timeout" };
        await new Promise((r) => setTimeout(r, Math.max(1, Math.min(opts.retryMs, deadline - Date.now())))); // LLEN fallback cadence while Redis fails
      }
    }
    return { kind: "timeout" };
  } finally { redis.disconnect(); }
};

const ORPHANED_MESSAGE = "launched outside the session's background-task mechanism (& or disown); re-arm with run_in_background";
const orphanedLine = (agent: string | null): string => `${JSON.stringify({ agent, error: "watcher_orphaned", message: ORPHANED_MESSAGE })}\n`;

export const runPeek = async (argv: readonly string[], env: NodeJS.ProcessEnv = process.env, automatic = false): Promise<number> => {
  const args = parsePeekArgs(argv);
  if (args === "help") { process.stdout.write(USAGE); return 0; }
  if (typeof args === "string") { process.stderr.write(`${args}\n`); return automatic ? 1 : 2; }
  const resolvedUrl = checkResolvedRedisUrl(undefined, env, "redis://127.0.0.1:6379/0");
  if (!resolvedUrl.ok) { process.stderr.write(`${resolvedUrl.reason}\n`); return automatic ? 1 : 2; }
  const url = resolvedUrl.url;
  // A session watcher records its launcher before anything slow (the record
  // wait can take 40 s): the launching shell of `cmd &` may exit at any moment.
  const launcher = args.watch && args.session ? parentOf(process.pid) : null;
  // The session's own identity (record or legacy server), used for the
  // session id and the owning Claude process even when a name is explicit.
  const own = (): Identity => resolveIdentity(undefined, env);
  // An explicit --name or --dir names the inbox: like the old script, --dir
  // derives the name from D and skips session-record and legacy resolution (BC-F3).
  // A watcher without either must watch this session's registered inbox,
  // never a guessed one: wait (bounded) for the session record, else fail clearly.
  const explicitName = args.name ?? (args.dir !== null ? resolveAgentName(args.dir, { ...env, GPTQ_AGENT_NAME: "" }) : null);
  // Already adopted by init: exit before the record wait, naming only an explicit inbox.
  if (adoptedAtStart(launcher)) { process.stdout.write(orphanedLine(explicitName)); return 7; }
  const resolved: Identity = explicitName !== null
    ? Object.freeze({ agent: explicitName, gptqueue_session_id: null, source: "env" as const, note: args.name !== null ? "name given with --name" : `name derived from --dir ${args.dir}`, claude: null })
    : args.watch ? await waitForIdentity(undefined, recordWaitMs(env, WATCH_RECORD_WAIT_MS), env) : resolveIdentity(undefined, env);
  const identity = explicitName !== null ? resolved : await (async () => {
    const redis = probeClient(url);
    try { return await confirmLegacyLiveness(redis, resolved, env); } finally { redis.disconnect(); }
  })();
  if (args.watch && explicitName === null && !isConfirmed(identity)) {
    process.stdout.write(`${JSON.stringify({ error: "session_identity_unconfirmed", message: `no gptqueue session record for this Claude session (${identity.note}); not watching a guessed mailbox` })}\n`);
    return 5;
  }
  // An explicit name skips identity lookup, but this session's claims (and
  // its watcher's owner) still come from the session's own identity.
  const self = explicitName !== null ? own() : identity;
  const sessionId = explicitName !== null ? (self.agent === explicitName ? self.gptqueue_session_id : null) : identity.gptqueue_session_id;
  const owner: ClaudeProcess | null = self.claude;
  if (args.list) {
    const redis = probeClient(url);
    const result = await listInbox(redis, identity.agent, args.limit).finally(() => redis.disconnect());
    if (!result.ok) { process.stderr.write(`gptqueue-inbox-peek: ${result.code}: ${result.message}\n`); return 1; }
    const { agent, ...listing } = result.listing;
    process.stdout.write(args.json ? `${JSON.stringify({ agent, source: identity.source, note: identity.note, ...listing })}\n` : formatListing(result.listing));
    return 0;
  }
  if (!args.watch) {
    const redis = probeClient(url);
    const probe = await probeInbox(redis, identity.agent, sessionId).finally(() => redis.disconnect());
    if (!probe.ok) { process.stderr.write(`gptqueue-inbox-peek: ${probe.code}: ${probe.message}\n`); return 1; }
    process.stdout.write(args.json ? `${JSON.stringify({ agent: identity.agent, source: identity.source, note: identity.note, ...probe.counts })}\n` : `${probe.counts.unclaimed}\n`);
    return 0;
  }

  let pidPath: string | null = null;
  if (args.session) {
    const path = watcherPidPath(ensureRuntimeDir(env), args.session);
    if (launcher !== null && !launcherIsParent(process.pid, launcher)) { process.stdout.write(orphanedLine(identity.agent)); return 7; }
    const running = duplicateWatcher(readWatcherPid(path), { pid: process.pid, agent: identity.agent, claude: owner });
    if (running !== null) {
      process.stdout.write(`${JSON.stringify({ agent: identity.agent, error: "watcher_already_running", pid: running.pid })}\n`);
      return 8;
    }
    writeWatcherPid(path, {
      pid: process.pid, start: readProcess(process.pid)?.start ?? "", agent: identity.agent, claude_pid: owner?.pid ?? null, claude_start: owner?.start ?? null,
      launcher_pid: launcher?.pid ?? null, launcher_start: launcher?.start ?? null,
      ...(args.wakesOnly ? { mode: "wakes-only" as const } : {}),
    });
    pidPath = path;
  }
  const controller = new AbortController();
  const stop = () => controller.abort();
  process.once("SIGTERM", stop);
  process.once("SIGINT", stop);
  try {
    const outcome = await watchInbox(url, identity.agent, { automaticSession: automatic && args.session ? args.session : undefined, timeoutSec: args.timeoutSec, blockMs: args.blockMs, ...(args.wakesOnly ? { wakesOnly: true } : {}), signal: controller.signal, ...outagePolicy({ name: explicitName, intervalSec: args.intervalSec }), ...(owner ? { ownerAlive: () => processAlive(owner.pid, owner.start) } : {}), ...(launcher !== null ? { launcherAttached: () => launcherIsParent(process.pid, launcher) } : {}) });
    switch (outcome.kind) {
      case "mail": if (automatic) {
        process.stderr.write("GPTQueue inbox has new work. Use claim_tasks and acknowledge handled messages.\n");
        return 2;
      }
      process.stdout.write(`${JSON.stringify({ agent: identity.agent, pending: outcome.pending, ...(outcome.wakeEligible !== outcome.pending ? { wake_eligible: outcome.wakeEligible } : {}), ...(outcome.expired > 0 ? { expired_claims: outcome.expired } : {}), at: new Date().toISOString().replace(/\.\d{3}Z$/, "Z") })}\n`); return 0;
      case "orphaned": process.stdout.write(`${JSON.stringify({ agent: identity.agent, error: "claude_process_gone", message: `Claude process ${owner?.pid ?? "?"} that this watcher serves has exited` })}\n`); return 6;
      case "detached": process.stdout.write(orphanedLine(identity.agent)); return 7;
      case "timeout": process.stdout.write(`${JSON.stringify({ agent: identity.agent, pending: 0, timeout: true })}\n`); return 3;
      case "unavailable": process.stdout.write(`${JSON.stringify({ agent: identity.agent, error: "redis_unavailable", message: outcome.message })}\n`); return 4;
      default: { const unreachable: never = outcome; throw new Error(String(unreachable)); }
    }
  } finally {
    if (pidPath && readWatcherPid(pidPath)?.pid === process.pid) rmSync(pidPath, { force: true });
  }
};
