/**
 * Per-user `0700` AGY runtime state directory, `0600` `O_NOFOLLOW` atomic
 * conversation records, exclusive per-conversation attach locks (REQ-06),
 * and the shared Stop-hook / sentinel event-delivery journal (REQ-10, REQ-17).
 *
 * Security invariant: `ANTIGRAVITY_CSRF_TOKEN` is NEVER persisted in any file
 * managed by this module.
 */
import {
  chmodSync,
  closeSync,
  constants,
  existsSync,
  fstatSync,
  lstatSync,
  mkdirSync,
  openSync,
  readFileSync,
  readdirSync,
  renameSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { createHash, randomBytes } from "node:crypto";
import { join } from "node:path";
import type { Redis } from "ioredis";
import {
  RECORD_AGENT,
  RuntimeDirError,
  processAlive,
  readOwnFile,
  readProcess,
  unsafeRuntimeDir,
} from "../claude/session-record.js";
import { CLAIM_KEYS, SESSION_KEYS } from "../core/keys.js";
import { agyRuntimeDir } from "./argv.js";

export type AgyNameOrigin = "explicit" | "names_file" | "default" | "conversation_fallback";

export type AgyConversationRecord = Readonly<{
  version: 1;
  conversation_id: string;
  mailbox: string;
  session_id: string;
  name_origin: AgyNameOrigin;
  sentinel_pid: number;
  sentinel_start: string;
  wake_pid?: number;
  wake_start?: string;
  ls_pid: number | null;
  ls_start: string | null;
  ls_address: string;
  cwd: string;
  started_at: string;
}>;

export type AgyDeliveryJournal = Readonly<{
  version: 1;
  conversation_id: string;
  mailbox: string;
  last_delivered_event_id: string | null;
  last_delivered_expired_count: number;
  last_expired_key?: string | null;
  last_delivered_claim_key: string | null;
  last_expiring_claim_key: string | null;
  watch_reminded: boolean;
  error_reminded: boolean;
  updated_at: string;
}>;

const CONVERSATION_KEY_RE = /^[A-Za-z0-9._-]{1,128}$/u;

/** Validate `conversationId` as a collision-free, traversal-free filename key. */
export const safeConversationKey = (conversationId: unknown): string | null =>
  typeof conversationId === "string" &&
  CONVERSATION_KEY_RE.test(conversationId) &&
  conversationId !== "." &&
  conversationId !== ".."
    ? conversationId
    : null;

/** Create (`0700`) or validate the AGY runtime directory; refuses symlinks or foreign UID. */
export const ensureAgyRuntimeDir = (
  env: NodeJS.ProcessEnv = process.env,
  uid: number | undefined = process.getuid?.(),
): string => {
  const dir = agyRuntimeDir(env, uid);
  if (!existsSync(dir)) {
    mkdirSync(dir, { recursive: true, mode: 0o700 });
    chmodSync(dir, 0o700);
  }
  const unsafe = unsafeRuntimeDir(dir, uid);
  if (unsafe !== null) {
    throw new RuntimeDirError(
      "runtime_dir_unsafe",
      `${dir} must be a directory owned by uid ${String(uid)} with mode 0700 (${unsafe})`,
    );
  }
  return dir;
};

export const conversationRecordPath = (dir: string, key: string): string =>
  join(dir, `conv-${key}.json`);

export const deliveryJournalPath = (dir: string, key: string): string =>
  join(dir, `journal-${key}.json`);

// Hub hooks may run with and without XDG_RUNTIME_DIR. Both paths use
// the same order for locking and reserving a delivery. Explicitly isolated
// test or custom runtime directories never touch the user's default paths.
export function hubJournalDirs(selected?: string, uid = process.getuid?.()) {
  const dirs = ["/run/user/" + uid + "/gptqueue-agy", "/tmp/gptqueue-agy-" + uid];
  return selected && !dirs.includes(selected) ? [selected] : dirs;
}

export const attachLockPath = (dir: string, key: string): string =>
  join(dir, `attach-${key}.lock`);

/**
 * Atomic `0600` regular-file write inside `dir`. Refuses to overwrite a symlink
 * or foreign-owned target at the destination path.
 */
export const writeSecureAtomic = (
  path: string,
  body: string,
  uid: number | undefined = process.getuid?.(),
): boolean => {
  try {
    const existing = (() => {
      try {
        return lstatSync(path);
      } catch {
        return null;
      }
    })();
    if (existing !== null && (existing.isSymbolicLink() || !existing.isFile() || (uid !== undefined && existing.uid !== uid))) {
      return false;
    }
    const suffix = `${process.pid}-${randomBytes(4).toString("hex")}.tmp`;
    const tmp = `${path}.${suffix}`;
    const fd = openSync(
      tmp,
      constants.O_CREAT | constants.O_EXCL | constants.O_WRONLY | constants.O_NOFOLLOW,
      0o600,
    );
    try {
      const stat = fstatSync(fd);
      if (!stat.isFile() || (uid !== undefined && stat.uid !== uid)) {
        closeSync(fd);
        rmSync(tmp, { force: true });
        return false;
      }
      writeFileSync(fd, body, "utf8");
    } finally {
      try {
        closeSync(fd);
      } catch {
        // already closed
      }
    }
    chmodSync(tmp, 0o600);
    renameSync(tmp, path);
    return true;
  } catch {
    return false;
  }
};

const isOrigin = (v: unknown): v is AgyNameOrigin =>
  v === "explicit" || v === "names_file" || v === "default" || v === "conversation_fallback";

const admitConversationRecord = (value: unknown): AgyConversationRecord | null => {
  if (typeof value !== "object" || value === null) return null;
  const r = value as Record<string, unknown>;
  if (
    r.version !== 1 ||
    safeConversationKey(r.conversation_id) === null ||
    typeof r.mailbox !== "string" ||
    !RECORD_AGENT.test(r.mailbox) ||
    typeof r.session_id !== "string" ||
    r.session_id.length === 0 ||
    !isOrigin(r.name_origin) ||
    typeof r.sentinel_pid !== "number" ||
    !Number.isInteger(r.sentinel_pid) ||
    r.sentinel_pid <= 1 ||
    typeof r.sentinel_start !== "string" ||
    r.sentinel_start.length === 0 ||
    typeof r.ls_address !== "string" ||
    typeof r.cwd !== "string" ||
    typeof r.started_at !== "string"
  ) {
    return null;
  }
  const lsPid = r.ls_pid === null || r.ls_pid === undefined ? null : Number(r.ls_pid);
  const lsStart = r.ls_start === null || r.ls_start === undefined ? null : String(r.ls_start);
  if (lsPid !== null && (!Number.isInteger(lsPid) || lsPid <= 1 || !lsStart)) return null;
  // An optional wake-only helper never owns the registration. On helper
  // exit the original registration remains usable by lifecycle hooks.
  const helper = typeof r.wake_pid === "number" && Number.isInteger(r.wake_pid) && r.wake_pid > 1 &&
    typeof r.wake_start === "string" && r.wake_start && processAlive(r.wake_pid, r.wake_start)
    ? { wake_pid: r.wake_pid, wake_start: r.wake_start } : null;
  return Object.freeze({
    version: 1,
    conversation_id: r.conversation_id as string,
    mailbox: r.mailbox,
    session_id: r.session_id,
    name_origin: r.name_origin,
    sentinel_pid: r.sentinel_pid,
    sentinel_start: r.sentinel_start,
    ls_pid: lsPid,
    ls_start: lsStart,
    ...helper,
    ls_address: r.wake_pid !== undefined && !helper ? "" : r.ls_address,
    cwd: r.cwd,
    started_at: r.started_at,
  });
};

export const readConversationRecord = (
  dir: string,
  conversationId: string,
): AgyConversationRecord | null => {
  const key = safeConversationKey(conversationId);
  if (key === null || unsafeRuntimeDir(dir) !== null) return null;
  const raw = readOwnFile(conversationRecordPath(dir, key));
  if (raw === null) return null;
  try {
    return admitConversationRecord(JSON.parse(raw));
  } catch {
    return null;
  }
};

export const isConversationRecordLive = (
  record: AgyConversationRecord | null,
  alive: (pid: number, start?: string) => boolean = processAlive,
): record is AgyConversationRecord => {
  if (record === null) return false;
  if (!alive(record.sentinel_pid, record.sentinel_start)) return false;
  if (record.ls_pid !== null && record.ls_start !== null && !alive(record.ls_pid, record.ls_start)) {
    return false;
  }
  return true;
};

export const writeConversationRecord = (
  dir: string,
  record: AgyConversationRecord,
): boolean => {
  const key = safeConversationKey(record.conversation_id);
  if (key === null) return false;
  const previous = readConversationRecord(dir, key);
  const written = writeSecureAtomic(conversationRecordPath(dir, key), `${JSON.stringify(record, null, 2)}\n`);
  // A killed sentinel could not remove its own receipt.
  if (written && previous && previous.session_id !== record.session_id) forgetIdentityDelivery(dir, previous);
  return written;
};

// One private, empty receipt per attachment. Concurrent hooks cannot both
// announce the same recovery. Never put the mailbox session ID in a path.
const identityReceipt = (dir: string, record: AgyConversationRecord) =>
  join(dir, "announced-" + createHash("sha256").update(record.session_id).digest("hex"));

const forgetIdentityDelivery = (dir: string, record: AgyConversationRecord): void => {
  try { rmSync(identityReceipt(dir, record), { force: true }); } catch { /* best effort after record commit */ }
};

export const noteIdentityDelivery = (dir: string, record: AgyConversationRecord): boolean => {
  try {
    writeFileSync(identityReceipt(dir, record), "", { flag: "wx", mode: 0o600 });
    return true;
  } catch (error) {
    // Prefer repeating guidance to losing a recovered identity on I/O failure.
    return (error as NodeJS.ErrnoException).code !== "EEXIST";
  }
};

/** Compare-and-remove `conv-<key>.json` only when owned by `(pid, startTicks)`. */
export const removeOwnConversationRecord = (
  dir: string,
  conversationId: string,
  pid: number,
  startTicks: string,
): void => {
  const key = safeConversationKey(conversationId);
  if (key === null) return;
  const current = readConversationRecord(dir, conversationId);
  if (current !== null && current.sentinel_pid === pid && current.sentinel_start === startTicks) {
    rmSync(conversationRecordPath(dir, key), { force: true });
    forgetIdentityDelivery(dir, current);
  }
};

export const listLiveConversationRecords = (
  dir: string,
  alive: (pid: number, start?: string) => boolean = processAlive,
): readonly AgyConversationRecord[] => {
  if (unsafeRuntimeDir(dir) !== null) return Object.freeze([]);
  let entries: string[];
  try {
    entries = readdirSync(dir);
  } catch {
    return Object.freeze([]);
  }
  const out: AgyConversationRecord[] = [];
  for (const name of entries) {
    if (!name.startsWith("conv-") || !name.endsWith(".json")) continue;
    const raw = readOwnFile(join(dir, name));
    if (raw === null) continue;
    try {
      const rec = admitConversationRecord(JSON.parse(raw));
      if (isConversationRecordLive(rec, alive)) out.push(rec);
    } catch {
      // ignore unreadable or stale records
    }
  }
  return Object.freeze(out);
};

export type AttachLockHandle = Readonly<{
  release: () => void;
}>;

/**
 * Acquire an exclusive `O_CREAT | O_EXCL | O_NOFOLLOW` per-conversation lockfile
 * (REQ-06). Reclaims a lock left by a dead `(pid, start)` owner; waits boundedly
 * while a live owner finishes attaching.
 */
export const acquireAttachLock = async (
  dir: string,
  conversationId: string,
  options: Readonly<{
    timeoutMs?: number;
    retryMs?: number;
    alive?: (pid: number, start?: string) => boolean;
  }> = {},
): Promise<AttachLockHandle> => {
  const key = safeConversationKey(conversationId);
  if (key === null) throw new Error("Invalid conversationId for attach lock");
  const path = attachLockPath(dir, key);
  const timeoutMs = options.timeoutMs ?? 3_000;
  const retryMs = options.retryMs ?? 25;
  const alive = options.alive ?? processAlive;
  const selfStart = readProcess(process.pid)?.start ?? "unknown";
  const deadline = Date.now() + timeoutMs;

  // A zero timeout means exactly one attempt without sleeping.
  do {
    try {
      const fd = openSync(
        path,
        constants.O_CREAT | constants.O_EXCL | constants.O_WRONLY | constants.O_NOFOLLOW,
        0o600,
      );
      const token = JSON.stringify({
        pid: process.pid,
        start: selfStart,
        acquired_at: new Date().toISOString(),
      });
      try {
        writeFileSync(fd, `${token}\n`, "utf8");
      } finally {
        closeSync(fd);
      }
      let released = false;
      return Object.freeze({
        release: () => {
          if (released) return;
          released = true;
          try {
            const raw = readOwnFile(path);
            if (raw !== null) {
              const parsed = JSON.parse(raw) as { pid?: unknown; start?: unknown };
              if (parsed.pid === process.pid && parsed.start === selfStart) {
                rmSync(path, { force: true });
              }
            }
          } catch {
            // already removed or replaced
          }
        },
      });
    } catch (error) {
      const code = (error as NodeJS.ErrnoException).code;
      if (code !== "EEXIST") throw error;
      try {
        const raw = readOwnFile(path);
        if (raw !== null) {
          const parsed = JSON.parse(raw) as { pid?: unknown; start?: unknown };
          const ownerPid = Number(parsed.pid);
          const ownerStart = typeof parsed.start === "string" ? parsed.start : undefined;
          if (Number.isInteger(ownerPid) && ownerPid > 1 && !alive(ownerPid, ownerStart)) {
            rmSync(path, { force: true });
            continue;
          }
        }
      } catch {
        // lock is mid-write by concurrent process; wait briefly
      }
      const remaining = deadline - Date.now();
      if (timeoutMs <= 0 || remaining <= 0) break;
      await new Promise<void>((r) => setTimeout(r, Math.min(retryMs, remaining)));
    }
  } while (timeoutMs > 0 && Date.now() <= deadline);
  throw new Error(`Timed out acquiring attach lock for conversation ${key}`);
};

export const emptyDeliveryJournal = (
  conversationId: string,
  mailbox: string,
  nowIso: string = new Date().toISOString(),
): AgyDeliveryJournal =>
  Object.freeze({
    version: 1,
    conversation_id: conversationId,
    mailbox,
    last_delivered_event_id: null,
    last_delivered_expired_count: 0,
    last_delivered_claim_key: null,
    last_expiring_claim_key: null,
    watch_reminded: false,
    error_reminded: false,
    updated_at: nowIso,
  });

const admitJournal = (value: unknown): AgyDeliveryJournal | null => {
  if (typeof value !== "object" || value === null) return null;
  const v = value as Record<string, unknown>;
  if (
    v.version !== 1 ||
    safeConversationKey(v.conversation_id) === null ||
    typeof v.mailbox !== "string" ||
    typeof v.watch_reminded !== "boolean" ||
    typeof v.error_reminded !== "boolean" ||
    typeof v.updated_at !== "string"
  ) {
    return null;
  }
  return Object.freeze({
    version: 1,
    conversation_id: v.conversation_id as string,
    mailbox: v.mailbox,
    last_delivered_event_id: typeof v.last_delivered_event_id === "string" ? v.last_delivered_event_id : null,
    last_delivered_expired_count:
      typeof v.last_delivered_expired_count === "number" && Number.isInteger(v.last_delivered_expired_count) && v.last_delivered_expired_count >= 0
        ? v.last_delivered_expired_count
        : 0,
    last_delivered_claim_key: typeof v.last_delivered_claim_key === "string" ? v.last_delivered_claim_key : null,
    last_expired_key: typeof v.last_expired_key === "string" ? v.last_expired_key : null,
    last_expiring_claim_key: typeof v.last_expiring_claim_key === "string" ? v.last_expiring_claim_key : null,
    watch_reminded: v.watch_reminded,
    error_reminded: v.error_reminded,
    updated_at: v.updated_at,
  });
};

export const readDeliveryJournal = (
  dir: string,
  conversationId: string,
  mailbox: string,
): AgyDeliveryJournal => {
  const key = safeConversationKey(conversationId);
  if (key === null || unsafeRuntimeDir(dir) !== null) {
    return emptyDeliveryJournal(conversationId, mailbox);
  }
  const raw = readOwnFile(deliveryJournalPath(dir, key));
  if (raw === null) return emptyDeliveryJournal(conversationId, mailbox);
  try {
    const parsed = admitJournal(JSON.parse(raw));
    if (parsed === null || parsed.mailbox !== mailbox) {
      return emptyDeliveryJournal(conversationId, mailbox);
    }
    return parsed;
  } catch {
    return emptyDeliveryJournal(conversationId, mailbox);
  }
};

export const writeDeliveryJournal = (
  dir: string,
  journal: AgyDeliveryJournal,
): boolean => {
  const key = safeConversationKey(journal.conversation_id);
  if (key === null) return false;
  return writeSecureAtomic(deliveryJournalPath(dir, key), `${JSON.stringify(journal, null, 2)}\n`);
};

export type AgyMessagePreview = Readonly<{
  id: string;
  type: string;
  from: string;
  preview: string;
}>;

export type AgyInboxSnapshot = Readonly<{
  unclaimed: number;
  wake_eligible: number;
  claimed_by_session: number;
  claimed_by_others: number;
  expired_claims: number;
  expired_key?: string | null;
  latest_event_id: string | null;
  session_claim_key: string | null;
  expiring_claim_key: string | null;
  previews: readonly AgyMessagePreview[];
}>;

export type AgyProbeOutcome =
  | Readonly<{ ok: true; snapshot: AgyInboxSnapshot }>
  | Readonly<{ ok: false; code: "redis_unavailable" | "redis_error"; message: string }>;

// Filter in the same Redis snapshot as the journal cursor. Quiet entries may
// precede a task, and the newest stream event may already have been claimed.
const admission = readFileSync(new URL("../mcp-server/lua/waking-admission-lib.lua", import.meta.url), "utf8");
const claims = readFileSync(new URL("../mcp-server/lua/claims-lib.lua", import.meta.url), "utf8");
const AGY_SNAPSHOT_SCRIPT = `${admission}
${claims}
-- An optional Hub pin authorizes notification only. Check the registration
-- and the sole live lease in the same snapshot, without exporting the SID.
if ARGV[3] ~= '' then
  local registration = redis.call('HGET', KEYS[5], ARGV[1])
  if not registration or redis.call('SCARD', KEYS[6]) ~= 1 then return nil end
  local entry = cjson.decode(registration)
  local sid = redis.call('SMEMBERS', KEYS[6])[1]
  if entry.name ~= ARGV[1] or entry.registered_at ~= ARGV[3]
     or redis.call('EXISTS', 'gptq:lease:' .. sid) ~= 1
     or redis.call('HGET', 'gptq:session:' .. sid, 'agent_name') ~= ARGV[1] then return nil end
end
local n = redis.call('LLEN', KEYS[1])
local now = server_ms()
local ids = redis.call('ZRANGE', KEYS[2], 0, -1, 'WITHSCORES')
local raws, scores = {}, {}
for i = 1, #ids, 2 do
  raws[#raws + 1] = redis.call('HGET', KEYS[3], ids[i]) or ''
  scores[#scores + 1] = tonumber(ids[i + 1])
end
local latest = redis.call('XREVRANGE', KEYS[4], '+', '-', 'COUNT', 1)
local lid = ''
if latest[1] then lid = latest[1][1] end
local head, eligible, newest = {}, 0, ''
for _, raw in ipairs(redis.call('LRANGE', KEYS[1], 0, -1)) do
  -- Admission conservatively counts undecodable entries against capacity.
  -- They cannot be handled as tasks, so they must not trigger a model turn.
  if adm_entry_wakes(raw, ARGV[1], ARGV[2]) then
    local ok, msg = pcall(cjson.decode, raw)
    if ok then
      eligible = eligible + 1
      newest = msg.id
      if #head < 4 then head[#head + 1] = raw end
    end
  end
end
-- A manually registered Hub has no dispatcher recovering leases. A claim
-- can expire without publishing a stream event. Signal a distinct generation
-- only for recoverable work, leaving recovery to the owner's claim_tasks.
local expired = {}
if ARGV[3] == '' or eligible == 0 then
  for i, raw in ipairs(raws) do
    if scores[i] <= now then
      local ok, claim = pcall(cjson.decode, raw)
      if ok and type(claim) == 'table' and claim.actor_id == ARGV[1] and
         type(claim.expires_at) == 'string' and ms_from_iso(claim.expires_at) == scores[i] and
         claim.claim_id == ids[i * 2 - 1] and type(claim.tasks) == 'table' then
        for _, task in ipairs(claim.tasks) do
          if type(task) == 'string' and adm_entry_wakes(task, ARGV[1], ARGV[2]) and pcall(cjson.decode, task) then
            expired[#expired + 1] = claim.claim_id .. ':' .. claim.expires_at
            break
          end
        end
      end
    end
  end
end
return { n, now, lid, raws, scores, head, eligible, newest, expired }
`;

const parsePreview = (raw: string): AgyMessagePreview | null => {
  try {
    const parsed = JSON.parse(raw) as Record<string, unknown>;
    const id = typeof parsed.id === "string" ? parsed.id : "unknown";
    const type = typeof parsed.type === "string" ? parsed.type : "task";
    const from = typeof parsed.from === "string" ? parsed.from : "unknown";
    const payload = parsed.payload as Record<string, unknown> | undefined;
    const content = typeof payload?.content === "string" ? payload.content : "";
    return Object.freeze({
      id,
      type,
      from,
      preview: content.replace(/\s+/gu, " ").trim().slice(0, 110),
    });
  } catch {
    return null;
  }
};

/**
 * Atomic non-consuming snapshot of an AGY mailbox: queue count, claim tally,
 * expiring lease detection, newest `inbox-events` stream ID, and up to 4 previews.
 */
export const probeAgyInbox = async (
  redis: Pick<Redis, "eval">,
  mailbox: string,
  sessionId: string | null,
  expiringWindowMs: number = 120_000,
  registeredAt?: string,
): Promise<AgyProbeOutcome> => {
  try {
    const result = await redis.eval(
      AGY_SNAPSHOT_SCRIPT,
      6,
      SESSION_KEYS.queue(mailbox),
      CLAIM_KEYS.index(mailbox),
      CLAIM_KEYS.claims,
      SESSION_KEYS.inboxEvents(mailbox),
      SESSION_KEYS.registry,
      SESSION_KEYS.agentSessions(mailbox),
      mailbox,
      SESSION_KEYS.outstanding("", "").slice(0, -1),
      registeredAt ?? "",
    );
    if (!result) return { ok: false, code: "redis_error", message: "Hub registration changed or inactive" };
    const [unclaimed, nowMs, latest, raws, scores, head, eligible, newest, expired] =
      result as [number, number, string, string[], number[], string[], number, string, string[]];

    let claimedBySession = 0;
    let claimedByOthers = 0;
    const myClaimIds: string[] = [];
    const expiringIds: string[] = [];

    raws.forEach((raw, idx) => {
      if (!raw) return;
      try {
        const claim = JSON.parse(raw) as { claim_id?: unknown; claimed_at?: string; session_id?: unknown; tasks?: unknown };
        const count = Array.isArray(claim.tasks) ? claim.tasks.length : 0;
        const score = scores[idx] ?? 0;
        const cid = typeof claim.claim_id === "string" ? claim.claim_id : `idx-${idx}`;
        if (score <= nowMs) {
          if (claim.session_id !== sessionId) claimedByOthers += count;
        } else if (sessionId !== null && claim.session_id === sessionId) {
          claimedBySession += count;
          myClaimIds.push(cid);
          // A short lease born inside the warning window must not trigger
          // a second model turn immediately after the agent claimed it.
          const started = Date.parse(claim.claimed_at ?? "");
          if (score - started > expiringWindowMs && score - nowMs <= expiringWindowMs) {
            expiringIds.push(`${cid}:${score}`);
          }
        } else {
          claimedByOthers += count;
        }
      } catch {
        // ignore corrupt claim entry
      }
    });

    myClaimIds.sort();
    expiringIds.sort();
    const previews = head.map(parsePreview).filter((p): p is AgyMessagePreview => p !== null);

    return Object.freeze({
      ok: true,
      snapshot: Object.freeze({
        unclaimed,
        wake_eligible: eligible + (registeredAt ? expired.length : 0),
        claimed_by_session: claimedBySession,
        claimed_by_others: claimedByOthers,
        expired_claims: expired.length,
        expired_key: expired.length ? JSON.stringify(expired) : null,
        latest_event_id: registeredAt && expired.length
          ? "expired:" + createHash("sha256").update(JSON.stringify(expired)).digest("hex")
          : latest || (eligible ? "message:" + createHash("sha256").update(newest).digest("hex") : null),
        session_claim_key: myClaimIds.length > 0 ? myClaimIds.join(",") : null,
        expiring_claim_key: expiringIds.length > 0 ? expiringIds.join(",") : null,
        previews: Object.freeze(previews),
      }),
    });
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error);
    const unavailable = /ECONNREFUSED|ENOTFOUND|ETIMEDOUT|Connection is closed|max retries|connect|Command timed out/iu.test(
      message,
    );
    return Object.freeze({
      ok: false,
      code: unavailable ? "redis_unavailable" : "redis_error",
      message,
    });
  }
};
