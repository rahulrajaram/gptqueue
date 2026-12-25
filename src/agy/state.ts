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

export const phasePath = (dir: string, id: string) => join(dir, "phase-" + id + ".json");

export const deliveryJournalPath = (dir: string, key: string): string =>
  join(dir, `journal-${key}.json`);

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
    ls_address: r.ls_address,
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
    for (const suffix of ["", ".generation"]) {
      try { rmSync(phasePath(dir, key) + suffix, { force: true }); } catch { /* session-bound */ }
    }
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
  claimed_by_session: number;
  claimed_by_others: number;
  expired_by_others: number;
  latest_event_id: string | null;
  session_claim_key: string | null;
  expiring_claim_key: string | null;
  previews: readonly AgyMessagePreview[];
}>;

export type AgyProbeOutcome =
  | Readonly<{ ok: true; snapshot: AgyInboxSnapshot }>
  | Readonly<{ ok: false; code: "redis_unavailable" | "redis_error"; message: string }>;

const AGY_SNAPSHOT_SCRIPT = `
local n = redis.call('LLEN', KEYS[1])
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local ids = redis.call('ZRANGE', KEYS[2], 0, -1, 'WITHSCORES')
local raws, scores = {}, {}
for i = 1, #ids, 2 do
  raws[#raws + 1] = redis.call('HGET', KEYS[3], ids[i]) or ''
  scores[#scores + 1] = tonumber(ids[i + 1])
end
local latest = redis.call('XREVRANGE', KEYS[4], '+', '-', 'COUNT', 1)
local lid = ''
if latest[1] then lid = latest[1][1] end
local head = redis.call('LRANGE', KEYS[1], 0, 3)
return { n, now, lid, raws, scores, head }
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
): Promise<AgyProbeOutcome> => {
  try {
    const [unclaimed, nowMs, latest, raws, scores, head] = (await redis.eval(
      AGY_SNAPSHOT_SCRIPT,
      4,
      SESSION_KEYS.queue(mailbox),
      CLAIM_KEYS.index(mailbox),
      CLAIM_KEYS.claims,
      SESSION_KEYS.inboxEvents(mailbox),
    )) as [number, number, string, string[], number[], string[]];

    let claimedBySession = 0;
    let claimedByOthers = 0;
    let expiredByOthers = 0;
    const myClaimIds: string[] = [];
    const expiringIds: string[] = [];

    raws.forEach((raw, idx) => {
      if (!raw) return;
      try {
        const claim = JSON.parse(raw) as { claim_id?: unknown; session_id?: unknown; tasks?: unknown };
        const count = Array.isArray(claim.tasks) ? claim.tasks.length : 0;
        const score = scores[idx] ?? 0;
        const cid = typeof claim.claim_id === "string" ? claim.claim_id : `idx-${idx}`;
        if (sessionId !== null && claim.session_id === sessionId) {
          claimedBySession += count;
          myClaimIds.push(cid);
          if (score > nowMs && score - nowMs <= expiringWindowMs) {
            expiringIds.push(`${cid}:${score}`);
          }
        } else {
          claimedByOthers += count;
          if (score < nowMs) expiredByOthers += count;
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
        claimed_by_session: claimedBySession,
        claimed_by_others: claimedByOthers,
        expired_by_others: expiredByOthers,
        latest_event_id: latest === "" ? null : latest,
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
