/**
 * Task ledger: a short record of each `type: "task"` send, so the watchdog can
 * name what a lead is waiting on, plus the answered marker of a request. Both
 * are written by the bounded-push Lua scripts in the same call as the delivery
 * (S8), so delivery and correlation cannot diverge. This module holds the
 * TypeScript side: the subject (passed to the script) and the reader.
 */
import { SESSION_KEYS } from "./keys.js";

/** Same lifetime as the outstanding-reply key (bounded-push.lua: EX 604800). */
export const TASK_LEDGER_TTL_SECONDS = 604800;
export const TASK_SUBJECT_MAX = 160;

export const taskLedgerKey = SESSION_KEYS.taskLedger;

export interface TaskLedgerEntry {
  readonly task_id?: string;
  readonly from: string;
  readonly to: string;
  /** Address requested by the sender before provisional forwarding. */
  readonly original_to?: string;
  readonly subject: string;
  readonly sent_at: string;
  /** Exact recipient registry record observed at admission, if registered. */
  readonly to_registration_value?: string;
  /** Verified in the task admission transaction, not supplied by the sender. */
  readonly from_session_tag?: string;
  readonly from_registration_value?: string;
  readonly to_runtime_mapping_key?: string;
  readonly to_runtime_mapping_value?: string;
  /**
   * ID-5: the provisional registration attempt whose pending evidence supplied
   * the to_runtime mapping. It binds only while
   * SESSION_KEYS.runtimeAttemptPublished(attempt) exists.
   */
  readonly to_runtime_attempt?: string;
  /** Exact mapping key/value checked by Redis at admission; absent for unbound transports. */
  readonly from_runtime_mapping_key?: string;
  readonly from_runtime_mapping_value?: string;
}

/** Pure: the first 160 characters of the content, collapsed to one line. */
export const taskSubject = (content: string): string =>
  content.replace(/\s+/gu, " ").trim().slice(0, TASK_SUBJECT_MAX);

export const admitTaskLedgerEntry = (raw: string | null): TaskLedgerEntry | null => {
  if (raw === null) return null;
  try {
    const v = JSON.parse(raw) as Record<string, unknown>;
    return typeof v?.from === "string" && typeof v.to === "string" && typeof v.subject === "string" && typeof v.sent_at === "string"
      ? Object.freeze({ from: v.from, to: v.to, subject: v.subject, sent_at: v.sent_at,
          ...(typeof v.original_to === "string" ? { original_to: v.original_to } : {}),
          ...(typeof v.task_id === "string" ? { task_id: v.task_id } : {}),
          ...(typeof v.from_session_tag === "string" ? { from_session_tag: v.from_session_tag } : {}),
          ...(typeof v.from_registration_value === "string" ? { from_registration_value: v.from_registration_value } : {}),
          ...(typeof v.to_runtime_mapping_key === "string" && typeof v.to_runtime_mapping_value === "string"
            ? { to_runtime_mapping_key: v.to_runtime_mapping_key, to_runtime_mapping_value: v.to_runtime_mapping_value } : {}),
          ...(typeof v.to_runtime_attempt === "string" ? { to_runtime_attempt: v.to_runtime_attempt } : {}),
          ...(typeof v.to_registration_value === "string" ? { to_registration_value: v.to_registration_value } : {}),
          ...(typeof v.from_runtime_mapping_key === "string" && typeof v.from_runtime_mapping_value === "string"
            ? { from_runtime_mapping_key: v.from_runtime_mapping_key, from_runtime_mapping_value: v.from_runtime_mapping_value } : {}) })
      : null;
  } catch {
    return null;
  }
};
