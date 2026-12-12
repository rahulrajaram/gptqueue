/**
 * Watchdog schema 2 ("dormant with work"), functional core. Pure.
 *
 * Schema 1 watches one root's leads with rules 1-5 (core/watchdog.ts). Schema 2
 * watches several supervisor groups and applies one rule: a lead that is not
 * inside a turn while it holds open work, for `dormant` minutes, is reported
 * to its supervisor (rule 6); if it is still dormant on the same work
 * `escalate_after` minutes after that reminder, it is escalated (rule 7).
 * A lead with no open work is never reported, however long it idles.
 *
 * Open work, from gptqueue's own records only:
 * - inbox: an unclaimed `type: "task"` message (not from gptqueue-system);
 * - claim: a claimed batch that was never acknowledged;
 * - assignment: a correlated task from the lead's supervisor with no
 *   `in_reply_to` reply, younger than `assignment_max_age` minutes, and sent
 *   after the lead's latest correlated request to that supervisor (a later
 *   request hands the turn back to the supervisor).
 *
 * Supervisors also send notices as tasks that never get a reply, so an
 * assignment is weaker evidence than an unclaimed task or a held claim: it is
 * reported at most once (its fire keys name the item, not the dormant
 * episode), and it ages out.
 *
 * Turn state is the progress signal: `running` is never dormant. A lead with
 * no turn state (a runtime without turn hooks) can only be judged by its
 * unclaimed inbox, because nothing shows whether it is working on a claim or
 * an assignment.
 */
import { SYSTEM_SENDER } from "./keys.js";
import type { BusyMarker, TurnState } from "./turn-state.js";
import { capPlan, DATA_PREFIX, ESCALATION_LOG_TARGET, NOTICE_SUFFIX, WATCHDOG_PREFIX, type FiredKeys, type OutstandingRequest, type RecipientCapacity, type WatchdogAction, type WatchdogPlan } from "./watchdog.js";

const assertNever = (value: never): never => {
  throw new Error(`Unhandled watchdog value: ${JSON.stringify(value)}`);
};

// ---------------------------------------------------------------- config

export type LeadRuntime = "claude" | "codex" | "pi" | "agy";
/**
 * A lead entry: a mailbox name, or an object naming it with optional facts for
 * other readers of the same file (a pane watcher). The watchdog itself uses
 * only `name`; other keys are admitted and ignored.
 */
export interface LeadEntry {
  readonly name: string;
  /** tmux pane id, e.g. "%25". */
  readonly pane?: string;
  readonly runtime?: LeadRuntime;
}

export interface WatchdogGroup {
  /** The supervisor (super-orchestrator) mailbox that receives this group's reminders. */
  readonly soa: string;
  /** Lead mailbox names, in config order (may be empty only when `paused: true`). */
  readonly leads: readonly string[];
  /** The admitted lead entries (same order as `leads`). */
  readonly entries: readonly LeadEntry[];
  /** Escalation mailbox; null writes escalations to the log (and the operator alert sink) only. */
  readonly escalate_to: string | null;
  /** Explicit group pause (`f-3497`); omitted on active groups. */
  readonly paused?: true;
}

export interface WatchdogConfigV2 {
  readonly schema_version: 2;
  readonly groups: readonly WatchdogGroup[];
  /** `assignment_max_age` defaults to 1440 (24 h); 0 disables the assignment signal. */
  readonly thresholds_min: Readonly<{ dormant: number; escalate_after: number; assignment_max_age: number }>;
  readonly max_actions_per_run: number;
  readonly max_reminders_per_recipient_per_hour: number;
}

/** Supervisor tasks older than this (minutes) are no longer open work. */
export const DEFAULT_ASSIGNMENT_MAX_AGE_MIN = 1440;

export type ConfigV2Admission =
  | Readonly<{ ok: true; config: WatchdogConfigV2 }>
  | Readonly<{ ok: false; error: "config_invalid"; reason: string }>;

/** Names gptqueue reserves: its own sender, and the escalation log target (never a mailbox to deliver to). */
export const RESERVED_NAMES: ReadonlySet<string> = new Set([SYSTEM_SENDER, ESCALATION_LOG_TARGET]);
const isName = (v: unknown): v is string => typeof v === "string" && v.length > 0;
/** A configurable mailbox: a non-empty name that gptqueue does not reserve. */
const isMailbox = (v: unknown): v is string => isName(v) && !RESERVED_NAMES.has(v);
const isMinutes = (v: unknown): v is number => typeof v === "number" && Number.isFinite(v) && v >= 0;
const invalid = (reason: string): ConfigV2Admission => Object.freeze({ ok: false, error: "config_invalid", reason });

type GroupAdmission = Readonly<{ ok: true; group: WatchdogGroup }> | Readonly<{ ok: false; reason: string }>;
type EntryAdmission = Readonly<{ ok: true; entry: LeadEntry }> | Readonly<{ ok: false; reason: string }>;

const RUNTIMES: ReadonlySet<string> = new Set<LeadRuntime>(["claude", "codex", "pi", "agy"]);
const PANE = /^%\d+$/u;

const admitEntry = (value: unknown, where: string): EntryAdmission => {
  if (isMailbox(value)) return { ok: true, entry: Object.freeze({ name: value }) };
  if (typeof value !== "object" || value === null || Array.isArray(value)) return { ok: false, reason: `${where} must be a mailbox name or an object with a name` };
  const e = value as Record<string, unknown>;
  if (!isMailbox(e.name)) return { ok: false, reason: `${where}.name must be a mailbox name (not a reserved name)` };
  if (e.pane !== undefined && (typeof e.pane !== "string" || !PANE.test(e.pane))) return { ok: false, reason: `${where}.pane must be a tmux pane id like %25` };
  if (e.runtime !== undefined && (typeof e.runtime !== "string" || !RUNTIMES.has(e.runtime))) return { ok: false, reason: `${where}.runtime must be claude, codex, pi or agy` };
  return {
    ok: true,
    entry: Object.freeze({ name: e.name, ...(e.pane === undefined ? {} : { pane: e.pane as string }), ...(e.runtime === undefined ? {} : { runtime: e.runtime as LeadRuntime }) }),
  };
};

const admitGroup = (value: unknown, index: number): GroupAdmission => {
  const where = `groups[${index}]`;
  if (typeof value !== "object" || value === null || Array.isArray(value)) return { ok: false, reason: `${where} is not an object` };
  const g = value as Record<string, unknown>;
  if (!isMailbox(g.soa)) return { ok: false, reason: `${where}.soa must be a mailbox name (not a reserved name)` };
  if (g.paused !== undefined && typeof g.paused !== "boolean") return { ok: false, reason: `${where}.paused must be a boolean` };
  const paused = g.paused === true;
  if (!Array.isArray(g.leads) || (!paused && g.leads.length === 0)) {
    return { ok: false, reason: `${where}.leads must be a non-empty list of lead entries` };
  }
  const admitted = g.leads.map((value, i) => admitEntry(value, `${where}.leads[${i}]`));
  const refused = admitted.find((a): a is Extract<EntryAdmission, { ok: false }> => !a.ok);
  if (refused) return { ok: false, reason: refused.reason };
  // A lead listed twice in one group keeps its first entry.
  const entries = admitted
    .map((a) => (a as Extract<EntryAdmission, { ok: true }>).entry)
    .filter((entry, i, all) => all.findIndex((other) => other.name === entry.name) === i);
  const escalateTo = g.escalate_to ?? null;
  if (escalateTo !== null && !isMailbox(escalateTo)) return { ok: false, reason: `${where}.escalate_to must be a mailbox name (not a reserved name) or null` };
  const leads = entries.map((e) => e.name);
  if (leads.includes(g.soa)) return { ok: false, reason: `${where}: the supervisor cannot be its own lead` };
  return {
    ok: true,
    group: Object.freeze({
      soa: g.soa,
      leads: Object.freeze(leads),
      entries: Object.freeze(entries),
      escalate_to: escalateTo,
      ...(paused ? { paused: true as const } : {}),
    }),
  };
};

/** Admit a parsed schema-2 watchdog.json. Every lead belongs to exactly one group. */
export const admitWatchdogConfigV2 = (value: unknown): ConfigV2Admission => {
  if (typeof value !== "object" || value === null || Array.isArray(value)) return invalid("config is not an object");
  const v = value as Record<string, unknown>;
  if (v.schema_version !== 2) return invalid("schema_version must be 2");
  if (!Array.isArray(v.groups) || v.groups.length === 0) return invalid("groups must be a non-empty list");
  const admitted = v.groups.map(admitGroup);
  const refused = admitted.find((a): a is Extract<GroupAdmission, { ok: false }> => !a.ok);
  if (refused) return invalid(refused.reason);
  const groups = admitted.map((a) => (a as Extract<GroupAdmission, { ok: true }>).group);
  const all = groups.flatMap((g) => g.leads);
  const twice = all.find((lead, i) => all.indexOf(lead) !== i);
  if (twice !== undefined) return invalid(`lead ${twice} is listed in more than one group`);
  const t = v.thresholds_min as Record<string, unknown> | undefined;
  if (typeof t !== "object" || t === null || !isMinutes(t.dormant) || !isMinutes(t.escalate_after)) {
    return invalid("thresholds_min needs non-negative dormant and escalate_after");
  }
  // At 0 a dormancy whose start is clamped to each pass's clock would re-fire under a fresh key every pass.
  if (t.dormant < 1) return invalid("thresholds_min.dormant must be at least 1 minute");
  const maxAge = t.assignment_max_age ?? DEFAULT_ASSIGNMENT_MAX_AGE_MIN;
  if (!isMinutes(maxAge)) return invalid("thresholds_min.assignment_max_age must be non-negative minutes");
  const cap = v.max_actions_per_run;
  if (typeof cap !== "number" || !Number.isInteger(cap) || cap < 1) return invalid("max_actions_per_run must be a positive integer");
  const perRecipient = v.max_reminders_per_recipient_per_hour ?? 6;
  if (typeof perRecipient !== "number" || !Number.isInteger(perRecipient) || perRecipient < 1 || perRecipient > 60) {
    return invalid("max_reminders_per_recipient_per_hour must be an integer from 1 to 60");
  }
  return Object.freeze({
    ok: true,
    config: Object.freeze({
      schema_version: 2,
      groups: Object.freeze(groups),
      thresholds_min: Object.freeze({ dormant: t.dormant, escalate_after: t.escalate_after, assignment_max_age: maxAge }),
      max_actions_per_run: cap,
      max_reminders_per_recipient_per_hour: perRecipient,
    }),
  });
};

// ---------------------------------------------------------------- inputs

export type WorkKind = "inbox" | "claim" | "assignment";
/** One item of open work; `at` is when it became open (sent, or claimed). */
export type WorkItem = Readonly<{ kind: WorkKind; id: string; at: string; subject: string }>;

/** Everything gptqueue records about one lead, as read by the shell. */
export type LeadEvidence = Readonly<{
  turn: TurnState | null;
  /** Oldest unclaimed task in the lead's inbox (gptqueue-system's own notices excluded). */
  inbox: WorkItem | null;
  /** Oldest claim the lead holds without an acknowledgement. */
  claim: WorkItem | null;
  /** Correlated, unanswered requests that involve the lead (either direction). */
  requests: readonly OutstandingRequest[];
  /** A live busy marker: the lead's work runs in a headless worker. Absent means none. */
  busy?: BusyMarker | null;
}>;

/** Untrusted message fields are shortened before they enter a notice. */
export const SUBJECT_MAX = 200;
const clip = (s: string): string => (s.length > SUBJECT_MAX ? `${s.slice(0, SUBJECT_MAX)}…` : s);

/** Pure: read one raw inbox entry; only parseable `task` messages from someone other than gptqueue-system count. */
export const inboxWork = (raw: string): WorkItem | null => {
  try {
    const m = JSON.parse(raw) as Record<string, unknown>;
    if (m.type !== "task" || m.from === SYSTEM_SENDER || !isName(m.id) || typeof m.timestamp !== "string" || Number.isNaN(Date.parse(m.timestamp))) return null;
    const payload = m.payload as Record<string, unknown> | undefined;
    const content = typeof payload?.content === "string" ? payload.content : "";
    return Object.freeze({ kind: "inbox", id: m.id, at: new Date(Date.parse(m.timestamp)).toISOString(), subject: clip(content) });
  } catch {
    return null;
  }
};

/** Pure: read one claim record from the claims hash. */
export const claimWork = (claimId: string, raw: string | null): WorkItem | null => {
  if (raw === null) return null;
  try {
    const c = JSON.parse(raw) as Record<string, unknown>;
    if (typeof c.claimed_at !== "string" || Number.isNaN(Date.parse(c.claimed_at))) return null;
    const tasks = Array.isArray(c.tasks) ? c.tasks.length : 0;
    return Object.freeze({ kind: "claim", id: claimId, at: new Date(Date.parse(c.claimed_at)).toISOString(), subject: `${tasks} task(s) claimed, not acknowledged` });
  } catch {
    return null;
  }
};

const ms = (iso: string): number => Date.parse(iso);
const oldestWork = (items: readonly WorkItem[]): WorkItem | undefined =>
  [...items].sort((a, b) => ms(a.at) - ms(b.at) || a.id.localeCompare(b.id))[0];

/**
 * Pure: the supervisor's open assignment to this lead, if any. An assignment
 * sent before the lead's latest request to the supervisor has been handed back
 * (the lead asked something since), so it is not the lead's open work.
 */
export const openAssignment = (lead: string, soa: string, requests: readonly OutstandingRequest[], now: Date, maxAgeMin: number): WorkItem | null => {
  if (maxAgeMin <= 0) return null;
  const oldestAllowed = now.getTime() - maxAgeMin * 60_000;
  const handedBack = requests
    .filter((r) => r.sender === lead && r.recipient === soa)
    .reduce((latest, r) => Math.max(latest, ms(r.sent_at)), Number.NEGATIVE_INFINITY);
  const open = requests
    .filter((r) => r.sender === soa && r.recipient === lead && ms(r.sent_at) > handedBack && ms(r.sent_at) >= oldestAllowed)
    .map((r): WorkItem => Object.freeze({ kind: "assignment", id: r.task_id, at: r.sent_at, subject: clip(r.subject) }));
  return oldestWork(open) ?? null;
};

// ---------------------------------------------------------------- state

export type DormancyState =
  | Readonly<{ kind: "running"; since: string }>
  /** Not inside a turn while holding open work since `since`. */
  /** `observed_by`: the external observer's label when the idle state came from one, not from hooks. */
  | Readonly<{ kind: "dormant"; turn: "idle" | "unknown"; work: WorkItem; since: string; observed_by?: string }>
  /** Not inside a turn and no open work: never reported. */
  | Readonly<{ kind: "quiet"; turn: "idle" | "unknown" }>
  /** Not inside a turn, but an observer reports a live headless worker: claims and assignments are its work. */
  | Readonly<{ kind: "busy"; until: string; by: string; reason: string }>;

export type DormancyReport = Readonly<{ lead: string; soa: string; escalate_to: string | null; state: DormancyState }>;

/**
 * Last resort for a time that is still in the future (a sender's envelope timestamp with no
 * server-side send time): never report a dormancy that starts after now. The shell prefers the
 * server-side send time, so this applies only to tasks without an outstanding-reply key.
 */
const clampToNow = (w: WorkItem | null, now: Date): WorkItem | null =>
  w === null || ms(w.at) <= now.getTime() ? w : Object.freeze({ ...w, at: now.toISOString() });

/**
 * Pure: one lead's dormancy state. A live busy marker exempts claims and assignments (the worker
 * holds them); an unclaimed inbox task still counts, since nobody is reading the mail.
 */
export const deriveDormancy = (lead: string, soa: string, raw: LeadEvidence, now: Date, assignmentMaxAgeMin: number = DEFAULT_ASSIGNMENT_MAX_AGE_MIN): DormancyState => {
  const evidence: LeadEvidence = { ...raw, inbox: clampToNow(raw.inbox, now), claim: clampToNow(raw.claim, now) };
  const { turn } = evidence;
  const busy = evidence.busy ?? null;
  const busyState = (): DormancyState | null =>
    busy === null ? null : Object.freeze({ kind: "busy", until: busy.until, by: busy.source_label, reason: busy.reason });
  if (turn === null) {
    if (evidence.inbox === null && busy !== null) return busyState()!;
    // Without turn state only an unclaimed task proves nobody is working on it.
    return evidence.inbox === null
      ? Object.freeze({ kind: "quiet", turn: "unknown" })
      : Object.freeze({ kind: "dormant", turn: "unknown", work: evidence.inbox, since: evidence.inbox.at });
  }
  switch (turn.phase) {
    case "running":
      return Object.freeze({ kind: "running", since: turn.since });
    case "idle": {
      const assignment = busy === null ? openAssignment(lead, soa, evidence.requests, now, assignmentMaxAgeMin) : null;
      const claim = busy === null ? evidence.claim : null;
      const work = oldestWork([evidence.inbox, claim, assignment].filter((w): w is WorkItem => w !== null));
      if (work === undefined) return busyState() ?? Object.freeze({ kind: "quiet", turn: "idle" });
      // Dormancy starts when both hold: the lead stopped, and the work was open.
      const since = ms(work.at) > ms(turn.since) ? work.at : turn.since;
      const observedBy = turn.source === "external" && turn.source_label !== undefined ? { observed_by: turn.source_label } : {};
      return Object.freeze({ kind: "dormant", turn: "idle", work, since, ...observedBy });
    }
    default:
      return assertNever(turn.phase);
  }
};

// ---------------------------------------------------------------- plan

type Dormant = Extract<DormancyState, { kind: "dormant" }>;
/**
 * Every item is reported once (its fire keys name the item, not the dormant
 * episode); escalation is limited to the episode that was reminded. Keying by
 * the episode start would re-fire when the start moves (an observer's record
 * expiring, a turn report landing late) without anything having changed.
 */
const scope = (s: Dormant): string => `${s.work.kind}:${s.work.id}`;
const remindKey = (lead: string, s: Dormant): string => `dormant:${lead}:${scope(s)}`;
const escalateKey = (lead: string, s: Dormant): string => `dormant-escalate:${lead}:${scope(s)}`;

/** Pure: every fire key `planDormantActions` may consult. */
export const candidateDormantFireKeys = (reports: readonly DormancyReport[]): string[] =>
  reports.flatMap(({ lead, state }) => (state.kind === "dormant" ? [remindKey(lead, state), escalateKey(lead, state)] : []));

const minutesBetween = (fromIso: string, now: Date): number => (now.getTime() - ms(fromIso)) / 60_000;

const withText = (a: Omit<WatchdogAction, "text">, directive: string, data: Readonly<Record<string, string>>): WatchdogAction =>
  Object.freeze({ ...a, text: `${WATCHDOG_PREFIX}${directive}${NOTICE_SUFFIX} ${DATA_PREFIX}${JSON.stringify(data)}` });

const reportActions = ({ lead, soa, escalate_to, state }: DormancyReport, config: WatchdogConfigV2, fired: FiredKeys, now: Date): WatchdogAction[] => {
  if (state.kind !== "dormant") return [];
  const dormantMin = Math.floor(minutesBetween(state.since, now));
  const data = {
    lead, work_kind: state.work.kind, work_id: state.work.id, subject: state.work.subject, work_since: state.work.at, dormant_since: state.since, turn: state.turn,
    ...(state.observed_by === undefined ? {} : { idle_observed_by: state.observed_by }),
  };
  const remindedAt = fired.get(remindKey(lead, state));
  if (remindedAt === undefined) {
    return dormantMin >= config.thresholds_min.dormant
      ? [withText({ kind: "remind", rule: 6, to: soa, fire_key: remindKey(lead, state), lead, task_id: state.work.id, since: state.since },
        `your lead ${lead} has been dormant for ${dormantMin} min while holding open work (described in the data below). Check on it, reassign the work, or tell ${lead} how to proceed.`, data)]
      : [];
  }
  // Escalate only within the episode that was reminded: if the lead ran after the reminder (the dormancy
  // restarted later), the supervisor acted, and a later episode on the same assignment is not escalated.
  // An unreadable fired record reads as the epoch: it cannot time the reminder, so the episode does
  // (escalate at since + dormant + escalate_after) rather than staying silent.
  const untimeable = ms(remindedAt) <= 0;
  const reminded = untimeable ? new Date(ms(state.since) + config.thresholds_min.dormant * 60_000).toISOString() : remindedAt;
  const sameEpisode = untimeable || ms(state.since) <= ms(remindedAt);
  return sameEpisode && minutesBetween(reminded, now) >= config.thresholds_min.escalate_after
    ? [withText({ kind: "escalate", rule: 7, to: escalate_to ?? ESCALATION_LOG_TARGET, fire_key: escalateKey(lead, state), lead, task_id: state.work.id, since: state.since },
      `lead ${lead} under supervisor ${soa} has been dormant for ${dormantMin} min while holding open work; a reminder to ${soa} changed nothing.`, { ...data, supervisor: soa, reminded_at: remindedAt })]
    : [];
};

/** Pure: rules 6 and 7. Drops fired and pending keys, orders oldest condition first, applies the recipient cap, caps the run. */
export const planDormantActions = (
  reports: readonly DormancyReport[], config: WatchdogConfigV2, fired: FiredKeys, now: Date, pending: ReadonlySet<string> = new Set(),
  capacity: RecipientCapacity = new Map(),
): WatchdogPlan => {
  const candidates = reports
    .flatMap((r) => reportActions(r, config, fired, now))
    .filter((a) => !fired.has(a.fire_key) && !pending.has(a.fire_key))
    .sort((a, b) => ms(a.since) - ms(b.since) || a.fire_key.localeCompare(b.fire_key));
  return capPlan(candidates, config.max_actions_per_run, capacity);
};
