/** Watchdog schema 2 ("dormant with work", rules 6-7): pure core. */
import { describe, expect, it } from "vitest";
import {
  admitWatchdogConfigV2,
  candidateDormantFireKeys,
  claimWork,
  deriveDormancy,
  inboxWork,
  openAssignment,
  planDormantActions,
  SUBJECT_MAX,
  type DormancyReport,
  type LeadEvidence,
  type WatchdogConfigV2,
  type WorkItem,
} from "../src/core/watchdog-dormant.js";
import { DATA_PREFIX, ESCALATION_LOG_TARGET, NOTICE_SUFFIX, WATCHDOG_PREFIX, type OutstandingRequest } from "../src/core/watchdog.js";
import { SYSTEM_SENDER } from "../src/core/keys.js";
import type { BusyMarker, TurnState } from "../src/core/turn-state.js";

const T0 = Date.parse("2030-01-01T00:00:00.000Z");
const at = (min: number): string => new Date(T0 + min * 60_000).toISOString();
const now = (min: number): Date => new Date(T0 + min * 60_000);

const turn = (phase: TurnState["phase"], sinceMin: number, agent = "lead-a"): TurnState =>
  ({ agent, phase, since: at(sinceMin), reported_at: at(sinceMin), runtime: "claude", session_id: "s-1", turn_id: null, source: "hook" });
const req = (sender: string, recipient: string, task: string, sentMin: number): OutstandingRequest =>
  ({ sender, recipient, task_id: task, sent_at: at(sentMin), subject: `subject ${task}` });
const work = (kind: WorkItem["kind"], id: string, atMin: number): WorkItem => ({ kind, id, at: at(atMin), subject: `subject ${id}` });
const evidence = (over: Partial<LeadEvidence> = {}): LeadEvidence => ({ turn: null, inbox: null, claim: null, requests: [], ...over });

const config: WatchdogConfigV2 = {
  schema_version: 2,
  groups: [
    { soa: "soa-1", leads: ["lead-a", "lead-b"], entries: [{ name: "lead-a" }, { name: "lead-b" }], escalate_to: "manager" },
    { soa: "soa-2", leads: ["lead-c"], entries: [{ name: "lead-c" }], escalate_to: null },
  ],
  thresholds_min: { dormant: 15, escalate_after: 15, assignment_max_age: 1440 },
  max_actions_per_run: 20,
  max_reminders_per_recipient_per_hour: 6,
};

describe("schema 2 config admission", () => {
  it("admits a valid config and defaults escalate_to to null", () => {
    const raw = { ...config, groups: [{ soa: "soa-1", leads: ["lead-a"] }], thresholds_min: { dormant: 15, escalate_after: 15 } };
    const admitted = admitWatchdogConfigV2(raw);
    expect(admitted).toEqual({ ok: true, config: { ...config, groups: [{ soa: "soa-1", leads: ["lead-a"], entries: [{ name: "lead-a" }], escalate_to: null }] } });
    expect(admitted.ok && Object.isFrozen(admitted.config.groups[0])).toBe(true);
  });

  it("admits lead objects with an optional pane and runtime, ignoring other keys", () => {
    const admitted = admitWatchdogConfigV2({ ...config, groups: [{ soa: "s", leads: [
      { name: "a", pane: "%25", runtime: "pi", state_file: "/x/STATE.md" }, "b", { name: "c" },
    ] }] });
    expect(admitted.ok && admitted.config.groups[0]).toEqual({
      soa: "s", leads: ["a", "b", "c"], entries: [{ name: "a", pane: "%25", runtime: "pi" }, { name: "b" }, { name: "c" }], escalate_to: null,
    });
  });

  it("dedupes a lead repeated inside one group", () => {
    const admitted = admitWatchdogConfigV2({ ...config, groups: [{ soa: "s", leads: ["a", "a"], escalate_to: null }] });
    expect(admitted.ok && admitted.config.groups[0]!.leads).toEqual(["a"]);
  });

  it("f-3497: admits an explicitly paused group with empty or retained leads and rejects non-boolean paused", () => {
    const emptyPaused = admitWatchdogConfigV2({ ...config, groups: [{ soa: "soa-paused", leads: [], paused: true, escalate_to: null }] });
    expect(emptyPaused).toEqual({
      ok: true,
      config: { ...config, groups: [{ soa: "soa-paused", leads: [], entries: [], escalate_to: null, paused: true }] },
    });
    const unpausedFalse = admitWatchdogConfigV2({ ...config, groups: [{ soa: "soa-1", leads: ["lead-a"], paused: false }] });
    expect(unpausedFalse.ok && unpausedFalse.config.groups[0]!.paused).toBeUndefined();
    expect(admitWatchdogConfigV2({ ...config, groups: [{ soa: "soa-1", leads: [], paused: false }] })).toMatchObject({ ok: false });
    expect(admitWatchdogConfigV2({ ...config, groups: [{ soa: "soa-1", leads: ["lead-a"], paused: "yes" }] })).toMatchObject({ ok: false });
  });

  it.each([
    ["not an object", 7],
    ["schema 1", { ...config, schema_version: 1 }],
    ["no groups", { ...config, groups: [] }],
    ["group without soa", { ...config, groups: [{ leads: ["a"] }] }],
    ["group without leads", { ...config, groups: [{ soa: "s", leads: [] }] }],
    ["non-string lead", { ...config, groups: [{ soa: "s", leads: ["a", 3] }] }],
    ["lead object without a name", { ...config, groups: [{ soa: "s", leads: [{ pane: "%1" }] }] }],
    ["reserved supervisor name", { ...config, groups: [{ soa: SYSTEM_SENDER, leads: ["a"] }] }],
    ["reserved lead name", { ...config, groups: [{ soa: "s", leads: [ESCALATION_LOG_TARGET] }] }],
    ["reserved lead object name", { ...config, groups: [{ soa: "s", leads: [{ name: SYSTEM_SENDER }] }] }],
    ["escalation to the log sentinel", { ...config, groups: [{ soa: "s", leads: ["a"], escalate_to: ESCALATION_LOG_TARGET }] }],
    ["bad pane id", { ...config, groups: [{ soa: "s", leads: [{ name: "a", pane: "25" }] }] }],
    ["unknown runtime", { ...config, groups: [{ soa: "s", leads: [{ name: "a", runtime: "opencode" }] }] }],
    ["a lead object in two groups", { ...config, groups: [{ soa: "s1", leads: [{ name: "a" }] }, { soa: "s2", leads: ["a"] }] }],
    ["bad escalate_to", { ...config, groups: [{ soa: "s", leads: ["a"], escalate_to: 4 }] }],
    ["supervisor as its own lead", { ...config, groups: [{ soa: "s", leads: ["s"] }] }],
    ["a lead in two groups", { ...config, groups: [{ soa: "s1", leads: ["a"] }, { soa: "s2", leads: ["a"] }] }],
    ["missing threshold", { ...config, thresholds_min: { dormant: 15 } }],
    ["negative threshold", { ...config, thresholds_min: { dormant: -1, escalate_after: 15 } }],
    ["dormant below 1 minute", { ...config, thresholds_min: { dormant: 0, escalate_after: 15 } }],
    ["bad assignment age", { ...config, thresholds_min: { dormant: 15, escalate_after: 15, assignment_max_age: "1d" } }],
    ["bad cap", { ...config, max_actions_per_run: 0 }],
    ["recipient rate 61", { ...config, max_reminders_per_recipient_per_hour: 61 }],
  ])("rejects %s", (_label, value) => {
    const admitted = admitWatchdogConfigV2(value);
    expect(admitted.ok).toBe(false);
    expect(!admitted.ok && admitted.error).toBe("config_invalid");
  });
});

describe("work evidence parsing", () => {
  const msg = (over: Record<string, unknown>) => JSON.stringify({ id: "m1", from: "soa-1", to: "lead-a", timestamp: at(3), type: "task", payload: { content: "do X" }, ...over });

  it("counts an unclaimed task", () => {
    expect(inboxWork(msg({}))).toEqual({ kind: "inbox", id: "m1", at: at(3), subject: "do X" });
  });

  it.each([
    ["a status message", msg({ type: "status" })],
    ["a result", msg({ type: "result" })],
    ["gptqueue-system's own notice", msg({ from: SYSTEM_SENDER })],
    ["a message without a valid time", msg({ timestamp: "never" })],
    ["a message without an id", msg({ id: "" })],
    ["unparseable JSON", "{nope"],
  ])("ignores %s", (_label, raw) => {
    expect(inboxWork(raw)).toBeNull();
  });

  it("clips a long subject", () => {
    const subject = inboxWork(msg({ payload: { content: "x".repeat(SUBJECT_MAX + 50) } }))?.subject ?? "";
    expect(subject.length).toBe(SUBJECT_MAX + 1);
    expect(subject.endsWith("…")).toBe(true);
  });

  it("reads a claim's time and size", () => {
    expect(claimWork("c1", JSON.stringify({ claimed_at: at(2), tasks: ["a", "b"] })))
      .toEqual({ kind: "claim", id: "c1", at: at(2), subject: "2 task(s) claimed, not acknowledged" });
    expect(claimWork("c1", null)).toBeNull();
    expect(claimWork("c1", JSON.stringify({ tasks: [] }))).toBeNull();
    expect(claimWork("c1", "{bad")).toBeNull();
  });
});

describe("open assignment from the supervisor", () => {
  it("is the oldest unanswered supervisor task", () => {
    expect(openAssignment("lead-a", "soa-1", [req("soa-1", "lead-a", "t2", 5), req("soa-1", "lead-a", "t1", 2)], now(10), 1440)?.id).toBe("t1");
  });

  it("is handed back by a later request from the lead to the supervisor", () => {
    const requests = [req("soa-1", "lead-a", "t1", 2), req("lead-a", "soa-1", "q1", 4), req("soa-1", "lead-a", "t2", 6)];
    expect(openAssignment("lead-a", "soa-1", requests, now(10), 1440)?.id).toBe("t2");
    expect(openAssignment("lead-a", "soa-1", requests.slice(0, 2), now(10), 1440)).toBeNull();
  });

  it("ignores tasks from anyone else and requests to anyone else", () => {
    const requests = [req("other", "lead-a", "t1", 2), req("lead-a", "old-soa", "q1", 4), req("soa-1", "lead-b", "t3", 1)];
    expect(openAssignment("lead-a", "soa-1", requests, now(10), 1440)).toBeNull();
    expect(openAssignment("lead-a", "soa-1", [req("soa-1", "lead-a", "t1", 2), req("lead-a", "old-soa", "q1", 4)], now(10), 1440)?.id).toBe("t1");
  });
});

describe("assignment age", () => {
  it("ignores supervisor tasks older than assignment_max_age, and all of them at 0", () => {
    const requests = [req("soa-1", "lead-a", "old", 0), req("soa-1", "lead-a", "new", 50)];
    expect(openAssignment("lead-a", "soa-1", requests, now(60), 30)?.id).toBe("new");
    expect(openAssignment("lead-a", "soa-1", requests, now(100), 30)).toBeNull();
    expect(openAssignment("lead-a", "soa-1", requests, now(60), 0)).toBeNull();
  });
});

describe("deriveDormancy", () => {
  const busy: BusyMarker = { until: at(120), source_label: "sentinel", reason: "worker is running", set_at: at(0) };

  it("is running inside a turn, even with open work", () => {
    expect(deriveDormancy("lead-a", "soa-1", evidence({ turn: turn("running", 1), inbox: work("inbox", "m1", 0) }), now(60)))
      .toEqual({ kind: "running", since: at(1) });
  });

  it("is quiet when idle with no open work", () => {
    expect(deriveDormancy("lead-a", "soa-1", evidence({ turn: turn("idle", 0) }), now(60))).toEqual({ kind: "quiet", turn: "idle" });
  });

  it.each([
    ["a claim", { claim: work("claim", "c1", 2) }],
    ["an assignment", { requests: [req("soa-1", "lead-a", "t1", 1)] }],
    ["no open work", {}],
  ])("reports busy instead of dormant with %s and no inbox", (_label, openWork) => {
    expect(deriveDormancy("lead-a", "soa-1", evidence({ turn: turn("idle", 0), busy, ...openWork }), now(60)))
      .toEqual({ kind: "busy", until: busy.until, by: "sentinel", reason: busy.reason });
  });

  it("reports busy without turn state when there is no inbox", () => {
    expect(deriveDormancy("lead-a", "soa-1", evidence({ busy }), now(60)))
      .toEqual({ kind: "busy", until: busy.until, by: "sentinel", reason: busy.reason });
  });

  it.each([turn("idle", 5), null])("still counts an inbox task while busy (turn %j)", (state) => {
    expect(deriveDormancy("lead-a", "soa-1", evidence({
      turn: state, busy, inbox: work("inbox", "m1", 10), claim: work("claim", "c1", 2), requests: [req("soa-1", "lead-a", "t1", 1)],
    }), now(60))).toEqual({ kind: "dormant", turn: state === null ? "unknown" : "idle", work: work("inbox", "m1", 10), since: at(10) });
  });

  it("is dormant from the later of idle start and the work's arrival", () => {
    expect(deriveDormancy("lead-a", "soa-1", evidence({ turn: turn("idle", 0), inbox: work("inbox", "m1", 5) }), now(60)))
      .toEqual({ kind: "dormant", turn: "idle", work: work("inbox", "m1", 5), since: at(5) });
    expect(deriveDormancy("lead-a", "soa-1", evidence({ turn: turn("idle", 9), claim: work("claim", "c1", 5) }), now(60)))
      .toEqual({ kind: "dormant", turn: "idle", work: work("claim", "c1", 5), since: at(9) });
  });

  it("picks the oldest of inbox, claim and assignment", () => {
    const state = deriveDormancy("lead-a", "soa-1", evidence({
      turn: turn("idle", 10), inbox: work("inbox", "m1", 8), claim: work("claim", "c1", 6), requests: [req("soa-1", "lead-a", "t1", 4)],
    }), now(60));
    expect(state.kind === "dormant" && state.work.kind).toBe("assignment");
  });

  it("never starts a dormancy in the future (fallback for a task without a server-side send time)", () => {
    expect(deriveDormancy("lead-a", "soa-1", evidence({ turn: turn("idle", 0), inbox: work("inbox", "m1", 500) }), now(60)))
      .toMatchObject({ kind: "dormant", since: at(60), work: { at: at(60) } });
  });

  it("without turn state, judges only the unclaimed inbox", () => {
    expect(deriveDormancy("lead-a", "soa-1", evidence({ inbox: work("inbox", "m1", 2) }), now(60)))
      .toEqual({ kind: "dormant", turn: "unknown", work: work("inbox", "m1", 2), since: at(2) });
    expect(deriveDormancy("lead-a", "soa-1", evidence({ claim: work("claim", "c1", 2), requests: [req("soa-1", "lead-a", "t1", 1)] }), now(60)))
      .toEqual({ kind: "quiet", turn: "unknown" });
  });
});

describe("planDormantActions (rules 6 and 7)", () => {
  const dormant = (lead: string, soa: string, escalateTo: string | null, sinceMin: number, id = "m1"): DormancyReport =>
    ({ lead, soa, escalate_to: escalateTo, state: { kind: "dormant", turn: "idle", work: work("inbox", id, sinceMin), since: at(sinceMin) } });
  const none = new Map<string, string>();
  const remindKey = (lead: string, id: string) => `dormant:${lead}:inbox:${id}`;

  it("reminds the supervisor once the lead is dormant for the threshold", () => {
    const r = dormant("lead-a", "soa-1", "manager", 0);
    expect(planDormantActions([r], config, none, now(14)).actions).toEqual([]);
    const [action] = planDormantActions([r], config, none, now(15)).actions;
    expect(action).toMatchObject({ kind: "remind", rule: 6, to: "soa-1", lead: "lead-a", task_id: "m1", fire_key: remindKey("lead-a", "m1") });
    expect(action!.text.startsWith(WATCHDOG_PREFIX)).toBe(true);
    expect(action!.text).toContain(NOTICE_SUFFIX);
    const data = JSON.parse(action!.text.slice(action!.text.indexOf(DATA_PREFIX) + DATA_PREFIX.length)) as Record<string, string>;
    expect(data).toMatchObject({ lead: "lead-a", work_kind: "inbox", work_id: "m1", subject: "subject m1", dormant_since: at(0), turn: "idle" });
  });

  it("escalates after escalate_after more minutes, to the group's escalation mailbox", () => {
    const r = dormant("lead-a", "soa-1", "manager", 0);
    const fired = new Map([[remindKey("lead-a", "m1"), at(15)]]);
    expect(planDormantActions([r], config, fired, now(29)).actions).toEqual([]);
    const [action] = planDormantActions([r], config, fired, now(30)).actions;
    expect(action).toMatchObject({ kind: "escalate", rule: 7, to: "manager", fire_key: "dormant-escalate:lead-a:inbox:m1" });
    expect(action!.text).toContain("soa-1");
  });

  it("escalates to the log when the group has no escalation mailbox", () => {
    const r = dormant("lead-c", "soa-2", null, 0);
    const fired = new Map([[remindKey("lead-c", "m1"), at(15)]]);
    expect(planDormantActions([r], config, fired, now(30)).actions[0]?.to).toBe(ESCALATION_LOG_TARGET);
  });

  it("does nothing once both fired, and never for quiet, running or busy leads", () => {
    const r = dormant("lead-a", "soa-1", "manager", 0);
    const fired = new Map([[remindKey("lead-a", "m1"), at(15)], ["dormant-escalate:lead-a:inbox:m1", at(30)]]);
    expect(planDormantActions([r], config, fired, now(500)).actions).toEqual([]);
    const quiet: DormancyReport[] = [
      { lead: "lead-a", soa: "soa-1", escalate_to: "manager", state: { kind: "quiet", turn: "idle" } },
      { lead: "lead-b", soa: "soa-1", escalate_to: "manager", state: { kind: "quiet", turn: "unknown" } },
      { lead: "lead-c", soa: "soa-2", escalate_to: null, state: { kind: "running", since: at(0) } },
      { lead: "lead-d", soa: "soa-2", escalate_to: null, state: { kind: "busy", until: at(20_000), by: "sentinel", reason: "worker" } },
    ];
    expect(planDormantActions(quiet, config, none, now(10_000))).toEqual({ actions: [], deferred: 0, rate_limited: [] });
    expect(candidateDormantFireKeys(quiet)).toEqual([]);
  });

  it.each(["inbox", "claim"] as const)("does not re-remind or escalate a later episode on the same %s item", (kind) => {
    const first = dormant("lead-a", "soa-1", "manager", 0);
    if (first.state.kind !== "dormant") throw new Error("expected dormant fixture");
    const report: DormancyReport = { ...first, state: { ...first.state, work: work(kind, "m1", 0) } };
    const [reminder] = planDormantActions([report], config, none, now(15)).actions;
    expect(reminder).toMatchObject({ rule: 6, fire_key: `dormant:lead-a:${kind}:m1` });
    const fired = new Map([[reminder!.fire_key, at(15)]]);
    const later: DormancyReport = { ...report, state: { ...report.state, kind: "dormant", turn: "idle", work: work(kind, "m1", 0), since: at(40) } };
    expect(candidateDormantFireKeys([report])).toEqual([`dormant:lead-a:${kind}:m1`, `dormant-escalate:lead-a:${kind}:m1`]);
    expect(candidateDormantFireKeys([later])).toEqual(candidateDormantFireKeys([report]));
    expect(planDormantActions([later], config, fired, now(500)).actions).toEqual([]);
    // A genuinely different item still gets a reminder.
    expect(planDormantActions([dormant("lead-a", "soa-1", "manager", 40, "m2")], config, fired, now(55)).actions)
      .toMatchObject([{ rule: 6, fire_key: remindKey("lead-a", "m2") }]);
  });

  it("reports an assignment once per item, and escalates only in the episode that was reminded", () => {
    const assigned = (sinceMin: number): DormancyReport => ({
      lead: "lead-a", soa: "soa-1", escalate_to: "manager",
      state: { kind: "dormant", turn: "idle", work: work("assignment", "t1", 0), since: at(sinceMin) },
    });
    const [remind] = planDormantActions([assigned(5)], config, none, now(20)).actions;
    expect(remind).toMatchObject({ rule: 6, fire_key: "dormant:lead-a:assignment:t1" });
    const fired = new Map([[remind!.fire_key, at(20)]]);
    // Same episode: escalates 15 min after the reminder.
    expect(planDormantActions([assigned(5)], config, fired, now(35)).actions).toMatchObject([{ rule: 7, fire_key: "dormant-escalate:lead-a:assignment:t1" }]);
    // The lead ran after the reminder and went dormant again on the same task: no new reminder, no escalation.
    expect(planDormantActions([assigned(40)], config, fired, now(500)).actions).toEqual([]);
  });

  it("escalates from the episode when the reminder's record is unreadable (read as the epoch)", () => {
    const r = dormant("lead-a", "soa-1", "manager", 0);
    const fired = new Map([[remindKey("lead-a", "m1"), new Date(0).toISOString()]]);
    expect(planDormantActions([r], config, fired, now(29)).actions).toEqual([]);
    expect(planDormantActions([r], config, fired, now(30)).actions).toMatchObject([{ kind: "escalate", rule: 7 }]);
  });

  it("skips pending claims and applies the recipient cap to reminders only", () => {
    const reports = [dormant("lead-a", "soa-1", "manager", 0, "m1"), dormant("lead-b", "soa-1", "manager", 1, "m2")];
    const capacity = new Map([["soa-1", { remaining: 1, reserved: new Set<string>() }]]);
    const plan = planDormantActions(reports, config, none, now(20), new Set(), capacity);
    expect(plan.actions.map((a) => a.lead)).toEqual(["lead-a"]);
    expect(plan.rate_limited.map((a) => a.lead)).toEqual(["lead-b"]);
    expect(planDormantActions(reports, config, none, now(20), new Set([remindKey("lead-a", "m1")])).actions.map((a) => a.lead)).toEqual(["lead-b"]);
    const fired = new Map([[remindKey("lead-a", "m1"), at(15)]]);
    const none0 = new Map([["manager", { remaining: 0, reserved: new Set<string>() }]]);
    expect(planDormantActions([reports[0]!], config, fired, now(30), new Set(), none0).actions.map((a) => a.kind)).toEqual(["escalate"]);
  });

  it("caps the run oldest first and reports the rest as deferred", () => {
    const reports = [dormant("lead-b", "soa-1", "manager", 2, "m2"), dormant("lead-a", "soa-1", "manager", 1, "m1"), dormant("lead-c", "soa-2", null, 3, "m3")];
    const plan = planDormantActions(reports, { ...config, max_actions_per_run: 2 }, none, now(60));
    expect(plan.actions.map((a) => a.lead)).toEqual(["lead-a", "lead-b"]);
    expect(plan.deferred).toBe(1);
  });
});

describe("replay: a supervisor task left open while the lead idles", () => {
  // Shape of the 2026-11-16 statica case: task at 07:04, lead idle from 07:38, nothing until 17:50.
  const assigned = 0;   // 07:04
  const idleFrom = 34;  // 07:38
  const ev = evidence({ turn: turn("idle", idleFrom, "lead-a"), requests: [req("soa-1", "lead-a", "t-critical", assigned)] });
  const state = deriveDormancy("lead-a", "soa-1", ev, now(60));
  const report: DormancyReport = { lead: "lead-a", soa: "soa-1", escalate_to: "manager", state };

  it("reminds the supervisor 15 min into the dormancy and escalates 15 min later", () => {
    expect(state).toMatchObject({ kind: "dormant", since: at(idleFrom), work: { kind: "assignment", id: "t-critical" } });
    expect(planDormantActions([report], config, new Map(), now(idleFrom + 14)).actions).toEqual([]);
    const [remind] = planDormantActions([report], config, new Map(), now(idleFrom + 15)).actions;
    expect(remind).toMatchObject({ kind: "remind", rule: 6, to: "soa-1" });
    const fired = new Map([[remind!.fire_key, at(idleFrom + 15)]]);
    const [escalate] = planDormantActions([report], config, fired, now(idleFrom + 30)).actions;
    expect(escalate).toMatchObject({ kind: "escalate", rule: 7, to: "manager" });
  });

  it("stays quiet once the lead answered the task (the reply removes it from the open requests)", () => {
    const answered = deriveDormancy("lead-a", "soa-1", evidence({ turn: turn("idle", idleFrom, "lead-a") }), now(60));
    expect(planDormantActions([{ ...report, state: answered }], config, new Map(), now(600)).actions).toEqual([]);
  });
});
