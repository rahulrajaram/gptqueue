# gptqueue watchdog

`gptqueue-watchdog --once [--config PATH] [--dry-run] [--json] [--redis-url URL]` runs one pass over the
configured leads. Scheduling it (a timer) is an operator decision and is not installed by gptqueue.

- **Journal output:** a quiet pass (no actions, errors, deferred or rate-limited work) prints one line:
  `gptqueue watchdog: ok at=<iso> leads=N waiting=W stalled=S idle=I uncorrelated=U`. Any other pass
  prints the full JSON report. `--json` always prints the full report.
- **Status:** every real invocation records `gptq:watchdog:last-pass`, including passes skipped because
  another pass held the lock (`skipped: true`). Every real pass that was not skipped also records
  `gptq:watchdog:last-substantive-pass` as `{at, exit, leads, actions, failed, rate_limited, deferred,
  uncorrelated}`, plus `error` when the pass failed. Both keys have a 7-day TTL, and dry runs record
  neither. `gptqueue-watchdog --status [--redis-url URL]` judges only the substantive record:
  - `healthy` (exit 0): under 3 minutes old, exit 0, and `failed` = 0;
  - `degraded` (exit 1): it had failed actions;
  - `unhealthy` (exit 1): it is missing, stale, unreadable or exited non-zero.
  It prints `{state, healthy, reason, last_pass, last_skip}`, so a skip never masks a failed pass. A pass
  that ends at its deadline or on a Redis error is recorded when Redis is still reachable. So is a config failure (exit 2,
  `error: config_missing` or `config_invalid`), written only after the pass has decided to exit, so a
  broken config cannot leave an old healthy status in place.
- **Unit environment:** the timer unit sets `Environment=XDG_STATE_HOME=<state-dir>` (for example
  `~/.local/state`), so the watchdog's files land in `<state-dir>/gptqueue/watchdog/`. Without it the XDG default
  applies (`~/.local/state/gptqueue/watchdog/`).
- **Rotation and retention:** before each append, `escalations.jsonl` is renamed to
  `escalations-<UTC date>.jsonl` (with `-1`, `-2`, ... on collision) when it has reached 50 MB, or when
  its first line is 30 days old. Each real pass deletes rotated logs and `outbox/*.eml` files whose
  modification time is more than 30 days old.
- **Per-recipient rate:** at most `max_reminders_per_recipient_per_hour` reminders (default 6, allowed
  1 to 60) are enqueued for one recipient in any rolling hour, measured by Redis's own clock (`TIME`).
  - **One atomic script:** rate admission and the enqueue happen in the same Lua script, composed from
    the normal idempotent send (`bounded-push-idempotent.lua`). It checks, in order:
    1. the idempotency key: a duplicate changes nothing and adds no rate entry;
    2. the forwarding tombstone;
    3. waking admission (a reminder is a task, so it is refused only with `waking_full` or
       `oversize`; see [QUEUE-CAPACITY.md](QUEUE-CAPACITY.md)): a refusal changes nothing;
    4. the rate set `gptq:watchdog:sent:<recipient>`: entries older than one hour by Redis TIME are
       trimmed, and at the cap the reminder is refused (`limited`) with nothing changed.

    Only then does it enqueue, with the same queue entry, inbox event, outstanding key, task ledger and
    idempotency record as a normal task send, and record the fire key at Redis TIME (2-hour TTL). No
    caller clock, slow pass or stalled connection can move the hour.
  - **Outcomes:**
    - **`limited`:** reported as `rate_limited`; the claim is released, and a later pass retries.
    - **Full mailbox:** a definite non-delivery; the claim is released.
    - **Thrown or uncertain send:** keeps the pending claim. The retry's idempotency key returns
      `duplicate` if the first attempt was enqueued, so there is no second entry and no second count.
  - **Planning:** planning reads the same set (read-only) to keep over-cap reminders from using
    `max_actions_per_run` slots. The script is the authority. Escalations are not capped.
- **Recognisable texts:** every watchdog-authored text (reminders, escalations, alert bodies) starts
  with `[gptqueue watchdog] ` and comes from the reserved sender `gptqueue-system`. Agents cannot
  register that name, and the send tool takes the sender from the bound session.

- **Config:** `$XDG_CONFIG_HOME/gptqueue/watchdog.json` (default `~/.config/gptqueue/watchdog.json`):
  `schema_version`, `root`, `leads`, `operator`, `thresholds_min` (`waiting`, `escalate_after`, `idle`),
  `max_actions_per_run`, optional `max_reminders_per_recipient_per_hour`.
- **Exit codes:** 0 success (including a pass skipped because another holds the pass lock), 2 usage or
  config problem, 1 Redis unavailable or pass deadline.
- **Output (full report):** `{ at, leads: [{ lead, state, sw4rm_state }], actions: [{ kind, rule, to, fire_key, text, status }],
  deferred, uncorrelated, rate_limited, dry_run, operator_alerts }`.
  - `uncorrelated` counts outstanding requests with no task-ledger record (sent before the ledger existed).
    They cannot be matched to replies, so they never make a lead `waiting` or `stalled`.
- **The escalation log is at-least-once.** Every line carries `fire_key`, and consumers must dedupe by it.
  A retried escalation skips its append when the file's last line already has the same `fire_key`, but
  that guard covers only the common retry. The operator alert sink records the alert ids it has emitted
  for 7 days and never emits one twice, alone or in a digest.
- **Escalations** are appended to `$XDG_STATE_HOME/gptqueue/watchdog/escalations.jsonl`. They also go to the
  operator mailbox when one is configured, and to the operator alert sink
  (`$XDG_CONFIG_HOME/gptqueue/operator-alerts.json`, mode 0600, dry run only).

## Schema 2: dormant with work (several supervisors)

A config with `"schema_version": 2` watches several supervisor groups and applies only rules 6 and 7.
Schema 1 configs keep rules 1-5 unchanged.

```json
{
  "schema_version": 2,
  "groups": [
    { "soa": "supervisor-a", "leads": ["lead-1", { "name": "lead-2", "pane": "%25", "runtime": "pi" }], "escalate_to": "manager" },
    { "soa": "lead-1", "leads": ["sub-lead"], "escalate_to": "supervisor-a" }
  ],
  "thresholds_min": { "dormant": 15, "escalate_after": 15, "assignment_max_age": 1440 },
  "max_actions_per_run": 20,
  "max_reminders_per_recipient_per_hour": 6
}
```

- **Lead entries:** a mailbox name, or an object `{ "name", "pane"?, "runtime"? }` (`pane` a tmux pane id
  such as `%25`; `runtime` one of `claude`, `codex`, `pi`). The watchdog uses only `name`; the other facts,
  and any further keys, are kept for other readers of the same file, such as a pane watcher.
- **Groups:** each lead belongs to exactly one group. A supervisor may itself be a lead of another group,
  which is how nested hierarchies are expressed. `escalate_to: null` sends escalations to the log and the
  operator alert sink only.
- **Dormant with work:** a lead is dormant when it is not inside a turn and holds open work. Open work is
  the oldest of:
  - **inbox:** an unclaimed `type: "task"` message that has not been answered by reply (gptqueue-system's
    own notices and non-task messages do not count);
  - **claim:** a claimed batch that was never acknowledged;
  - **assignment:** a correlated task from the group's supervisor with no `in_reply_to` reply, younger than
    `assignment_max_age` minutes (default 1440; 0 turns the signal off), and sent after the lead's latest
    correlated request to that supervisor (a later request hands the turn back).

  Dormancy starts at the later of the lead's idle start and the work's arrival. An inbox task's arrival is
  its server-side send time (from its outstanding-reply key), not the sender's envelope timestamp; only a
  task without that key falls back to the envelope, never later than now. `dormant` is at least 1 minute. A lead with no turn state
  (a runtime without turn hooks) is judged by its unclaimed inbox only. A lead inside a turn is never
  dormant, and a lead with no open work is never reported, however long it idles.
- **Rule 6:** after `dormant` minutes, a reminder task to the group's supervisor (rate limited per recipient
  like every reminder).
- **Rule 7:** if the same dormant episode continues `escalate_after` minutes after the reminder, an
  escalation to `escalate_to` (not rate limited), the JSONL log and the alert sink.
- **Once per item:** inbox, claim and assignment fire keys use the work kind and item id, without the
  dormant start time. Each item is reminded at most once, even if turn state expires or a later dormant
  episode starts on the same item. Escalation applies only to the episode that was reminded; a later
  episode on the same item is not escalated.
- **Journal line:** a quiet schema-2 pass prints
  `gptqueue watchdog: ok at=<iso> schema=2 leads=N running=R busy=B dormant=D quiet=Q uncorrelated=U`.
- **External turn state** (runtimes without turn hooks): an observer such as a pane watcher reports a
  lead's phase with
  `gptqueue-turn-state --name AGENT --state idle|running --runtime pi|codex|claude --source LABEL --ttl SECONDS [--since ISO] [--redis-url URL]`.
  - It writes the same per-name record the hooks write, marked `source: "external"` with the label, so
    rule 6 and 7 judge that lead like any other; a reminder's data then carries `idle_observed_by`.
  - Hooks are authoritative: an external report never replaces a hook record (exit 3, `refused`). Hooks
    from releases with this change always replace an external record, even if their report was timed
    before the observer's last write. Older hooks can drop that report as stale. During rollout, point
    observers only at agents without hooks.
  - The record expires after `--ttl` (60 to 86400 s) unless refreshed, so a stopped observer leaves no
    state behind and the lead reads as having no turn state again.
  - `--since` is when the phase began (for example, when the pane last changed); default now, never later
    than now. A repeated report of the same phase keeps the original `since`.
  - For work running through a headless worker, use
    `gptqueue-turn-state --name AGENT --busy-until ISO --source LABEL [--reason TEXT] [--redis-url URL]`.
    The deadline must be after now and at most 24 hours ahead; `--reason` is at most 200 characters.
    This sets a separate, expiring busy marker without changing turn state. While it lives, claims and
    supervisor assignments do not make the lead dormant. An unclaimed inbox task still counts. A lead
    outside a turn with a busy marker and no inbox task reports `kind: "busy"` (`sw4rm_state: "RUNNING"`).
    An observer can refresh the deadline while the worker lives; another source's live marker is left
    alone (exit 3, `not_owner`).
  - `gptqueue-turn-state --name AGENT --clear-busy --source LABEL [--redis-url URL]` clears the marker
    only if the same source label set it. Another source gets exit 3 (`not_owner`) and leaves it intact;
    an absent marker returns `absent` with exit 0.
  - Pass exactly one of `--state`, `--busy-until` or `--clear-busy`. Names must be 1 to 128 characters,
    without whitespace or control/format characters, and cannot be `gptqueue-system` or `escalation-log`.
    TTLs are decimal whole seconds; `--since` and `--busy-until` require ISO-8601 times with a zone.
  - Output is one JSON line: `{result, state}` for a written state, `{result: "busy", marker}` for a
    busy marker, or `{result: "cleared" | "absent" | "not_owner"}` for a clear. Exit codes: 0 written or
    cleared (including absent), 3 refused (hook record or another source's marker), 4 stale (older than
    the stored record), 2 usage, 1 Redis unavailable.
- **Not covered:** the watchdog reads only gptqueue's Redis records. Pane content, the foreground command,
  shared job queues and lead state files are outside it; a lead that acknowledged its work and stopped
  without a reply, with nothing else open, is invisible here.

## Limits

- **One turn state per agent name.** The turn state is a single record per agent name, and the newest
  hook report wins. Names are exclusive by default. A name registered with `shared: true` and used by
  several concurrent sessions can therefore read `idle` while another session is mid-turn. The watchdog
  may then send a reminder or an "assign or retire" notice for an agent that is working.
- **Answers are recognised by reply.** A request counts as answered only when its owner replies with a
  `result` or `error` carrying `in_reply_to`. Work acknowledged any other way still looks open until
  its outstanding record expires (7 days).
