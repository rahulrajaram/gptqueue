# Priorities: waking-first claim ordering

**Status:** decision P1 is **Decided (2026-12-05)** for `claim_tasks` only
(scope decided 2026-12-12) and is **implemented** in the claim script (see
[Implementation](#implementation)). `receive_message` stays FIFO. No
priority-level field is authorized. User-facing behaviour is documented in
[OPERATING_RULES.md](../OPERATING_RULES.md) §5.

## Decision P1

Mail is claimed waking-first, FIFO within each class. Inbox cap, admission and
wake timing are unchanged, and there is no priority-level field.

| | Rule |
|---|---|
| Ordering | `claim_tasks` only: it returns every waking entry ahead of any quiet entry; arrival order holds within each class |
| Waking | a `task`, or a `result`/`error` answering the recipient's own outstanding request |
| Quiet | `status`, `ping`, stale or unowned replies |
| Cap | unchanged: waking admitted while fewer than `max_size` waking entries are queued, quiet while the queue holds fewer than `max_size` entries; refusals `waking_full` / `full` / `oversize` (see [QUEUE-CAPACITY.md](../QUEUE-CAPACITY.md)) |
| Wake | unchanged: an offline actor is launched, or an idle session prompted, by the presence of waking mail |

`max_size` defaults to 10 (`GPTQ_QUEUE_BOUND`).

## Full-inbox behaviour

P1 does not touch admission. A full inbox still refuses by class, and a sender
sees the same refusal as today: a `task` to an inbox already holding
`max_size` waking entries fails with `QUEUE_FULL` / `waking_full` after the
ordinary send retries. Nothing is dropped or evicted. The improvement is on the
consumer side: when an agent finally claims, it gets every waiting `result`
before any `status` noise.

## Wake implications

Wake fires on the *presence* of waking mail, so nothing fires more or less
often than before. What changes is the first claim after the prompt: the
`result` the agent was blocked on is no longer behind a run of `status`
updates. Ordering at claim time is sufficient; no "prompt sooner" path is
needed.

## Worked example

An inbox holds, in arrival order: `status`, `task A`, `status`, `result→R`
(R is outstanding, from its expected replier), `status`, `status`, `task B`,
`ping`, `status`, `status` (10 entries: 3 waking, 7 quiet).

- Today, `max_batch 4` returns `status, task A, status, result→R`.
- Under P1 it returns `task A, result→R, task B, status`: the waking items in
  arrival order, then quiet mail. If R's outstanding key had expired,
  `result→R` would be quiet and the batch would be
  `task A, task B, status, status`.

An eleventh `task` is admitted (3 waking < 10); an eleventh `status` is refused
`full` (10 total). Both are identical to today.

## Alternatives considered

| Alternative | Assessment | Status |
|---|---|---|
| **Advisory levels** (`low` / `normal` / `high`) | More expressive, but adds a field and an ordering index, and raises two questions: does `high` get extra room (reopening the fixed cap), and who may send `high` (needs the identity work in [IDENTITY.md](IDENTITY.md)) | Deferred |
| **Per-class queues** | Same ordering by construction, but changes what `max_size` means and breaks mixed-version peers | Deferred |
| **Unchanged FIFO** | Zero cost, but an urgent correction stays behind routine tasks and `result`s stay behind `status` traffic | Rejected |

Precedents, if levels are revisited: the
[RabbitMQ priority documentation](https://www.rabbitmq.com/docs/priority)
gives the `x-max-priority` range and recommended level count, and describes
priority support for classic and quorum queues. Jakarta
Messaging defines ten levels (0–9) and lets providers ignore them. MQTT 5.0 has
no priority field. RFC 2156 defines a three-level advisory `Importance`
(`low` / `normal` / `high`). These support a small, advisory enum ordered
class-first, then FIFO within class, if levels are ever added.

## Implementation

Confined to the claim path; admission scripts (`bounded-push*.lua`) are not
changed.

- **One list.** The inbox stays a single list; there are no per-class queues,
  so `max_size`, every writer and mixed-version peers are unaffected.
- **Bounded head scan.** `src/mcp-server/lua/claims-batch-claim.lua` reads the
  inbox head in chunks of 32, stopping once `max_batch` waking entries are
  found and never past 1025 entries (`ADM_CEILING + 1`, the longest queue
  ordinary sends can build). Quiet fill takes the earliest quiet entries in that
  prefix. A waking entry that a lossless writer (recovery, requeue, migration)
  pushed beyond the window is claimed once the head drains.
- **Same classifier as admission.** `waking-admission-lib.lua` is composed in
  front of the claim script and entries are classified with `adm_entry_wakes`,
  at claim time, so admission and claiming always agree. An undecodable entry
  counts as waking in both.
- **Exact removal.** Chosen positions are overwritten with a claim-unique
  tombstone and removed with one `LREM`, atomically with the claim record.
- **No migration.** Entries are never rewritten; mail queued before the upgrade
  is classified when claimed.

Tests: `tests/claim-waking-first.test.ts`.

## Scope and open questions

- **Decided (2026-12-12): P1 applies to `claim_tasks` only.**
  `receive_message` stays FIFO: it takes the head of the inbox with a blocking
  `BLPOP` in `MailboxStore.receive()` (`src/core/mailbox-store.ts`),
  at-most-once, and is documented as such in
  [OPERATING_RULES.md](../OPERATING_RULES.md) §2.

Open:

1. **Cost of the scan.** Bounded to 1025 entries and usually far fewer (the
   scan stops at `max_batch` waking entries); not yet measured under load.
2. **Advisory levels.** Deferred until the identity model can say who may send
   elevated mail.
