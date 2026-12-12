# Priorities: waking-first claim ordering

**Status:** decision P1 is **Decided (2026-12-05)** as the design. It is not
implemented. The existing FIFO claim behaviour remains the baseline until an
implementation is approved. No priority-level field or rollout is authorized.

## Decision P1

Mail is claimed waking-first, FIFO within each class. Inbox cap, admission and
wake timing are unchanged, and there is no priority-level field.

| | Rule |
|---|---|
| Ordering | `claim_tasks` returns every waking entry ahead of any quiet entry; arrival order holds within each class |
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

Precedents, if levels are revisited: RabbitMQ `x-max-priority` accepts 1–255
but its documentation recommends 2–4 levels, and classic and quorum queues both
support priority (quorum queues have strict priority since 4.3). Jakarta
Messaging defines ten levels (0–9) and lets providers ignore them. MQTT 5.0 has
no priority field. RFC 2156 defines a three-level advisory `Importance`
(`low` / `normal` / `high`). These support a small, advisory enum ordered
class-first, then FIFO within class, if levels are ever added.

## Implementation note (not started)

Confined to the claim path. In 0.1.1, `src/mcp-server/lua/claims-batch-claim.lua`
`LPOP`s from the head of the inbox. Under P1 it would select the first waking
entry instead of the head, reusing the classifier already in
`src/mcp-server/lua/waking-admission-lib.lua` (`adm_entry_wakes`, which admission
uses to count waking entries). Admission scripts (`bounded-push*.lua`) are not
changed.

## Open questions

1. **`receive_message` is outside P1.** P1 covers claim-time ordering
   (`claim_tasks`). `receive_message` takes the head of the inbox with a blocking
   `BLPOP` in `MailboxStore.receive()` (`src/core/mailbox-store.ts`), which is
   at-most-once and strictly FIFO. Under P1 as decided, a consumer using
   `receive_message` would still see quiet mail ahead of waking mail. Options:
   (a) document `receive_message` as FIFO and steer agents to `claim_tasks`;
   (b) replace the head pop with a Lua selection of the first waking entry plus
   a separate blocking wait, which changes its at-most-once pop mechanics;
   (c) deprecate `receive_message` for agents that need waking-first order.
   Undecided.
2. **Cost of the scan.** Selecting the first waking entry is O(n) in inbox
   length; with the 1024-entry `oversize` ceiling this is bounded, but should be
   measured before implementation.
3. **Advisory levels.** Deferred until the identity model can say who may send
   elevated mail.
