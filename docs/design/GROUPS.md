# Groups: membership and sender allowlists

**Status:** design reference. Decisions S1, G1, G2, R1 and R2 are **Decided
(2026-12-05)**. Everything marked *Proposed* is a draft position, not agreed
behaviour. Nothing here is implemented.

## Summary

A **group** is a named, server-side set of member mailboxes with its own
**sender allowlist**. Its address is a reserved name (`@<gid>`) that no agent
can register. Sending to a group **fans out into one independent, ordinary
envelope per member**, each with its own message id, admission, outstanding key
and wake. Every existing guarantee (at-least-once claims, waking admission,
strict 1:1 `in_reply_to` settlement, persist-before-wake) therefore holds per
member. The send result reports delivery per member.

A **sender allowlist** is an explicit set of senders allowed to reach a
recipient. It has two scopes, checked at two points:

- the **group allowlist** is checked once per send, after re-proving the sender
  binding and before fan-out ("may you address this group at all?");
- the **mailbox policy** is checked inside the atomic admission script on every
  push ("may this inbox accept this envelope?").

## Decided

| Ruling | Decision (2026-12-05) |
|---|---|
| **S1** | The first daemon slice is loopback only. LAN exposure and credentials are deferred. |
| **G1** | Initially, only the host operator may create groups, add or remove members, or change any sender allowlist. No delegation, no automatic seeding. |
| **G2** | The `@` prefix is reserved for group addresses. Ordinary mailbox names cannot use it. |
| **R1** | A configured sender allowlist is applied locally as a **routing rule**. The loopback session identity does not attest remote identity; this trust limit is documented, not hidden. |
| **R2** | Group authorization is snapshotted at the start of each send. An in-flight fan-out uses that snapshot even if the allowlist is edited meanwhile; edits apply to subsequent sends. |

## Definitions

| Term | Meaning |
|---|---|
| mailbox | A registered agent name with an inbox. |
| group | A named set of member mailboxes plus a sender allowlist, stored as Redis records. |
| group address | `@<gid>`, where `gid` matches `^[A-Za-z0-9._-]{1,64}$` (the seat-id rule in `src/agent-tracking/seat-file.ts`). |
| owned reply | A `result`/`error` whose `in_reply_to` names an outstanding request of the recipient and whose `from` is the expected replier. |
| fan-out | Resolving a group address to its members and pushing one envelope to each. |
| `fanout_id` | One id per group send, copied server-side onto every envelope it produced. |

## Membership model

**Address (G2).** A group is addressed through the same `to` field as a
mailbox. Today the reserved-name check in `src/core/session-store.ts` is a
single equality test against `gptqueue-system` (`AGENT_NAME_RESERVED`), and
agent names may contain `@` (see the name charset in
[CLAUDE_CODE_INTEGRATION.md](../CLAUDE_CODE_INTEGRATION.md)). G2 therefore
requires extending that check to refuse any name starting with `@`, and
existing names that start with `@` need a migration. The sigil then lets
`resolveRecipient` in `src/mcp-server/tools/send-message.ts` branch lexically
before any Redis lookup, so no agent can shadow a group. The rejected
alternative, a shared namespace with a definition-time collision check, would
need an atomic check across two scripts and is open to a race.

**Records (Proposed).** Runtime Redis records rather than an operator file,
because per-session mailbox names would make a file stale, and the daemon cannot
see client-side files.

| Key (draft) | Type | Content |
|---|---|---|
| `gptq:group:<gid>` | hash | address, name, description, tags, created_at, `paused`, `generation` |
| `gptq:group:<gid>:members` | set | member mailbox names (draft bound 64) |
| `gptq:group:<gid>:allowed_sender` | set | sender entries (draft bound 32); empty accepts from nobody |
| `gptq:groups` | set | live gids |
| `gptq:group-retired:<sha256(address)>` | string | permanent retirement fence |
| `gptq:group-audit` | stream | append-only change audit |
| `gptq:mailbox-policy:<name>` | set | mailbox sender entries; **absent = open** |

**Rules.**

1. An agent may belong to many groups; a group never contains a group.
2. Only the host operator writes membership and allowlists (G1), via the doctor
   CLI. No MCP write tool exposes these to agent sessions in the first slice.
3. Joining is never self-service (membership can grant send rights). Self-leave
   is *Proposed*.
4. The creator is not auto-added as a member and nothing is seeded as a sender.
   A new group has an empty allowlist and accepts from nobody until the operator
   adds senders.
5. Every name written into a group must resolve at write time.
6. Records are never mutated automatically. A retired member stays listed and
   is reported as `stale_members` for the operator to prune.

**Lifecycle (Proposed).** `group_create`, `group_manage` (an atomic action list:
any invalid action means nothing is applied), and `group_retire` (permanent
fence, no forwarding; a group is not an identity) are operator-only in the
first slice. A read-only `list_groups` is available to bound sessions;
`list_agents` is unchanged.

## Sender allowlists

**Entry grammar.** An entry is a mailbox name or a group address. Notation
(borrowed from OpenFGA, evaluated in Lua):

```
group:<gid>#allowed_sender@<mailbox>
group:<gid>#allowed_sender@group:<other>     members of <other> may send
mailbox:<name>#allowed_sender@<mailbox>
mailbox:<name>#allowed_sender@group:<other>
```

`group:<gid>` is the internal tuple notation for the address `@<gid>`. A group
listing itself means "members may send". Depth is 1. A group is never
the `from` of a message.

**By message type.**

| Incoming | Group allowlist | Mailbox policy | Rationale |
|---|---|---|---|
| `task` | enforced | enforced | the case the feature exists for |
| `status`, `ping` | open by class | open by class | quiet mail never wakes and cannot starve waking mail |
| owned `result`/`error` | n/a (replies never target a group) | bypass | the recipient asked this sender |
| unowned `result`/`error` | n/a | enforced | quiet mail from a stranger |
| from `gptqueue-system` | bypass | bypass | system notices must reach any inbox |
| lossless writers (claim recovery, DLQ requeue, forwarding, migration) | n/a | n/a | already-accepted mail is never re-policed |

**Defaults.** Groups are default-deny from creation. A mailbox with no policy
record behaves exactly as today (byte-identical sends); once a policy exists,
non-bypassed sends from unlisted senders are refused.

**Trust limit (R1).** On loopback the sender is the session binding under the
single-user trust model (docs/OPERATING_RULES.md: anyone holding a session id
can act as that agent). An allowlist there is a routing rule and protocol
discipline, **not a security boundary**. On a future credentialed path the same
tuples become a boundary. One mechanism, two documented assurance levels.

**Refusals (Proposed).** `SENDER_NOT_ALLOWED`, `GROUP_PAUSED`, `GROUP_RETIRED`,
`UNKNOWN_GROUP`: typed tool errors, not retryable, nothing written. The push
retry loop in `src/core/mailbox-store.ts` must stop on a policy refusal rather
than back off.

## Delivery semantics

**Fan-out model (Proposed: F1).**

| Model | Assessment |
|---|---|
| **F1** N independent envelopes, distinct ids, shared `fanout_id` | Nothing existing breaks; partial delivery is possible and reported per member. **Chosen.** |
| F2 one id copied into N inboxes | The single outstanding key names one expected replier, so other replies are unowned and never wake the sender. Breaks 1:1 settlement. **Rejected.** |
| F3 one shared inbox, members compete for claims | A work-pool semantic, needing claims from a foreign inbox. **Deferred.** |

**Envelope additions (Proposed).** Server-set, optional `via_group` and
`fanout_id` at the envelope top level; the task ledger's recipient records the
group address. Callers cannot supply them, and ordinary sends never carry them.
`payload.metadata` was rejected because it is caller-owned and forgeable.

**Result shape (Proposed).**

```json
{
  "status": "sent | partial | refused",
  "to": "@workers",
  "fanout_id": "…",
  "delivered": [{ "to": "worker-1", "message_id": "…", "deduplicated": false }],
  "refused":   [{ "to": "worker-2", "code": "QUEUE_FULL", "reason": "waking_full", "retryable": true }]
}
```

`partial` and `refused` return `isError: true`, as `QUEUE_FULL` does today.

**Retry budget (Proposed).** One attempt per member, no backoff. The caller
retries the whole call with the same `idempotency_key`; delivered members
deduplicate, refused members get a fresh attempt.

**Capacity.** A `task` fan-out to M members can produce up to M waking replies
on the sender's inbox, which admits at most `max_size` waking entries. Guidance,
not code: keep task fan-outs within the sender's spare waking capacity, use
`status` for broadcasts, and prefer hierarchical reply roll-up.

**Refused before any push.** A reply (`in_reply_to` set) addressed to a group
(`group_reply_unsupported`); a paused or retired group; a member that no longer
resolves is refused per member.

## Compatibility invariants (to test at implementation)

1. An ordinary send (no sigil, no policy record) produces byte-identical
   envelope, ledger, event and result.
2. A group-sent task counts as a watchdog assignment.
3. Wake per member is unchanged (persist-before-wake, coalesced).
4. A refused policy send writes nothing, verified by key absence.
5. `list_agents` output is unchanged.

## Open questions

- **What an allowlist entry names** (mailbox name, seat, or credential subject),
  and whether a name's rights transfer with an audited takeover. Depends on
  [IDENTITY.md](IDENTITY.md).
- **Sender proof per message type** and **owned-reply continuity**: approved
  2026-12-12 as ID-2 and ID-5, not yet implemented; see [IDENTITY.md](IDENTITY.md).
- Delegating writes to a designated owner session after G1, and self-leave.
- Draft bounds (64 members, 32 sender entries).
- Follow-ons: shared team inbox (F3), quorum or first-claim group tasks,
  `groups.json` import through the doctor CLI, seat-referenced entries.
