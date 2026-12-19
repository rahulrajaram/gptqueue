# Identity: credentials, authorization and held names

**Status:** design reference. Decisions S1, G1, G2, R1, R2, D2 and D3 are
**Decided (2026-12-05)**. Credential, authorization-model and held-name choices
are *Proposed*. The LAN credential scheme is *Deferred* by S1. The loopback
hardening items ID-2 and ID-5 (approved 2026-12-12) are **implemented**; nothing
else here is implemented, and no credential material exists.

## Baseline in 0.1.1

`src/transports/http.ts` already has a credential gate:

- a non-loopback bind refuses to start unless `GPTQUEUE_HTTP_TOKEN` is set;
- when set, every `/mcp` request must carry `Authorization: Bearer <token>`,
  compared in constant time (SHA-256 plus `timingSafeEqual`); `/health` is open.

That secret is shared by the whole deployment, static (no expiry or rotation
short of restart), unattributable, all-or-nothing (no scopes), and not
discoverable by a spec-conformant MCP client (no `WWW-Authenticate` challenge,
no RFC 9728 metadata). Every credential proposal below is a migration from it.

On loopback, the sender of a message is derived server-side from the calling
session's bound agent name (`src/mcp-server/tools/session-binding.ts`), never
accepted from the caller, under the single-user trust model in
[OPERATING_RULES.md](../OPERATING_RULES.md).

## Decided

| Ruling | Decision (2026-12-05) |
|---|---|
| **S1** | The first daemon slice is loopback only. LAN exposure and credentials are deferred. |
| **D2** | In loopback daemon mode, the daemon tracks each connected client session and expires disconnected sessions. |
| **D3** | When an explicitly selected daemon is unreachable, startup or the tool call fails with a clear error. Redis stays behind the daemon. |
| **G1** | Initially, only the host operator may add group members or change sender allowlists. |
| **G2** | `@` is reserved for group addresses (see [GROUPS.md](GROUPS.md)). |
| **R1** | Configured sender allowlists apply locally as a routing rule. The loopback session identity does not attest remote identity. |
| **R2** | Group authorization is snapshotted at the start of each send. |

## Standards that bind a future credentialed path

Primary sources: the MCP
[authorization specification, revision 2026-07-28](https://modelcontextprotocol.io/specification/2026-07-28/basic/authorization),
its [client registration](https://modelcontextprotocol.io/specification/2026-07-28/basic/authorization/client-registration)
page, and the [current revision index](https://modelcontextprotocol.io/specification/latest).

- **MCP authorization (revision 2026-07-28).** Authorization is optional;
  a protected server is an OAuth 2.1 resource server and must validate token
  audience. Clients must send RFC 8707 resource indicators; servers must not
  pass tokens through. Tokens go in the header on every request, never the query
  string; short-lived tokens are recommended.
- **Registration.** Pre-registration (hand-issued client information) is the
  first-priority mechanism. Client ID Metadata Documents are SHOULD-support but
  require each client to host an HTTPS document. The client registration page
  marks Dynamic Client Registration (RFC 7591) as deprecated.
- **OAuth 2.1** is still an IETF draft. Its other dependencies (RFC 6750, 8414,
  8707, 9728, 9207) are Standards Track RFCs. A built-in issuer should follow
  RFC 9068 (JWT access tokens) and RFC 9700 §2.2–2.3 (audience restriction,
  sender-constraining).
- **Sender-constraining is client proof-of-possession**: RFC 8705 (mTLS-bound
  tokens, `cnf.x5t#S256` holds the *client's* certificate thumbprint) or RFC 9449
  (DPoP). Pinning the daemon's *server* certificate authenticates the server; it
  does not stop replay of a stolen bearer token. Audience restriction is a third,
  separate control.

| Control | Defends against |
|---|---|
| Client pins the daemon's server certificate | sending a token to a counterfeit daemon |
| RFC 8705 / DPoP client binding | use of a copied token from another machine |
| Audience restriction (`aud`) | replay of a phished token at the real daemon |

Corrections to commonly repeated claims: `client_credentials` is RFC 6749 §4.4,
not OpenID Connect; libmacaroons is BSD-3-Clause C and unmaintained since 2021;
OpenFGA is Apache-2.0 and CNCF Incubating; Biscuit now lives under the Eclipse
Foundation; UCAN has no IETF draft.

## Proposals

### I-1 Credential model (Deferred by S1)

| Option | Shape | Assessment |
|---|---|---|
| 1. Keep the shared static token | as today | zero code; unattributable, never expires, one leak is full access |
| **2. Per-machine JWT from a built-in issuer** (recommended) | operator pre-registers each machine; short-lived RFC 9068 JWTs with `aud` = daemon URI; mTLS client certificate thumbprint bound into each token; client separately pins the daemon's server certificate | attributable, short-lived, audience-bound; stolen JWT useless without the machine key; verifier is an interface so an external issuer can replace it later |
| 3. External IdP / RFC 8693 token exchange | standard | needs an issuer on the network; none assumed |

Two key pairs with separate owners: the daemon holds its server key; each
machine holds its own client key. Neither is shared. Under S1 nothing here is
built; the loopback gate stays as in 0.1.1. Key format, storage, TTLs and
issuer-key scope remain open.

### I-2 Authorization model

Explicit tuples in Redis, evaluated in Lua, default-deny where a policy record
exists (`group:<g>` is the internal notation for the address `@<g>`):

```
mailbox:<n>#owner@<agent>
mailbox:<n>#allowed_sender@<agent | group:<g>>
group:<g>#member@<agent>
group:<g>#allowed_sender@<agent | group:<g2>>
```

The principal is the server-derived session name on every transport; what
differs is assurance (loopback: protocol discipline; credentialed path:
boundary), not mechanism. An absent mailbox policy is open, preserving today's
behaviour. Mailbox tuples are checked per push; group tuples once per send in a
read-only snapshot, after the sender proof (R2). Admin operations stay
host-local. An external ReBAC service (OpenFGA, SpiceDB) was rejected for the
first slices: a second service and per-call latency for a tiny tuple set.

### I-3 Held-name semantics under network auth

Settled earlier and not reopened: the server never silently suffixes a held
explicit name; registration fails `AGENT_NAME_HELD`. (The Claude Code client's
visible fallback name, recorded as `name_origin` in its session record, is a
separate client-side behaviour.) Also settled: no automatic sharing on transfer, permanent retire and
forward records.

| Option | Shape | Effect |
|---|---|---|
| **1. One credential = one name** (recommended) | each credential names one agent | a held name is a credential collision and fails closed as today |
| 2. Credential = machine, name declared at bind | fewer credentials | daemon must arbitrate cross-host liveness (open) |

### I-4 Layering (Deferred by S1)

| Layer | Count per machine | Source |
|---|---|---|
| Machine identity (client certificate) | 1 | operator pre-registration |
| Token | one per agent at a time | built-in issuer, on presentation of the machine certificate |
| Agent name | 1 per token | a token claim (draft name `gptq_agent`) that must match the envelope sender |
| Enrollment | n/a | tuple `machine:<id>#may_mint@<agent>`, default-deny, operator-written |

A machine running three agents presents one certificate and holds three tokens.
Liveness stays a same-host fact; across hosts, token expiry is the only proxy,
which is why short TTLs are not optional.

## Loopback hardening (approved 2026-12-12, implemented)

These apply to loopback under S1, independent of LAN credentials.

- **ID-2: sender proof covers every message type. Status: implemented.**
  The push scripts (`src/mcp-server/lua/bounded-push.lua`,
  `bounded-push-idempotent.lua`) recheck a presented session's binding to the
  sender name (session `agent_name`, lease, session-set membership, registry
  presence, and any presented runtime mapping) atomically with the queue
  write, for every type (`task`, `result`, `error`, `status`, `ping`), not
  only `task`; the quiet classes were included because the check is free.
  Every tool send presents its session (`send_message` via
  `RedisClient.sendMessageWithOutcome` / `sendMessageIdempotent`). A failure
  writes nothing and answers `SESSION_UNAVAILABLE`. Intentional exemptions, which present no session:
  the watchdog (`sendIdempotent`/`sendWatchdogTask` as `gptqueue-system`), the
  dead-letter notice (composed from the idempotent script, as
  `gptqueue-system`, which no session can register), direct `MailboxStore`
  callers, and `RedisClient.sendMessage` (an in-process injection API with no
  tool caller, used by test fixtures). In-process code already holds Redis, so
  these are not a trust boundary. The late-reply script already proved the
  session.
- **ID-5: owned replies check the replier's registration continuity, when
  provable. Status: implemented** (scope decided by the operator 2026-12-12:
  enforce only when provable). A task's ledger records the recipient's
  registry value and, when the recipient has proved one, its runtime identity
  (`to_runtime_mapping_key/value`). A `result`/`error` from that recipient
  after it re-registered is refused with `RECIPIENT_REGISTRATION_CHANGED`
  (nothing written, request not settled) only when the ledger recorded a
  runtime and the replier does not prove that same runtime, the late-reply
  rule (`late-correlated-reply.lua`); the late-reply path returns the same
  code. When the ledger recorded no runtime (stdio/HTTP clients that declare
  no `runtime_identity`, any task ledgered before the upgrade) the reply
  is accepted as before and logged as `reply_registration_unverified`, so an
  upgrade never strands open requests. Runtimes are recorded by codex/pi
  (runtime-mailbox binding) and by OpenCode, the Claude Code stdio server
  (direct, or daemon mode through the thin client) and the agy sentinel,
  which declare a stable host identity and write an expiring
  continuity record per (client, runtime, agent) at every registration
  (`src/core/runtime-continuity.ts`, outside `gptq:runtime-mailbox:*` so it
  never pins a name against the reaper); a session resumed by `session_id`
  inherits it only when the resuming client has no runtime identity of its
  own (otherwise it re-records its own: a documented limitation). Other
  clients, including HTTP clients and the agy MCP's `register_agent`, supply
  an identity as an optional `register_agent` argument, `runtime_identity`
  (`client`, `runtime_id`, optional `working_directory`; approved by the
  operator 2026-12-12). Only this argument uses the supplied namespace in the
  continuity key and value, so it never matches a host-declared runtime whose public
  identifiers it copies; it is validated for length and charset only, adopted
  only after the registration succeeds, logged `reply_continuity_supplied`
  when it lets a reply through, and never sender proof. The daemon-mode thin
  client sends the Claude identity that direct mode declares in the
  `register_agent` request's `_meta` (accepted for `client: "claude"` only).
  Under S1, the loopback daemon trusts this caller-controlled local client
  declaration. A caller can deliberately impersonate another Claude runtime,
  so `_meta` provides no authentication. Precedence: in-process
  host, then that channel, then the argument. A stale continuity
  record never fails the ID-2 sender proof.
  Pending (provisional) registrations: between a declared registration's
  provisional registry write and its audited publication, its runtime
  evidence lives only in `gptq:runtime-proof-pending:<agent>`, tagged with a
  unique per-attempt nonce (`RedisClient.register` generates it with
  `randomUUID` and passes it to both steps). A task admitted in that window
  ledgers the pending runtime plus `to_runtime_attempt`; pending evidence
  without a nonce is never ledgered. The attempt's audited publication sets
  `gptq:runtime-attempt-published:<nonce>` (expiring with the 7-day ledger
  lifetime) in the same script. Such a ledger's runtime is enforced only while
  that marker exists, so a published attempt stays strictly enforced across
  later restarts and re-registrations, while a rolled-back attempt (restoring
  a previous owner or freeing the name) leaves the task with the generic
  unverified semantics in both push scripts and `replierContinuity`, and
  never serves as late-reply proof. Ledgers without `to_runtime_attempt` are
  unchanged.
  The identifiers are not secrets, so this prevents accidental cross-runtime
  replies, not deliberate impersonation under the loopback trust model.

## Other open questions

- What principal an allowlist entry names (mailbox name, seat, or credential
  subject), and whether rights transfer with an audited name takeover.
- Who may write each tuple class after G1 (delegating writes to a designated
  owner session is the proposed next step).
- Cross-host liveness, if I-3 option 2 is ever chosen.
- Server-side MCP discovery for the credentialed path: RFC 9728
  `/.well-known/oauth-protected-resource` and a `WWW-Authenticate` challenge,
  preserving the existing refuse-to-start behaviour and constant-time compare.
