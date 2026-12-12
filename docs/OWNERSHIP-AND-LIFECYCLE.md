# Setup, ownership and lifecycle

How a gptqueue deployment is actually set up, who owns a registration, and how
sessions are kept alive and released. Everything below describes shipped
behaviour; where a feature is out of scope for the current slice it says so.

Applies to the release after `0.1.1` (unreleased work described in
[CHANGELOG](../CHANGELOG.md)).

## 1. The two shipped deployment shapes

### Direct mode (default)

Every agent process is its own Redis client. Nothing to configure beyond
`REDIS_URL`.

```bash
# one MCP client on stdin/stdout, Redis directly
GPTQ_AGENT_NAME=alice node dist/mcp-server/index.js

# or a shared HTTP endpoint that each client connects to
node dist/transports/http.js --port 3001
```

### Daemon mode (opt-in)

A daemon owns Redis; agent-facing processes become thin clients that hold **no
Redis connection at all**. This is selected with one environment variable — no
new command-line flag, so existing invocations are unaffected:

```bash
# 1. the daemon (loopback only by default)
node dist/transports/http.js --port 3001

# 2. a thin client for one agent, pointed at that daemon's MCP endpoint
GPTQUEUE_DAEMON_URL=http://127.0.0.1:3001/mcp GPTQ_AGENT_NAME=alice \
  node dist/mcp-server/index.js
```

Rules the thin client enforces at startup:

- the URL must be `http:`/`https:` **and** a loopback host
  (`127.0.0.1`, `localhost`, `::1`); anything else exits 1 (`daemon_mode_invalid`);
- HTTP redirects are refused, so the hop cannot leave loopback;
- an unreachable daemon exits 1 with a clear error and **never** falls back to a
  direct Redis connection (`daemon_unreachable`);
- the daemon's tool catalog must match this build by tool **name and
  wire-visible input schema**, or startup is refused as incompatible. This keeps
  an upgrade from silently proxying a tool whose arguments changed.

See [DAEMON-SLICE-1.md](DAEMON-SLICE-1.md) for the design record and the full
variable list, and [OPERATING_RULES.md](OPERATING_RULES.md) for test/CI
prerequisites.

### What is *not* in this slice

Queue-level groups, priorities beyond class-aware admission, LAN exposure and
LAN credentials are **out of scope** for this release. There is **no group
routing**: the operator rulings reserve the `@` prefix for group addresses, but
that reservation is **not yet enforced** — a name such as `@ops` is currently
*accepted* by the mailbox name rule (1-128 characters, no control/format or
line-separator characters, no leading or trailing whitespace), and would simply
be an ordinary agent name. **Do not use a leading `@`**: it occupies the
namespace reserved for group addresses.

Nothing in daemon mode changes how mail is ordered or admitted: waking mail is
admitted by its own quota under the fixed inbox cap (see
[QUEUE-CAPACITY.md](QUEUE-CAPACITY.md)), and `claim_tasks` returns it ahead of
quiet mail, FIFO within each class ([OPERATING_RULES.md](OPERATING_RULES.md) §5).

Diagrams below are Mermaid: they render on GitHub and in Mermaid-aware viewers,
but not in a plain terminal pager — the prose stands on its own without them.

## 2. Direct mode: registration and close

```mermaid
sequenceDiagram
    participant A as Agent process
    participant R as Redis
    A->>R: register_agent(name)  [leases + heartbeat start]
    R-->>A: {name, session_id}
    Note over A,R: tools run locally against Redis
    A->>R: close_session  [session closed, heartbeat deleted]
    Note over A,R: registry entry + mailbox are kept for a later resume
```

## 3. Daemon mode: who talks to Redis

```mermaid
sequenceDiagram
    participant T as Thin client (stdio)
    participant D as Daemon (HTTP MCP)
    participant R as Redis
    T->>D: initialize + tools/list
    D-->>T: catalog (name + input schema) and instructions
    T->>T: verify catalog matches this build, refuse if not
    T->>D: gptqueue/identity/subscribe (opt-in, private)
    T->>D: GET /mcp  (standing SSE stream = liveness)
    T->>D: register_agent(name)  [forwarded]
    D->>R: register + lease + heartbeat
    D-->>T: {name, session_id}
    D-->>T: gptqueue/identity {name, session_id, generation}
    Note over T,D: tool calls are forwarded; the thin client holds no Redis client
    T->>D: DELETE /mcp (graceful shutdown)
    D->>R: release this session's registration (see §4)
```

The thin client is a proxy, not a Redis client: it lists the daemon's tools,
forwards `tools/call`, and reports the daemon's own identity transitions. Two
consequences worth knowing:

- **Instructions and catalog come from the daemon**, so an agent is told how to
  use gptqueue identically whichever entry point it reached.
- **Identity is relayed, never guessed.** The daemon sends its connection's real
  transitions (register, rebind, adoption, close, unregister) over a private
  notification channel; a failed call never renames the session.
  The local Claude session record follows the **bound** identity: it is written
  for the identity the connection is bound to and removed when that identity
  ends. A registration retained for teardown is not the record's subject, so the
  record is intentionally not re-pointed at it.

## 4. Ownership lifecycle

A connection's **current** identity can be one of:

| State | How it got there | Meaning |
|---|---|---|
| **owned** | `register_agent`, or a fenced continuity adoption | This connection created (or was granted) the registration and may release it |
| **borrowed** | a session resumed by `session_id` (`ensureSession` / `reconnectSession`) | Someone else created it; this connection is a guest |
| none | after a close/unregister, or before registering | No session identity |

A connection can hold a borrowed identity while still owning an earlier
registration. That distinction is what keeps cleanup safe. After a close or
unregister the current identity is always none; when a DIFFERENT owned
registration is retained (rule 2) the connection still reports that registration
as owned, and only teardown releases it.

```mermaid
stateDiagram-v2
    [*] --> Unregistered
    Unregistered --> Owned: register_agent
    Unregistered --> Borrowed: resume session_id
    Owned --> Borrowed: resume session_id (A retained)
    Borrowed --> Owned: register_agent (new registration)
    Owned --> Unregistered: close_session / unregister (also released)
    Borrowed --> Unregistered: close_session / unregister (B only; A retained)
    note right of Borrowed
        An owned record retained here is
        released by the transport teardown,
        non-destructively.
    end note
```

Rules, as shipped:

1. **`close_session` and `unregister_agent` act on the current identity only.**
   Unregister is destructive for the identity it targeted; it does not touch a
   *different* registration this connection happens to own.
   Note the asymmetry inside that rule: `close_session` is per-session, but
   `unregister_agent` is destructive **by name**. The registry entry, queue,
   mailbox metadata and heartbeat are keyed by name, so unregistering one holder
   of a shared name removes them for the other holders too (only its own session
   record and membership are removed individually). Use `close_session` when a
   shared name must survive.
2. **A different owned registration is retained, not forgotten.** Cleanup would
   otherwise leak it: an agent left online with its name held and no owner to
   reap it. Records are matched on **name and session**, so a rotation is never
   mistaken for the retained one. A release that fails transiently — either the
   record lookup or the close itself — is retried a bounded number of times inside
   the same final teardown call, because the transport tears down once and then
   shuts down. (An interactive `close_session` or `unregister` makes one attempt
   and keeps the entry for teardown.) If every attempt fails the entry stays
   tracked in case a later close happens; at the final teardown none does, so its
   record is left to the next prune rather than being dropped here.
   Only a record that is gone or no longer ours is dropped.
3. **Teardown releases an owned registration non-destructively**: its session
   and heartbeat end (the agent goes offline, the name becomes free) while its
   mailbox and queued mail are kept.
   Consequence worth stating plainly: the retained owned A does **not** stay
   online after a borrow. This connection has ONE heartbeat and lease, and a
   rebind moves them to the bound identity, so A's heartbeat and lease lapse on
   their own (about 30 s) and A reads offline — independently of teardown. What
   retention buys is a clean release: A's *record* survives until teardown, which
   closes its session and keeps its mailbox and queued mail. If A must stay
   online across a borrow, that would require refreshing both registrations,
   which is a behaviour change rather than a documentation one.
4. **A newer registration wins.** If the connection registers again before
   teardown, that newer registration is the one released; the older one is not
   clobbered.
5. **Borrowed registrations are never closed implicitly.** A guest stopping only
   stops refreshing. In particular, a **borrowing client's exit does not free the
   owner's name**: the name is freed by the owner's own exit, by an explicit
   `close_session` from the bound identity, or by lease expiry — not by a guest
   disconnecting.

### Ownership in sequence

```mermaid
sequenceDiagram
    participant X as Connection X
    participant R as Redis
    participant T as Transport teardown
    X->>R: register_agent(A)          [A owned: registry, queue, heartbeat, session]
    X->>R: resume session B           [now bound to BORROWED B, still owns A]
    X->>R: close_session              [targets B ONLY: session+heartbeat closed,<br/>registry+queue kept]
    Note over R: A is untouched; its heartbeat/lease lapse on their own (~30 s)<br/>because this connection now serves B, so A reads offline without teardown
    X->>R: unregister_agent           [targets B ONLY: session, registry, queue deleted]
    Note over R: nothing of A's is destroyed
    T->>R: release owned registration [A: session closed, heartbeat deleted,<br/>registry+mailbox+queue RETAINED]
    Note over R: A is now offline, its name free, its mail kept
```

## 5. Liveness and expiry (daemon mode)

The daemon decides when a client is gone. The signal is the client's standing
`GET /mcp` stream — not a timer the client sends.

```mermaid
sequenceDiagram
    participant T as Thin client
    participant D as Daemon
    T->>D: GET /mcp (SSE) — accepted
    Note over D: session is CONNECTED (never expired, however quiet)
    T--xD: connection lost (crash, kill -9)
    Note over D: accepted stream closes → grace period starts (default 5 s)
    alt client reconnects within grace
        T->>D: GET /mcp (SSE) — accepted before the deadline
        Note over D: deadline cleared; session survives
    else grace expires
        D->>D: close session → agent offline, name free, mailbox kept
    end
```

- Only a stream the server **accepted** counts. A refused `GET` (406 without
  `Accept: text/event-stream`, or 409 for an overlapping stream) changes
  nothing: it cannot start a grace, cannot clear one that is already running,
  and cannot take ownership from an accepted stream.
- A **pending reconnect is protected from the moment it arrives.** Between the
  request arriving and its headers committing, the session is indistinguishable
  from a dead one, so any deadline is paused for it and the sweep skips it. A
  refusal restores the exact prior deadline (so a refused `GET` never extends
  one); the pause is capped (30 s) so a request that never commits cannot hold a
  session forever.
- A client that never opens a stream (a plain POST-only HTTP client) is not
  treated as disconnected; it keeps the idle timeout instead.
- `GPTQUEUE_HTTP_DISCONNECT_GRACE_MS=0` **disables** the disconnect sweep; a
  disconnected session then persists until the idle timeout.

## 6. Failure behaviour

| Situation | What happens |
|---|---|
| `GPTQUEUE_DAEMON_URL` malformed, non-http(s), or non-loopback | exit 1, `daemon_mode_invalid`; no connection is attempted |
| Daemon unreachable at startup | exit 1, `daemon_unreachable`; no Redis is opened |
| Daemon presents a different catalog | startup refused as incompatible; no proxying |
| Automatic registration refused (e.g. name held) | exit 1; `startup_registration_failed` carries the code, followed by the outer `daemon_mode_failed` |
| Call in flight when the daemon is lost | tool error `DAEMON_UNAVAILABLE` (retryable), never a bare transport message and never a Redis error |
| Daemon restarted under a live proxy | `DAEMON_SESSION_EXPIRED`: restart the proxy; the call is **not** replayed because its outcome is unknown |
| `receive_message` with `timeout: 0` | no deadline: ends on a message, caller cancellation, shutdown, or daemon loss |
| A `receive_message` is cancelled | cancellation is relayed to the daemon, which releases the blocking receive. Cancelling **while the receive is still waiting** touches no message. If a message arrives in the same instant as the cancel, the pop is destructive and at-most-once, so that message can be **lost** — the same caveat as any `receive_message`, which is why `claim_tasks` + `acknowledge_tasks` is the at-least-once path |

## 7. Operating notes

- Redis stays loopback-only. A non-loopback HTTP bind requires
  `GPTQUEUE_HTTP_TOKEN`; daemon mode itself refuses non-loopback URLs. On a
  loopback bind the token is optional, so the real boundary is the local user
  account: the thin client's catalog check establishes build integrity, not that
  the daemon is yours. Confirm the daemon's startup banner or `/health` (and its
  port) before pointing agents at it.
- Tests use a private disposable Redis and a short `TMPDIR` outside any Git
  worktree; `python3` is required by the build lock and one fixture. Details in
  [OPERATING_RULES.md](OPERATING_RULES.md).
- All examples here use loopback addresses and placeholder agent names.
