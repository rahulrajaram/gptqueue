# Loopback daemon — slice 1 scope (M1)

Status: **implemented (slice 1), opt-in.** The daemon slice described here ships
behind `GPTQUEUE_DAEMON_URL`; direct-Redis mode remains the default. See
[OWNERSHIP-AND-LIFECYCLE.md](OWNERSHIP-AND-LIFECYCLE.md) for the release-facing
description of setup, ownership and liveness, and "As built" below for the
behaviour this document's design was implemented against.

## Why a daemon

Before this slice, every gptqueue entry point was its own Redis client:
`RedisClient` opens two eager ioredis connections in its constructor, so each
agent process held its own connections, lease refresh and heartbeat timers. The
operator ruling of 2026-11-22 (LAN brief, amendment 2) makes client-server the
default: **a daemon is the sole Redis client and entry points become thin
clients.** LAN access is then an opt-in bind plus auth on that same daemon,
rather than a second design.

Slice 1 introduced that shape on loopback for the stdio entry point only, behind
an opt-in switch; it changes who owns Redis, not what anyone can reach.

## What slice 1 delivers

The stdio MCP entry point (`gptqueue-server`) runs with **no Redis connection of
its own** in daemon mode and serves the same 19 tools by forwarding them to a
loopback daemon. The daemon is the only process that talks to Redis. The
direct-Redis implementation in `src/mcp-server/stdio.ts` is unchanged.

In scope (as originally scoped, with the delivered mechanism noted):

- A stdio entry point that holds no Redis client, backed by the daemon over
  loopback HTTP. This design planned a thin-client `RedisClient` with the same
  public interface; the delivered boundary is an MCP **proxy** that forwards
  `tools/call` and reuses the daemon's own tools unchanged (see "As built").
- An opt-in switch on the stdio entry point that selects that path. The default
  is unchanged: direct Redis, exactly as today.
- Tests that start the daemon, run the stdio entry point in thin mode with no
  Redis URL in its environment, and show tools still work; plus a test that the
  default path is unchanged.

Out of scope for this slice (later milestones or other owners):

- Any non-loopback bind, TLS, credentials, authorization, groups, priorities.
- Porting the parked `lan-support` branch (fcc1dda). It is the reference
  implementation of this design and carries unscrubbed ancestry: read it, port
  ideas as fresh commits, never merge it or copy its history.
- Touching the other entry points (registered shells, wrappers, `gptqueue-session`).
  One entry point is the whole slice.

## Why this is a narrow seam

Measured on this branch:

- All 19 tools are written against the `RedisClient` class, not ioredis.
- No tool reaches the raw `.redis` / `.subscriber` connections.
- The tools call 12 distinct `RedisClient` methods: `closeCurrentSession`,
  `correlationRecipientChanged`, `ensureSession`, `getQueueStatus`,
  `listAgentsPage`, `receiveMessage`, `register`, `requireRegistered`,
  `sendLateReply`, `sendMessageIdempotent`, `sendMessageWithOutcome`,
  `unregister`.

So the seam is narrow whichever boundary is drawn: the tools are written against
`RedisClient` and never reach the raw connections, so the daemon can run them
unchanged. As built, the slice is one proxy module plus one switch; the 12
method calls above are why the daemon, not the client, performs the Redis work.

## The hard part: blocking calls and liveness

Two behaviors did not survive a naive "HTTP per method" port and needed to be
resolved before implementation:

1. **`receiveMessage` blocks** (long-poll up to the caller's timeout). Over
   HTTP this becomes a held request or a stream; the daemon's per-session idle
   sweep must not reap a session with a poll in flight (the current sweep
   already counts open requests, which helps).
2. **Lease refresh and heartbeat timers live in `RedisClient`.** In thin mode
   the daemon must own liveness for the agent, or the agent goes offline the
   moment its client has no Redis connection to refresh with. This is **settled
   (D2)**: the daemon tracks each connected client session and expires
   disconnected sessions, so the thin client carries no liveness timer. The
   detection and expiry detail that remained was implementation, and it now
   exists — see Liveness in "As built" below.

## Decisions

### Settled (operator, 2026-12-05)

| # | Decision | Ruling | Consequence for the slice |
|---|----------|--------|--------------------------|
| D2 | Who owns lease/liveness in thin mode | **The daemon tracks each connected client session and expires disconnected sessions.** | Liveness is derived from the daemon's view of the client session, not from a lease the thin client refreshes. The thin client holds no liveness timer. |
| D3 | Behavior when the daemon is unreachable | **In explicit daemon mode, startup or the tool call fails with a clear error. Redis stays behind the daemon.** | No silent fallback to a direct Redis connection, ever: a fallback would defeat "sole Redis client". The error must name the daemon and the mode so the operator can tell it apart from a Redis outage. |
| S1 | Network scope | **Loopback only. LAN exposure and all LAN credentials are deferred.** | Nothing in this slice binds a non-loopback address or introduces a credential. |

D5 (session semantics) is largely settled by D2: sessions are the unit the
daemon tracks and expires, so "one daemon session per thin-client process"
stands. The remaining detail (how a disconnect is detected and how long before
expiry) is an implementation choice, not a ruling.

### Settled at implementation (were lead-level choices)

| # | Decision | Settled as |
|---|----------|-----------|
| D1 | Transport for the loopback client-daemon hop | The existing Streamable HTTP MCP daemon (`src/transports/http.ts`), one MCP session per thin client |
| D4 | Switch: env, argv or both, and its name | Env var `GPTQUEUE_DAEMON_URL`; unset means direct-Redis behavior. No new CLI flag is introduced |

Both were left to implementation and are settled by the shipped code: the daemon
is the existing HTTP transport, and the switch is the environment variable above.
The scope in this document is retained as the historical design record — it
described what would be built before the slice was implemented. The slice has
since shipped (see Status and "As built"); nothing in this section is a pending
decision.

## Acceptance for slice 1 (met)

- With the daemon running and **no Redis URL in its environment**, the stdio
  entry point in thin mode registers, sends, receives, claims and acknowledges.
- Exactly one process holds Redis connections: the daemon. Verified by
  inspection, not by assertion.
- Default mode is unchanged: the direct-Redis path behaves as before. (Test
  harness files were adjusted for CI reliability — fixture teardown timeouts and
  the TMPDIR preflight — not for default-mode behavior.)
- No new dependencies.

These are the criteria the implementation was accepted against; the daemon-mode
suite (`tests/daemon-mode.test.ts`) and its default-path test cover them.

## Related

- `src/transports/http.ts` — the loopback HTTP daemon this slice reuses.
- `src/mcp-server/daemon-proxy.ts` — the thin MCP proxy that serves the same
  tools through the daemon, and the private identity channel it subscribes to.
- `src/mcp-server/index.ts` — the entry point that selects direct or daemon mode.
- `src/mcp-server/redis-client.ts` — the Redis client the daemon runs; the tools
  are written against its interface.
- `src/mcp-server/stdio.ts` — the direct-Redis entry point, unchanged by this slice.
- `docs/QUEUE-CAPACITY.md`, `docs/WATCHDOG.md` — admission and liveness rules the daemon must preserve.

## As built: actual behaviour

### Selecting daemon mode
Opt-in only, via one environment variable. Unset or blank means the existing
direct-Redis behaviour, unchanged.

    GPTQUEUE_DAEMON_URL=http://127.0.0.1:3001/mcp gptqueue-server
- Only `http:`/`https:` URLs are accepted, and only loopback hosts
  (`127.0.0.1`, `localhost`, `::1`). Anything else is a startup error
  (`daemon_mode_invalid`, exit 1) — never a silent fallback to direct mode.
- HTTP redirects are refused (`redirect: "error"`), so the hop cannot be moved
  off loopback.
- The daemon URL must point at a daemon's MCP endpoint (`/mcp`), started with
  the existing `gptqueue-http [--port <port>]` entry point. No new CLI flag is
  introduced; the switch is the environment variable, so existing invocations
  and `--help`/`--version` are unaffected.
- `gptqueue-http` resolves help and version before it reads any port, over the
  whole command line: `-h`/`--help` and `--version` are recognised anywhere,
  including immediately after `--port`, so `gptqueue-http --port --help` prints
  usage instead of treating `--help` as a port value. Priority is help over
  version regardless of order (`--version --help` prints usage); unrecognised
  arguments are still ignored, and `--port` still falls back to `GPTQ_HTTP_PORT`
  and then the default when its value is missing, empty or non-numeric.

### What the thin client does
It is an MCP **proxy**: it lists the daemon's tool catalog and verifies that it
matches this build's `TOOL_CATALOG` by tool NAME and by each tool's wire-visible
input schema (type, required list and per-property schemas), refusing a
daemon that differs; then it forwards `tools/call`. Tools execute inside the daemon against a real `RedisClient`. The
thin process opens no Redis connection — it has no Redis URL and never
constructs a client.

Startup registration follows direct mode's rule exactly: `argv[2]` wins,
otherwise `GPTQ_AGENT_NAME` unless this is a headless worker session. It runs
through the same `registerClaudeAware` helper direct mode uses, so the two
behaviours stay aligned:

- `GPTQ_AGENT_SHARED=1` registers with `shared: true`, so several sessions can
  hold one name (an exclusive registration of a live name still fails).
- With `GPTQ_CLAUDE_SESSION_RECORD=1` (and not shared), a held name waits for a
  dead holder's lease to lapse and then tries the bounded fallback candidates,
  exactly as direct mode does; errors keep their type (`AGENT_NAME_HELD` with
  `details`) across the daemon hop.
- A final registration failure is a clean exit 1 with the event
  `startup_registration_failed` (carrying the error `code`), never a silently
  unregistered start. `close_session` then `register_agent` again works as in
  direct mode.
- The local Claude session record for hooks is still maintained: it is a
  filesystem publisher driven by an identity source, so daemon mode keeps it in
  step on register, on a session resumed by `session_id`, and on close. No Redis
  connection is opened in the thin client to do this. (The worker-session rule
  is the same as direct mode: a headless worker publishes no record.)

### Identity is relayed, never guessed

The thin client does not infer its identity from tool results. The daemon relays
its own connection's identity transitions -- register, a rebind through a
session id, continuity adoption, `close_session` and `unregister_agent` -- over a
private, opt-in MCP notification channel (`gptqueue/identity`, subscribed with
`gptqueue/identity/subscribe`):

- the source is the daemon's `RedisClient.onIdentityChange`, so it reflects the
  real underlying connection; an unrelated error never clears the identity, and
  a rebind is seen even when the operation that caused it then fails;
- it adds no model-visible tool and changes no tool result shape, so internal
  metadata never appears in a public result;
- only the subscribing session's own name and session id are sent, so no other
  actor's session id is disclosed;
- every notification carries a monotonically increasing `generation` and the
  client ignores anything not newer, so out-of-order delivery cannot revive a
  stale identity.

### Identity record (implemented behaviour)

When `GPTQ_CLAUDE_SESSION_RECORD=1`, the thin client publishes the local record
that Claude hooks read:

- file: `<XDG_RUNTIME_DIR>/gptqueue-claude/session-<claude-pid>-<claude-start>.json`
  (falling back to `<tmpdir>/gptqueue-claude-<uid>` when `XDG_RUNTIME_DIR` is
  unset), directory created `0700`; the record names the Claude process and the
  thin client's own pid, so two clients never share a file;
- written with `agent` + `gptqueue_session_id` + `name_origin` when an identity
  is in effect (register, or a rebind through a `session_id`), and removed when
  the identity ends (`close_session`, `unregister_agent`, shutdown);
- never written by a headless worker session, and never written at all when the
  variable is unset — the default path is unchanged;
- content comes from the daemon's relayed identity, so it follows a rebind even
  if the operation that caused the rebind then fails.

### Diagnostic events (as emitted)

All of these are single-line JSON on stderr; stdout is the MCP channel.

| event | when | emitted by |
|---|---|---|
| `daemon_mode_invalid` | `GPTQUEUE_DAEMON_URL` is malformed, not http(s), or not loopback. Exits 1 before connecting. | `index.ts` |
| `daemon_mode_starting` | first line of a successful mode selection, before connecting | `daemon-proxy.ts` |
| `daemon_unreachable` | the daemon could not be reached or the transport failed during startup. Exit 1. No Redis is opened. | `index.ts` |
| `daemon_connected` | handshake done and the tool catalog matched | `daemon-proxy.ts` |
| `startup_registered` | automatic registration succeeded (`name`, `origin`) | `daemon-proxy.ts` |
| `startup_registration_failed` | automatic registration failed (`name`, `code`, `message`) — the SPECIFIC failure | `daemon-proxy.ts` |
| `daemon_mode_failed` | the whole daemon-mode start failed for a reason other than unreachability (e.g. a registration refusal, or a catalog mismatch). Exit 1. | `index.ts` |
| `daemon_mode_stopped` | graceful shutdown finished | `daemon-proxy.ts` |

`startup_registration_failed` and `daemon_mode_failed` are different layers and
can appear together: a refused registration (for example a held name) logs
`startup_registration_failed` with `code`, then the throw leaves daemon-mode
startup, so `index.ts` logs the outer `daemon_mode_failed` and exits 1. Use
`startup_registration_failed` for *why* registration failed and the outer event
to know that startup itself ended. An unreachable daemon produces
`daemon_mode_starting` then `daemon_unreachable` only (no `daemon_connected`).

### Deadlines
- A bounded call gets a proxy deadline of 90 s (longer than the 60 s maximum
  `receive_message` bound), so a healthy caller is never cut off.
- `receive_message` with `timeout: 0` means *wait until a message arrives* and
  has **no deadline**. It ends only on: a message arriving, the caller
  cancelling, this process shutting down, or the daemon connection failing.
  It is forwarded below the SDK's request timer, which always arms a finite
  timeout and cannot express "unbounded".

### Cancellation
Cancelling a call propagates to the daemon as `notifications/cancelled` for the
exact request id, so a blocking receive is released and the next message stays
available. Unbounded calls use string ids (`gptqueue-raw:<n>`), disjoint from
the SDK's numeric id space, so concurrent calls on one session cannot receive
each other's results.

### Liveness (D2)
The daemon owns liveness per connected client session:
- A client that keeps its standing `GET /mcp` stream open is **connected** and
  is never expired, however quiet it is.
- If that stream closes and nothing is in flight, the session has
  `GPTQUEUE_HTTP_DISCONNECT_GRACE_MS` (default 5000 ms) to reconnect, then it is
  closed: the agent goes offline and its name is freed immediately.
- A client that never opens a stream (a plain POST-only HTTP client) is not
  treated as disconnected; it keeps `GPTQUEUE_HTTP_IDLE_TIMEOUT_MS`
  (default 1 h) as before.
- A reconnect is protected from the instant it ARRIVES, not from the instant
  its headers commit. Between the `GET` arriving and its response committing,
  the session is indistinguishable from a dead one, so any deadline is PAUSED
  synchronously and the sweep skips the session while an attempt is
  unclassified. If the attempt is refused, the exact prior deadline is restored
  (a refused `GET` therefore neither clears nor extends it); if it is accepted,
  the paused deadline is discarded. The pause is capped
  (`ATTEMPT_HOLD_CAP_MS`, 30 s) so an attempt that never commits and never ends
  cannot hold a session forever: past the cap the prior deadline applies again
  and the session expires normally. A refusal restores the paused deadline only
  if nothing set a NEWER one meanwhile: when an accepted stream closes while
  another attempt is still pending, its fresh grace is the truth and a later
  refusal must not erase it (that would strand the session until the idle
  timeout with the agent still heartbeating as online).
- Only a stream the server actually ACCEPTED counts. A refused `GET` (406 with
  no `Accept: text/event-stream`, or 409 for an overlapping stream) arrives
  already ended with a JSON body and changes nothing: it cannot make a
  POST-only session subject to the grace, cannot clear a disconnect deadline
  that is already running, and cannot take ownership from an accepted stream.
  Acceptance is observed from the response itself at header commit (still open,
  SSE content type) -- never assumed from the attempt, and never sampled on a
  timer, so a slow reconnect cannot be missed and expired.
- `GPTQUEUE_HTTP_DISCONNECT_GRACE_MS=0` DISABLES the disconnect sweep: a session
  then persists until the idle timeout instead of being expired on stream loss.
  Zero therefore means "no automatic disconnect expiry", not "expire instantly".
- A graceful shutdown ends the session at once by sending an explicit
  `DELETE /mcp`; a real owner's name is free for re-registration immediately.
  This releases what THAT connection owns: a client that merely resumed
  (borrowed) someone else's session does not free the owner's name by
  disconnecting — only the owner's exit, an explicit `close_session`, or
  lease expiry does.

### Ownership of cleanup
Automatic teardown releases only registrations this connection **owns**
(created by `register_agent`, or granted by a fenced continuity adoption). A
registration **borrowed** by resuming an existing session id is never closed by
teardown; only its refresh stops. A connection that registers one name and then
borrows another releases the one it owns and leaves the borrowed one alone.
An explicit `close_session` keeps its baseline meaning and closes whatever the
caller is bound to.

### Failure behaviour
- Daemon unreachable at startup: exit 1 with a clear, named error
  (`daemon_unreachable`); no Redis is opened.
- Daemon restarted under a live proxy: the daemon no longer knows this
  session's id, so calls fail with `code:"DAEMON_SESSION_EXPIRED"` telling the
  caller to restart `gptqueue-server`. This is deliberately distinct from a
  transient outage, the call is NEVER replayed (its outcome is unknown), and
  later calls fail fast instead of re-sending to the daemon.
- Daemon lost mid-call: the call ends with the standard tool-error shape
  `{status:"error", error:{code:"DAEMON_UNAVAILABLE", retryable:true}}`,
  not a bare transport message and not a Redis error.
