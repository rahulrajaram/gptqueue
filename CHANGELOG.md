# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project adheres to
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Changed
- `claim_tasks` is waking-first (decision P1): a batch returns every waking
  entry (a `task`, or a `result`/`error` answering your own outstanding
  request) ahead of any quiet entry, arrival order within each class. The inbox
  cap, admission and wake timing are unchanged. `receive_message` stays strictly
  FIFO. Mail already queued at upgrade needs no migration: it is classified
  when claimed.

### Security
- **Sender proof covers every message type (ID-2).** A send made through a
  registered session is rechecked in the push script, atomically with the
  queue write, for `result`, `error`, `status` and `ping` as well as `task`: a
  session can no longer push any type under a name it does not hold
  (`SESSION_UNAVAILABLE`, nothing written). Sessionless internal senders
  (watchdog, dead-letter notice) are unchanged.
- **Replies check the replier's registration continuity (ID-5), when provable.**
  A correlated `result`/`error` from a re-registered recipient is refused with
  the new code `RECIPIENT_REGISTRATION_CHANGED` (nothing written, request not
  settled) when the task recorded the recipient's runtime identity and the
  replier does not prove that same runtime. Without a recorded runtime
  (generic clients, tasks sent before this release) the reply is accepted as
  before and logged as `reply_registration_unverified`. Codex/pi prove their
  runtime through their runtime-mailbox binding; OpenCode, the Claude Code
  stdio server and the agy sentinel through a new expiring runtime-continuity
  record.
- **`register_agent` takes an optional `runtime_identity`** (`client`,
  `runtime_id`, optional `working_directory`; strict, length- and
  charset-checked). A client that re-registers after a restart with the same
  identity can still answer tasks received before it; a different identity is
  refused with `RECIPIENT_REGISTRATION_CHANGED`. Claude Code in daemon mode now
  supplies its Claude session (or process) automatically, so it records
  continuity like the direct-mode stdio server. Clients that omit it are
  unchanged (accepted, logged `reply_registration_unverified`). A host-declared
  identity always wins over a supplied one, and it is never sender proof.
- Review follow-ups: a supplied identity is namespaced (key and value) so it
  can never satisfy ID-5 for a host-declared runtime whose public identifiers
  it copies; a reply accepted through one is logged
  `reply_continuity_supplied`. The daemon-mode thin client now sends its Claude
  identity out of band in request `_meta` (host-declared, so it still matches
  direct-mode Claude) and drops a local value the daemon would refuse. An
  identity is adopted only once the registration succeeds, so a refused
  `AGENT_NAME_HELD` attempt changes nothing. `working_directory` also refuses
  C1 controls, U+2028/U+2029 and bidirectional controls.
- **Upgrade the daemon and its thin clients together.** The `register_agent`
  schema change makes the catalog check refuse a mismatch in both directions:
  a new thin client with an old daemon, and an old thin client with a new
  daemon.

### Fixed
- A malformed Redis URL (`REDIS_URL`, `GPTQUEUE_REDIS_URL`, `--redis-url`,
  OpenCode `options.redisUrl`) now fails fast with an error naming the source
  and the value, password redacted, instead of ioredis silently connecting to
  localhost:6379 (e.g. `redis://`, `redis://:pw@`, `redis://host:notaport`,
  `redis:/x`, `unix:`, or a `?host=`/`?port=`/`?path=` query). Servers exit 1;
  CLIs report it as a usage error; the Claude, agy and Codex hooks log
  `redis_url_invalid` and fail open. One shared check (`src/core/redis-url.ts`)
  accepts `redis://`, `rediss://`, `/abs/path.sock[?db=N]` and
  `unix:///abs/path.sock[?db=N]`, and also refuses any accepted spelling that
  ioredis would resolve to a different host, port, socket or database (e.g. a
  percent-encoded host such as `redis://%68ost`). Error messages mask the
  password and every query value except `db` and `family`.
  **Newly refused** (ioredis used to accept these, often by falling back to a
  default): a scheme-less `host:port`; `unix:/abs.sock` (single slash); a socket
  path with `?db=16` or higher, or with any query option other than `db`; a
  non-numeric `?db=` on a TCP URL; port 0; percent-encoding in the host; and any
  whitespace, including spaces in a password or a socket path.

## [0.2.0] - 2026-12-06

### Added
- Opt-in **daemon mode**: set `GPTQUEUE_DAEMON_URL` to a loopback MCP endpoint and
  the stdio server becomes a thin client that holds **no Redis connection**,
  proxying the daemon's tools instead. The daemon is the only Redis client, per
  connected session. Direct-Redis mode remains the default and is unchanged.
  The client refuses a non-loopback URL, refuses HTTP redirects, refuses a daemon
  whose tool catalog differs by name or wire-visible input schema, and fails
  clearly when the daemon is unreachable — it never falls back to Redis.
- The thin client advertises the same server instructions as direct mode
  (`initialize.result.instructions`), so an agent is told how to use gptqueue
  identically on every entry point.
- Session identity is **relayed, not guessed**: the daemon pushes its own
  connection's identity transitions (register, rebind, adoption, close,
  unregister) over a private opt-in notification channel, with a monotonic
  generation so out-of-order delivery cannot revive a stale identity.
- `receive_message` with `timeout: 0` ("wait until a message arrives") is now
  genuinely unbounded in daemon mode: it ends on a message, caller
  cancellation, shutdown, or daemon loss — no proxy deadline is imposed.
- `GPTQUEUE_HTTP_DISCONNECT_GRACE_MS` (default 5000) expires a session whose
  accepted standing stream closed and did not reconnect, freeing the agent and
  its name while keeping the mailbox; `0` disables that sweep.
- Docs: [docs/OWNERSHIP-AND-LIFECYCLE.md](docs/OWNERSHIP-AND-LIFECYCLE.md) covers
  deployment shapes, the ownership lifecycle, liveness, and failure behaviour
  with sequence diagrams.

### Changed
- Session ownership is tracked explicitly (owned vs borrowed). `close_session`
  and `unregister_agent` act on the **current** identity only; a different
  registration the connection owns is retained for teardown, which releases it
  non-destructively (offline, name freed, mailbox and queued mail kept).

### Fixed
- `gptqueue-http --help`, `-h` and `--version` now print usage or the version and
  exit 0 without connecting to Redis or binding a listener. Previously every
  argument except `--port` was ignored, so `--help` started the server and kept
  running.

  Argument handling is otherwise unchanged: `--port` is still read with
  `parseInt(_, 10)` with an empty or non-numeric value falling back to
  `GPTQ_HTTP_PORT`, then the default, and unrecognized arguments are still
  ignored. Reported version now matches `package.json` (0.2.0).
- A connection that owned a registration and then resumed another session no
  longer leaks the owned one on `close_session`/`unregister_agent`, and no longer
  destroys the other registration's mailbox.
- A reconnect that arrives just before a session's grace deadline is no longer
  expired: the deadline is paused from the moment the request arrives, restored
  exactly if the request is refused, and bounded so a hung request cannot hold a
  session forever.
- `fs.rmSync` is no longer used to remove pointer/staging links: non-recursive
  removal throws `ERR_FS_EISDIR` for a symlink to a directory on current Node,
  which made a crash-left staging link break activation permanently.

## [0.1.1] - 2026-11-24

### Changed
- Published on npm as `@rahulrajaram/gptqueue` after npm refused the unscoped
  name. Installed command names are unchanged.

### Added
- Tag-triggered releases use npm trusted publishing (OIDC) to stage packages
  with provenance for maintainer approval with 2FA.

## [0.1.0] - 2026-11-22

Initial public release.

### Changed
- Node.js 22 is the minimum supported version (`engines` and CI now cover 22 and 24); Node.js 20 reached end of life in
  April 2026.

### Added
- MCP server over stdio and Streamable HTTP, backed by Redis.
- Durable agent registration and session leases; bounded per-agent inboxes.
- At-least-once task delivery with `claim_tasks` / `acknowledge_tasks`, lease renewal,
  and bounded lazy recovery of expired claims.
- Caller-bound recovery helpers: `claim_details`, `release_claim`, `list_my_claims`.
- Dead-letter queue with `dlq_status` / `dlq_requeue` and dead-letter notices.
- Inbox wake events (Redis Streams) so idle runtimes wake on new mail.
- Registered-shell sidecars for Claude Code, Codex, Pi and OpenCode, plus a headless
  worker mode.
- PTY wrapper and Claude Code hook/stop-gate integration.
- Immutable, verified runtime releases with readiness-gated activation and rollback
  (`scripts/install-runtime.mjs`).
- A private, socket-only Redis started by the test suite for hermetic tests.

[Unreleased]: https://github.com/rahulrajaram/gptqueue/compare/v0.1.1...HEAD
[0.1.1]: https://github.com/rahulrajaram/gptqueue/compare/v0.1.0...v0.1.1
