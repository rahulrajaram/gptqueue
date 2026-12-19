# GPTQueue operating rules

The contract a consumer of this server operates under. These are behavior
guarantees and obligations, not suggestions; each is enforced or measured
by tests in this repository.

## 1. Delivery is at-least-once on the claim path

`claim_tasks` -> process -> `acknowledge_tasks` is the durable path. A task
is redelivered whenever its claim expires without acknowledgement. Your
handlers must therefore be idempotent or tolerate duplicate processing —
this is YOUR obligation, not the server's.

To settle part of a claim, use `acknowledge_messages` (`claim_id`,
`message_ids`): the selected messages are acknowledged and the rest stay in
the same claim with the same expiry, so they are still redelivered if that
claim expires. It is a separate tool, not an `acknowledge_tasks` option,
because an older server would ignore an unknown option and acknowledge the
whole claim. Any invalid selection (empty, duplicate, unknown or ambiguous
ids) is refused with nothing changed. Deferring ("parking") tasks beyond the
claim lifetime is not supported yet.

Producer-side dedup is a different thing: `send_message` with an
`idempotency_key` prevents the same sender creating duplicate *tasks* on
retry (bounded to 24 hours). It does not make your handler idempotent.

## 2. Two consumption paths exist; do not mix them on one inbox

- `receive_message` — **deprecated**. Destructive BLPOP,
  at-most-once: a message popped by a session that then fails is lost. It is
  **strictly FIFO**: it always takes the head of the inbox, whatever the
  message type, and does not apply the waking-first ordering of `claim_tasks`
  (§5). It still works for plain agents, but every runtime should consume with
  `claim_tasks`/`acknowledge_tasks` instead.
- `claim_tasks`/`acknowledge_tasks` — at-least-once, for durable actors;
  waking mail first (§5).

Durable actors (agents with an actor-directory record) are rejected from
`receive_message` at the tool boundary. Never build a runtime that uses
both paths against the same inbox.

## 3. Recovery semantics

- A claim expires at `ttl_seconds` (default 300, max 3600) after which the
  next claim on that inbox lazily recovers its unacknowledged tasks to the
  tail.
- The original `claim_id` is invalidated on recovery: a late ack from the
  slow worker fails with `unknown_claim`.
- Renewed claims stay live until the lifetime budget
  (`CLAIM_LIFETIME_BUDGET_SECONDS`, provisional 24h) is exhausted, after
  which recovery treats them like any expired claim.

## 4. Dead-lettering

A task recovered more than `RECOVER_CAP` times (provisional 5) without an
ack is moved to the actor's DLQ instead of the inbox. DLQ entries are
visible with `dlq_status` and re-queueable with `dlq_requeue` (fresh
recovery budget). A registered-shell runtime (Codex, Pi, OpenCode) has the same
two tools, bound to its own mailbox, so it can restore its own dead-lettered
mail without the service owner. The DLQ is bounded (`DLQ_MAX_LENGTH`, provisional 1000;
oldest dropped). Dead-lettered work is NOT automatically retried — an
operator (you) decides.

## 5. Ordering

`claim_tasks` is **waking-first** (decision P1,
[design/PRIORITIES.md](design/PRIORITIES.md)): a batch holds every waking
entry ahead of any quiet entry, and arrival order holds within each class.

- **Waking**: a `task`, or a `result`/`error` answering one of your own
  outstanding requests from the peer you asked.
- **Quiet**: everything else (`status`, `ping`, stale or unowned replies).

The class is decided when you claim, by the same rule admission uses, so a
reply whose outstanding request has expired claims as quiet. With `max_batch`
smaller than the number of waking entries you get the earliest waking ones;
the rest, and every quiet entry, stay queued in arrival order. The inbox cap,
admission refusals and wake timing are unchanged, and there is no priority
field. Claims scan at most the first 1025 entries (the longest queue ordinary
sends can build); a waking entry that lossless writers (recovery, requeue,
migration) pushed further back is claimed once the head drains.

Waking-first is strict, so quiet mail can starve: while a consumer claims
fewer entries than the waking backlog and waking mail keeps arriving, quiet
entries can wait indefinitely. Quiet mail still occupies the inbox meanwhile,
so under such load quiet senders may see `full` more often. The cap rule
itself is unchanged.

`receive_message` ignores classes and pops the head: strictly FIFO (§2).

Recovery and `release_claim` re-enter tasks at the tail of the inbox, where
the next claim classifies them again. Absolute ordering across recoveries is
not guaranteed. If your workflow depends on strict FIFO across failures,
sequence explicitly with correlation ids in payloads.

## 6. Identity

- A durable actor's identity IS its registered agent name — `actor_register`
  derives it from the calling session. Divergent identities cannot be
  created.
- Sends to names that are neither registered agents nor durable actors are
  rejected with `unknown_recipient`; no queue keys are created.
- A session_id is the bearer credential for its agent. Protect it; anyone
  holding it can act as that agent (single-user deployment trust model).
- Sender proof covers every message type (ID-2). A send made through a
  registered session (`send_message`: `RedisClient.sendMessageWithOutcome` and
  `sendMessageIdempotent`) is rechecked
  in the push script, atomically with the queue write: the session must still
  hold the sender name (session `agent_name`, live lease, session-set
  membership, registry entry, and any presented runtime mapping). A failure
  writes nothing and returns `SESSION_UNAVAILABLE`. gptqueue's own sessionless
  senders are exempt by design: the watchdog and the dead-letter notice (both
  send as `gptqueue-system`, a name no session can register), direct
  `MailboxStore` users, and `RedisClient.sendMessage`, an in-process injection
  API with no tool caller. In-process code already has Redis itself, so these
  are not a trust boundary.
- ID-5 is enforced only when it is provable. When a task is sent, its ledger
  records the recipient's registry value (`to_registration_value`) and, if the
  recipient has proved a runtime identity, that runtime
  (`to_runtime_mapping_key`/`_value`). A correlated `result`/`error` from a
  re-registered recipient is then:
  - **refused** with `RECIPIENT_REGISTRATION_CHANGED` (not retryable) when the
    ledger recorded a runtime and the replier does not prove that same runtime.
    Nothing is written (no queue entry, inbox event, dedupe record or answered
    marker), so the request stays open. The late-reply path refuses the same
    case with the same code;
  - **accepted** when the replier proves the ledgered runtime (a restarted
    runtime: the rule the late-reply path also applies);
  - **accepted, as before ID-5,** when the ledger recorded no runtime: stdio,
    HTTP or other MCP clients that declare none (no `runtime_identity` on
    `register_agent`), and every task ledgered before this upgrade. The server logs
    `{"event":"reply_registration_unverified",...}` to stderr for each such
    reply. This fallback applies only to ordinary replies and also covers
    runtimes ledgered from unpublished provisional registration attempts.
    Unverified replies cannot be forwarded to an adopted requester, even if
    the replier's current runtime proof matches the unpublished evidence.
  Runtimes are recorded by: codex and pi sidecars (runtime-mailbox binding);
  OpenCode (native session id), the Claude Code stdio server (Claude session
  id, else the Claude process) and the agy sentinel (conversation id), through
  an expiring record written at every registration
  (`src/core/runtime-continuity.ts`). A session resumed by `session_id`
  inherits the owner's record only when the resuming client has no runtime
  identity of its own; one that has an identity re-records it for that agent
  (a known limitation, README "Known Limitations"). Any other client can
  record continuity by passing an optional `runtime_identity` (`client`,
  `runtime_id`, optional `working_directory`) to `register_agent` and passing
  the same value again when it re-registers after a restart; this includes
  the agy MCP's `register_agent` (the agy sentinel itself is host-declared).
  A supplied identity is namespaced so it never matches a host-declared one,
  a host-declared identity always wins over it (`runtime_identity_ignored`),
  a reply it lets through is logged `reply_continuity_supplied`, and it is
  never sender proof. Claude Code in daemon mode is host-declared: the thin
  client sends the identity direct mode declares in the register_agent
  request's `_meta`. These identifiers are not secrets (session and
  conversation ids, the working directory), so ID-5 prevents accidental
  cross-runtime replies under a reused name, not deliberate impersonation by a
  local process that knows them (single-user trust model). A stale
  runtime-continuity record never fails the sender proof above; it only
  forfeits the ID-5 continuation (a changed codex/pi runtime-mailbox binding
  still fails it, as before).

## 7. Wake (offline activation)

- The message is persisted BEFORE any wake is attempted: a failed or lost
  launch never loses accepted work.
- One wake lease per actor: concurrent sends coalesce onto a single launch.
- Launch contracts are governed by the operator allowlist
  (`~/.config/gptqueue/launch-allowlist.json` or `GPTQUEUE_LAUNCH_ALLOWLIST`,
  v2 exact argv templates); dispatch
  re-checks it fail-closed. Shells and interpreter inline-code flags are
  rejected regardless of the allowlist.
- A launched runtime proves itself by registering under the actor's name —
  that clears the wake lease (`runtime_ready`). A lease whose spawned pid
  dies is reconciled back to offline at the next presence read.
- Wake leases are 60s (provisional): a runtime that has not registered
  within that window returns the actor to offline and the next send
  re-dispatches.

## 8. Custody is orthogonal to messaging

Custody records govern worktree ownership between sessions; they do not
gate message delivery (that routing is a tracked future decision, not a
current behavior). Take custody before working a shared tree; a dead
custodian's claim is forfeited on lease expiry and takeover requires an
explicit inventory.

## 9. Provisional constants (calibrate from live data, not by editing casually)

| Constant | Value | Meaning |
|---|---|---|
| `RECOVER_CAP` | 5 | recoveries before dead-letter |
| `DLQ_MAX_LENGTH` | 1000 | per-actor DLQ bound (oldest dropped) |
| `RECOVER_COUNTER_TTL_SECONDS` | 604800 | orphan counter lifetime (7d) |
| `CLAIM_LIFETIME_BUDGET_SECONDS` | 86400 | max total claim lifetime (24h) |
| wake lease | 60 | offline-activation window |
| claim TTL default | 300 | per-claim lease, max 3600 |

## 9a. Daemon mode changes WHERE Redis lives, not what delivery means

Opt-in (`GPTQUEUE_DAEMON_URL`), the daemon owns Redis and agents run thin clients
that hold none. Proxied tools are the same tools, so **delivery semantics in
§1-§9 are unchanged**. Operator-visible defaults worth knowing:

- Scope: daemon mode covers the stdio MCP entry points only — `gptqueue-server`
  and the Claude wrapper (`gptqueue-claude-mcp`). The agy clients and sentinel,
  `gptqueue-turn-state` and the watchdog still connect to Redis directly.
- The Claude wrapper's `get_agent_details` tool reads Redis locally, so it is
  deliberately omitted in daemon mode (startup logs `adapter_tools_omitted`);
  every proxied catalog tool is still available.

- `GPTQUEUE_HTTP_DISCONNECT_GRACE_MS` (default **5000 ms**): when a connected
  client's accepted stream closes, the session stays alive this long so it can
  reconnect. After that the session closes — the agent goes **offline and its
  NAME becomes free**, so a sleeping laptop or a dropped SSH session can lose the
  name to another session within about five seconds (expect this, not an
  `AGENT_NAME_HELD` mystery). `0` disables that sweep; a session whose accepted
  stream has closed is then closed only by `GPTQUEUE_HTTP_IDLE_TIMEOUT_MS`
  (default 1 h), the same idle rule that already applies to a client that never
  opened a stream.
- `receive_message` with `timeout: 0` means "wait until a message arrives" and
  holds a request on the daemon indefinitely; size the daemon for the polls you
  expect. Cancelling the call releases it; cancelling **while it is still waiting**
  touches no message, but a cancel that races an arriving message can lose that
  message (the pop is destructive and at-most-once — use `claim_tasks` for the
  at-least-once path).
- A daemon restart under a live thin client surfaces `DAEMON_SESSION_EXPIRED`:
  restart `gptqueue-server`. The call is deliberately not replayed (its outcome
  is unknown).
- Before pointing agents at a daemon, confirm it is the one you started (its
  startup banner or `/health`); the client's catalog check catches build skew,
  not an impostor.

Full detail: [OWNERSHIP-AND-LIFECYCLE.md](OWNERSHIP-AND-LIFECYCLE.md).

## 10. Testing etiquette

The live server uses the production Redis (TCP `127.0.0.1:6379`, db0). Tests
and verify scripts reach Redis only through a private, socket-only instance
they own. The test helpers refuse every TCP Redis URL, and every Redis endpoint
variable handed to a child names that private instance (see below). The one exception is the operator tool `scripts/verify-claude-mcp.mjs` (see below).

### A private Redis per run

Every vitest run starts its OWN `redis-server` in `globalSetup`
(`tests/helpers/global-setup.ts`, implemented once in
`scripts/lib/owned-redis.mjs`):

- It listens only on a unix socket, `<run dir>/redis.sock`, inside a fresh
  0700 directory under `$TMPDIR` (`--port 0`: no TCP listener at all), and
  persists nothing (`--save ''`, `--appendonly no`).
- Before anything is exported, it is verified private over the socket:
  `CONFIG GET port` must be `0`, `CONFIG GET unixsocket` must be this run's
  socket, and `INFO server` `process_id` must be the spawned pid. Any
  mismatch stops the server and fails the run.
- Workers and every child they spawn get `<run dir>/redis.sock?db=15` in
  EVERY Redis endpoint variable: `REDIS_URL`, `GPTQUEUE_REDIS_URL` (which the
  OpenCode plugin prefers), `GPTQ_VERIFY_REDIS_URL`, and the `check-queue.sh`
  components `REDIS_HOST`, `REDIS_PORT` and `GPTQ_REDIS_DB` (a socket path is
  not a host or port there, so that TCP fallback fails closed). ioredis and the
  gptqueue entry points accept the socket form directly. Inherited values are
  replaced, never used.
- Teardown stops it (SIGTERM, then SIGKILL after a bound) and removes the
  run directory.

Child environments are built only with `privateRedisEnv(base, url)`
(`scripts/lib/owned-redis.mjs`, re-exported by `tests/helpers/test-redis.ts`).
It sets every endpoint variable above to the private URL, after any other key,
and throws for a TCP or foreign URL. A test or fixture that spawns a child with
a copy of `process.env`, or with its own instance, passes the env through it.

Tests read the connection only through `testRedisUrl()`
(`tests/helpers/test-redis.ts`). It accepts nothing but that private socket
form, in a 0700 run directory owned by this user, and refuses every TCP URL,
including `redis://127.0.0.1:6379/15`. There is no fallback. The shared flush
helper (`flushTestKeys`) also checks that the client itself is connected to
that socket and database, and deletes only `gptq:*` keys (never FLUSHDB).

### Concurrency

Each run has its own Redis instance and socket, and the integration HTTP
server binds an OS-assigned loopback port (`--port 0`; the bound port is read
from its startup line), so worktrees can run their tests at the same time.
Two limits remain. Builders in ONE checkout serialize around its shared
`dist/`, but suites can still read that directory while another run rebuilds
it; avoid overlapping test runs in one checkout. Some opt-in acceptance
helpers reserve a free port before spawning a server, which can race with
another process taking that port.

Some test paths need `python3` on `PATH`. It is not Python tooling for its own
sake; two existing mechanisms use it as a stand-in process:

- **Build lock:** a test run that needs a build goes through
  `scripts/lib/ensure-test-build.mjs`, which serializes builders with
  `python3 -c "import fcntl; fcntl.flock(3, fcntl.LOCK_EX)"`. Without `python3`
  the build step fails with an explicit "Could not start the Python fcntl lock
  helper" error instead of silently rebuilding per worker.
- **Stale-instance reaping:** `tests/private-test-redis.test.ts` spawns a
  `python3` stand-in with `argv0: "redis-server"` to impersonate a fake Redis
  process (it handles SIGTERM via `os.execvp`). That test cannot run without it.

A cold checkout therefore needs `python3` available before running the suite.

### Running tests

```sh
export TMPDIR=/path/to/short/disk-backed/tmp   # optional; writable, outside Git worktrees
node node_modules/vitest/vitest.mjs run tests/<file>.test.ts
```

There is no Redis URL to pass. The longest nested Redis socket path must fit in
107 bytes, so use a short writable `TMPDIR` that resolves outside Git
worktrees; Vitest checks both conditions before starting Redis.

Overrides:

- `GPTQ_TEST_REDIS_SERVER`: the `redis-server` binary (default
  `/usr/bin/redis-server`).
- `TMPDIR`: where run directories (`gptq-redis-XXXXXX`) are created.

Verify scripts (`scripts/verify-*.mjs`), the release installer
(`scripts/install-runtime.mjs`) and acceptance fixtures (`startOwnedRedis`)
start their own instance through the same helper.
The exception is `scripts/verify-claude-mcp.mjs`, an operator tool: it drives
whatever server the configured `REDIS_URL` names (the production Redis by
default), and its `selftest` writes throwaway `claude-verify-*` registrations
and messages there. Running it against a private instance is a backlog item;
until then, run it only when writing to that server is acceptable.
`node scripts/with-owned-redis.mjs -- <command>` runs a non-vitest command
against one.

### Crash safety

Each run directory records its owner (pid, process start time, pid namespace)
and the server's identity (pid, start time, exec'd argv, socket) in
`owner.json`. A process that exits without teardown still kills its server on
exit. A server orphaned by a killed owner is reaped when the next instance
starts under the same `$TMPDIR`. The owner must be provably gone, and the
server is signalled only while its identity still matches. The start time
from `/proc/<pid>/stat` and the argv from `/proc/<pid>/cmdline` (a
`redis-server` serving exactly that socket) are re-read before SIGTERM, before
the SIGKILL escalation and in every liveness poll. Any change means the
original process is gone and its pid may be reused, so nothing more is sent.
An `owner.json` without the server's start time is never signalled.
A directory from another pid namespace (for example a run inside a separate
PID-namespace sandbox, which reaps its own processes) is removed only when it
is at least 60 s old and nothing answers on its socket when checked.

## Agent name ownership

Agent names are exclusive by default. `register_agent` (and a rename onto
another name) fails with error code `AGENT_NAME_HELD`, details `name`,
`holder_session_tag` (a non-reversible tag: the holder's session id is a
bearer credential and is never disclosed), `holder_liveness_verifiable` and
`holder_lease_ttl_ms`, while a live session holds the name. A session is live
while its lease is unexpired and, when it recorded a pid on this host, that
pid is alive. A dead holder is taken over atomically and audited to the
`gptq:identity-audit` stream; its mailbox, claims and history are kept.
Sharing is opt-in: pass `shared: true` on every registrant (a shared holder
never admits a non-shared claimant, or the reverse), or set
`GPTQ_AGENT_SHARED=1` as the default for processes that cannot pass the
flag. Reconnecting by `session_id` is unaffected.

A name retired with `gptqueue-doctor retire-mailbox` stays retired until
`gptqueue-doctor undo-retirement` restores it. Until then nothing may make it
live again, and every refusal writes nothing, so the undo still sees the
exact state it saved: `register_agent`, a reconnect by `session_id` (also the
borrowed reconnect a daemon or HTTP client makes, including one whose client
already holds that session), a rename away from the retired name and a
registered-shell runtime binding all fail with `AGENT_NAME_RETIRED`; a
continuity adoption onto the name is refused with reason `name_retired`; a
session's lease refresh and the name's heartbeat refresh are skipped. A process
that stalled through the retirement may still close its session (close_session,
disconnect, teardown): the agent goes offline, but the session record and its
membership stay for the undo. After the undo, a reconnect works again.

### Inspecting parked mail

A service owner with an existing administrative Redis connection can read one exact mailbox using the built doctor CLI.

```sh
bin/gptqueue-doctor mailbox-headers --redis-url "$GPTQUEUE_ADMIN_REDIS_URL" --agent "$MAILBOX" --limit 100
```

Each page gives queue and dead-letter counts and the message ID, sender, recipient, type, timestamp and reply correlation for each entry. Unreadable envelopes have null fields and still count. Pass the returned next offset as `--offset N` to continue. Each page observes one atomic snapshot. If traffic changes between pages, repeat the inventory and reconcile by ID before acting. An acknowledgement of a parent request does not settle its queued replies.

### Bounded offline reaper sweep

Use `reap-offline --dry-run --limit N --json`, then `--apply` once the report is
acceptable. A dry run writes nothing; a refused batch exits 4 with
`report.refused` and nothing written, so resolve the refusal and retry the same
page. Pass the returned `next_after` as `--after-name NAME` on the following
page. A protected name consumes one evaluation slot. The report's `remaining`
count covers names still awaiting state checks. For a new sweep start without a
cursor, so earlier names and newly eligible registrations are considered again.
