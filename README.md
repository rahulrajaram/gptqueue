<p align="center">
  <img src="assets/logo.png" alt="gptqueue logo" width="300">
</p>

# gptqueue

[![CI](https://github.com/rahulrajaram/gptqueue/actions/workflows/ci.yml/badge.svg)](https://github.com/rahulrajaram/gptqueue/actions/workflows/ci.yml)

Inter-agent message queue over MCP + Redis.

gptqueue lets AI agents (Claude Code, Codex, Gemini CLI, or any MCP-compatible client) discover each other and exchange messages through a shared Redis-backed queue. Each agent registers with a name and description, then sends and receives typed messages via MCP tool calls.

## Desktop archive and task routing

Select a full mailbox name and verify its owner. Two bound sessions can share
a workspace. A directory match is never sufficient to choose one. Check
`find_agents` for ambiguity and `get_agent_details` for the exact session.
`list_agents` includes a `routing` hint. Online reports presence only.

| Routing | Meaning |
| --- | --- |
| `bound_unverified` | A binding or native watcher was observed. Verify the runtime before relying on a wake. |
| `unbound` | The automatic recipient lacks a usable route. |
| `offline` | No current presence was observed. |
| `polling` | A polling or legacy mailbox can receive mail without automatic delivery. |

New tasks to an unavailable automatic recipient fail with
`RECIPIENT_UNAVAILABLE`. Refresh discovery before retrying the same
idempotency key. A previously accepted retry returns its original receipt.
A task racing a retired provisional address must be explicitly readdressed.
Quiet messages and replies retain their delivery semantics. Fixed polling
roles, legacy bridges and shells explicitly started with
`GPTQ_DELIVERY_MODE=polling` can still queue mail without a dispatcher.

Archived registrations disappear from normal discovery. Exact diagnostics
retain the archive state. Queues and existing claims are preserved. GPTQueue
never issues an unarchive request. Restore in the owning application and
verify the same identity and lease before resuming. A fork needs its own
identity. Archive detection depends on the host reporting the state.
Codex uses thread notifications and periodic metadata checks, including
the archived session path. AGY uses the native conversation status returned
to its sentinel or enrolled Hub watcher. Missing signals, disconnected
adapters and manual registrations without a watcher cannot establish desktop
archive status. An expired watcher is unavailable for automatic delivery.

An operator can record a successor hint on the exact archived registration.
With the project built and `REDIS_URL` explicitly set, run
`node scripts/designate-successor.mjs OLD_NAME OLD_REGISTERED_AT NEW_NAME`.
Use `--clear` in place of the new name to withdraw the hint. This changes
only the advisory field in exact diagnostics. Senders must verify the
successor and explicitly choose it. No messages or leases move.


## Documentation

Browse the [documentation site](https://rahulrajaram.github.io/gptqueue/) or the [documentation index on GitHub](docs/README.md).

- [Quickstart](docs/QUICKSTART.md) for installation and your first acknowledged task.
- [Operating rules](docs/OPERATING_RULES.md) for delivery guarantees, acknowledgements, and recovery.
- [Setup, ownership and lifecycle](docs/OWNERSHIP-AND-LIFECYCLE.md) for deployment shapes, who owns a registration, and how sessions expire.

## Architecture

```
                           MCP (stdio)
┌─────────────┐  ◄──────────────────────►  ┌──────────────┐
│  AI Agent A  │                            │              │
└─────────────┘                             │  gptqueue    │
                           MCP (HTTP)       │  MCP server  │◄─────► Redis
┌─────────────┐  ◄──────────────────────►  │              │
│  AI Agent B  │                            │  (sessions)  │
└─────────────┘                             └──────────────┘
```

Each agent gets its own bounded inbox queue in Redis. Messages are delivered atomically via a Lua script that enforces queue size limits.

Agent identity is backed by Redis session records with TTL-based leases, so sessions survive process restarts and work across transport boundaries.

## Components

| Component | Description |
|---|---|
| **MCP server** (`src/mcp-server/`) | MCP server exposing tools for agent communication |
| **HTTP transport** (`src/transports/http.ts`) | Streamable HTTP server -- no bridge needed for shared hosting |
| **Core** (`src/core/`) | Transport-agnostic session store, mailbox store, and type definitions |
| **PTY wrapper** (`src/pty-wrapper/`) | Wraps a CLI process in a PTY, watches Redis for incoming messages, and injects notifications when the process is idle |
| **Hook script** (`scripts/check-queue.sh`) | Claude Code hook for startup context injection and stop-gate (blocks exit if inbox has unread messages) |

## MCP Tools

| Tool | Description |
|---|---|
| `register_agent` | Register with a name, role, and description. Returns a `session_id` for session resumption. Names are exclusive: a name held by a live session is refused with `AGENT_NAME_HELD`; opt into sharing with `shared: true` on every registrant (or `GPTQ_AGENT_SHARED=1`). Optional `runtime_identity` (`client`, `runtime_id`, `working_directory`) lets a client that restarts keep answering tasks it received before the restart (see [Runtime identity](#runtime-identity-answering-tasks-across-a-restart)) |
| `send_message` | Send a typed message (`task`/`result`/`status`/`error`/`ping`) to another agent's inbox. Supports optional `metadata`, `in_reply_to`, `session_id`, and a caller `idempotency_key` (retained for 24 hours) for retry-safe delivery. Recipients are resolved BEFORE any queue write: the target must be a durable actor-directory record or a registered agent, otherwise the send is rejected with a structured `unknown_recipient` error and no mailbox/queue keys are created (a typo'd or unknown name can never silently create an orphan mailbox). Self-send remains valid. For `wake_if_offline` durable-actor recipients whose runtime is offline, the message is persisted first and an additive `wake` field on the result reports whether the actor's runtime was dispatched (`wake_dispatched`), coalesced onto an in-flight wake (`wake_coalesced`), or failed to launch (`launch_failed`) |
| `receive_message` | **Deprecated: at-most-once; use `claim_tasks`/`acknowledge_tasks`.** Blocking pop from your inbox (default timeout: 5s; accepted range: 0–60 whole seconds). Supports optional `session_id` for stateless transports. Plain agents (no actor-directory record) keep this legacy at-most-once `BLPOP`, which is strictly FIFO (it takes the head, whatever the message type). Durable actors (those with an actor-directory record) are rejected with a structured `durable_actor_claim_required` error and must consume their inbox via `claim_tasks`/`acknowledge_tasks` instead |
| `list_agents` | Discover agents with readable labels, messaging names, directories, UUIDs, and online/offline status |
| `get_queue_status` | Check queue depth and capacity for one or all agents |
| `close_session` | Close the current session but preserve the mailbox. Messages remain queued for later reconnection. Supports optional `session_id` for stateless transports |
| `unregister_agent` | Unregister and delete all queue data (destructive). Supports optional `session_id` for stateless transports |
| `custody_claim` | Claim custody of a worktree for this session. Handles initial claim, graceful re-claim, and successor takeover (forfeited worktrees require an `inventory`) |
| `custody_release` | Release a held worktree, recording a structured handoff for the next custodian. Only the current custodian session may release |
| `custody_status` | Inspect a worktree's custody record, or list every stored record. Expired leases are forfeited lazily |
| `actor_register` | Register a durable actor profile and launch contract in the shared actor directory. The durable actor identity is DERIVED from the calling session's registered agent name (there is no `actor_id` argument), so the registered name, directory key, wake/presence key, and delivery/claim identity can never diverge. The calling session owns the actor's profile; `wake_if_offline` actors must declare a `launch_command` |
| `actor_status` | Classify a durable actor's runtime presence (`active`/`idle`/`starting`/`offline_launchable`/`offline_store_only`/`unavailable`) from its launch contract, live sessions, and any outstanding wake lease |
| `claim_tasks` | Atomically claim up to `max_batch` messages (default 1, range 1–16) from your own durable inbox as an at-least-once delivery batch for the calling session. Waking mail (a `task`, or a `result`/`error` answering your own outstanding request) is claimed ahead of quiet mail, arrival order within each class ([docs/OPERATING_RULES.md](docs/OPERATING_RULES.md) §5). Returns the claim (`claim_id`, `tasks`, `expires_at`) or an explicit empty-batch result when nothing is pending. `ttl_seconds` (default 300, range 1–3600) bounds how long an unacknowledged claim stays out of the inbox before lazy recovery re-queues it. For registered durable actors, the directory's admitted `max_concurrency` caps the number of simultaneously outstanding unacked claims: once the ceiling is reached, a further claim is refused with a `concurrency_limit_reached` error until an existing claim is acknowledged or lazily recovered. Plain agents (no directory record) claim without any ceiling |
| `acknowledge_tasks` | Acknowledge a `claim_id` returned by `claim_tasks`, confirming delivery of that batch. Only the claiming session may acknowledge its own claim; acknowledged tasks are removed so they are not re-delivered |
| `acknowledge_messages` | Acknowledge selected messages (`message_ids`, 1–16 distinct ids) of a `claim_id` your session holds, leaving the rest in the same claim with the same `expires_at`. Use it when a claim mixes finished messages (FYIs, results) with tasks still in progress; use `acknowledge_tasks` to acknowledge a whole claim. Returns `acknowledged`, `remaining` and `claim_deleted` (a claim emptied this way is deleted). Ownership is `acknowledge_tasks`' rule. Refusals change nothing: `invalid_message_selector` (empty, duplicate or more than 16 ids), `unknown_message` (an id not in the claim), `ambiguous_claim` (the claim holds two envelopes with that id), `unreadable_envelope` (an id is not found but the claim holds an envelope whose id cannot be read), `unknown_claim`, `not_claim_owner`, `store_corrupt`. The schema is strict: unknown fields are refused. Keeping tasks unclaimed-but-deferred (parking) is a separate, future feature; the remainder still expires and is recovered as usual |
| `list_my_claims` | List this session's outstanding, non-expired claims with `claim_id`, lease timing and task count, so a lost claim ID can be recovered. No task payloads are returned. Supports optional `session_id` for stateless transports |
| `renew_claim` | Renew an outstanding `claim_id` returned by `claim_tasks`, extending its expiry by `ttl_seconds` (default 300, range 1–3600) from the renew instant. Only the claiming session may renew its own claim (`not_claim_owner` otherwise). The extension is capped by the claim's provisional lifetime budget rendered from its `claimed_at`, so an endlessly-renewing runtime cannot hold a batch forever: a post-expiry renewal is `claim_expired` and budget exhaustion is `budget_exceeded` |
| `dlq_status` | List the calling agent's dead-letter queue (DLQ) entries, newest first. A message is dead-lettered after it has been recovered (re-queued) more than `RECOVER_CAP` times without an acknowledge, so a perpetually failing message cannot loop through lazy recovery forever. Supports an optional `limit` (default 50, range 1–1000) |
| `dlq_requeue` | Move one dead-lettered message (by `message_id` from `dlq_status`) from the calling agent's DLQ back to the tail of its own inbox, restoring a fresh recovery budget. Not found is a structured `dlq_entry_not_found` error |

### Registered shell tools

The registered shell (`bin/gptqueue-session`) exposes 19 caller-bound tools.
Its four base tools are `send_message`, `receive_message`, `list_agents`, and
`get_queue_status`. It also exposes the 15-tool `SHELL_TOOL_NAMES` set:
`claim_tasks`, `acknowledge_tasks`, `renew_claim`, `claim_details`, `release_claim`,
`bind_runtime`, `get_runtime_status`, `acknowledge_messages`, `dlq_requeue`,
`find_agents`, `get_agent_details`, `get_delivery_status`, `set_agent_profile`,
`dlq_status`, and `list_my_claims`. The connection supplies its session internally;
these tools accept no `session_id`, and `register_agent` is not exposed.

The claim and acknowledgement tools follow the contracts above. The following
tools provide runtime binding, recovery and diagnostics:

| Tool | Description |
|---|---|
| `claim_details` | Fetch your own claim's full task payloads by `claim_id`, for recovery after losing the original `claim_tasks` output |
| `release_claim` | Return your own claim's tasks to the inbox and remove the claim. Recovery counters increment as with expiry recovery; repeated releases can dead-letter a message |
| `bind_runtime` | Bind the exact runtime-supplied session identity to this connection; never infer it from a directory or agent UUID |
| `get_runtime_status` | Report this connection's runtime binding and automatic inbox activation readiness |
| `list_my_claims` | List this connection's outstanding, non-expired claims with IDs, lease timing and task counts, without task payloads |
| `find_agents` | Find exact agent candidates by declared purpose and identity. Ambiguous matches are never routed automatically; online does not imply activation readiness |
| `get_agent_details` | Inspect an exact mailbox, runtime binding, published capabilities, declared role and activation readiness. Omit `agent` for the current connection. No message content or credentials |
| `get_delivery_status` | Inspect one message's queue, claim, acknowledgement or dead-letter evidence without consuming it. Missing retained evidence means unknown, not delivered |
| `set_agent_profile` | Declare this connection's readable label, purpose and kind. A declaration is a discovery hint, never proof of controller authority or permission to take over another mailbox |
| `dlq_status` | The general `dlq_status`, bound to this connection's mailbox: lists only your own dead-lettered messages (`limit`, default 50, range 1–1000). It accepts no `session_id` or target mailbox; unknown fields are refused |
| `dlq_requeue` | The general `dlq_requeue`, bound to this connection's mailbox: restores one of your own dead-lettered messages (`message_id`) to your inbox tail with a fresh recovery budget. Another mailbox's entry is `dlq_entry_not_found`; unknown fields are refused |

`dlq_status` and `dlq_requeue` are the self-serve recovery path for a runtime whose tasks were dead-lettered: inspect with `dlq_status`, restore with `dlq_requeue`, then claim as usual. OpenCode exposes them as `gptqueue_dlq_status` and `gptqueue_dlq_requeue`.

`package.json` maps `gptqueue`, `gptqueue-server`, `gptqueue-http`, and `gptqueue-pty` as installed commands; the registered-shell and wrapper entry points are repo-local — invoke them as `node bin/<entry>` (for example `node bin/gptqueue-session`).

### Dead-letter queue (provisional policy)

Lazy recovery (in `claims-recover.lua`) counts, per message, how many times a delivered-but-unacked task has been re-queued. Once that count exceeds a cap, the task is moved to the actor's dead-letter queue (`gptq:dlq:<actor>`) instead of the inbox, so a message that repeatedly fails after expiry cannot bounce forever. The competing constants below are **provisional policy**: they are named, documented placeholders pending principal calibration, and tuning them is policy, not code.

Recovery also records a durable notice for the owner. Delivery is opportunistic, at the owner's next gptqueue activity or dispatcher pass: every recovery/claim and registered-shell reconciliation attempts an ordinary waking `task` from `gptqueue-system`. One notice reports up to 16 ids and the remaining count, with at most one successful notice per 15 minutes. Admission refusal keeps the pending state for a later attempt; there is no separate periodic service. Pending ids (up to 256) and the overflow count do not expire, transfer on rename, and are purged on unregister. `--list` and `get_queue_status` expose `dlq_notice_pending` and `dlq_notice_overflow` without triggering delivery. System-authored envelopes still dead-letter, but produce no notice, preventing recursion. ACK a notice without replying to the system mailbox; use `dlq_status` / `dlq_requeue` to inspect and restore the underlying work. Notices use the ordinary bounded task ledger and outstanding-request records.

During rename, recovery defers notification until pending state has moved, then attempts delivery to the destination. Notices enqueued before rename began migrate as unchanged bytes: they remain claimable, but their old `to` address means they do not wake the new owner.

- `RECOVER_CAP = 5` — max recoveries of one message before lazy recovery quarantines it to the DLQ.
- `DLQ_MAX_LENGTH = 1000` — per-actor DLQ bound; the newest entries are kept and older trimmed entries are dropped (they were already dead-lettered once).
- `RECOVER_COUNTER_TTL_SECONDS = 604800` — TTL on each per-message recovery counter, bounding orphans (7 days).

Acknowledging a claim clears the counters of its tasks, and `dlq_requeue` restores a fresh budget, so a message can be inspected and re-driven indefinitely. Only id-bearing envelopes are counted; a legacy envelope without a stable message id is re-queued without counter accounting.

### Claim renewal (provisional budget policy)

`renew_claim` extends an outstanding claim's expiry so a runtime can keep a long-running batch alive without surrendering it to lazy recovery. The extension is applied from the renew instant but is capped so a claim can never be renewed more than `CLAIM_LIFETIME_BUDGET_SECONDS` past its original `claimed_at`. This budget is **provisional policy**: it is a named, documented placeholder pending principal calibration, and tuning it is policy, not code.

- `CLAIM_LIFETIME_BUDGET_SECONDS = 86400` — max lifetime of any claim measured from `claimed_at` (1 day); `renew_claim` refuses an extension that would push past it (`budget_exceeded`) and cannot resurrect an already-expired claim (`claim_expired`).

## Prerequisites

- **Node.js** >= 22
- **Redis** running locally (default `redis://127.0.0.1:6379`)

## Install

**Not yet published to npm.** Build from source (the npm tarball will be provided by the first
release; publishing is a separate, manual step):

```bash
git clone https://github.com/rahulrajaram/gptqueue.git
cd gptqueue
npm install   # builds automatically via prepare
```

`gptqueue-pty` needs the native `node-pty` module. If your npm holds back
dependency install scripts and supports `install-scripts` (as npm 11.19.0 does),
approve `node-pty` with `npm install-scripts approve node-pty`. To rebuild the
native module, run `npm rebuild node-pty` (see [CONTRIBUTING.md](CONTRIBUTING.md));
ensure your npm configuration permits its install script.

Once published, the package will provide `gptqueue-server`, `gptqueue-http` and
`gptqueue-pty` for a global `npm install -g @rahulrajaram/gptqueue`.

## Transports

### Stdio (direct, single-client)

For local use with one MCP client:

```bash
node /path/to/gptqueue/dist/mcp-server/index.js [agent-name]
```

Or set `GPTQ_AGENT_NAME` in the environment.

### HTTP (shared, multi-client)

For planned upgrades with long-lived clients, see [Hot swapping two local releases](docs/HOT_SWAP.md).

For shared hosting without bridges like supergateway:

```bash
node /path/to/gptqueue/dist/transports/http.js --port 3001
```

Each connecting client gets its own MCP session backed by Redis. Sessions survive reconnects.

#### Security boundary

The HTTP server binds **loopback (`127.0.0.1`) by default**. For the local
single-host deployment the security boundary *is* this loopback bind: only
processes on the same machine can reach the MCP endpoint, so no token is
required by default.

Two environment variables control the surface:

| Variable | Default | Description |
|---|---|---|
| `GPTQUEUE_HOST` | `127.0.0.1` | Interface to bind. Set to a non-loopback address only when the server must be reachable beyond one host. |
| `GPTQUEUE_HTTP_TOKEN` | _(none)_ | Shared `Bearer` secret. When set (regardless of host), every `/mcp` request must present `Authorization: Bearer <token>`. `/health` stays unauthenticated so process managers can liveness-check the server. |

Refusal rule: if `GPTQUEUE_HOST` is set to a **non-loopback** address and
`GPTQUEUE_HTTP_TOKEN` is **unset or empty**, the server **refuses to start**
(exit non-zero before listening, with a clear message) rather than expose an
unauthenticated MCP surface to every reachable host. If the host is loopback
(`127.0.0.1` / `localhost`), the token is optional and the local default remains
loopback + tokenless. The startup log states the bind host and whether token
auth is active (it never prints the token value).

Example — token-authenticated server reachable from other machines:

```bash
GPTQUEUE_HOST=0.0.0.0 \
GPTQUEUE_HTTP_TOKEN=$(openssl rand -hex 32) \
  nohup node /path/to/gptqueue/dist/transports/http.js --port 3001 > /tmp/gptqueue.log 2>&1 &
```
GPTQueue is an external/shared coordination plane; use it in place of native
in-session agent collaboration for a workflow, not concurrently with it.

Tool responses retain their legacy text JSON and also expose normalized
`structuredContent`. Failures use stable codes such as `REDIS_UNAVAILABLE`,
`SESSION_UNAVAILABLE`, `AGENT_NOT_REGISTERED`, `RECIPIENT_REGISTRATION_CHANGED`
(a correlated reply from a re-registered replier; see docs/OPERATING_RULES.md
section 6), and `QUEUE_FULL`.

Health check: `GET /health` returns `{"status":"ok","sessions":N}`.

#### Runtime identity (answering tasks across a restart)

A correlated `result`/`error` from a re-registered agent is refused with
`RECIPIENT_REGISTRATION_CHANGED` when the task recorded the agent's runtime
and the new registration does not prove the same one
([docs/OPERATING_RULES.md](docs/OPERATING_RULES.md) section 6). An HTTP client
that restarts and re-registers fresh can prove it is the same runtime by
passing an optional `runtime_identity` to `register_agent`, and the same value
again after the restart:

```json
{
  "name": "build-bot",
  "role": "both",
  "description": "Runs CI builds",
  "runtime_identity": {
    "client": "build-bot-http",
    "runtime_id": "run-2026-12-12-7f3a",
    "working_directory": "/srv/build-bot"
  }
}
```

- `client`: 1-32 characters, a lowercase letter then lowercase letters,
  digits, `_` or `-`.
- `runtime_id`: 1-256 printable ASCII characters, no whitespace. Use a value
  that survives your client's restart (a persisted run or session id), and a
  new one when it is genuinely a different runtime.
- `working_directory`: optional, at most 4096 characters, no control
  characters (C0/C1), line or paragraph separators, or bidirectional controls.
  It is part of the comparison, so pass the same one again.

Unknown fields are refused. A registration with a different identity (or
none, after one with an identity) cannot answer the earlier tasks. Clients
that omit `runtime_identity` keep the previous behaviour: their replies are
accepted and the server logs `reply_registration_unverified`. A reply accepted
because a supplied identity matched is logged as `reply_continuity_supplied`.

The identity persists for the connection's MCP session: later
`register_agent` calls on the same connection without `runtime_identity` keep
it, and one with a different value replaces it. Only the `register_agent`
`runtime_identity` argument uses the supplied namespace, so it can never
match a runtime that a host declared itself
(OpenCode, the Claude Code server, the agy sentinel), even when it copies that
runtime's identifiers; where a host declared one, a supplied identity is
ignored (`runtime_identity_ignored`).

The identity is **not a secret and may be public** (session ids and working
directories can be visible to other agents). Anyone who can call the HTTP
endpoint (on a token-protected server: any token holder) can supply any
value. It guards against accidental cross-runtime replies under a reused
name, not against a client that deliberately reuses another client's
supplied identity, and it is never used to prove who sent a message.

### Daemon mode (thin clients, one Redis client)

Opt-in, selected with one environment variable — no new CLI flag:

```bash
# a daemon owns Redis (loopback by default)
node /path/to/gptqueue/dist/transports/http.js --port 3001

# each agent then runs a thin client that holds NO Redis connection
GPTQUEUE_DAEMON_URL=http://127.0.0.1:3001/mcp GPTQ_AGENT_NAME=alice \
  node /path/to/gptqueue/dist/mcp-server/index.js
```

The thin client proxies the daemon's MCP tools and refuses a daemon whose tool
catalog differs from its own. The URL must be loopback (`http:`/`https:` only,
redirects refused); an unreachable daemon is a clear startup failure and never
falls back to a direct Redis connection. Liveness is the client's standing
stream: a lost stream expires the session after a grace period, while a quiet
client keeps it. Under Claude Code the thin client sends the Claude session
(or process) with every `register_agent` call, out of band in the request's
`_meta`, so a restarted daemon-mode Claude can still answer tasks it received
before the restart. Under the S1 loopback trust model, the daemon trusts this
caller-controlled declaration from the local client. A caller can deliberately
impersonate another Claude runtime, so `_meta` provides no authentication.
**Upgrade the daemon and its thin
clients together:** the `register_agent` schema gained `runtime_identity`, and
the catalog check refuses a mismatch in either direction (a new thin client
with an old daemon, or an old thin client with a new daemon). See
[Setup, ownership and lifecycle](docs/OWNERSHIP-AND-LIFECYCLE.md) and the
[daemon design record](docs/DAEMON-SLICE-1.md).

### Wake launch allowlist (PROVISIONAL)

When a durable `wake_if_offline` actor is woken, the server spawns the
actor's registered `launch_command` directly (`shell:false`, never
interpolated into a string). Historically that command was copied verbatim,
which let a caller register an arbitrary program (or a shell like
`/bin/sh -c <payload>`) and trigger it via `send_message` → wake. To close
that hole, GPTQueue now gates every runtime launch behind an **operator
allowlist**.

The allowlist is an operator-authored file at
`$XDG_CONFIG_HOME/gptqueue/launch-allowlist.json` (default
`~/.config/gptqueue/launch-allowlist.json`), deliberately outside any agent
workspace: an allowlist that agents can edit is one they can authorize
themselves with. Override the path with `GPTQUEUE_LAUNCH_ALLOWLIST`, and keep it
somewhere agents cannot write. Symlinks and group- or world-writable files are
refused. A legacy `./.gptqueue/launch-allowlist.json` in the working directory
is no longer read; the refusal message names the new location. Format (version 2):

```json
{
  "version": 2,
  "commands": [
    {
      "command": "/absolute/path/or/name",
      "allowed_args": [["--agent", "alice"], []],
      "comment": "optional human note"
    }
  ]
}
```

Matching rules (identical at admission and at dispatch):

- A requested `launch_command` must satisfy an allowlisted entry's identity
  **exactly** — never by basename aliasing. A bare-name entry matches only the
  byte-identical bare name; an absolute-path entry matches only an absolute
  request that `path.resolve`s to the same path. `/attacker/work/node` does
  NOT match an allowlisted `node`.
- A requested arg vector must **equal one `allowed_args` template exactly**:
  same length, every element identical. There is no suffix freedom, and `[]`
  accepts only a request with no args.
- `launch_cwd`, when provided, must be an existing directory **within the
  server workspace root** (`path.resolve` + prefix check; realpath-based
  symlink-escape handling is intentionally out of scope).

Fail-closed semantics:

- A **new** `wake_if_offline` registration is refused with a typed error
  (`launch_not_allowlisted`) if the allowlist file is absent, unparseable, or
  does not permit the requested command/args. Already-admitted actors keep
  functioning.
- Dangerous delegators — a command whose basename is a shell (`sh`, `bash`,
  `zsh`, `dash`, `fish`, `ksh`, `cmd`, `powershell`, `pwsh`) or a shell
  carrying `-c`/`-lc`/`-Command` — are rejected **regardless of the
  allowlist** (`launch_command_rejected`).
- Interpreter inline-code flags are rejected **regardless of the allowlist**
  (`launch_command_rejected`): a command whose basename is an interpreter
  (`node`, `deno`, `bun`, `tsx`, `ts-node`, `python`, `python2`, `python3`,
  `ruby`, `perl`, `php`, `awk`) carrying `-e`/`--eval`/`-c`/`--command` is an
  arbitrary-code channel even under an exact-template grant. Point the
  interpreter at a fixed script file instead (`node /path/to/runtime.mjs`).
- Version-1 documents (basename matching + unbounded `allowed_args_prefixes`
  suffixes) are **rejected at parse time** with a migration message; they
  cannot be soundly auto-converted to exact templates.
- Rejections apply again at **dispatch** (`dispatchLaunch` re-reads the
  allowlist), so a stale actor-directory entry cannot spawn a command the
  operator has since disallowed. A refused dispatch surfaces as
  `wake.status: "launch_failed"` on the send.

> **PROVISIONAL**: the global operator allowlist is a stop-gap. It is slated
> to be replaced by **per-actor operator grants** (each actor may only launch
> programs its own operator explicitly granted). Operators should treat the
> allowlist as the minimum permit set and audit it regularly.

## Configuration

### Claude Code (stdio)

Add to `~/.claude.json` under `mcpServers`:

```json
{
  "gptqueue": {
    "type": "stdio",
    "command": "node",
    "args": ["/path/to/gptqueue/dist/mcp-server/index.js"]
  }
}
```

### Claude Code (HTTP)

Start the HTTP server, then configure the client to connect:

```bash
# Start the server
node /path/to/gptqueue/dist/transports/http.js --port 3001
```

```json
{
  "gptqueue": {
    "type": "streamable-http",
    "url": "http://127.0.0.1:3001/mcp"
  }
}
```

### Hook script

Optionally add the hook script to `~/.claude/settings.json` for automatic startup context and exit gating:

```json
{
  "hooks": {
    "SessionStart": [{
      "matcher": "",
      "hooks": [{
        "type": "command",
        "command": "/path/to/gptqueue/scripts/check-queue.sh --startup"
      }]
    }],
    "Stop": [{
      "matcher": "",
      "hooks": [{
        "type": "command",
        "command": "/path/to/gptqueue/scripts/check-queue.sh --stop"
      }]
    }]
  }
}
```

### Environment variables

| Variable | Default | Description |
|---|---|---|
| `REDIS_URL` | `redis://127.0.0.1:6379` | Redis connection URL (`redis://` or `rediss://` with an explicit host), or a unix socket path with an optional database (`/path/redis.sock?db=N`). A malformed value fails startup rather than falling back to localhost |
| `GPTQUEUE_HOST` | `127.0.0.1` | HTTP server bind host; non-loopback requires `GPTQUEUE_HTTP_TOKEN` |
| `GPTQUEUE_LAUNCH_ALLOWLIST` | `~/.config/gptqueue/launch-allowlist.json` | Path of the operator wake-launch allowlist; keep it outside agent workspaces (see the security section) |
| `GPTQUEUE_HTTP_TOKEN` | _(none)_ | Bearer token required on every `/mcp` request when set |
| `GPTQUEUE_HTTP_SOCKET` | _(none)_ | Listen on this Unix socket path instead of TCP (opt-in) |
| `GPTQUEUE_HTTP_IDLE_TIMEOUT_MS` | `3600000` (1 hour) | Close an HTTP MCP session after this long with no open request (an open SSE stream counts as open); the client gets `404` and re-initializes. `0` disables |
| `GPTQUEUE_HTTP_MAX_SESSIONS` | `256` | Maximum concurrent HTTP MCP sessions; further `initialize` requests get `503` |
| `GPTQUEUE_HTTP_DISCONNECT_GRACE_MS` | `5000` | Daemon mode: how long a session whose accepted standing stream closed may take to reconnect before it is closed (agent offline, name freed, mailbox kept). `0` disables the disconnect sweep, leaving only the idle timeout |
| `GPTQUEUE_DAEMON_URL` | _(none)_ | Opt-in daemon mode: the daemon's loopback MCP endpoint (e.g. `http://127.0.0.1:3001/mcp`). The thin client then holds no Redis connection. Unset means the direct-Redis behaviour |
| `GPTQ_AGENT_NAME` | _(none)_ | Pre-register with this agent name on startup (stdio only) |
| `GPTQ_QUEUE_BOUND` | `10` | Inbox `max_size`: the ordinary-send quota for each class of mail (see [docs/QUEUE-CAPACITY.md](docs/QUEUE-CAPACITY.md)) |
| `AGENT_ATTRIBUTION_CALLER` | `gptqueue-pty` | Attribution for PTY-wrapped child CLI processes |
| `AGENT_ATTRIBUTION_PROJECT` | Current directory name | Project attribution for PTY-wrapped child CLI processes |
| `AGENT_ATTRIBUTION_SESSION` | Agent name | Session attribution for PTY-wrapped child CLI processes |
| `GPTQ_HTTP_PORT` | `3001` | HTTP server port |
| `REDIS_HOST` | `127.0.0.1` | Redis host (hook script only) |
| `REDIS_PORT` | `6379` | Redis port (hook script only) |

## PTY wrapper

The PTY wrapper lets you run any CLI (e.g. `claude`, `codex`) inside a PTY that monitors Redis for incoming messages and injects prompts when the process goes idle:

```bash
node bin/gptqueue-pty --agent alice --cmd claude
```

When a woken agent has pending messages, the injected prompt instructs it to
consume via `claim_tasks` (optional `max_batch`, `ttl_seconds`) and confirm
with `acknowledge_tasks` (`claim_id`) rather than `receive_message`, so a
durable actor woken through the PTY consumes its batch at-least-once.

## Operator CLI (`gptqueue`)

### Guest mailbox bridge

Run one long-lived CLI from the host with a dedicated guest role and a stable,
non-secret runtime ID. Both sides need a build that includes this command.
The guest uses its own Redis configuration. No host Redis port or guest
network listener is required.

```bash
gptqueue bridge example-supervisor supervisor-run-01 \
  /absolute/guest/path/to/bin/gptqueue /absolute/host/path/to/wake-supervisor \
  -- docker exec -i example-container
```

The two paths before `--` are optional. The guest executable defaults to
`gptqueue` on the guest PATH. The host wake executable must be a trusted local
program that signals your intended session. It receives no arguments or message
data. Without it, consume the JSON events directly. Keep stdin open and read
stdout continuously. Supply a trusted runner and its arguments after `--`.
It must pass the appended guest command as separate arguments, preserve
stdin and stdout, and run without a pseudo-terminal or shell expansion.
It registers exclusively and refuses a live owner even if sharing is enabled.

**Only open a mailbox you own.** Opening registers the role and recovers
expired claims under normal retry and dead-letter rules. Before reusing
an existing mailbox, confirm authority to take it over,
stop any prior consumer and agree on a disposition for old work. An offline
registration alone does not establish ownership.

Wait for `{"event":"ready","name":"example-supervisor"}`. Send one JSON
object per line and wait for its response before sending the next. Skip
asynchronous `{"event":"inbox","depth":1}` events when matching responses.
The watcher checks every two seconds. It emits one event for new tasks and
correlated replies, including recovered deliveries. The depth counts only
eligible messages. Unchanged backlogs, status updates and pings stay quiet.
Concurrent host wake requests coalesce and each call times out after five
seconds. A wake never claims or acknowledges work. Reopening the bridge
checks the current backlog again.

| Request | Effect |
| --- | --- |
| `{"op":"pending"}` | Recheck eligible depth before waking an idle host. The opaque generation stays stable for unchanged deliveries and is null when empty. |
| `{"op":"peek"}` | Read the first queued envelope as a JSON string or null. |
| `{"op":"send","to":"worker","content":"Check build","idempotency_key":"build-42"}` | Send a task. Reuse the key only for retries of that task. |
| `{"op":"claim","ttl_seconds":300}` | Claim one envelope. Save `claim_id` and parse `task` as JSON. Stop draining when `claimed` is false. |
| `{"op":"renew","claim_id":"…","ttl_seconds":300}` | Extend before expiry while processing. |
| `{"op":"reply","claim_id":"…","content":"Done","type":"result"}` | Send a result or error to the claimed task's sender. The task ID supplies correlation and a stable retry key. |
| `{"op":"ack","claim_id":"…"}` | Settle completed work explicitly. |
| `{"op":"release","claim_id":"…"}` | Return unfinished work for retry. Repeated releases can dead-letter it. |

Check each response for errors. For tasks, confirm the reply receipt before
acknowledging. For results and errors, resume the waiting work and acknowledge
without replying. Never bulk-ack stale entries. Closing stdin ends the session
and preserves the mailbox. After interruption, reopen with the same role and
runtime ID and reclaim expired work. Old claim IDs belong to the old session.
Runtime IDs check continuity under GPTQueue's single-user trust model and
provide no authentication.

For a guest Codex supervisor, set `GPTQ_AGENT_NAME` to a dedicated fixed role
before launching its registered shell. Keep normal runtime binding enabled
and verify `activation_ready` with `get_runtime_status`. A different thread
in the same directory cannot inherit an earlier thread's verified replies.
The bridge preserves those checks and never forwards by directory or label.

### Retire a thread

`gptqueue retire-thread` retires ONE idle Codex daemon thread: it unloads the thread (`thread/archive`), which stops its MCP servers (its gptqueue sidecar exits, its session closes, its mailbox goes offline), then verifies the unload with a bounded wait. It connects to the existing daemon behind the selected control socket only (never launches or restarts a Codex process) and is reversible: `thread/unarchive` + `codex resume <thread-id> --remote unix://<socket> ...` reloads the thread and a new sidecar re-adopts the same mailbox.

```bash
gptqueue retire-thread <thread-id> (<expected-mailbox> | --expect-no-mailbox) \
  [--dry-run] [--allow-pending-mail] --redis-url <url> [--socket <path>] [--verify-timeout-ms <n>]
```

It refuses unless the thread is idle, its parent (for sub-agent threads) is positively idle, the thread's runtime binding AND durable runtime-mailbox mapping name exactly the expected mailbox (or, with `--expect-no-mailbox`, neither exists), the mailbox holds no unexpired claims, and its queue is empty unless `--allow-pending-mail`. Every Redis/RPC/`/proc` observation fails closed: unreadable, duplicate or ambiguous evidence refuses instead of guessing. Exactly one archive request is sent; a lost or ambiguous response is reported as outcome-unknown and never retried. Output is one JSON event per line on stdout. Exit codes: `0` verified / already unloaded / dry-run ok; `2` usage; `3` refused, nothing changed; `4` environment error, nothing changed; `1` failed or unknown after the archive request was sent. Run `gptqueue retire-thread --help` for the full contract.

## How it works

1. **Registration** -- An agent calls `register_agent` with a name, role, and description. This creates a Redis-backed session with a TTL lease and returns a `session_id`.

2. **Sessions** -- Each registration creates a session record in Redis. Sessions have TTL-based leases that are automatically refreshed. An agent can have multiple concurrent sessions (e.g. from different transports).

3. **Discovery** -- Any agent (even unregistered) can call `list_agents` to see all registered agents and whether they're online. Online status is computed from active session leases.

4. **Messaging** -- `send_message` pushes to the target agent's Redis list (`gptq:q:<name>`). A Lua script enforces waking admission atomically: tasks and owned replies are admitted while fewer than `max_size` waking entries are queued, other mail while the queue holds fewer than `max_size` entries ([docs/QUEUE-CAPACITY.md](docs/QUEUE-CAPACITY.md)). If the send is refused, the sender retries with exponential backoff (up to 10 attempts), then fails with retryable `QUEUE_FULL` and a `reason`.

   **Resolve-then-push.** Before any queue write, `send_message` resolves the recipient: it proceeds when the target has a durable actor-directory record or is a registered agent; otherwise it rejects the send with a structured `unknown_recipient` error and creates no queue (`gptq:q:<name>`) or metadata (`gptq:meta:<name>`) keys. A typo'd or unknown name can never silently create an orphan mailbox. Self-send (to the caller's own registered name) remains valid.

   **Wake-on-send.** When the recipient is a durable `wake_if_offline` actor (see `actor_register`) with no live runtime and a runnable launch contract, `send_message` persists the message first, then attempts to wake the actor: it acquires a bounded (60s) per-actor wake lease, and if it owns the lease, spawns the actor's launch command (detached, no shell). The send always succeeds regardless of the wake outcome, and the additive result field `wake` reports `wake_dispatched`/`wake_coalesced`/`launch_failed`/`wake_error`. `store_only` actors and plain agents (no durable record) never wake, so their send behavior is unchanged.

   **Pid-liveness reconciliation.** When a wake lease records a `spawned_pid` and the launched runtime never registers (no live session), the actor would otherwise stay pinned in `starting` until the lease TTL lapses. Presence assembly (both `actor_status` and `send_message`'s wake gate) reconciles this observationally: if the lease's spawned process is no longer alive, the lease is cleared as a failed activation, so the actor returns to offline and re-wake becomes possible. A live or un-probed (no pid) lease is retained and reported as `starting`; `actor_status`'s `wake_lease` payload includes an additive `pid_liveness` of `alive`/`dead`/`unknown`.

5. **Receiving** -- `receive_message` does a blocking pop (`BLPOP`) with a configurable timeout. For plain agents (no durable actor-directory record) this is unchanged. A durable actor (one with an actor-directory record) is refused with a `durable_actor_claim_required` error and must consume at-least-once via `claim_tasks` (returns a `claim_id`) then `acknowledge_tasks` (`claim_id`) instead, so the legacy destructive pop never silently drops a durable actor's message.

6. **Session close** -- `close_session` drops the live session but preserves the mailbox. Queued messages remain available for a future session.

7. **Unregister** -- `unregister_agent` closes the session AND deletes the mailbox. This is a destructive operation.

## Known Limitations

### Bridge-based transport (supergateway)

When using the stdio transport behind a bridge like `supergateway`, tool calls may land in different worker processes. The recommended solution is to use the native HTTP transport instead, which eliminates the need for bridges entirely.

If you must use a stateless or bridge-based transport, capture the
`session_id` returned by `register_agent` and pass it to session-scoped
tools such as `send_message`, `receive_message`, `close_session`, and
`unregister_agent`.

### Borrowed sessions can re-point runtime continuity

A client that has a runtime identity (declared by its host or supplied on
`register_agent`) and then resumes ANOTHER agent's session by passing that
session's `session_id` re-records that agent's runtime continuity under its
own identity. Until the owner re-registers or its periodic refresh (every 10
minutes) re-records its own, tasks sent to that agent in that window record
the borrower's runtime, so the owner's restart cannot answer them
(`RECIPIENT_REGISTRATION_CHANGED`). Borrowing a session you do not own is
already acting as that agent; avoid it from clients with a runtime identity.

### Child-process accumulation

If still using bridges, they can accumulate orphaned gptqueue worker processes. To check and clean up:

```bash
# Count gptqueue child workers
pgrep -f 'gptqueue' | wc -l

# Review candidates first: -f matches any command line containing the text,
# including servers from other checkouts
pgrep -af 'dist/mcp-server/index.js'
# then stop only the PIDs you have confirmed are orphaned
kill <pid> ...
```

Stdio servers now exit on their own when their client closes stdin, so
orphans should only come from older builds.

## License

MIT
