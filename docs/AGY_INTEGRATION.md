# Antigravity CLI (`agy`) Integration

GPTQueue ships native, non-blocking support for Antigravity CLI (`agy`) across three entry points:

1. **`bin/gptqueue-agy-mcp`**: Multiplexed stdio MCP server shared across conversations on one `agy` Language Server.
2. **`bin/gptqueue-agy-hook`**: Lifecycle hook for `SessionStart`, `PreInvocation`, and `Stop`.
3. **`bin/gptqueue-agy-attach`** (also reachable via `gptqueue-session --client agy`): Fast synchronous attachment command that spawns a detached, Language-Server-pinned behind-the-scenes wake sentinel leaving **`0` open background tasks** in the `agy` UI.

---

## 1. Configuration

Replace `/absolute/path/to/gptqueue` with the installation directory on the machine running AGY.

### MCP Server (`~/.gemini/config/mcp_config.json`)

```json
{
  "mcpServers": {
    "gptqueue": {
      "command": "/absolute/path/to/gptqueue/bin/gptqueue-agy-mcp",
      "args": [],
      "env": {
        "REDIS_URL": "redis://127.0.0.1:6379/0"
      }
    }
  }
}
```

### Lifecycle Hooks (`~/.gemini/config/hooks.json`)

Add the `gptqueue` block alongside any existing hook groups:

```json
{
  "gptqueue": {
    "SessionStart": [{"type": "command", "command": "/absolute/path/to/gptqueue/bin/gptqueue-agy-hook session-start", "timeout": 10}],
    "PreInvocation": [{"type": "command", "command": "/absolute/path/to/gptqueue/bin/gptqueue-agy-hook pre-invocation", "timeout": 5}],
    "Stop": [{"type": "command", "command": "/absolute/path/to/gptqueue/bin/gptqueue-agy-hook stop", "timeout": 10}]
  }
}
```

---

## 2. How Multi-Conversation Routing Works

1. **Shared MCP Process, Isolated Per-Conversation Sessions:**
   `agy` starts one `gptqueue-agy-mcp` child process per Language Server without conversation-specific environment variables. `gptqueue-agy-mcp` starts unregistered so it never squats a repository's mailbox before a conversation attaches.
2. **Automatic conversation attachment**
   The standard terminal creates the conversation at the first turn. The hook uses the absolute workspace cwd in the event because the hook process can run in the configuration directory. SessionStart uses the attach lock and handshake directly. PreInvocation and Stop retry a missing or dead sentinel. Hooks require a conversation ID. When both LS inputs are absent, a pinned interactive AGY process can hold the registration with Stop delivery only. Idle wakes require both the loopback LS address and CSRF token. Partial or invalid configuration leaves the conversation unattached. Set GPTQ_AGY_WATCH=off to suppress automatic starts, including after manual detach. Explicit workers are excluded.
   - Shared terminals can run their hooks under `agy remote-control serve` or `agy server run`. GPTQueue pins the daemon PID and start time and keeps a separate registration for each conversation. Without an LS endpoint, each registration expires after 30 minutes without a matching lifecycle hook. Set `GPTQ_AGY_IDLE_EXIT_MS` to a positive number of milliseconds to change this interval. The next hook can register again. This mode supports Stop delivery only.
   - New automatic attachments use `gptqueue-shell-agy-<repo>-<conversation-id>` even for the first conversation. Existing live attachments keep their names. Generated names are exclusive.
   - Fixed roles can be assigned via `--name <mailbox>`, `GPTQ_AGENT_NAME` or `agy-agent-names.tsv`. Only configured roles can opt into sharing via `GPTQ_AGENT_SHARED=1`.
   - A new root with an inherited role already held by a live conversation in the same workspace gets a separate mailbox on automatic attachment. Use only the new hook session ID. Explicit `--name` requests remain strict. Without `cwd`, the hook accepts one absolute workspace path.
   - `gptqueue-agy-attach` exits synchronously after confirming the sentinel's registration handshake over an internal pipe, leaving `0` background tasks open in `agy` (`RUN_STATE_IDLE`).
   - Every session-bound MCP tool call (`claim_tasks`, `acknowledge_tasks`, `acknowledge_messages`, `renew_claim`, `send_message`, `list_my_claims`) passes `session_id` provided by SessionStart or a later recovery hook. After a quiet Stop recovery, the next PreInvocation supplies the new identity.
3. **Coordinated Idle Wake & `Stop` Gate:**
   - When `agy` is `RUN_STATE_IDLE` and actionable mail arrives, the sentinel wakes the conversation via `agy agentapi send-message`.
   - When `agy` is mid-turn (`RUN_STATE_RUNNING` or `RUN_STATE_CANCELLING`), the sentinel defers delivery without marking the event consumed; `gptqueue-agy-hook stop` either surfaces the mail via `{"decision": "continue", "reason": "..."}` at turn end or the sentinel delivers it on the next `RUN_STATE_IDLE` check.
   - Both paths share an atomic `0600` per-conversation delivery journal (`journal-<conversationId>.json`) so each inbox event triggers at most one wake/continuation.

---

### Registration and reply routing

After a fork, discard inherited registration details. Wait for the new
conversation's hook or attach in its own shell. Standalone clients without
hooks call `register_agent` with `working_directory`, `role` and `description`.
Omitting `name` lets the server assign a fresh UUID with an AGY directory
prefix. Standalone registration is exclusive. Redis checks and reserves the
name atomically. A live fixed role returns `AGENT_NAME_HELD`.

Refresh the AGY MCP tool schema before upgrading clients. For a task,
including when `type` is omitted, pass the newly registered mailbox name
as `expected_sender` alongside its `session_id`. A missing or mismatched
sender stops the send before enqueue. This catches mixed identities.
A shared MCP connection cannot distinguish two callers presenting the
same valid name and session together.

Use `get_delivery_status` with your own `session_id`, the recipient's
`agent` name and the returned `message_id` for a bounded status check.
An acknowledgment settles a claim. To answer, send a `result` or `error`
to the original sender with `in_reply_to` set to the task ID before
acknowledging. The reply has its own message ID and delivery status.
Status updates and pings do not wake idle agents.

### Enabling idle delivery for an existing CLI

An interactive terminal or a long-lived headless client can invoke
`gptqueue-agy-attach` from its own authenticated tool shell. Keep the
conversation open while idle. A one-shot print command exits after its
response and cannot receive a later wake.

For an existing Linux tmux session with a registration but no idle delivery,
an operator can opt in to one reminder on a natural PreInvocation. Set
`GPTQ_AGY_CLI_PINS` in the hook environment to an absolute path to a
private, owner-only file. Use one entry per approved conversation.

```json
{"<conversation-id>":{"pid":1234,"start":"123456","tty":"/dev/pts/7","pane":"%7","mailbox":"agy-example"}}
```

Use the foreground CLI's PID and process start ticks. The hook and the
native attach command verify ancestry, terminal, presence file, mailbox
and exclusive lease. An active claim blocks attachment. The wake helper
leaves registration and lease renewal with the original sentinel. It
exits when the owner exits. The reminder never sends keystrokes and
cannot start an idle session. Remove the setting to disable new reminders.

## 3. Hub conversations with manual registrations

A live MCP registration proves that the transport holds a lease. It does
not prove that an idle conversation can receive a wake. Hub and CLI have
separate conversation stores. Never infer a Hub conversation ID from the
workspace, a mailbox label or a GPTQueue session ID.

For a Hub conversation that registered its own mailbox, the operator can
set `GPTQ_AGY_HUB_BINDINGS` in the **hook** environment to a JSON object.
Use the exact native conversation ID as the key. Verify the original
registration in that conversation before copying the mailbox name and
registration timestamp from the registry.

```json
{"<conversation-id>":{"mailbox":"agy-example","registered_at":"2026-12-28T12:00:00.000Z"}}
```

The hook checks the registration and sole live lease in the same Redis
snapshot as the queue. It never borrows the session, sends a message or
starts a new agent. SessionStart, PreInvocation and Stop share a private
journal. The next hook can surface one reminder for pending tasks and
replies from the outstanding request's recipient. Status, ping and
unsolicited replies stay quiet. A changed registration requires a new
verified pin. Remove the setting to undo this fallback.

### Authenticated idle delivery on Linux

The hook alone cannot start a turn. For a signed-in Linux x64 Hub, an
operator can run one supervised watcher for explicitly opted-in registrations.
This needs native authentication approval. Keep the watcher on the same
machine and account as Hub and loopback Redis. Never set a sender conversation
ID or impersonate the user.

Build with `npm run build`. In a private directory, create an owner-only
JSON file containing `daemon` (the exact Hub runtime record basename),
`pid`, `start` (process start ticks as a string), `port`, `version` and
`pins` (the registration object above, with full conversation UUIDs).
The file must contain no credentials. Both private journal directories
must already exist under `/run/user/<uid>/gptqueue-agy` and
`/tmp/gptqueue-agy-<uid>`.

```sh
node dist/agy/hub-watcher-main.js /private/path/pins.json --check
flock -n -E 78 -F /private/path/watcher.lock node dist/agy/hub-watcher-main.js /private/path/pins.json --watch
```

The check probes Hub only for actionable mail. A quiet result says nothing
about authentication. The watcher verifies the pinned process and its private
runtime record, queries the loopback conversation service, checks root identity
and idle state, then rechecks mail under both journal locks. It reserves the
delivery before one agent-mode `agentapi send-message`. The native child
receives the runtime token in its temporary environment. No message body or
authentication data goes into the wake or watcher log.

An expired actionable claim gets its own notification only when Redis time,
the claim index and its stored expiry agree. Only the mailbox owner performs
recovery. Use `list_my_claims` to recover a lost claim ID before expiry.
Short CLI leases that begin inside the warning window no longer trigger an
immediate expiry reminder.

Use bounded restart backoff and prevent automatic restart on exit 78.
An unavailable conversation or a competing sentinel delays only that pin.
The watcher retries checks with backoff up to one minute. It never repeats
a reserved dispatch after refusal or an uncertain receipt. Inspect those
receipts and preserve the journals. A global trust failure stops the service.
Reverify the pins after a runtime or registration change.

For an approved same-build restart you can set `"reconnect": true` in the
watcher configuration. After the old process exits, the watcher can follow
a replacement PID, port and native authentication token from the same private
runtime record. It checks the executable, user, listener ownership and root
conversation again before delivery. A different build or registration needs
new approval and pins. A missing endpoint backs off without consuming mail.
The service manager remains responsible for keeping the watcher running.

### Testing across terminals

Run `node scripts/verify-hub-restart.ts` on Linux after building to exercise
PID, port and credential rotation with two isolated simulated Hub processes.
The test also checks rejection of overlapping processes and stale idle
observations. It never restarts a signed-in Hub.

Run `node scripts/verify-pair-matrix.ts` and
`node scripts/verify-pair-matrix.ts --recovery` after the build with Node 24,
Redis and tmux available. Both commands use a private tmux socket, a temporary
socket-only Redis, separate sender and receiver processes, and no model calls.
The directed matrix crosses tmux and headless execution with Hub, AGY CLI,
Codex, Pi, OpenCode and an active MCP consumer. Registered-shell hosts are
test doubles. AGY CLI tests the sentinel decision and Hub tests the journal
and watcher with a synthetic idle endpoint. Active MCP has no native wake
guarantee. The recovery check lets a real short lease lapse per idle receiver.
Keep live acceptance separate. Verify idle before enqueue, one native wake,
claim, correlated result and both acknowledgments for each authorized target.

## 4. Operational & Security Notes

- **Language Server Restart Recovery:**
  Each sentinel is pinned to its Language Server's `(pid, startTicks)` and loopback `ANTIGRAVITY_LS_ADDRESS`. If `agy` exits, restarts on a new port, or returns `404` / repeated `401`/`403` responses, the sentinel closes its GPTQueue session and exits cleanly without scanning files or environment for credentials. Re-running `gptqueue-agy-attach` reattaches to the new Language Server instance.
- **CSRF Token Handling & Threat Model:**
  `ANTIGRAVITY_CSRF_TOKEN` is validated against loopback-only `ANTIGRAVITY_LS_ADDRESS` (`127.0.0.1`, `localhost`, `[::1]`), passed from `gptqueue-agy-attach` to the sentinel over a closed stdin pipe (never argv, sentinel `/proc/<pid>/environ`, state files, stdout, or logs). When waking an idle conversation, `agy agentapi send-message` requires `ANTIGRAVITY_CSRF_TOKEN` in its child environment for the duration of the brief loopback HTTP call (~50–200 ms), bounded under a 10-second child timeout with a minimal allowlisted environment.
- **Session-Mutation Restriction on Shared MCP:**
  `close_session` and `unregister_agent` are omitted on `gptqueue-agy-mcp` by default (set `GPTQ_AGY_ALLOW_SESSION_MUTATION=1` to opt in) so one conversation cannot close or delete another conversation's sentinel-owned mailbox over the shared MCP transport.
