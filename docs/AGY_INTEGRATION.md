# Antigravity CLI (`agy`) Integration

GPTQueue ships native, non-blocking support for Antigravity CLI (`agy`) across three entry points:

1. **`bin/gptqueue-agy-mcp`**: Multiplexed stdio MCP server shared across conversations on one `agy` Language Server.
2. **`bin/gptqueue-agy-hook`**: Lifecycle hook for `SessionStart`, `PreInvocation`, and `Stop`.
3. **`bin/gptqueue-agy-attach`** (also reachable via `gptqueue-session --client agy`): Fast synchronous attachment command that spawns a detached, Language-Server-pinned behind-the-scenes wake sentinel leaving **`0` open background tasks** in the `agy` UI.

---

## 1. Configuration

### MCP Server (`~/.gemini/config/mcp_config.json`)

```json
{
  "mcpServers": {
    "gptqueue": {
      "command": "/srv/agent-data/gptqueue/current/bin/gptqueue-agy-mcp",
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
    "SessionStart": [{"type": "command", "command": "/srv/agent-data/gptqueue/current/bin/gptqueue-agy-hook session-start", "timeout": 10}],
    "PreInvocation": [{"type": "command", "command": "/srv/agent-data/gptqueue/current/bin/gptqueue-agy-hook pre-invocation", "timeout": 5}],
    "Stop": [{"type": "command", "command": "/srv/agent-data/gptqueue/current/bin/gptqueue-agy-hook stop", "timeout": 10}]
  }
}
```

---

## 2. How Multi-Conversation Routing Works

1. **Shared MCP Process, Isolated Per-Conversation Sessions:**
   `agy` starts one `gptqueue-agy-mcp` child process per Language Server without conversation-specific environment variables. `gptqueue-agy-mcp` starts unregistered so it never squats a repository's mailbox before a conversation attaches.
2. **Automatic conversation attachment**
   The standard terminal creates the conversation at the first turn. The hook uses the absolute workspace cwd in the event because the hook process can run in the configuration directory. SessionStart uses the attach lock and handshake directly. PreInvocation and Stop retry a missing or dead sentinel. Hooks require a conversation ID. When both LS inputs are absent, a pinned interactive AGY process can hold the registration with Stop delivery only. Agent API wakes require both the loopback LS address and CSRF token. Partial or invalid configuration leaves the conversation unattached. Set GPTQ_AGY_WATCH=off to suppress automatic starts, including after manual detach. Explicit workers are excluded.
   - Shared terminals can run their hooks under `agy remote-control serve` or `agy server run`. GPTQueue pins the daemon PID and start time and keeps a separate registration for each conversation. Without an LS endpoint, each registration expires after 30 minutes without a matching lifecycle hook. Set `GPTQ_AGY_IDLE_EXIT_MS` to a positive number of milliseconds to change this interval. The next hook can register again. By default this mode supports Stop delivery only.
   - The first conversation in a repository claims `agy-<repo>` (or `--name <mailbox>` / `GPTQ_AGENT_NAME` / `agy-agent-names.tsv`).
   - Additional concurrent conversations in the same repository automatically receive collision-free `gptqueue-shell-agy-<repo>-<conversation-prefix>` mailboxes unless `GPTQ_AGENT_SHARED=1` is set.
   - `gptqueue-agy-attach` exits synchronously after confirming the sentinel's registration handshake over an internal pipe, leaving `0` background tasks open in `agy` (`RUN_STATE_IDLE`).
   - Every session-bound MCP tool call (`claim_tasks`, `acknowledge_tasks`, `acknowledge_messages`, `renew_claim`, `send_message`, `list_my_claims`) passes `session_id` provided by SessionStart or a later recovery hook. After a quiet Stop recovery, the next PreInvocation supplies the new identity.
3. **Coordinated Idle Wake & `Stop` Gate:**
   - When `agy` is `RUN_STATE_IDLE` and actionable mail arrives, the sentinel wakes the conversation via `agy agentapi send-message`.
   - When `agy` is mid-turn (`RUN_STATE_RUNNING` or `RUN_STATE_CANCELLING`), the sentinel defers delivery without marking the event consumed; `gptqueue-agy-hook stop` either surfaces the mail via `{"decision": "continue", "reason": "..."}` at turn end or the sentinel delivers it on the next `RUN_STATE_IDLE` check.
   - Both paths share an atomic `0600` per-conversation delivery journal (`journal-<conversationId>.json`) so each inbox event triggers at most one wake/continuation.

---

## 3. Operational & Security Notes

- **Language Server Restart Recovery:**
  Each sentinel is pinned to its Language Server's `(pid, startTicks)` and loopback `ANTIGRAVITY_LS_ADDRESS`. If `agy` exits, restarts on a new port, or returns `404` / repeated `401`/`403` responses, the sentinel closes its GPTQueue session and exits cleanly without scanning files or environment for credentials. Re-running `gptqueue-agy-attach` reattaches to the new Language Server instance.
- **CSRF Token Handling & Threat Model:**
  `ANTIGRAVITY_CSRF_TOKEN` is validated against loopback-only `ANTIGRAVITY_LS_ADDRESS` (`127.0.0.1`, `localhost`, `[::1]`), passed from `gptqueue-agy-attach` to the sentinel over a closed stdin pipe (never argv, sentinel `/proc/<pid>/environ`, state files, stdout, or logs). When waking an idle conversation, `agy agentapi send-message` requires `ANTIGRAVITY_CSRF_TOKEN` in its child environment for the duration of the brief loopback HTTP call (~50–200 ms), bounded under a 10-second child timeout with a minimal allowlisted environment.
- **Session-Mutation Restriction on Shared MCP:**
  `close_session` and `unregister_agent` are omitted on `gptqueue-agy-mcp` by default (set `GPTQ_AGY_ALLOW_SESSION_MUTATION=1` to opt in) so one conversation cannot close or delete another conversation's sentinel-owned mailbox over the shared MCP transport.

## Optional native shared-server wakes on Linux

Set `GPTQ_AGY_NATIVE_WAKE=1` on all three hooks before starting a fresh shared-server conversation. This can start billable turns. Use a dedicated mailbox and a trusted AGY binary. Requires util-linux `/usr/bin/script`. Existing sentinels retain their startup configuration.

After an allowed, fully idle Stop with no continuation, the sentinel waits at least 1.5 seconds and rechecks ownership, pending mail and the delivery journal. Each hook invalidates the earlier idle signal. A new event consumes the idle signal and is journaled before a separate short-lived AGY client runs `--server --conversation … --prompt-interactive` with a fixed prompt. The client has its own PTY. It never writes to the original terminal. The terminal adapter is unnecessary.

The daemon can outlive the visible terminal. A closed terminal can still receive a turn until its registration expires. Hook observations cannot exclude a user starting a turn between the final check and server receipt. AGY offers no atomic idle-only submission here. Ambiguous launches are not retried automatically. Check the mailbox manually if delivery fails. To disable, detach the opted-in sentinel and remove the variable from the hooks.
