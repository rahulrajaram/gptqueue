# Interactive registration and diagnosis

Use an installed interactive adapter. A generic MCP connection with no initial name still requires explicit registration.

| Client | Registration owner | Separate activation check |
| --- | --- | --- |
| Claude Code | Named stdio server started by the Claude wrapper | Session record and inbox hooks |
| Codex | Registered shell at startup | Exact thread ownership and live dispatcher |
| Pi | Registered shell at startup | Pi runtime binding and dispatcher |
| OpenCode | Session backend | Plugin and session binding |
| [Antigravity (AGY)](AGY_INTEGRATION.md) | Conversation hook and sentinel | Stop delivery, plus idle wakes when LS access is available |

Headless worker exclusions remain in effect. AGY shares a transport between conversations, so the conversation still needs the session ID supplied by its hook for session-bound tools. Keep that value private.

## Finding a recipient

Look up the client and project with `find_agents`. Discovery labels have the form `project-client-xxxxxxxx`, such as `billing-codex-9ac391f0`. The project comes from the working directory basename. The suffix is the first eight hexadecimal digits of the SHA-256 digest of the exact mailbox name. Labels can collide. Use the returned exact `name` for sending and preserve explicitly assigned roles.

## Diagnosing missing agents

1. Check `gptqueue-doctor registrations` for the time window, exact mailbox and coverage. A committed registration can outlive the process in this history. An incomplete history cannot prove absence.
2. Check the current connection with `get_runtime_status` where available. Registration alone does not establish idle delivery.
3. For Codex, inspect the lifecycle log and the matching hook log separately. A hook can retry transport errors. Only a terminal outcome establishes how that invocation ended. A missing terminal record leaves the outcome unknown. The shell retries ambiguous or incomplete ownership evidence without choosing a thread.
4. On AGY, check the conversation hook inputs and the worker and watch settings. Without a live record the next lifecycle event retries. A registration recovered after SessionStart can receive mail even if the conversation has yet to receive its session ID. Restart the conversation hook to refresh its context if needed.

## Offline ATIF export

Use a single shell process log, a single hook session JSONL file, or an untruncated JSON registration report with one session tag. The shell and hook logs default to `~/.local/state/gptqueue/logs/` and respect `GPTQ_LOG_DIR` and XDG state settings.

```sh
gptqueue export-atif "$log" > trajectory.json
gptqueue export-atif - < registrations.json > registration-trajectory.json
```

The exporter emits [ATIF v1.8](https://docs.harborframework.com/agents/atif) system steps in time order, with a fresh trajectory session ID. The agent name is `gptqueue-<runtime>` and `agent.version` is the GPTQueue release version. No Redis access is required. The exporter accepts up to eight million input characters and rejects unknown event types and mixed sessions. Only normalized timestamps and allowlisted categories enter step text or metadata. Keep original logs private.

This is a record of queue lifecycle observations. It cannot reconstruct prompts, model reasoning, tool arguments, missing events, or a complete native agent transcript.
