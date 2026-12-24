# GPTQueue documentation

Start with the [Quickstart](./QUICKSTART.md) to install GPTQueue, connect two
agents, and complete an acknowledged task.

## Operations

- [Operating rules](./OPERATING_RULES.md) — delivery semantics, acknowledgement, recovery and ownership.
- [Setup, ownership and lifecycle](./OWNERSHIP-AND-LIFECYCLE.md) — deployment shapes, registration ownership, session liveness and failure behaviour, with diagrams.
- [Daemon slice design record](./DAEMON-SLICE-1.md) — why the daemon exists, its settled rulings, and what is out of scope.
- [Queue capacity](./QUEUE-CAPACITY.md) — waking and quiet mail quotas and admission rules.
- [Watchdog](./WATCHDOG.md) — supervise actor presence and diagnose runtime status.
- [Migration](./MIGRATION.md) — session-aware Redis keys and transport migration.
- [Acceptance](./ACCEPTANCE.md) — integration criteria and verification procedures.

## Runtime integrations

- [Automatic registration, discovery labels and ATIF export](./REGISTRATION.md)
- [Claude Code integration](./CLAUDE_CODE_INTEGRATION.md) — session identity, hooks and inbox watcher.
- [Automatic shell registration](./AUTOMATIC_SHELL_REGISTRATION.md) — Codex and Pi registration, activation and recovery.
- [OpenCode integration](./OPENCODE_INTEGRATION.md) — plugin setup and session lifecycle.
- [Experimental registered wrapper](./EXPERIMENTAL_REGISTERED_WRAPPER.md) — opt-in identity-bound wrapper and its limitations.

## Project information

- [Changelog](https://github.com/rahulrajaram/gptqueue/blob/master/CHANGELOG.md) for release notes.
- [Contributing](https://github.com/rahulrajaram/gptqueue/blob/master/CONTRIBUTING.md) for local development and contribution guidelines.
- [Security policy](https://github.com/rahulrajaram/gptqueue/blob/master/SECURITY.md) for vulnerability reporting.
