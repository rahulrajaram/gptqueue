# Supervised Consenting-Party Bridge Daemon (`bridge-daemon`)

GPTQueue separates local trust domains (for example a host machine and an isolated
sandbox or remote peer) by keeping each Redis instance loopback-only with independent
agent registries. When specific agents across those domains need uninterrupted
communication, `gptqueue bridge-daemon` runs a systemd-managed consenting-party
bridge without exposing Redis or creating an open cross-domain relay.

## Core Design Invariants

1. **Logical identity is decoupled from process lifetimes.**
   Agents register a stable mailbox name at startup (via AGY hooks, Codex daemon/shell
   wrappers, OpenCode plugin, or direct MCP registration). Ephemeral PIDs and session
   leases only attest *current liveness*. When a local or remote agent restarts, the
   bridge waits, revalidates the stable identity, and rebinds automatically.
2. **Persistence and settlement are separate from wake acceptance.**
   Remote tasks stay durably queued (or claimed with lease recovery) in the remote
   mailbox. Local wake notices are tracked strictly per `(generation, local_session_id)`
   with a bounded retry budget (`max_wake_attempts`) and cooldown (`rewake_cooldown_ms`).
   If the local agent crashes after accepting a wake notice and before claiming the
   remote task, the replacement session gets a fresh `local_session_id` and is
   automatically reconciled and woken on reconnect.
3. **Bounded state (`O(1)` memory and disk).**
   All runtime state lives in one atomic `0600` `state.json` file inside an owner-only
   `0700` `state_dir`. There is no per-notice file accumulation. Active owned claims
   are bounded by `policy.max_owned_claims` (default 64).
4. **Explicit threat-model controls (default-deny).**
   - **Consenting peers only:** `send` and `claim` only allow mailboxes listed in
     `remote.allowed_peers`. An unrelated sender at queue head is never claimed; the
     bridge records `blocked_reason: "unrelated_head"`, `head_sender`, and
     `oldest_pending_age_ms`.
   - **Caller authentication:** Every control socket request requires `caller_id`
     matching `local.caller_id` over an `0600` Unix socket in an `0700` directory.
   - **Claim ownership fencing:** `reply`, `ack`, `release`, and `renew` only accept
     claim IDs claimed and held by this bridge instance.
   - **Archive hold:** If `gptq:wake-route:<local.mailbox>` is marked `archived:*`,
     the bridge never wakes, never auto-unarchives, and refuses socket mutations with
     `local_archived`.
   - **Quiet traffic preserved:** `status` and `ping` messages never wake the local
     agent or trigger extra model turns.
   - **Single-instance fencing:** An exclusive `bridge.lock` prevents duplicate
     supervisors on the same `state_dir`, while the remote `bridge --guest` session
     enforces exclusive registration and continuity proof.

## CLI Usage

```sh
# Validate local endpoint health against a config
gptqueue bridge-daemon --config /path/to/bridge.json --check

# Print a hardened systemd user unit (UMask=0077, LimitCORE=0, Restart=on-failure)
gptqueue bridge-daemon --config /path/to/bridge.json --print-unit

# Run the supervised bridge daemon
gptqueue bridge-daemon --config /path/to/bridge.json

# Inspect live bounded state (pending depth, oldest age, blocked_reason, wake attempts)
gptqueue bridge-daemon --config /path/to/bridge.json --status

# Local agent client operations (pending, inspect, claim, renew, reply, ack, release, send, status)
gptqueue bridge-client --socket /path/to/state/control --caller-env ANTIGRAVITY_CONVERSATION_ID '{"op":"claim","ttl_seconds":3600}'
```

## Example Bridge Configuration (`0600`)

```json
{
  "version": 1,
  "name": "worker-pair",
  "state_dir": "/var/lib/gptqueue/bridges/worker-pair",
  "local": {
    "mailbox": "gptqueue-shell-agy-project-example",
    "caller_id": "conversation-uuid-here",
    "runtime_kind": "agy",
    "workspace": "/path/to/project",
    "conversation_id": "conversation-uuid-here",
    "redis_url": "redis://127.0.0.1:6379/0"
  },
  "remote": {
    "role_mailbox": "bridge-host-example",
    "runtime_id": "conversation-uuid-here",
    "allowed_peers": [
      "gptqueue-shell-agy-project-peer-example"
    ],
    "guest_bin": "gptqueue",
    "runner": ["/path/to/remote-runner", "exec", "sandbox-name", "--"]
  }
}
```

## Formal Verification

`formal/BridgeDelivery.tla` models both the legacy `ephemeral` design (reproducing
permanent bridge death on restart and stranded backlogs after wake-ACK crashes as TLC
counterexamples) and the `supervised` design (verifying all safety invariants and
recovery coverage witnesses across all reachable states).
