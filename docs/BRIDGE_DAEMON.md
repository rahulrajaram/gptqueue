# Supervised Consenting-Party Bridge Daemon (`bridge-daemon`)

GPTQueue separates local trust domains (for example a workstation, an internal
host, or an isolated sandbox) by keeping each Redis instance loopback-only (or
Unix-socket-only) with independent agent registries. When specific agents across
those domains need uninterrupted communication, `gptqueue bridge-daemon` runs a
systemd-managed consenting-party bridge without exposing Redis or creating an
open cross-domain relay.

## Core Design Invariants

1. **Logical identity is decoupled from process lifetimes.**
   Agents register a stable mailbox name at startup. Ephemeral PIDs and session
   leases only attest *current liveness*. When a local or remote agent restarts,
   the bridge waits, revalidates the stable identity, and rebinds automatically.
2. **Wake capability is distinct from registration.**
   For AGY runtimes, lifecycle hooks alone register a Stop-hook-only session
   (`ls_address: ""`) that cannot wake an idle terminal. `bridge-daemon` requires
   a valid loopback `ls_address` (established by running `gptqueue-agy-attach`
   inside the AGY tool shell) and reports `local_wake_unavailable` with a loud
   alert instead of burning wake attempts against a non-wake-capable session.
3. **Persistence and settlement are separate from wake acceptance.**
   Remote tasks stay durably queued (or claimed with lease recovery) in the
   remote mailbox. Local wake notices are fenced per `(generation, local_session_id)`
   with monotonic cooldowns, a cross-session generation cap, and suspend/resume
   clock-drift detection. Only actual `sent` or `duplicate` local enqueues count
   toward wake attempts (never `status: "full"`).
4. **Bounded O(1) durable state and automatic claim pruning.**
   Runtime state lives in one fsync'd `0600` `state.json` inside an owner-only
   `0700` `state_dir` (written only on semantic transitions, zero disk writes
   while idle). `owned_claims` records expiry and remote session bindings, checks
   capacity *before* popping remote tasks, and prunes expired, rotated-session,
   and remotely absent claims automatically.
5. **Default-deny threat-model controls (local and remote).**
   - **Dual-side consenting peers:** `allowed_peers` is enforced both in
     `bridge-supervisor` and on the remote `bridge --guest --allowed-peers ...`
     process (which can be pinned via SSH `authorized_keys` forced command).
   - **Waking-first inspection:** `inspect` evaluates the first waking entry so
     quiet `status`/`ping` mail at queue index 0 never masks tasks or bypasses
     peer checks.
   - **Pre-auth constant-time socket authentication:** Caller credentials are
     verified with `timingSafeEqual` *before* touching Redis or disk, over a
     `0600` Unix socket created under `umask(0077)` with `maxConnections` and a
     1 MiB line cap. Local wake notices never embed literal `caller_id` (use
     `--caller-env`). `bridge-client` verifies socket ownership, mode, and
     parent directory before sending credentials.
   - **Strict config, lock, and SSH runner hygiene:** Config files require
     `0600`, own UID, no symlinks, and loopback/Unix-socket `local.redis_url`.
     `bridge.lock` uses atomic `linkSync` + `boot_id` + `(pid, start, nonce)`.
     SSH runners are validated for `BatchMode=yes`, `StrictHostKeyChecking=yes`,
     `IdentitiesOnly=yes`, `ForwardAgent=no`, `ClearAllForwardings=yes`,
     `RequestTTY=no`, and `ControlMaster=no`, spawned in their own process group
     with a scrubbed environment (`SSH_AUTH_SOCK`, `NODE_OPTIONS`, `LD_*`
     stripped) and `SIGTERM -> SIGKILL` escalation.
   - **RPC correlation & fail-closed mismatch:** Every remote RPC carries a
     per-request `id`; uncorrelated stdout JSON is ignored; mismatched `ready`
     mailbox names or permanent remote registration conflicts halt fail-closed
     with `remote_identity_mismatch` and emit an alert.
   - **Archive hold & quiet traffic:** Archived local sessions (`local_archived`)
     are never woken or unarchived; quiet `status`/`ping` traffic never wakes.

## CLI Usage

```sh
# Validate local endpoint health and wake capability
gptqueue bridge-daemon --config /path/to/bridge.json --check

# Print a hardened systemd user unit
gptqueue bridge-daemon --config /path/to/bridge.json --print-unit

# Run the supervised bridge daemon
gptqueue bridge-daemon --config /path/to/bridge.json

# Inspect live bounded state
gptqueue bridge-daemon --config /path/to/bridge.json --status

# Local agent client operations (prefer --caller-env over literal --caller)
gptqueue bridge-client --socket /path/to/state/control --caller-env GPTQUEUE_BRIDGE_CALLER_ID '{"op":"claim","ttl_seconds":300}'
```

## Example Bridge Configuration (`0600`)

```json
{
  "version": 1,
  "name": "worker-pair",
  "state_dir": "/var/lib/gptqueue/bridges/worker-pair",
  "local": {
    "mailbox": "gptqueue-shell-agy-project-example",
    "caller_id": "opaque-random-token-here",
    "caller_env": "GPTQUEUE_BRIDGE_CALLER_ID",
    "runtime_kind": "agy",
    "workspace": "/path/to/project",
    "conversation_id": "conversation-uuid-here",
    "redis_url": "redis://127.0.0.1:6379/0"
  },
  "remote": {
    "role_mailbox": "bridge-host-example",
    "runtime_id": "stable-bridge-runtime-id",
    "allowed_peers": [
      "gptqueue-shell-agy-project-peer-example"
    ],
    "guest_bin": "/abs/path/to/gptqueue",
    "runner": [
      "/usr/bin/ssh",
      "-F", "/dev/null",
      "-o", "BatchMode=yes",
      "-o", "StrictHostKeyChecking=yes",
      "-o", "IdentitiesOnly=yes",
      "-o", "ForwardAgent=no",
      "-o", "ClearAllForwardings=yes",
      "-o", "RequestTTY=no",
      "-o", "ControlMaster=no",
      "-o", "ServerAliveInterval=15",
      "-o", "ServerAliveCountMax=3",
      "-i", "/path/to/bridge_ed25519",
      "remote-host-alias",
      "--"
    ]
  },
  "policy": {
    "alert_command": ["/usr/bin/notify-send", "-u", "critical", "GPTQueue Bridge"]
  }
}
```

## Formal Verification

`formal/BridgeDelivery.tla` models both the legacy `ephemeral` design (reproducing
six distinct TLC counterexamples: permanent restart death, stranded backlog after
wake-ACK crash, archive-vs-wake race, quiet-before-foreign claim bypass, leaked
`owned_claims` on lease expiry, and infinite reconnect on identity mismatch) and
the `supervised` design (verifying all six safety invariants and five recovery
coverage witnesses across all reachable states).
