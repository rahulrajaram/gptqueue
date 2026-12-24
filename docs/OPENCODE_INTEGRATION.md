# OpenCode integration

GPTQueue's OpenCode integration is a host plugin. It binds one private
GPTQueue MCP client and Redis session to each native OpenCode `sessionID` and
`directory`. A native `Task` child therefore gets its own GPTQueue identity
even when OpenCode reuses the parent process or MCP connection.

## OpenCode 2.4.2

Build with `npm run build`. Add the built package directory to the top-level
`plugins` array in your OpenCode config. Preserve existing entries.

```json
{
  "plugins": [
    {
      "package": "/absolute/path/to/gptqueue/dist/registered-shell/opencode-v2",
      "options": { "redisUrl": "redis://host:6379/0" }
    }
  ]
}
```

Set `options.redisUrl` to the same Redis endpoint and database as your peers. The V2 plugin reads
that setting directly and requires it even when a Redis environment variable
is present. It exposes the `gptqueue_*` tools on the native session and binds
them to `gptqueue-opencode-<sessionID>`.

Native wake is opt-in on the qualified OpenCode **2.4.2** host. For automatic
registration and activation, set `options.wakeNewSessions` to `true` in the plugin
above. This enrolls newly created top-level sessions in the same directory.
Use `GPTQUEUE_WORKER=1` on worker hosts. Existing sessions can still be
enrolled by exact ID. Set
`options.wakeSessionIds` to an array of up to 32 exact native session IDs:

```json
{
  "package": "/absolute/path/to/gptqueue/dist/registered-shell/opencode-v2",
  "options": {
    "redisUrl": "redis://host:6379/0",
    "wakeSessionIds": ["ses_ExactNativeId"]
  }
}
```

Replace the example with IDs read from the host. Only listed sessions in the
plugin's exact directory start a dispatcher. With automatic enrollment off, an omitted or empty array keeps
wake disabled (`activation_ready: false`, `v2_wake_not_enabled`); tools bind
other sessions on demand. Historical sessions, new children, and headless
workers are never automatically enrolled. `GPTQUEUE_WORKER=1` excludes the
whole host process from mailbox ownership, even when IDs are configured.
An intentionally enrolled headless session requires a host without that flag.
The adapter does not infer headless status from a shared server's terminal.

The native port observes idle with `session.wait`, reads delivered user
messages through `session.context`, and admits `session.prompt` with
`delivery: "queue"` and `id: msg_<sha256(operation_id)>`. This native queue
also protects a turn that starts between the idle check and admission.
OpenCode 2.4.2 returns the original durable admission when the same ID is
replayed, including a pending admission across restart. Recovery reuses that
ID and verifies the returned session, ID, and text; it never invents a new
ID to retry an uncertain submission. The legacy adapter keeps its existing
history-only recovery. Accepted admissions normally observe only. If an accepted
ID is absent from context and the session is idle for three consecutive ticks,
the adapter replays that exact ID once per operation per loaded runtime. Configure
`wakeAcceptedIdleTicks` (integer 1–100, default 3) to change this threshold.
Busy sessions and failed observations reset the count. Submitting or ambiguous
operations also replay the exact ID. Completed and
failed execution events wake a deferred dispatcher. A user interrupt defers
wake for 60 seconds; polling remains the fallback.

Idle observation uses a 250 ms probe followed by one 1,000 ms re-probe before
reporting busy. Configure `wakeIdleProbeMs` and `wakeIdleReprobeMs` in the
options (positive integer milliseconds, at most 5,000; invalid values use
the defaults). The re-probe budget is at least the first probe budget.
Malformed enrollment or an unqualified host version logs a warning and loads
tools only. A missing or invalid `redisUrl` still prevents loading.

OpenCode resolves configuration before calling setup. For the same package,
project configuration replaces the global **options object** on 2.4.2;
fields are not merged. Include `redisUrl` again in any project override,
and repeat the desired `wakeNewSessions` or `wakeSessionIds` settings.
The adapter reads only `ctx.options`, without environment option overlays.

At cutover, explicitly choose current session IDs; the plugin does not scan
historical sessions for enrollment. Native deletion and plugin disposal close
their backends. If an enrolled plugin's event subscription ends, it closes all
owned backends and requires a reload. A tools-only plugin logs the lost stream
and retains on-demand tools until reload; deletion events are missed meanwhile.

To stop wake, set both `wakeNewSessions: false` and `wakeSessionIds: []` in the global entry and in **every
project override** for this package, then reload
through the host owner. To remove the tools too, remove the V2 entry and reload.
Configuration edits alone do not stop an already loaded dispatcher. An input
already admitted to the native queue survives plugin rollback: inspect that
session's native inbox and cancel it through the host if appropriate. Preserve
mailboxes, claims and activation records; do not unregister or delete them as
rollback cleanup. A force-stopped host's activation lease can delay a successor
for up to 30 seconds. Re-enabling the same exact session preserves its mailbox
and deterministic admission IDs. Other host versions require qualification
before enrolling sessions.

## Legacy OpenCode plugin

The plugin is built from this repository with:

```sh
npm run build
```

The local plugin entrypoint is:

```text
/path/to/gptqueue/dist/registered-shell/opencode-plugin.js
```

The default export requires an explicit Redis URL from the plugin option
`redisUrl`, `GPTQUEUE_REDIS_URL`, or `REDIS_URL`. The integration has no db0
fallback. For qualification, use a private Redis, never the shared server:
for example `node scripts/with-owned-redis.mjs -- <command>` exports a private
socket-only instance as `REDIS_URL` (`<dir>/redis.sock?db=15`).

Each session backend registers a deterministic `gptqueue-opencode-<sessionID>`
mailbox, starts the existing inbox dispatcher, and keeps that ownership alive
through native idle events. The dispatcher submits `prompt_async` only after
the exact session is verified and idle. The OpenCode model claims work,
sends results or errors, renews claims when needed, and acknowledges only
after delivery. A timeout or native rejection is reconciled from the exact
native user message and deterministic `msg_<sha256(operation_id)>`; it is
never blindly resubmitted.

Native tools are exposed with a `gptqueue_` prefix and forward through the
session's bound MCP client. They include claim, acknowledge, renew, send,
receive, queue status, runtime status, peer discovery, agent details, and
delivery diagnostics. The plugin removes `session_id` from bound argument
schemas and does not expose `register_agent`, `bind_runtime`, or registration
credentials. The system guidance follows the already-registered MCP
connection model: discovery is advisory, ambiguous peers are not routed
automatically, and destructive receive is explicit.

The public GPTQueue MCP schemas remain unchanged. `runtimeBindingSchema` still
accepts only its public `codex` and `pi` values; OpenCode identity is an
internal host binding. OpenCode lifecycle events create sessions, delete
sessions only on `session.deleted`, and dispose all retained sessions on the
supported `server.instance.disposed` event. Idle and error events do not close
ownership.

Use an isolated OpenCode profile for qualification. This keeps the test away
from global and project configuration, disables the old shared GPTQueue MCP
entry in the same profile, and does not alter any installed configuration:

```sh
set -eu

REPO=/path/to/gptqueue
PROFILE=$(mktemp -d)
mkdir -p "$PROFILE/home" "$PROFILE/config/opencode" "$PROFILE/data" "$PROFILE/cache" \
  "$PROFILE/state" "$PROFILE/work"

cat >"$PROFILE/config/opencode/opencode.json" <<JSON
{
  "plugin": ["file:///path/to/gptqueue/dist/registered-shell/opencode-plugin.js"],
  "mcp": {
    "gptqueue-shared": {
      "type": "local",
      "command": ["/bin/false"],
      "enabled": false
    }
  }
}
JSON

# with-owned-redis exports a private socket-only REDIS_URL, which the plugin reads.
(
  cd "$PROFILE/work"
  XDG_CONFIG_HOME="$PROFILE/config" \
  XDG_DATA_HOME="$PROFILE/data" \
  XDG_CACHE_HOME="$PROFILE/cache" \
  XDG_STATE_HOME="$PROFILE/state" \
  HOME="$PROFILE/home" \
  node "$REPO/scripts/with-owned-redis.mjs" -- opencode
)
```

The private `HOME` is required by installed OpenCode builds that also inspect
the legacy `~/.opencode` location; XDG variables alone do not isolate that
lookup. Do not set `OPENCODE_PURE=1` for this integration: the installed
binary suppresses configured plugin tools in that mode.

The disabled `gptqueue-shared` entry is deliberate. Do not load the old
shared GPTQueue MCP in the same OpenCode profile: it creates a second
connection that can compete for registration and exposes an unbound tool
surface. If a profile uses a different old entry name, disable that exact
entry in the owned profile as well. Keep provider, OAuth, and other secret
configuration outside this test profile.

The focused source checks are:

```sh
npx tsc --noEmit
npx vitest run \
  tests/opencode-runtime.test.ts \
  tests/opencode-plugin.test.ts \
  tests/opencode-sessions.test.ts \
  tests/opencode-backend.test.ts
```

This source integration does not launch an offline OpenCode process, change a
running daemon, or wake a session that the host has deleted. A plugin loaded
by an already-running OpenCode process keeps the old module until that process
is restarted or reloads its plugin set. Existing Codex, Pi, Claude, and
Gemini-managed profiles are outside this integration; preserve their owners'
configuration and permissions and qualify OpenCode in an owned profile.
