#!/usr/bin/env node
import { startStdioServer } from "./stdio.js";
import { daemonModeFromEnv } from "./daemon-mode.js";
import { startStdioServerInDaemonMode, logDaemonEvent, isUnreachableError } from "./daemon-proxy.js";

// Default: direct Redis, exactly as before. Daemon mode is opt-in via
// GPTQUEUE_DAEMON_URL and is resolved BEFORE startStdioServer runs so that
// mode never constructs a RedisClient (design D3: Redis stays behind the
// daemon). An invalid switch is a loud startup failure, never a fallback.
let mode: ReturnType<typeof daemonModeFromEnv>;
try {
  mode = daemonModeFromEnv(process.env);
} catch (error) {
  process.stderr.write(
    `${JSON.stringify({
      event: "daemon_mode_invalid",
      message: error instanceof Error ? error.message : String(error),
    })}\n`
  );
  process.exit(1);
}

if (mode.kind === "direct") {
  await startStdioServer();
} else {
  try {
    await startStdioServerInDaemonMode(mode.url);
  } catch (error) {
    // D3: an explicitly selected daemon that is unreachable fails startup
    // clearly. No Redis fallback. Log the class so an operator can tell an
    // unreachable daemon apart from a catalog mismatch.
    logDaemonEvent(isUnreachableError(error) ? "daemon_unreachable" : "daemon_mode_failed", {
      message: error instanceof Error ? error.message : String(error),
    });
    process.exit(1);
  }
}
