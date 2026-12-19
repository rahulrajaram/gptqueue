import type { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import type { RedisClient } from "./redis-client.js";
import { startStdioServer } from "./stdio.js";
import { daemonModeFromEnv } from "./daemon-mode.js";
import { checkResolvedRedisUrl } from "../core/redis-url.js";
import { startStdioServerInDaemonMode, logDaemonEvent, isUnreachableError } from "./daemon-proxy.js";

/** Registers runtime-specific tools on a direct-Redis server (e.g. Claude peer details). */
export type AdapterToolRegistrar = (server: McpServer, client: RedisClient) => void;

/**
 * Start the stdio MCP server in the mode the environment selects. Every stdio
 * entry point (the plain `gptqueue` bin and runtime wrappers such as the Claude
 * one) goes through here so none can bypass the daemon switch.
 *
 * Default: direct Redis, exactly as before. Daemon mode is opt-in via
 * GPTQUEUE_DAEMON_URL and is resolved BEFORE startStdioServer runs so that
 * mode never constructs a RedisClient (design D3: Redis stays behind the
 * daemon). An invalid switch is a loud startup failure, never a fallback.
 *
 * `registerAdapterTools` needs a local RedisClient, so it applies to direct mode
 * only. In daemon mode those tools are deliberately omitted (logged once), since
 * serving them would need a Redis connection in the thin client.
 */
export async function startFromEnv(registerAdapterTools?: AdapterToolRegistrar): Promise<void> {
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
    // A malformed REDIS_URL is a loud startup failure: ioredis would otherwise
    // silently connect to localhost:6379 (core/redis-url.ts).
    const redisUrl = checkResolvedRedisUrl(undefined, process.env, "redis://127.0.0.1:6379");
    if (!redisUrl.ok) {
      process.stderr.write(`${JSON.stringify({ event: "redis_url_invalid", message: redisUrl.reason })}\n`);
      process.exit(1);
    }
    await startStdioServer(registerAdapterTools);
    return;
  }
  if (registerAdapterTools) {
    logDaemonEvent("adapter_tools_omitted", { reason: "adapter tools need a local Redis connection; daemon mode has none" });
  }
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
