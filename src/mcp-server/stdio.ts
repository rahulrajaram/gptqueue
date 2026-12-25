import { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import { StdioServerTransport } from "@modelcontextprotocol/sdk/server/stdio.js";
import { RedisClient } from "./redis-client.js";
import { GPTQUEUE_INSTRUCTIONS, registerTools } from "../transports/setup-tools.js";
import { VERSION } from "../version.js";
import { claudeRuntimeContinuity, holdToolCallsUntil, registerClaudeAware, registerUntilFinal, startClaudeSessionRecord } from "../claude/mcp-record.js";
import { isWorkerSession } from "../claude/worker-mode.js";

/**
 * The direct-Redis stdio server.
 *
 * Extracted from the entry point so the daemon switch can decide where Redis
 * lives before any server starts. `registerAdapterTools` lets a runtime-specific
 * entry (the Claude stdio wrapper) add its own tools on the same client.
 */
export async function startStdioServer(registerAdapterTools?: (server: McpServer, client: RedisClient) => void): Promise<void> {
  // Name comes from CLI arg or env var. If neither, starts unregistered.
  // A headless worker session (worker-mode.ts) is not auto-registered from its
  // inherited env: no mailbox, session record or lease; explicit register_agent
  // still works. A name given on the command line is an explicit choice and
  // always registers.
  const workerSession = !process.argv[2] && isWorkerSession(process.env);
  const initialName = process.argv[2] || (workerSession ? null : process.env.GPTQ_AGENT_NAME) || null;

  const redisClient = new RedisClient(null, undefined, {
    claudeDirectory: !isWorkerSession(process.env) && process.env.GPTQ_CLAUDE_SESSION_RECORD === "1"
      ? process.cwd() : undefined,
  });

  const server = new McpServer({
    name: "gptqueue",
    version: VERSION,
  }, { instructions: initialName
    ? `${GPTQUEUE_INSTRUCTIONS}\n\nThis connection registers automatically. Do not call register_agent again.`
    : GPTQUEUE_INSTRUCTIONS });

  registerTools(server, redisClient);
  registerAdapterTools?.(server, redisClient);

  // Under Claude Code, publish the identity this server holds so the session's
  // hooks and inbox watcher use it instead of re-deriving a name (ID-2).
  const claudeRecord = workerSession ? null : startClaudeSessionRecord(redisClient);
  // ID-5: a restarted server for the same Claude session can still answer its pre-restart tasks.
  const continuity = workerSession ? null : claudeRuntimeContinuity();
  if (continuity) redisClient.setRuntimeContinuity(continuity);

  // Auto-register if name provided via CLI arg or env var (backward compat).
  // Under Claude, registration may wait up to a lease TTL for an old-format
  // holder (ID-3), longer than Claude should wait for MCP startup, so it runs in
  // the background: initialize is answered at once and tool calls wait for it.
  // A transient failure (Redis unavailable) is retried with capped backoff on
  // every path (BC-F1), so it never becomes a permanent refusal; a final
  // failure is logged as startup_registration_failed.
  let lastRegistrationError: unknown = null;
  const registration: Promise<unknown> = !initialName
    ? Promise.resolve()
    : registerUntilFinal(
      () => claudeRecord
        ? registerClaudeAware(redisClient, initialName, process.env, undefined, (origin) => claudeRecord.setOrigin(origin))
        : registerClaudeAware(redisClient, initialName),
      (error, delayMs) => {
        lastRegistrationError = error;
        process.stderr.write(`${JSON.stringify({ event: "startup_registration_retry", message: (error as Error).message, delay_ms: delayMs })}\n`);
      });

  // GQ-001: attach the failure handler BEFORE awaiting `registration`. A
  // rejected registration awaited at top level rethrows and fails module
  // evaluation before the next statement can run, so this log — and the clean
  // exit below — were unreachable on the non-Claude path, which instead died
  // as an unhandled crash (the documented background retry never applied).
  registration.catch((error: unknown) => {
    process.stderr.write(`${JSON.stringify({ event: "startup_registration_failed", code: (error as { code?: unknown }).code ?? null, message: (error as Error).message })}\n`);
  });
  if (!claudeRecord) {
    // Fail fast on a final (non-retryable) failure — logged above — as a
    // clean non-zero exit rather than a module-evaluation crash. Transient
    // failures keep retrying above and never reach this branch.
    const failed = await registration.then(() => false, () => true);
    if (failed) {
      await redisClient.shutdown().catch(() => undefined);
      process.exit(1);
    }
  }

  // Graceful shutdown. Besides signals, exit when the client goes away (stdin
  // ends or the MCP connection closes): an orphaned server would otherwise keep
  // refreshing its lease and pin the agent online forever.
  let shuttingDown = false;
  async function shutdown() {
    if (shuttingDown) return;
    shuttingDown = true;
    claudeRecord?.remove();
    // Close (not delete) the session so a restarted or resumed client can take
    // the name back at once instead of waiting for the lease TTL. Bounded: a
    // Redis outage must not block exit.
    if (redisClient.registered) {
      await Promise.race([
        redisClient.closeCurrentSession().catch(() => undefined),
        new Promise<void>((resolve) => setTimeout(resolve, 1_000).unref()),
      ]);
    }
    await redisClient.shutdown();
    process.exit(0);
  }
  process.on("SIGINT", shutdown);
  process.on("SIGTERM", shutdown);
  process.stdin.on("end", shutdown);
  process.stdin.on("close", shutdown);

  // Start
  const transport = new StdioServerTransport();
  await server.connect(transport);
  if (claudeRecord) holdToolCallsUntil(transport, registration, undefined, () => lastRegistrationError);
  server.server.onclose = () => void shutdown();
}
