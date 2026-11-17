/**
 * `gptqueue-turn-state --name AGENT --state idle|running --runtime pi|codex|claude --source LABEL --ttl SECONDS
 *    [--since ISO] [--redis-url URL]`
 *
 * Writes an EXTERNAL turn-state record for an agent whose runtime has no turn
 * hooks (core/turn-state.ts), so the watchdog's single "dormant with work" rule
 * covers it. Semantics:
 * - the record is the same per-name record hooks write, marked
 *   `source: "external"` with the observer's label;
 * - it never replaces a hook record (exit 3, `refused`); a later hook report
 *   always replaces it;
 * - it expires after `--ttl` seconds (60..86400) unless refreshed, so a stopped
 *   observer leaves no state behind;
 * - `--since` is when the phase began (default now; never in the future). A
 *   repeated report of the same phase keeps the original `since`.
 * Prints one JSON line `{result, state}`. Exit codes: 0 written (changed or
 * refreshed), 3 refused (a hook record holds the name), 4 stale (older than
 * the stored record), 2 usage, 1 Redis unavailable.
 */
import { Redis } from "ioredis";
import { parseArgs } from "node:util";
import { EXTERNAL_LABEL, EXTERNAL_TTL_RANGE_SECONDS, TurnStateStore, type TurnPhase, type TurnRuntime } from "./turn-state.js";

const USAGE = "usage: gptqueue-turn-state --name AGENT --state idle|running --runtime pi|codex|claude --source LABEL --ttl SECONDS [--since ISO] [--redis-url URL]";

export type TurnStateArgs = Readonly<{
  name: string; phase: TurnPhase; runtime: TurnRuntime; label: string; ttlSeconds: number; since: string | null; redisUrl: string;
}>;

/** Pure: parse and validate the arguments. */
export const parseTurnStateArgs = (argv: readonly string[], env: NodeJS.ProcessEnv): Readonly<{ ok: true; args: TurnStateArgs }> | Readonly<{ ok: false; reason: string }> => {
  let values: Record<string, string | undefined>;
  try {
    ({ values } = parseArgs({
      args: [...argv], strict: true, allowPositionals: false,
      options: { name: { type: "string" }, state: { type: "string" }, runtime: { type: "string" }, source: { type: "string" }, ttl: { type: "string" }, since: { type: "string" }, "redis-url": { type: "string" } },
    }) as { values: Record<string, string | undefined> });
  } catch (error) {
    return { ok: false, reason: error instanceof Error ? error.message : String(error) };
  }
  const { name, state, runtime, source, ttl, since } = values;
  if (name === undefined || name.length === 0) return { ok: false, reason: "--name is required" };
  if (state !== "idle" && state !== "running") return { ok: false, reason: "--state must be idle or running" };
  if (runtime !== "pi" && runtime !== "codex" && runtime !== "claude") return { ok: false, reason: "--runtime must be pi, codex or claude" };
  if (source === undefined || !EXTERNAL_LABEL.test(source)) return { ok: false, reason: "--source must be a lowercase label (letters, digits, '-'; up to 32)" };
  const ttlSeconds = ttl === undefined ? Number.NaN : Number(ttl);
  if (!Number.isInteger(ttlSeconds) || ttlSeconds < EXTERNAL_TTL_RANGE_SECONDS.min || ttlSeconds > EXTERNAL_TTL_RANGE_SECONDS.max) {
    return { ok: false, reason: `--ttl must be whole seconds from ${EXTERNAL_TTL_RANGE_SECONDS.min} to ${EXTERNAL_TTL_RANGE_SECONDS.max}` };
  }
  if (since !== undefined && Number.isNaN(Date.parse(since))) return { ok: false, reason: "--since must be an ISO time" };
  return {
    ok: true,
    args: { name, phase: state, runtime, label: source, ttlSeconds, since: since === undefined ? null : new Date(Date.parse(since)).toISOString(), redisUrl: values["redis-url"] ?? env.REDIS_URL ?? "redis://127.0.0.1:6379" },
  };
};

const EXIT = { changed: 0, refreshed: 0, refused: 3, stale: 4, invalid: 2 } as const;

const main = async (): Promise<void> => {
  const parsed = parseTurnStateArgs(process.argv.slice(2), process.env);
  if (!parsed.ok) {
    console.error(`${USAGE}\nerror: ${parsed.reason}`);
    process.exitCode = 2;
    return;
  }
  const { args } = parsed;
  const now = new Date();
  // A future --since would start a phase after its observation; clamp it to now.
  const since = args.since === null || Date.parse(args.since) > now.getTime() ? now.toISOString() : args.since;
  const redis = new Redis(args.redisUrl, { lazyConnect: true, maxRetriesPerRequest: 1, enableOfflineQueue: false, connectTimeout: 3000, commandTimeout: 3000, retryStrategy: () => null });
  redis.on("error", () => undefined);
  try {
    await redis.connect();
    const decided = await new TurnStateStore(redis).report(args.name, {
      phase: args.phase, at: since, runtime: args.runtime, session_id: `external:${args.label}`, external: { label: args.label, ttlSeconds: args.ttlSeconds },
    }, now.toISOString());
    console.log(JSON.stringify({ result: decided.kind, ...("state" in decided ? { state: decided.state } : {}) }));
    process.exitCode = EXIT[decided.kind];
  } catch (error) {
    console.log(JSON.stringify({ result: "redis_unavailable", reason: error instanceof Error ? error.message : String(error) }));
    process.exitCode = 1;
  } finally {
    redis.disconnect();
  }
};

// Run only as the entry point, so tests can import the parser.
if (process.argv[1] !== undefined && /gptqueue-turn-state(\.js)?$/u.test(process.argv[1])) await main();
