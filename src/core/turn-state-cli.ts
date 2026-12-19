/**
 * External observer reports for the watchdog (core/turn-state.ts). Three modes:
 *
 *   gptqueue-turn-state --name AGENT --state idle|running --runtime pi|codex|claude --source LABEL --ttl SECONDS [--since ISO]
 *   gptqueue-turn-state --name AGENT --busy-until ISO --source LABEL [--reason TEXT]
 *   gptqueue-turn-state --name AGENT --clear-busy --source LABEL
 *   (each accepts [--redis-url URL])
 *
 * --state writes an EXTERNAL turn-state record for an agent whose runtime has
 * no turn hooks, so the watchdog's single "dormant with work" rule covers it:
 * - it is the same per-name record hooks write, marked `source: "external"`;
 * - it never replaces a hook record (exit 3, `refused`); a later hook report
 *   always replaces it (hooks from releases with this change; older hooks can
 *   drop a report timed before the observer's last write, so point observers
 *   only at agents without hooks);
 * - it expires after --ttl seconds (60..86400) unless refreshed;
 * - --since is when the phase began (default now; never in the future); a
 *   repeated report of the same phase keeps the original since.
 *
 * --busy-until marks an agent as working through a headless worker until the
 * given time (at most 24 h ahead). While it lives, the watchdog does not count
 * the agent's claims or supervisor assignments as dormancy (an unclaimed inbox
 * task still counts). It is a separate key and never touches turn state.
 * --clear-busy removes the marker, only if the same --source set it; --busy-until
 * likewise refuses (exit 3, not_owner) to replace another source's live marker.
 *
 * Prints one JSON line. Exit codes: 0 written or cleared, 3 refused (a hook
 * record holds the name, or another observer owns the busy marker), 4 stale,
 * 2 usage, 1 Redis unavailable.
 */
import { Redis } from "ioredis";
import { parseArgs } from "node:util";
import { checkResolvedRedisUrl } from "./redis-url.js";
import {
  BUSY_MAX_SECONDS, BUSY_REASON_MAX, EXTERNAL_LABEL, EXTERNAL_TTL_RANGE_SECONDS, TurnStateStore, type TurnPhase, type TurnRuntime,
} from "./turn-state.js";
import { RESERVED_NAMES } from "./watchdog-dormant.js";

const USAGE = [
  "usage: gptqueue-turn-state --name AGENT --state idle|running --runtime pi|codex|claude --source LABEL --ttl SECONDS [--since ISO] [--redis-url URL]",
  "       gptqueue-turn-state --name AGENT --busy-until ISO --source LABEL [--reason TEXT] [--redis-url URL]",
  "       gptqueue-turn-state --name AGENT --clear-busy --source LABEL [--redis-url URL]",
].join("\n");

/** A mailbox name: 1-128 characters, no whitespace or control/format characters, not reserved. */
const NAME = /^[^\s\p{C}]{1,128}$/u;
const ISO = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}(:\d{2}(\.\d{1,9})?)?(Z|[+-]\d{2}:\d{2})$/u;
const SECONDS = /^\d{1,5}$/u;

export type TurnStateCommand =
  | Readonly<{ mode: "state"; name: string; label: string; redisUrl: string; phase: TurnPhase; runtime: TurnRuntime; ttlSeconds: number; since: string | null }>
  | Readonly<{ mode: "busy"; name: string; label: string; redisUrl: string; until: string; reason: string }>
  | Readonly<{ mode: "clear"; name: string; label: string; redisUrl: string }>;

type Parse = Readonly<{ ok: true; command: TurnStateCommand }> | Readonly<{ ok: false; reason: string }>;
const fail = (reason: string): Parse => ({ ok: false, reason });
const iso = (s: string): string => new Date(Date.parse(s)).toISOString();

/** Pure: parse and validate the arguments into one command. */
export const parseTurnStateArgs = (argv: readonly string[], env: NodeJS.ProcessEnv): Parse => {
  let values: Record<string, string | boolean | undefined>;
  try {
    const parsed = parseArgs({
      args: [...argv], strict: true, allowPositionals: false, tokens: true,
      options: {
        name: { type: "string" }, state: { type: "string" }, runtime: { type: "string" }, source: { type: "string" }, ttl: { type: "string" },
        since: { type: "string" }, "busy-until": { type: "string" }, reason: { type: "string" }, "clear-busy": { type: "boolean" }, "redis-url": { type: "string" },
      },
    });
    if (parsed.tokens.some((token) => token.kind === "option" && token.name === "redis-url" && token.value === "")) {
      return fail("--redis-url needs a non-empty value");
    }
    values = parsed.values;
  } catch (error) {
    return fail(error instanceof Error ? error.message : String(error));
  }
  const str = (k: string): string | undefined => (typeof values[k] === "string" ? (values[k] as string) : undefined);
  const name = str("name");
  const label = str("source");
  if (name === undefined || !NAME.test(name) || RESERVED_NAMES.has(name)) return fail("--name must be a mailbox name (1-128 characters, no whitespace, not reserved)");
  if (label === undefined || !EXTERNAL_LABEL.test(label)) return fail("--source must be a lowercase label (letters, digits, '-'; up to 32)");
  const resolvedUrl = checkResolvedRedisUrl(str("redis-url"), env, "redis://127.0.0.1:6379");
  if (!resolvedUrl.ok) return fail(resolvedUrl.reason);
  const redisUrl = resolvedUrl.url;
  const modes = [str("state") !== undefined, str("busy-until") !== undefined, values["clear-busy"] === true].filter(Boolean).length;
  if (modes !== 1) return fail("pass exactly one of --state, --busy-until or --clear-busy");

  if (values["clear-busy"] === true) {
    if (["runtime", "ttl", "since", "reason"].some((k) => values[k] !== undefined)) return fail("--clear-busy takes only --name, --source and --redis-url");
    return { ok: true, command: { mode: "clear", name, label, redisUrl } };
  }
  const busyUntil = str("busy-until");
  if (busyUntil !== undefined) {
    if (["runtime", "ttl", "since"].some((k) => values[k] !== undefined)) return fail("--busy-until takes only --name, --source, --reason and --redis-url");
    if (!ISO.test(busyUntil) || Number.isNaN(Date.parse(busyUntil))) return fail("--busy-until must be an ISO-8601 time with a zone");
    const reason = str("reason") ?? "";
    if (reason.length > BUSY_REASON_MAX) return fail(`--reason is at most ${BUSY_REASON_MAX} characters`);
    return { ok: true, command: { mode: "busy", name, label, redisUrl, until: iso(busyUntil), reason } };
  }
  const state = str("state");
  const runtime = str("runtime");
  const ttl = str("ttl");
  const since = str("since");
  if (values.reason !== undefined) return fail("--reason goes with --busy-until");
  if (state !== "idle" && state !== "running") return fail("--state must be idle or running");
  if (runtime !== "pi" && runtime !== "codex" && runtime !== "claude") return fail("--runtime must be pi, codex or claude");
  const ttlSeconds = ttl !== undefined && SECONDS.test(ttl) ? Number(ttl) : Number.NaN;
  if (!(ttlSeconds >= EXTERNAL_TTL_RANGE_SECONDS.min && ttlSeconds <= EXTERNAL_TTL_RANGE_SECONDS.max)) {
    return fail(`--ttl must be whole seconds from ${EXTERNAL_TTL_RANGE_SECONDS.min} to ${EXTERNAL_TTL_RANGE_SECONDS.max}`);
  }
  if (since !== undefined && (!ISO.test(since) || Number.isNaN(Date.parse(since)))) return fail("--since must be an ISO-8601 time with a zone");
  return { ok: true, command: { mode: "state", name, label, redisUrl, phase: state, runtime, ttlSeconds, since: since === undefined ? null : iso(since) } };
};

const STATE_EXIT = { changed: 0, refreshed: 0, refused: 3, stale: 4, invalid: 2 } as const;

/** Run one parsed command against Redis; returns the exit code and the JSON line. */
export const runTurnStateCommand = async (command: TurnStateCommand, redis: Redis, now: Date): Promise<Readonly<{ exitCode: number; output: Record<string, unknown> }>> => {
  const store = new TurnStateStore(redis);
  switch (command.mode) {
    case "state": {
      // A future --since would start a phase after its observation; clamp it to now.
      const since = command.since === null || Date.parse(command.since) > now.getTime() ? now.toISOString() : command.since;
      const decided = await store.report(command.name, {
        phase: command.phase, at: since, runtime: command.runtime, session_id: `external:${command.label}`,
        external: { label: command.label, ttlSeconds: command.ttlSeconds },
      }, now.toISOString());
      return { exitCode: STATE_EXIT[decided.kind], output: { result: decided.kind, ...("state" in decided ? { state: decided.state } : {}) } };
    }
    case "busy": {
      const seconds = (Date.parse(command.until) - now.getTime()) / 1000;
      if (seconds <= 0 || seconds > BUSY_MAX_SECONDS) return { exitCode: 2, output: { result: "invalid", reason: `--busy-until must be after now and at most ${BUSY_MAX_SECONDS} s ahead` } };
      const marker = { until: command.until, source_label: command.label, reason: command.reason, set_at: now.toISOString() };
      const set = await store.setBusy(command.name, marker, now);
      return set === "set" ? { exitCode: 0, output: { result: "busy", marker } } : { exitCode: 3, output: { result: "not_owner" } };
    }
    case "clear": {
      const cleared = await store.clearBusy(command.name, command.label);
      return { exitCode: cleared === "not_owner" ? 3 : 0, output: { result: cleared } };
    }
    default: {
      const unreachable: never = command;
      throw new Error(`Unhandled command ${JSON.stringify(unreachable)}`);
    }
  }
};

const main = async (): Promise<void> => {
  const parsed = parseTurnStateArgs(process.argv.slice(2), process.env);
  if (!parsed.ok) {
    console.error(`${USAGE}\nerror: ${parsed.reason}`);
    process.exitCode = 2;
    return;
  }
  const redis = new Redis(parsed.command.redisUrl, { lazyConnect: true, maxRetriesPerRequest: 1, enableOfflineQueue: false, connectTimeout: 3000, commandTimeout: 3000, retryStrategy: () => null });
  redis.on("error", () => undefined);
  try {
    await redis.connect();
    const { exitCode, output } = await runTurnStateCommand(parsed.command, redis, new Date());
    console.log(JSON.stringify(output));
    process.exitCode = exitCode;
  } catch (error) {
    console.log(JSON.stringify({ result: "redis_unavailable", reason: error instanceof Error ? error.message : String(error) }));
    process.exitCode = 1;
  } finally {
    redis.disconnect();
  }
};

// Run only as the entry point, so tests can import the parser.
if (process.argv[1] !== undefined && /gptqueue-turn-state(\.js)?$/u.test(process.argv[1])) await main();
