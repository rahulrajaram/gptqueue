/**
 * The one Redis URL check every entry point runs before handing a URL to
 * ioredis.
 *
 * ioredis never rejects a connection string: it parses with the legacy
 * `url.parse` and fills anything it cannot read from its defaults. `redis://`,
 * `redis://:pw@` and `""` all connect to localhost:6379, `redis://host:notaport`
 * to host:6379, `redis:/x` to a host named "redis", and a `?path=` / `?host=`
 * query silently replaces the target. A typo therefore lands on whatever Redis
 * happens to be on the default port. This module refuses those spellings.
 *
 * Accepted forms (everything that already resolved to the intended target):
 *   - `redis://[user[:password]@]host[:port][/db][?options]` and `rediss://...`
 *     (scheme case-insensitive, IPv6 hosts in brackets, db a decimal number);
 *   - the unix-socket form `/abs/path.sock[?db=N]` (see redis-socket-url.ts);
 *   - `unix:///abs/path.sock[?db=N]`, which ioredis resolves to the same socket.
 * Query options may not name `host`, `port` or `path` on a TCP URL,
 * since ioredis would let them override the visible target.
 */
import { parseRedisSocketUrl } from "./redis-socket-url.js";

export type RedisUrlCheck = Readonly<{ ok: true; url: string }> | Readonly<{ ok: false; reason: string }>;

export const REDIS_URL_EXPECTED =
  "expected redis://host[:port][/db], rediss://host[:port][/db], or an absolute socket path such as /run/redis/redis.sock[?db=N]";

/** Raised by requireRedisUrl; `code` lets entry points recognise it. */
export class InvalidRedisUrlError extends Error {
  readonly code = "INVALID_REDIS_URL";
  constructor(message: string) {
    super(message);
    this.name = "InvalidRedisUrlError";
  }
}

const TCP_SCHEME = /^rediss?:\/\/[^/?#]/iu;
const UNIX_SCHEME = /^unix:\/\//iu;
// `db` is harmless: a database in the path wins over it, and without one it is the database.
const TARGET_QUERY_KEYS = new Set(["host", "port", "path"]);

const ok = (url: string): RedisUrlCheck => Object.freeze({ ok: true, url });
const bad = (reason: string): RedisUrlCheck => Object.freeze({ ok: false, reason });

const checkSocket = (url: string, socketPart: string): RedisUrlCheck => {
  try {
    return parseRedisSocketUrl(socketPart) ? ok(url) : bad("a unix socket URL needs an absolute socket path");
  } catch (error) {
    return bad((error as Error).message);
  }
};

const checkTcp = (url: string): RedisUrlCheck => {
  if (!TCP_SCHEME.test(url)) return bad("no host after the scheme");
  let parsed: URL;
  try {
    parsed = new URL(url);
  } catch {
    return bad("not a parseable URL (check the host and that the port is a number from 1 to 65535)");
  }
  if (!parsed.hostname) return bad("no host after the scheme");
  if (parsed.port === "0") return bad("port 0 is not a Redis port");
  if (!/^(?:\/(?:[0-9]+)?)?$/u.test(parsed.pathname)) return bad("the database must be a number, as in redis://host:6379/0");
  const overriding = [...parsed.searchParams.keys()].find((key) => TARGET_QUERY_KEYS.has(key.toLowerCase()));
  if (overriding !== undefined) return bad(`the query option "${overriding}" would override the host, port or socket`);
  return ok(url);
};

/** Pure check; never throws. */
export const checkRedisUrl = (value: unknown): RedisUrlCheck => {
  if (typeof value !== "string" || value.length === 0) return bad("the value is empty");
  if (/\s/u.test(value) || [...value].some((ch) => ch.charCodeAt(0) < 0x20 || ch.charCodeAt(0) === 0x7f)) return bad("the value contains whitespace or control characters");
  if (value.startsWith("/")) return checkSocket(value, value);
  if (UNIX_SCHEME.test(value)) return checkSocket(value, value.slice("unix://".length));
  if (/^rediss?:/iu.test(value)) return checkTcp(value);
  return bad("unsupported scheme");
};

/**
 * The value with any credentials replaced by `***`, for error messages and
 * logs. Everything between the scheme and the last `@` is treated as userinfo
 * (a password may itself contain `@`, `/` or `:`), so no part of it survives.
 */
export const redactRedisUrl = (value: string): string => {
  if (value.startsWith("/")) return value;
  const at = value.lastIndexOf("@");
  if (at === -1) return value;
  const scheme = /^[A-Za-z][A-Za-z0-9+.-]*:\/{0,2}/u.exec(value)?.[0] ?? "";
  return `${scheme}***${value.slice(at)}`;
};

/** The error message for a refused value: names the source and the redacted value. */
export const invalidRedisUrlMessage = (value: unknown, reason: string, source: string): string =>
  `Invalid Redis URL from ${source}: ${JSON.stringify(typeof value === "string" ? redactRedisUrl(value) : String(value))} (${reason}; ${REDIS_URL_EXPECTED})`;

/**
 * Return `value` unchanged when it names a Redis endpoint explicitly; throw
 * InvalidRedisUrlError otherwise. `source` names where the value came from
 * (e.g. "REDIS_URL" or "--redis-url") so the operator can find it.
 */
export const requireRedisUrl = (value: unknown, source = "Redis URL"): string => {
  const checked = checkRedisUrl(value);
  if (checked.ok) return checked.url;
  throw new InvalidRedisUrlError(invalidRedisUrlMessage(value, checked.reason, source));
};

/**
 * Resolve the URL an entry point should use, the way every entry point already
 * did: an explicit value, else a non-empty `REDIS_URL`, else `fallback`. Then
 * validate it; a refusal's `reason` is the full operator-facing message,
 * naming whichever source supplied the value. Never throws.
 */
export const checkResolvedRedisUrl = (
  explicit: string | null | undefined,
  env: NodeJS.ProcessEnv,
  fallback: string,
  explicitSource = "--redis-url",
): RedisUrlCheck => {
  const [value, source] = explicit !== undefined && explicit !== null && explicit !== ""
    ? [explicit, explicitSource]
    : env.REDIS_URL ? [env.REDIS_URL, "REDIS_URL"] : [fallback, "the built-in default"];
  const checked = checkRedisUrl(value);
  return checked.ok ? checked : bad(invalidRedisUrlMessage(value, checked.reason, source));
};

/** checkResolvedRedisUrl that returns the URL or throws InvalidRedisUrlError. */
export const resolveRedisUrl = (
  explicit: string | null | undefined,
  env: NodeJS.ProcessEnv,
  fallback: string,
  explicitSource = "--redis-url",
): string => {
  const checked = checkResolvedRedisUrl(explicit, env, fallback, explicitSource);
  if (checked.ok) return checked.url;
  throw new InvalidRedisUrlError(checked.reason);
};
