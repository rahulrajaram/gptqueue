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
import { Redis } from "ioredis";
import { parseRedisSocketUrl } from "./redis-socket-url.js";

export type RedisUrlCheck = Readonly<{ ok: true; url: string }> | Readonly<{ ok: false; reason: string }>;

/** Where a URL connects: a TCP host and port, or a socket path, plus the database. */
export type RedisTarget = Readonly<{ host: string | null; port: number | null; path: string | null; db: number }>;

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
const DEFAULT_PORT = 6379;

export type Parsed = Readonly<{ ok: true; target: RedisTarget }> | Readonly<{ ok: false; reason: string }>;
const target = (value: RedisTarget): Parsed => Object.freeze({ ok: true, target: Object.freeze(value) });
const refused = (reason: string): Parsed => Object.freeze({ ok: false, reason });
const ok = (url: string): RedisUrlCheck => Object.freeze({ ok: true, url });
const bad = (reason: string): RedisUrlCheck => Object.freeze({ ok: false, reason });

const parseSocket = (socketPart: string): Parsed => {
  try {
    const socket = parseRedisSocketUrl(socketPart);
    return socket ? target({ host: null, port: null, path: socket.path, db: socket.db }) : refused("a unix socket URL needs an absolute socket path");
  } catch (error) {
    return refused((error as Error).message);
  }
};

const decodes = (value: string): boolean => {
  try {
    decodeURIComponent(value);
    return true;
  } catch {
    return false;
  }
};

const parseTcp = (url: string): Parsed => {
  if (!TCP_SCHEME.test(url)) return refused("no host after the scheme");
  let parsed: URL;
  try {
    parsed = new URL(url);
  } catch {
    return refused("not a parseable URL (check the host and that the port is a number from 1 to 65535)");
  }
  if (!parsed.hostname) return refused("no host after the scheme");
  if (parsed.hostname.includes("%")) return refused("the host contains percent-encoding, which ioredis does not decode the same way");
  // WHATWG URL keeps userinfo escapes as written; ioredis's url.parse decodes them and throws on a bad one.
  if (!decodes(parsed.username) || !decodes(parsed.password)) return refused("the username or password has a malformed percent-escape (encode a literal % as %25)");
  if (parsed.port === "0") return refused("port 0 is not a Redis port");
  if (!/^(?:\/(?:[0-9]+)?)?$/u.test(parsed.pathname)) return refused("the database must be a number, as in redis://host:6379/0");
  const overriding = [...parsed.searchParams.keys()].find((key) => TARGET_QUERY_KEYS.has(key.toLowerCase()));
  if (overriding !== undefined) return refused(`the query option "${overriding}" would override the host, port or socket`);
  const pathDb = parsed.pathname.length > 1 ? parsed.pathname.slice(1) : null;
  const queryDb = parsed.searchParams.get("db");
  if (pathDb === null && queryDb !== null && !/^[0-9]+$/u.test(queryDb)) return refused("the db query option must be a number");
  return target({
    host: parsed.hostname.replace(/^\[(.*)\]$/u, "$1").toLowerCase(),
    port: parsed.port === "" ? DEFAULT_PORT : Number(parsed.port),
    path: null,
    db: Number(pathDb ?? queryDb ?? 0),
  });
};

/** The target this module reads from the spelling, or why it refuses it. Pure. */
export const parseRedisTarget = (value: unknown): Parsed => {
  if (typeof value !== "string" || value.length === 0) return refused("the value is empty");
  if (/\s/u.test(value) || [...value].some((ch) => ch.charCodeAt(0) < 0x20 || ch.charCodeAt(0) === 0x7f)) return refused("the value contains whitespace or control characters");
  if (value.startsWith("/")) return parseSocket(value);
  if (UNIX_SCHEME.test(value)) return parseSocket(value.slice("unix://".length));
  if (/^rediss?:/iu.test(value)) return parseTcp(value);
  return refused("unsupported scheme");
};

/**
 * The target ioredis itself resolves `url` to, read from a lazyConnect client
 * that is discarded unconnected: no socket is opened.
 */
export const ioredisTarget = (url: string): RedisTarget => {
  const client = new Redis(url, { lazyConnect: true });
  try {
    const { host, port, path, db } = client.options;
    return Object.freeze(path
      ? { host: null, port: null, path, db: Number(db ?? 0) }
      : { host: String(host).toLowerCase(), port: Number(port), path: null, db: Number(db ?? 0) });
  } finally {
    client.disconnect();
  }
};

const sameTarget = (a: RedisTarget, b: RedisTarget): boolean =>
  a.host === b.host && a.port === b.port && a.path === b.path && a.db === b.db;

const describeTarget = (t: RedisTarget): string =>
  `${t.path ?? `${t.host?.includes(":") ? `[${t.host}]` : t.host}:${t.port}`} db ${t.db}`;

/**
 * Check a Redis URL; never throws. An accepted spelling must also resolve to
 * the same host, port, socket and database under ioredis's own parser, so a
 * spelling the two read differently is refused rather than trusted.
 */
export const checkRedisUrl = (value: unknown): RedisUrlCheck => {
  const parsed = parseRedisTarget(value);
  if (!parsed.ok) return bad(parsed.reason);
  let actual: RedisTarget;
  try {
    actual = ioredisTarget(value as string);
  } catch {
    // Fixed wording: ioredis's own error text may echo the value.
    return bad("ioredis cannot parse it");
  }
  if (sameTarget(parsed.target, actual)) return ok(value as string);
  // With any `@`, either parser's host may be text the redaction treats as
  // userinfo, so naming the targets could echo a credential.
  return (value as string).includes("@")
    ? bad("ioredis would connect to a different host, port, socket or database than the URL names")
    : bad(`ioredis would connect to ${describeTarget(actual)}, not ${describeTarget(parsed.target)}`);
};

// Query values worth showing in an error; every other value may be a credential
// (ioredis copies any query option, e.g. password=, into its connection options).
const SHOWN_QUERY_KEYS = new Set(["db", "family"]);

const redactQuery = (value: string): string => {
  const hash = value.indexOf("#");
  const body = hash === -1 ? value : value.slice(0, hash);
  const fragment = hash === -1 ? "" : "#***";
  const mark = body.indexOf("?");
  if (mark === -1) return body + fragment;
  const pairs = body.slice(mark + 1).split("&").map((pair) => {
    const eq = pair.indexOf("=");
    if (eq === -1) return pair;
    const key = pair.slice(0, eq);
    return SHOWN_QUERY_KEYS.has(key.toLowerCase()) && /^[0-9]+$/u.test(pair.slice(eq + 1)) ? pair : `${key}=***`;
  });
  return `${body.slice(0, mark + 1)}${pairs.join("&")}${fragment}`;
};

// Any `scheme://` (or a redis/unix scheme with fewer slashes) precedes the authority.
const AUTHORITY_PREFIX = /^(?:[a-z][a-z0-9+.-]*:\/\/|(?:rediss?|unix):\/{0,2})/iu;
// A host (or bracketed IPv6 literal) with an optional port of at most five digits, or nothing.
const PLAIN_AUTHORITY = /^(?:(?:\[[^\]]*\]|[^:\[\]]+)(?::[0-9]{1,5})?)?$/u;

/** Whether an `@`-free value's authority is only a host and port, so showing it cannot echo a password. */
const plainAuthority = (value: string): boolean => {
  const rest = value.slice(AUTHORITY_PREFIX.exec(value)?.[0].length ?? 0);
  const stop = rest.search(/[/?#]/u);
  return PLAIN_AUTHORITY.test(stop === -1 ? rest : rest.slice(0, stop));
};

/**
 * The value with any credentials replaced by `***`, for error messages and
 * logs. Everything between the scheme and the last `@` before any `?` or `#`
 * is treated as userinfo (a password may itself contain `@`, `/` or `:`), so no
 * part of it survives. Only numeric db and family query values remain
 * visible, and fragments are masked.
 *
 * An `@` anywhere after the first `?` or `#` is ambiguous: it may end a
 * password that itself contains a raw `?` or `#` (redis://u:pw?x@host), so
 * neither the text before nor after that mark can be shown. Such a value is
 * reduced to its scheme plus `***`. Only a redis, rediss or unix scheme is
 * kept, so a scheme-less `user:pw@host` never shows `user:`.
 *
 * Without any `@`, an authority whose text after `:` is not a plain port
 * (redis://:pw, redis://user:pw, redis://user:) may be a credential whose `@`
 * and host were left off, and the password may run on past a `/`, `?` or `#`.
 * Such a value is reduced to its scheme plus `***` too; host:port stays shown.
 */
export const redactRedisUrl = (value: string): string => {
  const scheme = /^(?:rediss?|unix):\/{0,2}/iu.exec(value)?.[0] ?? "";
  const end = value.search(/[?#]/u);
  if (end !== -1 && value.includes("@", end)) return `${scheme}***`;
  const body = end === -1 ? value : value.slice(0, end);
  const prefix = AUTHORITY_PREFIX.exec(body)?.[0];
  if (prefix !== undefined && body.slice(prefix.length).startsWith("/")) return `${scheme}***`;
  if (value.startsWith("/")) {
    if (body.includes("//") || body.includes(":") || /^\/[^/]*@/u.test(body)) return "***";
    return redactQuery(value);
  }
  const at = body.lastIndexOf("@");
  if (at !== -1 && body.slice(prefix?.length ?? 0, at).includes("/")) return scheme + "***";
  const target = body.slice(at === -1 ? (prefix?.length ?? 0) : at + 1);
  // An @ in a malformed path can precede more userinfo. Only display a
  // recognizable endpoint after it, never arbitrary rejected text.
  if (at !== -1 && target !== "" && !/^(?:[a-z0-9._-]+|\[[0-9a-f:.]+\])(?::[0-9]{1,5})?(?:\/[0-9]*)?$/iu.test(target)) {
    return scheme + "***";
  }
  const slash = scheme.endsWith(":/") && at === -1 ? 0 : target.indexOf("/");
  if (slash !== -1 && target.includes(":", slash)) return `${scheme}***`;
  if (at === -1) return plainAuthority(value) ? redactQuery(value) : `${scheme}***`;
  return `${scheme}***${redactQuery(value.slice(at))}`;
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
