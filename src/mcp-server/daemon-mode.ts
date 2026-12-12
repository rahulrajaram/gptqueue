/**
 * Daemon-mode selection and loopback-only URL validation.
 *
 * Kept free of process access at call time (env is passed in) so it is
 * unit-testable. The single switch is the GPTQUEUE_DAEMON_URL environment
 * variable (design D4): set means daemon mode, unset or blank means the
 * existing direct-Redis behavior, unchanged.
 */

export const DAEMON_URL_ENV = "GPTQUEUE_DAEMON_URL";

/** Loopback hostnames this slice permits for the daemon hop (S1). */
export const LOOPBACK_HOSTS: ReadonlySet<string> = new Set(["127.0.0.1", "localhost", "::1", "[::1]"]);

export type DaemonMode =
  | Readonly<{ kind: "direct" }>
  | Readonly<{ kind: "daemon"; url: URL }>;

/**
 * Parse the daemon switch.
 *
 * - unset / blank  -> direct mode (the default and the pre-existing behavior)
 * - a valid loopback http(s) URL -> daemon mode
 * - anything else   -> throws with a precise reason, so a misconfiguration is
 *                     loud rather than silently falling back to direct Redis
 *                     (which would contradict an explicit opt-in).
 */
export function daemonModeFromEnv(env: Record<string, string | undefined>): DaemonMode {
  const raw = env[DAEMON_URL_ENV];
  if (raw === undefined || raw.trim() === "") return Object.freeze({ kind: "direct" });
  return Object.freeze({ kind: "daemon", url: resolveDaemonUrl(raw) });
}

/** Validate and normalize a daemon URL. Loopback only; http or https; a path is allowed. */
export function resolveDaemonUrl(raw: string): URL {
  let url: URL;
  try {
    url = new URL(raw);
  } catch {
    throw new Error(
      `Invalid ${DAEMON_URL_ENV} "${raw}": expected an absolute http(s) URL such as http://127.0.0.1:3001/mcp`
    );
  }
  if (url.protocol !== "http:" && url.protocol !== "https:") {
    throw new Error(`Invalid ${DAEMON_URL_ENV} "${raw}": only http: and https: are supported (got "${url.protocol}")`);
  }
  // URL.hostname strips brackets for IPv6; both forms are accepted.
  const host = url.hostname;
  if (!LOOPBACK_HOSTS.has(host) && !LOOPBACK_HOSTS.has(`[${host}]`)) {
    throw new Error(
      `Refusing ${DAEMON_URL_ENV} "${raw}": daemon mode is loopback-only in this release (S1). ` +
        `Use 127.0.0.1, localhost or ::1. Non-loopback daemons are not supported.`
    );
  }
  return url;
}
