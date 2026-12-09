/**
 * Command-line parsing for the gptqueue HTTP transport (`gptqueue-http`).
 *
 * Kept in its own module, free of process access and side effects, so the
 * server script in ./http.ts can answer `--help`, `-h` and `--version` and
 * reject bad arguments BEFORE it reads any environment variable, creates a
 * Redis client or binds a listener — and so the parser can be unit-tested
 * without importing a module that starts a server on load.
 */

export const DEFAULT_PORT = 3001;

export const HTTP_USAGE = `usage: gptqueue-http [--port <port>]

Starts the gptqueue MCP server over Streamable HTTP.

Options:
  --port <port>   TCP port to bind; falls back to GPTQ_HTTP_PORT, then ${DEFAULT_PORT}. 0 = OS-assigned
  -h, --help      print this usage and exit
  --version       print the gptqueue version and exit

-h/--help and --version are recognised anywhere on the command line, including
immediately after --port: \`gptqueue-http --port --help\` prints this usage
instead of reading \`--help\` as a port. When both are given, help wins over
version regardless of order (\`--version --help\` prints help).

Environment:
  GPTQUEUE_HOST               bind host (default: 127.0.0.1; a non-loopback host requires GPTQUEUE_HTTP_TOKEN)
  GPTQ_HTTP_PORT              port when --port is not given (or its value is empty or non-numeric)
  GPTQUEUE_HTTP_TOKEN         shared Bearer token required on /mcp when set
  GPTQUEUE_HTTP_SOCKET        listen on this Unix-domain socket path instead of TCP
  GPTQUEUE_HTTP_IDLE_TIMEOUT_MS   close idle sessions after this many ms (default: 3600000; 0 disables)
  GPTQUEUE_HTTP_MAX_SESSIONS  maximum concurrent MCP sessions (default: 256)
`;

export type ParsedHttpArgs =
  | Readonly<{ kind: "run"; port: number }>
  | Readonly<{ kind: "help" }>
  | Readonly<{ kind: "version" }>;

/**
 * Port from GPTQ_HTTP_PORT exactly as the server has always read it
 * (`parseInt(env || "3001", 10)`): a numeric prefix is honored, a purely
 * non-numeric value yields NaN (which `listen` then rejects, as before). Blank or
 * unset means the default. Deliberately NOT tightened here: this module's only
 * behavioral change is adding --help / -h / --version.
 */
function portFromEnv(envPort: string | undefined): number {
  return parseInt(envPort || String(DEFAULT_PORT), 10);
}

/**
 * Pure argv parser.
 *
 * Help and version are resolved FIRST, over the whole argv, before any `--port`
 * value is consumed. That is what makes `--port --help` print help instead of
 * treating `--help` as a port and silently starting the server, and it makes the
 * outcome independent of where the flag sits. Priority is help over version,
 * regardless of order (see HTTP_USAGE).
 *
 * `--port` keeps the exact semantics it has always had: only the FIRST
 * literal `--port` token is consulted (as `indexOf("--port")` did) and its
 * value is read with `parseInt(_, 10)`. A missing, empty or non-numeric value
 * falls back to GPTQ_HTTP_PORT (or the default). An explicit `0` asks the OS
 * for a free port. The `--port=N` form has never been supported and is
 * ignored, as before.
 *
 * Every argument that is not `--port` is IGNORED exactly as it always was
 * (operator ruling 2026-12-05: this change is limited to help/version, and
 * argument handling is otherwise untouched). An unrecognized argument
 * therefore still starts the server on the resolved port; it is NOT an error.
 */
export function parseHttpArgs(
  argv: readonly string[],
  envPort: string | undefined
): ParsedHttpArgs {
  // Help wins over version; both win over everything else, in any position.
  if (argv.some((arg) => arg === "-h" || arg === "--help")) {
    return Object.freeze({ kind: "help" });
  }
  if (argv.some((arg) => arg === "--version")) {
    return Object.freeze({ kind: "version" });
  }

  let port: number | undefined;
  // `indexOf("--port")` considered only the FIRST --port token; later ones were
  // never consulted, even when the first yielded no port. Mirror that exactly.
  let sawPort = false;
  for (let i = 0; i < argv.length; i += 1) {
    const arg = argv[i] ?? "";
    if (arg === "--port") {
      const value = argv[i + 1];
      i += 1;
      if (!sawPort) {
        sawPort = true;
        if (value) {
          const p = parseInt(value, 10);
          if (!isNaN(p)) port = p;
        }
      }
    }
    // Any other argument is ignored, as it always has been.
  }
  return Object.freeze({ kind: "run", port: port ?? portFromEnv(envPort) });
}
