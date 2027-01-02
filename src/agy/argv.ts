/**
 * Pure CLI argv classification, `/proc` ancestor discovery, loopback Language
 * Server validation, and mailbox naming rules for Antigravity CLI (`agy`).
 */
import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import { accessSync, constants, readFileSync } from "node:fs";
import { homedir, tmpdir } from "node:os";
import { basename, join, resolve } from "node:path";
import { sanitizeBase } from "../claude/agent-name.js";
import { RECORD_AGENT, ancestry, readProcess, type ProcessInfo } from "../claude/session-record.js";
import { SYSTEM_SENDER } from "../core/keys.js";
import { AGENT_NAME_PATTERN } from "../core/session-store.js";

const PRINT_FLAGS: ReadonlySet<string> = new Set(["p", "print", "prompt"]);
const VALUE_FLAGS: ReadonlySet<string> = new Set([
  "add-dir",
  "agent",
  "conversation",
  "effort",
  "i",
  "input-format",
  "json-schema",
  "log-file",
  "mode",
  "model",
  "output-format",
  "p",
  "print",
  "print-timeout",
  "project",
  "prompt",
  "prompt-interactive",
  "r",
  "resume",
  "settings",
]);
const AGY_BIN_NAMES: ReadonlySet<string> = new Set(["agy", "antigravity-cli"]);

export type AgyArgvClassification = Readonly<{
  isAgy: boolean;
  headless: boolean;
  nonChatSubcommand: boolean;
  sharedServer?: true;
}>;

export type PinnedProcess = Readonly<{
  pid: number;
  startTicks: string;
  sharedServer?: true;
}>;

export type ValidationResult<T> =
  | Readonly<{ ok: true; value: T }>
  | Readonly<{ ok: false; error: string }>;

/** Parse one NUL-separated `/proc/<pid>/cmdline` buffer into argv tokens. */
export const parseCmdlineBytes = (raw: string | Buffer | null | undefined): readonly string[] => {
  if (!raw) return Object.freeze([]);
  const text = typeof raw === "string" ? raw : raw.toString("utf8");
  const parts = text.split("\0");
  if (parts.length > 0 && parts[parts.length - 1] === "") parts.pop();
  return Object.freeze(parts);
};

/**
 * Classify an `agy` CLI argv using Go's `flag` grammar:
 * - Both `-flag` and `--flag` are equivalent; `=value` may be attached.
 * - Top-level flag scanning stops at `--` or the first non-flag positional
 *   token (subcommand).
 */
export const classifyAgyArgv = (argv: readonly string[]): AgyArgvClassification => {
  if (!Array.isArray(argv) || argv.length === 0) {
    return Object.freeze({ isAgy: false, headless: false, nonChatSubcommand: false });
  }
  const bin = basename(argv[0] ?? "");
  if (!AGY_BIN_NAMES.has(bin)) {
    return Object.freeze({ isAgy: false, headless: false, nonChatSubcommand: false });
  }
  let headless = false;
  let nonChatSubcommand = false;
  for (let i = 1; i < argv.length; i += 1) {
    const token = argv[i] ?? "";
    if (token === "--") break;
    if (!token.startsWith("-") || token === "-") {
      // The long-lived daemon runs conversation hooks itself. Management
      // commands (including "remote-control start") are still non-chat.
      if (!headless && ((token === "remote-control" && argv[i + 1] === "serve") ||
          (token === "server" && argv[i + 1] === "run"))) {
        return Object.freeze({ isAgy: true, headless: false, nonChatSubcommand: false, sharedServer: true });
      }
      nonChatSubcommand = true;
      break;
    }
    const stripped = token.startsWith("--") ? token.slice(2) : token.slice(1);
    const eq = stripped.indexOf("=");
    const flagName = eq >= 0 ? stripped.slice(0, eq) : stripped;
    const hasInlineValue = eq >= 0;
    if (PRINT_FLAGS.has(flagName)) {
      headless = true;
    }
    if (VALUE_FLAGS.has(flagName) && !hasInlineValue) {
      i += 1;
    }
  }
  return Object.freeze({ isAgy: true, headless, nonChatSubcommand });
};

export type CmdlineReader = (pid: number) => readonly string[];

export const defaultReadCmdline: CmdlineReader = (pid: number): readonly string[] => {
  try {
    return parseCmdlineBytes(readFileSync(`/proc/${pid}/cmdline`));
  } catch {
    return Object.freeze([]);
  }
};

/** Inspect up to 8 ancestors starting at `ppid` for the nearest headless/subcommand `agy` CLI. */
export const detectAgyWorkerAncestor = (
  ppid: number = process.ppid,
  readCmdline: CmdlineReader = defaultReadCmdline,
  walkAncestry: (pid: number) => readonly ProcessInfo[] = ancestry,
): boolean => {
  const chain = walkAncestry(ppid).slice(0, 8);
  for (const proc of chain) {
    const classified = classifyAgyArgv(readCmdline(proc.pid));
    if (classified.isAgy) {
      return classified.headless || classified.nonChatSubcommand;
    }
  }
  return false;
};

/**
 * Discover the owning interactive `agy` Language Server process `(pid, startTicks)`.
 * Supports `GPTQ_AGY_LS_PID` for deterministic testing when that PID is readable.
 */
export const findAgyLanguageServerAncestor = (
  startPid: number = process.pid,
  env: NodeJS.ProcessEnv = process.env,
  readCmdline: CmdlineReader = defaultReadCmdline,
  walkAncestry: (pid: number) => readonly ProcessInfo[] = ancestry,
  procReader: (pid: number) => ProcessInfo | null = readProcess,
): PinnedProcess | null => {
  const overrideRaw = env.GPTQ_AGY_LS_PID;
  if (overrideRaw !== undefined && overrideRaw !== "") {
    const overridePid = Number(overrideRaw);
    if (Number.isInteger(overridePid) && overridePid > 1) {
      const info = procReader(overridePid);
      if (info !== null) {
        return Object.freeze({ pid: info.pid, startTicks: info.start });
      }
    }
    return null;
  }
  const chain = walkAncestry(startPid).slice(0, 12);
  for (const proc of chain) {
    const classified = classifyAgyArgv(readCmdline(proc.pid));
    if (!classified.isAgy) continue;
    // A worker nested under a server must never inherit the daemon's pin.
    if (classified.headless || classified.nonChatSubcommand) return null;
    if (classified.sharedServer) {
      return Object.freeze({ pid: proc.pid, startTicks: proc.start, sharedServer: true });
    }
    return Object.freeze({ pid: proc.pid, startTicks: proc.start });
  }
  return null;
};

const LOOPBACK_RE = /^(127\.0\.0\.1|localhost|\[::1\]):(\d{1,5})$/u;

/**
 * Validate `ANTIGRAVITY_LS_ADDRESS` strictly as a loopback `host:port` endpoint
 * (REQ-01) so the CSRF token is never sent to a non-loopback address.
 */
export const validateLoopbackAddress = (raw: string | undefined): ValidationResult<string> => {
  const trimmed = (raw ?? "").trim();
  const match = LOOPBACK_RE.exec(trimmed);
  if (!match) {
    return Object.freeze({
      ok: false,
      error: "ANTIGRAVITY_LS_ADDRESS must be a loopback host:port (127.0.0.1:<port>, localhost:<port>, or [::1]:<port>)",
    });
  }
  const port = Number(match[2]);
  if (!Number.isInteger(port) || port < 1 || port > 65535) {
    return Object.freeze({
      ok: false,
      error: "ANTIGRAVITY_LS_ADDRESS port must be an integer between 1 and 65535",
    });
  }
  return Object.freeze({ ok: true, value: trimmed });
};

/**
 * Validator for user-supplied / TSV-mapped fixed mailbox names.
 * Rejects reserved sender names and the system-generated `gptqueue-shell-` prefix (REQ-18).
 */
export const isValidFixedMailboxName = (name: unknown): name is string =>
  typeof name === "string" &&
  name.length >= 1 &&
  name.length <= 128 &&
  AGENT_NAME_PATTERN.test(name) &&
  RECORD_AGENT.test(name) &&
  name !== "system" &&
  name !== SYSTEM_SENDER &&
  !name.startsWith("gptqueue-shell-");

/** Backwards-compatible alias for fixed mailbox validation. */
export const isValidMailboxName = isValidFixedMailboxName;

/**
 * Validator for system-generated per-conversation fallback names (`gptqueue-shell-agy-...`, REQ-18).
 * Matches `SessionStore.createSession`'s exact `AGENT_NAME_PATTERN`.
 */
export const isValidGeneratedMailboxName = (name: unknown): name is string =>
  typeof name === "string" &&
  name.startsWith("gptqueue-shell-agy-") &&
  name.length <= 128 &&
  AGENT_NAME_PATTERN.test(name) &&
  RECORD_AGENT.test(name);

const defaultGitTop = (dir: string): string => {
  try {
    return (
      execFileSync("git", ["-C", dir, "rev-parse", "--show-toplevel"], {
        stdio: ["ignore", "pipe", "ignore"],
      })
        .toString("utf8")
        .trim() || dir
    );
  } catch {
    return dir;
  }
};

export const deriveDefaultAgyName = (
  dirArg?: string,
  topResolver: (dir: string) => string = defaultGitTop,
): string => {
  const dir = resolve(dirArg || process.cwd());
  const base = sanitizeBase(basename(topResolver(dir)))
    .replace(/^-+|-+$/gu, "")
    .slice(0, 120);
  return `agy-${base || "root"}`;
};

/**
 * Keep canonical conversation UUIDs readable. If normalization would
 * collapse two IDs, derive the suffix from the entire original ID.
 */
export const deriveConversationFallbackName = (
  dirArg: string | undefined,
  conversationId: string,
  topResolver: (dir: string) => string = defaultGitTop,
): string => {
  const dir = resolve(dirArg || process.cwd());
  const base = sanitizeBase(basename(topResolver(dir)))
    .replace(/^-+|-+$/gu, "")
    .slice(0, 48) || "root";
  const convSlug = /^[a-z0-9][a-z0-9-]{0,35}$/u.test(conversationId)
    ? conversationId
    : "id-" + createHash("sha256").update(conversationId).digest("hex").slice(0, 40);
  return `gptqueue-shell-agy-${base}-${convSlug}`.slice(0, 128);
};

export const agyNamesFile = (env: NodeJS.ProcessEnv = process.env): string =>
  env.GPTQ_AGY_NAMES_FILE ||
  join(env.XDG_CONFIG_HOME || join(env.HOME || homedir(), ".config"), "gptqueue", "agy-agent-names.tsv");

export const agyRuntimeDir = (
  env: NodeJS.ProcessEnv = process.env,
  uid: number | string = process.getuid?.() ?? "user",
): string =>
  env.GPTQ_AGY_RUNTIME_DIR ||
  (env.XDG_RUNTIME_DIR
    ? join(env.XDG_RUNTIME_DIR, "gptqueue-agy")
    : join(tmpdir(), `gptqueue-agy-${uid}`));

/**
 * Resolve the executable `agy` CLI binary without ever invoking the stale
 * `~/.gemini/antigravity-cli/bin/agentapi` shim.
 */
export const resolveAgyBinary = (env: NodeJS.ProcessEnv = process.env): string => {
  if (env.GPTQ_AGY_BIN) return env.GPTQ_AGY_BIN;
  const candidate = join(env.HOME || homedir(), ".local", "bin", "agy");
  try {
    accessSync(candidate, constants.X_OK);
    return candidate;
  } catch {
    return "agy";
  }
};
