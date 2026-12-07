import { execFileSync } from "node:child_process";
import { accessSync, constants, realpathSync, statSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { MAX_SOCKET_PATH_BYTES, RUN_DIR_PREFIX, SOCKET_NAME } from "./owned-redis.mjs";

/** Validate Vitest's temp root before global setup or test workers start. */
export function validateTestTempDir(path = process.env.TMPDIR || tmpdir()) {
  let resolved;
  try {
    resolved = realpathSync(path);
    if (!statSync(resolved).isDirectory()) throw new Error("not a directory");
    accessSync(resolved, constants.W_OK | constants.X_OK);
  } catch (error) {
    throw new Error(`Vitest TMPDIR is not a usable directory (${path}): ${error.message}. Set TMPDIR to an existing writable directory outside Git worktrees.`);
  }
  const suffixes = [
    `${RUN_DIR_PREFIX}XXXXXX/${SOCKET_NAME}`,
    // private-redis-env.test.ts starts Redis under a gq-env-XXXXXX fixture.
    `gq-env-XXXXXX/${RUN_DIR_PREFIX}XXXXXX/${SOCKET_NAME}`,
  ];
  const candidates = [path, resolved].flatMap((base) => suffixes.map((suffix) => join(base, suffix)));
  const tooLong = candidates.map((candidate) => ({ candidate, bytes: Buffer.byteLength(candidate) }))
    .filter(({ bytes }) => bytes > MAX_SOCKET_PATH_BYTES)
    .sort((a, b) => b.bytes - a.bytes)[0];
  if (tooLong) {
    throw new Error(`Vitest TMPDIR is too long for a private Redis Unix socket fixture (${tooLong.bytes} bytes; maximum ${MAX_SOCKET_PATH_BYTES}): ${tooLong.candidate}. Set TMPDIR to a shorter existing directory.`);
  }
  let top = "";
  try {
    top = execFileSync("git", ["-C", resolved, "rev-parse", "--show-toplevel"], { encoding: "utf8", stdio: ["ignore", "pipe", "pipe"] }).trim();
  } catch (error) {
    const status = error && typeof error === "object" ? error.status : undefined;
    const code = error && typeof error === "object" ? error.code : undefined;
    const stderr = String((error && typeof error === "object" && error.stderr) || "");
    // Only ONE outcome is a confirmed non-worktree: git ran and said so.
    // "git is missing" and "git failed unexpectedly" are NOT proof of anything,
    // and must not silently accept the directory.
    if (status === 128 && /not a git repository/i.test(stderr)) {
      return resolved;
    }
    if (code === "ENOENT") {
      throw new Error(`Vitest TMPDIR worktree check could not run: the git executable is not available on PATH. Install git, or set TMPDIR to a directory that is outside every Git worktree.`);
    }
    throw new Error(`Vitest TMPDIR worktree check failed unexpectedly (git exit ${status ?? code ?? "?"}): ${stderr.trim() || (error instanceof Error ? error.message : String(error))}`);
  }
  if (top) throw new Error(`Vitest TMPDIR resolves inside a Git worktree (${resolved} -> ${top}). Set TMPDIR to an existing directory outside all Git worktrees.`);
  return resolved;
}
