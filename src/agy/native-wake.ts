import { spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { readOwnFile } from "../claude/session-record.js";
import { writeSecureAtomic, type AgyConversationRecord } from "./state.js";

// A later hook supersedes a slow Stop even if the Stop's Redis probe finishes last.
export function beginHook(path: string): string | null {
  const token = randomUUID();
  return writeSecureAtomic(path + ".generation", token) ? token : null;
}

export function finishIdle(path: string, token: string, record: Pick<AgyConversationRecord, "session_id">, now = Date.now()) {
  return readOwnFile(path + ".generation") === token &&
    writeSecureAtomic(path, JSON.stringify({ session: record.session_id, at: now, token }));
}

export function idlePermit(path: string, session: string, ttl: number, now = Date.now()): boolean {
  try {
    const value = JSON.parse(readOwnFile(path) ?? "null");
    const age = now - value.at;
    return typeof value.token === "string" && value.token === readOwnFile(path + ".generation") &&
      value.session === session && Number.isSafeInteger(value.at) && age >= 1500 && age < ttl;
  } catch {
    return false;
  }
}

// AGY rejects --server with --print. Give the second native client its own
// disposable PTY. No bytes are ever sent to the user's terminal.
export function launchNativeWake(bin: string, cwd: string, id: string, signal: AbortSignal): Promise<void> {
  const env = { ...process.env };
  for (const key of Object.keys(env)) {
    if (key.startsWith("ANTIGRAVITY_") || key.startsWith("GPTQ_") || key.startsWith("GPTQUEUE_")) delete env[key];
  }
  return new Promise((resolve) => {
    const child = spawn("/usr/bin/script", ["-qec",
      'stty rows 36 cols 120 && exec "$AGY_BIN" --server --conversation "$AGY_ID" --prompt-interactive "$WAKE"',
      "/dev/null"], {
      cwd, signal, timeout: 60_000, stdio: "ignore",
      env: { ...env, SHELL: "/bin/sh", TERM: "xterm-256color", AGY_BIN: bin, AGY_ID: id,
        WAKE: "GPTQueue inbox activity. Check your GPTQueue inbox and handle pending work." },
    });
    child.once("error", () => resolve());
    child.once("close", () => resolve());
  });
}
