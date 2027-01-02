import { execFileSync } from "node:child_process";
import { readdirSync, readFileSync, readlinkSync, writeFileSync } from "node:fs";
import { homedir } from "node:os";
import { join } from "node:path";
import { z } from "zod";
import type { Redis } from "ioredis";
import { readOwnFile } from "../claude/session-record.js";
import { SESSION_KEYS, CLAIM_KEYS } from "../core/keys.js";
import { findAgyLanguageServerAncestor, isValidFixedMailboxName, isValidGeneratedMailboxName } from "./argv.js";
import type { AgyConversationRecord } from "./state.js";

const cliPin = z.strictObject({
  pid: z.number().int().positive(),
  start: z.string().regex(/^\d+$/),
  pane: z.string().regex(/^%\d+$/),
  tty: z.string().regex(/^\/dev\/pts\/\d+$/),
  mailbox: z.string().refine(name => isValidFixedMailboxName(name) || isValidGeneratedMailboxName(name)),
});
type Pin = z.infer<typeof cliPin>;

// Check again in the native tool shell. The shell and the hook may run
// several seconds apart. A new process in the same pane has no authority.
export function matchesCliPin(record: AgyConversationRecord, file: string): boolean {
  try {
    const raw = JSON.parse(readOwnFile(file) ?? "null");
    const id = record.conversation_id;
    if (!raw || !Object.hasOwn(raw, id) || record.ls_address) return false;
    const pin: Pin = cliPin.parse(raw[id]);
    const ancestor = findAgyLanguageServerAncestor(process.pid, {});
    if (pin.mailbox !== record.mailbox || record.ls_pid !== pin.pid || record.ls_start !== pin.start ||
        ancestor?.pid !== pin.pid || ancestor.startTicks !== pin.start) return false;
    const proc = "/proc/" + pin.pid;
    const stat = readFileSync(proc + "/stat", "utf8");
    const fields = stat.slice(stat.lastIndexOf(")") + 1).trim().split(/\s+/);
    if (fields[2] !== fields[5] || readlinkSync(proc + "/fd/0") !== pin.tty) return false;
    const presence = join(homedir(), ".gemini/antigravity-cli/presence", id + ".lock");
    const holdsLock = readdirSync(proc + "/fd").some(fd => {
      try { return readlinkSync(proc + "/fd/" + fd) === presence; } catch { return false; }
    });
    if (!holdsLock) return false;
    const pane = execFileSync("/usr/bin/tmux", ["display-message", "-p", "-t", pin.pane,
      "#{pane_id} #{pane_tty} #{pane_current_command}"], { encoding: "utf8", timeout: 300, stdio: ["ignore", "pipe", "ignore"] });
    return pane.trim() === [pin.pane, pin.tty, "agy"].join(" ");
  } catch { return false; }
}

export async function upgradeLeaseClear(redis: Pick<Redis, "eval">, record: AgyConversationRecord, requireEmpty = true) {
  const name = record.mailbox;
  return (await redis.eval(`
    if redis.call('SCARD',KEYS[1]) ~= 1 or redis.call('SISMEMBER',KEYS[1],ARGV[1]) ~= 1
       or redis.call('EXISTS',KEYS[2]) ~= 1 or (ARGV[4]=='1' and redis.call('ZCARD',KEYS[3]) ~= 0)
       or redis.call('HGET',KEYS[4],'agent_name') ~= ARGV[2] then return 0 end
    local reg=redis.call('HGET',KEYS[5],ARGV[2])
    if not reg or cjson.decode(reg).pid ~= tonumber(ARGV[3]) then return 0 end
    return 1`, 5, SESSION_KEYS.agentSessions(name), SESSION_KEYS.lease(record.session_id),
    CLAIM_KEYS.index(name), SESSION_KEYS.session(record.session_id), SESSION_KEYS.registry,
    record.session_id, name, record.sentinel_pid, requireEmpty ? 1 : 0)) === 1;
}

export function reserveCliReminder(dir: string, record: AgyConversationRecord, file: string, bin: string): string | null {
  const command = join(bin, "gptqueue-agy-attach");
  if (![command, file].every(path => /^\/[\w./-]+$/.test(path))) return null;
  try {
    writeFileSync(join(dir, "upgrade-" + record.conversation_id + "-" + record.ls_start), "", { mode: 0o600, flag: "wx" });
  } catch { return null; }
  return "GPTQueue idle delivery is approved for this CLI session. From this conversation's own shell run once: " +
    "GPTQ_AGY_UPGRADE_PINS=" + file + " " + command + ". Retain the returned session_id privately for GPTQueue. " +
    "If it fails, keep your existing registration and report the error once. Do not retry or register another mailbox.";
}
