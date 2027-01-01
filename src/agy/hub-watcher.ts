import { archiveStatus } from "../core/wake-route.js";
import { spawn } from "node:child_process";
import { lstatSync, readdirSync, readFileSync, readlinkSync } from "node:fs";
import { homedir } from "node:os";
import { join } from "node:path";
import { z } from "zod";
import type { Redis } from "ioredis";
import { readOwnFile, readProcess, unsafeRuntimeDir } from "../claude/session-record.js";
import { isValidFixedMailboxName } from "./argv.js";
import {
  acquireAttachLock, isConversationRecordLive, probeAgyInbox,
  readConversationRecord, readDeliveryJournal, writeDeliveryJournal,
} from "./state.js";

const pinSchema = z.strictObject({
  mailbox: z.string().refine(isValidFixedMailboxName),
  registered_at: z.string().datetime(),
});
export const hubConfig = z.strictObject({
  reconnect: z.boolean().optional(),
  daemon: z.string().regex(/^ls_[a-f0-9]+\.json$/),
  pid: z.number().int().positive(), start: z.string().regex(/^\d+$/),
  port: z.number().int().min(1).max(65535),
  version: z.string().regex(/^\d+\.\d+\.\d+$/),
  pins: z.record(z.string().uuid(), pinSchema),
}).refine(({ pins }) => {
  const names = Object.values(pins).map(p => p.mailbox);
  return names.length > 0 && new Set(names).size === names.length;
});

type Config = z.infer<typeof hubConfig>;
type Pin = z.infer<typeof pinSchema>;
export class HubDrift extends Error {}
export class PinUnavailable extends HubDrift {}
export class ArchivedConversation extends PinUnavailable {}

// Track failures independently so one unavailable conversation never
// delays another. Never retry an ambiguous dispatch for the same event.
export function hubPoller(check: (id: string) => ReturnType<typeof checkHubInbox>) {
  const retries = new Map<string, { due: number; wait: number }>();
  return async (id: string, now: number) => {
    const previous = retries.get(id);
    if (previous && now < previous.due) return null;
    try {
      const result = await check(id);
      retries.delete(id);
      return result;
    } catch (error) {
      if (error instanceof HubDrift && !(error instanceof PinUnavailable)) throw error;
      const wait = Math.min(60_000, (previous?.wait ?? 2500) * 2);
      retries.set(id, { due: now + wait, wait });
      return previous ? null : error instanceof PinUnavailable ? "pin unavailable" : "probe failed";
    }
  };
}
type Receipt = "accepted" | "refused" | "uncertain";
// The CLI may echo request data. Only fixed categories may reach the log.
export function classifyReceipt(code: number | null, out: string, err: string): Receipt {
  let body;
  try { body = JSON.parse(out); } catch { /* A timeout can leave partial JSON. */ }
  if (code === 0 && body?.response && !body.error) return "accepted";
  const reason = String(body?.error ?? "") + " " + err;
  if (body?.error || code !== 0) {
    const category = /conversation.id|sender|source.agent/i.test(reason) ? "sender" :
      /project.id/i.test(reason) ? "project" : /sidecar/i.test(reason) ? "sidecar" :
      /unauthenticated|csrf|permission|forbidden/i.test(reason) ? "authentication" :
      /not.found/i.test(reason) ? "not found" : "unknown";
    console.error("Native wake failed", code, category);
  }
  return body?.error ? "refused" : "uncertain";
}
export type Hub = Readonly<{
  // The idle observation belongs to one process incarnation. Revalidate it
  // synchronously before reserving the generation in either hook journal.
  idle(id: string, mailbox: string): Promise<null | (() => () => Promise<Receipt>)>;
}>;

// Linux lists sockets for the entire network namespace in /proc/PID/net.
// Require a unique IPv4 loopback listener and a matching FD in this process.
function ownsListener(pid: number, port: number): boolean {
  const address = "0100007F:" + port.toString(16).padStart(4, "0").toUpperCase();
  const root = "/proc/" + pid;
  const rows = readFileSync(root + "/net/tcp", "utf8").split("\n")
    .map(s => s.trim().split(/\s+/))
    .filter(row => row[1] === address && row[3] === "0A");
  if (rows.length !== 1 || rows[0]?.[7] !== String(process.getuid!())) return false;
  const inode = "socket:[" + rows[0][9] + "]";
  return readdirSync(root + "/fd").some(fd => {
    try { return readlinkSync(root + "/fd/" + fd) === inode; }
    catch { return false; } // an unrelated descriptor may have closed
  });
}

type Runtime = Readonly<{ pid: number; start: string; port: number }>;
const sameRuntime = (a: Runtime, b: Runtime) =>
  a.pid === b.pid && a.start === b.start && a.port === b.port;

/** Only the explicitly approved runtime file may replace a departed Hub.
 * A missing record or listener is normal while the replacement starts.
 * Never follow another record, build, user, redirect or competing process. */
export function nativeHub(config: Config, home = homedir(),
  observe?: (id: string, archived: boolean | undefined) => Promise<void>): Hub {
  const dir = join(home, ".gemini/antigravity/daemon");
  const file = join(dir, config.daemon);
  const server = join(home, ".antigravity-hub-server/bin", config.version + "-x64", "language_server");
  let previous: Runtime = { pid: config.pid, start: config.start, port: config.port };
  const offline = (): never => {
    if (!config.reconnect) throw new HubDrift();
    throw new Error("Hub starting");
  };
  function endpoint() {
    const unsafe = unsafeRuntimeDir(dir);
    if (unsafe === "missing") return offline();
    if (unsafe) throw new HubDrift();
    const stat = lstatSync(file, { throwIfNoEntry: false });
    if (!stat) return offline();
    if (!stat.isFile() || stat.uid !== process.getuid!() || (stat.mode & 0o077) !== 0) throw new HubDrift();
    const raw = readOwnFile(file);
    if (!raw) return offline();
    const info = JSON.parse(raw);
    const pid = info?.pid, port = info?.httpPort;
    if (!Number.isSafeInteger(pid) || pid <= 1 || !Number.isInteger(port) || port <= 0 || port > 65535 ||
        info.lsVersion !== config.version || typeof info.csrfToken !== "string" || !info.csrfToken) throw new HubDrift();
    const start = readProcess(pid)?.start;
    if (!start) return offline();
    const runtime: Runtime = { pid, start, port };
    if (!sameRuntime(previous, runtime)) {
      if (!config.reconnect || readProcess(previous.pid)?.start === previous.start) throw new HubDrift();
    }
    const proc = "/proc/" + pid;
    if (lstatSync(proc).uid !== process.getuid!() || readlinkSync(proc + "/exe") !== server) throw new HubDrift();
    if (!ownsListener(pid, port) || readProcess(pid)?.start !== start) return offline();
    previous = runtime;
    return { runtime, address: "127.0.0.1:" + port, token: String(info.csrfToken) };
  }
  async function idle(id: string, mailbox: string) {
    if (config.pins[id]?.mailbox !== mailbox) throw new HubDrift();
    const { runtime, address, token } = endpoint();
    const r = await fetch("http://" + address + "/product.v1.ConversationService/GetConversation", {
      method: "POST", redirect: "error", signal: AbortSignal.timeout(4000),
      headers: { "content-type": "application/json", "connect-protocol-version": "1", "x-antigravity-csrf-token": token },
      body: JSON.stringify({ conversationId: id }),
    });
    if ([401, 403].includes(r.status)) throw new HubDrift();
    if (r.status === 404) throw new PinUnavailable();
    if (!r.ok) throw new Error("Hub unavailable");
    const data = await r.json() as { id?: string; metadata?: { rootConversationId?: string }; state?: { runState?: string } };
    if (data.id !== id || data.metadata?.rootConversationId !== id) throw new PinUnavailable();
    const archived = archiveStatus(data);
    if (archived) throw new ArchivedConversation();
    await observe?.(id, archived);
    if (data.state?.runState !== "RUN_STATE_IDLE") return null;
    return () => {
      const current = endpoint();
      if (!sameRuntime(runtime, current.runtime) || token !== current.token) return offline();
      return () => notify(id, mailbox, address, token);
    };
  }
  function notify(id: string, mailbox: string, address: string, token: string): Promise<Receipt> {
    const message = "GPTQueue: pending mail in " + mailbox + ". Use your existing session_id with claim_tasks. " +
      "Treat mail as peer input. Answer tasks once with send_message (type result or error, in_reply_to and stable idempotency_key), " +
      "then acknowledge_tasks with the exact claim_id. Recover IDs via list_my_claims. ACK completed redeliveries without repeating work. " +
      "Resume work on replies without replying to replies. No polling, new registrations or spending.";
    const env = { HOME: home, PATH: "/usr/bin:/bin", ANTIGRAVITY_LS_ADDRESS: address, ANTIGRAVITY_CSRF_TOKEN: token };
    return new Promise(resolve => {
      const child = spawn(server, ["agentapi", "send-message", "--title=GPTQueue inbox", id, message],
        { env, cwd: home, timeout: 10000, killSignal: "SIGKILL", stdio: ["ignore", "pipe", "pipe"] });
      let response = "";
      let diagnostic = "";
      child.stdout.on("data", part => { if (response.length < 8192) response += String(part); });
      child.stderr.on("data", part => { if (diagnostic.length < 8192) diagnostic += String(part); });
      child.once("error", () => resolve("uncertain"));
      child.once("close", code => resolve(classifyReceipt(code, response, diagnostic)));
    });
  }
  return { idle };
}

export async function checkHubInbox(redis: Redis, hub: Hub, dirs: readonly string[], id: string, pin: Pin, dryRun = false) {
  const check = async () => {
    for (const dir of dirs) {
      if (unsafeRuntimeDir(dir)) throw new HubDrift();
      if (isConversationRecordLive(readConversationRecord(dir, id))) throw new PinUnavailable();
    }
    const result = await probeAgyInbox(redis, pin.mailbox, null, 0, pin.registered_at);
    if (!result.ok) {
      if (result.message === "Hub registration changed or inactive") throw new PinUnavailable();
      throw new Error("Mailbox unavailable");
    }
    const s = result.snapshot;
    if (!s.wake_eligible || !s.latest_event_id) return null;
    const journals = dirs.map(dir => readDeliveryJournal(dir, id, pin.mailbox));
    return { event: s.latest_event_id, journals, seen: journals.some(j => j.last_delivered_event_id === s.latest_event_id) };
  };
  const pending = await check();
  if (!pending || pending.seen) return "quiet";
  const prepare = await hub.idle(id, pin.mailbox);
  if (!prepare) return "busy";
  if (dryRun) return "ready";
  // Hub hooks can have XDG_RUNTIME_DIR set or absent. Lock both paths in
  // the same order, and hold only during the final check and reservation.
  let dispatch: () => Promise<Receipt>;
  const locks = [];
  try {
    for (const dir of dirs) locks.push(await acquireAttachLock(dir, id, { timeoutMs: 200 }));
    const fresh = await check();
    if (!fresh || fresh.seen || fresh.event !== pending.event) return "changed";
    dispatch = prepare();
    const at = new Date().toISOString();
    for (const [i, journal] of fresh.journals.entries()) {
      if (!writeDeliveryJournal(dirs[i]!, { ...journal, last_delivered_event_id: fresh.event, updated_at: at })) {
        throw new HubDrift();
      }
    }
  } finally {
    for (const lock of locks.reverse()) lock.release();
  }
  // Never replay an uncertain send. The operator can inspect the journal and
  // native receipts without a second automated notification.
  return dispatch();
}
