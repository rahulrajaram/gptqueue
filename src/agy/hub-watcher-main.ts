import { publishRoute } from "../core/wake-route.js";
import { setTimeout as delay } from "node:timers/promises";
import { Redis } from "ioredis";
import { readOwnFile } from "../claude/session-record.js";
import { ArchivedConversation, checkHubInbox, hubConfig, HubDrift, hubPoller, nativeHub } from "./hub-watcher.js";
import { hubJournalDirs } from "./state.js";

async function main() {
  const config = hubConfig.parse(JSON.parse(readOwnFile(process.argv[2] ?? "") ?? "null"));
  const dry = process.argv[3] === "--check";
  if (!dry && process.argv[3] !== "--watch") throw new HubDrift();
  const dirs = hubJournalDirs();
  const redis = new Redis("redis://127.0.0.1:6379/0", { commandTimeout: 3000, maxRetriesPerRequest: 1 });
  redis.on("error", () => {});
  const stop = new AbortController();
  process.once("SIGTERM", () => stop.abort());
  process.once("SIGINT", () => stop.abort());
  const hub = nativeHub(config, undefined, dry ? undefined : async (id, archived) => {
    const pin = config.pins[id]!;
    if (!await publishRoute(redis, pin.mailbox, pin.registered_at, "agy", undefined, archived === false)) {
      throw new ArchivedConversation();
    }
  });
  const sampled = new Map<string, number>();
  const check = async (id: string) => {
    const pin = config.pins[id]!;
    if (dry) return checkHubInbox(redis, hub, dirs, id, pin, true);
    try {
      if ((sampled.get(id) ?? 0) <= Date.now()) {
        await hub.idle(id, pin.mailbox);
        sampled.set(id, Date.now() + 30_000);
      }
      return await checkHubInbox(redis, hub, dirs, id, pin);
    } catch (error) {
      sampled.delete(id);
      await publishRoute(redis, pin.mailbox, pin.registered_at,
        error instanceof ArchivedConversation ? "archived" : "disconnected");
      throw error;
    }
  };
  const poll = hubPoller(check);
  try {
    do {
      for (const [id, pin] of Object.entries(config.pins)) {
        if (stop.signal.aborted) break;
        const outcome = dry ? await check(id) : await poll(id, Date.now());
        if (outcome && (dry || !["quiet", "busy", "changed"].includes(outcome))) console.log(pin.mailbox, outcome);
      }
      if (dry) break;
      await delay(3000, undefined, { signal: stop.signal }).catch(() => {});
    } while (!stop.signal.aborted);
  } finally { redis.disconnect(); }
}

main().catch(() => { console.error("Hub watcher stopped. Check pins, registration and delivery receipts."); process.exitCode = 78; });
