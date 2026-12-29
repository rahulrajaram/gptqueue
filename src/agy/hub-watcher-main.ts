import { setTimeout as delay } from "node:timers/promises";
import { Redis } from "ioredis";
import { readOwnFile } from "../claude/session-record.js";
import { checkHubInbox, hubConfig, HubDrift, nativeHub } from "./hub-watcher.js";
import { hubJournalDirs } from "./state.js";

async function main() {
  const config = hubConfig.parse(JSON.parse(readOwnFile(process.argv[2] ?? "") ?? "null"));
  const dry = process.argv[3] === "--check";
  if (!dry && process.argv[3] !== "--watch") throw new HubDrift();
  const dirs = hubJournalDirs();
  const hub = nativeHub(config);
  const redis = new Redis("redis://127.0.0.1:6379/0", { commandTimeout: 3000, maxRetriesPerRequest: 1 });
  redis.on("error", () => {});
  const stop = new AbortController();
  process.once("SIGTERM", () => stop.abort());
  process.once("SIGINT", () => stop.abort());
  let backoff = 0;
  try {
    do {
      let failed = false;
      for (const [id, pin] of Object.entries(config.pins)) {
        if (stop.signal.aborted) break;
        try {
          const outcome = await checkHubInbox(redis, hub, dirs, id, pin, dry);
          if (dry || !["quiet", "busy", "changed"].includes(outcome)) console.log(pin.mailbox, outcome);
          if (outcome === "uncertain" || outcome === "refused") throw new HubDrift();
        } catch (error) {
          if (error instanceof HubDrift || dry) throw error;
          failed = true;
        }
      }
      if (dry) break;
      if (failed && !backoff) console.error("Probe failed, backing off");
      backoff = failed ? Math.min(60000, Math.max(5000, backoff * 2)) : 0;
      await delay(backoff || 3000, undefined, { signal: stop.signal }).catch(() => {});
    } while (!stop.signal.aborted);
  } finally { redis.disconnect(); }
}

main().catch(() => { console.error("Hub watcher stopped. Check pins, registration and delivery receipts."); process.exitCode = 78; });
