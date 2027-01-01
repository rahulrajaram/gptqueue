// Operator utility. Uses only an explicitly configured Redis instance.
import { Redis } from "ioredis";
import { designateSuccessor } from "../dist/core/wake-route.js";
const [name, epoch, target, ...extra] = process.argv.slice(2);
if (!process.env.REDIS_URL || !name || !epoch || !target || extra.length)
  throw new Error("Set REDIS_URL and supply archived-name registered-at successor-name|--clear");
const redis = new Redis(process.env.REDIS_URL, { maxRetriesPerRequest: 1 });
try {
  await designateSuccessor(redis, name, epoch, target === "--clear" ? null : target);
  console.log("Updated the advisory successor. No mail moved.");
} finally { redis.disconnect(); }
