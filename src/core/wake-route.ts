import type { Redis } from "ioredis";
import { SESSION_KEYS as K } from "./keys.js";

export const routeKey = (name: string) => "gptq:wake-route:" + name;
export const liveKey = (name: string) => "gptq:wake-live:" + name;

export type RouteState = "archived" | "unbound" | "bound_unverified" | "offline" | "polling";
export function routeState(name: string, registration: string, marker: string | null, live: string | null,
  binding: string | null, online: boolean): RouteState {
  const { registered_at: at, metadata: meta } = JSON.parse(registration);
  if (marker === "archived:" + at) return "archived";
  if (!online) return "offline";
  if (marker === "agy:" + at) return live === marker ? "bound_unverified" : "unbound";
  if (!automatic(name, meta)) return "polling";
  try {
    const b = JSON.parse(binding ?? "null");
    return b?.client === meta.client && b.runtime_id && b.epoch && b.working_directory === meta.working_directory
      ? "bound_unverified" : "unbound";
  } catch { return "unbound"; }
}

function automatic(name: string, meta?: { client?: string; delivery?: string; tool_names?: string[] }) {
  return meta?.delivery !== "polling" && (meta?.client === "codex" || meta?.client === "agy") &&
    (meta.delivery === "automatic" || (name.startsWith("gptqueue-shell-codex-") ||
      Array.isArray(meta.tool_names) && meta.tool_names.includes("bind_runtime")));
}

// Only the observed registration may publish a lifecycle change. A stale
// process cannot clear the archive marker of a replacement session.
export async function publishRoute(redis: Redis, name: string, at: string, state: "archived" | "agy" | "codex" | "disconnected",
  runtime?: { runtime_id: string; epoch: string }, restored = false) {
  return redis.eval(`
    local raw = redis.call("HGET",KEYS[1],ARGV[1])
    if not raw or cjson.decode(raw).registered_at ~= ARGV[2] then return 0 end
    if ARGV[4] ~= "" then
      local b = cjson.decode(redis.call("GET",KEYS[4]) or "{}")
      if b.runtime_id ~= ARGV[4] or b.epoch ~= ARGV[5] then return 0 end
    end
    local marker = ARGV[3] .. ":" .. ARGV[2]
    if ARGV[3] == "agy" and ARGV[6] ~= "yes" and redis.call("GET",KEYS[2]) == "archived:"..ARGV[2] then return 0 end
    if ARGV[3] == "disconnected" then
      if redis.call("GET",KEYS[2]) == "archived:" .. ARGV[2] then return 0 end
      marker = "agy:" .. ARGV[2]
    end
    redis.call("SET",KEYS[2],marker)
    if ARGV[3] == "agy" then redis.call("SET",KEYS[3],marker,"EX",90)
    else redis.call("DEL",KEYS[3]) end
    return 1`, 4, K.registry, routeKey(name), liveKey(name), K.runtimeBinding(name),
    name, at, state, runtime?.runtime_id ?? "", runtime?.epoch ?? "", restored ? "yes" : "no");
}

// Missing metadata is not evidence of an explicit restore.
export function archiveStatus(value: unknown): boolean | undefined {
  if (!value || typeof value !== "object") return undefined;
  const obj = value as Record<string, unknown>;
  const flags = [obj, obj.metadata, obj.state].flatMap(item => {
    if (!item || typeof item !== "object") return [];
    const data = item as Record<string, unknown>;
    return [data.archived, data.isArchived, data.runState === "RUN_STATE_ARCHIVED" ? true : undefined];
  });
  if (flags.includes(true) || (typeof obj.path === "string" && /(?:^|[\\/])archived_sessions[\\/]/u.test(obj.path))) return true;
  if (flags.includes(false) || (typeof obj.path === "string" && /[\\/]sessions[\\/]/u.test(obj.path))) return false;
  return undefined;
}

// Operator-only hint. Never move mail or grant the successor a lease.
export async function designateSuccessor(redis: Redis, source: string, at: string, target: string | null) {
  if (target === source || !source || !at || target === "") throw new Error("Invalid successor");
  const result = await redis.eval(`
    local raw = redis.call("HGET",KEYS[1],ARGV[1])
    if not raw or cjson.decode(raw).registered_at ~= ARGV[2]
        or redis.call("GET",KEYS[2]) ~= "archived:"..ARGV[2] then return 0 end
    if ARGV[3] == "" then redis.call("DEL",KEYS[3]) return 1 end
    local dest = redis.call("HGET",KEYS[1],ARGV[3])
    if not dest then return 0 end
    local epoch = cjson.decode(dest).registered_at
    if not epoch or redis.call("GET",KEYS[4]) == "archived:"..epoch then return 0 end
    redis.call("SET",KEYS[3],cjson.encode({name=ARGV[3],at=ARGV[2],targetAt=epoch}))
    return 1`, 4, K.registry, routeKey(source), "gptq:successor:" + source, routeKey(target ?? source),
    source, at, target ?? "");
  if (result !== 1) throw new Error("Verify the archived registration and exact successor");
}
