import type { Redis } from "ioredis";
import { DLQ_KEYS, SESSION_KEYS } from "./keys.js";

// Decode on the server so no body or preview crosses the Redis connection.
const READ_HEADERS = `
local function header(value)
  local ok, msg = pcall(cjson.decode, value)
  if not ok or type(msg) ~= 'table' then msg = {} end
  local function field(v) if type(v) == 'string' then return v end return false end
  local correlation = type(msg.payload) == 'table' and msg.payload.in_reply_to
  return {field(msg.id), field(msg.from), field(msg.to), field(msg.type), field(msg.timestamp), field(correlation)}
end
local function page(key)
  local rows = {}
  for _, raw in ipairs(redis.call('LRANGE', key, ARGV[1], ARGV[2])) do
    rows[#rows+1] = header(raw)
  end
  return {redis.call('LLEN', key), rows}
end
return {page(KEYS[1]), page(KEYS[2])}
`;

type Field = string | null;
type Row = [Field, Field, Field, Field, Field, Field];
type Page = [number, Row[]];

export async function mailboxHeaders(redis: Redis, mailbox: string, offset: number, limit: number) {
  if (!Number.isSafeInteger(offset) || offset < 0 || !Number.isSafeInteger(offset + limit) ||
      !Number.isInteger(limit) || limit < 1 || limit > 1000) {
    throw new Error("offset must be a nonnegative safe integer and limit must be 1 through 1000");
  }
  const [queue, dlq] = await redis.eval(READ_HEADERS, 2, SESSION_KEYS.queue(mailbox), DLQ_KEYS.list(mailbox),
    offset, offset + limit - 1) as [Page, Page];
  const project = ([count, rows]: Page) => ({
    count, next_offset: offset + rows.length < count ? offset + rows.length : null,
    entries: rows.map(([id, from, to, type, timestamp, in_reply_to]) => ({ id, from, to, type, timestamp, in_reply_to })),
  });
  return { mailbox, offset, queue: project(queue), dlq: project(dlq) };
}
