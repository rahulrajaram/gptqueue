-- Atomic, bounded batch-claim of durable inbox messages, waking-first (P1).
--
-- Full claim semantics live in TypeScript (src/core/task-claim-store.ts). This
-- script performs the atomicity boundary: it selects up to max_batch messages
-- from the actor's inbox, removes exactly those entries, and if at least one
-- was selected it materializes the claim record, persists it in the claims
-- hash, indexes it in the per-actor zset, and returns the stored JSON. If the
-- inbox was empty it returns a sentinel so the caller maps it to an empty batch
-- (claim:null) rather than an error.
--
-- Selection (decision P1, docs/design/PRIORITIES.md): every WAKING entry ahead
-- of any QUIET entry, arrival order within each class. The class is decided at
-- claim time by adm_entry_wakes (waking-admission-lib.lua, composed in front),
-- the same classifier admission counts with: a task, or a result/error whose
-- outstanding-request owner still names its sender, wakes; everything else is
-- quiet (an undecodable entry counts as waking there and here). Entries are
-- never rewritten, so mail queued before the upgrade is classified the same way.
--
-- The scan reads the inbox head in chunks and stops as soon as max_batch
-- waking entries are found, so a claim against a waking-rich inbox reads a
-- few entries. It never reads past CLAIM_SCAN_LIMIT, the longest queue an
-- ordinary send can build (ADM_CEILING + 1); only lossless writers (recovery,
-- requeue, migration) can overshoot it, and a waking entry beyond that window
-- is then claimed once the head drains, not ahead of the quiet entries in
-- front of it. Quiet fill takes the earliest quiet entries, which always lie
-- in the scanned prefix, so FIFO within each class holds.
--
-- Removal: the chosen positions are overwritten (LSET) with a tombstone unique
-- to this claim and LREM'd in one pass, so exactly those entries leave the
-- list, even when another entry has the same bytes. Tombstones never outlive
-- the script. receive_message (BLPOP in MailboxStore.receive) still takes the
-- head: it is strictly FIFO and unaffected by this ordering.
--
-- KEYS[1] = inbox list (gptq:q:<actor_id>)
-- KEYS[2] = claims hash (gptq:claims)
-- KEYS[3] = claims index zset (gptq:claims-index:<actor_id>)
-- ARGV[1] = claim_id (caller-supplied uuid)
-- ARGV[2] = actor_id (also the mailbox name waking entries are addressed to)
-- ARGV[3] = session_id (owning runtime session)
-- ARGV[4] = now epoch ms from a caller-simulated clock, or '' (the default)
--           to stamp the claim on Redis server TIME (claims-lib.lua, composed
--           in front), so every process agrees on when a claim expires
-- ARGV[5] = ttl ms; expires_at = now + ttl (also the zset score)
-- ARGV[6] = outstanding-request key prefix (OUTSTANDING_PREFIX), or '' for
--           the default 'gptq:outstanding:'
-- ARGV[7] = max_batch (int, already validated by the caller)
-- ARGV[8] = max_concurrent_claims (int >= 1) when the caller enforces an
--           outstanding-claims ceiling, or 0 as the "unlimited" sentinel.
--
-- Returns { 1, stored_json } on a claim,
--         { 0, '' }          when the inbox is empty,
--         { 2, '' }          when the actor's outstanding-claim count is at
--                             (or past) the max_concurrent_claims ceiling.
local inbox = KEYS[1]
local claims = KEYS[2]
local index = KEYS[3]

local batch = tonumber(ARGV[7])
local maxConcurrent = tonumber(ARGV[8])

-- Enforce the outstanding-claims ceiling BEFORE popping. The actor's index
-- zset is accurate at this instant because lazy recovery (claims-recover.lua)
-- has already run and removed expired claims, so ZCARD is the true count of
-- live unacked claims. At/over the ceiling we refuse to pop (and thus refuse
-- to materialize another claim) so the ordering and validation semantics for
-- the ceiling stay atomic with the pop.
if maxConcurrent and maxConcurrent > 0 then
  local outstanding = redis.call('ZCARD', index)
  if outstanding >= maxConcurrent then
    return { 2, '' }
  end
end
local CLAIM_SCAN_LIMIT = ADM_CEILING + 1
local CLAIM_SCAN_CHUNK = 32
local prefix = ARGV[6]
if prefix == nil or prefix == '' then prefix = 'gptq:outstanding:' end

-- Positions (0-based) of the first `batch` waking entries and of the earliest
-- quiet entries, scanning the head in chunks until enough waking are found.
local waking, quiet = {}, {}
local scanned = 0
while #waking < batch and scanned < CLAIM_SCAN_LIMIT do
  local last = math.min(scanned + CLAIM_SCAN_CHUNK, CLAIM_SCAN_LIMIT) - 1
  local chunk = redis.call('LRANGE', inbox, scanned, last)
  for i, raw in ipairs(chunk) do
    if #waking >= batch then break end
    local position = scanned + i - 1
    if adm_entry_wakes(raw, ARGV[2], prefix) then
      waking[#waking + 1] = { position, raw }
    elseif #quiet < batch then
      quiet[#quiet + 1] = { position, raw }
    end
  end
  if #chunk < last - scanned + 1 then break end
  scanned = last + 1
end

local tasks = {}
local chosen = {}
for _, entry in ipairs(waking) do chosen[#chosen + 1] = entry end
for i = 1, batch - #waking do
  if quiet[i] == nil then break end
  chosen[#chosen + 1] = quiet[i]
end

if #chosen == 0 then
  return { 0, '' }
end

local tombstone = '\0gptq:claim-tombstone:' .. ARGV[1]
for _, entry in ipairs(chosen) do
  tasks[#tasks + 1] = entry[2]
  redis.call('LSET', inbox, entry[1], tombstone)
end
redis.call('LREM', inbox, #chosen, tombstone)

local nowMs = tonumber(ARGV[4]) or server_ms()
local expiresMs = nowMs + tonumber(ARGV[5])
local claim = {
  claim_id = ARGV[1],
  actor_id = ARGV[2],
  session_id = ARGV[3],
  claimed_at = iso_from_ms(nowMs),
  expires_at = iso_from_ms(expiresMs),
  tasks = tasks,
}
redis.call('HSET', claims, ARGV[1], cjson.encode(claim))
redis.call('ZADD', index, expiresMs, ARGV[1])
return { 1, cjson.encode(claim) }