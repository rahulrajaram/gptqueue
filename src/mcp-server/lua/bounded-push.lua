-- Atomic bounded push plus an eligible header-only inbox event and its
-- correlation record. KEYS[6] task ledger of this message, KEYS[7] answered
-- marker of its in_reply_to; ARGV[9] subject, ARGV[10] ISO now, ARGV[11] the
-- outstanding-key prefix (SESSION_KEYS.outstanding). Admission is the waking
-- rule in waking-admission-lib.lua (composed in front); a refusal writes
-- nothing and answers {0, '', reason}.
-- KEYS[5] (COR-F2): the recipient's forwarding tombstone. A retired or
-- adopted provisional name answers {-1, target|'retired'} so the caller
-- forwards or refuses, instead of pushing into a queue nothing will claim.
-- Refusals before any write: {-2} sender binding (ID-2), {-4} replier
-- registration changed since the task (ID-5), {-3} requester continued.
-- ID-5 continuity exemption: the replier presents (and the sender proof has
-- verified) the same native runtime mapping the task ledgered for its
-- recipient, and holds that mapping's current runtime proof.
local function same_runtime(task, replier, key, value)
  if key == '' or task.to_runtime_mapping_key ~= key or task.to_runtime_mapping_value ~= value then return false end
  local raw = redis.call('GET', 'gptq:runtime-proof:' .. replier)
  if not raw then return false end
  local ok, proof = pcall(cjson.decode, raw)
  return ok and type(proof) == 'table' and proof.key == key and proof.value == value
    and proof.registration == redis.call('HGET', 'gptq:registry', replier)
end
-- ID-5: whether the task's ledgered runtime binds a reply. A runtime ledgered
-- from a provisional registration's pending evidence (to_runtime_attempt)
-- binds only once that attempt's audited publication set its marker; a
-- rolled-back or never-published attempt leaves the task with the generic
-- (unverified) semantics. Ordinary ledgers (no attempt) bind as before.
local function enforced_runtime(task)
  if type(task.to_runtime_mapping_key) ~= 'string' then return false end
  if task.to_runtime_attempt == nil then return true end
  return type(task.to_runtime_attempt) == 'string' and task.to_runtime_attempt ~= ''
    and redis.call('EXISTS', 'gptq:runtime-attempt-published:' .. task.to_runtime_attempt) == 1
end
local envelope = cjson.decode(ARGV[1])
-- ID-2: optional authenticated sender context (ARGV[12] session, ARGV[13..14]
-- runtime mapping). When a session is presented, its binding to the sender
-- name ARGV[8] is rechecked here, atomically with the queue write, for EVERY
-- message type. Senders with no session (gptqueue's own internal senders)
-- are not subject to it; see docs/OPERATING_RULES.md section 6.
local session = ARGV[12] or ''
local mappingKey, mappingValue = ARGV[13] or '', ARGV[14] or ''
if session ~= '' then
  if redis.call('HGET', 'gptq:session:' .. session, 'agent_name') ~= ARGV[8]
      or redis.call('EXISTS', 'gptq:lease:' .. session) ~= 1
      or redis.call('SISMEMBER', 'gptq:agent-sessions:' .. ARGV[8], session) ~= 1
      or redis.call('HEXISTS', 'gptq:registry', ARGV[8]) ~= 1 then return {-2, ''} end
  if (mappingKey == '') ~= (mappingValue == '') then return {-2, ''} end
  if mappingKey ~= '' then
    local ok, mapping = pcall(cjson.decode, mappingValue)
    if not ok or type(mapping) ~= 'table' or mapping.agent ~= ARGV[8]
        or redis.call('GET', mappingKey) ~= mappingValue then
      -- Sender proof rests on the session. A stale runtime-continuity record
      -- (core/runtime-continuity.ts) only matters to ID-5: drop it, never refuse.
      if string.sub(mappingKey, 1, 24) ~= 'gptq:runtime-continuity:' then return {-2, ''} end
      mappingKey, mappingValue = '', ''
    end
  end
elseif mappingKey ~= '' or mappingValue ~= '' then return {-2, ''} end
-- ID-5 outcome of an accepted re-registered reply (unverified or proved), the success reply's third element.
local unverified = ''
if (ARGV[4] == 'result' or ARGV[4] == 'error') and type(envelope.payload) == 'table'
    and type(envelope.payload.in_reply_to) == 'string' then
  local taskRaw = redis.call('GET', 'gptq:task-ledger:' .. envelope.payload.in_reply_to)
  if taskRaw then
    local ok, task = pcall(cjson.decode, taskRaw)
    -- ID-5, enforced only when provable: when the task ledgered a runtime
    -- identity for its recipient, a re-registered replier must prove that same
    -- runtime (the continuity rule late-correlated-reply.lua applies), or the
    -- reply is refused, writing nothing. Without an enforced runtime (generic
    -- clients, pre-upgrade ledgers, an unpublished provisional attempt) the
    -- reply is accepted; the caller logs the unverified registration change.
    if ok and type(task) == 'table' and task.to == envelope.from
        and type(task.to_registration_value) == 'string'
        and redis.call('HGET', 'gptq:registry', envelope.from) ~= task.to_registration_value then
      if enforced_runtime(task) then
        if not same_runtime(task, envelope.from, mappingKey, mappingValue) then return {-4, ''} end
        -- Accepted because the replier proved the ledgered runtime; the caller
        -- logs it when that proof is a client-supplied runtime identity.
        unverified = 'proved_registration_change'
      else
        unverified = 'unverified_registration_change'
      end
    end
    -- A requester may adopt after public recipient resolution. Do not let that
    -- race write a correlated reply into a newly reused old-name mailbox.
    if ok and type(task) == 'table' and task.from == envelope.to and task.to == envelope.from
        then
      local adopted = type(task.from_session_tag) == 'string' and
        redis.call('EXISTS', 'gptq:adopted-session:' .. task.from .. ':' .. task.from_session_tag) == 1
      local replaced = type(task.from_registration_value) == 'string' and
        redis.call('HGET', 'gptq:registry', task.from) ~= task.from_registration_value
      if adopted or replaced then return {-3, ''} end
    end
  end
end
local forwarded = redis.call('GET', KEYS[5])
if forwarded then return {-1, forwarded} end
if envelope.type == 'task' then
  local blocked = adm_route(envelope.to, ARGV[17])
  if blocked then return {-6,blocked} end
end
local current = redis.call('LLEN', KEYS[1])
local refusal = adm_refusal(KEYS[1], current, tonumber(ARGV[2]), ARGV[4] == 'task' or (ARGV[5] == '1' and adm_owner(KEYS[4]) == ARGV[8]), ARGV[7], ARGV[11])
if refusal then return {0, '', refusal} end
if redis.call('TYPE', KEYS[2]).ok ~= 'none' and redis.call('TYPE', KEYS[2]).ok ~= 'hash' then return redis.error_reply('mailbox metadata key has wrong type') end
if redis.call('TYPE', KEYS[3]).ok ~= 'none' and redis.call('TYPE', KEYS[3]).ok ~= 'stream' then return redis.error_reply('inbox event key has wrong type') end
if redis.call('TYPE', KEYS[4]).ok ~= 'none' and redis.call('TYPE', KEYS[4]).ok ~= 'string' then return redis.error_reply('outstanding key has wrong type') end
-- Redis scripts do not roll back: read recipient evidence before the first write.
local recipientRegistration = nil
if ARGV[4] == 'task' then recipientRegistration = redis.call('HGET', 'gptq:registry', envelope.to) end
local senderRegistration = nil
local recipientProof = nil
if ARGV[4] == 'task' then
  senderRegistration = redis.call('HGET', 'gptq:registry', envelope.from)
  local raw = redis.call('GET', 'gptq:runtime-proof:' .. envelope.to)
  if raw then
    local ok, proof = pcall(cjson.decode, raw)
    if ok and type(proof) == 'table' and proof.registration == recipientRegistration
        and type(proof.key) == 'string' and type(proof.value) == 'string'
        and redis.call('GET', proof.key) == proof.value then recipientProof = proof end
  end
  -- ID-5: a provisional registration's evidence (SessionStore), only while it
  -- is the exact current registry value. Its continuity key is written only
  -- when that registration publishes, so it is not required to hold the value
  -- yet. It is ledgered with its attempt nonce (enforced_runtime); evidence
  -- without one is ignored, as it could never be confirmed published.
  local pendingKey = 'gptq:runtime-proof-pending:' .. envelope.to
  if not recipientProof and recipientRegistration and redis.call('TYPE', pendingKey).ok == 'string' then
    local ok, proof = pcall(cjson.decode, redis.call('GET', pendingKey))
    if ok and type(proof) == 'table' and proof.registration == recipientRegistration
        and type(proof.key) == 'string' and type(proof.value) == 'string'
        and type(proof.attempt) == 'string' and proof.attempt ~= '' then
      recipientProof = {key = proof.key, value = proof.value, attempt = proof.attempt}
    end
  end
end
redis.call('RPUSH', KEYS[1], ARGV[1])
redis.call('HSET', KEYS[2], 'current_size', current + 1)
local owned = ARGV[5] == '1' and ARGV[4] ~= 'task' and redis.call('GET', KEYS[4]) == ARGV[8]
local notify = ARGV[4] == 'task' or owned
if notify then
  redis.call('XADD', KEYS[3], 'MAXLEN', '~', 1024, '*', 'message_id', ARGV[3], 'type', ARGV[4], 'timestamp', envelope.timestamp, 'from', envelope.from, 'to', envelope.to, 'in_reply_to', envelope.payload.in_reply_to or '')
end
-- S8: correlation records commit with the delivery. A task records its ledger
-- (subject computed in TS); a result/error from the request's owner (the same
-- ownership test that gates its wake event) marks the request answered.
if ARGV[4] == 'task' then
  local ledger = {task_id = envelope.id, from = envelope.from, to = envelope.to, original_to = ARGV[15] or envelope.to, subject = ARGV[9], sent_at = envelope.timestamp}
  if recipientRegistration then ledger.to_registration_value = recipientRegistration end
  if senderRegistration then ledger.from_registration_value = senderRegistration end
  if session ~= '' then ledger.from_session_tag = ARGV[16] end
  if recipientProof then
    ledger.to_runtime_mapping_key = recipientProof.key; ledger.to_runtime_mapping_value = recipientProof.value
    if recipientProof.attempt then ledger.to_runtime_attempt = recipientProof.attempt end
  end
  if mappingKey ~= '' then ledger.from_runtime_mapping_key = mappingKey; ledger.from_runtime_mapping_value = mappingValue end
  redis.call('SET', KEYS[6], cjson.encode(ledger), 'EX', 604800)
elseif (ARGV[4] == 'result' or ARGV[4] == 'error') and owned then
  redis.call('SET', KEYS[7], ARGV[10], 'EX', 604800)
end
if ARGV[6] == '1' then redis.call('SET', KEYS[4], ARGV[7], 'EX', 604800) end
return {1, '', unverified}
