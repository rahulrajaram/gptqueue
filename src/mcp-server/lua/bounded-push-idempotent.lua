-- Atomic bounded push, retry deduplication, eligible inbox event and its
-- correlation record (a replay returns before any write). KEYS[7] task ledger,
-- KEYS[8] answered marker; ARGV[10] subject, ARGV[11] ISO now, ARGV[12] the
-- outstanding-key prefix. Admission is the waking rule in
-- waking-admission-lib.lua (composed in front), checked after the replay
-- check; a refusal writes nothing (no dedupe record) and answers
-- {0, id, reason}. Other refusals before any write: {-2} sender binding
-- (ID-2), {-4} replier registration changed (ID-5), {-3} requester continued.
local existing = redis.call('GET', KEYS[3])
if existing then return {2, existing} end
-- ID-5 continuity exemption; see bounded-push.lua.
local function same_runtime(task, replier, key, value)
  if key == '' or task.to_runtime_mapping_key ~= key or task.to_runtime_mapping_value ~= value then return false end
  local raw = redis.call('GET', 'gptq:runtime-proof:' .. replier)
  if not raw then return false end
  local ok, proof = pcall(cjson.decode, raw)
  return ok and type(proof) == 'table' and proof.key == key and proof.value == value
    and proof.registration == redis.call('HGET', 'gptq:registry', replier)
end
-- ID-5: whether the ledgered runtime binds a reply; see bounded-push.lua.
local function enforced_runtime(task)
  if type(task.to_runtime_mapping_key) ~= 'string' then return false end
  if task.to_runtime_attempt == nil then return true end
  return type(task.to_runtime_attempt) == 'string' and task.to_runtime_attempt ~= ''
    and redis.call('EXISTS', 'gptq:runtime-attempt-published:' .. task.to_runtime_attempt) == 1
end
local envelope = cjson.decode(ARGV[1])
-- ID-2: a presented session (ARGV[13], mapping ARGV[14..15]) must hold the
-- sender name ARGV[9], for every message type; see bounded-push.lua.
local session = ARGV[13] or ''
local mappingKey, mappingValue = ARGV[14] or '', ARGV[15] or ''
if session ~= '' then
  if redis.call('HGET', 'gptq:session:' .. session, 'agent_name') ~= ARGV[9]
      or redis.call('EXISTS', 'gptq:lease:' .. session) ~= 1
      or redis.call('SISMEMBER', 'gptq:agent-sessions:' .. ARGV[9], session) ~= 1
      or redis.call('HEXISTS', 'gptq:registry', ARGV[9]) ~= 1 then return {-2, ''} end
  if (mappingKey == '') ~= (mappingValue == '') then return {-2, ''} end
  if mappingKey ~= '' then
    local ok, mapping = pcall(cjson.decode, mappingValue)
    if not ok or type(mapping) ~= 'table' or mapping.agent ~= ARGV[9]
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
if (ARGV[6] == 'result' or ARGV[6] == 'error') and type(envelope.payload) == 'table'
    and type(envelope.payload.in_reply_to) == 'string' then
  local taskRaw = redis.call('GET', 'gptq:task-ledger:' .. envelope.payload.in_reply_to)
  if taskRaw then
    local ok, task = pcall(cjson.decode, taskRaw)
    -- ID-5: replier registration continuity; see bounded-push.lua.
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
-- KEYS[6] (COR-F2): the recipient's forwarding tombstone; see bounded-push.lua.
local forwarded = redis.call('GET', KEYS[6])
if forwarded then return {-1, forwarded} end
if envelope.type == 'task' then
  local blocked = adm_route(envelope.to, (#KEYS == 9 and ARGV[20] or ARGV[18]))
  if blocked then return {-6,blocked} end
end
local current = redis.call('LLEN', KEYS[1])
local refusal = adm_refusal(KEYS[1], current, tonumber(ARGV[2]), ARGV[6] == 'task' or (ARGV[5] == '1' and adm_owner(KEYS[5]) == ARGV[9]), ARGV[8], ARGV[12])
if refusal then return {0, ARGV[3], refusal} end
if redis.call('TYPE', KEYS[2]).ok ~= 'none' and redis.call('TYPE', KEYS[2]).ok ~= 'hash' then return redis.error_reply('mailbox metadata key has wrong type') end
if redis.call('TYPE', KEYS[4]).ok ~= 'none' and redis.call('TYPE', KEYS[4]).ok ~= 'stream' then return redis.error_reply('inbox event key has wrong type') end
if redis.call('TYPE', KEYS[5]).ok ~= 'none' and redis.call('TYPE', KEYS[5]).ok ~= 'string' then return redis.error_reply('outstanding key has wrong type') end
-- Redis scripts do not roll back: read recipient evidence before the first write.
local recipientRegistration = nil
if ARGV[6] == 'task' then recipientRegistration = redis.call('HGET', 'gptq:registry', envelope.to) end
local senderRegistration = nil
local recipientProof = nil
if ARGV[6] == 'task' then
  senderRegistration = redis.call('HGET', 'gptq:registry', envelope.from)
  local raw = redis.call('GET', 'gptq:runtime-proof:' .. envelope.to)
  if raw then
    local ok, proof = pcall(cjson.decode, raw)
    if ok and type(proof) == 'table' and proof.registration == recipientRegistration
        and type(proof.key) == 'string' and type(proof.value) == 'string'
        and redis.call('GET', proof.key) == proof.value then recipientProof = proof end
  end
  -- ID-5: a provisional registration's evidence; see bounded-push.lua.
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
redis.call('SET', KEYS[3], ARGV[3], 'EX', tonumber(ARGV[4]))
local owned = ARGV[5] == '1' and ARGV[6] ~= 'task' and redis.call('GET', KEYS[5]) == ARGV[9]
local notify = ARGV[6] == 'task' or owned
if notify then
  redis.call('XADD', KEYS[4], 'MAXLEN', '~', 1024, '*', 'message_id', ARGV[3], 'type', ARGV[6], 'timestamp', envelope.timestamp, 'from', envelope.from, 'to', envelope.to, 'in_reply_to', envelope.payload.in_reply_to or '')
end
-- S8: correlation records commit with the delivery. A task records its ledger
-- (subject computed in TS); a result/error from the request's owner (the same
-- ownership test that gates its wake event) marks the request answered.
if ARGV[6] == 'task' then
  local ledger = {task_id = envelope.id, from = envelope.from, to = envelope.to, original_to = ARGV[16] or envelope.to, subject = ARGV[10], sent_at = envelope.timestamp}
  if recipientRegistration then ledger.to_registration_value = recipientRegistration end
  if senderRegistration then ledger.from_registration_value = senderRegistration end
  if session ~= '' then ledger.from_session_tag = ARGV[17] end
  if recipientProof then
    ledger.to_runtime_mapping_key = recipientProof.key; ledger.to_runtime_mapping_value = recipientProof.value
    if recipientProof.attempt then ledger.to_runtime_attempt = recipientProof.attempt end
  end
  if mappingKey ~= '' then ledger.from_runtime_mapping_key = mappingKey; ledger.from_runtime_mapping_value = mappingValue end
  redis.call('SET', KEYS[7], cjson.encode(ledger), 'EX', 604800)
elseif (ARGV[6] == 'result' or ARGV[6] == 'error') and owned then
  redis.call('SET', KEYS[8], ARGV[11], 'EX', 604800)
end
if ARGV[7] == '1' then redis.call('SET', KEYS[5], ARGV[8], 'EX', 604800) end
return {1, ARGV[3], unverified}
