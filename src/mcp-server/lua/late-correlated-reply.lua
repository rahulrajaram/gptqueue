-- A retired requester address is resolvable only for a proven task result/error.
-- KEYS: ledger, original idempotency key, adoption link for original sender.
-- ARGV: envelope, current sender, old requester, task id, session bearer (transient),
--       current mapping key/value, idempotency key or '', bound, timestamp, outstanding prefix.
local envelope = cjson.decode(ARGV[1])
if (envelope.type ~= 'result' and envelope.type ~= 'error') or
    envelope.from ~= ARGV[2] or
    envelope.payload.in_reply_to ~= ARGV[4] then return {-2, ''} end
local raw = redis.call('GET', KEYS[1])
if not raw then return {-2, ''} end
local ok, task = pcall(cjson.decode, raw)
if not ok or type(task) ~= 'table' or task.task_id ~= ARGV[4]
    or task.from ~= ARGV[3] or task.to ~= ARGV[2]
    or type(task.from_session_tag) ~= 'string' or task.from_session_tag == ''
    or KEYS[3] ~= 'gptq:adopted-session:' .. task.from .. ':' .. task.from_session_tag
    or type(task.from_registration_value) ~= 'string'
    or type(task.to_registration_value) ~= 'string'
    or type(task.to_runtime_mapping_key) ~= 'string'
    or task.to_runtime_mapping_key ~= ARGV[6]
    or task.to_runtime_mapping_value ~= ARGV[7] then return {-2, ''} end
-- ID-5: a runtime ledgered from provisional evidence is proof only once that
-- registration attempt published. The unverified fallback in bounded-push.lua
-- is for ordinary replies only and cannot authorize forwarding to an adopted requester.
if task.to_runtime_attempt ~= nil and (type(task.to_runtime_attempt) ~= 'string' or task.to_runtime_attempt == ''
    or redis.call('EXISTS', 'gptq:runtime-attempt-published:' .. task.to_runtime_attempt) ~= 1) then return {-2, ''} end
-- The actor answering now is the current holder of the same native mapping.
if redis.call('HGET', 'gptq:session:' .. ARGV[5], 'agent_name') ~= ARGV[2]
    or redis.call('EXISTS', 'gptq:lease:' .. ARGV[5]) ~= 1
    or redis.call('SISMEMBER', 'gptq:agent-sessions:' .. ARGV[2], ARGV[5]) ~= 1
    or redis.call('HEXISTS', 'gptq:registry', ARGV[2]) ~= 1
    or redis.call('GET', ARGV[6]) ~= ARGV[7] then return {-2, ''} end
local mapped, binding = pcall(cjson.decode, ARGV[7])
if not mapped or type(binding) ~= 'table' or binding.agent ~= ARGV[2] then return {-2, ''} end
local responderProof = redis.call('GET', 'gptq:runtime-proof:' .. ARGV[2])
if not responderProof then return {-2, ''} end
local valid, responder = pcall(cjson.decode, responderProof)
if not valid or type(responder) ~= 'table' or responder.key ~= ARGV[6]
    or responder.value ~= ARGV[7]
    or responder.registration ~= redis.call('HGET', 'gptq:registry', ARGV[2]) then return {-2, ''} end
-- The original outstanding owner is the task's exact admitted recipient.
if redis.call('GET', ARGV[11] .. task.from .. ':' .. ARGV[4]) ~= task.to then return {-2, ''} end
local continuation = redis.call('GET', KEYS[3])
if not continuation then return {-2, ''} end
local linked, link = pcall(cjson.decode, continuation)
if not linked or type(link) ~= 'table' or type(link.target) ~= 'string'
    or type(link.mapping_key) ~= 'string' or type(link.mapping_value) ~= 'string'
    or link.target == task.from or redis.call('GET', link.mapping_key) ~= link.mapping_value
    or redis.call('HEXISTS', 'gptq:registry', link.target) ~= 1 then return {-2, ''} end
local requesterMapping, requesterBinding = pcall(cjson.decode, link.mapping_value)
if not requesterMapping or type(requesterBinding) ~= 'table' or requesterBinding.agent ~= link.target then return {-2, ''} end
local targetRegistration = redis.call('HGET', 'gptq:registry', link.target)
local proofRaw = redis.call('GET', 'gptq:runtime-proof:' .. link.target)
if not targetRegistration or not proofRaw then return {-2, ''} end
local proved, proof = pcall(cjson.decode, proofRaw)
if not proved or type(proof) ~= 'table' or proof.registration ~= targetRegistration
    or proof.key ~= link.mapping_key or proof.value ~= link.mapping_value then return {-2, ''} end
-- A new registration under the old address is irrelevant: delivery uses the
-- adoption link, never that registration or its queue.
local target = link.target
if envelope.to ~= target then return {-2, ''} end
if ARGV[8] ~= '' then
  local duplicate = redis.call('GET', KEYS[2])
  if duplicate then return {2, duplicate, redis.call('GET', 'gptq:late-delivery:' .. duplicate) or ARGV[3]} end
end
local queue = 'gptq:q:' .. target
local owner = ARGV[11] .. target .. ':' .. ARGV[4]
local current = redis.call('LLEN', queue)
local refusal = adm_refusal(queue, current, tonumber(ARGV[9]), true, target, ARGV[11])
if refusal then return {0, '', refusal} end
local meta = 'gptq:meta:' .. target
local events = 'gptq:inbox-events:' .. target
local answered = 'gptq:task-answered:' .. ARGV[4]
if redis.call('TYPE', meta).ok ~= 'none' and redis.call('TYPE', meta).ok ~= 'hash' then return redis.error_reply('mailbox metadata key has wrong type') end
if redis.call('TYPE', events).ok ~= 'none' and redis.call('TYPE', events).ok ~= 'stream' then return redis.error_reply('inbox event key has wrong type') end
if redis.call('TYPE', owner).ok ~= 'none' and redis.call('TYPE', owner).ok ~= 'string' then return redis.error_reply('outstanding key has wrong type') end
if redis.call('TYPE', answered).ok ~= 'none' and redis.call('TYPE', answered).ok ~= 'string' then return redis.error_reply('answered key has wrong type') end
local ttl = redis.call('TTL', KEYS[1])
if ttl < 1 then return {-2, ''} end
redis.call('SET', owner, ARGV[2], 'EX', ttl)
redis.call('RPUSH', queue, ARGV[1])
redis.call('HSET', meta, 'current_size', current + 1)
if ARGV[8] ~= '' then
  redis.call('SET', KEYS[2], envelope.id, 'EX', 86400)
  redis.call('SET', 'gptq:late-delivery:' .. envelope.id, target, 'EX', 86400)
end
redis.call('XADD', events, 'MAXLEN', '~', 1024, '*', 'message_id', envelope.id,
  'type', envelope.type, 'timestamp', envelope.timestamp, 'from', envelope.from,
  'to', target, 'in_reply_to', ARGV[4])
redis.call('SET', answered, ARGV[10], 'EX', ttl)
return {1, envelope.id, target}
