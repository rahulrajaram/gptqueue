import { createHash, randomUUID } from "node:crypto";
import type { Redis } from "ioredis";
import { SESSION_KEYS, ACTOR_KEYS, CLAIM_KEYS, SYSTEM_SENDER } from "./keys.js";

const digest = (value: string): string => createHash("sha256").update(value).digest("hex");
const LUA = `
local action, name, expected, token = ARGV[1], ARGV[2], ARGV[3], ARGV[4]
local registry, retired, forward = KEYS[1], KEYS[2], KEYS[3]
local function typeok(k, want) local t=redis.call('TYPE',k).ok; return t=='none' or t==want end
-- SCAN runs inside the atomic script. Refuse large databases before inspecting
-- them; a client timeout cannot interrupt Lua already running on Redis.
if redis.call('DBSIZE') > 25000 then return 'keyspace_too_large' end
if not typeok(KEYS[6],'stream') then return 'unexpected_key_type' end
if not typeok(KEYS[5],'hash') then return 'unexpected_key_type' end
if redis.call('HLEN',KEYS[5]) > 100000 then return 'claims_too_large' end
if not typeok('gptq:agent-sessions:'..name,'set') then return 'unexpected_key_type' end
if redis.call('SCARD','gptq:agent-sessions:'..name) > 1000 then return 'sessions_too_large' end
local function fingerprint(k) return redis.sha1hex(redis.call('DUMP',k) or '') end
local function preserved(sids)
  local keys={'gptq:meta:'..name,'gptq:inbox-events:'..name,'gptq:inbox-trace:'..name}
  for _,sid in ipairs(sids) do keys[#keys+1]='gptq:session:'..sid end
  local result={}
  for _,k in ipairs(keys) do result[#result+1]=fingerprint(k) end
  return result
end
if action == 'apply' or action == 'preflight' then
  if redis.call('HGET',registry,name) ~= expected then return 'generation_changed' end
  if redis.call('EXISTS',retired)==1 or redis.call('EXISTS',forward)==1 then return 'already_retired_or_forwarded' end
  if not typeok(registry,'hash') or not typeok(retired,'string') or not typeok(forward,'string')
    or not typeok('gptq:agent-sessions:'..name,'set') or not typeok('gptq:q:'..name,'list')
    or not typeok('gptq:registry:pending','hash') or not typeok('gptq:registry:restore','hash')
    or not typeok('gptq:provisional-identities','set')
    or not typeok(KEYS[4],'hash') or not typeok(KEYS[5],'hash') then return 'unexpected_key_type' end
  if redis.call('LLEN','gptq:q:'..name)>0 then return 'mail_waiting' end
  if redis.call('HEXISTS',KEYS[4],name)==1 then return 'durable_actor' end
  if redis.call('HEXISTS','gptq:registry:pending',name)==1 or redis.call('HEXISTS','gptq:registry:restore',name)==1 then return 'registration_in_flight' end
  if redis.call('SISMEMBER','gptq:provisional-identities',name)==1 then return 'provisional_identity' end
  if redis.call('EXISTS','gptq:heartbeat:'..name)==1 or redis.call('EXISTS','gptq:runtime-binding:'..name)==1 then return 'live_identity' end
  if redis.call('EXISTS','gptq:agent:'..name)==1 then return 'legacy_agent_hash' end
  if redis.call('EXISTS','gptq:activation:'..name)==1 or redis.call('EXISTS','gptq:agent-profile:'..name)==1
    or redis.call('EXISTS','gptq:outbound-activity:'..name)==1 or redis.call('EXISTS','gptq:wake-lease:'..name)==1
    or redis.call('EXISTS','gptq:claims-index:'..name)==1 or redis.call('EXISTS','gptq:watchdog:sent:'..name)==1
    or redis.call('EXISTS','gptq:turn-state:'..name)==1 then return 'correlated_state' end
  if redis.call('EXISTS','gptq:dlq:'..name)==1 or redis.call('EXISTS','gptq:dlq-dropped:'..name)==1
    or redis.call('EXISTS','gptq:dlq-reason:'..name)==1 or redis.call('EXISTS','gptq:dlq-notice-pending:'..name)==1
    or redis.call('EXISTS','gptq:dlq-notice-overflow:'..name)==1 or redis.call('EXISTS','gptq:dlq-notice-window:'..name)==1
    or redis.call('EXISTS','gptq:dlq-notice-collisions:'..name)==1 then return 'dead_letter_state' end
  if redis.call('EXISTS','gptq:experimental-wrapper-claim:'..ARGV[6])==1 then return 'wrapper_claim' end
  local sids=redis.call('SMEMBERS','gptq:agent-sessions:'..name); table.sort(sids)
  local sidset={}; for _,sid in ipairs(sids) do sidset[sid]=true end
  for _,sid in ipairs(sids) do
    if redis.call('EXISTS','gptq:lease:'..sid)==1 then return 'live_lease' end
    local sk='gptq:session:'..sid; local st=redis.call('TYPE',sk).ok
    if st~='none' and st~='hash' then return 'unexpected_key_type' end
    if st=='hash' and redis.call('HGET',sk,'agent_name')~=name then return 'session_owner_mismatch' end
  end
  -- Conservatively reject any route/correlation key whose exact owner is this name,
  -- plus reverse references and all records resolved through this mailbox.
  local cur='0'; repeat local p=redis.call('SCAN',cur,'MATCH','gptq:*','COUNT',1000); cur=p[1]
    for _,k in ipairs(p[2]) do
      if string.sub(k,1,#'gptq:runtime-mailbox:')=='gptq:runtime-mailbox:' then
        if redis.call('TYPE',k).ok~='string' then return 'unexpected_key_type' end
        local v=redis.call('GET',k); local ok,m=pcall(cjson.decode,v or '')
        if ok and type(m)=='table' and m.agent==name then return 'runtime_mapping_reference' end
        if not ok or type(m)~='table' or type(m.agent)~='string' then return 'unreadable_runtime_mapping' end
      elseif string.sub(k,1,#'gptq:session:')=='gptq:session:' then
        local t=redis.call('TYPE',k).ok; if t~='hash' then return 'unexpected_key_type' end
        if redis.call('HGET',k,'agent_name')==name then
          local sid=string.sub(k,#'gptq:session:'+1)
          if redis.call('SISMEMBER','gptq:agent-sessions:'..name,sid)==0 then return 'session_outside_snapshot' end
          if redis.call('EXISTS','gptq:lease:'..sid)==1 then return 'live_lease' end
        end
      elseif string.sub(k,1,#'gptq:outstanding:')=='gptq:outstanding:' or string.sub(k,1,#'gptq:rc:')=='gptq:rc:' or string.sub(k,1,#'gptq:idempotency:')=='gptq:idempotency:' then
        local prefix=string.sub(k,1,#'gptq:outstanding:')=='gptq:outstanding:' and 'gptq:outstanding:' or
          (string.sub(k,1,#'gptq:rc:')=='gptq:rc:' and 'gptq:rc:' or 'gptq:idempotency:')
        local rest=string.sub(k,#prefix+1); if rest==name or string.sub(rest,1,#name+1)==name..':' then return 'correlation_reference' end
        if prefix=='gptq:idempotency:' and string.find(rest,':to='..ARGV[7]..':',1,true) then return 'correlation_reference' end
        if prefix=='gptq:outstanding:' then
          if redis.call('TYPE',k).ok~='string' then return 'unexpected_key_type' end
          if redis.call('GET',k)==name then return 'incoming_outstanding' end
        end
      elseif k=='gptq:claims' then
        if redis.call('TYPE',k).ok~='hash' then return 'unexpected_key_type' end
        local rows=redis.call('HGETALL',k)
        for i=2,#rows,2 do
          local v=rows[i]; local ok,m=pcall(cjson.decode,v)
          if ok and type(m)=='table' and type(m.actor_id)=='string' then
            if m.actor_id==name then return 'claim_reference' end
            if type(m.session_id)=='string' and sidset[m.session_id] then return 'claim_reference' end
          elseif string.find(v,name,1,true) then return 'claim_reference' end
        end
      elseif string.sub(k,1,#'gptq:task-ledger:')=='gptq:task-ledger:' or string.sub(k,1,#'gptq:task-answered:')=='gptq:task-answered:' then
        if redis.call('TYPE',k).ok~='string' then return 'unexpected_key_type' end
        if string.sub(k,1,#'gptq:task-ledger:')=='gptq:task-ledger:' then
          local v=redis.call('GET',k); local ok,m=pcall(cjson.decode,v or '')
          if ok and type(m)=='table' and (m.from==name or m.to==name) then return 'correlation_reference' end
          if not ok or type(m)~='table' or type(m.from)~='string' or type(m.to)~='string' then return 'unreadable_task_ledger' end
        end
      elseif string.sub(k,1,#'gptq:forward:')=='gptq:forward:' and k ~= forward then
        if redis.call('TYPE',k).ok~='string' then return 'unexpected_key_type' end
        if redis.call('GET',k)=='to:'..name then return 'reverse_route_reference' end
      end
    end
  until cur=='0'
  local snapshot=preserved(sids)
  local state=redis.sha1hex(cjson.encode({sids=sids,snapshot=snapshot}))
  if action == 'preflight' then return 'ready:'..state end
  if state~=ARGV[8] then return 'state_changed' end
  redis.call('HDEL',registry,name); redis.call('SET',retired,cjson.encode({token=token,registry=expected,generation=ARGV[5],sids=sids,snapshot=snapshot})); redis.call('SET',forward,'retired')
  redis.call('XADD',KEYS[6],'MAXLEN','~',1000,'*','event','identity_retired','name',name,'token',token,'registry_sha256',ARGV[5])
  return 'applied'
elseif action == 'undo' then
  local saved=redis.call('GET',retired); local ok,record=pcall(cjson.decode,saved or '{}')
  if not ok or type(record)~='table' or type(record.registry)~='string' or type(record.sids)~='table' or type(record.snapshot)~='table'
    or record.token~=token or record.generation~=ARGV[5] or redis.call('GET',forward) ~= 'retired' then return 'retirement_changed' end
  if not typeok(registry,'hash') or not typeok(retired,'string') or not typeok(forward,'string')
    or not typeok('gptq:agent-sessions:'..name,'set') or not typeok('gptq:q:'..name,'list')
    or not typeok('gptq:registry:pending','hash') or not typeok('gptq:registry:restore','hash')
    or not typeok('gptq:provisional-identities','set')
    or not typeok(KEYS[4],'hash') or not typeok(KEYS[5],'hash') then return 'unexpected_key_type' end
  local current=redis.call('SMEMBERS','gptq:agent-sessions:'..name); table.sort(current)
  local sidset={}; for _,sid in ipairs(current) do sidset[sid]=true end
  if #current~=#record.sids then return 'state_changed' end
  for i,sid in ipairs(current) do if sid~=record.sids[i] or redis.call('EXISTS','gptq:lease:'..sid)==1 then return 'state_changed' end end
  local snapshot=preserved(current)
  if #snapshot~=#record.snapshot then return 'state_changed' end
  for i,value in ipairs(snapshot) do if value~=record.snapshot[i] then return 'state_changed' end end
  if redis.call('HEXISTS',registry,name)==1
    or redis.call('HEXISTS','gptq:registry:pending',name)==1 or redis.call('HEXISTS','gptq:registry:restore',name)==1 then return 'state_changed' end
  if redis.call('SISMEMBER','gptq:provisional-identities',name)==1 then return 'state_changed' end
  if redis.call('LLEN','gptq:q:'..name)>0 or redis.call('HEXISTS',KEYS[4],name)==1
    or redis.call('EXISTS','gptq:heartbeat:'..name)==1 or redis.call('EXISTS','gptq:runtime-binding:'..name)==1
    or redis.call('EXISTS','gptq:activation:'..name)==1 or redis.call('EXISTS','gptq:agent-profile:'..name)==1
    or redis.call('EXISTS','gptq:outbound-activity:'..name)==1 or redis.call('EXISTS','gptq:wake-lease:'..name)==1
    or redis.call('EXISTS','gptq:claims-index:'..name)==1 or redis.call('EXISTS','gptq:watchdog:sent:'..name)==1
    or redis.call('EXISTS','gptq:turn-state:'..name)==1 then return 'state_changed' end
  if redis.call('EXISTS','gptq:agent:'..name)==1 or redis.call('EXISTS','gptq:dlq:'..name)==1
    or redis.call('EXISTS','gptq:dlq-dropped:'..name)==1 or redis.call('EXISTS','gptq:dlq-reason:'..name)==1
    or redis.call('EXISTS','gptq:dlq-notice-pending:'..name)==1 or redis.call('EXISTS','gptq:dlq-notice-overflow:'..name)==1
    or redis.call('EXISTS','gptq:dlq-notice-window:'..name)==1 or redis.call('EXISTS','gptq:dlq-notice-collisions:'..name)==1 then return 'state_changed' end
  if redis.call('EXISTS','gptq:experimental-wrapper-claim:'..ARGV[6])==1 then return 'state_changed' end
  local cur='0'; repeat local p=redis.call('SCAN',cur,'MATCH','gptq:*','COUNT',1000); cur=p[1]
    for _,k in ipairs(p[2]) do
      if string.sub(k,1,#'gptq:runtime-mailbox:')=='gptq:runtime-mailbox:' then
        local t=redis.call('TYPE',k).ok; if t~='string' then return 'unexpected_key_type' end
        local v=redis.call('GET',k); local ok,m=pcall(cjson.decode,v or '')
        if not ok or type(m)~='table' or type(m.agent)~='string' then return 'unexpected_key_type' end
        if m.agent==name then return 'state_changed' end
      elseif string.sub(k,1,#'gptq:session:')=='gptq:session:' then
        if redis.call('TYPE',k).ok~='hash' then return 'unexpected_key_type' end
        if redis.call('HGET',k,'agent_name')==name and redis.call('SISMEMBER','gptq:agent-sessions:'..name,string.sub(k,#'gptq:session:'+1))==0 then return 'state_changed' end
      elseif string.sub(k,1,#'gptq:outstanding:')=='gptq:outstanding:' or string.sub(k,1,#'gptq:rc:')=='gptq:rc:' or string.sub(k,1,#'gptq:idempotency:')=='gptq:idempotency:' then
        local prefix=string.sub(k,1,#'gptq:outstanding:')=='gptq:outstanding:' and 'gptq:outstanding:' or
          (string.sub(k,1,#'gptq:rc:')=='gptq:rc:' and 'gptq:rc:' or 'gptq:idempotency:')
        local rest=string.sub(k,#prefix+1); if rest==name or string.sub(rest,1,#name+1)==name..':' then return 'state_changed' end
        if prefix=='gptq:idempotency:' and string.find(rest,':to='..ARGV[7]..':',1,true) then return 'state_changed' end
        if prefix=='gptq:outstanding:' then
          if redis.call('TYPE',k).ok~='string' then return 'unexpected_key_type' end
          if redis.call('GET',k)==name then return 'state_changed' end
        end
      elseif k=='gptq:claims' then
        if redis.call('TYPE',k).ok~='hash' then return 'unexpected_key_type' end
        local rows=redis.call('HGETALL',k)
        for i=2,#rows,2 do
          local v=rows[i]; local ok,m=pcall(cjson.decode,v)
          if ok and type(m)=='table' and type(m.actor_id)=='string' then
            if m.actor_id==name then return 'state_changed' end
            if type(m.session_id)=='string' and sidset[m.session_id] then return 'state_changed' end
          elseif string.find(v,name,1,true) then return 'state_changed' end
        end
      elseif string.sub(k,1,#'gptq:task-ledger:')=='gptq:task-ledger:' or string.sub(k,1,#'gptq:task-answered:')=='gptq:task-answered:' then
        if redis.call('TYPE',k).ok~='string' then return 'unexpected_key_type' end
        if string.sub(k,1,#'gptq:task-ledger:')=='gptq:task-ledger:' then
          local v=redis.call('GET',k); local ok,m=pcall(cjson.decode,v or '')
          if not ok or type(m)~='table' or type(m.from)~='string' or type(m.to)~='string' then return 'unexpected_key_type' end
          if m.from==name or m.to==name then return 'state_changed' end
        end
      elseif string.sub(k,1,#'gptq:forward:')=='gptq:forward:' and k~=forward then
        if redis.call('TYPE',k).ok~='string' then return 'unexpected_key_type' end
        if redis.call('GET',k)=='to:'..name then return 'state_changed' end
      end
    end
  until cur=='0'
  redis.call('HSET',registry,name,record.registry); redis.call('DEL',retired,forward)
  redis.call('XADD',KEYS[6],'MAXLEN','~',1000,'*','event','identity_restored','name',name,'token',token,'registry_sha256',ARGV[5])
  return 'restored'
end
return 'invalid_action'
`;

export type ExactRetirementPlan = Readonly<{ name: string; registry_value: string; generation: string; token: string; state?: string }>;
export const planExactRetirement = async (redis: Redis, name: string, token?: string): Promise<ExactRetirementPlan | null> => {
  if (!name || name.includes("\0") || name === SYSTEM_SENDER) throw new Error("An exact non-reserved mailbox name is required");
  const raw = await redis.hget(SESSION_KEYS.registry, name);
  return raw === null ? null : Object.freeze({ name, registry_value: raw, generation: digest(raw), token: token ?? randomUUID() });
};
const assertPlan = (plan: ExactRetirementPlan, undo = false): void => {
  if (!plan.name || plan.name.includes("\0") || plan.name === SYSTEM_SENDER ||
      !/^[0-9a-f]{64}$/u.test(plan.generation) || !plan.token ||
      (!undo && digest(plan.registry_value) !== plan.generation)) throw new Error("Malformed exact retirement plan");
};
const keys = (plan: ExactRetirementPlan) => [SESSION_KEYS.registry, SESSION_KEYS.retired(plan.name), SESSION_KEYS.forward(plan.name), ACTOR_KEYS.profiles, CLAIM_KEYS.claims, SESSION_KEYS.identityAudit] as const;

export const applyExactRetirement = async (redis: Redis, plan: ExactRetirementPlan): Promise<string> => {
  assertPlan(plan);
  if (!plan.state || !/^[0-9a-f]{40}$/u.test(plan.state)) return "state_required";
  return String(await redis.eval(LUA, 6, ...keys(plan), "apply", plan.name, plan.registry_value, plan.token, plan.generation, digest(plan.name), encodeURIComponent(plan.name), plan.state));
};
export const preflightExactRetirement = async (redis: Redis, plan: ExactRetirementPlan): Promise<string> => {
  assertPlan(plan);
  return String(await redis.eval(LUA, 6, ...keys(plan), "preflight", plan.name, plan.registry_value, plan.token, plan.generation, digest(plan.name), encodeURIComponent(plan.name)));
};
export const undoExactRetirement = async (redis: Redis, plan: ExactRetirementPlan): Promise<string> => {
  assertPlan(plan, true);
  return String(await redis.eval(LUA, 6, ...keys(plan), "undo", plan.name, "", plan.token, plan.generation, digest(plan.name), encodeURIComponent(plan.name)));
};
