-- Separate entry RPM and upstream TPM token buckets for one tenant, stored in one Redis hash.
-- KEYS[1] = bucket hash (relaygate:rl:{tenant})
-- KEYS[2] = optional per-request reservation key (relaygate:rl:{tenant}:r:<resId>, same {tenant} hash tag)
-- ARGV    = now_ms, tpm, rpm, cost, mode [, charge_if_missing]
--   mode: 'acquire_rpm' | 'acquire_tpm' | 'settle_tpm' | 'adjust_tpm'
-- returns {allowed (1|0), retry_after_ms, amount}
--
-- The caller's clock is passed in (instead of redis TIME) so the script stays deterministic for replication
-- and tests can inject a fixed clock. Clock skew between gateway nodes is tolerated via monotonic timestamps.
--
-- TTL is calculated from the time required to refill back to FULL capacity (+ 60s margin, minimum 120s),
-- and only ever extends an existing PTTL so concurrent writes on the same hash never shorten debt protection.
--
-- Per-reservation key KEYS[2] stores the exact reserved token count while in flight (10m TTL) and 'S' once
-- settled (60s TTL), making settle_tpm idempotent and allowing UNKNOWN fail-open outcomes to reconcile accurately:
--   - reservation present (number): settle delta = billable - reserved, mark 'S'
--   - reservation absent (never executed): never refund; if charge_if_missing == '1' and billable > 0, charge billable, mark 'S'
--   - reservation == 'S' (already settled): idempotent no-op
local key  = KEYS[1]
local res_key = KEYS[2]
local now  = tonumber(ARGV[1])
local tpm  = tonumber(ARGV[2])
local rpm  = tonumber(ARGV[3])
local cost = tonumber(ARGV[4])
local mode = ARGV[5]
local charge_if_missing = ARGV[6]

local MIN_TTL_MS = 120000
local MARGIN_MS  = 60000
local RES_TTL_MS = 600000
local SETTLED_TTL_MS = 60000

local function load(prefix, cap)
  local v = redis.call('HMGET', key, prefix .. ':t', prefix .. ':ts')
  local tokens = tonumber(v[1])
  local ts = tonumber(v[2])
  if tokens == nil or ts == nil then
    return cap, now
  end
  if now > ts then
    tokens = math.min(cap, tokens + (now - ts) * cap / 60000)
    ts = now
  end
  return tokens, ts
end

local function save(prefix, tokens, ts)
  redis.call('HMSET', key, prefix .. ':t', tostring(tokens), prefix .. ':ts', tostring(ts))
end

local function ttl_for(cap, tokens)
  if cap <= 0 or tokens >= cap then
    return MIN_TTL_MS
  end
  local full_ms = math.ceil((cap - tokens) * 60000 / cap)
  return math.max(MIN_TTL_MS, full_ms + MARGIN_MS)
end

local function extend_ttl(ttl_ms)
  local cur = redis.call('PTTL', key)
  if cur < ttl_ms then
    redis.call('PEXPIRE', key, ttl_ms)
  end
end

if mode == 'acquire_rpm' then
  if rpm <= 0 then
    return {1, 0, 0}
  end
  local r, rts = load('rpm', rpm)
  if r < 1 then
    return {0, math.ceil((1 - r) * 60000 / rpm), 0}
  end
  local next_r = r - 1
  save('rpm', next_r, rts)
  extend_ttl(ttl_for(rpm, next_r))
  return {1, 0, 1}
end

if mode == 'acquire_tpm' then
  if tpm <= 0 then
    return {1, 0, 0}
  end
  if res_key ~= nil and res_key ~= '' then
    local existing = redis.call('GET', res_key)
    if existing == 'S' then
      return {1, 0, 0}
    end
    if existing ~= false and existing ~= nil then
      return {1, 0, tonumber(existing)}
    end
  end
  local t, tts = load('tpm', tpm)
  local need = math.min(cost, tpm)
  if t < need then
    return {0, math.ceil((need - t) * 60000 / tpm), 0}
  end
  local next_t = t - need
  save('tpm', next_t, tts)
  extend_ttl(ttl_for(tpm, next_t))
  if res_key ~= nil and res_key ~= '' then
    redis.call('SET', res_key, tostring(need), 'PX', RES_TTL_MS)
  end
  return {1, 0, need}
end

if mode == 'settle_tpm' then
  if tpm <= 0 or res_key == nil or res_key == '' then
    return {1, 0, 0}
  end
  local existing = redis.call('GET', res_key)
  if existing == 'S' then
    return {1, 0, 0}
  end
  local delta = 0
  if existing ~= false and existing ~= nil then
    delta = cost - tonumber(existing)
  elseif charge_if_missing == '1' and cost > 0 then
    delta = cost
  end
  redis.call('SET', res_key, 'S', 'PX', SETTLED_TTL_MS)
  if delta ~= 0 then
    local t, tts = load('tpm', tpm)
    local next_t = math.min(tpm, t - delta)
    save('tpm', next_t, tts)
    extend_ttl(ttl_for(tpm, next_t))
  end
  return {1, 0, delta}
end

-- adjust_tpm: positive cost charges more (balance may go negative), negative cost refunds up to capacity
if tpm > 0 then
  local t, tts = load('tpm', tpm)
  local next_t = math.min(tpm, t - cost)
  save('tpm', next_t, tts)
  extend_ttl(ttl_for(tpm, next_t))
end
return {1, 0, cost}
