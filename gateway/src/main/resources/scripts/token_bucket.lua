-- Two token buckets (tokens-per-minute and requests-per-minute) for one tenant, stored in one hash.
-- KEYS[1] = bucket hash
-- ARGV    = now_ms, tpm, rpm, cost, mode ('acquire' | 'adjust')
-- returns {allowed (1|0), retry_after_ms}
--
-- The caller's clock is passed in (instead of redis TIME) so the script stays deterministic for replication.
-- Clock skew between gateway nodes is tolerated: time never moves backwards for a bucket (ts = max(ts, now)).
local key  = KEYS[1]
local now  = tonumber(ARGV[1])
local tpm  = tonumber(ARGV[2])
local rpm  = tonumber(ARGV[3])
local cost = tonumber(ARGV[4])
local mode = ARGV[5]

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

if mode == 'acquire' then
  local wait = 0
  local t, tts, r, rts
  if tpm > 0 then
    t, tts = load('tpm', tpm)
    local need = math.min(cost, tpm)
    if t < need then wait = math.max(wait, math.ceil((need - t) * 60000 / tpm)) end
  end
  if rpm > 0 then
    r, rts = load('rpm', rpm)
    if r < 1 then wait = math.max(wait, math.ceil((1 - r) * 60000 / rpm)) end
  end
  if wait > 0 then
    return {0, wait}
  end
  if tpm > 0 then save('tpm', t - math.min(cost, tpm), tts) end
  if rpm > 0 then save('rpm', r - 1, rts) end
  redis.call('PEXPIRE', key, 120000)
  return {1, 0}
end

-- adjust: positive cost charges more (balance may go negative), negative cost refunds
if tpm > 0 then
  local t, tts = load('tpm', tpm)
  save('tpm', math.min(tpm, t - cost), tts)
  redis.call('PEXPIRE', key, 120000)
end
return {1, 0}
