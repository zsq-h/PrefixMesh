local now = redis.call('TIME')
local ms = now[1] * 1000 + math.floor(now[2] / 1000)
local rpm, tpm, debit = tonumber(ARGV[1]), tonumber(ARGV[2]), tonumber(ARGV[3])
local state = redis.call('HMGET', KEYS[1], 'r', 't', 'ms')
local elapsed = math.max(0, ms - (tonumber(state[3]) or ms))
local r = math.min(rpm, (tonumber(state[1]) or rpm) + elapsed * rpm / 60000)
local t = math.min(tpm, (tonumber(state[2]) or tpm) + elapsed * tpm / 60000)
if redis.call('EXISTS', KEYS[2]) == 1 then return {1, 0} end
if r < 1 or t < debit then
  return {0, math.max(1, math.ceil(math.max((1-r) / rpm, (debit-t) / tpm) * 60))}
end
redis.call('HSET', KEYS[1], 'r', r - 1, 't', t - debit, 'ms', ms)
redis.call('PEXPIRE', KEYS[1], 1800000)
redis.call('SET', KEYS[2], debit, 'PX', 1800000)
return {1, 0}

