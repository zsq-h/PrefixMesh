local debit = tonumber(redis.call('GET', KEYS[2]))
if not debit or debit < 0 then return 0 end
local now = redis.call('TIME')
local ms = now[1] * 1000 + math.floor(now[2] / 1000)
local rpm, tpm, actual = tonumber(ARGV[1]), tonumber(ARGV[2]), tonumber(ARGV[3])
local state = redis.call('HMGET', KEYS[1], 'r', 't', 'ms')
local elapsed = math.max(0, ms - (tonumber(state[3]) or ms))
local r = math.min(rpm, (tonumber(state[1]) or rpm) + elapsed * rpm / 60000)
local t = math.min(tpm, (tonumber(state[2]) or tpm) + elapsed * tpm / 60000)
t = math.max(-0.1 * tpm, math.min(tpm, t + debit - actual))
redis.call('HSET', KEYS[1], 'r', r, 't', t, 'ms', ms)
redis.call('PEXPIRE', KEYS[1], 1800000)
redis.call('SET', KEYS[2], -1, 'PX', 1800000)
return 1

