-- A token bucket, the Redis side of TokenBucket.kt's take and peek, with the same arithmetic in the same order.
-- KEYS[1]: the bucket. ARGV[1]: its limit. ARGV[2]: its window in microseconds. ARGV[3]: 1 to take a token, 0 to look.
-- Time is Redis's own, so every edge instance counts on one clock.
-- Returns {allowed (1 or 0), whole tokens remaining, microseconds until full, microseconds until one token, now in
-- microseconds}.
local limit = tonumber(ARGV[1])
local window = tonumber(ARGV[2])
local cost = tonumber(ARGV[3])

local time = redis.call('TIME')
local now = tonumber(time[1]) * 1000000 + tonumber(time[2])

local tokens = limit
local state = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
if state[1] and state[2] then
  local elapsed = math.max(0, now - tonumber(state[2]))
  tokens = math.min(limit, tonumber(state[1]) + elapsed * limit / window)
end

local allowed = 0
if tokens >= 1 then
  allowed = 1
end

if cost > 0 then
  if allowed == 1 then
    tokens = tokens - 1
  end
  redis.call('HSET', KEYS[1], 'tokens', string.format('%.17g', tokens), 'ts', string.format('%.0f', now))
  -- A bucket that has refilled is the same as no bucket, so it can go then (plus a second to spare).
  redis.call('PEXPIRE', KEYS[1], math.ceil((limit - tokens) * window / limit / 1000) + 1000)
end

local retry = 0
if tokens < 1 then
  retry = math.ceil((1 - tokens) * window / limit)
end
local reset = math.ceil((limit - tokens) * window / limit)

return {allowed, math.floor(tokens), reset, retry, now}
