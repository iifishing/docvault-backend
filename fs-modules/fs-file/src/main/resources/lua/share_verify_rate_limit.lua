-- Sliding-window rate limiter for share extraction code verification (anti brute-force).
-- KEYS[1] = ZSET key (docvault:share:verify:rl:{shareId}:{clientIp})
-- ARGV[1] = nowMillis
-- ARGV[2] = windowMillis (e.g. 60000)
-- ARGV[3] = maxAttempts (dynamic from Nacos share.verifyCodeMaxAttemptsPerMin)
-- ARGV[4] = uniqueMember (request UUID)
-- Returns: {allowed (1 or 0), currentCount}

local now = tonumber(ARGV[1])
local window = tonumber(ARGV[2])
local maxAttempts = tonumber(ARGV[3])
local member = ARGV[4]

redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', now - window)
local current = redis.call('ZCARD', KEYS[1])

if current >= maxAttempts then
    return {0, current}
end

redis.call('ZADD', KEYS[1], now, member)
local ttlSeconds = math.ceil(window / 1000) + 5
redis.call('EXPIRE', KEYS[1], ttlSeconds)

return {1, current + 1}
