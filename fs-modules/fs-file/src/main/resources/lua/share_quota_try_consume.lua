-- Atomic quota check & increment for maxDownloadCount / maxViewCount (zero oversell).
-- KEYS[1] = counter key (docvault:share:dl:cnt:{shareId} or docvault:share:vw:cnt:{shareId})
-- ARGV[1] = dbBaselineCount (initial DB count if key does not exist yet)
-- ARGV[2] = maxLimit (must be > 0)
-- ARGV[3] = ttlSeconds
-- Returns: newCount (> 0) if allowed, or -1 if limit already reached.

local baseline = tonumber(ARGV[1] or '0')
local maxLimit = tonumber(ARGV[2] or '0')
local ttlSeconds = tonumber(ARGV[3] or '604800')

if maxLimit <= 0 then
    return 0
end

if redis.call('EXISTS', KEYS[1]) == 0 then
    redis.call('SET', KEYS[1], baseline, 'EX', ttlSeconds)
end

local current = tonumber(redis.call('GET', KEYS[1]) or '0')
if current >= maxLimit then
    return -1
end

local updated = redis.call('INCR', KEYS[1])
if redis.call('TTL', KEYS[1]) < 0 then
    redis.call('EXPIRE', KEYS[1], ttlSeconds)
end

return updated
