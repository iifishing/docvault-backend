-- Atomically writes a ShareCacheSnapshot JSON to L2 Redis ONLY IF the share's monotonic
-- version key still equals expectedVersion (or is absent when expectedVersion == 0).
-- Prevents stale DB reads from overwriting a newer cancel/update invalidation.
--
-- KEYS[1] = version key (docvault:share:ver:{shareId})
-- KEYS[2] = cache key   (docvault:share:meta:{shareId})
-- ARGV[1] = expectedVersion (integer string)
-- ARGV[2] = payload JSON
-- ARGV[3] = ttlSeconds
-- Returns: 1 if written, 0 if rejected due to version mismatch.

local currentVer = tonumber(redis.call('GET', KEYS[1]) or '0')
local expectedVer = tonumber(ARGV[1] or '0')

if currentVer ~= expectedVer then
    return 0
end

local ttl = tonumber(ARGV[3] or '300')
if ttl < 5 then
    ttl = 5
end

redis.call('SET', KEYS[2], ARGV[2], 'EX', ttl)
return 1
