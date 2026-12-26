-- KEYS[1]: upload bitmap key (docvault:transfer:bitmap:up:{taskId})
-- KEYS[2]: upload etags hash key (docvault:transfer:etags:{taskId})
-- KEYS[3]: transferred bytes counter key (docvault:transfer:bytes:{taskId})
-- ARGV[1]: chunkIndex (0-based integer)
-- ARGV[2]: eTag string
-- ARGV[3]: chunkBytes (positive integer)
-- ARGV[4]: ttlSeconds (positive integer)
-- ARGV[5]: totalChunks (positive integer)
-- Returns: {isNewChunk (1|0), uploadedChunks, totalBytes, shouldTriggerMerge (1|0)}

local chunkIdx = tonumber(ARGV[1])
local prevBit = redis.call('SETBIT', KEYS[1], chunkIdx, 1)
redis.call('HSET', KEYS[2], ARGV[1], ARGV[2])

local totalBytes
if prevBit == 0 then
    totalBytes = redis.call('INCRBY', KEYS[3], tonumber(ARGV[3]))
else
    totalBytes = tonumber(redis.call('GET', KEYS[3]) or '0')
end

local ttl = tonumber(ARGV[4])
if ttl and ttl > 0 then
    redis.call('EXPIRE', KEYS[1], ttl)
    redis.call('EXPIRE', KEYS[2], ttl)
    redis.call('EXPIRE', KEYS[3], ttl)
end

local uploadedChunks = redis.call('BITCOUNT', KEYS[1])
local totalChunks = tonumber(ARGV[5])
local isNew = (prevBit == 0) and 1 or 0
local shouldTriggerMerge = (prevBit == 0 and uploadedChunks == totalChunks) and 1 or 0

return {isNew, uploadedChunks, totalBytes, shouldTriggerMerge}
