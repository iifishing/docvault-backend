-- KEYS[1]: download bitmap key (docvault:transfer:bitmap:down:{taskId})
-- KEYS[2]: transferred bytes counter key (docvault:transfer:bytes:{taskId})
-- ARGV[1]: chunkIndex (0-based integer)
-- ARGV[2]: chunkBytes (positive integer)
-- ARGV[3]: ttlSeconds (positive integer)
-- ARGV[4]: totalChunks (positive integer)
-- Returns: {isNewChunk (1|0), downloadedChunks, totalBytes, isCompleted (1|0)}

local chunkIdx = tonumber(ARGV[1])
local prevBit = redis.call('SETBIT', KEYS[1], chunkIdx, 1)

local totalBytes
if prevBit == 0 then
    totalBytes = redis.call('INCRBY', KEYS[2], tonumber(ARGV[2]))
else
    totalBytes = tonumber(redis.call('GET', KEYS[2]) or '0')
end

local ttl = tonumber(ARGV[3])
if ttl and ttl > 0 then
    redis.call('EXPIRE', KEYS[1], ttl)
    redis.call('EXPIRE', KEYS[2], ttl)
end

local downloadedChunks = redis.call('BITCOUNT', KEYS[1])
local totalChunks = tonumber(ARGV[4])
local isNew = (prevBit == 0) and 1 or 0
local isCompleted = (prevBit == 0 and downloadedChunks >= totalChunks) and 1 or 0

return {isNew, downloadedChunks, totalBytes, isCompleted}
