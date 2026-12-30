-- KEYS[1] = file reverse index set: docvault:rag:scache:file_rev:{ws}:{fileId}
-- KEYS[2] = file logical version counter: docvault:rag:file_ver:{ws}:{fileId}
-- ARGV[1] = entry key prefix: docvault:rag:scache:entry:{ws}:
-- ARGV[2] = index list key prefix: docvault:rag:scache:idx:{ws}:
-- Returns: { invalidatedEntryCount, newFileVersion }

local revKey = KEYS[1]
local verKey = KEYS[2]
local entryPrefix = ARGV[1]
local idxPrefix = ARGV[2]

local newVer = redis.call('INCR', verKey)
local members = redis.call('SMEMBERS', revKey)
local deleted = 0

if members ~= nil and #members > 0 then
    for _, member in ipairs(members) do
        local sep = string.find(member, '|', 1, true)
        if sep ~= nil then
            local scopeHash = string.sub(member, 1, sep - 1)
            local entryId = string.sub(member, sep + 1)
            local entryKey = entryPrefix .. scopeHash .. ':' .. entryId
            local idxKey = idxPrefix .. scopeHash
            local delRes = redis.call('DEL', entryKey)
            if delRes ~= nil and delRes > 0 then
                deleted = deleted + 1
            end
            redis.call('LREM', idxKey, 0, entryId)
        end
    end
    redis.call('DEL', revKey)
end

return { deleted, newVer }
