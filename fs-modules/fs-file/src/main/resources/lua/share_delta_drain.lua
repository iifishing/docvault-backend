-- Atomically reads all field-value pairs from a delta hash and deletes the key
-- so concurrent HINCRBY writes start cleanly in the next aggregation window.
-- KEYS[1] = delta hash key (docvault:share:delta:view or docvault:share:delta:download)
-- Returns: flat array {field1, val1, field2, val2, ...}

local entries = redis.call('HGETALL', KEYS[1])
if #entries > 0 then
    redis.call('DEL', KEYS[1])
end
return entries
