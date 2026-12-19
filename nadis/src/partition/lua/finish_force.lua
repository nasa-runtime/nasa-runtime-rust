
if redis.call('HGET', KEYS[1], 'planned') ~= ARGV[10]
    or redis.call('HGET', KEYS[1], 'uncertain') ~= ARGV[11] then
    return {'CONFLICT', 'FORCE_PLAN'}
end
local targets = cjson.decode(ARGV[12])
for _, target in ipairs(targets) do
    local current = redis.call('HGET', KEYS[1], target[1])
    if (target[2] == cjson.null and current)
        or (target[2] ~= cjson.null and current ~= target[2]) then
        return {'CONFLICT', 'FORCE_TARGET'}
    end
end
redis.call('HSET', KEYS[1], 'forced', '1', 'force_audit', ARGV[13], 'new_ids', ARGV[14], 'state', 'Resumed')
redis.call('DEL', KEYS[4], KEYS[5])
redis.call('EXPIRE', KEYS[1], 86400)
return {'OK', 1}
