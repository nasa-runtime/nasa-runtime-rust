
if redis.call('HGET', KEYS[1], 'planned') ~= ARGV[10]
    or redis.call('HGET', KEYS[1], 'uncertain') ~= ARGV[11] then
    return {'CONFLICT', 'FORCE_PLAN'}
end
local current = redis.call('HGET', KEYS[1], ARGV[12])
if (ARGV[13] == '0' and current) or (ARGV[13] == '1' and current ~= ARGV[14]) then
    return {'CONFLICT', 'FORCE_TARGET'}
end
redis.call('HSET', KEYS[1], ARGV[12], ARGV[15])
return {'OK', 1}
