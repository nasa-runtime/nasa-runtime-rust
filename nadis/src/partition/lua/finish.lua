
if redis.call('HGET', KEYS[1], 'planned') ~= ARGV[10] then
    return {'CONFLICT', 'PLANNED'}
end
redis.call('HSET', KEYS[1], 'new_ids', ARGV[11], 'state', ARGV[12])
redis.call('DEL', KEYS[4], KEYS[5])
redis.call('EXPIRE', KEYS[1], 86400)
return {'OK', 1}
