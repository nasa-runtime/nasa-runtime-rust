
if redis.call('HGET', KEYS[1], 'planned') ~= ARGV[10] then
    return {'CONFLICT', 'PLANNED'}
end
redis.call('HSET', KEYS[1], 'uncertain', ARGV[11], 'state', ARGV[12])
return {'OK', 1}
