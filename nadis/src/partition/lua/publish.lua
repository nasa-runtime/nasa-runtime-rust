
if redis.call('HGET', KEYS[1], 'planned') ~= ARGV[10] then
    return {'CONFLICT', 'PLANNED'}
end
return {'OK', redis.call('XADD', KEYS[6], ARGV[11], ARGV[12], ARGV[13])}
