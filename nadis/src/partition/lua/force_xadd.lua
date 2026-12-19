
if redis.call('HGET', KEYS[1], 'planned') ~= ARGV[10]
    or redis.call('HGET', KEYS[1], 'uncertain') ~= ARGV[11]
    or redis.call('HGET', KEYS[1], ARGV[12]) ~= ARGV[13] then
    return {'CONFLICT', 'FORCE_TARGET'}
end
return {'OK', redis.call('XADD', KEYS[6], ARGV[13], ARGV[14], ARGV[15])}
