
local lock_type = redis.call('TYPE', KEYS[1])['ok']
local stream_type = redis.call('TYPE', KEYS[2])['ok']
if lock_type ~= 'none' and lock_type ~= 'hash' then
    return {'PROTOCOL', 0}
end
if stream_type ~= 'none' and stream_type ~= 'stream' then
    return {'PROTOCOL', 0}
end
if redis.call('HEXISTS', KEYS[1], ARGV[1]) == 0 then
    return {'NOT_HOLDER', 0}
end
return {'OK', redis.call('XACK', KEYS[2], ARGV[2], ARGV[3])}
