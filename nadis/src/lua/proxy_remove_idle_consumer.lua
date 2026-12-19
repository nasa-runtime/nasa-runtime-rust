
local pending = redis.call('XPENDING', KEYS[1], ARGV[1], '-', '+', 1, ARGV[2])
if type(pending) ~= 'table' then
    return redis.error_reply('PROXY pending reply is invalid')
end
if next(pending) ~= nil then
    return 1
end
local removed = redis.call('XGROUP', 'DELCONSUMER', KEYS[1], ARGV[1], ARGV[2])
if removed ~= 0 then
    return redis.error_reply('PROXY consumer deletion reply is invalid')
end
return 0
