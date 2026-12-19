
-- 残缺或无期限的已有标记不能覆盖，否则迟到登记可能改变已经执行过的目标次数。
if redis.call('EXISTS', KEYS[1]) ~= 0 then
    local state = redis.call('HGET', KEYS[1], 'state')
    local intents = redis.call('HGET', KEYS[1], 'ids')
    if state ~= 'Pending' or intents == false or redis.call('PTTL', KEYS[1]) <= 0 then
        return {'CORRUPT'}
    end
    return {'FOUND', intents, redis.call('HGET', KEYS[1], 'request_ids')}
end
if ARGV[1] == 'load' then
    return {'MISSING'}
end
if ARGV[1] ~= 'create' then
    return {'CORRUPT'}
end
-- 全部已出 PEL 时没有需要持久化的意图，但仍须先检查是否存在并发登记的原操作。
if ARGV[2] == '[]' then
    return {'CREATED', ARGV[2], ARGV[3]}
end
redis.call('HSET', KEYS[1], 'ids', ARGV[2], 'request_ids', ARGV[3], 'state', 'Pending')
redis.call('PEXPIRE', KEYS[1], ARGV[4])
return {'CREATED', ARGV[2], ARGV[3]}
