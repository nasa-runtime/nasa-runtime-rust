
if redis.call('HGET', KEYS[1], 'planned') ~= ARGV[10]
    or redis.call('HGET', KEYS[1], 'uncertain') ~= ARGV[11] then
    return {'CONFLICT', 'FORCE_PLAN'}
end
redis.call('HINCRBY', KEYS[1], 'version', 1)
redis.call('HSET', KEYS[1], 'state', 'ForcePublishing', 'owner_holder', ARGV[1], 'transition_operation_id', ARGV[8])
-- 返回持久整数原文，避免大计数已认领后才因科学计数法无法解析而中断。
return {'OK', redis.call('HGET', KEYS[1], 'version')}
