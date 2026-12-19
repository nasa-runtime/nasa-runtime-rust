
redis.call('HINCRBY', KEYS[1], 'version', 1)
redis.call('HSET', KEYS[1], 'state', 'ResumePublishing', 'owner_holder', ARGV[1], 'transition_operation_id', ARGV[8])
-- 从持久字符串返回精确计数，避免 Lua 数值转换丢失大整数精度或产生科学计数法。
return {'OK', redis.call('HGET', KEYS[1], 'version')}
