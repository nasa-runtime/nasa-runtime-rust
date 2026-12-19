
redis.call('HINCRBY', KEYS[1], 'version', 1)
redis.call('HSET', KEYS[1], 'state', 'DlqPublishing', 'owner_holder', ARGV[1], 'transition_operation_id', ARGV[8])
-- Redis 保存的十进制字符串保留完整整数，不能由 Lua 浮点返回值重建认领计数。
return {'OK', redis.call('HGET', KEYS[1], 'version')}
