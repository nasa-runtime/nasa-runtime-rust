
if redis.call('HEXISTS', KEYS[2], ARGV[3]) == 0 then
    return 'NOT_HOLDER'
end
if ARGV[4] == '1' then
    if redis.call('HGET', KEYS[3], 'state') ~= 'Ready' then
        return 'FENCE_NOT_READY'
    end
    if redis.call('HGET', KEYS[3], 'round') ~= ARGV[5] then
        return 'ROUND_MISMATCH'
    end
    if redis.call('HGET', KEYS[3], 'nonce') ~= ARGV[6] then
        return 'NONCE_MISMATCH'
    end
    if redis.call('HGET', KEYS[3], 'c:' .. ARGV[7]) ~= ARGV[8] then
        return 'STALE_STAMP'
    end
end
-- 缺字段与旧空操作身份兼容，但已知身份被替换时必须重新取得接管依据。
if redis.call('HGET', KEYS[1], 'state') ~= ARGV[1]
    or redis.call('HGET', KEYS[1], 'park_id') ~= ARGV[9]
    or (redis.call('HGET', KEYS[1], 'transition_operation_id') or '') ~= ARGV[10] then
    return 'CONFLICT'
end
local index = redis.call('GET', KEYS[4])
if index and index ~= ARGV[9] then
    return 'CONFLICT'
end
-- 所有可能失败的读取在移交之前完成，防止损坏索引导致身份已覆写却无法继续。
redis.call('HSET', KEYS[1], 'transition_operation_id', ARGV[2])
return 'OK'
