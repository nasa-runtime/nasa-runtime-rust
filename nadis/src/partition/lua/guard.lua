
-- KEYS 为 marker、锁、fence、隔离区、索引、目标 Stream；ARGV 前九项绑定持有权、批次、操作与状态。
-- 类型读取和全部拒绝条件先于操作正文，避免 Lua 不回滚时出现已写入却因旧证据继续失败的状态。
for i = 1, 5 do
    local kind = redis.call('TYPE', KEYS[i])['ok']
    local expected = 'hash'
    if i == 5 then
        expected = 'string'
    end
    if kind ~= 'none' and kind ~= expected then
        return {'PROTOCOL', 'KEY_TYPE'}
    end
end
if redis.call('HEXISTS', KEYS[2], ARGV[1]) == 0 then
    return {'OWNERSHIP', 'NOT_HOLDER'}
end
if ARGV[2] == '1' then
    if redis.call('HGET', KEYS[3], 'state') ~= 'Ready' then
        return {'OWNERSHIP', 'FENCE_NOT_READY'}
    end
    if redis.call('HGET', KEYS[3], 'round') ~= ARGV[3] then
        return {'OWNERSHIP', 'ROUND_MISMATCH'}
    end
    if redis.call('HGET', KEYS[3], 'nonce') ~= ARGV[4] then
        return {'OWNERSHIP', 'NONCE_MISMATCH'}
    end
    if redis.call('HGET', KEYS[3], 'c:' .. ARGV[5]) ~= ARGV[6] then
        return {'OWNERSHIP', 'STALE_STAMP'}
    end
end
if redis.call('HGET', KEYS[1], 'park_id') ~= ARGV[7]
    or redis.call('HGET', KEYS[1], 'state') ~= ARGV[9] then
    return {'CONFLICT', 'BATCH_OR_STATE'}
end
-- 认领计数不能从负值继续累加，否则可能先改变状态、再因无符号响应解析失败留下半完成意图。
if ARGV[9] == 'Parked' or ARGV[9] == 'ResumeIndeterminate' then
    local version = redis.call('HGET', KEYS[1], 'version')
    if version and string.sub(version, 1, 1) == '-' then
        return {'PROTOCOL', 'VERSION'}
    end
end
local index = redis.call('GET', KEYS[5])
if index and index ~= ARGV[7] then
    return {'CONFLICT', 'INDEX'}
end
-- 终态补清理与新转换认领由当前 owner 授权；已进入发布阶段后必须保持原操作，旧空身份保留续作兼容。
if ARGV[9] ~= 'Resumed' and ARGV[9] ~= 'Dlqed' and ARGV[9] ~= 'Dropped'
    and ARGV[9] ~= 'Parked' and ARGV[9] ~= 'ResumeIndeterminate' then
    local operation = redis.call('HGET', KEYS[1], 'transition_operation_id')
    if operation and operation ~= '' and operation ~= ARGV[8] then
        return {'CONFLICT', 'OPERATION'}
    end
end
