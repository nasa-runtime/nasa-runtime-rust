
-- KEYS 为 marker、锁、fence、隔离区、索引；ARGV 为 holder、fence 标记、轮次、nonce、分区、计数、批次、操作和阶段。
-- Lua 出错不回滚，先检查全部键类型和身份，避免删除后才因损坏字段中止。
for i = 1, 5 do
    local kind = redis.call('TYPE', KEYS[i])['ok']
    local expected = 'hash'
    if i == 5 then
        expected = 'string'
    end
    if kind ~= 'none' and kind ~= expected then
        return 'INVALID_TYPE'
    end
end
if redis.call('HEXISTS', KEYS[2], ARGV[1]) == 0 then
    return 'NOT_HOLDER'
end
if ARGV[2] == '1' then
    if redis.call('HGET', KEYS[3], 'state') ~= 'Ready' then
        return 'FENCE_NOT_READY'
    end
    if redis.call('HGET', KEYS[3], 'round') ~= ARGV[3] then
        return 'ROUND_MISMATCH'
    end
    if redis.call('HGET', KEYS[3], 'nonce') ~= ARGV[4] then
        return 'NONCE_MISMATCH'
    end
    if redis.call('HGET', KEYS[3], 'c:' .. ARGV[5]) ~= ARGV[6] then
        return 'STALE_STAMP'
    end
end
-- 当前批次和索引必须与捕获身份一致；缺索引允许终态清理或中断续作，异批次索引绝不能删除。
if redis.call('HGET', KEYS[1], 'park_id') ~= ARGV[7] then
    return 'BATCH_CONFLICT'
end
local index = redis.call('GET', KEYS[5])
if index and index ~= ARGV[7] then
    return 'INDEX_CONFLICT'
end
local state = redis.call('HGET', KEYS[1], 'state')
local operation = redis.call('HGET', KEYS[1], 'transition_operation_id')
if state ~= 'Dropping' and state ~= 'Dropped' and not (state == 'Parked' and ARGV[9] == 'claim') then
    return 'STATE_CONFLICT'
end
-- 旧记录缺操作身份时保留续作兼容；已登记的在途操作必须匹配，终态允许当前 owner 补清残留。
if state == 'Dropping' and operation and operation ~= '' and operation ~= ARGV[8] then
    return 'OPERATION_CONFLICT'
end
if ARGV[9] == 'claim' then
    if state == 'Parked' then
        -- 负计数不能被认领隐式转成合法批次，先拒绝，保留恢复数据与原状态。
        local version = redis.call('HGET', KEYS[1], 'version')
        if version and string.sub(version, 1, 1) == '-' then
            return 'INVALID_VERSION'
        end
        redis.call('HINCRBY', KEYS[1], 'version', 1)
        redis.call('HSET', KEYS[1], 'state', 'Dropping', 'owner_holder', ARGV[1], 'transition_operation_id', ARGV[8])
    end
    return 'OK'
end
if ARGV[9] ~= 'finish' then
    return 'INVALID_PHASE'
end
-- 权威复验与终态、删除、TTL 同脚本执行；先写终态，避免字段写入失败发生在恢复数据删除之后。
redis.call('HSET', KEYS[1], 'state', 'Dropped')
redis.call('DEL', KEYS[4], KEYS[5])
redis.call('EXPIRE', KEYS[1], 86400)
return 'OK'
