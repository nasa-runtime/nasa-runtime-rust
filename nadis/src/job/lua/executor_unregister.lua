-- 仅完整匹配基础调用的键和参数布局时使用基础合同，扩展请求始终复验所携带的权威材料。
if not (#KEYS >= 3 and (#KEYS - 3) % 2 == 0 and #ARGV == 1) then
    -- 业务作用：按冻结身份和全部Worker坐标撤销执行器及能力残留，主记录缺席也不能遗漏已知索引。
    -- KEYS沿用executors、executor、GC及每个Worker的members/metadata对；ARGV为executor、node、startup、application四项。
    -- 返回OK、NOT_FOUND、STALE_EXECUTOR或STORAGE_MISMATCH；运行时错误不提供回滚保证。
    local types = {
        [1] = 'zset',
        [2] = 'hash',
        [3] = 'zset'
    }
    for index = 4, #KEYS, 2 do
        types[index] = 'zset'
        types[index + 1] = 'hash'
    end
    -- 首次撤销前检查全部可预见类型错误，不能先删除一半能力再发现另一索引不可处理。
    for index, allowed in pairs(types) do
        local current = redis.call('TYPE', KEYS[index]).ok
        if current ~= 'none' and current ~= allowed then
            return {'STORAGE_MISMATCH'}
        end
    end
    local exists = redis.call('EXISTS', KEYS[2]) == 1
    if exists then
        -- 主记录已经被其它身份覆盖时必须拒绝，不能借同一个键名撤销他人的当前存活事实。
        for index, field in ipairs({'executorId', 'nodeIdentity', 'startupId', 'applicationName'}) do
            if redis.call('HSTRLEN', KEYS[2], field) ~= #ARGV[index] or redis.call('HGET', KEYS[2], field) ~= ARGV[index] then
                return {'STALE_EXECUTOR'}
            end
        end
    end
    for index = 5, #KEYS, 2 do
        for _, field in ipairs({{'nodeIdentity', ARGV[2]}, {'startupId', ARGV[3]}, {'applicationName', ARGV[4]}}) do
            local name = ARGV[1] .. '|' .. field[1]
            local length = redis.call('HSTRLEN', KEYS[index], name)
            if length > 0 and (length ~= #field[2] or redis.call('HGET', KEYS[index], name) ~= field[2]) then
                return {'STALE_EXECUTOR'}
            end
        end
    end
    if exists then
        -- 先发布保护状态再撤销成员，任何后续失败都不能把剩余主记录当作可接收新分配的节点。
        redis.call('HSET', KEYS[2], 'state', 'DRAINING', 'fanoutReady', 'false')
    end
    for index = 4, #KEYS, 2 do
        -- 即使主HASH已缺席，也按写前保留坐标精确移除本执行器字段，不能把NOT_FOUND当作没有残留能力。
        redis.call('ZREM', KEYS[index], ARGV[1])
        redis.call('HDEL', KEYS[index + 1],
            ARGV[1] .. '|nodeIdentity', ARGV[1] .. '|startupId',
            ARGV[1] .. '|applicationName', ARGV[1] .. '|runtime',
            ARGV[1] .. '|contractRevision', ARGV[1] .. '|schemaId',
            ARGV[1] .. '|wireCodecs', ARGV[1] .. '|implementationDigest')
    end
    redis.call('ZREM', KEYS[1], ARGV[1])
    redis.call('ZREM', KEYS[3], ARGV[1])
    redis.call('DEL', KEYS[2])
    if exists then
        return {'OK'}
    end
    return {'NOT_FOUND'}
else
    -- 业务作用：优雅停机时注销当前执行器，并从全部 Worker 能力反向索引移除其元数据。
    -- KEYS[1] 执行器存活 ZSET；KEYS[2] 执行器 HASH；KEYS[3] registry GC ZSET；
    -- KEYS[4..n] 按“Worker 能力 ZSET、Worker 成员元数据 HASH”成对排列。
    -- ARGV[1] executorId。
    -- 返回：NOT_FOUND、STALE_EXECUTOR 或 OK。
    -- 原子性：执行器主记录、存活索引与所有能力索引同时撤销，新 Fanout 快照不会观察到部分注销状态。

    if redis.call('EXISTS', KEYS[2]) == 0 then
        redis.call('ZREM', KEYS[1], ARGV[1])
        redis.call('ZREM', KEYS[3], ARGV[1])
        return {'NOT_FOUND'}
    end
    if redis.call('HGET', KEYS[2], 'executorId') ~= ARGV[1] then return {'STALE_EXECUTOR'} end

    redis.call('HSET', KEYS[2], 'state', 'DRAINING', 'fanoutReady', 'false')
    for index = 4, #KEYS, 2 do
        local capability = KEYS[index]
        local metadata = KEYS[index + 1]
        redis.call('ZREM', capability, ARGV[1])
        redis.call('HDEL', metadata,
            ARGV[1] .. '|nodeIdentity', ARGV[1] .. '|startupId',
            ARGV[1] .. '|applicationName', ARGV[1] .. '|runtime',
            ARGV[1] .. '|contractRevision', ARGV[1] .. '|schemaId',
            ARGV[1] .. '|wireCodecs', ARGV[1] .. '|implementationDigest')
    end
    redis.call('ZREM', KEYS[1], ARGV[1])
    redis.call('ZREM', KEYS[3], ARGV[1])
    redis.call('DEL', KEYS[2])
    return {'OK'}
end
