-- 仅完整匹配基础调用的键和参数布局时使用基础合同，扩展请求始终复验所携带的权威材料。
if not (#KEYS == 1 and #ARGV == 0) then
    -- 业务作用：在单个Fanout根HASH内先核对固定字段预算，再原子读取跨监视器控制投影。
    -- KEYS[1]为原批次桶的根键，ARGV[1]为调用方冻结的总字节上限。
    -- 返回缺席空数组、STORAGE_MISMATCH、LIMIT或原二十三字段；不读取快照载荷、不修改根或授予监视器控制权。
    local current = redis.call('TYPE', KEYS[1]).ok
    if current == 'none' then
        return {}
    end
    if current ~= 'hash' then
        return {'STORAGE_MISMATCH'}
    end
    -- 缺席保护只占住旧创建的原键。无物理分桶可供投递、取消或读取；损坏的保护仍作为记录拒绝。
    if redis.call('HEXISTS', KEYS[1], 'nativeAbsentCreationSealedAt') == 1 then
        -- 中性屏障没有可运行分片；原生看门允许追加观察时刻，不能据此获得终态或执行权。
        local key = KEYS[1]
        if redis.call('HLEN', key) ~= 4 + redis.call('HEXISTS', key, 'nextWatchAt') or redis.call('PTTL', key) ~= -1
                or redis.call('HSTRLEN', key, 'fanoutId') ~= 32 or redis.call('HGET', key, 'fanoutId') ~= string.sub(key, -32)
                or redis.call('HSTRLEN', key, 'state') ~= 6 or redis.call('HGET', key, 'state') ~= 'ABSENT'
                or redis.call('HSTRLEN', key, 'nativeAbsentCreationIntent') ~= 64
                or redis.call('HSTRLEN', key, 'nativeAbsentCreationSealedAt') > 16 then
            return {'STORAGE_MISMATCH'}
        end
        local sealedAt = redis.call('HGET', key, 'nativeAbsentCreationSealedAt')
        if not string.match(sealedAt, '^[1-9][0-9]*$') or tonumber(sealedAt) > 9007199254740991
                or not string.match(redis.call('HGET', key, 'nativeAbsentCreationIntent'), '^[0-9a-f]+$') then
            return {'STORAGE_MISMATCH'}
        end
        return {}
    end
    local absentTimeout = redis.call('HEXISTS', KEYS[1], 'nativeAbsentCreationTimeoutAt')
    local absentDeletion = redis.call('HEXISTS', KEYS[1], 'nativeAbsentCreationDeletedAt')
    if absentTimeout + absentDeletion > 0 then
        local ending = string.sub(KEYS[1], -32)
        local fields = 15 + redis.call('HEXISTS', KEYS[1], 'reconciledAt')
        local phase = absentDeletion == 1 and 'CANCELLED' or 'FAILED'
        if absentTimeout + absentDeletion ~= 1 or redis.call('HLEN', KEYS[1]) ~= fields or redis.call('PTTL', KEYS[1]) ~= -1
                or redis.call('HSTRLEN', KEYS[1], 'fanoutId') ~= 32 or redis.call('HGET', KEYS[1], 'fanoutId') ~= ending
                or redis.call('HSTRLEN', KEYS[1], 'state') ~= #phase or redis.call('HGET', KEYS[1], 'state') ~= phase
                or redis.call('HSTRLEN', KEYS[1], 'expireAt') ~= 16 or redis.call('HGET', KEYS[1], 'expireAt') ~= '9007199254740991'
                or redis.call('HEXISTS', KEYS[1], 'snapshotId') == 1 then
            return {'STORAGE_MISMATCH'}
        end
        return {}
    end
    local fields = {
        'fanoutId', 'state', 'rootRunId', 'rootAttempt', 'rootJobName', 'rootScheduleShard',
        'workerName', 'contractRevision', 'schemaId', 'wireCodec', 'shardTotal',
        'deliveryCursor', 'fanoutReceiptTimeoutMs', 'fanoutReceiptMaxRetries',
        'failurePolicy', 'expireAt', 'cleanupCursor', 'reconciledAt', 'cancelReason',
        'capabilityCursor', 'cancelCursor', 'createDeadlineAt', 'schedulerQualifier'
    }
    local limits = {
        32, 16, 32, 16, 128, 16,
        128, 16, 1024, 8, 16, 16, 16, 16,
        32, 16, 16, 16, 4096, 16, 16, 16, 128
    }
    local limit = tonumber(ARGV[1])
    local total = 0
    for index, field in ipairs(fields) do
        local size = redis.call('HSTRLEN', KEYS[1], field)
        -- 预检和正文读取必须属于同一原子观察，不能让并发写者在检查后扩大实际响应。
        if size > limits[index] or size > limit - total then
            return {'LIMIT'}
        end
        total = total + size
    end
    return redis.call('HMGET', KEYS[1], unpack(fields))
else
    -- 业务作用：按固定字段顺序读取 Fanout 根的跨监视器权威快照。
    -- KEYS[1] Fanout 根 HASH。
    -- ARGV：无。
    -- 返回：根不存在时返回空数组；存在时按 HMGET 中声明的顺序返回根状态、合同、游标、截止点和对账字段。
    -- 原子性：脚本只读取单个 HASH，调用方必须依字段顺序解码，不得把 Pub/Sub 信封当作权威状态。

    if redis.call('EXISTS', KEYS[1]) == 0 then return {} end
    return redis.call('HMGET', KEYS[1],
            'fanoutId', 'state', 'rootRunId', 'rootAttempt', 'rootJobName', 'rootScheduleShard',
            'workerName', 'contractRevision', 'schemaId', 'wireCodec', 'shardTotal',
            'deliveryCursor', 'fanoutReceiptTimeoutMs', 'fanoutReceiptMaxRetries',
            'failurePolicy', 'expireAt', 'cleanupCursor', 'reconciledAt', 'cancelReason',
            'capabilityCursor', 'cancelCursor', 'createDeadlineAt', 'schedulerQualifier')
end
