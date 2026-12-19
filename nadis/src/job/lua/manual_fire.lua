-- 仅完整匹配基础调用的键和参数布局时使用基础合同，扩展请求始终复验所携带的权威材料。
if not (#KEYS == 6 and #ARGV == 9) then
    -- 业务作用：在原任务分片复验来源、定义、命名空间与存储形状后，以稳定requestId创建或采用普通Run。
    -- KEYS依次为definition、run、visible、dispatch、completion、control，全部位于原调度slot。
    -- ARGV前九项依次为runId、requestId、Base64参数、schemaId、wireCodec、visibilityTimeout、protocol、shard、jobName。
    -- ARGV后九项为source、定义修订、摘要、workerName、workerKey、合同修订、wireCodecs、trigger、scheduleType。
    -- 返回：OK携带runId、权威毫秒与消息ID，ADOPTED只携带已有runId；拒绝为固定单项结局。运行时错误不回滚已完成的写入。

    -- 没有完整当前定义时不能为已删除或尚未登记的任务创建新Run。
    local definitionType = redis.call('TYPE', KEYS[1]).ok
    if definitionType == 'none' then
        return {'NOT_FOUND'}
    end
    if definitionType ~= 'hash' then
        return {'STORAGE_MISMATCH'}
    end
    -- 来源先于修订与状态核对，另一来源的定义不能因名称相同获得新Run。
    if redis.call('HGET', KEYS[1], 'schedulerQualifier') ~= ARGV[10] then
        return {'SOURCE_MISMATCH'}
    end
    local expected = {
        {'definitionRevision', ARGV[11]},
        {'definitionDigest', ARGV[12]},
        {'jobName', ARGV[9]},
        {'scheduleShard', ARGV[8]},
        {'workerName', ARGV[13]},
        {'workerKey', ARGV[14]},
        {'contractRevision', ARGV[15]},
        {'schemaId', ARGV[4]},
        {'wireCodecs', ARGV[16]},
        {'trigger', ARGV[17]},
        {'scheduleType', ARGV[18]}
    }
    -- 完整冻结声明与当前派发路由必须一致，旧声明不能给新合同写入参数或旧Worker流。
    for _, field in ipairs(expected) do
        if redis.call('HGET', KEYS[1], field[1]) ~= field[2] then
            return {'DEFINITION_MISMATCH'}
        end
    end
    -- 任务保护态先于幂等采用，旧requestId不能绕过暂停或删除。
    local definitionState = redis.call('HGET', KEYS[1], 'state')
    if definitionState ~= 'ENABLED' then
        return {'STATE_MISMATCH'}
    end
    local controlType = redis.call('TYPE', KEYS[6]).ok
    if controlType ~= 'none' and controlType ~= 'hash' then
        return {'STORAGE_MISMATCH'}
    end
    local namespaceState = redis.call('HGET', KEYS[6], 'namespaceState')
    -- 从未治理过的缺席Control采用默认开放；已有残缺Control不能被误当成从未治理。
    if controlType == 'hash' and namespaceState ~= 'ENABLED' and namespaceState ~= 'PAUSED' then
        return {'STORAGE_MISMATCH'}
    end
    if (namespaceState or 'ENABLED') ~= 'ENABLED' or ARGV[17] == 'FANOUT_ONLY' then
        return {'STATE_MISMATCH'}
    end
    -- 首次HSET前核对所有目标类型，避免可预见的类型错误留下只有Run而没有派发消息的中间状态。
    for index, allowed in pairs({[2] = 'hash', [3] = 'zset', [4] = 'stream', [5] = 'stream'}) do
        local current = redis.call('TYPE', KEYS[index]).ok
        if current ~= 'none' and current ~= allowed then
            return {'STORAGE_MISMATCH'}
        end
    end
    if redis.call('EXISTS', KEYS[2]) == 1 then
        if redis.call('HGET', KEYS[2], 'schedulerQualifier') ~= ARGV[10] then
            return {'SOURCE_MISMATCH'}
        end
        -- 采用已有Run只复验原幂等身份，保留首次参数与执行事实，不重新发布消息或补齐索引。
        if redis.call('HGET', KEYS[2], 'runId') ~= ARGV[1]
                or redis.call('HGET', KEYS[2], 'requestId') ~= ARGV[2]
                or redis.call('HGET', KEYS[2], 'jobName') ~= ARGV[9] then
            return {'STORAGE_MISMATCH'}
        end
        return {'ADOPTED', ARGV[1]}
    end
    local time = redis.call('TIME')
    local now = time[1] * 1000 + math.floor(time[2] / 1000)
    local visibility = tonumber(ARGV[6])
    local maximum = 9007199254740991
    -- 同一权威时刻同时用于创建与可见性，超出共同精确域时必须在首次写入前拒绝。
    if now <= 0 or now > maximum or now % 1 ~= 0
            or not visibility or visibility <= 0 or visibility > maximum - now then
        return {'CLOCK_MISMATCH'}
    end
    local nowText = string.format('%.0f', now)
    local visibleText = string.format('%.0f', now + visibility)
    -- 先建立Run，再发布同slot消息与可见索引；Lua运行时错误不回滚，未知结果不能当成从未创建。
    redis.call('HSET', KEYS[2],
            'schedulerQualifier', ARGV[10],
            'runId', ARGV[1], 'requestId', ARGV[2], 'jobName', ARGV[9],
            'workerName', ARGV[13], 'workerKey', ARGV[14],
            'protocolVersion', ARGV[7], 'scheduleShard', ARGV[8],
            'definitionRevision', ARGV[11], 'contractRevision', ARGV[15],
            'schemaId', ARGV[4], 'wireCodec', ARGV[5], 'parameterPayload', ARGV[3],
            'triggerType', 'MANUAL', 'logicalFireAt', nowText, 'triggeredAt', nowText,
            'state', 'QUEUED', 'attempt', 0, 'dispatchAttempts', 0,
            'nextVisibleAt', visibleText, 'createdAt', nowText)
    local messageId = redis.call('XADD', KEYS[4], 'MAXLEN', '~', 100000, '*',
            'runId', ARGV[1], 'jobName', ARGV[9], 'workerName', ARGV[13],
            'protocolVersion', ARGV[7], 'definitionRevision', ARGV[11],
            'schedulerQualifier', ARGV[10])
    redis.call('ZADD', KEYS[3], visibleText, ARGV[1])
    return {'OK', ARGV[1], nowText, messageId}
else
    -- 业务作用：以调用方 requestId 派生的稳定 runId 幂等创建手工 Run、参数、Dispatch 消息和可见性索引。
    -- KEYS[1] 任务定义 HASH；KEYS[2] Run HASH；KEYS[3] visible ZSET；KEYS[4] Dispatch Stream；KEYS[5] completion Stream；KEYS[6] 命名空间控制 HASH。
    -- ARGV[1] runId；ARGV[2] requestId；ARGV[3] Base64 参数；ARGV[4] schemaId；ARGV[5] wireCodec；
    -- ARGV[6] visibilityTimeoutMs；ARGV[7] protocolVersion；ARGV[8] scheduleShard；ARGV[9] jobName。
    -- 返回：NOT_FOUND、STATE_MISMATCH、{ADOPTED, runId} 或 {OK, runId, redisNow, messageId}。
    -- 安全不变量：任务和命名空间必须均为 ENABLED，FANOUT_ONLY 不能独立触发；已存在 runId 直接 ADOPTED。

    if redis.call('EXISTS', KEYS[1]) == 0 then return {'NOT_FOUND'} end
    local definitionState = redis.call('HGET', KEYS[1], 'state')
    if definitionState ~= 'ENABLED' then return {'STATE_MISMATCH'} end
    if (redis.call('HGET', KEYS[6], 'namespaceState') or 'ENABLED') ~= 'ENABLED' then
        return {'STATE_MISMATCH'}
    end
    if redis.call('HGET', KEYS[1], 'trigger') == 'FANOUT_ONLY' then return {'STATE_MISMATCH'} end
    if redis.call('EXISTS', KEYS[2]) == 1 then return {'ADOPTED', ARGV[1]} end

    -- Run、持久消息与可见性索引在同一 slot 中同时建立，响应丢失后可依 runId 重放。
    local time = redis.call('TIME')
    local now = time[1] * 1000 + math.floor(time[2] / 1000)
    local workerName = redis.call('HGET', KEYS[1], 'workerName')
    local workerKey = redis.call('HGET', KEYS[1], 'workerKey')
    -- Run 的来源声明只从定义继承, 不由调用方传入: 定义是该数据源的唯一权威
    local sourceId = redis.call('HGET', KEYS[1], 'schedulerQualifier') or ''
    redis.call('HSET', KEYS[2],
            'schedulerQualifier', sourceId,
            'runId', ARGV[1], 'requestId', ARGV[2], 'jobName', ARGV[9],
            'workerName', workerName, 'workerKey', workerKey,
            'protocolVersion', ARGV[7], 'scheduleShard', ARGV[8],
            'definitionRevision', redis.call('HGET', KEYS[1], 'definitionRevision'),
            'contractRevision', redis.call('HGET', KEYS[1], 'contractRevision'),
            'schemaId', ARGV[4], 'wireCodec', ARGV[5], 'parameterPayload', ARGV[3],
            'triggerType', 'MANUAL', 'logicalFireAt', now, 'triggeredAt', now,
            'state', 'QUEUED', 'attempt', 0, 'dispatchAttempts', 0,
            'nextVisibleAt', now + tonumber(ARGV[6]), 'createdAt', now)
    -- 信封同样携带来源声明: 跨语言消费者不必先读 Run 记录就能拒绝串源消息
    local messageId = redis.call('XADD', KEYS[4], 'MAXLEN', '~', 100000, '*',
            'runId', ARGV[1], 'jobName', ARGV[9], 'workerName', workerName,
            'protocolVersion', ARGV[7],
            'definitionRevision', redis.call('HGET', KEYS[1], 'definitionRevision'),
            'schedulerQualifier', sourceId)
    redis.call('ZADD', KEYS[3], now + tonumber(ARGV[6]), ARGV[1])
    return {'OK', ARGV[1], tostring(now), messageId}
end
