-- 仅完整匹配基础调用的键和参数布局时使用基础合同，扩展请求始终复验所携带的权威材料。
if not (#KEYS == 6 and #ARGV == 13) then
    -- 业务作用：在原调度分片复验定义与权威score，再创建普通Run或明确跳过本次逻辑时刻。
    -- KEYS依次为schedule、definition、run、visible、dispatch、control，均在原调度slot。
    -- ARGV前十三项保持共同单项触发合同，后续为原登记声明的二十五项冻结参数。
    -- 返回：完整创建、采用、跳过或固定拒绝回执；Lua运行时错误不回滚已执行的写入。

    -- 无完整当前定义时不能采用残留score，也不能给缺席任务创建新Run。
    local definitionType = redis.call('TYPE', KEYS[2]).ok
    if definitionType == 'none' then
        return {'STATE_MISMATCH'}
    end
    if definitionType ~= 'hash' then
        return {'STORAGE_MISMATCH'}
    end
    -- 来源先于状态与修订裁决，另一来源的声明不能借相同任务名推进当前索引。
    if redis.call('HGET', KEYS[2], 'schedulerQualifier') ~= ARGV[38] then
        return {'SOURCE_MISMATCH'}
    end
    if redis.call('HGET', KEYS[2], 'state') ~= 'ENABLED' then
        return {'STATE_MISMATCH'}
    end
    local controlType = redis.call('TYPE', KEYS[6]).ok
    if controlType ~= 'none' and controlType ~= 'hash' then
        return {'STORAGE_MISMATCH'}
    end
    local namespaceState = redis.call('HGET', KEYS[6], 'namespaceState')
    -- 只有缺席Control采用默认开放，残缺治理证据不能使到期项获得触发资格。
    if controlType == 'hash' and namespaceState ~= 'ENABLED' and namespaceState ~= 'PAUSED' then
        return {'STORAGE_MISMATCH'}
    end
    if (namespaceState or 'ENABLED') ~= 'ENABLED' then
        return {'STATE_MISMATCH'}
    end
    if redis.call('HGET', KEYS[2], 'definitionRevision') ~= ARGV[1] then
        return {'STALE'}
    end
    local expected = {
        {'jobName', ARGV[14]},
        {'definitionDigest', ARGV[16]},
        {'scheduleShard', ARGV[18]},
        {'workerName', ARGV[19]},
        {'workerKey', ARGV[20]},
        {'trigger', ARGV[21]},
        {'scheduleType', ARGV[22]},
        {'cron', ARGV[23]},
        {'zone', ARGV[24]},
        {'intervalMs', ARGV[25]},
        {'concurrency', ARGV[26]},
        {'misfire', ARGV[27]},
        {'timeoutMs', ARGV[28]},
        {'maxAttempts', ARGV[29]},
        {'retryDelayMs', ARGV[30]},
        {'contractRevision', ARGV[31]},
        {'schemaId', ARGV[32]},
        {'wireCodecs', ARGV[33]},
        {'fanoutReceiptTimeoutMs', ARGV[34]},
        {'fanoutReceiptMaxRetries', ARGV[35]},
        {'fanoutFailurePolicy', ARGV[36]}
    }
    -- 修订相同仍须复验完整冻结语义，不能用过期Cron、间隔或路由为当前定义计算后继时刻。
    for _, field in ipairs(expected) do
        if redis.call('HGET', KEYS[2], field[1]) ~= field[2] then
            return {'DEFINITION_MISMATCH'}
        end
    end
    -- 首次修改前排除可预见的类型错误，避免只有Run而缺失消息或索引的中间状态。
    for index, allowed in pairs({[1] = 'zset', [3] = 'hash', [4] = 'zset', [5] = 'stream'}) do
        local current = redis.call('TYPE', KEYS[index]).ok
        if current ~= 'none' and current ~= allowed then
            return {'STORAGE_MISMATCH'}
        end
    end
    local score = redis.call('ZSCORE', KEYS[1], ARGV[8])
    -- score是当前逻辑时刻的CAS权威；旧扫描不能覆盖已经推进的下一时刻。
    if not score or tonumber(score) ~= tonumber(ARGV[2]) then
        return {'STALE'}
    end
    local time = redis.call('TIME')
    local now = time[1] * 1000 + math.floor(time[2] / 1000)
    local maximum = 9007199254740991
    if now <= 0 or now > maximum or now % 1 ~= 0 then
        return {'CLOCK_MISMATCH'}
    end
    local nowText = string.format('%.0f', now)
    if tonumber(ARGV[2]) > now then
        return {'NOT_DUE', nowText}
    end
    local skip = ARGV[12] == 'SKIP'
    local fixedDelay = ARGV[11] == 'FIXED_DELAY'
    -- 单项调用结束于未来后继；固定延迟执行项等待完成锚点，跳过项仍须明确推进到未来。
    if (not fixedDelay or skip) and tonumber(ARGV[3]) <= now then
        return {'NEED_RECOMPUTE', nowText}
    end
    -- 跳过只推进逻辑记录与索引，不创建Run或消息；运行时失败仍可能保留前一项写入。
    if skip then
        redis.call('HSET', KEYS[2], 'lastFireAt', ARGV[2], 'nextFireAt', ARGV[3])
        redis.call('ZADD', KEYS[1], ARGV[3], ARGV[8])
        return {'SKIPPED', nowText, ARGV[3]}
    end
    if redis.call('EXISTS', KEYS[3]) == 1 then
        if redis.call('HGET', KEYS[3], 'schedulerQualifier') ~= ARGV[38] then
            return {'SOURCE_MISMATCH'}
        end
        -- 采用只保留原逻辑身份，不补发消息或推进可能因先前部分写入而停留的score。
        if redis.call('HGET', KEYS[3], 'runId') ~= ARGV[4]
                or redis.call('HGET', KEYS[3], 'jobName') ~= ARGV[8]
                or redis.call('HGET', KEYS[3], 'logicalFireAt') ~= ARGV[2]
                or redis.call('HGET', KEYS[3], 'triggerType') ~= ARGV[13] then
            return {'STORAGE_MISMATCH'}
        end
        return {'ADOPTED', ARGV[4]}
    end
    local visibility = tonumber(ARGV[6])
    -- 同一次权威时刻用于创建与可见截止，精确域不足时必须在首次HSET前拒绝。
    if not visibility or visibility <= 0 or visibility > maximum - now then
        return {'CLOCK_MISMATCH'}
    end
    local visibleText = string.format('%.0f', now + visibility)
    -- 先写Run和消息，再建立可见性与推进调度；运行时失败可能保留前序事实，不能当作未触发。
    redis.call('HSET', KEYS[3],
            'schedulerQualifier', ARGV[38],
            'runId', ARGV[4], 'jobName', ARGV[8], 'workerName', ARGV[19], 'workerKey', ARGV[20],
            'protocolVersion', ARGV[7], 'scheduleShard', ARGV[9],
            'definitionRevision', ARGV[1], 'contractRevision', ARGV[31],
            'schemaId', ARGV[32], 'wireCodec', ARGV[10], 'triggerType', ARGV[13],
            'logicalFireAt', ARGV[2], 'triggeredAt', nowText,
            'state', 'QUEUED', 'attempt', 0, 'dispatchAttempts', 0,
            'nextVisibleAt', visibleText, 'createdAt', nowText)
    local messageId = redis.call('XADD', KEYS[5], 'MAXLEN', '~', 100000, '*',
            'runId', ARGV[4], 'jobName', ARGV[8], 'workerName', ARGV[19],
            'protocolVersion', ARGV[7], 'definitionRevision', ARGV[1],
            'schedulerQualifier', ARGV[38])
    redis.call('ZADD', KEYS[4], visibleText, ARGV[4])
    if fixedDelay then
        -- 固定延迟以实际完成时刻重新挂载，创建后移除schedule，不能以本次触发时刻伪造完成锚点。
        redis.call('ZREM', KEYS[1], ARGV[8])
    else
        redis.call('HSET', KEYS[2], 'lastFireAt', ARGV[2], 'nextFireAt', ARGV[3])
        redis.call('ZADD', KEYS[1], ARGV[3], ARGV[8])
    end
    return {'OK', nowText, messageId}
else
    -- 业务作用：复验一个自动任务的权威逻辑时刻，原子创建唯一 Run、Dispatch 消息与可见性恢复索引。
    -- KEYS[1] schedule ZSET；KEYS[2] 任务定义 HASH；KEYS[3] Run HASH；KEYS[4] visible ZSET；KEYS[5] Dispatch Stream；KEYS[6] 命名空间控制 HASH。
    -- ARGV[1] definitionRevision；ARGV[2] expected logicalFireAt；ARGV[3] proposedNextFireAt；ARGV[4] runId；ARGV[5] 保留的 scheduleType；
    -- ARGV[6] visibilityTimeoutMs；ARGV[7] protocolVersion；ARGV[8] jobName；ARGV[9] scheduleShard；ARGV[10] wireCodec；
    -- ARGV[11] scheduleType；ARGV[12] SKIP/RUN；ARGV[13] triggerType。
    -- 返回：STATE_MISMATCH、STALE、{NOT_DUE, redisNow}、{NEED_RECOMPUTE, redisNow}、{SKIPPED, redisNow, nextFireAt}、{ADOPTED, runId} 或 {OK, redisNow, messageId}。
    -- 安全不变量：命名空间、定义状态、修订号和 schedule score 全部匹配才能触发；Run 标识使重放收敛为 ADOPTED。

    local state = redis.call('HGET', KEYS[2], 'state')
    if state ~= 'ENABLED' then return {'STATE_MISMATCH'} end
    if (redis.call('HGET', KEYS[6], 'namespaceState') or 'ENABLED') ~= 'ENABLED' then
        return {'STATE_MISMATCH'}
    end
    if redis.call('HGET', KEYS[2], 'definitionRevision') ~= ARGV[1] then return {'STALE'} end
    local currentScore = redis.call('ZSCORE', KEYS[1], ARGV[8])
    -- score 是调度时刻的 CAS 权威，迟到扫描不能覆盖已推进的新时刻。
    if not currentScore or tonumber(currentScore) ~= tonumber(ARGV[2]) then return {'STALE'} end

    local time = redis.call('TIME')
    local now = time[1] * 1000 + math.floor(time[2] / 1000)
    if tonumber(ARGV[2]) > now then return {'NOT_DUE', tostring(now)} end
    if ARGV[11] ~= 'FIXED_DELAY' and tonumber(ARGV[3]) <= now then
        return {'NEED_RECOMPUTE', tostring(now)}
    end
    if ARGV[12] == 'SKIP' then
        redis.call('HSET', KEYS[2], 'lastFireAt', ARGV[2], 'nextFireAt', ARGV[3])
        redis.call('ZADD', KEYS[1], ARGV[3], ARGV[8])
        return {'SKIPPED', tostring(now), ARGV[3]}
    end
    if redis.call('EXISTS', KEYS[3]) == 1 then return {'ADOPTED', ARGV[4]} end

    local workerName = redis.call('HGET', KEYS[2], 'workerName')
    local workerKey = redis.call('HGET', KEYS[2], 'workerKey')
    -- Run 的来源声明只从定义继承, 使消费者可以独立核对消息来源而不依赖键前缀
    local sourceId = redis.call('HGET', KEYS[2], 'schedulerQualifier') or ''
    redis.call('HSET', KEYS[3],
            'schedulerQualifier', sourceId,
            'runId', ARGV[4], 'jobName', ARGV[8], 'workerName', workerName, 'workerKey', workerKey,
            'protocolVersion', ARGV[7], 'scheduleShard', ARGV[9],
            'definitionRevision', ARGV[1],
            'contractRevision', redis.call('HGET', KEYS[2], 'contractRevision'),
            'schemaId', redis.call('HGET', KEYS[2], 'schemaId'),
            'wireCodec', ARGV[10], 'triggerType', ARGV[13],
            'logicalFireAt', ARGV[2], 'triggeredAt', now,
            'state', 'QUEUED', 'attempt', 0, 'dispatchAttempts', 0,
            'nextVisibleAt', now + tonumber(ARGV[6]), 'createdAt', now)
    -- 信封同样携带来源声明: 跨语言消费者不必先读 Run 记录就能拒绝串源消息
    local messageId = redis.call('XADD', KEYS[5], 'MAXLEN', '~', 100000, '*',
            'runId', ARGV[4], 'jobName', ARGV[8], 'workerName', workerName,
            'protocolVersion', ARGV[7], 'definitionRevision', ARGV[1],
            'schedulerQualifier', sourceId)
    redis.call('ZADD', KEYS[4], now + tonumber(ARGV[6]), ARGV[4])
    if ARGV[11] == 'FIXED_DELAY' then
        redis.call('ZREM', KEYS[1], ARGV[8])
    else
        redis.call('HSET', KEYS[2], 'lastFireAt', ARGV[2], 'nextFireAt', ARGV[3])
        redis.call('ZADD', KEYS[1], ARGV[3], ARGV[8])
    end
    return {'OK', tostring(now), messageId}
end
