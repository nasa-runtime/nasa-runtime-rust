-- 仅完整匹配基础调用的键和参数布局时使用基础合同，扩展请求始终复验所携带的权威材料。
if not (#KEYS == 4 and #ARGV == 3) then
    -- 业务作用：以期望修订与摘要建立永久删除fence，保留tombstone并登记待收敛责任。
    -- KEYS[1] 任务名SET；KEYS[2] schedule ZSET；KEYS[3] 定义HASH；KEYS[4] reaping SET。
    -- ARGV[1] jobName；ARGV[2] 删除修订；ARGV[3] 保留毫秒；ARGV[4] source；ARGV[5] 期望修订；ARGV[6] 期望摘要。
    -- 返回：单项明确拒绝、{STALE, currentRevision}或{OK, redisNow}；运行时错误可能留下保护态与部分索引。

    if redis.call('EXISTS', KEYS[3]) == 0 then
        return {'NOT_FOUND'}
    end
    -- 来源是解释记录的前提，缺少其它字段不能让跨来源动作绕过此门禁。
    if redis.call('HGET', KEYS[3], 'schedulerQualifier') ~= ARGV[4] then
        return {'SOURCE_MISMATCH'}
    end
    local currentRevision = redis.call('HGET', KEYS[3], 'definitionRevision')
    if currentRevision ~= ARGV[5]
            or redis.call('HGET', KEYS[3], 'definitionDigest') ~= ARGV[6] then
        return {'DEFINITION_MISMATCH'}
    end
    local currentState = redis.call('HGET', KEYS[3], 'state')
    if currentState ~= 'DISABLED' and currentState ~= 'ENABLED' and currentState ~= 'PAUSED'
            and currentState ~= 'CONFLICT' and currentState ~= 'DELETED' then
        return {'STATE_MISMATCH'}
    end
    if tonumber(currentRevision) > tonumber(ARGV[2]) then
        return {'STALE', currentRevision}
    end
    local previousDeleted = redis.call('HGET', KEYS[3], 'deletedRevision')
    local previousDeletedRevision = -1
    if previousDeleted then
        -- 永久fence不能因残缺编码、浮点窄化或异常较低请求而回退。
        if #previousDeleted == 0 or #previousDeleted > 16 or string.find(previousDeleted, '%D') then
            return {'STORAGE_MISMATCH'}
        end
        previousDeletedRevision = tonumber(previousDeleted)
        if previousDeletedRevision <= 0 or previousDeletedRevision > 9007199254740991
                or string.format('%.0f', previousDeletedRevision) ~= previousDeleted
                or previousDeletedRevision > tonumber(ARGV[2]) then
            return {'STORAGE_MISMATCH'}
        end
    end
    local time = redis.call('TIME')
    local now = time[1] * 1000 + math.floor(time[2] / 1000)
    local retention = tonumber(ARGV[3])
    -- 同一次权威TIME同时决定写入与回执，溢出拒绝必须早于永久保护态变更。
    if now <= 0 or now > 9007199254740991 - retention then
        return {'STORAGE_MISMATCH'}
    end
    -- 先落DELETED和永久fence再处理索引；后续命令失败不能使未领取的旧Run重新获得执行权。
    redis.call('HSET', KEYS[3], 'state', 'DELETED', 'definitionRevision', ARGV[2],
            'deletedRevision', ARGV[2], 'deletedAt', string.format('%.0f', now),
            'tombstoneUntil', string.format('%.0f', now + retention))
    if currentState ~= 'DELETED' or tonumber(ARGV[2]) > previousDeletedRevision then
        -- 新删除周期必须重新扫描存量；相同删除修订重放保留进度，避免长索引不断从头开始。
        redis.call('HDEL', KEYS[3],
                'reapCursorVisible', 'reapCursorLeases', 'reapCursorWaiting',
                'reapCleanVisible', 'reapCleanLeases', 'reapCleanWaiting',
                'reapDirtyVisible', 'reapDirtyLeases', 'reapDirtyWaiting')
    end
    redis.call('SADD', KEYS[1], ARGV[1])
    redis.call('ZREM', KEYS[2], ARGV[1])
    -- reaping只登记后续有界收敛责任，不表示存量Run或Handler已经退出。
    redis.call('SADD', KEYS[4], ARGV[1])
    return {'OK', string.format('%.0f', now)}
else
    -- 业务作用：以单调定义修订号删除任务，立即使未取得执行权的存量 Run 失效，并保留 tombstone 阻止旧进程重新登记。
    -- KEYS[1] 任务名 SET；KEYS[2] schedule ZSET；KEYS[3] 任务定义 HASH；KEYS[4] 分片 reaping SET。
    -- ARGV[1] jobName；ARGV[2] 删除修订号；ARGV[3] tombstone 保留期毫秒。
    -- 返回：NOT_FOUND、{STALE, currentRevision} 或 {OK, redisNow}。
    -- 安全不变量：不允许较低修订号覆盖已知定义；先写 DELETED、删除修订 fence 与保留截止点，再从 schedule 移除；
    -- 本脚本保持 O(1)，存量 Run 的终态化由 start/promote 的 fence 与后台有界 reap 过程分批完成。

    local currentRevision = redis.call('HGET', KEYS[3], 'definitionRevision')
    if not currentRevision then return {'NOT_FOUND'} end
    local requested = ARGV[2]
    if not string.match(requested, '^[1-9]%d*$') or not string.match(currentRevision, '^[1-9]%d*$') then
        return redis.error_reply('invalid definition revision')
    end
    -- 删除与重新登记使用相同的精确比较，旧请求不能降低已生效的删除边界。
    if #requested < #currentRevision or (#requested == #currentRevision and requested < currentRevision) then
        return {'STALE', currentRevision}
    end
    local currentState = redis.call('HGET', KEYS[3], 'state')
    local previousDeletedRevision = redis.call('HGET', KEYS[3], 'deletedRevision')
    local time = redis.call('TIME')
    local now = time[1] * 1000 + math.floor(time[2] / 1000)
    -- deletedRevision 是永久 fence：修订号不高于它的 Run 永远不得再取得执行权，
    -- 即使之后以更高修订号重新登记同名任务；重新登记的完整 HSET 不触碰该字段。
    redis.call('HSET', KEYS[3], 'state', 'DELETED', 'definitionRevision', ARGV[2],
            'deletedRevision', ARGV[2], 'deletedAt', now, 'tombstoneUntil', now + tonumber(ARGV[3]))
    -- 新删除周期不得继承上一次游标的 clean 结论：同名任务以更高修订号重建期间可以产生新 Run，
    -- 沿用旧结论会在其它索引恰好吃满本批上限时提前撤销 reaping，留下永远不再扫描的旧存量。
    -- 同一删除修订号的幂等重放保留当前进度，避免多个节点重复请求让长索引不断从头开始。
    if currentState ~= 'DELETED' or requested ~= previousDeletedRevision then
        redis.call('HDEL', KEYS[3],
                'reapCursorVisible', 'reapCursorLeases', 'reapCursorWaiting',
                'reapCleanVisible', 'reapCleanLeases', 'reapCleanWaiting',
                'reapDirtyVisible', 'reapDirtyLeases', 'reapDirtyWaiting')
    end
    redis.call('SADD', KEYS[1], ARGV[1])
    redis.call('ZREM', KEYS[2], ARGV[1])
    -- O(1) 登记待收敛标记：waitq 成员不会自然进入 visible，由后台按固定批次终态化
    redis.call('SADD', KEYS[4], ARGV[1])
    return {'OK', tostring(now)}
end
