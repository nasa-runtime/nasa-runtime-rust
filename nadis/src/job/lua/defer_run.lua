-- 仅完整匹配基础调用的键和参数布局时使用基础合同，扩展请求始终复验所携带的权威材料。
if not (#KEYS == 5 and #ARGV == 5) then
    -- 业务作用：在同槽内延后普通QUEUED Run及确认消息，删除fence内Run终态化，陈旧消息只ACK。
    -- KEYS及ARGV前五项沿共同延后合同，后四参数为任务、原Worker、来源及最大协议。
    -- 返回：STALE、{DEFERRED,delayMs}、{JOB_DELETED,-1}或固定单项拒绝；不派发Handler或唤醒消息。
    local maxInteger = 9007199254740991
    local failure

    -- text 业务作用：在任何发布之前只读取有界控制字段，避免任意载荷放大原子操作。
    -- 参数说明：
    -- - key：已核对类型的控制HASH。
    -- - field：固定控制字段。
    -- - limit：允许的最大字节数。
    -- 返回：文本或缺席nil；超限记录LIMIT，不继续读取正文或写入。
    local function text(key, field, limit)
        if redis.call('HSTRLEN', key, field) > limit then
            failure = 'LIMIT'
            return nil
        end
        return redis.call('HGET', key, field) or nil
    end

    -- number 业务作用：只允许规范共同精确整数参与延后、删除fence及截止计算。
    -- 参数说明：
    -- - key：已核对类型的HASH。
    -- - field：固定数字字段。
    -- - absent：允许缺席的缺省，nil表示字段必须存在。
    -- 返回：规范数字；deletedRevision允许-1，其余非法或超范围记录STORAGE_MISMATCH。
    local function number(key, field, absent)
        local value = text(key, field, 16)
        if failure then
            return 0
        end
        if not value then
            if absent == nil then
                failure = 'STORAGE_MISMATCH'
                return 0
            end
            return absent
        end
        if field == 'deletedRevision' and value == '-1' then
            return -1
        end
        local result = tonumber(value)
        if not result or result > maxInteger or (value ~= '0' and not string.match(value, '^[1-9][0-9]*$')) then
            failure = 'STORAGE_MISMATCH'
            return 0
        end
        return result
    end

    -- 所有固定发布坐标都先检查类型，避免先改可见性后才发现消息或完成索引不可写。
    local expectedTypes = {'hash', 'zset', 'stream', 'hash', 'stream'}
    local runType
    for index, expected in ipairs(expectedTypes) do
        local actual = redis.call('TYPE', KEYS[index]).ok
        if index == 1 then
            runType = actual
        end
        if actual ~= 'none' and actual ~= expected then
            return {'STORAGE_MISMATCH'}
        end
    end
    local definitionSource = text(KEYS[4], 'schedulerQualifier', 128)
    if failure then
        return {failure}
    end
    -- 陈旧消息也不能跨越明确声明另一来源的定义，ACK资格只属于当前域。
    if definitionSource and definitionSource ~= '' and definitionSource ~= ARGV[8] then
        return {'IDENTITY_MISMATCH'}
    end
    if runType == 'none' then
        -- 原Run确实缺席时只解除当前PEL，不删除Stream正文或制造新的可见记录。
        redis.call('XACK', KEYS[3], ARGV[4], ARGV[2])
        return {'STALE'}
    end
    local runID = text(KEYS[1], 'runId', 32)
    local jobName = text(KEYS[1], 'jobName', 128)
    local worker = text(KEYS[1], 'workerName', 128)
    local source = text(KEYS[1], 'schedulerQualifier', 128)
    local state = text(KEYS[1], 'state', 32)
    local protocol = number(KEYS[1], 'protocolVersion', nil)
    local fanout = text(KEYS[1], 'fanoutId', 32)
    local snapshot = text(KEYS[1], 'snapshotId', 64)
    local rootAttempt = text(KEYS[1], 'rootAttempt', 16)
    local createDeadline = text(KEYS[1], 'createDeadlineAt', 16)
    if failure then
        return {failure}
    end
    if runID ~= ARGV[1] or jobName ~= ARGV[6] or worker ~= ARGV[7] or source ~= ARGV[8]
            or protocol <= 0 or protocol > tonumber(ARGV[9])
            or fanout and fanout ~= '' or snapshot and snapshot ~= ''
            or rootAttempt and rootAttempt ~= '' and rootAttempt ~= '0'
            or createDeadline and createDeadline ~= '' and createDeadline ~= '0' then
        return {'IDENTITY_MISMATCH'}
    end
    local ordinaryStates = {
        CREATED = true,
        QUEUED = true,
        BLOCKED = true,
        RUNNING = true,
        RETRY_WAIT = true,
        SUCCEEDED = true,
        FAILED = true,
        DEAD = true,
        SKIPPED = true,
        CANCELLED = true
    }
    -- 未知或Fanout状态不能按普通陈旧消息处理，更不能被重新放回普通可见索引。
    if not ordinaryStates[state] then
        return {'IDENTITY_MISMATCH'}
    end
    if state ~= 'QUEUED' then
        -- 已运行或终态不得被延后覆盖，只确认当前PEL而保留原消息正文。
        redis.call('XACK', KEYS[3], ARGV[4], ARGV[2])
        return {'STALE'}
    end
    local definitionJob = text(KEYS[4], 'jobName', 128)
    local jobState = text(KEYS[4], 'state', 32)
    local currentRevision = number(KEYS[4], 'definitionRevision', nil)
    local deletedRevision = number(KEYS[4], 'deletedRevision', -1)
    local runRevision = number(KEYS[1], 'definitionRevision', nil)
    local attempt = number(KEYS[1], 'attempt', nil)
    -- 首次领取前尚无fencing token，缺席表示零；已有token仍须保持规范共同整数，延后不改写它。
    number(KEYS[1], 'attemptToken', 0)
    number(KEYS[1], 'logicalFireAt', nil)
    number(KEYS[1], 'triggeredAt', nil)
    local owner = text(KEYS[1], 'owner', 386)
    local lease = text(KEYS[1], 'leaseUntil', 16)
    if failure then
        return {failure}
    end
    if definitionSource ~= ARGV[8] or definitionJob ~= ARGV[6] then
        return {'IDENTITY_MISMATCH'}
    end
    if currentRevision <= 0 or runRevision <= 0 or runRevision > currentRevision
            or deletedRevision > currentRevision or attempt > 2147483647
            or owner and owner ~= '' or lease and lease ~= '' and lease ~= '0'
            or (jobState ~= 'ENABLED' and jobState ~= 'DISABLED' and jobState ~= 'PAUSED'
            and jobState ~= 'CONFLICT' and jobState ~= 'DELETED') then
        return {'STORAGE_MISMATCH'}
    end
    local clock = redis.call('TIME')
    local seconds, micros = tonumber(clock[1]), tonumber(clock[2])
    if not seconds or not micros or seconds < 0 or micros < 0 or micros >= 1000000
            or seconds ~= math.floor(seconds) or micros ~= math.floor(micros)
            or seconds > math.floor(maxInteger / 1000) then
        return {'CLOCK_MISMATCH'}
    end
    local now = seconds * 1000 + math.floor(micros / 1000)
    local delay, retention = tonumber(ARGV[3]), tonumber(ARGV[5])
    if now <= 0 or now > maxInteger or now > maxInteger - delay or now > maxInteger - retention then
        return {'CLOCK_MISMATCH'}
    end
    if jobState == 'DELETED' or runRevision <= deletedRevision then
        -- 删除fence先于可见性发布裁决，旧消息不得把已删除定义的Run重新写回调度入口。
        redis.call('HSET', KEYS[1], 'state', 'CANCELLED', 'finishedAt', string.format('%.0f', now), 'resultCode', 'JOB_DELETED')
        redis.call('ZREM', KEYS[2], ARGV[1])
        redis.call('XADD', KEYS[5], 'MAXLEN', '~', 100000, '*',
            'runId', ARGV[1], 'state', 'CANCELLED', 'resultCode', 'JOB_DELETED')
        redis.call('PEXPIRE', KEYS[1], ARGV[5])
        redis.call('XACK', KEYS[3], ARGV[4], ARGV[2])
        redis.call('XDEL', KEYS[3], ARGV[2])
        return {'JOB_DELETED', '-1'}
    end
    local nextVisibleAt = string.format('%.0f', now + delay)
    -- 可见性与原消息ACK/删除在同一原子段发布，后续扫描负责重新派发，不在本操作内隐式执行Handler。
    redis.call('HSET', KEYS[1], 'nextVisibleAt', nextVisibleAt)
    redis.call('ZADD', KEYS[2], nextVisibleAt, ARGV[1])
    redis.call('XACK', KEYS[3], ARGV[4], ARGV[2])
    redis.call('XDEL', KEYS[3], ARGV[2])
    return {'DEFERRED', ARGV[3]}
else
    -- 业务作用：当本地暂无执行容量或缺少兼容 Handler 时，延后普通 Run；删除 fence 内的 Run 直接终态化。
    -- KEYS[1] Run HASH；KEYS[2] visible ZSET；KEYS[3] Dispatch Stream；KEYS[4] 任务定义 HASH；KEYS[5] completion Stream。
    -- ARGV[1] runId；ARGV[2] Stream messageId；ARGV[3] 重新可见延迟毫秒；ARGV[4] 消费组；ARGV[5] Run 终态保留期毫秒。
    -- 返回：STALE、{JOB_DELETED, -1}，或 {DEFERRED, delayMs}。
    -- 安全不变量：只有 QUEUED Run 可延后；终态或迟到消息只 ACK 不改写 Run；删除判定、可见索引
    -- 或终态、当前消息 ACK/删除在同一 slot 内提交，
    -- 已删除任务的在途消息不得把 fence 内 Run 重新写回可见索引。

    -- 业务作用：按原生正整数修订判断一次运行是否落入删除范围，避免浮点舍入取消较新的运行。
    -- 参数说明：
    -- - revision：运行保存的规范十进制修订。
    -- - deleted：任务保留的删除修订，-1 表示尚无删除。
    -- 返回：只有不高于已有删除边界的运行才可按删除处理。
    local function coveredByDeletion(revision, deleted)
        if (revision ~= '0' and not string.match(revision, '^[1-9]%d*$'))
                or (deleted ~= '-1' and deleted ~= '0' and not string.match(deleted, '^[1-9]%d*$')) then
            error('invalid stored definition revision')
        end
        return deleted ~= '-1' and (#revision < #deleted or (#revision == #deleted and revision <= deleted))
    end

    if redis.call('HGET', KEYS[1], 'state') ~= 'QUEUED' then
        -- Run 可能在消息拉取后被 reaper 终态化；此时只确认当前消费者的 PEL 项，
        -- 保留 Stream 记录的 STALE 语义，同时避免迟到消息被不断接管。
        redis.call('XACK', KEYS[3], ARGV[4], ARGV[2])
        return {'STALE'}
    end
    local time = redis.call('TIME')
    local now = time[1] * 1000 + math.floor(time[2] / 1000)
    local jobState = redis.call('HGET', KEYS[4], 'state')
    local deletedRevision = redis.call('HGET', KEYS[4], 'deletedRevision') or '-1'
    local runRevision = redis.call('HGET', KEYS[1], 'definitionRevision') or '0'
    if jobState == 'DELETED' or coveredByDeletion(runRevision, deletedRevision) then
        redis.call('HSET', KEYS[1], 'state', 'CANCELLED', 'finishedAt', now, 'resultCode', 'JOB_DELETED')
        redis.call('ZREM', KEYS[2], ARGV[1])
        redis.call('XADD', KEYS[5], 'MAXLEN', '~', 100000, '*',
                'runId', ARGV[1], 'state', 'CANCELLED', 'resultCode', 'JOB_DELETED')
        redis.call('PEXPIRE', KEYS[1], ARGV[5])
        redis.call('XACK', KEYS[3], ARGV[4], ARGV[2])
        redis.call('XDEL', KEYS[3], ARGV[2])
        return {'JOB_DELETED', '-1'}
    end
    local nextVisibleAt = now + tonumber(ARGV[3])
    redis.call('HSET', KEYS[1], 'nextVisibleAt', nextVisibleAt)
    redis.call('ZADD', KEYS[2], nextVisibleAt, ARGV[1])
    redis.call('XACK', KEYS[3], ARGV[4], ARGV[2])
    redis.call('XDEL', KEYS[3], ARGV[2])
    return {'DEFERRED', tostring(tonumber(ARGV[3]))}
end
