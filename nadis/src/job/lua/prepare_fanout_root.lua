-- 仅完整匹配基础调用的键和参数布局时使用基础合同，扩展请求始终复验所携带的权威材料。
if not (#KEYS == 4 and #ARGV == 7) then
    -- 业务作用：在仍有效的普通根attempt中持久准备Fanout意图，原子切换租约与创建等待索引。
    -- KEYS前四项为run、leases、waiting、definition，后两项为running与fences。
    -- ARGV前七项沿共同准备合同，后十一项为原attempt、普通合同及完整冻结意图摘要。
    -- 返回PREPARED及原时刻/截止，或ADOPTED及原截止，其他固定拒绝均在首个副作用前返回。
    local maxInteger = 9007199254740991
    local failure

    -- text 业务作用：只读取原子门禁所需的有限控制字段，阻止异常HASH字段扩张准备工作。
    -- 参数说明：
    -- - key：已核对类型的固定HASH。
    -- - field：根控制字段或固定任务槽字段。
    -- - limit：允许读取的字节上限。
    -- 返回：文本或缺席nil；超限记录LIMIT，不读取正文或继续写入。
    local function text(key, field, limit)
        if redis.call('HSTRLEN', key, field) > limit then
            failure = 'LIMIT'
            return nil
        end
        return redis.call('HGET', key, field) or nil
    end

    -- number 业务作用：让准备门禁只依赖共同精确整数，禁止缺席或歧义数字变成有效权威。
    -- 参数说明：
    -- - key：已核对类型的HASH。
    -- - field：本次控制数字字段。
    -- - absent：允许缺席时的明确缺省，nil表示必须存在。
    -- 返回：规范非负整数，deletedRevision另允许-1；非法文本记录STORAGE_MISMATCH。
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
        local parsed = tonumber(value)
        if not parsed or parsed > maxInteger or (value ~= '0' and not string.match(value, '^[1-9][0-9]*$')) then
            failure = 'STORAGE_MISMATCH'
            return 0
        end
        return parsed
    end

    local expectedTypes = {'hash', 'zset', 'zset', 'hash', 'hash', 'hash'}
    local runType
    -- 所有可能读取或改变的坐标先复验类型，不能先发布FANOUT_CREATING再发现索引不可写。
    for index, expected in ipairs(expectedTypes) do
        local actual = redis.call('TYPE', KEYS[index]).ok
        if index == 1 then
            runType = actual
        end
        if actual ~= 'none' and actual ~= expected then
            return {'STORAGE_MISMATCH'}
        end
    end
    if runType == 'none' then
        return {'STATE_MISMATCH'}
    end
    local state = text(KEYS[1], 'state', 32)
    if failure then
        return {failure}
    end
    if not state then
        return {'STORAGE_MISMATCH'}
    end
    -- 已离开普通执行或创建阶段的根由其原状态机收口，准备不能覆盖终态或后续阶段。
    if state ~= 'RUNNING' and state ~= 'FANOUT_CREATING' then
        return {'STATE_MISMATCH'}
    end
    local runID = text(KEYS[1], 'runId', 32)
    local jobName = text(KEYS[1], 'jobName', 128)
    local worker = text(KEYS[1], 'workerName', 128)
    local source = text(KEYS[1], 'schedulerQualifier', 128)
    local definitionSource = text(KEYS[4], 'schedulerQualifier', 128)
    local definitionName = text(KEYS[4], 'jobName', 128)
    local owner = text(KEYS[1], 'owner', 386)
    local token = text(KEYS[1], 'attemptToken', 16)
    local revision = text(KEYS[1], 'definitionRevision', 16)
    local contract = text(KEYS[1], 'contractRevision', 16)
    local schema = text(KEYS[1], 'schemaId', 1024)
    local codec = text(KEYS[1], 'wireCodec', 8)
    local protocol = number(KEYS[1], 'protocolVersion', nil)
    local attempt = number(KEYS[1], 'attempt', nil)
    local lease = number(KEYS[1], 'leaseUntil', nil)
    local fence = number(KEYS[6], ARGV[9], nil)
    local currentRevision = number(KEYS[4], 'definitionRevision', nil)
    local deletedRevision = number(KEYS[4], 'deletedRevision', -1)
    local cancelled = number(KEYS[1], 'cancelRequestedAt', 0)
    local jobState = text(KEYS[4], 'state', 32)
    if failure then
        return {failure}
    end
    -- 固定键中的共享身份与原普通声明必须同时成立，错误来源或合同不能进入跨槽创建路径。
    if runID ~= ARGV[1] or jobName ~= ARGV[9] or worker ~= ARGV[10]
            or source ~= ARGV[11] or definitionSource ~= ARGV[11] or definitionName ~= ARGV[9]
            or protocol <= 0 or protocol > tonumber(ARGV[12]) or revision ~= ARGV[13]
            or contract ~= ARGV[14] or schema ~= ARGV[15] or not codec or codec == ''
            or not string.find(',' .. ARGV[16] .. ',', ',' .. codec .. ',', 1, true) then
        return {'IDENTITY_MISMATCH'}
    end
    -- 已准备的根也须沿原owner和token确认，不能凭同批次标识认领另一条完成权威。
    if owner ~= ARGV[2] or token ~= ARGV[3] then
        return {'STALE_OWNER'}
    end
    if attempt <= 0 or lease <= 0 or currentRevision <= 0
            or not jobState or (jobState ~= 'ENABLED' and jobState ~= 'PAUSED' and jobState ~= 'DISABLED'
            and jobState ~= 'CONFLICT' and jobState ~= 'DELETED') then
        return {'STORAGE_MISMATCH'}
    end
    if attempt > 2147483647 then
        return {'LIMIT'}
    end
    -- 批次身份使用的attempt必须仍是当前attempt，定义历史回退也不能成为新创建依据。
    if attempt ~= tonumber(ARGV[8]) or currentRevision < tonumber(ARGV[13]) then
        return {'IDENTITY_MISMATCH'}
    end
    -- 持久fence回退时不能以准备意图消除旧token的冲突，保留原记录等待明确处理。
    if fence < tonumber(ARGV[3]) then
        return {'FENCING_REGRESSION'}
    end
    -- 删除fence前不移交完成权，原普通完成出口仍负责按删除语义收口当前attempt。
    if jobState == 'DELETED' or tonumber(ARGV[13]) <= deletedRevision then
        return {'JOB_DELETED'}
    end
    -- 已取消的普通根不能再引入新的分片副作用，保持原普通取消收口路径。
    if cancelled > 0 then
        return {'CANCELLED'}
    end
    local occupied = text(KEYS[5], ARGV[9], 32)
    if failure then
        return {failure}
    end
    if occupied and (string.len(occupied) ~= 32 or not string.match(occupied, '^[0-9a-f]+$')) then
        return {'IDENTITY_MISMATCH'}
    end
    -- 准备不释放串行排他槽，只有当前Run仍持槽时才能交给后续跨槽收敛。
    if ARGV[17] == 'PARALLEL' then
        if occupied == ARGV[1] then
            return {'STORAGE_MISMATCH'}
        end
    elseif ARGV[17] == 'SERIAL_QUEUE' or ARGV[17] == 'DISCARD_IF_RUNNING' then
        if occupied ~= ARGV[1] then
            return {'STORAGE_MISMATCH'}
        end
    else
        return {'IDENTITY_MISMATCH'}
    end
    -- 新创建截止只采用完整服务端时刻，非法时间不能发布新的持久等待入口。
    local stamp = redis.call('TIME')
    local seconds, micros = tonumber(stamp[1]), tonumber(stamp[2])
    if not seconds or not micros or seconds < 0 or seconds ~= math.floor(seconds)
            or micros < 0 or micros >= 1000000 or micros ~= math.floor(micros) then
        return {'CLOCK_MISMATCH'}
    end
    local now = seconds * 1000 + math.floor(micros / 1000)
    local duration = tonumber(ARGV[7])
    if now <= 0 or now > maxInteger or duration <= 0 or duration > maxInteger - now then
        return {'CLOCK_MISMATCH'}
    end
    local score = tonumber(redis.call('ZSCORE', KEYS[2], ARGV[1]))
    local waiting = tonumber(redis.call('ZSCORE', KEYS[3], ARGV[1]))
    local retention = redis.call('PTTL', KEYS[1])
    if state == 'FANOUT_CREATING' then
        local fanout = text(KEYS[1], 'fanoutId', 32)
        local snapshot = text(KEYS[1], 'snapshotId', 32)
        local rootAttempt = number(KEYS[1], 'rootAttempt', nil)
        local total = number(KEYS[1], 'shardTotal', nil)
        local deadline = number(KEYS[1], 'createDeadlineAt', nil)
        local digest = text(KEYS[1], 'fanoutIntentDigest', 64)
        if failure then
            return {failure}
        end
        -- 只有完整冻结材料相同才采用既有意图，不凭FanoutID补全缺失证据或改写目标合同。
        if fanout ~= ARGV[4] or snapshot ~= ARGV[5] or rootAttempt ~= attempt
                or total ~= tonumber(ARGV[6]) or digest ~= ARGV[18] then
            return {'INTENT_MISMATCH'}
        end
        -- 只有HASH、已撤普通租约及原等待索引全部一致才可采用，不用重复准备补偿半完成发布。
        if deadline <= 0 or score or not waiting or waiting ~= deadline then
            return {'STORAGE_MISMATCH'}
        end
        if retention ~= -1 and (retention <= 0 or retention <= math.max(0, deadline - now)) then
            return {'RETENTION_LIMIT'}
        end
        return {'ADOPTED', string.format('%.0f', deadline)}
    end
    -- 活租约与恢复索引必须一致，停止或部分发布不能靠准备命令重新取得普通执行权。
    if not score or score ~= lease or waiting then
        return {'STORAGE_MISMATCH'}
    end
    if lease <= now then
        return {'LEASE_EXPIRED'}
    end
    -- 无自动到期的活动根继续由状态机收口；有限TTL必须覆盖创建预算，不能发布即将消失的恢复入口。
    if retention ~= -1 and retention <= duration then
        return {'RETENTION_LIMIT'}
    end
    local deadline = now + duration
    local deadlineText = string.format('%.0f', deadline)
    -- 所有证据在首写之前齐备；先发布持久移交事实，再撤普通租约并建立创建等待，异常仍按可能部分发布处理。
    redis.call('HSET', KEYS[1], 'state', 'FANOUT_CREATING', 'fanoutId', ARGV[4],
            'snapshotId', ARGV[5], 'shardTotal', ARGV[6], 'rootAttempt', ARGV[8],
            'createDeadlineAt', deadlineText, 'fanoutIntentDigest', ARGV[18])
    redis.call('ZREM', KEYS[2], ARGV[1])
    redis.call('ZADD', KEYS[3], deadlineText, ARGV[1])
    return {'PREPARED', string.format('%.0f', now), deadlineText}
else
    -- 业务作用：在普通根 Run 上持久跨 slot Fanout intent，把完成权威从普通 Handler 转移给 Fanout 对账流程。
    -- KEYS[1] 普通根 Run HASH；KEYS[2] leases ZSET；KEYS[3] waiting ZSET；KEYS[4] 任务定义 HASH。
    -- ARGV[1] runId；ARGV[2] owner；ARGV[3] attemptToken；ARGV[4] fanoutId；ARGV[5] snapshotId；ARGV[6] shardTotal；ARGV[7] createTimeoutMs。
    -- 返回：{ADOPTED, deadline}、STATE_MISMATCH、STALE_OWNER、JOB_DELETED，或 {PREPARED, redisNow, deadline}。
    -- 安全不变量：只有当前 owner/token 可把 RUNNING 转为 FANOUT_CREATING；转移完成权前必须复验删除 fence；
    -- 原执行租约与新创建截止索引在同一操作中切换。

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

    local state = redis.call('HGET', KEYS[1], 'state')
    if state == 'FANOUT_CREATING' and redis.call('HGET', KEYS[1], 'fanoutId') == ARGV[4] then
        local deletedRevision = redis.call('HGET', KEYS[4], 'deletedRevision') or '-1'
        local runRevision = redis.call('HGET', KEYS[1], 'definitionRevision') or '0'
        if redis.call('HGET', KEYS[4], 'state') == 'DELETED' or coveredByDeletion(runRevision, deletedRevision) then
            return {'JOB_DELETED'}
        end
        return {'ADOPTED', redis.call('HGET', KEYS[1], 'createDeadlineAt') or '0'}
    end
    if state ~= 'RUNNING' then return {'STATE_MISMATCH'} end
    if redis.call('HGET', KEYS[1], 'owner') ~= ARGV[2]
            or redis.call('HGET', KEYS[1], 'attemptToken') ~= ARGV[3] then return {'STALE_OWNER'} end
    local deletedRevision = redis.call('HGET', KEYS[4], 'deletedRevision') or '-1'
    local runRevision = redis.call('HGET', KEYS[1], 'definitionRevision') or '0'
    if redis.call('HGET', KEYS[4], 'state') == 'DELETED' or coveredByDeletion(runRevision, deletedRevision) then
        -- 当前 attempt 仍由普通完成出口收尾；删除后不再创建新 Fanout intent。
        return {'JOB_DELETED'}
    end
    local time = redis.call('TIME')
    local now = time[1] * 1000 + math.floor(time[2] / 1000)
    local deadline = now + tonumber(ARGV[7])
    -- 一旦进入 FANOUT_CREATING，普通 Handler 不再以普通完成路径提交，必须由跨 slot 对账收敛。
    redis.call('HSET', KEYS[1], 'state', 'FANOUT_CREATING', 'fanoutId', ARGV[4],
            'snapshotId', ARGV[5], 'shardTotal', ARGV[6], 'rootAttempt',
            redis.call('HGET', KEYS[1], 'attempt'), 'createDeadlineAt', deadline)
    redis.call('ZREM', KEYS[2], ARGV[1])
    redis.call('ZADD', KEYS[3], deadline, ARGV[1])
    return {'PREPARED', tostring(now), tostring(deadline)}
end
