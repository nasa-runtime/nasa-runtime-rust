-- 固定延迟的补跑保留 MISFIRE 身份，派发时同样移除了调度成员。终态须按同修订且仍启用的
-- FIXED_DELAY 定义重挂后继，手工触发和其它调度类型的补跑均不能改写该锚点。
-- 仅完整匹配基础调用的键和参数布局时使用基础合同，扩展请求始终复验所携带的权威材料。
if not ((#KEYS == 8 or #KEYS == 10) and #ARGV == 14) then
    -- 业务作用：在原来源及仍有效的普通attempt内提交完成事实，按共享状态机推进重试、终态与有界串行交接。
    -- KEYS前十项与ARGV前十四项沿普通完成合同；额外键为fences，额外参数为Worker、来源、协议、定义与合同、schema、codec和并发类别。
    -- 返回固定单项拒绝或{OK,nextState,redisNow,wakeDelayMs}；脚本异常可能已经部分提交，不授予本地Handler退出证据。
    local maxInteger = 9007199254740991
    local failure

    -- text 业务作用：只获取有界控制材料，避免完成原子段因异常HASH字段扩张。
    -- 参数说明：
    -- - key：本次同槽控制记录。
    -- - field：固定控制字段或冻结任务槽字段。
    -- - limit：允许读取的最大字节。
    -- 返回：原文本或缺席nil；超限先记录LIMIT，不读取正文或继续副作用。
    local function text(key, field, limit)
        if redis.call('HSTRLEN', key, field) > limit then
            failure = 'LIMIT'
            return nil
        end
        return redis.call('HGET', key, field) or nil
    end

    -- number 业务作用：让结果发布及重排只依赖共同精确整数，不用歧义文本恢复执行权。
    -- 参数说明：
    -- - key：已核对类型的HASH。
    -- - field：必需控制数字或已明确允许缺席的字段。
    -- - absent：允许缺席时的缺省，nil表示必须存在。
    -- 返回：规范数字；无租约空串只可用于leaseUntil，deletedRevision允许-1，其他非法材料记录STORAGE_MISMATCH。
    local function number(key, field, absent)
        local value = text(key, field, 16)
        if failure then
            return 0
        end
        if not value or field == 'leaseUntil' and value == '' then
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

    if ARGV[10] ~= 'NORMAL' then
        return {'IDENTITY_MISMATCH'}
    end
    local expectedTypes = {'hash', 'zset', 'zset', 'zset', 'hash', 'zset', 'stream', 'stream', 'hash', 'zset', 'hash'}
    local runType
    -- 完成会移除多个索引并写Completion，所有可预见类型冲突必须在释放旧执行权之前拒绝。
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
    -- 终态及其他非运行态是独立事实，重复完成不得再写结果、索引或Completion。
    if state ~= 'RUNNING' then
        return {'STATE_MISMATCH'}
    end
    local runID = text(KEYS[1], 'runId', 32)
    local jobName = text(KEYS[1], 'jobName', 128)
    local worker = text(KEYS[1], 'workerName', 128)
    local source = text(KEYS[1], 'schedulerQualifier', 128)
    local definitionSource = text(KEYS[9], 'schedulerQualifier', 128)
    local owner = text(KEYS[1], 'owner', 386)
    local token = text(KEYS[1], 'attemptToken', 16)
    local schema = text(KEYS[1], 'schemaId', 1024)
    local codec = text(KEYS[1], 'wireCodec', 8)
    local revision = text(KEYS[1], 'definitionRevision', 16)
    local contract = text(KEYS[1], 'contractRevision', 16)
    local protocol = number(KEYS[1], 'protocolVersion', nil)
    if failure then
        return {failure}
    end
    if runID ~= ARGV[1] or jobName ~= ARGV[4] or worker ~= ARGV[15]
            or source ~= ARGV[16] or definitionSource ~= ARGV[16]
            or protocol > tonumber(ARGV[17]) or revision ~= ARGV[18] or contract ~= ARGV[19]
            or schema ~= ARGV[20] or not codec or codec == ''
            or not string.find(',' .. ARGV[21] .. ',', ',' .. codec .. ',', 1, true) then
        return {'IDENTITY_MISMATCH'}
    end
    -- 只有当前owner与token同时成立才可撤销本attempt，迟到结果不能覆盖另一执行器。
    if owner ~= ARGV[2] or token ~= ARGV[3] then
        return {'STALE_OWNER'}
    end
    local attempt = number(KEYS[1], 'attempt', nil)
    local lease = number(KEYS[1], 'leaseUntil', nil)
    local fence = number(KEYS[11], ARGV[4], nil)
    local runRevision = number(KEYS[1], 'definitionRevision', nil)
    number(KEYS[1], 'contractRevision', nil)
    local trigger = text(KEYS[1], 'triggerType', 32)
    local jobState = text(KEYS[9], 'state', 32)
    local scheduleType = text(KEYS[9], 'scheduleType', 32)
    local currentRevision = number(KEYS[9], 'definitionRevision', nil)
    local deletedRevision = number(KEYS[9], 'deletedRevision', -1)
    local interval = number(KEYS[9], 'intervalMs', 0)
    number(KEYS[1], 'cancelRequestedAt', 0)
    if failure then
        return {failure}
    end
    if attempt <= 0 or lease <= 0 or runRevision <= 0 or currentRevision <= 0
            or not trigger or (jobState ~= 'ENABLED' and jobState ~= 'PAUSED' and jobState ~= 'DELETED'
            and jobState ~= 'DISABLED' and jobState ~= 'CONFLICT') then
        return {'STORAGE_MISMATCH'}
    end
    if attempt > 2147483647 then
        return {'LIMIT'}
    end
    -- fence可以被其他并行Run推进，但回退不能靠完成当前结果掩盖。
    if fence < tonumber(ARGV[3]) then
        return {'FENCING_REGRESSION'}
    end
    local occupied = text(KEYS[5], ARGV[4], 32)
    if failure then
        return {failure}
    end
    if occupied and (string.len(occupied) ~= 32 or not string.match(occupied, '^[0-9a-f]+$')) then
        return {'IDENTITY_MISMATCH'}
    end
    -- 串行槽必须仍由本Run持有；并行Run不能冒领串行交接权威。
    if ARGV[22] == 'PARALLEL' then
        if occupied == ARGV[1] then
            return {'STORAGE_MISMATCH'}
        end
    elseif ARGV[22] == 'SERIAL_QUEUE' or ARGV[22] == 'DISCARD_IF_RUNNING' then
        if occupied ~= ARGV[1] then
            return {'STORAGE_MISMATCH'}
        end
    else
        return {'IDENTITY_MISMATCH'}
    end
    local score = tonumber(redis.call('ZSCORE', KEYS[2], ARGV[1]))
    -- 原租约HASH与恢复索引必须同时存在且一致，部分发布不能由完成命令暗中补偿。
    if not score or score ~= lease then
        return {'STORAGE_MISMATCH'}
    end
    local reaping = ARGV[14] .. 'reaping'
    local reapingType = redis.call('TYPE', reaping).ok
    if reapingType ~= 'none' and reapingType ~= 'set' then
        return {'STORAGE_MISMATCH'}
    end
    local stamp = redis.call('TIME')
    local seconds = tonumber(stamp[1])
    local micros = tonumber(stamp[2])
    if not seconds or not micros or seconds < 0 or seconds ~= math.floor(seconds)
            or micros < 0 or micros >= 1000000 or micros ~= math.floor(micros) then
        return {'CLOCK_MISMATCH'}
    end
    local checkedNow = seconds * 1000 + math.floor(micros / 1000)
    if checkedNow <= 0 or checkedNow > maxInteger then
        return {'CLOCK_MISMATCH'}
    end
    -- 过期旧token不再持有提交权，恢复状态机负责收敛，不能把迟到Handler结果写成当前完成。
    if lease <= checkedNow then
        return {'LEASE_EXPIRED'}
    end
    for _, duration in ipairs({tonumber(ARGV[8]), tonumber(ARGV[9]), interval}) do
        if duration < 0 or duration > maxInteger - checkedNow then
            return {'CLOCK_MISMATCH'}
        end
    end
    if (trigger == 'FIXED_DELAY' or trigger == 'MISFIRE') and jobState == 'ENABLED' and scheduleType == 'FIXED_DELAY'
            and revision == redis.call('HGET', KEYS[9], 'definitionRevision') then
        if interval <= 0 or not text(KEYS[1], 'logicalFireAt', 16) then
            return {'STORAGE_MISMATCH'}
        end
        number(KEYS[1], 'logicalFireAt', nil)
    end
    if failure then
        return {failure}
    end

    local knownStates = {
        CREATED = true,
        QUEUED = true,
        BLOCKED = true,
        RUNNING = true,
        RETRY_WAIT = true,
        FANOUT_CREATING = true,
        WAITING_CHILDREN = true,
        AWAITING_CAPABILITY = true,
        AWAITING_RECEIPT = true,
        RECEIVED = true,
        SUCCEEDED = true,
        FAILED = true,
        DEAD = true,
        SKIPPED = true,
        CANCELLED = true
    }

    -- inspectQueuedRun 业务作用：在槽释放及队首弹出前完整核对有界候选来源，防止先提交本Run再遇到可预见的异域或类型错误。
    -- 参数说明：
    -- - member：将被解释的waitq稳定Run身份。
    -- - rawScore：原非负共同精确逻辑时刻。
    -- 返回：可处理时nil；缺席记录只允许清除坐标，其余畸形、越界或身份冲突拒绝，不读载荷。
    local function inspectQueuedRun(member, rawScore)
        if string.len(member) ~= 32 or not string.match(member, '^[0-9a-f]+$') then
            return 'IDENTITY_MISMATCH'
        end
        local score = tonumber(rawScore)
        if not score or score < 0 or score > maxInteger or score ~= math.floor(score) then
            return 'STORAGE_MISMATCH'
        end
        local key = ARGV[14] .. 'run:' .. member
        local kind = redis.call('TYPE', key).ok
        if kind == 'none' then
            return nil
        end
        if kind ~= 'hash' then
            return 'STORAGE_MISMATCH'
        end
        if text(key, 'runId', 32) ~= member or text(key, 'jobName', 128) ~= ARGV[4]
                or text(key, 'schedulerQualifier', 128) ~= ARGV[16] then
            return failure or 'IDENTITY_MISMATCH'
        end
        local worker = text(key, 'workerName', 128)
        local state = text(key, 'state', 32)
        local revision = number(key, 'definitionRevision', nil)
        if failure then
            return failure
        end
        if not worker or not string.match(worker, '^[A-Za-z0-9][A-Za-z0-9._:%-]*$')
                or revision <= 0 or not knownStates[state] then
            return 'STORAGE_MISMATCH'
        end
        if state == 'BLOCKED' then
            local owner = text(key, 'owner', 386)
            local lease = number(key, 'leaseUntil', 0)
            if failure then
                return failure
            end
            -- BLOCKED不能同时宣称有活动owner或租约；这类半完成记录不能被串行交接暗中复活。
            if owner and owner ~= '' or lease ~= 0 then
                return 'STORAGE_MISMATCH'
            end
        end
        return nil
    end

    if occupied == ARGV[1] then
        -- 当前Run在写前会从waitq移除，多取一个坐标排除自身，仍只解释至多100个其他主记录。
        local candidates = redis.call('ZRANGE', KEYS[6], 0, 100, 'WITHSCORES')
        local inspected = 0
        for index = 1, #candidates, 2 do
            if candidates[index] ~= ARGV[1] then
                local rejected = inspectQueuedRun(candidates[index], candidates[index + 1])
                if rejected then
                    return {rejected}
                end
                inspected = inspected + 1
                if inspected == 100 then
                    break
                end
            end
        end
    end

    -- 全部权威与有限下游坐标已通过后才进入共享完成状态机，后续运行时异常仍保留可能部分写入的结局。
    local now = checkedNow
    local wakeDelayMs = -1
    redis.call('ZREM', KEYS[2], ARGV[1])
    redis.call('ZREM', KEYS[3], ARGV[1])
    redis.call('ZREM', KEYS[4], ARGV[1])
    redis.call('ZREM', KEYS[6], ARGV[1])
    local releasedSlot = false
    if redis.call('HGET', KEYS[5], ARGV[4]) == ARGV[1] then
        redis.call('HDEL', KEYS[5], ARGV[4])
        releasedSlot = true
    end

    local result = ARGV[5]
    local attempt = tonumber(redis.call('HGET', KEYS[1], 'attempt') or '0')
    local nextState
    if result == 'SUCCESS' then
        nextState = 'SUCCEEDED'
    elseif result == 'CANCELLED' then
        nextState = 'CANCELLED'
    elseif result == 'RETRY' and attempt < tonumber(ARGV[7]) then
        nextState = 'RETRY_WAIT'
    elseif result == 'RETRY' then
        nextState = 'DEAD'
    else
        nextState = 'FAILED'
    end

    -- 删除 fence：任务已删除（或 Run 落在删除修订 fence 内）时不再建立新 attempt。
    -- RETRY 与协作式 CANCELLED 都按删除终态归因，避免删除后才被拒绝的 Fanout 创建丢失删除原因；
    -- 已经完成的 SUCCESS、失败与超时仍保留当前 attempt 的真实执行结果。
    -- 该约束同时保证删除收敛期间任务索引成员只减不增，后台 reaper 才能安全判定归零。
    local jobState = redis.call('HGET', KEYS[9], 'state')
    local deletedRevision = tonumber(redis.call('HGET', KEYS[9], 'deletedRevision') or '-1')
    local runRevision = tonumber(redis.call('HGET', KEYS[1], 'definitionRevision') or '0')
    local deletedByFence = jobState == 'DELETED' or runRevision <= deletedRevision
    if deletedByFence and (nextState == 'RETRY_WAIT' or result == 'CANCELLED') then
        nextState = 'CANCELLED'
        result = 'JOB_DELETED'
    end
    redis.call('HSET', KEYS[1], 'state', nextState, 'resultCode', result,
            'resultSummary', ARGV[6], 'finishedAt', now, 'owner', '', 'leaseUntil', '')
    -- 与 FANOUT 分支同一条不变量：成功终态清除状态推进异常标记，失败与取消保留归因。
    if nextState == 'SUCCEEDED' then
        redis.call('HDEL', KEYS[1], 'errorType')
    end
    if nextState == 'RETRY_WAIT' then
        local nextVisibleAt = now + tonumber(ARGV[8])
        redis.call('HSET', KEYS[1], 'nextVisibleAt', nextVisibleAt)
        redis.call('ZADD', KEYS[3], nextVisibleAt, ARGV[1])
        wakeDelayMs = tonumber(ARGV[8])
    else
        redis.call('XADD', KEYS[7], 'MAXLEN', '~', 100000, '*', 'runId', ARGV[1], 'state', nextState, 'resultCode', result)
        redis.call('PEXPIRE', KEYS[1], ARGV[9])
        -- 固定延迟重排前必须复验定义未换代：Run 携带的 definitionRevision 与当前定义相等、
        -- 定义仍为 ENABLED 且仍声明 FIXED_DELAY。缺任一条件时，旧执行实例会取得新定义的调度写权，
        -- 把已改为 FIXED_RATE/CRON 的定义拉回旧固定延迟节奏，覆盖新修订已计算的调度时刻。
        local terminalTrigger = redis.call('HGET', KEYS[1], 'triggerType')
        if (terminalTrigger == 'FIXED_DELAY' or terminalTrigger == 'MISFIRE')
                and redis.call('HGET', KEYS[9], 'state') == 'ENABLED'
                and redis.call('HGET', KEYS[9], 'scheduleType') == 'FIXED_DELAY'
                and redis.call('HGET', KEYS[1], 'definitionRevision') == redis.call('HGET', KEYS[9], 'definitionRevision') then
            local nextFireAt = now + tonumber(redis.call('HGET', KEYS[9], 'intervalMs') or '0')
            redis.call('HSET', KEYS[9], 'lastFireAt', redis.call('HGET', KEYS[1], 'logicalFireAt'),
                    'nextFireAt', nextFireAt)
            redis.call('ZADD', KEYS[10], nextFireAt, ARGV[4])
        end
    end
    if releasedSlot then
        -- 只在确认当前 Run 仍占有串行槽时处理下一队首，避免迟到完成重复推进。删除 fence 内的
        -- BLOCKED 成员在这里直接终态化；任务已用更高修订号重建时继续越过旧成员，直到开放首个
        -- fence 外成员，否则空出的串行槽会让新修订积压永久失去唤醒者。
        local prefix = ARGV[14]
        local handoffComplete = false
        for index = 1, 100 do
            local nextEntry = redis.call('ZPOPMIN', KEYS[6], 1)
            if not nextEntry[1] then
                handoffComplete = true
                break
            end
            local nextRunKey = prefix .. 'run:' .. nextEntry[1]
            if redis.call('HGET', nextRunKey, 'state') == 'BLOCKED' then
                local nextRevision = tonumber(redis.call('HGET', nextRunKey, 'definitionRevision') or '0')
                if jobState == 'DELETED' or nextRevision <= deletedRevision then
                    redis.call('HSET', nextRunKey, 'state', 'CANCELLED', 'finishedAt', now,
                            'resultCode', 'JOB_DELETED')
                    redis.call('ZREM', KEYS[2], nextEntry[1])
                    redis.call('ZREM', KEYS[3], nextEntry[1])
                    redis.call('ZREM', KEYS[4], nextEntry[1])
                    redis.call('XADD', KEYS[7], 'MAXLEN', '~', 100000, '*',
                            'runId', nextEntry[1], 'state', 'CANCELLED', 'resultCode', 'JOB_DELETED')
                    redis.call('PEXPIRE', nextRunKey, ARGV[9])
                else
                    -- 合法队首先回到统一可见索引，任务暂停门禁和正常派发都由 promoter 复验。
                    local visibleAt = now
                    redis.call('HSET', nextRunKey, 'state', 'QUEUED', 'nextVisibleAt', visibleAt)
                    redis.call('ZADD', KEYS[3], visibleAt, nextEntry[1])
                    wakeDelayMs = 0
                    handoffComplete = true
                    break
                end
            end
        end
        -- 单次完成脚本最多处理固定数量的队首；余量登记给有界 reaper，避免积压规模放大原子脚本耗时。
        if not handoffComplete and redis.call('ZCARD', KEYS[6]) > 0 then
            redis.call('SADD', prefix .. 'reaping', ARGV[4])
        end
    end
    return {'OK', nextState, string.format('%.0f', now), string.format('%.0f', wakeDelayMs)}
else
    -- 业务作用：提交普通 Run 或 Fanout shard 的当前 attempt 结果，根据重试上限进入下一可执行状态或终态。
    -- KEYS（NORMAL）：Run HASH、leases ZSET、visible ZSET、waiting ZSET、running HASH、任务 waitq、completion Stream、Dispatch Stream、任务 HASH、schedule ZSET。
    -- KEYS（FANOUT）：shard HASH、leases ZSET、ready ZSET、receipts ZSET、Fanout 根 HASH、roots/watch ZSET、completion Stream、GC ZSET。
    -- ARGV[1..10] runId/shardRunId、owner、attemptToken、jobName/workerName、resultCode、resultSummary、maxAttempts、retryDelayMs、retentionMs、NORMAL/FANOUT；
    -- FANOUT ARGV[11..13] fanoutId、seq、assignmentEpoch；NORMAL ARGV[14] 分片键前缀，FANOUT ARGV[14] 期望 executionKey。
    -- 返回：STATE_MISMATCH、STALE_OWNER、STALE_ASSIGNMENT、IDENTITY_MISMATCH，或 {OK, nextState, redisNow, optionalWakeDelayMs}。
    -- 安全不变量：owner 与 attemptToken 必须同时匹配；Fanout 还必须匹配 assignmentEpoch 与 executionKey；释放执行权、写结果与推进队首在同一 slot 内提交。

    -- 业务作用：按原生正整数修订判断一次运行是否落入删除范围，避免浮点舍入取消较新的运行。
    -- 参数说明：
    -- - revision：运行保存的规范十进制修订。
    -- - deleted：任务保留的删除修订，-1 表示尚无删除。
    -- - reaping：释放串行槽后的同槽回收集合，其它调用省略。
    -- - job：需要保留后续交接责任的任务名。
    -- 返回：只有不高于已有删除边界的运行才可按删除处理。
    local function coveredByDeletion(revision, deleted, reaping, job)
        if (revision ~= '0' and not string.match(revision, '^[1-9]%d*$'))
                or (deleted ~= '-1' and deleted ~= '0' and not string.match(deleted, '^[1-9]%d*$')) then
            if reaping then
                -- 原 owner 已收尾；队首保持原位，由回收器在记录恢复后继续交接。
                redis.call('SADD', reaping, job)
            end
            error('invalid stored definition revision')
        end
        return deleted ~= '-1' and (#revision < #deleted or (#revision == #deleted and revision <= deleted))
    end

    if ARGV[10] == 'FANOUT' then
        if redis.call('HGET', KEYS[1], 'state') ~= 'RUNNING' then return {'STATE_MISMATCH'} end
        if redis.call('HGET', KEYS[1], 'owner') ~= ARGV[2]
                or redis.call('HGET', KEYS[1], 'attemptToken') ~= ARGV[3] then return {'STALE_OWNER'} end
        if redis.call('HGET', KEYS[1], 'assignmentEpoch') ~= ARGV[13] then return {'STALE_ASSIGNMENT'} end
        -- executionKey 与 workerName 复验：完成结果只能记到调用方实际执行的那个分片身份上，
        -- 记录被错误改写时宁可拒绝完成并交给租约恢复，也不能把结果计入另一个分片的聚合计数。
        if redis.call('HGET', KEYS[1], 'executionKey') ~= ARGV[14]
                or redis.call('HGET', KEYS[1], 'workerName') ~= ARGV[4] then
            return {'IDENTITY_MISMATCH'}
        end
        local time = redis.call('TIME')
        local now = time[1] * 1000 + math.floor(time[2] / 1000)
        local member = ARGV[11] .. ':' .. ARGV[12]
        -- 新终态需要写入看门索引，在释放租约前排除不兼容的键类型。
        local watchType = redis.call('TYPE', KEYS[6]).ok
        if watchType ~= 'zset' and watchType ~= 'none' then
            return {'STATE_MISMATCH'}
        end
        redis.call('ZREM', KEYS[2], member)
        redis.call('ZREM', KEYS[3], member)
        redis.call('ZREM', KEYS[4], member)
        local attempt = tonumber(redis.call('HGET', KEYS[1], 'attempt') or '0')
        local submittedResult = ARGV[5]
        -- 根已进入 CANCELLING 时不再接受 shard 的新重试，当前完成统一按取消收敛。
        if redis.call('HGET', KEYS[5], 'state') == 'CANCELLING' then submittedResult = 'CANCELLED' end
        if submittedResult == 'RETRY' and attempt < tonumber(ARGV[7]) then
            local startVisibleAt = now + tonumber(ARGV[8])
            redis.call('HSET', KEYS[1], 'state', 'RECEIVED', 'owner', '', 'leaseUntil', '',
                    'resultCode', submittedResult, 'resultSummary', ARGV[6], 'startVisibleAt', startVisibleAt)
            redis.call('ZADD', KEYS[3], startVisibleAt, member)
            return {'OK', 'RECEIVED', tostring(now)}
        end
        local nextState = submittedResult == 'SUCCESS' and 'SUCCEEDED'
                or (submittedResult == 'CANCELLED' and 'CANCELLED'
                or (submittedResult == 'RETRY' and 'DEAD' or 'FAILED'))
        redis.call('HSET', KEYS[1], 'state', nextState, 'owner', '', 'leaseUntil', '',
                'finishedAt', now, 'resultCode', submittedResult, 'resultSummary', ARGV[6])
        -- 成功终态与"状态推进异常"标记不能同时为真：终态记录会在保留期内被审计读取，
        -- 残留的 errorType 会把成功分片当作失败统计。失败与取消终态保留最后一次异常归因。
        if nextState == 'SUCCEEDED' then redis.call('HDEL', KEYS[1], 'errorType') end
        local counter = nextState == 'SUCCEEDED' and 'successCount'
                or (nextState == 'FAILED' and 'failedCount'
                or (nextState == 'DEAD' and 'deadCount' or 'cancelledCount'))
        redis.call('HINCRBY', KEYS[5], counter, 1)
        local terminal = tonumber(redis.call('HGET', KEYS[5], 'successCount') or '0')
                + tonumber(redis.call('HGET', KEYS[5], 'failedCount') or '0')
                + tonumber(redis.call('HGET', KEYS[5], 'deadCount') or '0')
                + tonumber(redis.call('HGET', KEYS[5], 'skippedCount') or '0')
                + tonumber(redis.call('HGET', KEYS[5], 'cancelledCount') or '0')
        local total = tonumber(redis.call('HGET', KEYS[5], 'shardTotal') or '0')
        if terminal == total then
            -- 最后一个 shard 原子决定根终态，不依赖完成顺序。
            local failed = tonumber(redis.call('HGET', KEYS[5], 'failedCount') or '0')
                    + tonumber(redis.call('HGET', KEYS[5], 'deadCount') or '0')
            local skipped = tonumber(redis.call('HGET', KEYS[5], 'skippedCount') or '0')
            local cancelled = tonumber(redis.call('HGET', KEYS[5], 'cancelledCount') or '0')
            local cancelling = redis.call('HGET', KEYS[5], 'state') == 'CANCELLING'
            local rootState = cancelling and 'CANCELLED' or (failed > 0 and 'FAILED'
                    or (skipped > 0 and 'PARTIAL_FAILED'
                    or (cancelled == total and 'CANCELLED' or 'SUCCEEDED')))
            local expireAt = now + tonumber(ARGV[9])
            redis.call('HSET', KEYS[5], 'state', rootState, 'finishedAt', now, 'expireAt', expireAt)
            -- 同槽唤醒普通根回填，避免沿用运行期的长看门间隔。
            redis.call('HSET', KEYS[5], 'nextWatchAt', now)
            redis.call('ZADD', KEYS[6], now, ARGV[11])
            redis.call('ZADD', KEYS[8], expireAt, ARGV[11])
            redis.call('XADD', KEYS[7], 'MAXLEN', '~', 100000, '*', 'event', 'FANOUT_COMPLETED',
                    'fanoutId', ARGV[11], 'rootRunId', redis.call('HGET', KEYS[5], 'rootRunId'), 'state', rootState)
        end
        return {'OK', nextState, tostring(now)}
    end

    if redis.call('HGET', KEYS[1], 'state') ~= 'RUNNING' then return {'STATE_MISMATCH'} end
    if redis.call('HGET', KEYS[1], 'owner') ~= ARGV[2] or redis.call('HGET', KEYS[1], 'attemptToken') ~= ARGV[3] then
        return {'STALE_OWNER'}
    end
    local time = redis.call('TIME')
    local now = time[1] * 1000 + math.floor(time[2] / 1000)
    local wakeDelayMs = -1
    -- 当前运行的修订证据不完整时必须保留租约索引与串行槽，以便恢复后重新裁决。
    local jobState = redis.call('HGET', KEYS[9], 'state')
    local deletedRevision = redis.call('HGET', KEYS[9], 'deletedRevision') or '-1'
    local runRevision = redis.call('HGET', KEYS[1], 'definitionRevision') or '0'
    local deletedByFence = jobState == 'DELETED' or coveredByDeletion(runRevision, deletedRevision)
    redis.call('ZREM', KEYS[2], ARGV[1])
    redis.call('ZREM', KEYS[3], ARGV[1])
    redis.call('ZREM', KEYS[4], ARGV[1])
    redis.call('ZREM', KEYS[6], ARGV[1])
    local releasedSlot = false
    if redis.call('HGET', KEYS[5], ARGV[4]) == ARGV[1] then
        redis.call('HDEL', KEYS[5], ARGV[4])
        releasedSlot = true
    end

    local result = ARGV[5]
    local attempt = tonumber(redis.call('HGET', KEYS[1], 'attempt') or '0')
    local nextState
    if result == 'SUCCESS' then nextState = 'SUCCEEDED'
    elseif result == 'CANCELLED' then nextState = 'CANCELLED'
    elseif result == 'RETRY' and attempt < tonumber(ARGV[7]) then nextState = 'RETRY_WAIT'
    elseif result == 'RETRY' then nextState = 'DEAD'
    else nextState = 'FAILED' end

    -- 删除 fence：任务已删除（或 Run 落在删除修订 fence 内）时不再建立新 attempt。
    -- RETRY 与协作式 CANCELLED 都按删除终态归因，避免删除后才被拒绝的 Fanout 创建丢失删除原因；
    -- 已经完成的 SUCCESS、失败与超时仍保留当前 attempt 的真实执行结果。
    -- 该约束同时保证删除收敛期间任务索引成员只减不增，后台 reaper 才能安全判定归零。
    if deletedByFence and (nextState == 'RETRY_WAIT' or result == 'CANCELLED') then
        nextState = 'CANCELLED'
        result = 'JOB_DELETED'
    end
    redis.call('HSET', KEYS[1], 'state', nextState, 'resultCode', result,
            'resultSummary', ARGV[6], 'finishedAt', now, 'owner', '', 'leaseUntil', '')
    -- 与 FANOUT 分支同一条不变量：成功终态清除状态推进异常标记，失败与取消保留归因。
    if nextState == 'SUCCEEDED' then redis.call('HDEL', KEYS[1], 'errorType') end
    if nextState == 'RETRY_WAIT' then
        local nextVisibleAt = now + tonumber(ARGV[8])
        redis.call('HSET', KEYS[1], 'nextVisibleAt', nextVisibleAt)
        redis.call('ZADD', KEYS[3], nextVisibleAt, ARGV[1])
        wakeDelayMs = tonumber(ARGV[8])
    else
        redis.call('XADD', KEYS[7], 'MAXLEN', '~', 100000, '*', 'runId', ARGV[1], 'state', nextState, 'resultCode', result)
        redis.call('PEXPIRE', KEYS[1], ARGV[9])
        -- 固定延迟重排前必须复验定义未换代：Run 携带的 definitionRevision 与当前定义相等、
        -- 定义仍为 ENABLED 且仍声明 FIXED_DELAY。缺任一条件时，旧执行实例会取得新定义的调度写权，
        -- 把已改为 FIXED_RATE/CRON 的定义拉回旧固定延迟节奏，覆盖新修订已计算的调度时刻。
        local terminalTrigger = redis.call('HGET', KEYS[1], 'triggerType')
        if (terminalTrigger == 'FIXED_DELAY' or terminalTrigger == 'MISFIRE')
                and redis.call('HGET', KEYS[9], 'state') == 'ENABLED'
                and redis.call('HGET', KEYS[9], 'scheduleType') == 'FIXED_DELAY'
                and redis.call('HGET', KEYS[1], 'definitionRevision') == redis.call('HGET', KEYS[9], 'definitionRevision') then
            local nextFireAt = now + tonumber(redis.call('HGET', KEYS[9], 'intervalMs') or '0')
            redis.call('HSET', KEYS[9], 'lastFireAt', redis.call('HGET', KEYS[1], 'logicalFireAt'),
                    'nextFireAt', nextFireAt)
            redis.call('ZADD', KEYS[10], nextFireAt, ARGV[4])
        end
    end
    if releasedSlot then
        -- 只在确认当前 Run 仍占有串行槽时处理下一队首，避免迟到完成重复推进。删除 fence 内的
        -- BLOCKED 成员在这里直接终态化；任务已用更高修订号重建时继续越过旧成员，直到开放首个
        -- fence 外成员，否则空出的串行槽会让新修订积压永久失去唤醒者。
        local prefix = ARGV[14]
        local handoffComplete = false
        for index = 1, 100 do
            local nextEntry = redis.call('ZRANGE', KEYS[6], 0, 0)
            if not nextEntry[1] then
                handoffComplete = true
                break
            end
            local nextRunKey = prefix .. 'run:' .. nextEntry[1]
            local blocked = redis.call('HGET', nextRunKey, 'state') == 'BLOCKED'
            -- Lua 报错不会回滚已执行的出队，因此先核实删除范围，再交接或取消原队首。
            local nextRevision = blocked and (redis.call('HGET', nextRunKey, 'definitionRevision') or '0')
            local deleted = blocked and (jobState == 'DELETED'
                    or coveredByDeletion(nextRevision, deletedRevision, prefix .. 'reaping', ARGV[4]))
            redis.call('ZREM', KEYS[6], nextEntry[1])
            if blocked then
                if deleted then
                    redis.call('HSET', nextRunKey, 'state', 'CANCELLED', 'finishedAt', now,
                            'resultCode', 'JOB_DELETED')
                    redis.call('ZREM', KEYS[2], nextEntry[1])
                    redis.call('ZREM', KEYS[3], nextEntry[1])
                    redis.call('ZREM', KEYS[4], nextEntry[1])
                    redis.call('XADD', KEYS[7], 'MAXLEN', '~', 100000, '*',
                            'runId', nextEntry[1], 'state', 'CANCELLED', 'resultCode', 'JOB_DELETED')
                    redis.call('PEXPIRE', nextRunKey, ARGV[9])
                else
                    -- 合法队首先回到统一可见索引，任务暂停门禁和正常派发都由 promoter 复验。
                    local visibleAt = now
                    redis.call('HSET', nextRunKey, 'state', 'QUEUED', 'nextVisibleAt', visibleAt)
                    redis.call('ZADD', KEYS[3], visibleAt, nextEntry[1])
                    wakeDelayMs = 0
                    handoffComplete = true
                    break
                end
            end
        end
        -- 单次完成脚本最多处理固定数量的队首；余量登记给有界 reaper，避免积压规模放大原子脚本耗时。
        if not handoffComplete and redis.call('ZCARD', KEYS[6]) > 0 then
            redis.call('SADD', prefix .. 'reaping', ARGV[4])
        end
    end
    return {'OK', nextState, tostring(now), tostring(wakeDelayMs)}
end
