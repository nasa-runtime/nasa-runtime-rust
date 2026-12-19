-- 固定延迟的补跑保留 MISFIRE 身份，派发时同样移除了调度成员。终态须按同修订且仍启用的
-- FIXED_DELAY 定义重挂后继，手工触发和其它调度类型的补跑均不能改写该锚点。
-- 仅完整匹配基础调用的键和参数布局时使用基础合同，扩展请求始终复验所携带的权威材料。
if not (#KEYS == 9 and #ARGV == 4) then
    -- 业务作用：取消原普通Run；运行中及Fanout创建、等待根只发布协作信号，未开始的Run原子收口并按实际串行槽资格交接队首。
    -- KEYS沿共同9键合同，原生确认附同槽fence；ARGV为普通取消材料，原生确认附当前原尝试坐标。
    -- 返回普通取消回执、待验证派生身份的原生候选或固定拒绝；全部可预见门禁在第一次写入前检查。
    local maxInteger = 9007199254740991
    local failure

    -- text 业务作用：只读取有界控制字段，载荷和异常元数据不能放大取消原子段。
    -- 参数说明：
    -- - key：已核对类型的HASH。
    -- - field：固定控制字段。
    -- - limit：允许的字节上限。
    -- 返回：字段文本或缺席nil；超限记录LIMIT，不继续发布。
    local function text(key, field, limit)
        if redis.call('HSTRLEN', key, field) > limit then
            failure = 'LIMIT'
            return nil
        end
        return redis.call('HGET', key, field) or nil
    end

    -- number 业务作用：只允许共同精确整数参与删除fence、租约、保留与固定延迟计算。
    -- 参数说明：
    -- - key：已核对类型的HASH。
    -- - field：固定数字字段。
    -- - absent：缺席或空租约允许的缺省，nil表示必须存在。
    -- 返回：规范整数；deletedRevision允许-1，非法材料记录STORAGE_MISMATCH并拒绝发布。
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
        local result = tonumber(value)
        if not result or result > maxInteger or value ~= '0' and not string.match(value, '^[1-9][0-9]*$') then
            failure = 'STORAGE_MISMATCH'
            return 0
        end
        return result
    end

    local runType
    local types = {'hash', 'zset', 'zset', 'zset', 'hash', 'zset', 'stream', 'hash', 'zset'}
    -- 类型和后续收敛入口先核对，不能先写取消终态再发现完成索引或串行队列不可写。
    for index, expected in ipairs(types) do
        local actual = redis.call('TYPE', KEYS[index]).ok
        if index == 1 then
            runType = actual
        end
        if actual ~= 'none' and actual ~= expected then
            return {'STORAGE_MISMATCH'}
        end
    end
    local reapingType = redis.call('TYPE', ARGV[4] .. 'reaping').ok
    if reapingType ~= 'none' and reapingType ~= 'set' then
        return {'STORAGE_MISMATCH'}
    end
    local definitionSource = text(KEYS[8], 'schedulerQualifier', 128)
    if failure then
        return {failure}
    end
    if definitionSource and definitionSource ~= '' and definitionSource ~= ARGV[5] then
        return {'IDENTITY_MISMATCH'}
    end
    if runType == 'none' then
        return {'NOT_FOUND'}
    end
    local state = text(KEYS[1], 'state', 32)
    local runID = text(KEYS[1], 'runId', 32)
    local jobName = text(KEYS[1], 'jobName', 128)
    local worker = text(KEYS[1], 'workerName', 128)
    local source = text(KEYS[1], 'schedulerQualifier', 128)
    local protocol = number(KEYS[1], 'protocolVersion', nil)
    local runRevision = number(KEYS[1], 'definitionRevision', nil)
    local fanout = text(KEYS[1], 'fanoutId', 32)
    local snapshot = text(KEYS[1], 'snapshotId', 64)
    local rootAttempt = text(KEYS[1], 'rootAttempt', 16)
    local createDeadline = text(KEYS[1], 'createDeadlineAt', 16)
    local fanoutState = state == 'FANOUT_CREATING' or state == 'WAITING_CHILDREN'
    local confirmNative = #ARGV > 6
    if failure then
        return {failure}
    end
    if runID ~= ARGV[1] or jobName ~= ARGV[2] or source ~= ARGV[5]
            or not worker or not string.match(worker, '^[A-Za-z0-9][A-Za-z0-9._:%-]*$')
            or protocol <= 0 or protocol > tonumber(ARGV[6]) then
        return {'IDENTITY_MISMATCH'}
    end
    if not fanoutState and (fanout and fanout ~= '' or snapshot and snapshot ~= ''
            or rootAttempt and rootAttempt ~= '' and rootAttempt ~= '0'
            or createDeadline and createDeadline ~= '' and createDeadline ~= '0') then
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
    -- 创建和等待根只接收信号，桶保护、跨槽对账与普通终态仍由各自的当前权威推进。
    if (not ordinaryStates[state] and not fanoutState) or runRevision <= 0 then
        return {'IDENTITY_MISMATCH'}
    end
    if state == 'SUCCEEDED' or state == 'FAILED' or state == 'DEAD' or state == 'SKIPPED' or state == 'CANCELLED' then
        return {'ALREADY_COMPLETED'}
    end
    -- 原生候选在复验前可能已退出或换代；确认只作用于当前原生 Fanout 普通尝试。
    if confirmNative and (not fanoutState or #KEYS ~= 10 or #ARGV ~= 14 or redis.call('TYPE', KEYS[10]).ok ~= 'hash') then
        return {'STORAGE_MISMATCH'}
    end
    local definitionJob = text(KEYS[8], 'jobName', 128)
    local jobState = text(KEYS[8], 'state', 32)
    local revision = number(KEYS[8], 'definitionRevision', nil)
    local deletedRevision = number(KEYS[8], 'deletedRevision', -1)
    local owner = text(KEYS[1], 'owner', 386)
    local lease = number(KEYS[1], 'leaseUntil', 0)
    local attempt = number(KEYS[1], 'attempt', nil)
    local token = number(KEYS[1], 'attemptToken', 0)
    if failure then
        return {failure}
    end
    if definitionSource ~= ARGV[5] or definitionJob ~= ARGV[2] then
        return {'IDENTITY_MISMATCH'}
    end
    if revision < runRevision or deletedRevision > revision or attempt > 2147483647
            or (jobState ~= 'ENABLED' and jobState ~= 'DISABLED' and jobState ~= 'PAUSED'
            and jobState ~= 'CONFLICT' and jobState ~= 'DELETED') then
        return {'STORAGE_MISMATCH'}
    end
    if state == 'RUNNING' then
        if not owner or owner == '' or lease <= 0 or attempt <= 0 or token <= 0 then
            return {'STORAGE_MISMATCH'}
        end
    elseif not fanoutState and (owner and owner ~= '' or lease ~= 0) then
        -- 未开始记录仍持有活动owner或租约意味着半完成发布，取消不能把真实业务伪装成已经终止。
        return {'STORAGE_MISMATCH'}
    end
    local clock = redis.call('TIME')
    local seconds, micros = tonumber(clock[1]), tonumber(clock[2])
    if not seconds or not micros or seconds < 0 or micros < 0 or micros >= 1000000
            or seconds ~= math.floor(seconds) or micros ~= math.floor(micros)
            or seconds > math.floor(maxInteger / 1000) then
        return {'CLOCK_MISMATCH'}
    end
    local checkedNow = seconds * 1000 + math.floor(micros / 1000)
    if checkedNow <= 0 or checkedNow > maxInteger then
        return {'CLOCK_MISMATCH'}
    end
    local occupied = text(KEYS[5], ARGV[2], 32)
    if failure then
        return {failure}
    end
    if occupied and (#occupied ~= 32 or string.find(occupied, '[^0-9a-f]')) then
        return {'IDENTITY_MISMATCH'}
    end
    local cooperative = state == 'RUNNING' or fanoutState
    local nativeTotal
    if fanoutState then
        local total = number(KEYS[1], 'shardTotal', nil)
        local originalAttempt = number(KEYS[1], 'rootAttempt', nil)
        local deadline = number(KEYS[1], 'createDeadlineAt', nil)
        local prepareIntent = text(KEYS[1], 'fanoutIntentDigest', 64)
        local waitingIntent = text(KEYS[1], 'fanoutWaitingIntentDigest', 64)
        local commitIntent = text(KEYS[1], 'fanoutCommitIntentDigest', 64)
        local commitTime = text(KEYS[1], 'fanoutCommittedAt', 16)
        local completion = text(KEYS[1], 'fanoutCompletionId', 41)
        local waitingAt = text(KEYS[1], 'waitDeadlineAt', 16)
        local native = not (prepareIntent or waitingIntent or commitIntent or commitTime or completion)
        if failure then
            return {failure}
        end
        if not fanout or #fanout ~= 32 or string.find(fanout, '[^0-9a-f]')
                or not snapshot or #snapshot ~= 32 or string.find(snapshot, '[^0-9a-f]')
                or (not native and (not prepareIntent or #prepareIntent ~= 64 or string.find(prepareIntent, '[^0-9a-f]')))
                or (confirmNative and not native)
                or total <= 0 or total > 1024 or attempt <= 0 or originalAttempt ~= attempt
                or deadline <= 0 or lease <= 0 or token <= 0 then
            return {'STORAGE_MISMATCH'}
        end
        local expectedWaiting = deadline
        if state == 'FANOUT_CREATING' then
            -- 准备完成后普通lease已撤销；等待转换的任一先写字段出现都代表尚未完成的责任移交。
            if not owner or owner == '' or waitingIntent or commitIntent or commitTime or completion or waitingAt then
                return {'STORAGE_MISMATCH'}
            end
        elseif native then
            expectedWaiting = number(KEYS[1], 'waitDeadlineAt', nil)
            if failure or owner ~= '' or expectedWaiting <= 0 then
                return {failure or 'STORAGE_MISMATCH'}
            end
        else
            local committed = number(KEYS[1], 'fanoutCommittedAt', nil)
            expectedWaiting = number(KEYS[1], 'waitDeadlineAt', nil)
            if failure then
                return {failure}
            end
            if owner ~= '' or not waitingIntent or #waitingIntent ~= 64 or string.find(waitingIntent, '[^0-9a-f]')
                    or not commitIntent or #commitIntent ~= 64 or string.find(commitIntent, '[^0-9a-f]')
                    or committed <= 0 or committed >= deadline or expectedWaiting <= committed then
                return {'STORAGE_MISMATCH'}
            end
            -- 完成消息坐标必须规范且非零，不能把部分提交的等待状态当作已交接的根。
            local left, right = string.match(completion or '', '^([0-9]+)%-([0-9]+)$')
            for _, part in ipairs({left or '', right or ''}) do
                if part == '' or #part > 20 or (#part > 1 and string.sub(part, 1, 1) == '0')
                        or (#part == 20 and part > '18446744073709551615') then
                    return {'STORAGE_MISMATCH'}
                end
            end
            if completion == '0-0' then
                return {'STORAGE_MISMATCH'}
            end
            if committed > checkedNow then
                return {'CLOCK_MISMATCH'}
            end
        end
        -- 信号不能掩盖普通执行索引残留或丢失的恢复坐标，也不能通过重复取消补齐半完成转换。
        if tonumber(redis.call('ZSCORE', KEYS[4], ARGV[1])) ~= expectedWaiting
                or redis.call('ZSCORE', KEYS[2], ARGV[1]) or redis.call('ZSCORE', KEYS[3], ARGV[1])
                or redis.call('ZSCORE', KEYS[6], ARGV[1]) then
            return {'STORAGE_MISMATCH'}
        end
        if native then
            local tokenText = string.format('%.0f', token)
            local coordinates = {fanout, rootAttempt, state, snapshot, tokenText, owner, createDeadline, waitingAt or ''}
            if not confirmNative then
                -- FanoutID 的共同摘要由调用方重新派生，通过前不发协作信号。
                return {'NATIVE_FANOUT', unpack(coordinates)}
            end
            for i, value in ipairs(coordinates) do
                if value ~= ARGV[6 + i] then
                    return {'STORAGE_MISMATCH'}
                end
            end
            local concurrency = text(KEYS[1], 'concurrency', 23)
            if not concurrency and revision == runRevision then
                concurrency = text(KEYS[8], 'concurrency', 23) or ''
            end
            local fence = number(KEYS[10], ARGV[2], nil)
            -- 原并发合同可证时复核串行占用。原生旧记录未保留角色且定义已换代时，信号保留单活索引，由收尾方核对并处理。
            if failure or fence < token or (concurrency
                    and ((concurrency ~= 'PARALLEL' and concurrency ~= 'SERIAL_QUEUE' and concurrency ~= 'DISCARD_IF_RUNNING')
                    or (concurrency == 'PARALLEL') == (occupied == ARGV[1]))) then
                return {failure or 'STORAGE_MISMATCH'}
            end
            nativeTotal = tostring(total)
        end
    end
    if cooperative then
        local cancelled = number(KEYS[1], 'cancelRequestedAt', 0)
        if failure then
            return {failure}
        end
        if cancelled > checkedNow then
            return {'CLOCK_MISMATCH'}
        end
        -- 首次信号决定截止前取消的归因；重复受理不改时刻，不释放owner、历史租约、槽位或等待坐标。
        if cancelled == 0 then
            redis.call('HSET', KEYS[1], 'cancelRequestedAt', checkedNow)
        end
        if nativeTotal then
            -- 普通信号先持久，再把同次原范围与 Redis 时刻交给桶保护。
            return {'NATIVE_SIGNAL', string.format('%.0f', checkedNow), nativeTotal}
        end
        return {'OK'}
    end
    if state ~= 'RUNNING' then
        if checkedNow > maxInteger - tonumber(ARGV[3]) then
            return {'CLOCK_MISMATCH'}
        end
        local trigger = text(KEYS[1], 'triggerType', 32)
        local scheduleType = text(KEYS[8], 'scheduleType', 32)
        if (trigger == 'FIXED_DELAY' or trigger == 'MISFIRE') and jobState == 'ENABLED' and scheduleType == 'FIXED_DELAY' and runRevision == revision then
            local interval = number(KEYS[8], 'intervalMs', nil)
            number(KEYS[1], 'logicalFireAt', nil)
            if failure then
                return {failure}
            end
            if interval <= 0 then
                return {'STORAGE_MISMATCH'}
            end
            if interval > maxInteger - checkedNow then
                return {'CLOCK_MISMATCH'}
            end
        end
        if failure then
            return {failure}
        end
    end

    -- inspectQueuedRun 业务作用：先核对真正可能弹出的有限队首，不能在本Run终态后才遇到可预见的异域或活动租约。
    -- 参数说明：
    -- - member：原waitq成员身份。
    -- - rawScore：原队列分数。
    -- 返回：合法或缺席时nil；身份、类型、普通角色、数字或BLOCKED权威不成立时固定拒绝，不读取载荷。
    local function inspectQueuedRun(member, rawScore)
        if #member ~= 32 or string.find(member, '[^0-9a-f]') then
            return 'IDENTITY_MISMATCH'
        end
        local score = tonumber(rawScore)
        if not score or score < 0 or score > maxInteger or score ~= math.floor(score) then
            return 'STORAGE_MISMATCH'
        end
        local key = ARGV[4] .. 'run:' .. member
        local kind = redis.call('TYPE', key).ok
        if kind == 'none' then
            return nil
        end
        if kind ~= 'hash' then
            return 'STORAGE_MISMATCH'
        end
        if text(key, 'runId', 32) ~= member or text(key, 'jobName', 128) ~= ARGV[2]
                or text(key, 'schedulerQualifier', 128) ~= ARGV[5] then
            return failure or 'IDENTITY_MISMATCH'
        end
        local worker = text(key, 'workerName', 128)
        local state = text(key, 'state', 32)
        local revision = number(key, 'definitionRevision', nil)
        local protocol = number(key, 'protocolVersion', nil)
        local fanout = text(key, 'fanoutId', 32)
        local snapshot = text(key, 'snapshotId', 64)
        local rootAttempt = text(key, 'rootAttempt', 16)
        local createDeadline = text(key, 'createDeadlineAt', 16)
        if failure then
            return failure
        end
        if not worker or not string.match(worker, '^[A-Za-z0-9][A-Za-z0-9._:%-]*$')
                or not ordinaryStates[state] or revision <= 0 or protocol <= 0 or protocol > tonumber(ARGV[6])
                or fanout and fanout ~= '' or snapshot and snapshot ~= ''
                or rootAttempt and rootAttempt ~= '' and rootAttempt ~= '0'
                or createDeadline and createDeadline ~= '' and createDeadline ~= '0' then
            return 'IDENTITY_MISMATCH'
        end
        if state == 'BLOCKED' then
            local owner = text(key, 'owner', 386)
            local lease = number(key, 'leaseUntil', 0)
            if failure then
                return failure
            end
            if owner and owner ~= '' or lease ~= 0 then
                return 'STORAGE_MISMATCH'
            end
        end
        return nil
    end

    if state ~= 'RUNNING' and (occupied == ARGV[1] or state == 'QUEUED' and not occupied) then
        -- 本Run先从waitq移除，最多100个其它成员才可能被后续交接触达，预检不能漏掉移除后的最后一项。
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
    local now = checkedNow
    redis.call('HSET', KEYS[1], 'state', 'CANCELLED', 'finishedAt', now, 'resultCode', 'CANCELLED')
    redis.call('ZREM', KEYS[2], ARGV[1])
    redis.call('ZREM', KEYS[3], ARGV[1])
    redis.call('ZREM', KEYS[4], ARGV[1])
    redis.call('ZREM', KEYS[6], ARGV[1])
    local releaseNext = false
    local currentOwner = redis.call('HGET', KEYS[5], ARGV[2])
    if currentOwner == ARGV[1] then
        redis.call('HDEL', KEYS[5], ARGV[2])
        releaseNext = true
    elseif state == 'QUEUED' and not currentOwner then
        -- 已从 waitq 提升但尚未 start 的队首没有 running 记录，取消后必须继续开放下一队首。
        releaseNext = true
    end
    redis.call('XADD', KEYS[7], 'MAXLEN', '~', 100000, '*', 'runId', ARGV[1], 'state', 'CANCELLED')
    redis.call('PEXPIRE', KEYS[1], ARGV[3])
    -- 固定延迟重排前必须复验定义未换代：Run 携带的 definitionRevision 与当前定义相等、
    -- 定义仍为 ENABLED 且仍声明 FIXED_DELAY。缺任一条件时，旧执行实例会取得新定义的调度写权，
    -- 把已改为 FIXED_RATE/CRON 的定义拉回旧固定延迟节奏，覆盖新修订已计算的调度时刻。
    local terminalTrigger = redis.call('HGET', KEYS[1], 'triggerType')
    if (terminalTrigger == 'FIXED_DELAY' or terminalTrigger == 'MISFIRE')
            and redis.call('HGET', KEYS[8], 'state') == 'ENABLED'
            and redis.call('HGET', KEYS[8], 'scheduleType') == 'FIXED_DELAY'
            and redis.call('HGET', KEYS[1], 'definitionRevision') == redis.call('HGET', KEYS[8], 'definitionRevision') then
        local nextFireAt = now + tonumber(redis.call('HGET', KEYS[8], 'intervalMs') or '0')
        redis.call('HSET', KEYS[8], 'lastFireAt', redis.call('HGET', KEYS[1], 'logicalFireAt'),
                'nextFireAt', nextFireAt)
        redis.call('ZADD', KEYS[9], nextFireAt, ARGV[2])
    end
    if releaseNext then
        -- 只有占有串行槽或已成为无 running 记录的队首时，取消才负责交接；删除 fence 内的旧成员
        -- 直接终态化，单次最多处理固定数量，余量由 reaper 继续推进。
        local prefix = ARGV[4]
        local jobState = redis.call('HGET', KEYS[8], 'state')
        local deletedRevision = tonumber(redis.call('HGET', KEYS[8], 'deletedRevision') or '-1')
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
                    redis.call('PEXPIRE', nextRunKey, ARGV[3])
                else
                    redis.call('HSET', nextRunKey, 'state', 'QUEUED', 'nextVisibleAt', now)
                    redis.call('ZADD', KEYS[2], now, nextEntry[1])
                    handoffComplete = true
                    return {'OK', '0'}
                end
            end
        end
        if not handoffComplete and redis.call('ZCARD', KEYS[6]) > 0 then
            redis.call('SADD', prefix .. 'reaping', ARGV[2])
        end
    end
    return {'OK', '-1'}
else
    -- 业务作用：请求取消普通 Run；已持权或等待 Fanout 的 Run 采用协作式信号，未开始 Run 立即收敛。
    -- KEYS[1] Run HASH；KEYS[2] visible ZSET；KEYS[3] leases ZSET；KEYS[4] waiting ZSET；KEYS[5] running HASH；
    -- KEYS[6] 任务 waitq；KEYS[7] completion Stream；KEYS[8] 任务定义 HASH；KEYS[9] schedule ZSET。
    -- ARGV[1] runId；ARGV[2] jobName；ARGV[3] Run 终态保留期毫秒；ARGV[4] 调度分片键前缀。
    -- 返回：NOT_FOUND、ALREADY_COMPLETED，或 {OK, optionalWakeDelayMs}。
    -- 安全不变量：RUNNING/FANOUT_CREATING/WAITING_CHILDREN 不伪造已停止，只发布 cancelRequestedAt；立即取消只在释放实际串行槽后推进下一队首。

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

    local state = redis.call('HGET', KEYS[1], 'state')
    if not state then return {'NOT_FOUND'} end
    if state == 'SUCCEEDED' or state == 'FAILED' or state == 'DEAD' or state == 'SKIPPED' or state == 'CANCELLED' then
        return {'ALREADY_COMPLETED'}
    end
    local time = redis.call('TIME')
    local now = time[1] * 1000 + math.floor(time[2] / 1000)
    if state == 'RUNNING' or state == 'FANOUT_CREATING' or state == 'WAITING_CHILDREN' then
        -- 业务线程可能正在执行外部副作用，此处只设置协作式门禁，由 checkpoint/续期传递。
        redis.call('HSET', KEYS[1], 'cancelRequestedAt', now)
        return {'OK'}
    end
    redis.call('HSET', KEYS[1], 'state', 'CANCELLED', 'finishedAt', now, 'resultCode', 'CANCELLED')
    redis.call('ZREM', KEYS[2], ARGV[1])
    redis.call('ZREM', KEYS[3], ARGV[1])
    redis.call('ZREM', KEYS[4], ARGV[1])
    redis.call('ZREM', KEYS[6], ARGV[1])
    local releaseNext = false
    local currentOwner = redis.call('HGET', KEYS[5], ARGV[2])
    if currentOwner == ARGV[1] then
        redis.call('HDEL', KEYS[5], ARGV[2])
        releaseNext = true
    elseif state == 'QUEUED' and not currentOwner then
        -- 已从 waitq 提升但尚未 start 的队首没有 running 记录，取消后必须继续开放下一队首。
        releaseNext = true
    end
    redis.call('XADD', KEYS[7], 'MAXLEN', '~', 100000, '*', 'runId', ARGV[1], 'state', 'CANCELLED')
    redis.call('PEXPIRE', KEYS[1], ARGV[3])
    -- 固定延迟重排前必须复验定义未换代：Run 携带的 definitionRevision 与当前定义相等、
    -- 定义仍为 ENABLED 且仍声明 FIXED_DELAY。缺任一条件时，旧执行实例会取得新定义的调度写权，
    -- 把已改为 FIXED_RATE/CRON 的定义拉回旧固定延迟节奏，覆盖新修订已计算的调度时刻。
    local terminalTrigger = redis.call('HGET', KEYS[1], 'triggerType')
    if (terminalTrigger == 'FIXED_DELAY' or terminalTrigger == 'MISFIRE')
            and redis.call('HGET', KEYS[8], 'state') == 'ENABLED'
            and redis.call('HGET', KEYS[8], 'scheduleType') == 'FIXED_DELAY'
            and redis.call('HGET', KEYS[1], 'definitionRevision') == redis.call('HGET', KEYS[8], 'definitionRevision') then
        local nextFireAt = now + tonumber(redis.call('HGET', KEYS[8], 'intervalMs') or '0')
        redis.call('HSET', KEYS[8], 'lastFireAt', redis.call('HGET', KEYS[1], 'logicalFireAt'),
                'nextFireAt', nextFireAt)
        redis.call('ZADD', KEYS[9], nextFireAt, ARGV[2])
    end
    if releaseNext then
        -- 只有占有串行槽或已成为无 running 记录的队首时，取消才负责交接；删除 fence 内的旧成员
        -- 直接终态化，单次最多处理固定数量，余量由 reaper 继续推进。
        local prefix = ARGV[4]
        local jobState = redis.call('HGET', KEYS[8], 'state')
        local deletedRevision = redis.call('HGET', KEYS[8], 'deletedRevision') or '-1'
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
                    or coveredByDeletion(nextRevision, deletedRevision, prefix .. 'reaping', ARGV[2]))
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
                    redis.call('PEXPIRE', nextRunKey, ARGV[3])
                else
                    redis.call('HSET', nextRunKey, 'state', 'QUEUED', 'nextVisibleAt', now)
                    redis.call('ZADD', KEYS[2], now, nextEntry[1])
                    handoffComplete = true
                    return {'OK', '0'}
                end
            end
        end
        if not handoffComplete and redis.call('ZCARD', KEYS[6]) > 0 then
            redis.call('SADD', prefix .. 'reaping', ARGV[2])
        end
    end
    return {'OK', '-1'}
end
