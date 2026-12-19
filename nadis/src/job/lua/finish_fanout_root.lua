-- 仅完整匹配基础调用的键和参数布局时使用基础合同，扩展请求始终复验所携带的权威材料。
if not (#KEYS == 6 and #ARGV == 11) then
    -- 业务作用：将已核验的 Fanout 桶终态回填原普通槽，在普通根持久完成后安全释放其串行槽并交接队首。
    -- KEYS 为原普通六键、任务定义、租约、fences 及 reaping。ARGV 前十一项沿普通根回填合同，随后绑定来源、意图、结果、时钟和分片数。
    -- 返回：首次完成、同一结果只读采用或单项拒绝。发送后异常保留原意图，桶内对账由后续独立动作完成。

    local maximum = 9007199254740991
    local root, queue, completion, definition = KEYS[1], KEYS[5], KEYS[6], KEYS[7]
    local nativeDeletedAbsence = #ARGV == 27 and ARGV[21] == 'NATIVE_ABSENT_DELETE'
    local publishTimeout = #ARGV == 28 and ARGV[21] == 'NATIVE_ABSENT'
    local nativeAbsence = nativeDeletedAbsence or publishTimeout
    local observationMode = (#ARGV == 21 and ARGV[21]) or (#ARGV == 24 and ARGV[24])
    local observeDeleted = observationMode == 'OBSERVE_DELETED'
    local hasCreationProof = #ARGV == 23 or #ARGV == 24 and (observationMode == 'OBSERVE' or observeDeleted)
    local nativeCreationCancel = hasCreationProof and ARGV[21] == 'NATIVE_CREATION_CANCEL'
    local nativeCreation = nativeAbsence or nativeCreationCancel or hasCreationProof and ARGV[21] == 'NATIVE_CREATION'
    local observeOnly = (observationMode == 'OBSERVE' or observeDeleted) and (#ARGV == 21 or nativeCreation)
    if #KEYS ~= (publishTimeout and 11 or 10) or (#ARGV ~= 20 and not observeOnly and not nativeCreation) then
        return {'LIMIT'}
    end

    -- integer 业务作用：只承认共同精确域内的规范持久数字，歧义内容不能覆盖普通根或后继。
    -- 参数说明：
    -- - text：固定控制字段或原参数的文本。
    -- 返回：规范非负整数，非法或缺席时为 nil。
    local function integer(text)
        if type(text) ~= 'string' or #text > 16 or text ~= '0' and not string.match(text, '^[1-9][0-9]*$') then
            return nil
        end
        local value = tonumber(text)
        if not value or value > maximum then
            return nil
        end
        return value
    end

    local overLimit = false

    -- field 业务作用：限制写入前读取的普通根及队首控制字段，避免加载正文或超大损坏字段。
    -- 参数说明：
    -- - key：已核对类型的原槽 HASH。
    -- - name：合同中的固定字段或原任务名。
    -- - limit：单字段字节上限。
    -- 返回：有界字段或 nil，超量使整个预检失败。
    local function field(key, name, limit)
        if redis.call('HSTRLEN', key, name) > limit then
            overLimit = true
            return nil
        end
        return redis.call('HGET', key, name) or nil
    end

    local types = {'hash', 'zset', 'hash', 'zset', 'zset', 'stream', 'hash', 'zset', 'hash', 'set'}
    if publishTimeout then
        if KEYS[11] ~= KEYS[2] .. ':timeout-publications' or not integer(ARGV[27]) or integer(ARGV[27]) <= 0
                or not integer(ARGV[16]) or integer(ARGV[27]) > integer(ARGV[16]) then
            return {'INTENT_MISMATCH'}
        end
        local payload = table.concat({ARGV[1], ARGV[8], ARGV[3], ARGV[20], ARGV[24], ARGV[22], ARGV[23], ARGV[27]}, '\n')
        if #ARGV[28] > 512 or not string.match(string.sub(ARGV[28], 1, 64), '^[0-9a-f]+$')
                or string.sub(ARGV[28], 65) ~= '\n' .. payload then
            return {'INTENT_MISMATCH'}
        end
        types[11] = 'zset'
    end
    for i, expected in ipairs(types) do
        local kind = redis.call('TYPE', KEYS[i]).ok
        if kind ~= expected and kind ~= 'none' then
            return {'STORAGE_MISMATCH'}
        end
        if i == 1 and kind == 'none' then
            return {'STALE'}
        end
        if i == 7 and kind == 'none' then
            return {'STORAGE_MISMATCH'}
        end
        if i ~= 1 and kind ~= 'none' and redis.call('PTTL', KEYS[i]) ~= -1 then
            return {'RETENTION_LIMIT'}
        end
    end
    local bucketState, errorType, finalState, result = ARGV[4], ARGV[5], ARGV[14], ARGV[15]
    if bucketState ~= 'SUCCEEDED' and bucketState ~= 'FAILED' and bucketState ~= 'PARTIAL_FAILED' and bucketState ~= 'CANCELLED' then
        return {'STATE_MISMATCH'}
    end
    if finalState ~= (bucketState == 'SUCCEEDED' and 'SUCCEEDED'
            or (bucketState == 'CANCELLED' and errorType ~= 'WAIT_TIMEOUT' and 'CANCELLED' or 'FAILED'))
            or result ~= (errorType == 'JOB_DELETED' and 'JOB_DELETED' or bucketState) then
        return {'INTENT_MISMATCH'}
    end
    local retention, bucketNow, budget, drift, streamLimit = integer(ARGV[9]), integer(ARGV[16]), integer(ARGV[17]), integer(ARGV[18]), integer(ARGV[19])
    if not retention or retention <= 0 or not bucketNow or bucketNow <= 0 or not budget or budget <= 0 or budget > 30000
            or not drift or drift > maximum - budget or not streamLimit or streamLimit <= 0 then
        return {'LIMIT'}
    end
    local stamp = redis.call('TIME')
    local seconds, micros = tonumber(stamp[1]), tonumber(stamp[2])
    if not seconds or not micros or seconds < 0 or seconds % 1 ~= 0 or seconds > math.floor(maximum / 1000)
            or micros < 0 or micros >= 1000000 or micros % 1 ~= 0 then
        return {'CLOCK_MISMATCH'}
    end
    local now = seconds * 1000 + math.floor(micros / 1000)
    -- 两个原生槽只通过原调用预算和明确容差交接，迟到或回退的普通槽不能采用陈旧终态。
    if now <= 0 or now > maximum - retention or bucketNow - now > drift or now - bucketNow > budget + drift then
        return {'CLOCK_MISMATCH'}
    end
    local nowText = string.format('%.0f', now)
    local names = {'runId', 'fanoutId', 'rootAttempt', 'jobName', 'schedulerQualifier', 'shardTotal'}
    local arguments = {1, 2, 3, 8, 12, 20}
    for i, name in ipairs(names) do
        local expected = ARGV[arguments[i]]
        if field(root, name, #expected) ~= expected then
            return {overLimit and 'LIMIT' or 'STALE'}
        end
    end
    if field(root, 'attempt', 16) ~= ARGV[3] or field(definition, 'jobName', #ARGV[8]) ~= ARGV[8]
            or field(definition, 'schedulerQualifier', #ARGV[12]) ~= ARGV[12] then
        return {overLimit and 'LIMIT' or 'STALE'}
    end
    if observeDeleted then
        -- 独立签名的普通链仍由其协调者负责；删除观察不能据此打开原生对账。
        for _, name in ipairs({'fanoutIntentDigest', 'fanoutWaitingIntentDigest', 'fanoutCommitIntentDigest', 'fanoutRootCancelIntentDigest',
            'fanoutCommittedAt', 'fanoutCompletionId'}) do
            if redis.call('HEXISTS', root, name) == 1 then
                return {'NO_DELETED_RESULT'}
            end
        end
    end
    if nativeCreation then
        if ((nativeCreationCancel or nativeDeletedAbsence) and bucketState ~= 'CANCELLED')
                or (nativeDeletedAbsence and (errorType ~= 'JOB_DELETED' or (ARGV[27] ~= 'FANOUT_CREATING' and ARGV[27] ~= 'WAITING_CHILDREN')))
                or (not nativeCreationCancel and not nativeDeletedAbsence and (bucketState ~= 'FAILED' or errorType ~= 'FANOUT_CREATE_TIMEOUT')) or #ARGV[22] ~= 32
                or not string.match(ARGV[22], '^[0-9a-f]+$')
                or (nativeAbsence and (#ARGV[23] ~= 64 or not string.match(ARGV[23], '^[0-9a-f]+$')))
                or (not nativeAbsence and not string.match(ARGV[23], '^[0-9]+%-[0-9]+$'))
                or field(root, 'snapshotId', 32) ~= ARGV[22] then
            return {'INTENT_MISMATCH'}
        end
        -- 原生缺席或创建终态只回填共同普通账，混有独立签名的记录须沿原协调链处理。
        for _, name in ipairs({'fanoutIntentDigest', 'fanoutWaitingIntentDigest', 'fanoutCommitIntentDigest'}) do
            if redis.call('HEXISTS', root, name) == 1 then
                return {'INTENT_MISMATCH'}
            end
        end
        if (not nativeDeletedAbsence or ARGV[27] == 'FANOUT_CREATING') and redis.call('HEXISTS', root, 'waitDeadlineAt') == 1 then
            return {'INTENT_MISMATCH'}
        end
        if nativeDeletedAbsence and (redis.call('HEXISTS', root, 'fanoutCommittedAt') == 1
                or redis.call('HEXISTS', root, 'fanoutCompletionId') == 1 or redis.call('HEXISTS', root, 'fanoutRootCancelIntentDigest') == 1) then
            return {'INTENT_MISMATCH'}
        end
    end
    local runRevision = integer(field(root, 'definitionRevision', 16))
    local revision = integer(field(definition, 'definitionRevision', 16))
    local deletedText = field(definition, 'deletedRevision', 16)
    local deleted = (not deletedText or deletedText == '-1') and -1 or integer(deletedText)
    local jobState = field(definition, 'state', 16)
    if overLimit or not runRevision or runRevision <= 0 or not revision or revision < runRevision or not deleted or deleted > revision
            or (jobState ~= 'ENABLED' and jobState ~= 'PAUSED' and jobState ~= 'DISABLED' and jobState ~= 'CONFLICT' and jobState ~= 'DELETED') then
        return {overLimit and 'LIMIT' or 'STORAGE_MISMATCH'}
    end
    local state = field(root, 'state', 32)
    if observeDeleted then
        -- 无本地定义时只采用原删除 fence 内已经完成的原生普通根，其它当前责任仍由原协调者持有。
        if (jobState ~= 'DELETED' and runRevision > deleted) or (state ~= 'SUCCEEDED' and state ~= 'FAILED' and state ~= 'CANCELLED') then
            return {overLimit and 'LIMIT' or 'NO_DELETED_RESULT'}
        end
    end
    local occupied = field(KEYS[3], ARGV[8], 32)
    local waiting = redis.call('ZSCORE', KEYS[2], ARGV[1])
    local pending = field(root, 'fanoutOrdinaryFinishIntent', 64)
    local completed = field(root, 'fanoutOrdinaryFinishCompleted', 64)
    local event = field(root, 'fanoutOrdinaryFinishEvent', 41)
    if overLimit or (occupied and (#occupied ~= 32 or string.find(occupied, '[^0-9a-f]'))) then
        return {overLimit and 'LIMIT' or 'STORAGE_MISMATCH'}
    end
    if redis.call('ZSCORE', KEYS[8], ARGV[1]) or redis.call('HEXISTS', root, 'fanoutRootCancelIntentDigest') == 1 then
        return {'STATE_MISMATCH'}
    end

    if state == 'SUCCEEDED' or state == 'FAILED' or state == 'CANCELLED' then
        local finished = integer(field(root, 'finishedAt', 16))
        local summary = field(root, 'resultSummary', 4096) or ''
        if overLimit or state ~= finalState or field(root, 'resultCode', 32) ~= result
                or (field(root, 'errorType', 128) or '') ~= errorType or not finished or finished <= 0 or finished > now
                or finished > maximum - retention or waiting or occupied == ARGV[1]
                or redis.call('ZSCORE', KEYS[4], ARGV[1]) or redis.call('ZSCORE', queue, ARGV[1]) or redis.call('PTTL', root) <= 0 then
            return {overLimit and 'LIMIT' or 'STATE_MISMATCH'}
        end
        local finishedText, expireText = string.format('%.0f', finished), string.format('%.0f', finished + retention)
        if not pending and not completed and not event then
            -- 另一运行时的同一终态沿原结果只读采用。Java 把 FanoutID 用作摘要，Rust 保留原取消原因。
            local nativeExpired = nativeCreation and not nativeCreationCancel and not nativeDeletedAbsence
                and summary == 'fanout root was not committed before create deadline'
            local nativeCutoff = nativeExpired and integer(field(root, 'createDeadlineAt', 16))
            if summary ~= ARGV[7] and summary ~= ARGV[2] and (not nativeCutoff or nativeCutoff <= 0 or finished < nativeCutoff) then
                return {'INTENT_MISMATCH'}
            end
            if observeDeleted then
                -- 缺少本地回填回执时，旧 HASH 还须与同一时窗的唯一实际完成事件配对，才能开放桶回收。
                local rows = redis.call('XRANGE', completion, finishedText,
                    string.format('%.0f', finished + math.min(drift, now - finished)), 'COUNT', 1025)
                local previousEvent
                for _, row in ipairs(rows) do
                    local cells = row[2]
                    if #cells == 6 and cells[1] == 'runId' and cells[2] == ARGV[1] and cells[3] == 'state'
                            and cells[4] == state and cells[5] == 'resultCode' and cells[6] == result then
                        if previousEvent then
                            return {'STORAGE_MISMATCH'}
                        end
                        previousEvent = row[1]
                    end
                end
                if #rows > 1024 or not previousEvent then
                    return {'STORAGE_MISMATCH'}
                end
                return {'ADOPTED', state, result, finishedText, expireText, nowText, previousEvent, '', '0', '0'}
            end
            return {'ALREADY_COMPLETED', state, result, finishedText, expireText, nowText, '', '', '0', '0'}
        end
        -- 原意图只在事件、终态与交接完整后闭合，部分完成历史不能成为另一轮补写授权。
        if pending ~= ARGV[13] or completed ~= pending or not event or not string.match(event, '^[0-9]+%-[0-9]+$') or summary ~= ARGV[7] then
            return {'INTENT_MISMATCH'}
        end
        local events = redis.call('XRANGE', completion, event, event, 'COUNT', 1)
        local expected = {'runId', ARGV[1], 'state', state, 'resultCode', result, 'fanoutOrdinaryFinishIntent', pending}
        if #events ~= 1 or events[1][1] ~= event or #events[1][2] ~= #expected then
            return {'STORAGE_MISMATCH'}
        end
        for i, value in ipairs(expected) do
            if events[1][2][i] ~= value then
                return {'STORAGE_MISMATCH'}
            end
        end
        return {'ADOPTED', state, result, finishedText, expireText, nowText, event, '', '0', '0'}
    end

    -- 桶对账只允许确认已经持久完成的普通根，不能从只读计划进入任何写阶段。
    if observeOnly then
        return {'STATE_MISMATCH'}
    end
    if state ~= 'FANOUT_CREATING' and state ~= 'WAITING_CHILDREN' then
        return {'STATE_MISMATCH'}
    end
    if nativeDeletedAbsence and state ~= ARGV[27] or nativeCreation and not nativeDeletedAbsence and state ~= 'FANOUT_CREATING' then
        return {'STATE_MISMATCH'}
    end
    if pending or completed or event then
        return {'INTENT_MISMATCH'}
    end
    local ordinaryDeadline = integer(field(root, state == 'FANOUT_CREATING' and 'createDeadlineAt' or 'waitDeadlineAt', 16))
    if overLimit or not ordinaryDeadline or ordinaryDeadline <= 0 or tonumber(waiting) ~= ordinaryDeadline then
        return {overLimit and 'LIMIT' or 'STORAGE_MISMATCH'}
    end
    if state == 'WAITING_CHILDREN' and (field(root, 'owner', 0) or '') ~= '' or overLimit then
        return {overLimit and 'LIMIT' or 'STATE_MISMATCH'}
    end
    local owned = occupied == ARGV[1]
    if nativeCreation then
        local owner = field(root, 'owner', 386)
        local token = integer(field(root, 'attemptToken', 16))
        local fence = integer(field(KEYS[9], ARGV[8], 16))
        local ownerMatches = (state == 'WAITING_CHILDREN' and owner == '')
                or (state == 'FANOUT_CREATING' and owner and string.match(owner, '^[^:]+:[^:]+:[^:]+$'))
        -- 普通创建或等待仍须属于同一原尝试。半完成的可见及队列坐标不能开放新的串行队首。
        if overLimit or not ownerMatches or not token or token <= 0
                or not fence or fence < token or redis.call('ZSCORE', KEYS[4], ARGV[1]) or redis.call('ZSCORE', queue, ARGV[1]) then
            return {overLimit and 'LIMIT' or 'STORAGE_MISMATCH'}
        end
        if nativeAbsence then
            -- 删除与普通结果在同一槽线性化。封桶以后取得的删除权威仍须先于超时事件、释放串行槽和交接队首。
            local fenced = jobState == 'DELETED' or runRevision <= deleted
            if fenced ~= nativeDeletedAbsence or (nativeDeletedAbsence and redis.call('SISMEMBER', KEYS[10], ARGV[8]) == 0) then
                return {'STALE'}
            end
        end
        -- 缺桶时库内只有同一原尝试的保护，原时间或普通执行权变化后不能用它结束其它责任。
        if nativeAbsence and (ordinaryDeadline ~= integer(ARGV[24]) or now < ordinaryDeadline
                or token ~= integer(ARGV[25]) or owner ~= ARGV[26]) then
            return {'STALE'}
        end
    end
    if owned then
        -- 只有当前串行槽和原 Run 的持久 fencing 同时成立，回填才可触发新队首路由。
        local token = integer(field(root, 'attemptToken', 16))
        if overLimit or not token or token <= 0 or integer(field(KEYS[9], ARGV[8], 16)) ~= token then
            return {overLimit and 'LIMIT' or 'FENCING_REGRESSION'}
        end
    end

    local handoff, requiredEvents = {}, 1
    if owned then
        local members = redis.call('ZRANGE', queue, 0, 99)
        for _, id in ipairs(members) do
            if #id ~= 32 or string.find(id, '[^0-9a-f]') or id == ARGV[1] then
                return {'STORAGE_MISMATCH'}
            end
            local key, action = ARGV[11] .. 'run:' .. id, 'REMOVE'
            local kind = redis.call('TYPE', key).ok
            if kind ~= 'hash' and kind ~= 'none' then
                return {'STORAGE_MISMATCH'}
            end
            if kind == 'hash' then
                -- 原队首地址只能关联当前任务，损坏或外来记录不能因根结束而被开放。
                if field(key, 'runId', 32) ~= id or field(key, 'jobName', #ARGV[8]) ~= ARGV[8]
                        or field(key, 'schedulerQualifier', #ARGV[12]) ~= ARGV[12] then
                    return {overLimit and 'LIMIT' or 'STORAGE_MISMATCH'}
                end
                local nextState = field(key, 'state', 32)
                if nextState == 'BLOCKED' then
                    local nextRevision = integer(field(key, 'definitionRevision', 16))
                    if not nextRevision or nextRevision <= 0 or nextRevision > revision or redis.call('ZSCORE', KEYS[8], id)
                            or redis.call('ZSCORE', KEYS[4], id) or redis.call('ZSCORE', KEYS[2], id) then
                        return {overLimit and 'LIMIT' or 'STORAGE_MISMATCH'}
                    end
                    action = (jobState == 'DELETED' or nextRevision <= deleted) and 'CANCEL' or 'OPEN'
                    if action == 'CANCEL' then
                        requiredEvents = requiredEvents + 1
                    end
                end
            end
            if overLimit then
                return {'LIMIT'}
            end
            handoff[#handoff + 1] = {id, key, action}
            if action == 'OPEN' then
                break
            end
        end
    end
    if requiredEvents > streamLimit then
        return {'LIMIT'}
    end

    -- 原意图先于共享副作用，普通根终态和事件先于串行槽释放，末尾完成标记才允许后续只读采用。
    redis.call('HSET', root, 'fanoutOrdinaryFinishIntent', ARGV[13])
    redis.call('HSET', root, 'state', finalState, 'finishedAt', nowText, 'resultCode', result,
        'errorType', errorType, 'resultSummary', ARGV[7], 'owner', '', 'leaseUntil', '')
    redis.call('ZREM', KEYS[2], ARGV[1])
    redis.call('ZREM', KEYS[4], ARGV[1])
    redis.call('ZREM', queue, ARGV[1])
    event = redis.call('XADD', completion, 'MAXLEN', '~', ARGV[19], '*',
        'runId', ARGV[1], 'state', finalState, 'resultCode', result, 'fanoutOrdinaryFinishIntent', ARGV[13])
    redis.call('PEXPIRE', root, ARGV[9])
    if owned then
        redis.call('HDEL', KEYS[3], ARGV[8])
    end
    local opened, delegated = '', '0'
    for _, entry in ipairs(handoff) do
        local id, key, action = entry[1], entry[2], entry[3]
        redis.call('ZREM', queue, id)
        if action == 'CANCEL' then
            -- 当前删除 fence 覆盖的后继只发布取消终态，不能重新进入可见路由。
            redis.call('HSET', key, 'state', 'CANCELLED', 'finishedAt', nowText, 'resultCode', 'JOB_DELETED')
            redis.call('XADD', completion, 'MAXLEN', '~', ARGV[19], '*', 'runId', id, 'state', 'CANCELLED', 'resultCode', 'JOB_DELETED')
            redis.call('PEXPIRE', key, ARGV[9])
        elseif action == 'OPEN' then
            -- 普通根已持久完成且旧槽已释放，才为第一个兼容队首发布可见坐标。
            redis.call('HSET', key, 'state', 'QUEUED', 'nextVisibleAt', nowText)
            redis.call('ZADD', KEYS[4], nowText, id)
            opened = id
        end
    end
    if #handoff == 100 and opened == '' and redis.call('ZCARD', queue) > 0 then
        -- 超过原子处理上限的余量必须有持久 reaping 见证，不能只向当前调用者交付建议。
        redis.call('SADD', KEYS[10], ARGV[8])
        delegated = '1'
    end
    redis.call('HSET', root, 'fanoutOrdinaryFinishEvent', event, 'fanoutOrdinaryFinishCompleted', ARGV[13])
    if publishTimeout then
        -- 普通完成凭据与跨槽公布责任在同一次提交中生效，原 Run 到期或完成流裁剪后仍能接续。
        redis.call('ZADD', KEYS[11], nowText, ARGV[28])
    end
    return {'OK', finalState, result, nowText, string.format('%.0f', now + retention), nowText, event,
        opened, tostring(#handoff), delegated}
else
    -- 业务作用：把桶内 Fanout 的 COMMITTED 或终态幂等回填到普通根 Run，并在终态时释放串行槽。
    -- KEYS[1] 普通根 Run HASH；KEYS[2] waiting ZSET；KEYS[3] running HASH；KEYS[4] visible ZSET；KEYS[5] 任务 waitq；KEYS[6] completion Stream。
    -- ARGV[1] rootRunId；ARGV[2] fanoutId；ARGV[3] rootAttempt；ARGV[4] COMMITTED 或桶内终态；ARGV[5] errorType；
    -- ARGV[6] 根最大等待毫秒；ARGV[7] resultSummary；ARGV[8] rootJobName；ARGV[9] Run 保留期毫秒；
    -- ARGV[10] 可见性延迟（当前队首直接唤醒分支不使用）；ARGV[11] 分片键前缀。
    -- 返回：STALE、{ALREADY_COMPLETED, state}、STATE_MISMATCH，或 {OK, state, redisNowOrDeadline, wakeDelayMs}。
    -- 安全不变量：fanoutId 与 rootAttempt 必须匹配；COMMITTED 只转入 WAITING_CHILDREN；根终态持久后才释放槽并唤醒下一队首。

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

    if redis.call('HGET', KEYS[1], 'fanoutId') ~= ARGV[2]
            or redis.call('HGET', KEYS[1], 'rootAttempt') ~= ARGV[3] then return {'STALE'} end
    local current = redis.call('HGET', KEYS[1], 'state')
    if current == 'SUCCEEDED' or current == 'FAILED' or current == 'CANCELLED' then return {'ALREADY_COMPLETED', current} end
    local time = redis.call('TIME')
    local now = time[1] * 1000 + math.floor(time[2] / 1000)
    local prefix = ARGV[11]
    local jobKey = prefix .. 'job:' .. ARGV[8]
    local jobState = redis.call('HGET', jobKey, 'state')
    local deletedRevision = redis.call('HGET', jobKey, 'deletedRevision') or '-1'
    local runRevision = redis.call('HGET', KEYS[1], 'definitionRevision') or '0'
    local deletedByFence = jobState == 'DELETED' or coveredByDeletion(runRevision, deletedRevision)
    if ARGV[4] == 'COMMITTED' then
        if current == 'WAITING_CHILDREN' then return {'ADOPTED'} end
        if current ~= 'FANOUT_CREATING' then return {'STATE_MISMATCH'} end
        if deletedByFence then
            -- 删除后不再延长普通根的等待窗口；保留创建截止点与 waiting 成员，
            -- 由删除收敛驱动器在截止点后先关闭桶内新执行权，再收尾普通根。
            return {'JOB_DELETED', current, redis.call('HGET', KEYS[1], 'createDeadlineAt') or '0', '-1'}
        end
        local deadline = now + tonumber(ARGV[6])
        redis.call('HSET', KEYS[1], 'state', 'WAITING_CHILDREN', 'owner', '', 'waitDeadlineAt', deadline)
        redis.call('ZADD', KEYS[2], deadline, ARGV[1])
        return {'OK', 'WAITING_CHILDREN', tostring(deadline), '-1'}
    end
    if current ~= 'WAITING_CHILDREN' and current ~= 'FANOUT_CREATING' then return {'STATE_MISMATCH'} end
    local rootState = ARGV[4] == 'SUCCEEDED' and 'SUCCEEDED'
            or (ARGV[4] == 'CANCELLED' and ARGV[5] ~= 'WAIT_TIMEOUT' and 'CANCELLED' or 'FAILED')
    local rootResult = ARGV[5] == 'JOB_DELETED' and 'JOB_DELETED' or ARGV[4]
    redis.call('HSET', KEYS[1], 'state', rootState, 'finishedAt', now,
            'resultCode', rootResult, 'errorType', ARGV[5], 'resultSummary', ARGV[7])
    redis.call('ZREM', KEYS[2], ARGV[1])
    local releasedSlot = false
    if redis.call('HGET', KEYS[3], ARGV[8]) == ARGV[1] then
        redis.call('HDEL', KEYS[3], ARGV[8])
        releasedSlot = true
    end
    redis.call('ZREM', KEYS[4], ARGV[1])
    redis.call('ZREM', KEYS[5], ARGV[1])
    redis.call('XADD', KEYS[6], 'MAXLEN', '~', 100000, '*', 'runId', ARGV[1], 'state', rootState, 'resultCode', rootResult)
    redis.call('PEXPIRE', KEYS[1], ARGV[9])
    if releasedSlot then
        -- 串行交接先复验删除 fence；单次最多处理固定数量，余量由 reaper 继续推进。
        local handoffComplete = false
        for index = 1, 100 do
            local nextEntry = redis.call('ZRANGE', KEYS[5], 0, 0)
            if not nextEntry[1] then
                handoffComplete = true
                break
            end
            local nextRunKey = prefix .. 'run:' .. nextEntry[1]
            local nextState = redis.pcall('HGET', nextRunKey, 'state')
            if type(nextState) == 'table' and nextState.err then
                -- 普通根已完成且槽位已释放。保留原队首及回收责任，等待存储恢复后继续交接。
                redis.call('SADD', prefix .. 'reaping', ARGV[8])
                return redis.error_reply(nextState.err)
            end
            local blocked = nextState == 'BLOCKED'
            -- Lua 报错不会回滚已执行的出队，因此先核实删除范围，再交接或取消原队首。
            local nextRevision = blocked and (redis.call('HGET', nextRunKey, 'definitionRevision') or '0')
            local deleted = blocked and (jobState == 'DELETED'
                    or coveredByDeletion(nextRevision, deletedRevision, prefix .. 'reaping', ARGV[8]))
            redis.call('ZREM', KEYS[5], nextEntry[1])
            if blocked then
                if deleted then
                    redis.call('HSET', nextRunKey, 'state', 'CANCELLED', 'finishedAt', now,
                            'resultCode', 'JOB_DELETED')
                    redis.call('ZREM', KEYS[2], nextEntry[1])
                    redis.call('ZREM', KEYS[4], nextEntry[1])
                    redis.call('XADD', KEYS[6], 'MAXLEN', '~', 100000, '*',
                            'runId', nextEntry[1], 'state', 'CANCELLED', 'resultCode', 'JOB_DELETED')
                    redis.call('PEXPIRE', nextRunKey, ARGV[9])
                else
                    redis.call('HSET', nextRunKey, 'state', 'QUEUED', 'nextVisibleAt', now)
                    redis.call('ZADD', KEYS[4], now, nextEntry[1])
                    handoffComplete = true
                    return {'OK', rootState, tostring(now), '0'}
                end
            end
        end
        if not handoffComplete and redis.call('ZCARD', KEYS[5]) > 0 then
            redis.call('SADD', prefix .. 'reaping', ARGV[8])
        end
    end
    return {'OK', rootState, tostring(now), '-1'}
end
