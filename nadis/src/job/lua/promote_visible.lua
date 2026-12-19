-- 仅完整匹配基础调用的键和参数布局时使用基础合同，扩展请求始终复验所携带的权威材料。
if not (#KEYS == 2 and #ARGV == 6) then
    -- 业务作用：在同槽内复验私有可见候选，重建普通Run的派发入口，删除fence先于暂停及派发裁决。
    -- KEYS为visible和control；ARGV前六项沿共同提升合同，随后为来源、最大协议、候选数和每条17项快照。
    -- 返回：{OK,promoted,skipped,nextScore,redisNow}或固定拒绝；所有候选预检完成前不改变持久状态。
    local maxInteger = 9007199254740991
    local failure
    local fields = {
        {'runId', 32},
        {'jobName', 128},
        {'workerName', 128},
        {'workerKey', 64},
        {'schedulerQualifier', 128},
        {'state', 32},
        {'protocolVersion', 16},
        {'definitionRevision', 16},
        {'nextVisibleAt', 16},
        {'dispatchAttempts', 16},
        {'fanoutId', 32},
        {'snapshotId', 64},
        {'rootAttempt', 16},
        {'createDeadlineAt', 16}
    }

    -- text 业务作用：控制段读取先限制字节，任意载荷不能放大批量原子段。
    -- 参数说明：
    -- - key：已经核对类型的HASH。
    -- - field：固定控制字段。
    -- - limit：允许的字节上限。
    -- 返回：字段文本或空串；超限记录LIMIT并停止后续发布。
    local function text(key, field, limit)
        if redis.call('HSTRLEN', key, field) > limit then
            failure = 'LIMIT'
            return ''
        end
        return redis.call('HGET', key, field) or ''
    end

    -- number 业务作用：拒绝非规范或超出共同精确范围的持久数字，避免fence和计数被舍入。
    -- 参数说明：
    -- - value：有界字段文本。
    -- - absent：缺席时允许的缺省，nil表示必须存在。
    -- 返回：精确整数；非法字段记录STORAGE_MISMATCH，不发布任何候选。
    local function number(value, absent)
        if value == '' and absent ~= nil then
            return absent
        end
        local result = tonumber(value)
        if not result or result > maxInteger or (value ~= '0' and not string.match(value, '^[1-9][0-9]*$')) then
            failure = 'STORAGE_MISMATCH'
            return 0
        end
        return result
    end

    -- usable 业务作用：整批写入前核对目标类型，避免前一Run发布后才发现后一目标不可写。
    -- 参数说明：
    -- - key：原同槽内目标。
    -- - expected：允许的Redis类型。
    -- 返回：目标缺席或类型匹配；否则记录STORAGE_MISMATCH。
    local function usable(key, expected)
        local actual = redis.call('TYPE', key).ok
        if actual ~= 'none' and actual ~= expected then
            failure = 'STORAGE_MISMATCH'
        end
        return actual
    end

    usable(KEYS[1], 'zset')
    usable(KEYS[2], 'hash')
    if failure then
        return {failure}
    end
    local namespace = text(KEYS[2], 'namespaceState', 32)
    if namespace == '' then
        namespace = 'ENABLED'
    end
    if namespace ~= 'ENABLED' and namespace ~= 'PAUSED' and namespace ~= 'DISABLED' then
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
    local visibility, maxAttempts, delay, retention = tonumber(ARGV[2]), tonumber(ARGV[3]), tonumber(ARGV[4]), tonumber(ARGV[6])
    if now <= 0 or now > maxInteger - visibility or now > maxInteger - delay or now > maxInteger - retention then
        return {'CLOCK_MISMATCH'}
    end
    local prefix, rows = ARGV[5], {}
    for index = 1, tonumber(ARGV[9]) do
        local offset = 10 + (index - 1) * 17
        local id, score, expected = ARGV[offset], ARGV[offset + 1], ARGV[offset + 2]
        local key = prefix .. 'run:' .. id
        local kind = usable(key, 'hash')
        local currentScore = redis.call('ZSCORE', KEYS[1], id)
        local row = {id = id, key = key, action = 'skip'}
        local matches = currentScore and tonumber(currentScore) == tonumber(score) and tonumber(score) <= now and kind == expected
        if matches and kind == 'hash' then
            for position, field in ipairs(fields) do
                if text(key, field[1], field[2]) ~= ARGV[offset + 2 + position] then
                    matches = false
                end
            end
        end
        if failure then
            return {failure}
        end
        if matches and kind == 'none' then
            row.action = 'remove'
        elseif matches then
            local state = ARGV[offset + 8]
            local storedScore = ARGV[offset + 11]
            if (state ~= 'QUEUED' and state ~= 'RETRY_WAIT') or storedScore ~= score then
                row.action = 'remove'
            else
                local jobName = ARGV[offset + 4]
                local jobKey = prefix .. 'job:' .. jobName
                usable(jobKey, 'hash')
                if failure then
                    return {failure}
                end
                local jobSource = text(jobKey, 'schedulerQualifier', 128)
                local definitionJob = text(jobKey, 'jobName', 128)
                local jobState = text(jobKey, 'state', 32)
                local revision = number(text(jobKey, 'definitionRevision', 16), nil)
                local deletedText = text(jobKey, 'deletedRevision', 16)
                local deleted = -1
                if deletedText ~= '' and deletedText ~= '-1' then
                    deleted = number(deletedText, nil)
                end
                local runRevision = number(ARGV[offset + 10], nil)
                local previous = number(ARGV[offset + 12], 0)
                local owner = text(key, 'owner', 386)
                local lease = text(key, 'leaseUntil', 16)
                if failure then
                    return {failure}
                end
                if jobSource ~= ARGV[7] or definitionJob ~= jobName then
                    return {'IDENTITY_MISMATCH'}
                end
                if revision <= 0 or runRevision > revision or deleted > revision or owner ~= ''
                        or lease ~= '' and lease ~= '0'
                        or (jobState ~= 'ENABLED' and jobState ~= 'DISABLED' and jobState ~= 'PAUSED'
                        and jobState ~= 'CONFLICT' and jobState ~= 'DELETED') then
                    return {'STORAGE_MISMATCH'}
                end
                -- 当前删除权威与暂停控制重读，旧计划不能越过随后发布的删除fence或暂停。
                if jobState == 'DELETED' or runRevision <= deleted then
                    row.action = 'delete'
                    usable(prefix .. 'completion', 'stream')
                elseif jobState ~= 'ENABLED' or namespace ~= 'ENABLED' then
                    row.action, row.next = 'pause', now + delay
                else
                    row.action = 'dispatch'
                    row.attempts = math.min(previous, maxAttempts) + 1
                    row.throttled = row.attempts > maxAttempts
                    row.next = now + (row.throttled and delay or visibility)
                    row.dispatch = prefix .. 'dispatch:' .. ARGV[offset + 6]
                    usable(row.dispatch, 'stream')
                    row.job, row.worker = jobName, ARGV[offset + 5]
                    row.protocol, row.revision, row.source = ARGV[offset + 9], ARGV[offset + 10], ARGV[offset + 7]
                end
            end
        end
        if failure then
            return {failure}
        end
        rows[#rows + 1] = row
    end
    local promoted, skipped = 0, 0
    -- 所有候选和目标预检后才开始发布；实际命令异常仍可能部分生效，调用方必须保留Unknown而不重放。
    for _, row in ipairs(rows) do
        if row.action == 'remove' then
            redis.call('ZREM', KEYS[1], row.id)
        elseif row.action == 'delete' then
            redis.call('HSET', row.key, 'state', 'CANCELLED', 'finishedAt', string.format('%.0f', now), 'resultCode', 'JOB_DELETED')
            redis.call('ZREM', KEYS[1], row.id)
            redis.call('XADD', prefix .. 'completion', 'MAXLEN', '~', 100000, '*', 'runId', row.id, 'state', 'CANCELLED', 'resultCode', 'JOB_DELETED')
            redis.call('PEXPIRE', row.key, ARGV[6])
        elseif row.action == 'pause' then
            redis.call('HSET', row.key, 'nextVisibleAt', string.format('%.0f', row.next))
            redis.call('ZADD', KEYS[1], string.format('%.0f', row.next), row.id)
        elseif row.action == 'dispatch' then
            redis.call('HSET', row.key, 'state', 'QUEUED', 'nextVisibleAt', string.format('%.0f', row.next), 'dispatchAttempts', row.attempts)
            -- 超过连续重建阈值只降低频率，不能永久关闭业务恢复后唯一可取得执行权的派发入口。
            redis.call('XADD', row.dispatch, 'MAXLEN', '~', 100000, '*', 'runId', row.id, 'jobName', row.job,
                'workerName', row.worker, 'protocolVersion', row.protocol, 'definitionRevision', row.revision, 'schedulerQualifier', row.source)
            if row.throttled then
                redis.call('HSET', row.key, 'errorType', 'NO_CAPABLE_EXECUTOR')
            end
            redis.call('ZADD', KEYS[1], string.format('%.0f', row.next), row.id)
            promoted = promoted + 1
        end
        if row.action ~= 'dispatch' then
            skipped = skipped + 1
        end
    end
    local nextEntry = redis.call('ZRANGE', KEYS[1], 0, 0, 'WITHSCORES')
    local nextScore = nextEntry[2] or ''
    if type(nextScore) == 'number' then
        if nextScore < 0 or nextScore > maxInteger or nextScore ~= math.floor(nextScore) then
            -- 此处已有发布事实，不能把剩余索引损坏解释为整批无副作用的保护拒绝。
            return {'OUTCOME_UNKNOWN'}
        end
        nextScore = string.format('%.0f', nextScore)
    end
    return {'OK', tostring(promoted), tostring(skipped), nextScore, string.format('%.0f', now)}
else
    -- 业务作用：扫描到期 visible 成员，为仍可执行的普通 Run 重建可能丢失的 Dispatch 消息。
    -- KEYS[1] visible ZSET；KEYS[2] 命名空间控制 HASH。
    -- ARGV[1] 单轮上限；ARGV[2] visibilityTimeoutMs；ARGV[3] 连续消息重建阈值；ARGV[4] 超限或暂停时的再扫描延迟毫秒；
    -- ARGV[5] 调度分片键前缀；ARGV[6] 终态保留期毫秒。
    -- 返回：{promotedCount, nextScore, redisNow}。
    -- 安全不变量：Run 内 nextVisibleAt 必须与 ZSET score 一致；任务暂停时只延后，不创建新消息；
    -- 连续重建超过阈值后降低频率并保留诊断，但仍须建立消息，兼容执行器恢复后才能重新取得执行权。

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

    local time = redis.call('TIME')
    local now = time[1] * 1000 + math.floor(time[2] / 1000)
    local runIds = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', now, 'LIMIT', 0, tonumber(ARGV[1]))
    local prefix = ARGV[5]
    local namespaceState = redis.call('HGET', KEYS[2], 'namespaceState') or 'ENABLED'
    local promoted = 0
    for _, runId in ipairs(runIds) do
        local runKey = prefix .. 'run:' .. runId
        local state = redis.call('HGET', runKey, 'state')
        local storedScore = tonumber(redis.call('HGET', runKey, 'nextVisibleAt') or '0')
        local indexScore = tonumber(redis.call('ZSCORE', KEYS[1], runId) or '0')
        -- HASH 与 ZSET 的截止点同时匹配才能提升，迟到扫描不得重放旧截止点。
        if (state == 'QUEUED' or state == 'RETRY_WAIT') and storedScore == indexScore then
            local jobName = redis.call('HGET', runKey, 'jobName')
            local jobKey = prefix .. 'job:' .. jobName
            local jobState = redis.call('HGET', jobKey, 'state')
            local deletedRevision = redis.call('HGET', jobKey, 'deletedRevision') or '-1'
            local runRevision = redis.call('HGET', runKey, 'definitionRevision') or '0'
            if jobState == 'DELETED' or coveredByDeletion(runRevision, deletedRevision) then
                -- 删除是确定性终局：fence 内的 Run 直接终态化，不再按暂停语义无限延后空转。
                -- PAUSED 承担"暂时停止、以后继续"的可逆语义，删除不承担；FIXED_DELAY 也不重排。
                redis.call('HSET', runKey, 'state', 'CANCELLED', 'finishedAt', now, 'resultCode', 'JOB_DELETED')
                redis.call('ZREM', KEYS[1], runId)
                redis.call('XADD', prefix .. 'completion', 'MAXLEN', '~', 100000, '*',
                        'runId', runId, 'state', 'CANCELLED', 'resultCode', 'JOB_DELETED')
                redis.call('PEXPIRE', runKey, tonumber(ARGV[6]))
            elseif jobState ~= 'ENABLED' or namespaceState ~= 'ENABLED' then
                -- 单任务与命名空间暂停都在恢复路径复验，尚未取得 attempt 的积压不能绕过控制面。
                local nextVisibleAt = now + tonumber(ARGV[4])
                redis.call('HSET', runKey, 'nextVisibleAt', nextVisibleAt)
                redis.call('ZADD', KEYS[1], nextVisibleAt, runId)
            else
                local maxAttempts = tonumber(ARGV[3])
                local previousAttempts = tonumber(redis.call('HGET', runKey, 'dispatchAttempts') or '0')
                -- 阈值只度量连续未取得执行权的重建。达到长退避档后保持饱和值，避免等待期间计数无界增长。
                local attempts = math.min(previousAttempts + 1, maxAttempts + 1)
                local throttled = attempts > maxAttempts
                local nextVisibleAt = now + (throttled and tonumber(ARGV[4]) or tonumber(ARGV[2]))
                local workerName = redis.call('HGET', runKey, 'workerName')
                local workerKey = redis.call('HGET', runKey, 'workerKey')
                redis.call('HSET', runKey, 'state', 'QUEUED', 'nextVisibleAt', nextVisibleAt,
                        'dispatchAttempts', attempts)
                -- 重建的信封与首次派发同构：来源声明取自 Run 记录，消费者无需读记录即可复核。
                -- 长退避只限制重建频率，不关闭唯一恢复入口；状态 CAS 继续阻止重复消息取得第二份执行权。
                redis.call('XADD', prefix .. 'dispatch:' .. workerKey, 'MAXLEN', '~', 100000, '*',
                        'runId', runId, 'jobName', jobName,
                        'workerName', workerName, 'protocolVersion', redis.call('HGET', runKey, 'protocolVersion'),
                        'definitionRevision', redis.call('HGET', runKey, 'definitionRevision'),
                        'schedulerQualifier', redis.call('HGET', runKey, 'schedulerQualifier') or '')
                if throttled then
                    redis.call('HSET', runKey, 'errorType', 'NO_CAPABLE_EXECUTOR')
                end
                redis.call('ZADD', KEYS[1], nextVisibleAt, runId)
                promoted = promoted + 1
            end
        else
            redis.call('ZREM', KEYS[1], runId)
        end
    end
    local nextEntry = redis.call('ZRANGE', KEYS[1], 0, 0, 'WITHSCORES')
    return {tostring(promoted), nextEntry[2] or '', tostring(now)}
end
