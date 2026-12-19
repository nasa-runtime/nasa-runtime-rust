-- 业务作用：在跨 slot Fanout 桶未于截止点前提交时，将普通根 Run 收敛为失败并释放串行槽。
-- KEYS[1] 普通根 Run HASH；KEYS[2] waiting ZSET；KEYS[3] running HASH；KEYS[4] visible ZSET；KEYS[5] 任务 waitq；KEYS[6] completion Stream；KEYS[7] 同槽任务定义，旧参数布局按分片前缀派生。
-- CHECK 只返回同槽到期身份，FINISH 复验该身份并登记 KEYS[8] 的待公布成员。原五参数调用保留既有回复。
-- ARGV[1] runId；ARGV[2] jobName；ARGV[3] Run 终态保留期毫秒；ARGV[4] 可见性延迟（当前分支仅返回立即唤醒）；ARGV[5] 分片键前缀。
-- 返回：STATE_MISMATCH、{NOT_DUE, deadline}，或 {OK, FAILED, redisNow, wakeDelayMs}。
-- 安全不变量：只有 Run 内截止点与 waiting score 一致且确已到期才收敛；释放串行槽后只推进一个有效队首。

if #KEYS == 2 and #ARGV == 1 and ARGV[1] == 'PENDING_TIMEOUT' then
    local time = redis.call('TIME')
    local pending = {string.format('%.0f', time[1] * 1000 + math.floor(time[2] / 1000))}
    -- 两种规模独立取一页，原生大范围的记录不会占用共同布局的公布队列。
    for i = 1, 2 do
        for _, member in ipairs(redis.call('ZRANGE', KEYS[i], 0, 7)) do
            if #member > 512 then
                return redis.error_reply('invalid timeout publication')
            end
            pending[#pending + 1] = member
        end
    end
    return pending
end
if #KEYS == 1 and #ARGV == 2 and ARGV[1] == 'ACK_TIMEOUT' then
    -- 桶已采用普通结果后，只撤销调用方刚确认的同一次公布凭据。
    return {redis.call('ZREM', KEYS[1], ARGV[2])}
end
if redis.call('HGET', KEYS[1], 'state') ~= 'FANOUT_CREATING' or redis.call('HGET', KEYS[1], 'jobName') ~= ARGV[2] then
    return {'STATE_MISMATCH'}
end
local time = redis.call('TIME')
local now = time[1] * 1000 + math.floor(time[2] / 1000)
local deadline = tonumber(redis.call('HGET', KEYS[1], 'createDeadlineAt'))
local score = tonumber(redis.call('ZSCORE', KEYS[2], ARGV[1]))
if not deadline or deadline <= 0 or not score then
    return {'STATE_MISMATCH'}
end
if deadline ~= score or deadline > now then
    return {'NOT_DUE', tostring(deadline)}
end

local prefix = ARGV[5]
local jobKey = prefix .. 'job:' .. ARGV[2]
if KEYS[7] and KEYS[7] ~= jobKey then
    return {'STATE_MISMATCH'}
end
local jobState = redis.call('HGET', jobKey, 'state')
local revision = redis.call('HGET', jobKey, 'definitionRevision')
local deletedRevision = redis.call('HGET', jobKey, 'deletedRevision')
local runRevision = redis.call('HGET', KEYS[1], 'definitionRevision')
-- 删除可在扫描与收尾之间发生。普通槽在任何写入前复验当前定义及原 Run 修订，保留删除回收所需的等待成员与串行槽。
if (jobState ~= 'ENABLED' and jobState ~= 'PAUSED' and jobState ~= 'DISABLED' and jobState ~= 'CONFLICT')
        or not revision or not string.match(revision, '^[1-9]%d*$')
        or not runRevision or not string.match(runRevision, '^[1-9]%d*$')
        or #runRevision > #revision or (#runRevision == #revision and runRevision > revision) then
    return {'STATE_MISMATCH'}
end
-- 重新登记的较高修订仍保留删除边界；按规范十进制逐位比较，防止相邻的大修订号因浮点舍入被当成同一代。
if deletedRevision and deletedRevision ~= '-1' and deletedRevision ~= '0' then
    if not string.match(deletedRevision, '^[1-9]%d*$') or #runRevision < #deletedRevision
            or (#runRevision == #deletedRevision and runRevision <= deletedRevision) then
        return {'STATE_MISMATCH'}
    end
end
local mode = ARGV[6]
if mode then
    -- 已接管的普通协调协议拥有独立完成责任，不可用缺桶超时覆盖。
    if redis.call('HEXISTS', KEYS[1], 'fanoutIntentDigest') == 1 or redis.call('HEXISTS', KEYS[1], 'fanoutWaitingIntentDigest') == 1
            or redis.call('HEXISTS', KEYS[1], 'fanoutCommitIntentDigest') == 1 or redis.call('HEXISTS', KEYS[1], 'fanoutRootCancelIntentDigest') == 1 then
        return {'STATE_MISMATCH'}
    end
    local identity = redis.call('HMGET', KEYS[1], 'fanoutId', 'rootAttempt', 'snapshotId', 'shardTotal', 'createDeadlineAt', 'attemptToken', 'owner')
    if redis.call('HGET', KEYS[1], 'runId') ~= ARGV[1] or redis.call('HGET', KEYS[1], 'schedulerQualifier') ~= ARGV[7]
            or redis.call('HGET', KEYS[1], 'attempt') ~= identity[2] then
        return {'STATE_MISMATCH'}
    end
    for i = 1, 7 do
        if not identity[i] or identity[i] == '' then
            return {'STATE_MISMATCH'}
        end
    end
    if mode == 'CHECK' then
        return {'READY', identity[1], identity[2], identity[3], identity[4], identity[5], identity[6], identity[7], string.format('%.0f', now)}
    end
    -- 跨槽封桶后复验完整普通尝试，再将结果和待公布凭据一起交给普通槽。
    local suffix = tonumber(identity[4]) > 1024 and ':native-timeout-publications' or ':timeout-publications'
    if mode ~= 'FINISH' or not KEYS[8] or KEYS[8] ~= KEYS[2] .. suffix or not ARGV[15] or #ARGV[15] > 512 then
        return {'STATE_MISMATCH'}
    end
    for i = 1, 7 do
        if identity[i] ~= ARGV[i + 7] then
            return {'STATE_MISMATCH'}
        end
    end
    local kind = redis.call('TYPE', KEYS[8]).ok
    if kind ~= 'none' and kind ~= 'zset' then
        return {'STATE_MISMATCH'}
    end
end
redis.call('HSET', KEYS[1], 'state', 'FAILED', 'finishedAt', now,
        'resultCode', 'FAILED', 'errorType', 'FANOUT_CREATE_TIMEOUT',
        'resultSummary', 'fanout root was not committed before create deadline', 'owner', '')
redis.call('ZREM', KEYS[2], ARGV[1])
local releasedSlot = false
if redis.call('HGET', KEYS[3], ARGV[2]) == ARGV[1] then
    redis.call('HDEL', KEYS[3], ARGV[2])
    releasedSlot = true
end
redis.call('ZREM', KEYS[4], ARGV[1])
redis.call('ZREM', KEYS[5], ARGV[1])
redis.call('XADD', KEYS[6], 'MAXLEN', '~', 100000, '*', 'runId', ARGV[1],
        'state', 'FAILED', 'resultCode', 'FAILED', 'errorType', 'FANOUT_CREATE_TIMEOUT')
redis.call('PEXPIRE', KEYS[1], ARGV[3])
if mode == 'FINISH' then
    redis.call('ZADD', KEYS[8], now, ARGV[15])
end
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
        local blocked = redis.call('HGET', nextRunKey, 'state') == 'BLOCKED'
        local nextRevision = blocked and (redis.call('HGET', nextRunKey, 'definitionRevision') or '0')
        if blocked and nextRevision ~= '0' and not string.match(nextRevision, '^[1-9]%d*$') then
            -- 修订受损时保留原队首及排序，停止交接以免越过删除边界。
            redis.call('SADD', prefix .. 'reaping', ARGV[2])
            return redis.error_reply('invalid stored definition revision')
        end
        redis.call('ZREM', KEYS[5], nextEntry[1])
        if blocked then
            if deletedRevision and deletedRevision ~= '-1' and (#nextRevision < #deletedRevision
                    or (#nextRevision == #deletedRevision and nextRevision <= deletedRevision)) then
                redis.call('HSET', nextRunKey, 'state', 'CANCELLED', 'finishedAt', now,
                        'resultCode', 'JOB_DELETED')
                redis.call('ZREM', KEYS[2], nextEntry[1])
                redis.call('ZREM', KEYS[4], nextEntry[1])
                redis.call('XADD', KEYS[6], 'MAXLEN', '~', 100000, '*',
                        'runId', nextEntry[1], 'state', 'CANCELLED', 'resultCode', 'JOB_DELETED')
                redis.call('PEXPIRE', nextRunKey, ARGV[3])
            else
                redis.call('HSET', nextRunKey, 'state', 'QUEUED', 'nextVisibleAt', now)
                redis.call('ZADD', KEYS[4], now, nextEntry[1])
                handoffComplete = true
                return {'OK', 'FAILED', tostring(now), '0'}
            end
        end
    end
    if not handoffComplete and redis.call('ZCARD', KEYS[5]) > 0 then
        redis.call('SADD', prefix .. 'reaping', ARGV[2])
    end
end
return {'OK', 'FAILED', tostring(now), '-1'}
