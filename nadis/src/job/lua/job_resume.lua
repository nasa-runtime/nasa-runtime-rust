-- 带快照的管理调用须在原子写入前额外核验来源、修订与摘要，缺项不得降级。
if #ARGV == 5 then
    if redis.call('EXISTS', KEYS[2]) == 0 then
        return {'NOT_FOUND'}
    end
    if redis.call('HGET', KEYS[2], 'schedulerQualifier') ~= ARGV[4] then
        return {'SOURCE_MISMATCH'}
    end
    if redis.call('HGET', KEYS[2], 'definitionRevision') ~= ARGV[3]
            or redis.call('HGET', KEYS[2], 'definitionDigest') ~= ARGV[5] then
        return {'DEFINITION_MISMATCH'}
    end
    local currentState = redis.call('HGET', KEYS[2], 'state')
    if currentState ~= 'DISABLED' and currentState ~= 'ENABLED' and currentState ~= 'PAUSED' then
        -- 冲突与删除必须由各自的显式协议处理，普通恢复不能解除这些保护。
        return {'STATE_MISMATCH'}
    end
    local scheduleType = redis.call('TYPE', KEYS[1]).ok
    if scheduleType ~= 'none' and scheduleType ~= 'zset' then
        return {'STORAGE_MISMATCH'}
    end
    if ARGV[2] == '0' and redis.call('ZSCORE', KEYS[1], ARGV[1]) ~= false then
        -- 无自动时刻的定义不能带着既有调度成员重新开放，也不能在此静默删除异常证据。
        return {'STORAGE_MISMATCH'}
    end
elseif #ARGV ~= 2 then
    return {'INPUT_MISMATCH'}
end

-- 业务作用：从调用方计算的新逻辑时刻恢复任务触发。
-- KEYS[1] schedule ZSET；KEYS[2] 任务定义 HASH。
-- ARGV[1] jobName；ARGV[2] nextFireAt，零表示没有自动时刻。
-- 返回：NOT_FOUND、STATE_MISMATCH 或 OK。
-- 原子性：DELETED 和 CONFLICT 不能通过普通 resume 绕过保护门禁；定义状态与 schedule score 同时恢复。

if redis.call('EXISTS', KEYS[2]) == 0 then
    return {'NOT_FOUND'}
end
local state = redis.call('HGET', KEYS[2], 'state')
if state == 'DELETED' or state == 'CONFLICT' then
    return {'STATE_MISMATCH'}
end
redis.call('HSET', KEYS[2], 'state', 'ENABLED', 'nextFireAt', ARGV[2])
if tonumber(ARGV[2]) > 0 then
    redis.call('ZADD', KEYS[1], ARGV[2], ARGV[1])
end
return {'OK'}
