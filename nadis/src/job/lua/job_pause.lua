-- 带快照的管理调用须在原子写入前额外核验来源、修订与摘要，缺项不得降级。
if #ARGV == 4 then
    if redis.call('EXISTS', KEYS[2]) == 0 then
        return {'NOT_FOUND'}
    end
    if redis.call('HGET', KEYS[2], 'schedulerQualifier') ~= ARGV[3] then
        return {'SOURCE_MISMATCH'}
    end
    if redis.call('HGET', KEYS[2], 'definitionRevision') ~= ARGV[2]
            or redis.call('HGET', KEYS[2], 'definitionDigest') ~= ARGV[4] then
        return {'DEFINITION_MISMATCH'}
    end
    local currentState = redis.call('HGET', KEYS[2], 'state')
    if currentState ~= 'DISABLED' and currentState ~= 'ENABLED' and currentState ~= 'PAUSED' then
        -- 普通暂停不能将冲突或删除保护改写为随后可普通恢复的状态。
        return {'STATE_MISMATCH'}
    end
elseif #ARGV ~= 1 then
    return {'INPUT_MISMATCH'}
end

-- 业务作用：暂停一个任务的新自动触发，保留定义和已取得的执行权。
-- KEYS[1] schedule ZSET；KEYS[2] 任务定义 HASH。
-- ARGV[1] jobName。
-- 返回：NOT_FOUND 或 OK。
-- 原子性：定义进入 PAUSED 与从 schedule 移除同时生效；脚本不撤销已开始 attempt。

if redis.call('EXISTS', KEYS[2]) == 0 then
    return {'NOT_FOUND'}
end
redis.call('HSET', KEYS[2], 'state', 'PAUSED')
redis.call('ZREM', KEYS[1], ARGV[1])
return {'OK'}
