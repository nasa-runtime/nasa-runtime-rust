-- 业务作用：读取 Fanout 根的对账定位字段，并依据非终态、待对账终态或已对账终态安排下次看门时刻。
-- KEYS[1] Fanout 根 HASH；KEYS[2] roots/watch ZSET。
-- ARGV[1] fanoutId；ARGV[2] 看门重试间隔毫秒；删除收敛独有的 ARGV[3] 为 JOB_DELETED，ARGV[4] 为同次普通证据重算的摘要。
-- 返回：NOT_FOUND，或 {OK, state, rootRunId, rootAttempt, rootJobName, rootScheduleShard, cancelReason, errorType}。
-- 原子性：根不存在时删除孤立索引；未对账终态保持快速重试，已对账终态直接指向 expireAt。

if redis.call('EXISTS', KEYS[1]) == 0 then
    redis.call('ZREM', KEYS[2], ARGV[1])
    return {'NOT_FOUND'}
end
local time = redis.call('TIME')
local now = time[1] * 1000 + math.floor(time[2] / 1000)
local state = redis.call('HGET', KEYS[1], 'state')
if ARGV[3] == 'JOB_DELETED' and state == 'ABSENT' then
    -- 删除候选已绑定原尝试，仅完整、永久且无快照的保护可证明原桶没有执行权。
    local nextWatch = redis.call('HEXISTS', KEYS[1], 'nextWatchAt')
    if redis.call('HLEN', KEYS[1]) ~= 4 + nextWatch or redis.call('PTTL', KEYS[1]) ~= -1
            or redis.call('HSTRLEN', KEYS[1], 'fanoutId') ~= 32 or redis.call('HGET', KEYS[1], 'fanoutId') ~= ARGV[1]
            or redis.call('HSTRLEN', KEYS[1], 'nativeAbsentCreationIntent') ~= 64
            or redis.call('HGET', KEYS[1], 'nativeAbsentCreationIntent') ~= ARGV[4]
            or redis.call('HSTRLEN', KEYS[1], 'nativeAbsentCreationSealedAt') > 16
            or redis.call('HSTRLEN', KEYS[1], 'nextWatchAt') > 16 then
        return {'INVALID_ABSENCE'}
    end
    local sealed = redis.call('HGET', KEYS[1], 'nativeAbsentCreationSealedAt') or ''
    local nextAt = redis.call('HGET', KEYS[1], 'nextWatchAt')
    if not string.match(sealed, '^[1-9][0-9]*$') or tonumber(sealed) > now
            or (nextAt and (nextAt ~= '0' and not string.match(nextAt, '^[1-9][0-9]*$') or tonumber(nextAt) > 9007199254740991)) then
        return {'INVALID_ABSENCE'}
    end
    -- 只撤看门索引，永久保留保护键以封闭迟到创建。普通观察仍只能读到中性状态。
    redis.call('ZREM', KEYS[2], ARGV[1])
    return {'NOT_FOUND'}
end
if state ~= 'SUCCEEDED' and state ~= 'PARTIAL_FAILED' and state ~= 'FAILED' and state ~= 'CANCELLED' then
    local nextWatchAt = now + tonumber(ARGV[2])
    redis.call('HSET', KEYS[1], 'nextWatchAt', nextWatchAt)
    redis.call('ZADD', KEYS[2], nextWatchAt, ARGV[1])
elseif redis.call('HGET', KEYS[1], 'reconciledAt') then
    redis.call('ZADD', KEYS[2], redis.call('HGET', KEYS[1], 'expireAt') or now + tonumber(ARGV[2]), ARGV[1])
else
    -- 仅有分片声明的节点也能先看到终态，短退避让持有根定义的节点尽快回填普通任务。
    redis.call('ZADD', KEYS[2], now + math.min(tonumber(ARGV[2]), 250), ARGV[1])
end
return {'OK', state, redis.call('HGET', KEYS[1], 'rootRunId') or '',
        redis.call('HGET', KEYS[1], 'rootAttempt') or '0',
        redis.call('HGET', KEYS[1], 'rootJobName') or '',
        redis.call('HGET', KEYS[1], 'rootScheduleShard') or '0',
        redis.call('HGET', KEYS[1], 'cancelReason') or '',
        redis.call('HGET', KEYS[1], 'errorType') or ''}
