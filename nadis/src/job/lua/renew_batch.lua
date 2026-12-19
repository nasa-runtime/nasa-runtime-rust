-- 业务作用：在同一 Redis slot 内使用一次服务端时间续期多个普通 Run 或 Fanout shard 执行权。
-- KEYS：每项三个键，依次为 Run/shard HASH、leases ZSET、waiting ZSET。
-- ARGV[1] 项数；之后每项四个参数：索引成员、owner、attemptToken、leaseDurationMs。
-- 返回：{redisNow, 每项的 code, deadline, cancelRequestedAt}；code 为 OK、STALE_OWNER 或 STATE_MISMATCH。
-- 安全不变量：逐项核对状态、owner、attemptToken、有效截止点及到期索引。FANOUT_CREATING 延长创建截止点，不写执行租约索引。

local time = redis.call('TIME')
local now = time[1] * 1000 + math.floor(time[2] / 1000)
local result = {string.format('%.0f', now)}
local count = tonumber(ARGV[1])
for index = 1, count do
    local keyOffset = (index - 1) * 3
    local argOffset = 2 + (index - 1) * 4
    local recordKey = KEYS[keyOffset + 1]
    local leaseKey = KEYS[keyOffset + 2]
    local waitingKey = KEYS[keyOffset + 3]
    local member = ARGV[argOffset]
    local owner = ARGV[argOffset + 1]
    local token = ARGV[argOffset + 2]
    local duration = tonumber(ARGV[argOffset + 3])
    local state = redis.call('HGET', recordKey, 'state')
    local code = 'STATE_MISMATCH'
    local deadline = 0
    local cancellation = ''
    if (state == 'RUNNING' or state == 'FANOUT_CREATING')
            and redis.call('HGET', recordKey, 'owner') == owner
            and redis.call('HGET', recordKey, 'attemptToken') == token then
        local field = state == 'RUNNING' and 'leaseUntil' or 'createDeadlineAt'
        local due = state == 'RUNNING' and leaseKey or waitingKey
        local current = tonumber(redis.call('HGET', recordKey, field))
        -- 整批共享一次服务端时间。到期项已失权，不能借同批仍有效的租约恢复资格。
        if not current or current <= now or current > 9007199254740991 or current ~= math.floor(current) then
            code = 'STALE_OWNER'
        elseif tonumber(redis.call('ZSCORE', due, member)) == current
                and duration and duration >= 1 and duration == math.floor(duration)
                and duration <= 9007199254740991 - now then
            -- 只延长记录和到期索引一致的项，缺失或冲突时保留现场交给恢复流程。
            code = 'OK'
            deadline = now + duration
            cancellation = redis.call('HGET', recordKey, 'cancelRequestedAt') or ''
            local encoded = string.format('%.0f', deadline)
            redis.call('HSET', recordKey, field, encoded)
            redis.call('ZADD', due, encoded, member)
        end
    elseif state == 'RUNNING' or state == 'FANOUT_CREATING' then
        code = 'STALE_OWNER'
    end
    result[#result + 1] = code
    result[#result + 1] = string.format('%.0f', deadline)
    result[#result + 1] = cancellation
end
return result
