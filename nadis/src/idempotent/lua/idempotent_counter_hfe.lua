-- 业务计数幂等内核：使用 HPEXPIRE 让每个 nonce 凭证独立回收。
--
-- KEYS[1] 目标 String、Hash 或 ZSet 键
-- KEYS[2] 当前逻辑计数器所属 ledger shard，必须与目标键同 slot
-- ARGV[1] recordField，原始 SHA-256 字节，不包含方向和增量
-- ARGV[2] STR_INCR | STR_DECR | HASH_INCR | HASH_DECR | ZSET_INCR
-- ARGV[3] Hash field 或 ZSet member；String 操作为空字节
-- ARGV[4] 原始十进制增量
-- ARGV[5] nonce TTL 毫秒数
-- ARGV[6] 兼容统一调用协议，本布局不读取该值
--
-- 返回 {code, value, detail}。顶层数组保证直发和批次路径使用相同 MULTI 返回形态。

local targetKey = KEYS[1]
local ledgerKey = KEYS[2]
local recordField = ARGV[1]
local opType = ARGV[2]
local member = ARGV[3]
local delta = ARGV[4]
local nonceTtlMs = tonumber(ARGV[5])

if nonceTtlMs == nil or nonceTtlMs <= 0 or #KEYS ~= 2 then
    return { 'REJECTED_OPERATION', '', 'invalid idempotent hash field configuration' }
end

local ledgerType = redis.call('TYPE', ledgerKey)['ok']
if ledgerType ~= 'none' and ledgerType ~= 'hash' then
    return { 'REJECTED_LEDGER_TYPE', '', '' }
end

-- 判重必须早于方向、增量和目标类型校验，重试参数漂移不能改变已经完成的业务事实。
local previous = redis.call('HGET', ledgerKey, recordField)
if previous then
    return { 'DUPLICATE', previous, '' }
end

-- Hash 没有 HDECRBY，只在首次请求路径改变符号；-9223372036854775808 取负会 int64 越界，单独拒绝。
if opType == 'HASH_DECR' then
    if delta == '-9223372036854775808' then
        return { 'REJECTED_COMMAND', '', 'hash decrement delta is outside HINCRBY range' }
    end
    if string.sub(delta, 1, 1) == '-' then
        delta = string.sub(delta, 2)
    elseif delta ~= '0' then
        -- 零步长仍登记首次结算，统一发送 Redis 整数协议接受的规范零。
        delta = '-' .. delta
    end
end

-- 业务作用：在写入前区分真实零与被 Lua 数值接口舍入为零的极小分数。
-- 参数说明:
--   - key：目标有序集合。
--   - field：参与结算的原始成员字节。
-- 返回：成员缺失时返回零，否则返回原始分数。读取失败时由调用方拒绝本次结算。
local function previousScore(key, field)
    local score = redis.call('ZSCORE', key, field)
    if score ~= 0 then
        return score or 0
    end

    -- 文本回包不进入此分支。数值零可能掩盖非零尾数，按零两侧的成员数确认符号和真实零。
    local rank = redis.call('ZRANK', key, field)
    local negative = rank < redis.call('ZCOUNT', key, '-inf', '(0')
    if not negative and rank < redis.call('ZCOUNT', key, '-inf', '0') then
        return 0
    end

    -- 业务作用：用有序集合的排名判断绝对值上界，同分成员使用同一闭区间。
    -- 参数说明:
    --   - bound：候选非负分数。
    -- 返回：原分数的绝对值不大于候选值时为真。
    local function within(bound)
        local text = string.format('%.17g', bound)
        if negative then
            return redis.call('ZCOUNT', key, '-inf', '(-' .. text) <= rank
        end
        return redis.call('ZCOUNT', key, '-inf', text) > rank
    end

    -- 仅在分数已被折为零时按 binary64 的指数和尾数定位，避免遍历整个有序集合。
    -- 最小正数为 2^-1074，先确定覆盖绝对值的最小二次幂，再细分至相邻可表示值。
    local low, high = -1075, 0
    while high - low > 1 do
        local mid = math.floor((low + high) / 2)
        if within(2 ^ mid) then
            high = mid
        else
            low = mid
        end
    end
    low, high = 2 ^ low, 2 ^ high
    for _ = 1, 52 do
        local mid = (low + high) / 2
        if mid == low or mid == high then
            break
        end
        if within(mid) then
            high = mid
        else
            low = mid
        end
    end
    return negative and -high or high
end

-- 原生命令负责类型、数值、NaN 与 int64 越界校验；拒绝时不会写目标键。
local result
if opType == 'STR_INCR' then
    result = redis.pcall('INCRBY', targetKey, delta)
elseif opType == 'STR_DECR' then
    result = redis.pcall('DECRBY', targetKey, delta)
elseif opType == 'HASH_INCR' or opType == 'HASH_DECR' then
    result = redis.pcall('HINCRBY', targetKey, member, delta)
elseif opType == 'ZSET_INCR' then
    -- 必须在修改分数前确认可读旧值。权限不足或目标类型错误时不得留下无凭证的写入。
    local ok, previous = pcall(previousScore, targetKey, member)
    if not ok then
        return { 'REJECTED_COMMAND', '', tostring(previous) }
    end
    result = redis.pcall('ZINCRBY', targetKey, delta, member)
    if type(result) == 'number' then
        -- 部分后端将极小分数转换为数值零，按同一原子脚本内的旧值和增量还原。
        -- 17 位有效数字可往返 binary64，也让整数分数与首次回执均按文本传递。
        if result == 0 then
            result = previous + tonumber(delta)
        end
        result = string.format('%.17g', result)
    end
else
    return { 'REJECTED_OPERATION', '', '' }
end
if type(result) == 'table' and result.err then
    return { 'REJECTED_COMMAND', '', result.err }
end

-- int64 结果重新读取十进制字节，避免 Lua number 经过 double 后丢失精度。
local value
if opType == 'ZSET_INCR' then
    value = result
elseif opType == 'HASH_INCR' or opType == 'HASH_DECR' then
    value = redis.call('HGET', targetKey, member)
else
    value = redis.call('GET', targetKey)
end

redis.call('HSET', ledgerKey, recordField, value)
local ttlResult = redis.pcall('HPEXPIRE', ledgerKey, ARGV[5], 'FIELDS', 1, recordField)
if type(ttlResult) == 'table' and ttlResult.err then
    -- 目标已经变化后不能删除凭证放开重放；保留凭证并把回收风险交给框架告警。
    return { 'APPLIED_TTL_MISSING', value, ttlResult.err }
end
if ttlResult[1] ~= 1 then
    return { 'APPLIED_TTL_MISSING', value, 'HPEXPIRE did not attach field TTL' }
end
return { 'APPLIED', value, '' }
