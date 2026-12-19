-- 业务作用：有界观察过期执行器，保留首次观察宽限，并在删除前复验主记录与完整能力坐标。
-- KEYS沿用live和GC；ARGV沿用宽限、单轮执行器上限和原registry前缀。
-- 返回回收坐标数、过期候选数及权威时刻；可预见存储、身份、时钟或预算不成立时整体拒绝，运行时错误不回滚。
local maximum = 9007199254740991

-- positive业务作用：只采纳共同精确正整数作为存活、候选或宽限证据。
-- 参数说明：text为有界持久数字或冻结调用参数。
-- 返回：规范精确正整数，非法时nil。
local function positive(text)
    if type(text) ~= 'string' or #text < 1 or #text > 16 or not string.match(text, '^[1-9][0-9]*$') then
        return nil
    end
    local value = tonumber(text)
    if not value or value > maximum or string.format('%.0f', value) ~= text then
        return nil
    end
    return value
end

-- name业务作用：限制动态registry键与能力字段的原ASCII身份，防止借字段内容跨越清理坐标。
-- 参数说明：text为待验证身份，limit为对应业务长度上限。
-- 返回：完整合法时true，不截断或重新规范化。
local function name(text, limit)
    return type(text) == 'string' and #text >= 1 and #text <= limit and string.match(text, '^[A-Za-z0-9][A-Za-z0-9._:-]*$') ~= nil
end

-- field业务作用：先限制字段正文，再读取用于删除门禁的身份或时刻。
-- 参数说明：key为已确认HASH，keyField为固定或有界成员字段，limit为正文上限。
-- 返回：原正文或缺席false，超量时nil，不在读取阶段发布副作用。
local function field(key, keyField, limit)
    if redis.call('HSTRLEN', key, keyField) > limit then
        return nil
    end
    return redis.call('HGET', key, keyField)
end

-- score业务作用：将ZSET索引证据限制在共同精确正整数域，非法分数不能参与宽限或删除裁决。
-- 参数说明：raw为Redis返回的分数字符串。
-- 返回：合法正整数，缺席或非法时nil。
local function score(raw)
    local value = tonumber(raw)
    if not value or value <= 0 or value > maximum or value % 1 ~= 0 then
        return nil
    end
    return value
end

for index = 1, 2 do
    local current = redis.call('TYPE', KEYS[index]).ok
    if current ~= 'none' and current ~= 'zset' then
        return {'STORAGE_MISMATCH'}
    end
end
local time = redis.call('TIME')
local now = time[1] * 1000 + math.floor(time[2] / 1000)
local grace = positive(ARGV[1])
if now <= 0 or now > maximum or now % 1 ~= 0 or not grace then
    return {'CLOCK_MISMATCH'}
end
local limit = tonumber(ARGV[2])
local expired = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', string.format('%.0f', now), 'WITHSCORES', 'LIMIT', 0, limit)
local due = redis.call('ZRANGEBYSCORE', KEYS[2], '-inf', string.format('%.0f', now), 'WITHSCORES', 'LIMIT', 0, limit)
local records = {}
local refusal = nil

-- inspect业务作用：在任何候选发布或删除之前复验整个本轮记录及其能力坐标，使可预见拒绝不留下半轮清理。
-- 参数说明：executorId为受限索引身份。
-- 返回：固定有界的清理计划；失败记录封闭refusal并返回nil，不修改Redis。
local function inspect(executorId)
    if not name(executorId, 386) then
        refusal = 'IDENTITY_MISMATCH'
        return nil
    end
    local cached = records[executorId]
    if cached then
        return cached
    end
    local key = ARGV[3] .. 'executor:' .. executorId
    local current = redis.call('TYPE', key).ok
    if current ~= 'none' and current ~= 'hash' then
        refusal = 'STORAGE_MISMATCH'
        return nil
    end
    local record = {key = key, capabilities = {}, missing = current == 'none', reclaim = current == 'none'}
    if not record.missing then
        -- 先限制字段数，再枚举反向能力；超量整个拒绝，不删除能力前缀后遗留未知尾部。
        if redis.call('HLEN', key) > 320 then
            refusal = 'CAPABILITY_LIMIT'
            return nil
        end
        local storedId = field(key, 'executorId', 386)
        local node = field(key, 'nodeIdentity', 257)
        local startup = field(key, 'startupId', 128)
        local app = field(key, 'applicationName', 128)
        if storedId ~= executorId or not name(node, 257) or not name(startup, 128) or not name(app, 128) or executorId ~= node .. ':' .. startup or string.sub(node, 1, #app + 1) ~= app .. ':' or not name(string.sub(node, #app + 2), 128) then
            refusal = 'IDENTITY_MISMATCH'
            return nil
        end
        local expiry = positive(field(key, 'expireAt', 16))
        local heartbeat = positive(field(key, 'heartbeatAt', 16))
        local revision = positive(field(key, 'heartbeatRevision', 16))
        if not expiry or not heartbeat or not revision or expiry <= heartbeat then
            refusal = 'STORAGE_MISMATCH'
            return nil
        end
        if heartbeat > now then
            refusal = 'CLOCK_MISMATCH'
            return nil
        end
        local live = redis.call('ZSCORE', KEYS[1], executorId)
        if live and (not score(live) or score(live) > expiry) then
            refusal = 'STORAGE_MISMATCH'
            return nil
        end
        -- 使用减法复验宽限，避免expireAt加grace溢出后把未来记录解释为过期。
        record.reclaim = grace <= now and expiry <= now - grace
        local fields = redis.call('HKEYS', key)
        for _, keyField in ipairs(fields) do
            if #keyField > 139 then
                refusal = 'CAPABILITY_LIMIT'
                return nil
            end
            if string.sub(keyField, 1, 11) == 'capability:' then
                local worker = string.sub(keyField, 12)
                if not name(worker, 128) then
                    refusal = 'IDENTITY_MISMATCH'
                    return nil
                end
                if #record.capabilities >= 256 then
                    refusal = 'CAPABILITY_LIMIT'
                    return nil
                end
                local flag = field(key, keyField, 1)
                if flag ~= '1' and flag ~= '0' then
                    refusal = 'STORAGE_MISMATCH'
                    return nil
                end
                local memberKey = ARGV[3] .. 'capability:' .. worker
                local metaKey = ARGV[3] .. 'capability-meta:' .. worker
                for _, coordinate in ipairs({{memberKey, 'zset'}, {metaKey, 'hash'}}) do
                    local coordinateType = redis.call('TYPE', coordinate[1]).ok
                    if coordinateType ~= 'none' and coordinateType ~= coordinate[2] then
                        refusal = 'STORAGE_MISMATCH'
                        return nil
                    end
                end
                for _, identity in ipairs({{'nodeIdentity', node}, {'startupId', startup}, {'applicationName', app}}) do
                    local stored = field(metaKey, executorId .. '|' .. identity[1], #identity[2])
                    if stored == nil or stored and stored ~= '' and stored ~= identity[2] then
                        refusal = 'IDENTITY_MISMATCH'
                        return nil
                    end
                end
                record.capabilities[#record.capabilities + 1] = {memberKey, metaKey}
            end
        end
    end
    records[executorId] = record
    return record
end

local newlyObserved = {}
for index = 1, #expired, 2 do
    local executorId = expired[index]
    if not score(expired[index + 1]) or not inspect(executorId) then
        return {refusal or 'STORAGE_MISMATCH'}
    end
    local current = redis.call('ZSCORE', KEYS[2], executorId)
    if current and not score(current) then
        return {'STORAGE_MISMATCH'}
    end
    if not current then
        -- 只有首次观察才需要新截止，既有候选保持原宽限，不因重复扫描延期。
        if grace > maximum - now then
            return {'CLOCK_MISMATCH'}
        end
        newlyObserved[#newlyObserved + 1] = executorId
    end
end
for index = 1, #due, 2 do
    if not score(due[index + 1]) or not inspect(due[index]) then
        return {refusal or 'STORAGE_MISMATCH'}
    end
end

-- 完成本轮全部门禁后才发布新候选；Lua后续运行时错误仍可能保留已发布事实，不提供回滚。
for _, executorId in ipairs(newlyObserved) do
    redis.call('ZADD', KEYS[2], 'NX', string.format('%.0f', now + grace), executorId)
end
local reclaimed = 0
for index = 1, #due, 2 do
    local executorId = due[index]
    local record = records[executorId]
    if record.reclaim then
        -- 主记录仍缺席或已完整经过宽限才清理；恢复后的当前记录只解除旧GC候选。
        redis.call('ZREM', KEYS[1], executorId)
        for _, coordinate in ipairs(record.capabilities) do
            redis.call('ZREM', coordinate[1], executorId)
            redis.call('HDEL', coordinate[2],
                executorId .. '|nodeIdentity', executorId .. '|startupId',
                executorId .. '|applicationName', executorId .. '|runtime',
                executorId .. '|contractRevision', executorId .. '|schemaId',
                executorId .. '|wireCodecs', executorId .. '|implementationDigest')
        end
        redis.call('DEL', record.key)
        reclaimed = reclaimed + 1
    end
    redis.call('ZREM', KEYS[2], executorId)
end
return {string.format('%.0f', reclaimed), string.format('%.0f', #expired / 2), string.format('%.0f', now)}
