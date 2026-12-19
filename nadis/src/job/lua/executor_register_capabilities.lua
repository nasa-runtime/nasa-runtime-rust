-- 业务作用：在原registry slot登记执行器存活及明确的Fanout角色合同，所有可预见门禁先于首次写入。
-- KEYS沿用原executors、executor、capability、metadata、contract、workerBinding；ARGV保持原十六项。
-- 返回完整OK/权威时刻/存活截止/心跳修订，或固定拒绝类别；运行时错误不回滚前序写入。
local maximum = 9007199254740991

-- positive业务作用：只采纳共同精确域内的规范正整数，防止心跳权威窄化或环绕。
-- 参数说明：text为有界存储数字。
-- 返回：精确正整数；缺席、非规范或越界时nil。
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

local fanout = ARGV[16] == '1'
local types = {
    [1] = 'zset',
    [2] = 'hash',
    [6] = 'string'
}
if fanout then
    types[3] = 'zset'
    types[4] = 'hash'
    types[5] = 'hash'
end
-- 普通定义不读写Fanout能力和合同，不能因无关能力存储异常而改变其登记职责。
for index, allowed in pairs(types) do
    local current = redis.call('TYPE', KEYS[index]).ok
    if current ~= 'none' and current ~= allowed then
        return {'STORAGE_MISMATCH'}
    end
end
local time = redis.call('TIME')
local now = time[1] * 1000 + math.floor(time[2] / 1000)
local expiry = positive(ARGV[13])
-- 没有共同权威时间与精确未来截止时不得发布存活或能力索引。
if now <= 0 or now > maximum or now % 1 ~= 0 or not expiry or expiry > maximum - now then
    return {'CLOCK_MISMATCH'}
end
local nowText = string.format('%.0f', now)
local expireText = string.format('%.0f', now + expiry)
if redis.call('EXISTS', KEYS[2]) == 1 then
    -- 只有完整同一进程身份才可更新既有记录，残缺或被覆盖的HASH不能借相同键名重获权威。
    for index, field in ipairs({'executorId', 'nodeIdentity', 'startupId', 'applicationName'}) do
        if redis.call('HSTRLEN', KEYS[2], field) ~= #ARGV[index] or redis.call('HGET', KEYS[2], field) ~= ARGV[index] then
            return {'STALE_EXECUTOR'}
        end
    end
    if redis.call('HSTRLEN', KEYS[2], 'state') > 8 then
        return {'STORAGE_MISMATCH'}
    end
    local state = redis.call('HGET', KEYS[2], 'state')
    if state ~= 'ACTIVE' and state ~= 'DRAINING' then
        return {'STORAGE_MISMATCH'}
    end
    -- 已发布排干不能由另一个本地包装重新开放，调用方须使用新的启动身份。
    if state == 'DRAINING' and ARGV[6] == 'ACTIVE' then
        return {'STALE_EXECUTOR'}
    end
    if redis.call('HSTRLEN', KEYS[2], 'heartbeatRevision') > 16 then
        return {'REVISION_MISMATCH'}
    end
    local revision = positive(redis.call('HGET', KEYS[2], 'heartbeatRevision'))
    if not revision or revision >= maximum then
        return {'REVISION_MISMATCH'}
    end
end
local bindingLength = redis.call('STRLEN', KEYS[6])
if bindingLength > 128 then
    return {'WORKER_KEY_CONFLICT'}
end
local boundWorker = redis.call('GET', KEYS[6])
if boundWorker and boundWorker ~= ARGV[7] then
    return {'WORKER_KEY_CONFLICT'}
end
local existingContract = fanout and redis.call('EXISTS', KEYS[5]) == 1
local contractConflict = false
if existingContract then
    -- 合同坐标必须完整匹配Worker与修订，不能把残缺合同当作首次声明覆盖。
    for _, field in ipairs({{'workerName', ARGV[7]}, {'contractRevision', ARGV[8]}}) do
        if redis.call('HSTRLEN', KEYS[5], field[1]) ~= #field[2] or redis.call('HGET', KEYS[5], field[1]) ~= field[2] then
            return {'STORAGE_MISMATCH'}
        end
    end
    local schemaLength = redis.call('HSTRLEN', KEYS[5], 'schemaId')
    local codecsLength = redis.call('HSTRLEN', KEYS[5], 'wireCodecs')
    if schemaLength < 1 or schemaLength > 1024 or codecsLength < 1 or codecsLength > 32 then
        return {'STORAGE_MISMATCH'}
    end
    local schema = redis.call('HGET', KEYS[5], 'schemaId')
    local codecs = redis.call('HGET', KEYS[5], 'wireCodecs')
    contractConflict = schema ~= ARGV[9] or codecs ~= ARGV[10]
    if redis.call('HSTRLEN', KEYS[5], 'conflictState') > 8 then
        return {'STORAGE_MISMATCH'}
    end
    local conflict = redis.call('HGET', KEYS[5], 'conflictState')
    if conflict ~= '' and conflict ~= 'CONFLICT' then
        return {'STORAGE_MISMATCH'}
    end
    if not contractConflict and (redis.call('HSTRLEN', KEYS[5], 'canonicalDigest') ~= 64 or redis.call('HGET', KEYS[5], 'canonicalDigest') ~= ARGV[15]) then
        return {'STORAGE_MISMATCH'}
    end
    contractConflict = contractConflict or conflict == 'CONFLICT'
end
-- 先固定Worker路由，冲突标志可独立于后续存活发布而持久化；拒绝不表示完全没有写入。
if not boundWorker then
    redis.call('SET', KEYS[6], ARGV[7])
end
if contractConflict then
    redis.call('HSET', KEYS[5], 'conflictState', 'CONFLICT')
    return {'CONTRACT_MISMATCH'}
end
if fanout and not existingContract then
    redis.call('HSET', KEYS[5],
        'workerName', ARGV[7], 'contractRevision', ARGV[8],
        'schemaId', ARGV[9], 'wireCodecs', ARGV[10], 'canonicalDigest', ARGV[15],
        'firstDeclaredBy', ARGV[1], 'firstDeclaredAt', nowText, 'conflictState', '')
end
-- 先确认当前心跳修订可推进，再发布主记录与索引；任一运行时错误仍可能保留前序事实。
local revision = redis.call('HINCRBY', KEYS[2], 'heartbeatRevision', 1)
redis.call('HSET', KEYS[2],
    'executorId', ARGV[1], 'nodeIdentity', ARGV[2], 'startupId', ARGV[3],
    'applicationName', ARGV[4], 'runtime', ARGV[5], 'state', ARGV[6],
    'capacity', ARGV[12], 'inflight', 0, 'fanoutReady', ARGV[6] == 'ACTIVE' and 'true' or 'false',
    'heartbeatAt', nowText, 'expireAt', expireText, 'capabilityDigest', ARGV[14])
redis.call('ZADD', KEYS[1], expireText, ARGV[1])
if fanout then
    redis.call('HSET', KEYS[2], 'capability:' .. ARGV[7], '1')
    redis.call('ZADD', KEYS[3], expireText, ARGV[1])
    redis.call('HSET', KEYS[4],
        ARGV[1] .. '|nodeIdentity', ARGV[2],
        ARGV[1] .. '|startupId', ARGV[3],
        ARGV[1] .. '|applicationName', ARGV[4],
        ARGV[1] .. '|runtime', ARGV[5],
        ARGV[1] .. '|contractRevision', ARGV[8],
        ARGV[1] .. '|schemaId', ARGV[9],
        ARGV[1] .. '|wireCodecs', ARGV[10],
        ARGV[1] .. '|implementationDigest', ARGV[11])
end
return {'OK', nowText, expireText, string.format('%.0f', revision)}
