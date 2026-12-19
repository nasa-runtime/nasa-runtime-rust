-- 业务作用：封闭真正缺席的原生桶，在普通超时已完成或当前删除权威成立时公布相应原因，阻断迟到的原生 begin 和 commit。
-- KEYS：原根、watch、GC、回执、Ready、租约和原范围分片。ARGV：原尝试身份、保护摘要与两槽时钟。
-- 返回：同一屏障首次确认、当前采用或真实桶先赢。普通根结果由独立普通槽操作完成。
local maximum = 9007199254740991
local root, watch, gc = KEYS[1], KEYS[2], KEYS[3]

-- integer 业务作用：只允许精确原截止与当前观察进入跨槽保护时限。
-- 参数说明：
-- - value：有界的原持久数字或固定参数。
-- 返回：规范非负值或 nil。
local function integer(value)
    if type(value) ~= 'string' or #value > 16 or (value ~= '0' and not string.match(value, '^[1-9][0-9]*$')) then
        return nil
    end
    local number = tonumber(value)
    if number <= maximum then
        return number
    end
    return nil
end

local checking = #ARGV == 14 and ARGV[14] == 'CHECK_CREATION'
local reserving = #ARGV == 13 or checking
local deleting = #ARGV == 15 and ARGV[14] == 'JOB_DELETED'
local nativePublishing = #ARGV == 15 and ARGV[14] == 'NATIVE_CONFIRMED_TIMEOUT'
local publishing = nativePublishing or (#ARGV == 15 and ARGV[14] == 'CONFIRMED_TIMEOUT')
if not reserving and not deleting and not publishing then
    return {'RECORD'}
end
local sealIntent = deleting and ARGV[15] or ARGV[10]
if #sealIntent ~= 64 or not string.match(sealIntent, '^[0-9a-f]+$')
        or (deleting and (#ARGV[10] ~= 64 or not string.match(ARGV[10], '^[0-9a-f]+$'))) then
    return {'RECORD'}
end
local phase = deleting and 'nativeAbsentCreationDeletedAt' or 'nativeAbsentCreationTimeoutAt'
local state = deleting and 'CANCELLED' or 'FAILED'
local outcome = deleting and 'JOB_DELETED' or 'FAILED'
local reason = deleting and 'JOB_DELETED' or 'FANOUT_CREATE_TIMEOUT'
local total, cutoff, observed, drift, budget = integer(ARGV[7]), integer(ARGV[8]), integer(ARGV[11]), integer(ARGV[12]), integer(ARGV[13])
if not total or total < 1 or (total > 1024 and not checking and not nativePublishing) or #KEYS ~= 6 + total or not cutoff or cutoff <= 0 or not observed or observed < cutoff
        or not drift or not budget or budget <= 0 or budget > 30000 then
    return {'RECORD'}
end
local kind = redis.call('TYPE', root).ok
if kind ~= 'none' and kind ~= 'hash' then
    return {'RECORD'}
end
local sealed = kind == 'hash' and redis.call('HEXISTS', root, 'nativeAbsentCreationSealedAt') == 1
local oldTimeout = deleting and kind == 'hash' and redis.call('HEXISTS', root, 'nativeAbsentCreationTimeoutAt') == 1
if publishing and kind == 'none' then
    -- 已确认超时只能公布在先前保护的原键，不能凭普通结果重建消失的物理证据。
    return {'UNSETTLED'}
end
if kind == 'hash' and not sealed and not oldTimeout and redis.call('HEXISTS', root, phase) == 0 then
    if checking then
        local actual = redis.call('HGET', root, 'state')
        if (actual == 'COMMITTED' or actual == 'WAITING_CHILDREN')
                and redis.call('HGET', root, 'fanoutId') == ARGV[1] and redis.call('HGET', root, 'rootRunId') == ARGV[2]
                and redis.call('HGET', root, 'rootAttempt') == ARGV[3] and redis.call('HGET', root, 'rootJobName') == ARGV[4]
                and redis.call('HGET', root, 'rootScheduleShard') == ARGV[5] and redis.call('HGET', root, 'schedulerQualifier') == ARGV[6]
                and redis.call('HGET', root, 'shardTotal') == ARGV[7] and redis.call('HGET', root, 'snapshotId') == ARGV[9] then
            -- 桶已经提交，同一次普通尝试只能向子任务等待交接。
            return {'COMMITTED'}
        end
    end
    -- 真实桶或其它原因的原缺席保护已经赢得该坐标，当前删除或超时不能覆盖已知责任。
    return {'EXISTS'}
end
local indexes = {}
for i = 2, 6 do
    local indexType = redis.call('TYPE', KEYS[i]).ok
    if indexType ~= 'none' and indexType ~= 'zset' then
        return {'RECORD'}
    end
    -- 同一原子脚本中缺席的索引不会新增成员，共用桶内已存在的索引仍须逐项核对。
    if i >= 4 and indexType == 'zset' then
        indexes[#indexes + 1] = KEYS[i]
    end
end
if (kind == 'none' and redis.call('ZSCORE', watch, ARGV[1])) or redis.call('ZSCORE', gc, ARGV[1]) then
    return {'RECORD'}
end
-- 有界批次限制 Lua 栈与跨线程调度开销。全范围物理键和三类索引均为空才允许落下屏障。
local batch = 128
for first = 0, total - 1, batch do
    local last = math.min(first + batch - 1, total - 1)
    if redis.call('EXISTS', unpack(KEYS, 7 + first, 7 + last)) ~= 0 then
        return {'UNSETTLED'}
    end
    if #indexes > 0 then
        local members = {}
        for offset = first, last do
            members[#members + 1] = ARGV[1] .. ':' .. tostring(offset)
        end
        for _, index in ipairs(indexes) do
            local scores = redis.pcall('ZMSCORE', index, unpack(members))
            if scores.err then
                -- 兼容仅开放 ZSCORE 的后端，批量读取失败不能作为缺席证据。
                for _, member in ipairs(members) do
                    if redis.call('ZSCORE', index, member) then
                        return {'UNSETTLED'}
                    end
                end
            else
                -- 缺项与零分都不能证明所有成员缺席。
                for pos = 1, #members do
                    if scores[pos] ~= false then
                        return {'UNSETTLED'}
                    end
                end
            end
        end
    end
end
local stamp = redis.call('TIME')
local seconds, micros = tonumber(stamp[1]), tonumber(stamp[2])
if not seconds or seconds < 0 or seconds % 1 ~= 0 or seconds > math.floor(maximum / 1000)
        or not micros or micros < 0 or micros >= 1000000 or micros % 1 ~= 0 then
    return {'RECORD'}
end
local now = seconds * 1000 + math.floor(micros / 1000)
if now > maximum or observed - now > drift or now - observed > budget + drift then
    return {'RECORD'}
end
local nowText = string.format('%.0f', now)
local protectedText = nowText
if sealed then
    -- 原生看门可以留下下一次观察时刻，但无业务终态的缺席保护不能含有可供创建、执行或回填的定位字段。
    if redis.call('HSTRLEN', root, 'nativeAbsentCreationSealedAt') > 16 or redis.call('HSTRLEN', root, 'nextWatchAt') > 16
            or redis.call('HSTRLEN', root, 'state') ~= 6 or redis.call('HSTRLEN', root, 'fanoutId') ~= #ARGV[1]
            or redis.call('HSTRLEN', root, 'nativeAbsentCreationIntent') ~= 64 then
        return {'UNSETTLED'}
    end
    protectedText = redis.call('HGET', root, 'nativeAbsentCreationSealedAt')
    local protected = integer(protectedText)
    local nextWatch = redis.call('HGET', root, 'nextWatchAt')
    if redis.call('HLEN', root) ~= (nextWatch and 5 or 4) or redis.call('PTTL', root) ~= -1
            or redis.call('HGET', root, 'state') ~= 'ABSENT' or redis.call('HGET', root, 'fanoutId') ~= ARGV[1]
            or redis.call('HGET', root, 'nativeAbsentCreationIntent') ~= sealIntent
            or not protected or protected <= 0 or protected > now or cutoff - protected > drift
            or (nextWatch and not integer(nextWatch)) or (publishing and protectedText ~= ARGV[15]) then
        return {'UNSETTLED'}
    end
    if reserving then
        return {'ADOPTED', protectedText, nowText}
    end
elseif reserving and kind == 'none' then
    -- 先用无终态、无快照的持久键阻断迟到的 begin 和 commit。原生看门此时没有可回填到普通槽的失败结果。
    redis.call('HSET', root, 'fanoutId', ARGV[1], 'state', 'ABSENT',
        'nativeAbsentCreationSealedAt', nowText, 'nativeAbsentCreationIntent', sealIntent)
    return {'OK', nowText, nowText}
end
local names = {'fanoutId', 'rootRunId', 'rootAttempt', 'rootJobName', 'rootScheduleShard', 'schedulerQualifier', 'shardTotal',
    deleting and 'nativeAbsentDeletionDeadlineAt' or 'createDeadlineAt', 'nativeAbsentCreationSnapshotId', 'nativeAbsentCreationIntent'}
if kind == 'hash' and not sealed then
    for i, name in ipairs(names) do
        local expected = ARGV[i]
        if oldTimeout and i == 8 then
            name = 'createDeadlineAt'
        elseif oldTimeout and i == 10 then
            expected = sealIntent
        end
        if redis.call('HSTRLEN', root, name) ~= #expected or redis.call('HGET', root, name) ~= expected then
            return {'UNSETTLED'}
        end
    end
    local protected = integer(redis.call('HGET', root, oldTimeout and 'nativeAbsentCreationTimeoutAt' or phase))
    local reconciledText = redis.call('HGET', root, 'reconciledAt')
    local reconciled = not reconciledText and 0 or integer(reconciledText)
    if redis.call('HLEN', root) ~= (reconciledText and 16 or 15) or redis.call('HGET', root, 'state') ~= (oldTimeout and 'FAILED' or state)
            or redis.call('HGET', root, 'expireAt') ~= '9007199254740991' or redis.call('PTTL', root) ~= -1
            or redis.call('HGET', root, 'resultCode') ~= (oldTimeout and 'FAILED' or outcome)
            or redis.call('HGET', root, 'errorType') ~= (oldTimeout and 'FANOUT_CREATE_TIMEOUT' or reason)
            or not protected or protected <= 0 or protected > now or cutoff - protected > drift
            or not reconciled or reconciled > now or (reconciledText and reconciled < protected) then
        return {'UNSETTLED'}
    end
    if not oldTimeout then
        if publishing and string.format('%.0f', protected) ~= ARGV[15] then
            return {'UNSETTLED'}
        end
        return {'ADOPTED', string.format('%.0f', protected), nowText}
    end
    -- 旧超时屏障只在同一尝试仍由普通删除入口接管且尚未对账时可转换；已完成的普通记录不会再产生删除候选。
    if reconciledText then
        return {'UNSETTLED'}
    end
end
local fields = {'state', state, phase, publishing and protectedText or nowText, 'errorType', reason,
    'resultCode', outcome, 'expireAt', '9007199254740991'}
for i, name in ipairs(names) do
    fields[#fields + 1] = name
    fields[#fields + 1] = ARGV[i]
end
-- 沿用同一根键公布已确定的原因，转换期间不释放保护，也不创建实际快照或 GC 索引。
redis.call('HSET', root, unpack(fields))
if sealed then
    redis.call('HDEL', root, 'nativeAbsentCreationSealedAt', 'nextWatchAt')
elseif oldTimeout then
    redis.call('HDEL', root, 'nativeAbsentCreationTimeoutAt', 'createDeadlineAt')
end
if publishing then
    -- 普通结果的公布沿用第一次封桶时刻，后续采用同一屏障时仍以这份稳定凭据对齐。
    return {'ADOPTED', protectedText, nowText}
end
return {'OK', nowText, nowText}
