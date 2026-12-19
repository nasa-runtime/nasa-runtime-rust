-- 仅完整匹配基础调用的键和参数布局时使用基础合同，扩展请求始终复验所携带的权威材料。
if not (#KEYS >= 3 and (#ARGV == 5 or #ARGV == 6 or #ARGV == 7)) then
    -- 业务作用：按完整进程身份、连续修订和冻结载荷续期已确认成员，重放只确认原窗口而不重新开放保护态。
    -- KEYS沿原live、executor、nodeEvidence及已确认Worker成员；ARGV原七项后为node、startup、application、Worker集合摘要、capacity及各Worker名。
    -- 受控恢复在Worker之后增加RECOVER_ACTIVE标记；普通心跳不能凭ACTIVE状态解除DRAINING。
    -- 返回NOT_FOUND、STALE_AUTHORITY/currentRevision、固定拒绝，或原四项OK/RedisNow/expireAt/revision；私有恢复额外交付实际发布状态，运行时错误不回滚。
    local maximum = 9007199254740991

    -- positive业务作用：限制当前权威数字为共同精确正整数，避免修订或截止在解析后漂移。
    -- 参数说明：text为有界规范存储数字。
    -- 返回：正精确整数；缺席、非规范或越界时nil。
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

    -- score业务作用：接受两类后端的原生整数或数字文本，同时拒绝超出共同域和非整数的索引证据。
    -- 参数说明：value为ZSCORE的原始Lua值。
    -- 返回：正精确整数；缺席或非法时nil。
    local function score(value)
        local number = tonumber(value)
        if not number or number <= 0 or number > maximum or number % 1 ~= 0 then
            return nil
        end
        return number
    end

    local ordinaryArgumentCount = 12 + #KEYS - 3
    local recovery = #ARGV == ordinaryArgumentCount + 1 and ARGV[ordinaryArgumentCount + 1] == 'RECOVER_ACTIVE'
    if #KEYS < 3 or #KEYS > 259 or (#ARGV ~= ordinaryArgumentCount and not recovery) then
        return {'REPLAY_MISMATCH'}
    end
    if recovery and (ARGV[2] ~= 'ACTIVE' or ARGV[5] ~= 'true') then
        return {'REPLAY_MISMATCH'}
    end
    local types = {
        [1] = 'zset',
        [2] = 'hash',
        [3] = 'hash'
    }
    for index = 4, #KEYS do
        types[index] = 'zset'
    end
    -- 首次续期前完整检查类型，能力和证据存储异常不能在部分发布后才被发现。
    for index, allowed in pairs(types) do
        local current = redis.call('TYPE', KEYS[index]).ok
        if current ~= 'none' and current ~= allowed then
            return {'STORAGE_MISMATCH'}
        end
    end
    local time = redis.call('TIME')
    local now = time[1] * 1000 + math.floor(time[2] / 1000)
    local expiry = positive(ARGV[3])
    if now <= 0 or now > maximum or now % 1 ~= 0 or not expiry then
        return {'CLOCK_MISMATCH'}
    end
    if redis.call('EXISTS', KEYS[2]) == 0 then
        return {'NOT_FOUND'}
    end
    -- 相同键名不证明本进程仍持有权威，四项完整身份必须在任何重放和写入前成立。
    local identities = {
        {'executorId', ARGV[1]},
        {'nodeIdentity', ARGV[8]},
        {'startupId', ARGV[9]},
        {'applicationName', ARGV[10]}
    }
    for _, field in ipairs(identities) do
        if redis.call('HSTRLEN', KEYS[2], field[1]) ~= #field[2] or redis.call('HGET', KEYS[2], field[1]) ~= field[2] then
            return {'STALE_EXECUTOR'}
        end
    end
    if redis.call('HSTRLEN', KEYS[2], 'expireAt') > 16 or redis.call('HSTRLEN', KEYS[2], 'heartbeatAt') > 16 then
        return {'CLOCK_MISMATCH'}
    end
    local currentExpire = positive(redis.call('HGET', KEYS[2], 'expireAt'))
    local heartbeatAt = positive(redis.call('HGET', KEYS[2], 'heartbeatAt'))
    if not currentExpire or not heartbeatAt or heartbeatAt > now or currentExpire - heartbeatAt ~= expiry then
        return {'CLOCK_MISMATCH'}
    end
    -- 已过期的旧记录不能被同请求重放复活，即使它仍留在主HASH中。
    if currentExpire <= now then
        return {'NOT_FOUND'}
    end
    if redis.call('HSTRLEN', KEYS[2], 'heartbeatRevision') > 16 then
        return {'REVISION_MISMATCH'}
    end
    local currentRevision = positive(redis.call('HGET', KEYS[2], 'heartbeatRevision'))
    local expectedRevision = positive(ARGV[7])
    if not currentRevision or not expectedRevision or expectedRevision >= maximum then
        return {'REVISION_MISMATCH'}
    end
    if redis.call('HSTRLEN', KEYS[2], 'capacity') ~= #ARGV[12] or redis.call('HGET', KEYS[2], 'capacity') ~= ARGV[12] then
        return {'STORAGE_MISMATCH'}
    end
    if redis.call('HSTRLEN', KEYS[2], 'state') > 14 then
        return {'STATE_MISMATCH'}
    end
    local currentState = redis.call('HGET', KEYS[2], 'state')
    if currentState ~= 'ACTIVE' and currentState ~= 'DRAINING' and currentState ~= 'FANOUT_UNREADY' then
        return {'STATE_MISMATCH'}
    end
    -- 排干没有新的订阅与准入证据时不得被普通续期重新开放。
    if currentState == 'DRAINING' and ARGV[2] == 'ACTIVE' and not recovery then
        return {'STATE_MISMATCH'}
    end
    local liveScore = score(redis.call('ZSCORE', KEYS[1], ARGV[1]))
    if not liveScore or liveScore <= now or liveScore > currentExpire then
        return {'STORAGE_MISMATCH'}
    end
    local memberScores = {}
    for index = 4, #KEYS do
        local worker = ARGV[13 + index - 4]
        -- 心跳只延续已登记且仍存活的能力，不因盲目ZADD使被撤销或已经过期的成员重新进入快照。
        if redis.call('HSTRLEN', KEYS[2], 'capability:' .. worker) ~= 1 or redis.call('HGET', KEYS[2], 'capability:' .. worker) ~= '1' then
            return {'CAPABILITY_MISMATCH'}
        end
        local member = score(redis.call('ZSCORE', KEYS[index], ARGV[1]))
        if not member or member <= now or member > currentExpire then
            return {'CAPABILITY_MISMATCH'}
        end
        memberScores[index] = member
    end
    if redis.call('HSTRLEN', KEYS[2], 'heartbeatRequestRecovery') > 5 then
        return {'REPLAY_MISMATCH'}
    end
    local previousRecovery = redis.call('HGET', KEYS[2], 'heartbeatRequestRecovery')
    if previousRecovery and previousRecovery ~= 'true' and previousRecovery ~= 'false' then
        return {'REPLAY_MISMATCH'}
    end
    local replay = redis.call('HSTRLEN', KEYS[2], 'heartbeatRequestId') == #ARGV[6] and redis.call('HGET', KEYS[2], 'heartbeatRequestId') == ARGV[6]
    if replay then
        -- 同一标识不能在普通续期与解除排干之间改换含义，缺席标记仅兼容既有普通请求。
        if (previousRecovery == 'true') ~= recovery then
            return {'REPLAY_MISMATCH'}
        end
        local fields = {
            {'heartbeatRequestState', ARGV[2]},
            {'heartbeatRequestInflight', ARGV[4]},
            {'heartbeatRequestExpectedRevision', ARGV[7]},
            {'heartbeatRequestExpireMillis', ARGV[3]},
            {'heartbeatRequestWorkersDigest', ARGV[11]}
        }
        -- 请求标识相同不足以确认新状态；必须是同一完整载荷且恰好推进一次修订。
        for _, field in ipairs(fields) do
            if redis.call('HSTRLEN', KEYS[2], field[1]) ~= #field[2] or redis.call('HGET', KEYS[2], field[1]) ~= field[2] then
                return {'REPLAY_MISMATCH'}
            end
        end
        if currentRevision ~= expectedRevision + 1 then
            if currentRevision == expectedRevision then
                return {'REPLAY_MISMATCH'}
            end
            return {'STALE_AUTHORITY', string.format('%.0f', currentRevision)}
        end
        -- 前次脚本可能在主记录更新后失败，索引未完整发布不能被同ID重放伪装成成功续期。
        if liveScore ~= currentExpire then
            return {'STORAGE_MISMATCH'}
        end
        for index = 4, #KEYS do
            if memberScores[index] ~= currentExpire then
                return {'CAPABILITY_MISMATCH'}
            end
        end
        if recovery then
            return {'OK', string.format('%.0f', now), string.format('%.0f', currentExpire), string.format('%.0f', currentRevision), currentState}
        end
        return {'OK', string.format('%.0f', now), string.format('%.0f', currentExpire), string.format('%.0f', currentRevision)}
    end
    if currentRevision ~= expectedRevision then
        return {'STALE_AUTHORITY', string.format('%.0f', currentRevision)}
    end
    -- 只有新的续期才要求完整新窗口可表示；重放只确认仍有效的原截止，不延长它。
    if expiry > maximum - now then
        return {'CLOCK_MISMATCH'}
    end
    local unreadyUntil = nil
    if currentState == 'FANOUT_UNREADY' then
        if redis.call('HSTRLEN', KEYS[2], 'fanoutUnreadyUntil') > 16 then
            return {'STATE_MISMATCH'}
        end
        unreadyUntil = positive(redis.call('HGET', KEYS[2], 'fanoutUnreadyUntil'))
        if not unreadyUntil then
            return {'STATE_MISMATCH'}
        end
    end
    local requestedState, requestedReady = ARGV[2], ARGV[5]
    -- 冷却期内保留保护态；只有新的逻辑请求在服务端时间越过截止后才清除证据并发布请求状态。
    if unreadyUntil and unreadyUntil > now then
        requestedState, requestedReady = 'FANOUT_UNREADY', 'false'
    end
    local nowText = string.format('%.0f', now)
    local expireText = string.format('%.0f', now + expiry)
    local revision = redis.call('HINCRBY', KEYS[2], 'heartbeatRevision', 1)
    if unreadyUntil and unreadyUntil <= now then
        redis.call('DEL', KEYS[3])
        redis.call('HDEL', KEYS[2], 'fanoutUnreadyUntil')
    end
    -- 先固定主记录与整份去重载荷，再发布存活及能力索引；后序失败由重放完整性门禁拒绝，不能假称回滚。
    redis.call('HSET', KEYS[2],
        'heartbeatAt', nowText, 'expireAt', expireText,
        'state', requestedState, 'inflight', ARGV[4], 'fanoutReady', requestedReady,
        'heartbeatRequestId', ARGV[6], 'heartbeatRequestState', ARGV[2],
        'heartbeatRequestInflight', ARGV[4], 'heartbeatRequestExpectedRevision', ARGV[7],
        'heartbeatRequestExpireMillis', ARGV[3], 'heartbeatRequestWorkersDigest', ARGV[11])
    -- 只为真实恢复历史记录额外意图；后续普通请求同步压低该标记，避免旧恢复许可进入新请求的重放证据。
    if recovery or previousRecovery then
        redis.call('HSET', KEYS[2], 'heartbeatRequestRecovery', recovery and 'true' or 'false')
    end
    redis.call('ZADD', KEYS[1], expireText, ARGV[1])
    for index = 4, #KEYS do
        redis.call('ZADD', KEYS[index], expireText, ARGV[1])
    end
    -- 续期成功不等于保护态已经解除；恢复调用必须取得同次脚本实际发布的状态后才能开放本地资格。
    if recovery then
        return {'OK', nowText, expireText, string.format('%.0f', revision), requestedState}
    end
    return {'OK', nowText, expireText, string.format('%.0f', revision)}
else
    -- 业务作用：续期执行器及其全部 Worker 能力，并发布当前容量和 Fanout 就绪状态。
    -- KEYS[1] 执行器存活 ZSET；KEYS[2] 执行器 HASH；KEYS[3] 节点失联证据 HASH；KEYS[4..n] Worker 能力 ZSET。
    -- ARGV[1] executorId；ARGV[2] 请求状态；ARGV[3] 失效时长毫秒；ARGV[4] inflight；ARGV[5] 请求的 fanoutReady；
    -- ARGV[6] 可选逻辑请求 ID；ARGV[7] 可选的已确认 heartbeatRevision。
    -- 返回：NOT_FOUND、{STALE_AUTHORITY, currentRevision}，或 {OK, redisNow, expireAt, heartbeatRevision}。
    -- 安全不变量：已过期但尚未 GC 的记录不能重新续租；同一逻辑请求只推进一次 revision；
    -- FANOUT_UNREADY 在冷却截止前不能被普通心跳覆盖，避免已被多个根证实失联的节点立即重新进入快照。

    local time = redis.call('TIME')
    local now = time[1] * 1000 + math.floor(time[2] / 1000)
    if redis.call('EXISTS', KEYS[2]) == 0 then return {'NOT_FOUND'} end
    local currentExpireAt = tonumber(redis.call('HGET', KEYS[2], 'expireAt') or '0')
    if currentExpireAt <= now then return {'NOT_FOUND'} end
    local currentRevision = tonumber(redis.call('HGET', KEYS[2], 'heartbeatRevision') or '0')
    local requestId = ARGV[6] or ''
    if requestId ~= '' and redis.call('HGET', KEYS[2], 'heartbeatRequestId') == requestId then
        return {'OK', tostring(now), tostring(currentExpireAt), tostring(currentRevision)}
    end
    if ARGV[7] and ARGV[7] ~= '' and currentRevision ~= tonumber(ARGV[7]) then
        return {'STALE_AUTHORITY', tostring(currentRevision)}
    end
    local expireAt = now + tonumber(ARGV[3])
    local revision = redis.call('HINCRBY', KEYS[2], 'heartbeatRevision', 1)
    local requestedState = ARGV[2]
    local requestedReady = ARGV[5]
    if redis.call('HGET', KEYS[2], 'state') == 'FANOUT_UNREADY' then
        -- 冷却期内保持保护态；只有服务端时间越过截止点才清除证据。
        local unreadyUntil = tonumber(redis.call('HGET', KEYS[2], 'fanoutUnreadyUntil') or '0')
        if unreadyUntil > now then
            requestedState = 'FANOUT_UNREADY'
            requestedReady = 'false'
        else
            redis.call('DEL', KEYS[3])
            redis.call('HDEL', KEYS[2], 'fanoutUnreadyUntil')
        end
    end
    redis.call('HSET', KEYS[2], 'heartbeatAt', now, 'expireAt', expireAt,
            'state', requestedState, 'inflight', ARGV[4], 'fanoutReady', requestedReady)
    if requestId ~= '' then redis.call('HSET', KEYS[2], 'heartbeatRequestId', requestId) end
    redis.call('ZADD', KEYS[1], expireAt, ARGV[1])
    for index = 4, #KEYS do redis.call('ZADD', KEYS[index], expireAt, ARGV[1]) end
    return {'OK', tostring(now), tostring(expireAt), tostring(revision)}
end
