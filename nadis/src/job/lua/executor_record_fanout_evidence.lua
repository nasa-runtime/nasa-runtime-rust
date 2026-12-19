-- 仅完整匹配基础调用的键和参数布局时使用基础合同，扩展请求始终复验所携带的权威材料。
if not (#KEYS == 2 and #ARGV == 8) then
    -- 业务作用：累计同一节点当前启动的不同 Fanout 根不可用证据，达到阈值后关闭新的 Fanout 接纳。
    -- KEYS 前两项为存活索引和稳定节点证据，追加原启动记录及原 Worker 的能力索引。
    -- ARGV 前八项为原证据合同，追加原执行器复合身份和能力候选上限。
    -- 返回：原确定陈旧、RECORDED 或 MARKED_UNREADY；损坏来源、时钟或存储在首写前拒绝。
    if #KEYS ~= 4 or #ARGV ~= 10 then
        return {'LIMIT'}
    end
    local maximum = 9007199254740991

    -- positive 业务作用：仅使用规范正整数参与心跳版本、阈值和共享时钟判断。
    -- 参数说明：
    -- - text：从协议或有界存储字段读取的十进制记录。
    -- 返回：共同精确整数，缺席、零值及非规范记录返回 nil。
    local function positive(text)
        if type(text) ~= 'string' or #text == 0 or #text > 16 or not string.match(text, '^[1-9][0-9]*$') then
            return nil
        end
        local value = tonumber(text)
        if not value or value > maximum or string.format('%.0f', value) ~= text then
            return nil
        end
        return value
    end

    local damaged = false

    -- field 业务作用：限制登记控制读取大小，损坏的旧记录不能被解释为当前状态。
    -- 参数说明：
    -- - key：已确认类型的执行器或证据 HASH。
    -- - name：待复验的控制字段。
    -- - limit：协议允许的最大字节数。
    -- 返回：原字段文本或缺席，超量先记录拒绝原因，不读取过量值。
    local function field(key, name, limit)
        if redis.call('HSTRLEN', key, name) > limit then
            damaged = true
            return nil
        end
        return redis.call('HGET', key, name) or nil
    end

    local executors, evidence, actor, capability = unpack(KEYS)
    local node, startup, fanoutID, id = ARGV[1], ARGV[2], ARGV[4], ARGV[9]
    local expectedRevision, threshold = positive(ARGV[3]), positive(ARGV[5])
    local duration, retention, limit = positive(ARGV[6]), positive(ARGV[7]), positive(ARGV[10])
    if #node > 257 or not string.match(node, '^[A-Za-z0-9][A-Za-z0-9._-]*:[A-Za-z0-9][A-Za-z0-9._-]*$')
            or #startup > 128 or not string.match(startup, '^[A-Za-z0-9][A-Za-z0-9._-]*$')
            or id ~= node .. ':' .. startup or actor ~= ARGV[8] .. 'executor:' .. id
            or evidence ~= ARGV[8] .. 'fanout-evidence:' .. node or executors ~= ARGV[8] .. 'executors'
            or #fanoutID ~= 32 or not string.match(fanoutID, '^[0-9a-f]+$')
            or not expectedRevision or not threshold or threshold < 2 or threshold > 2147483647
            or not duration or not retention or not limit or limit > 1024 then
        return {'LIMIT'}
    end
    for index, kind in ipairs({'zset', 'hash', 'hash', 'zset'}) do
        local actual = redis.call('TYPE', KEYS[index]).ok
        if actual ~= kind and actual ~= 'none' then
            return {'STORAGE_MISMATCH'}
        end
    end
    local stamp = redis.call('TIME')
    local seconds, micros = tonumber(stamp[1]), tonumber(stamp[2])
    if not seconds or seconds < 0 or seconds % 1 ~= 0 or seconds > math.floor(maximum / 1000)
            or not micros or micros < 0 or micros >= 1000000 or micros % 1 ~= 0 then
        return {'CLOCK_MISMATCH'}
    end
    local now = seconds * 1000 + math.floor(micros / 1000)
    if now <= 0 or now > maximum - math.max(duration, retention) then
        return {'CLOCK_MISMATCH'}
    end
    local nowText = string.format('%.0f', now)
    local siblings = redis.call('ZRANGEBYSCORE', capability, '(' .. nowText, '+inf', 'LIMIT', 0, limit + 1)
    if #siblings > limit then
        return {'LIMIT'}
    end
    -- 在同一登记槽内识别已接替该稳定节点的启动；旧进程仍有残留索引也不能把证据写给新的启动。
    local nodePrefix = node .. ':'
    for _, candidate in ipairs(siblings) do
        if candidate ~= id and string.sub(candidate, 1, #nodePrefix) == nodePrefix then
            local deadline = tonumber(redis.call('ZSCORE', executors, candidate))
            if deadline and deadline > now then
                return {'STALE_STARTUP'}
            end
        end
    end
    local live = tonumber(redis.call('ZSCORE', executors, id))
    if not live or live <= now then
        return {'NOT_ACTIVE'}
    end
    local actualStartup = field(actor, 'startupId', 128)
    if damaged then
        return {'STORAGE_MISMATCH'}
    end
    if actualStartup and actualStartup ~= startup then
        return {'STALE_STARTUP'}
    end
    local revision = positive(field(actor, 'heartbeatRevision', 16))
    local heartbeat = positive(field(actor, 'heartbeatAt', 16))
    local expire = positive(field(actor, 'expireAt', 16))
    local state = field(actor, 'state', 16)
    local ready = field(actor, 'fanoutReady', 5)
    if not actualStartup or field(actor, 'nodeIdentity', #node) ~= node or field(actor, 'executorId', #id) ~= id
            or not revision or not heartbeat or heartbeat > now or expire ~= live or expire <= heartbeat or damaged then
        return {'STORAGE_MISMATCH'}
    end
    -- 旧观察或无真实持久来源的越前修订都不能影响当前启动的就绪状态。
    if revision ~= expectedRevision then
        return {'STALE_HEARTBEAT'}
    end
    if state ~= 'ACTIVE' and state ~= 'FANOUT_UNREADY' then
        return {'NOT_ACTIVE'}
    end
    if (state == 'ACTIVE' and ready ~= 'true') or (state == 'FANOUT_UNREADY'
            and (ready ~= 'false' or not positive(field(actor, 'fanoutUnreadyUntil', 16)))) then
        return {'STORAGE_MISMATCH'}
    end
    local prior = field(evidence, fanoutID, 16)
    if damaged or (prior and ((positive(prior) or maximum) > now)) then
        return {'STORAGE_MISMATCH'}
    end

    -- 重复归因延续同一根的原证据和保留期，跨根阈值只由不同 FanoutID 推进。
    redis.call('HSETNX', evidence, fanoutID, nowText)
    redis.call('PEXPIRE', evidence, ARGV[7])
    local count = redis.call('HLEN', evidence)
    if count < threshold then
        return {'RECORDED', string.format('%.0f', count)}
    end
    local untilText = string.format('%.0f', now + duration)
    -- 只在当前修订和不同根数都确认后关闭 Fanout 接纳，既有存活及租约索引保持原权威。
    redis.call('HSET', actor, 'state', 'FANOUT_UNREADY', 'fanoutReady', 'false', 'fanoutUnreadyUntil', untilText)
    return {'MARKED_UNREADY', string.format('%.0f', count), untilText}
else
    -- 业务作用：累积不同 Fanout 根对同一节点启动代次的失联证据，达到门槛后暂停其 Fanout 能力。
    -- KEYS[1] 执行器存活 ZSET；KEYS[2] 稳定节点的失联证据 HASH。
    -- ARGV[1] nodeIdentity；ARGV[2] 快照中的 startupId；ARGV[3] 快照中的 heartbeatRevision；ARGV[4] fanoutId；
    -- ARGV[5] 证据门槛；ARGV[6] 节点不就绪时长毫秒；ARGV[7] 证据保留期毫秒；ARGV[8] registry 键前缀。
    -- 返回：STALE_STARTUP、STALE_HEARTBEAT、NOT_ACTIVE、{RECORDED, count} 或 {MARKED_UNREADY, count, until}。
    -- 安全不变量：启动代次或心跳修订号已变化时拒绝旧证据；同一 fanoutId 只计一次。

    local time = redis.call('TIME')
    local now = time[1] * 1000 + math.floor(time[2] / 1000)
    local candidates = redis.call('ZRANGEBYSCORE', KEYS[1], now, '+inf')
    local matchedKey = nil
    for _, executorId in ipairs(candidates) do
        local executorKey = ARGV[8] .. 'executor:' .. executorId
        if redis.call('HGET', executorKey, 'nodeIdentity') == ARGV[1] then
            if redis.call('HGET', executorKey, 'startupId') ~= ARGV[2] then return {'STALE_STARTUP'} end
            if tonumber(redis.call('HGET', executorKey, 'heartbeatRevision') or '0') > tonumber(ARGV[3]) then
                return {'STALE_HEARTBEAT'}
            end
            matchedKey = executorKey
            break
        end
    end
    if not matchedKey then return {'NOT_ACTIVE'} end
    -- HSETNX 使同一根的重试不会放大失联证据。
    redis.call('HSETNX', KEYS[2], ARGV[4], now)
    redis.call('PEXPIRE', KEYS[2], ARGV[7])
    local evidenceCount = redis.call('HLEN', KEYS[2])
    if evidenceCount < tonumber(ARGV[5]) then return {'RECORDED', tostring(evidenceCount)} end
    local unreadyUntil = now + tonumber(ARGV[6])
    redis.call('HSET', matchedKey, 'state', 'FANOUT_UNREADY', 'fanoutReady', 'false',
            'fanoutUnreadyUntil', unreadyUntil)
    return {'MARKED_UNREADY', tostring(evidenceCount), tostring(unreadyUntil)}
end
