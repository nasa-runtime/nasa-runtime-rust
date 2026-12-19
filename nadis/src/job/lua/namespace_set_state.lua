-- 业务作用：设置单个调度分片的普通Run准入门禁，原子发布状态、权威时刻与操作来源。
-- KEYS[1] 命名空间控制HASH。
-- ARGV[1] ENABLED或PAUSED；ARGV[2] 已规范操作来源。
-- 返回：INVALID、CLOCK_MISMATCH或{OK, redisNow}；门禁不撤销已有attempt。

-- 定义冲突与删除不是命名空间准入状态，不能通过此入口重新解释其保护责任。
if ARGV[1] ~= 'ENABLED' and ARGV[1] ~= 'PAUSED' then
    return {'INVALID'}
end
local time = redis.call('TIME')
local now = time[1] * 1000 + math.floor(time[2] / 1000)
-- 权威时间不可精确表示时拒绝发布，避免状态和不可解释的更新时间一起生效。
if now <= 0 or now > 9007199254740991 then
    return {'CLOCK_MISMATCH'}
end
-- 暂停阻止普通Run取得新执行权，恢复只重新开放准入；三字段先一次发布再交付回执。
redis.call('HSET', KEYS[1], 'namespaceState', ARGV[1],
        'updatedAt', string.format('%.0f', now), 'updatedBy', ARGV[2])
return {'OK', string.format('%.0f', now)}
