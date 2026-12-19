-- 业务作用：在 Fanout 终态已回填普通根且保留期到期后，按有界批次删除 shard、inbox 和根记录。
-- KEYS[1] 根 HASH；KEYS[2] GC ZSET；KEYS[3] roots/watch ZSET；KEYS[4] receipts ZSET；KEYS[5] ready ZSET；KEYS[6] leases ZSET；
-- KEYS[7..n] 按“shard HASH、目标 inbox Stream”成对排列。
-- ARGV[1] fanoutId；ARGV[2] 本批数量；ARGV[3] inbox 消费组；ARGV[4] 构造 KEYS 时观察的清理游标。
-- 返回：STATE_MISMATCH、{NOT_DUE, expireAt}、NOT_RECONCILED、{OK, deletedCount, nextCursor} 或 {COMPLETED, deletedCount, cursor}。
-- 安全不变量：未对账或未到保留期的根绝不删除；旧游标零写入返回，按消费组所有权回收 inbox，最后删根与索引。

local state = redis.call('HGET', KEYS[1], 'state')
if state ~= 'SUCCEEDED' and state ~= 'PARTIAL_FAILED' and state ~= 'FAILED' and state ~= 'CANCELLED' then
    return {'STATE_MISMATCH'}
end
local time = redis.call('TIME')
local now = time[1] * 1000 + math.floor(time[2] / 1000)
local expireAt = tonumber(redis.call('HGET', KEYS[1], 'expireAt') or '0')
if expireAt > now then
    return {'NOT_DUE', tostring(expireAt)}
end
if not redis.call('HGET', KEYS[1], 'reconciledAt') then
    return {'NOT_RECONCILED'}
end
local cursor = tonumber(redis.call('HGET', KEYS[1], 'cleanupCursor') or '0')
local observedCursor = tonumber(ARGV[4])
if not observedCursor or observedCursor < 0 or observedCursor ~= math.floor(observedCursor) then
    return redis.error_reply('ERR invalid observed cleanup cursor')
end
-- 请求中的分片键对应观察游标；其它监视器已推进时不得继续删除旧键或跳过新分片。
if cursor ~= observedCursor then
    return {'OK', '0', tostring(cursor)}
end
local count = tonumber(ARGV[2])
local total = tonumber(redis.call('HGET', KEYS[1], 'shardTotal') or '0')
-- 在任何删除前确认键对数量和区间完整，避免部分清理后才发现输入不匹配。
if not count or count < 0 or count ~= math.floor(count)
    or not total or total < cursor or count > total - cursor
    or #KEYS ~= 6 + count * 2 or (count == 0 and cursor < total) then
    return redis.error_reply('ERR invalid cleanup range')
end
-- 业务作用：按本批原 inbox 识别自有组与共享组，外组继续持有正文与待确认项。
-- 参数说明：
-- - inbox：已确认类型为 Stream 的目标键。
-- 返回：自有组和共享状态；无法确认组集合时返回 nil，整批保留原状。
local function inboxGroups(inbox)
    local groups = redis.call('XINFO', 'GROUPS', inbox)
    if type(groups) ~= 'table' or #groups > 1024 then
        return nil
    end
    local owned, shared = false, false
    for _, row in ipairs(groups) do
        local name
        for i = 1, #row, 2 do
            if row[i] == 'name' then
                name = row[i + 1]
            end
        end
        if type(name) ~= 'string' then
            return nil
        end
        if name == ARGV[3] then
            owned = true
        else
            shared = true
        end
    end
    return {owned = owned, shared = shared}
end

-- 全页先收集 Stream 所有权，后续即使同一 inbox 跨多个分片，也只按同一份组证据裁决。
local releases, groupsByInbox = {}, {}
for index = 1, count do
    local shardKey = KEYS[6 + (index - 1) * 2 + 1]
    local inboxKey = KEYS[6 + (index - 1) * 2 + 2]
    local messageId = redis.call('HGET', shardKey, 'inboxMessageId')
    if messageId and messageId ~= '' then
        local kind = redis.call('TYPE', inboxKey).ok
        if kind ~= 'none' and kind ~= 'stream' then
            return redis.error_reply('ERR invalid cleanup inbox type')
        end
        if kind == 'stream' then
            if not string.match(messageId, '^%d+%-%d+$') then
                return redis.error_reply('ERR invalid cleanup message id')
            end
            local messages = redis.call('XRANGE', inboxKey, messageId, messageId, 'COUNT', 1)
            if #messages == 1 then
                local groups = groupsByInbox[inboxKey] or inboxGroups(inboxKey)
                if not groups then
                    return redis.error_reply('ERR invalid cleanup consumer groups')
                end
                groupsByInbox[inboxKey] = groups
                releases[index] = {inbox = inboxKey, id = messageId, groups = groups}
            end
        end
    end
end
for index = 1, count do
    local release = releases[index]
    if release then
        -- 只能撤销运行时自有组的待确认项。共享 Stream 仍承担外组的投递责任。
        if release.groups.owned then
            redis.call('XACK', release.inbox, ARGV[3], release.id)
        end
        if not release.groups.shared then
            redis.call('XDEL', release.inbox, release.id)
        end
    end
    local member = ARGV[1] .. ':' .. (cursor + index - 1)
    redis.call('ZREM', KEYS[4], member)
    redis.call('ZREM', KEYS[5], member)
    redis.call('ZREM', KEYS[6], member)
    redis.call('DEL', KEYS[6 + (index - 1) * 2 + 1])
end
for inbox, groups in pairs(groupsByInbox) do
    if groups.owned and not groups.shared and redis.call('XLEN', inbox) == 0 then
        -- 保留仍含旧待确认项的 Stream，避免重建时丢失确认责任及原组的序号空间。
        local pending = redis.call('XPENDING', inbox, ARGV[3], '-', '+', 1)
        if #pending == 0 then
            redis.call('DEL', inbox)
        end
    end
end
local nextCursor = cursor + count
if nextCursor < total then
    redis.call('HSET', KEYS[1], 'cleanupCursor', nextCursor)
    return {'OK', tostring(count), tostring(nextCursor)}
end
-- 普通根已持久收敛且所有 shard 证据已删除，此时才可删 Fanout 根。
redis.call('DEL', KEYS[1])
redis.call('ZREM', KEYS[2], ARGV[1])
redis.call('ZREM', KEYS[3], ARGV[1])
return {'COMPLETED', tostring(count), tostring(nextCursor)}
