
-- KEYS[1]=分区锁 KEYS[2]=源 Stream KEYS[3]=quarantine KEYS[4]=marker KEYS[5]=parked 索引 KEYS[6]=fence
-- ARGV[1]=holder ARGV[2]=group ARGV[3]=park_id ARGV[4]=墙钟ms ARGV[5]=条数 n
-- ARGV[6]=启用 fence ARGV[7]=round ARGV[8]=nonce ARGV[9]=分区 ARGV[10]=counter
-- ARGV[11..] 为 id,payload 对；所有权威和版本检查先于恢复数据写入与源消息确认。

-- ① 写前 TYPE 预检(none 容忍;非预期类型即拒,绝不进入写阶段)
local function type_bad(key, want)
    local t = redis.call('TYPE', key)['ok']
    return t ~= 'none' and t ~= want
end
if type_bad(KEYS[1], 'hash')   then return 'PRECHECK_LOCK_TYPE' end
if type_bad(KEYS[2], 'stream') then return 'PRECHECK_STREAM_TYPE' end
if type_bad(KEYS[3], 'hash')   then return 'PRECHECK_QUARANTINE_TYPE' end
if type_bad(KEYS[4], 'hash')   then return 'PRECHECK_MARKER_TYPE' end
if type_bad(KEYS[5], 'string') then return 'PRECHECK_INDEX_TYPE' end
if ARGV[6] == '1' and type_bad(KEYS[6], 'hash') then
    return 'PRECHECK_FENCE_TYPE'
end

-- ② holder 校验(类型已确认是 hash,hexists 安全)
if redis.call('hexists', KEYS[1], ARGV[1]) == 0 then
    return 'NOT_HOLDER'
end
-- holder 仍在锁中不代表原分区任期仍有效；ACK 必须与来源捕获的 fence 一起校验。
if ARGV[6] == '1' then
    if redis.call('HGET', KEYS[6], 'state') ~= 'Ready' then
        return 'FENCE_NOT_READY'
    end
    if redis.call('HGET', KEYS[6], 'round') ~= ARGV[7] then
        return 'ROUND_MISMATCH'
    end
    if redis.call('HGET', KEYS[6], 'nonce') ~= ARGV[8] then
        return 'NONCE_MISMATCH'
    end
    if redis.call('HGET', KEYS[6], 'c:' .. ARGV[9]) ~= ARGV[10] then
        return 'STALE_STAMP'
    end
end

-- ③ marker 状态预检:幂等重入(同 park_id)直接成功;在途的异 park_id 处置拒绝覆盖
local mstate = redis.call('HGET', KEYS[4], 'state')
local mpark  = redis.call('HGET', KEYS[4], 'park_id')
if mstate == 'Parked' and mpark == ARGV[3] then
    return 1
end
if mstate ~= false and mstate ~= 'Resumed' and mstate ~= 'Dropped' and mstate ~= 'Dlqed' then
    return 'PRECHECK_MARKER_STATE:' .. tostring(mstate)
end
if mstate == false and redis.call('EXISTS', KEYS[4]) ~= 0 then
    return 'PRECHECK_MARKER_STATE_MISSING'
end

-- 版本必须在 ACK 前证明可递增；十进制字符串运算避免 Lua 浮点舍入和非法值降为零。
local next_ver = '1'
if mstate then
    local previous = redis.call('HGET', KEYS[4], 'version') or '0'
    if not string.match(previous, '^%d+$')
        or (#previous > 1 and string.sub(previous, 1, 1) == '0')
        or #previous > 19
        or (#previous == 19 and previous >= '9223372036854775807') then
        return 'PRECHECK_VERSION'
    end
    local digits = {}
    local carry = 1
    for i = #previous, 1, -1 do
        local digit = string.byte(previous, i) - 48 + carry
        if digit == 10 then
            digits[i] = '0'
            carry = 1
        else
            digits[i] = string.char(48 + digit)
            carry = 0
        end
    end
    next_ver = table.concat(digits)
    if carry == 1 then
        next_ver = '1' .. next_ver
    end
end

-- ④ 目标 ID 仍在本组 PEL(读;不在 = 状态已变,拒绝)
local n = tonumber(ARGV[5])
for i = 0, n - 1 do
    local id = ARGV[11 + i * 2]
    local pend = redis.call('XPENDING', KEYS[2], ARGV[2], id, id, 1)
    if #pend == 0 then
        return 'NOT_IN_PEL:' .. id
    end
end

-- ⑤ 转存(先于 ACK:源被确认前 payload 必有副本;同 key 重入 = 幂等覆盖)
for i = 0, n - 1 do
    redis.call('HSET', KEYS[3], tostring(i), ARGV[12 + i * 2])
    redis.call('HSET', KEYS[3], 'id:' .. tostring(i), ARGV[11 + i * 2])
end
redis.call('HSET', KEYS[3], 'n', ARGV[5])
-- ⑥ ACK 源(消息出 PEL;源 stream 此后可被 trim,payload 已安全)
for i = 0, n - 1 do
    redis.call('XACK', KEYS[2], ARGV[2], ARGV[11 + i * 2])
end
-- 新批次不能继承终态的预约、操作字段或 TTL；版本已在写前按原值计算，跨批次继续递增。
if mstate then
    redis.call('DEL', KEYS[4])
end
redis.call('HSET', KEYS[4], 'state', 'Parked', 'park_id', ARGV[3], 'n', ARGV[5], 'parked_at', ARGV[4], 'version', next_ver)
redis.call('SET', KEYS[5], ARGV[3])
return 1
