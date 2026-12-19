
-- 输入不可表示为协议数字时不得创建任何持久状态。
if #ARGV ~= 2 then
    return 'INVALID_INPUT'
end
for _, value in ipairs({ARGV[1], ARGV[2]}) do
    if string.match(value, '^%d+$') == nil then
        return 'INVALID_INPUT'
    end
    local normalized = string.gsub(value, '^0+', '')
    if string.len(normalized) > 20 or
        (string.len(normalized) == 20 and normalized > '18446744073709551615') then
        return 'INVALID_INPUT'
    end
end
if string.sub(ARGV[1], 1, 1) == '0' then
    return 'INVALID_INPUT'
end
if redis.call('EXISTS', KEYS[1]) == 0 then
    redis.call('HSET', KEYS[1], 'state', 'Initializing', 'round', ARGV[1], 'epoch', ARGV[2])
    return 'OK'
end
local state = redis.call('HGET', KEYS[1], 'state')
local round = redis.call('HGET', KEYS[1], 'round')
local epoch = redis.call('HGET', KEYS[1], 'epoch')
local nonce = redis.call('HGET', KEYS[1], 'nonce')
-- 存在 HASH 却缺身份不能解释为新组，否则会掩盖既有任期或改变恢复依据。
if state ~= 'Initializing' and state ~= 'Ready' then
    return 'CORRUPT'
end
for _, value in ipairs({round, epoch}) do
    if value == false or string.match(value, '^%d+$') == nil then
        return 'CORRUPT'
    end
    local normalized = string.gsub(value, '^0+', '')
    if string.len(normalized) > 20 or
        (string.len(normalized) == 20 and normalized > '18446744073709551615') then
        return 'CORRUPT'
    end
end
if string.sub(round, 1, 1) == '0' or
    (state == 'Ready' and (nonce == false or nonce == '')) or
    (state == 'Initializing' and nonce ~= false and nonce ~= '') then
    return 'CORRUPT'
end
-- 先按位数再按字典序比较，不能把相邻大整数折叠成同一轮次。
local input = ARGV[1]
if string.len(round) > string.len(input) or
    (string.len(round) == string.len(input) and round > input) then
    return 'REJECT_OLD_OWNER'
end
if state == 'Ready' then
    if round == input then
        return 'OK'
    end
    return 'REJECT_READY'
end
-- 未就绪却已有任期表示状态不一致；即使同轮重入也不能继续激活或清空计数。
for _, key in ipairs(redis.call('HKEYS', KEYS[1])) do
    if string.sub(key, 1, 2) == 'c:' then
        return 'REJECT_HAS_COUNTERS'
    end
end
if round == input then
    return 'OK'
end
-- 仅未发出任期的旧 Initializing 可以重建，已就绪凭据不会经过这条路径。
redis.call('DEL', KEYS[1])
redis.call('HSET', KEYS[1], 'state', 'Initializing', 'round', ARGV[1], 'epoch', ARGV[2])
return 'OK'
