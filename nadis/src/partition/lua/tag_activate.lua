
-- 激活身份必须完整，错误参数不得写成可获取任期的 Ready 状态。
if #ARGV ~= 2 or ARGV[2] == '' or string.match(ARGV[1], '^%d+$') == nil or
    string.sub(ARGV[1], 1, 1) == '0' or string.len(ARGV[1]) > 20 or
    (string.len(ARGV[1]) == 20 and ARGV[1] > '18446744073709551615') then
    return 'INVALID_INPUT'
end
local state = redis.call('HGET', KEYS[1], 'state')
local round = redis.call('HGET', KEYS[1], 'round')
local epoch = redis.call('HGET', KEYS[1], 'epoch')
local nonce = redis.call('HGET', KEYS[1], 'nonce')
-- 不能利用激活覆盖残缺元数据，否则后续 owner 无法判断既有凭据的归属。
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
if round ~= ARGV[1] then
    return 'ROUND_MISMATCH'
end
-- 已发布的 nonce 不可替换；迟到初始化者只能沿用同一激活身份。
if state == 'Ready' then
    if nonce ~= ARGV[2] then
        return 'NONCE_MISMATCH'
    end
    return 'OK'
end
for _, key in ipairs(redis.call('HKEYS', KEYS[1])) do
    if string.sub(key, 1, 2) == 'c:' then
        return 'REJECT_HAS_COUNTERS'
    end
end
-- 元数据完整且从未发出任期时，一次原子写入发布组就绪身份。
redis.call('HSET', KEYS[1], 'state', 'Ready', 'nonce', ARGV[2])
return 'OK'
