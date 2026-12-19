
if redis.call('HGET', KEYS[1], 'state') ~= 'Ready' then
    return {'FENCE_NOT_READY'}
end
if redis.call('HGET', KEYS[1], 'round') ~= ARGV[1] then
    return {'ROUND_MISMATCH'}
end
if redis.call('HGET', KEYS[1], 'nonce') ~= ARGV[2] then
    return {'NONCE_MISMATCH'}
end
local epoch = redis.call('HGET', KEYS[1], 'epoch')
-- 无法建立完整凭据时不得先推进任期；十进制比较保持 u64 全宽精度。
if epoch == false or string.match(epoch, '^%d+$') == nil then
    return {'INVALID_EPOCH'}
end
local normalized_epoch = string.gsub(epoch, '^0+', '')
if string.len(normalized_epoch) > 20 or
    (string.len(normalized_epoch) == 20 and normalized_epoch > '18446744073709551615') then
    return {'INVALID_EPOCH'}
end
local field = 'c:' .. ARGV[3]
local previous = redis.call('HGET', KEYS[1], field)
-- 负计数表示持久权威已损坏，递增不能把它重新解释成合法任期。
if previous ~= false and string.sub(previous, 1, 1) == '-' then
    return {'INVALID_COUNTER'}
end
redis.call('HINCRBY', KEYS[1], field, 1)
return {'OK', epoch, redis.call('HGET', KEYS[1], field)}
