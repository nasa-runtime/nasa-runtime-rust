
if redis.call('hexists', KEYS[1], ARGV[1]) == 0 then
    return 'NOT_HOLDER'
end
if redis.call('HGET', KEYS[3], 'state') ~= 'Ready' then
    return 'FENCE_NOT_READY'
end
if redis.call('HGET', KEYS[3], 'round') ~= ARGV[3] then
    return 'ROUND_MISMATCH'
end
if redis.call('HGET', KEYS[3], 'nonce') ~= ARGV[4] then
    return 'NONCE_MISMATCH'
end
local cur = redis.call('HGET', KEYS[3], 'c:' .. ARGV[5])
if cur ~= ARGV[6] then
    return 'STALE_STAMP'
end
-- epoch 与计数共同组成凭据；缺失、损坏或其它 epoch 都不能在当前消息上行使确认权。
local epoch = redis.call('HGET', KEYS[3], 'epoch')
if epoch == false or string.match(epoch, '^%d+$') == nil then
    return 'EPOCH_MISMATCH'
end
local normalized_epoch = string.gsub(epoch, '^0+', '')
if normalized_epoch == '' then
    normalized_epoch = '0'
end
if normalized_epoch ~= ARGV[7] then
    return 'EPOCH_MISMATCH'
end
local n = 0
for i = 8, #ARGV do
    n = n + redis.call('XACK', KEYS[2], ARGV[2], ARGV[i])
end
return n
