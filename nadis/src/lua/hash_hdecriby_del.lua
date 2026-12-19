
local k = KEYS[1]
local hk = ARGV[1]
local delta = ARGV[2] or '1'
local increment
-- 调用入口已校验有符号范围；这里只改变文本符号，不让完整整数经过 Lua 浮点数。
if delta == '0' then
    increment = '0'
elseif string.sub(delta, 1, 1) == '-' then
    increment = string.sub(delta, 2)
else
    increment = '-' .. delta
end
-- 精确回读要求 HGET 权限；先执行只读检查，避免因缺少读取权限而在减量之后留下失败结果。
redis.call('HGET', k, hk)
-- HINCRBY 负责整数合法性和溢出裁决；忽略其 Lua 数字回包，从持久字段读取精确十进制结果。
redis.call('HINCRBY', k, hk, increment)
local value = redis.call('HGET', k, hk)
if value == '0' or string.sub(value, 1, 1) == '-' then
    -- 先保留余值再删除字段，使最后一个字段被删时仍能返回本次更新结果。
    redis.call('HDEL', k, hk)
end
-- 仅要求操作确认的调用方使用整数回执，余额查询始终取得精确十进制文本。
if ARGV[3] == 'ACK' then
    return 1
end
return value
