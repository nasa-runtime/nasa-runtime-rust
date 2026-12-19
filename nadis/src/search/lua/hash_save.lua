
local n = tonumber(ARGV[1])
local keep = {}
for i = 0, n - 1 do keep[ARGV[2 + i * 2]] = true end
local existing = redis.call('HKEYS', KEYS[1])
for _, k in ipairs(existing) do
    if not keep[k] then redis.call('HDEL', KEYS[1], k) end
end
if n > 0 then
    local args = {}
    for i = 2, #ARGV do args[#args + 1] = ARGV[i] end
    redis.call('HSET', KEYS[1], unpack(args))
end
return 1
