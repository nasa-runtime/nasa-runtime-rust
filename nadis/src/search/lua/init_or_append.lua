-- 非数组根的追加可能返回空结果，覆盖还可能删除对象成员，必须在任何写入前拒绝。
local root_type = redis.call('JSON.TYPE', KEYS[1])
if root_type and root_type ~= 'array' then
  return redis.error_reply('ARRAY root must be an array')
end
if redis.call('EXISTS', KEYS[1]) == 0 then
  redis.call('JSON.SET', KEYS[1], '$', '[' .. table.concat(ARGV, ',') .. ']')
else
  for i = 1, #ARGV do
    redis.call('JSON.ARRAPPEND', KEYS[1], '$', ARGV[i])
  end
end
return #ARGV
