-- 非数组根的追加可能返回空结果，覆盖还可能删除对象成员，必须在任何写入前拒绝。
local root_type = redis.call('JSON.TYPE', KEYS[1])
if root_type and root_type ~= 'array' then
  return redis.error_reply('ARRAY root must be an array')
end
if type(ARGV[3]) ~= 'string' then
  return redis.error_reply('ARRAY identity guard is required')
end
-- 大整数与已有浮点身份比较可能合并相邻值；同一脚本先检查全部命中类型，避免误删后才发现歧义。
if root_type and ARGV[3] ~= '' then
  local id_types = redis.call('JSON.TYPE', KEYS[1], ARGV[3])
  if type(id_types) ~= 'table' then
    return redis.error_reply('ARRAY identity types are unavailable')
  end
  for i = 1, #id_types do
    if id_types[i] ~= 'integer' then
      return redis.error_reply('ARRAY large integer identity matches a non-integer value')
    end
  end
end
if redis.call('EXISTS', KEYS[1]) == 1 then
  redis.call('JSON.DEL', KEYS[1], ARGV[1])
end
if redis.call('EXISTS', KEYS[1]) == 0 then
  redis.call('JSON.SET', KEYS[1], '$', '[' .. ARGV[2] .. ']')
else
  redis.call('JSON.ARRAPPEND', KEYS[1], '$', ARGV[2])
end
return 1
