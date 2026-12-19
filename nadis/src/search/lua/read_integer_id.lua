local root_type = redis.call('JSON.TYPE', KEYS[1])
if not root_type then
  return false
end
if root_type ~= 'array' then
  return redis.error_reply('ARRAY root must be an array')
end
if type(ARGV[2]) ~= 'string' or ARGV[2] == '' then
  return redis.error_reply('ARRAY integer identity path is required')
end
-- 类型复验与读取不能分成两个请求，否则检查之后出现的浮点身份仍可能被当作目标文档。
local id_types = redis.call('JSON.TYPE', KEYS[1], ARGV[2])
if type(id_types) ~= 'table' then
  return redis.error_reply('ARRAY identity types are unavailable')
end
for i = 1, #id_types do
  if id_types[i] ~= 'integer' then
    return redis.error_reply('ARRAY large integer identity matches a non-integer value')
  end
end
return redis.call('JSON.GET', KEYS[1], ARGV[1])
