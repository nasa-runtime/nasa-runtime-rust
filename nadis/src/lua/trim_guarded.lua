
local function uint(s)
  if type(s) ~= 'string' or not string.match(s, '^%d+$') then return nil end
  local normalized = string.gsub(s, '^0+', '')
  if normalized == '' then normalized = '0' end
  if #normalized > 20 or (#normalized == 20 and normalized > '18446744073709551615') then return nil end
  return normalized
end
local function sid(s)
  if type(s) ~= 'string' then return nil end
  local ms, seq = string.match(s, '^(%d+)%-(%d+)$')
  if not ms then return nil end
  ms, seq = uint(ms), uint(seq)
  if not ms or not seq then return nil end
  return {ms, seq}
end
local function less(a, b)
  for i = 1, 2 do
    if #a[i] ~= #b[i] then return #a[i] < #b[i] end
    if a[i] ~= b[i] then return a[i] < b[i] end
  end
  return false
end
if #KEYS ~= 1 or #ARGV ~= 2 or ARGV[1] == '' then
  return redis.error_reply('invalid trim arguments')
end
local boundary = ARGV[2]
local bound = sid(boundary)
if not bound then return redis.error_reply('invalid trim boundary') end
-- 查询后的旧快照不能授权删除；同一原子步骤内重新读取 PEL，先完成全部验证再执行 XTRIM。
local pending = redis.call('XPENDING', KEYS[1], ARGV[1])
if type(pending) ~= 'table' or #pending ~= 4 or type(pending[1]) ~= 'number'
    or pending[1] < 0 or pending[1] ~= math.floor(pending[1]) then
  return redis.error_reply('invalid pending summary')
end
if pending[1] == 0 then
  if pending[2] ~= false or pending[3] ~= false
      or (pending[4] ~= false and (type(pending[4]) ~= 'table' or #pending[4] ~= 0)) then
    return redis.error_reply('inconsistent empty pending summary')
  end
else
  local oldest, newest = sid(pending[2]), sid(pending[3])
  if not oldest or not newest or less(newest, oldest) or type(pending[4]) ~= 'table' then
    return redis.error_reply('invalid pending boundaries')
  end
  for _, consumer in ipairs(pending[4]) do
    if type(consumer) ~= 'table' or #consumer ~= 2 or type(consumer[1]) ~= 'string' then
      return redis.error_reply('invalid pending consumer')
    end
    local count = consumer[2]
    if type(count) == 'string' then
      count = uint(count)
      if not count or count == '0' then return redis.error_reply('invalid pending consumer count') end
    elseif type(count) ~= 'number' or count <= 0 or count ~= math.floor(count) then
      return redis.error_reply('invalid pending consumer count')
    end
  end
  -- 新增的更早 PEL 降低删除边界；旧边界更低时仍保留它，不因确认并发而扩大本轮删除范围。
  if less(oldest, bound) then boundary = pending[2] end
end
return redis.call('XTRIM', KEYS[1], 'MINID', '~', boundary)
