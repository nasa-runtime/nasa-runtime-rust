-- 业务作用：在registry slot选择完整存活、就绪及合同兼容的有界成员，不将截断候选冒充全量快照。
-- KEYS沿用live、members、metadata、contract；ARGV沿用worker、revision、schema、codec、limit、registry前缀。
-- 返回OK、权威时刻及每成员七字段；已知合同、存储、时钟、预算或同节点权威歧义整体拒绝，不修改记录。
local maximum = 9007199254740991

-- positive业务作用：限制持久数字的精确范围，禁止非规范文本参与时刻或修订裁决。
-- 参数说明：text为有界字段。
-- 返回：共同精确正整数，非法时nil。
local function positive(text)
    if type(text) ~= 'string' or #text < 1 or #text > 16 or not string.match(text, '^[1-9][0-9]*$') then
        return nil
    end
    local value = tonumber(text)
    if not value or value > maximum or string.format('%.0f', value) ~= text then
        return nil
    end
    return value
end

-- name业务作用：限定动态键及复合身份的原ASCII合同和工作量，不按未知字节派生其它键。
-- 参数说明：text为待验证名称，limit为对应业务字节上限。
-- 返回：完整形状成立时true，不裁剪或改写身份。
local function name(text, limit)
    return type(text) == 'string' and #text >= 1 and #text <= limit and string.match(text, '^[A-Za-z0-9][A-Za-z0-9._:-]*$') ~= nil
end

-- field业务作用：在取回字段正文前限制持久材料大小，避免损坏成员扩大整个快照的内存工作。
-- 参数说明：key为已确认HASH，keyField为固定或有界身份派生字段，limit为正文上限。
-- 返回：缺席为false，超量为nil，其它为原正文。
local function field(key, keyField, limit)
    if redis.call('HSTRLEN', key, keyField) > limit then
        return nil
    end
    return redis.call('HGET', key, keyField)
end

-- codecs业务作用：只采纳共同封闭编码集合的规范顺序，不能以子串冒充完整codec成员。
-- 参数说明：text为受限长度的持久编码集合。
-- 返回：规范集合时true，未知、重复或乱序时false。
local function codecs(text)
    return text == 'JSON' or text == 'PROTOBUF' or text == 'RAW' or text == 'JSON,PROTOBUF' or text == 'JSON,RAW' or text == 'PROTOBUF,RAW' or text == 'JSON,PROTOBUF,RAW'
end

for index, allowed in ipairs({'zset', 'zset', 'hash', 'hash'}) do
    local current = redis.call('TYPE', KEYS[index]).ok
    if current ~= 'none' and current ~= allowed then
        return {'STORAGE_MISMATCH'}
    end
end
local time = redis.call('TIME')
local now = time[1] * 1000 + math.floor(time[2] / 1000)
if now <= 0 or now > maximum or now % 1 ~= 0 then
    return {'CLOCK_MISMATCH'}
end
local conflict = field(KEYS[4], 'conflictState', 8)
local worker = field(KEYS[4], 'workerName', 128)
local contractRevision = field(KEYS[4], 'contractRevision', 16)
local schema = field(KEYS[4], 'schemaId', 1024)
local supported = field(KEYS[4], 'wireCodecs', 32)
if conflict == nil or worker == nil or contractRevision == nil or schema == nil or supported == nil then
    return {'STORAGE_MISMATCH'}
end
-- 来源坐标及合同必须完整相同，冲突或缺席不能被当作一个可运行的空集合。
if conflict ~= '' or worker ~= ARGV[1] or contractRevision ~= ARGV[2] or schema ~= ARGV[3] or not codecs(supported) or not string.find(',' .. supported .. ',', ',' .. ARGV[4] .. ',', 1, true) then
    return {'CONTRACT_MISMATCH'}
end
local limit = tonumber(ARGV[5])
-- 多观察一个候选用于证明完整性；超过预算立即拒绝，不静默取前缀或按不足成员继续建根。
local candidates = redis.call('ZRANGEBYSCORE', KEYS[2], '(' .. string.format('%.0f', now), '+inf', 'WITHSCORES', 'LIMIT', 0, limit + 1)
if #candidates > limit * 2 then
    return {'CANDIDATE_LIMIT'}
end
local members = {}
-- 已有租约必须看到同Node全部兼容存活Startup，不能因新启动暂未就绪而沿用较旧执行权；普通快照仍只选ACTIVE。
local existingLease = #ARGV == 15 and ARGV[14] == 'EXISTING_LEASE' and ARGV[15] == ARGV[8]
for index = 1, #candidates, 2 do
    local executorId = candidates[index]
    if not name(executorId, 386) then
        return {'STORAGE_MISMATCH'}
    end
    local capExpiry = tonumber(candidates[index + 1])
    if not capExpiry or capExpiry <= now or capExpiry > maximum or capExpiry % 1 ~= 0 then
        return {'STORAGE_MISMATCH'}
    end
    local executorKey = ARGV[6] .. 'executor:' .. executorId
    local executorType = redis.call('TYPE', executorKey).ok
    if executorType ~= 'none' and executorType ~= 'hash' then
        return {'STORAGE_MISMATCH'}
    end
    if executorType == 'hash' then
        local state = field(executorKey, 'state', 14)
        local ready = field(executorKey, 'fanoutReady', 5)
        local expireAt = positive(field(executorKey, 'expireAt', 16))
        local heartbeatAt = positive(field(executorKey, 'heartbeatAt', 16))
        local heartbeatRevision = positive(field(executorKey, 'heartbeatRevision', 16))
        if not state or not ready or not expireAt or not heartbeatAt or not heartbeatRevision or expireAt <= heartbeatAt or heartbeatAt > now or (state ~= 'ACTIVE' and state ~= 'DRAINING' and state ~= 'FANOUT_UNREADY') or (ready ~= 'true' and ready ~= 'false') then
            return {'STORAGE_MISMATCH'}
        end
        local liveExpiry = tonumber(redis.call('ZSCORE', KEYS[1], executorId))
        -- 主记录和两个索引都须仍活跃；缺席或过期是不可选，不由快照读取重新发布资格。
        if (existingLease or (state == 'ACTIVE' and ready == 'true')) and expireAt > now and liveExpiry and liveExpiry > now then
            if liveExpiry > maximum or liveExpiry % 1 ~= 0 or liveExpiry > expireAt or capExpiry > expireAt then
                return {'STORAGE_MISMATCH'}
            end
            local reverse = field(executorKey, 'capability:' .. ARGV[1], 1)
            if reverse == nil then
                return {'STORAGE_MISMATCH'}
            end
            if reverse == '1' then
                local revision = field(KEYS[3], executorId .. '|contractRevision', 16)
                local memberSchema = field(KEYS[3], executorId .. '|schemaId', 1024)
                local memberCodecs = field(KEYS[3], executorId .. '|wireCodecs', 32)
                if not positive(revision) or type(memberSchema) ~= 'string' or #memberSchema == 0 or not codecs(memberCodecs) then
                    return {'STORAGE_MISMATCH'}
                end
                if revision == ARGV[2] and memberSchema == ARGV[3] and string.find(',' .. memberCodecs .. ',', ',' .. ARGV[4] .. ',', 1, true) then
                    local node = field(KEYS[3], executorId .. '|nodeIdentity', 257)
                    local startup = field(KEYS[3], executorId .. '|startupId', 128)
                    local app = field(KEYS[3], executorId .. '|applicationName', 128)
                    local runtime = field(KEYS[3], executorId .. '|runtime', 128)
                    local implementation = field(KEYS[3], executorId .. '|implementationDigest', 64)
                    if not name(node, 257) or not name(startup, 128) or not name(app, 128) or not name(runtime, 128) or type(implementation) ~= 'string' or #implementation ~= 64 or not string.match(implementation, '^[0-9a-f]+$') then
                        return {'STORAGE_MISMATCH'}
                    end
                    if executorId ~= node .. ':' .. startup or string.sub(node, 1, #app + 1) ~= app .. ':' or not name(string.sub(node, #app + 2), 128) then
                        return {'STORAGE_MISMATCH'}
                    end
                    -- 成员元数据和当前主记录必须对应同一完整进程；runtime和实现摘要仅观测，不作兼容裁决。
                    for _, identity in ipairs({{'executorId', executorId}, {'nodeIdentity', node}, {'startupId', startup}, {'applicationName', app}}) do
                        if field(executorKey, identity[1], #identity[2]) ~= identity[2] then
                            return {'STORAGE_MISMATCH'}
                        end
                    end
                    members[#members + 1] = {node, executorId, startup, app, runtime, implementation, string.format('%.0f', heartbeatRevision)}
                end
            end
        end
    end
end
table.sort(members, function(left, right)
    if left[1] == right[1] then
        if left[7] == right[7] then
            return left[2] < right[2]
        end
        return tonumber(left[7]) > tonumber(right[7])
    end
    return left[1] < right[1]
end)
local result = {'OK', string.format('%.0f', now)}
local previous = nil
for _, member in ipairs(members) do
    if previous and member[1] == previous[1] and member[7] == previous[7] and member[2] ~= previous[2] then
        -- 同一节点最高修订有多个启动身份时缺少唯一权威证据，不能依赖排序偶然性选择执行目标。
        return {'AMBIGUOUS_NODE'}
    end
    if not previous or member[1] ~= previous[1] then
        for index = 1, #member do
            result[#result + 1] = member[index]
        end
        previous = member
    end
end
return result
