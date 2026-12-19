
-- owner/fence 前缀：KEYS[2]=lock KEYS[3]=fence；ARGV[5]=holder ARGV[6]=has_fence
-- ARGV[7]=round、ARGV[8]=nonce、ARGV[9]=p、ARGV[10]=counter、ARGV[11]=epoch。
-- 修改投递次数同样需要完整权威，不能只依赖仍相同的 PEL consumer。
if redis.call('hexists', KEYS[2], ARGV[5]) == 0 then
    return {'OWNER'}
end
if ARGV[6] == '1' then
    if redis.call('HGET', KEYS[3], 'state') ~= 'Ready' then
        return {'OWNER'}
    end
    if redis.call('HGET', KEYS[3], 'round') ~= ARGV[7] then
        return {'OWNER'}
    end
    if redis.call('HGET', KEYS[3], 'nonce') ~= ARGV[8] then
        return {'OWNER'}
    end
    if redis.call('HGET', KEYS[3], 'c:' .. ARGV[9]) ~= ARGV[10] then
        return {'OWNER'}
    end
    local epoch = redis.call('HGET', KEYS[3], 'epoch')
    if epoch == false or string.match(epoch, '^%d+$') == nil then
        return {'OWNER'}
    end
    local normalized_epoch = string.gsub(epoch, '^0+', '')
    if normalized_epoch == '' then
        normalized_epoch = '0'
    end
    if normalized_epoch ~= ARGV[11] then
        return {'OWNER'}
    end
end
-- XPENDING 的整数进入 Lua 后已经转为双精度数，超出精确范围的目标不能参与相等和前驱判定。
if string.match(ARGV[4], '^%d+$') == nil or string.sub(ARGV[4], 1, 1) == '0' or
    string.len(ARGV[4]) > 16 or (string.len(ARGV[4]) == 16 and ARGV[4] > '9007199254740991') then
    return {'CORRUPT'}
end
local pend = redis.call('XPENDING', KEYS[1], ARGV[1], ARGV[3], ARGV[3], 1)
if #pend == 0 then
    return {'RESOLVED'}
end
-- XPENDING 详式返回 {id, consumer, idle, delivery-count}
local owner = pend[1][2]
local count = pend[1][4]
local desired = tonumber(ARGV[4])
if owner ~= ARGV[2] then
    return {'OWNER'}
end
if type(count) ~= 'number' or count < 0 or count % 1 ~= 0 then
    return {'CORRUPT'}
end
-- 目标严格低于双精度舍入边界，即使更大实际次数已被舍入，仍能可靠判为被后继替代。
if count > desired then
    return {'SUPERSEDED'}
end
if count < desired - 1 then
    return {'CORRUPT'}
end
-- 业务作用：读取同一原子步骤内的精确记录正文，避免用其它坐标代替重投目标。
-- 参数说明：无。
-- 返回：存在 data 字段时返回原始字节，否则返回 nil，由调用方继续区分墓碑与缺字段记录。
local function payload_of()
    local rows = redis.call('XRANGE', KEYS[1], ARGV[3], ARGV[3])
    if #rows == 0 then
        return nil
    end
    local fields = rows[1][2]
    for i = 1, #fields, 2 do
        if fields[i] == 'data' then
            return fields[i + 1]
        end
    end
    return nil
end
if count == desired then
    local pl = payload_of()
    if pl == nil then
        return {'RESOLVED'}
    end
    return {'HAVE', pl}
end
-- 仅前驱次数才能递增；发送原十进制参数，避免 Lua 数字转文本再次改变目标值。
local claimed = redis.call('XCLAIM', KEYS[1], ARGV[1], ARGV[2], 0, ARGV[3], 'RETRYCOUNT', ARGV[4])
if #claimed == 0 then
    return {'RESOLVED'}
end
local pl = payload_of()
if pl == nil then
    return {'RESOLVED'}
end
return {'CLAIMED', pl}
