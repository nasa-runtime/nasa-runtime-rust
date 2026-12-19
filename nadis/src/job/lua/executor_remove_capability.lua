-- 仅完整匹配基础调用的键和参数布局时使用基础合同，扩展请求始终复验所携带的权威材料。
if not (#KEYS == 3 and #ARGV == 2) then
    -- 业务作用：按冻结完整身份撤销单个Worker能力及反向字段，主记录缺席也清理已知成员残留。
    -- KEYS沿用members、metadata、executor；ARGV沿用executor、worker并追加node、startup、application。
    -- 返回OK、STALE_EXECUTOR或STORAGE_MISMATCH；后续运行时错误不回滚前序写入。
    for index, allowed in ipairs({'zset', 'hash', 'hash'}) do
        local current = redis.call('TYPE', KEYS[index]).ok
        if current ~= 'none' and current ~= allowed then
            return {'STORAGE_MISMATCH'}
        end
    end
    if redis.call('EXISTS', KEYS[3]) == 1 then
        -- 不能借同名坐标撤销已被覆盖的进程，完整身份先于任何删除复验。
        for _, field in ipairs({{'executorId', ARGV[1]}, {'nodeIdentity', ARGV[3]}, {'startupId', ARGV[4]}, {'applicationName', ARGV[5]}}) do
            if redis.call('HSTRLEN', KEYS[3], field[1]) ~= #field[2] or redis.call('HGET', KEYS[3], field[1]) ~= field[2] then
                return {'STALE_EXECUTOR'}
            end
        end
    end
    for _, field in ipairs({{'nodeIdentity', ARGV[3]}, {'startupId', ARGV[4]}, {'applicationName', ARGV[5]}}) do
        local name = ARGV[1] .. '|' .. field[1]
        local length = redis.call('HSTRLEN', KEYS[2], name)
        if length > 0 and (length ~= #field[2] or redis.call('HGET', KEYS[2], name) ~= field[2]) then
            return {'STALE_EXECUTOR'}
        end
    end
    -- 只撤销当前成员及其八个合同字段，保留其它执行器、其它Worker和共享合同绑定。
    redis.call('ZREM', KEYS[1], ARGV[1])
    redis.call('HDEL', KEYS[2],
        ARGV[1] .. '|nodeIdentity', ARGV[1] .. '|startupId',
        ARGV[1] .. '|applicationName', ARGV[1] .. '|runtime',
        ARGV[1] .. '|contractRevision', ARGV[1] .. '|schemaId',
        ARGV[1] .. '|wireCodecs', ARGV[1] .. '|implementationDigest')
    redis.call('HDEL', KEYS[3], 'capability:' .. ARGV[2])
    return {'OK'}
else
    -- 业务作用：从单个 Worker 能力索引撤销当前执行器，使删除 Worker 后创建的新 Fanout 快照不再选中本节点。
    -- KEYS[1] Worker 能力 ZSET；KEYS[2] Worker 成员元数据 HASH；KEYS[3] 执行器主记录 HASH。
    -- ARGV[1] executorId；ARGV[2] workerName。
    -- 返回：{OK}。
    -- 安全不变量：能力成员、成员元数据与执行器反向字段在 registry slot 内一次撤销，不触碰其它能力和其它执行器；
    -- 与优雅停机的全量注销使用同一组字段，快照和后续 GC 不会观察到半撤销成员。

    redis.call('ZREM', KEYS[1], ARGV[1])
    redis.call('HDEL', KEYS[2],
        ARGV[1] .. '|nodeIdentity', ARGV[1] .. '|startupId',
        ARGV[1] .. '|applicationName', ARGV[1] .. '|runtime',
        ARGV[1] .. '|contractRevision', ARGV[1] .. '|schemaId',
        ARGV[1] .. '|wireCodecs', ARGV[1] .. '|implementationDigest')
    redis.call('HDEL', KEYS[3], 'capability:' .. ARGV[2])
    return {'OK'}
end
