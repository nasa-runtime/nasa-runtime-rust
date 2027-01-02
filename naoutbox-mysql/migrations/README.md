# Outbox 数据库迁移

业务表与 `outbox_event` 须在同一事务库使用 InnoDB。对已有部署，先在目标库核对
`information_schema.TABLES` 中的 `TABLE_TYPE` 和 `ENGINE`。自举和受管 Ready 都会拒绝非 InnoDB
事件表。若旧表无法回滚，先暂停写入与投递、备份并对账，再由数据库迁移切换引擎。引擎转换不会
补齐历史缺失的事件或撤销已经投递的消息，恢复前应按业务主键和稳定事件 ID 核实两侧事实。

生产数据库不能用运行期 `ensure_schema` 替代结构治理：

1. 新部署执行 `outbox_schema.up.sql`，直接建立事件表、投递与保留清理索引以及死信处置表。
   当前结构已含 `tenant`、`channel` 和 `dead_at`，跳过添加这些列的旧库迁移。启用配额时另建配额账本。
2. 已有 `(dispatched, id)` 旧索引的部署执行 `outbox_dispatch_indexes.up.sql`，在线替换索引；
3. **所有缺少通道列的部署**在写入前执行 `outbox_channel_lanes.up.sql`。普通追加也会写
   `channel VARCHAR(64)`，历史行一次性归入 `global`，归属规则不可再改。公开验表入口和受管 Ready
   都检查该列。迁移同时创建的 `(channel, dispatched, dead, id)` 索引用于分片领取，
   仅使用全表投递时不要求该索引。启用按 lane dispatcher 后，
   同库**禁止**再运行未分片 dispatcher（两种 claim 锁名不同，并行会双重发布）。
4. **缺少 `tenant` 列的旧库**在滚动 binary 之前执行 `outbox_event_tenant.up.sql`：加 `tenant` 列
   （历史行一次性归入 `'system'` 租户）与 `(tenant, dispatched, dead, id)` 对账/观测索引。
   这一步不是可选项——新 binary 的 append 路径无条件写该列，列缺失会让业务写入全部失败。
   本步不改变行为，可先于任何 binary 变更独立上线并回退。租户身份只能由已认证业务上下文
   经受信入口写入，不得从 payload 解析。
5. 只有**启用**每租户在飞事件配额的部署才需要 `outbox_tenant_quota.up.sql`。未启用配额的
   部署既不读也不写该表，投递与死信裁决路径不引用它。启用方必须在开启配额前执行本步：
   账本必须是与事件表同库的 InnoDB 基表。已有账本曾使用非事务引擎时，暂停写入和投递后
   迁移引擎，并按事件表的在飞事实对账。
   受管组件在 Ready 前校验列与表齐备，缺失即拒绝启动，不会拖到第一轮投递才暴露。
   **把某租户纳入配额前，该租户全部写入必须已改走受信上下文入口**，否则旧路径写入的行会在
   释放时造成账本漂移（由 `reconcile_outbox_tenant_quota` 在事务内有界对账收敛）。
   账本带初始化标记，仅事务内对账置位：启用上限前必须先在受控窗口对该租户执行一次对账,
   把存量待投递行入账；未置位时受信 append 与受管 Ready 校验都按部署错误拒绝——存量行的
   投递/死信释放会扣掉新行名额，上限被静默穿透。零上限（封禁）租户同样需要初始化。
6. 启用 `dead_letter_after` 或死信清理前，核对 `dead_at` 和所需保留索引。`outbox_dead_lifecycle.up.sql`
   适用于同时缺少该列、两条保留索引和处置表的旧库。若只缺部分结构，分别补齐缺失项。
   `dispatched_at` 和已存在的 `dead_at` 必须为可空时间列，且不得使用 `ON UPDATE`。追加显式写入
   `dispatched_at = NULL`；`dead_at` 需要保持 `DEFAULT NULL`。
   自动赋时会使投递时间和记录状态冲突。先停写、暂停投递并备份，核实历史终态后再调整列定义，保留已有终态时间。
   全表与按 lane 的死信裁决从第一次永久失败起就要读写可空的 `dead_at`。即使未开启清理，
   启用死信策略的受管计划缺少该列也会拒绝启动。只用 `Block` 且不清理死信时可保留无该列的旧表。
   已有 `dead_at` 但缺少 `outbox_dead_disposal` 的库，独立执行 `outbox_dead_disposal.up.sql`。
   启用死信删除时，处置表必须是同库 InnoDB 基表，`event_id` 必须有完整的单列唯一索引。
   启用前核对并处理历史冲突凭据，避免为同一个事件保留多条相互矛盾的处置记录。历史死信行的
   `dead_at` 为 `NULL` 时永不进入清理候选，须由运维核对后显式回填。
7. **仅存量窄宽度部署**（早期版本迁移建出的 `tenant`/`tenant_id` 为 `VARCHAR(190)`）执行
   `outbox_tenant_width.up.sql`，把两列对齐公开租户身份合同的 256 字节。新建库与直接执行
   当前版本第 4/5 步的库已是 256，无需重复。列宽不足时 191..=256 字节的合法租户能通过全部
   身份校验，却在首笔 Outbox 写入或账本操作处失败；启用配额的受管部署会在 Ready 结构校验
   处按部署错误拒绝并指向本迁移。
8. 部署系统保存执行事实，禁止对已经具备当前索引的新表重复执行历史索引迁移。

存量 `attempts` 若仍是 `INT`，使用 `outbox_attempts_capacity.up.sql` 扩为 `BIGINT`。
受管投递在 Ready 核对死信阈值可由实际计数列表示。采用有符号 `INT` 时，启用大于 `2147483647` 的
阈值前必须完成扩列，原有失败次数保留。

已有 `dispatched_at TIMESTAMP` 列可通过 `outbox_dispatched_time_precision.up.sql` 保留未来写入的微秒精度。
保留清理依赖的终态列应为 `TIMESTAMP`。扩列只改变以后能保存的精度，已有值按可能的原始刻度保留余量，
例如与十分之一秒对齐的微秒记录在保留期结束后再等待一个十分之一秒刻度。
终态缺失或为 MySQL 零日期时保留源行。部署方可用下列独立只读查询找出需要对账的终态事件：

```sql
SELECT event_id, dispatched, dispatched_at, dead, dead_at
FROM outbox_event
WHERE (dispatched = 1 AND (dispatched_at IS NULL OR UNIX_TIMESTAMP(dispatched_at) = 0))
   OR (dead = 1 AND (dead_at IS NULL OR UNIX_TIMESTAMP(dead_at) = 0));
```

没有 `dead_at` 的旧 Block 表仅需运行成功终态的分支。取证后按事件核实并恢复正确时刻，再应用保留策略。
如果存量库使用 `DATETIME`，先暂停写入、投递和清理，备份并依据可信记录核对每个终态的实际时刻。
历史记录采用不同写入时区或落在夏令时重复时段时，须按事件核实真实时刻。完成核对后，在
UTC 维护会话中将已校正为 UTC 的值迁移到可空的 `TIMESTAMP(6)` 列，逐行核对 epoch、空值和终态标记，
再启用清理。已有 `TIMESTAMP` 若曾由夏令时重复时段写入，也须用可信记录核对保存的时刻。
证据不足时保持清理禁用，保留源行供对账。

存量配额账本若使用 `utf8mb4_bin`，需要让只在尾空格上不同的租户分别占有账本行时，
使用 `outbox_tenant_quota_identity.up.sql` 更改主键列的排序规则。迁移后按每个设限租户的完整
名称重新对账，再开放写入及投递。重复自举不会改写已达标的租户列。旧账本需要同时扩列与更改
排序规则时，先扩列再执行身份迁移，避免继承旧表默认的排序规则。

当前结构优化三条固定查询路径：

- `(dispatched, dead, id)` 为待投递计数提供覆盖读取，并为按 `id` 有序批量领取定位真实候选；领取
  payload 等事件列时仍按主键回表；
- `(dead, id)` 服务死信计数；
- 查询前缀已由新索引包含的 `(dispatched, id)` 在新索引建立后删除，避免重复写放大。

DDL 前先在目标规模副本上核对执行计划、metadata lock、复制延迟、索引空间和完成时间。生产表持续写入时，
必须使用组织批准的在线 DDL 执行器保持等价索引语义。部署记录应保存目标逻辑库、起止时间、影响行数、
索引定义和脱敏错误，不得输出 payload、凭据或完整业务身份。

`outbox_dispatch_indexes.down.sql` 只用于 binary 回退已经明确要求旧索引形态的场景。回退会重新引入
死信计数全表扫描和死信热区过滤成本，执行前必须停止指标抓取与 dispatcher，并取得数据库负责人批准。
