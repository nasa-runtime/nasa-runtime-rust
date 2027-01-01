# naoutbox-pgsql

`naoutbox-pgsql` 把业务事实与等待投递的事件写入同一个命名 PostgreSQL datasource 和 ambient transaction，
消除“业务已提交但消息没有持久化”的窗口。dispatcher 以数据库 owner 租约和递增 fencing token 取得
global 或单 lane 权威。普通批次按稳定 `id` 升序确定候选，一旦本批中有待投递行无法加锁就让路，保留原就绪判断。
批次只确认下游已接收的成功前缀。显式聚合根轮转入口允许独立业务继续投递，同时保留失败聚合根的原头事件。
普通批次按 `id + event_id` 锁定候选，重复身份、超过批量或待投递行已带有终态时刻时在发布前拒绝。
聚合轮转读取的头行也核对终态时刻。仅运行 Block 的旧表可以缺少 `dead_at_ms`。
两种读取策略均按精确 `id + event_id` 确认，复用租约、fencing 和事务内配额释放。
成功前缀、首个确定性失败的裁决及各租户的净用量在同一事务提交。最后一次关联写入后结算延迟约束，
再核对成功前缀和已交给下游的首个失败事件的租户、通道、聚合身份、事件类型、
正文、追踪上下文、次数和终态时间，并复核相关账本。文本身份按 PostgreSQL 的 `"C"` 排序规则比较。
若触发器保留旧行或改写内容，整批回写回滚并返回错误。下游可能已收到消息，须按 `event_id` 去重，
重试需等待原租约释放或到期。
确认的三秒预算从申请连接前开始，覆盖连接排队、事务开启、取锁、写入和约束结算；确认的 owner
锁最多等两秒。取得 owner 锁后继续按数据库确认的剩余租期收紧预算。领取和提前释放 owner 各使用
最多 500 毫秒，受管 dispatcher 同时按本轮 `operation_timeout_ms` 的剩余时间收紧数据库操作。
事务用局部 `lock_timeout` 和 `statement_timeout` 限制服务端等待，保留会话已有的更严限制。
超时或调用方取消后，SQL 仍受服务端计时约束。投递确认已提交但 owner 未能提前释放时，错误会明确
说明已确认事实，原租约到期前仍保护后续轮次。
聚合轮转与保留清理同样使用事务局部上限保留会话的更短配置。清理从获取连接前使用轮次剩余预算，
最老年龄扫描、候选锁定、删除和凭据校验都在可能阻塞的数据库步骤前重算剩余时间。已知超时回滚本批，
删除 COMMIT 发出后等待数据库明确结果，再决定是否计入本轮已删除数量。
标准聚合键可存储最多 256 个 UTF-8 字节。旧标准表通过 `extend_outbox_aggregate_identity.sql`
扩展 CHECK，保留已有事件和聚合索引。

## 初始化与使用

```toml
[dependencies]
naoutbox-core = "2.0.1"
naoutbox-pgsql = "2.0.1"
natx-pgsql = "2.0.1"
```

```rust
use naoutbox_core::OutboxEvent;
use naoutbox_pgsql::PgOutbox;

#[natx_pgsql::transactional(datasource = "orders")]
async fn create_order(order_id: i64) -> anyhow::Result<()> {
    insert_order(order_id).await?;
    PgOutbox::with_datasource("orders")?
        .append_transactional(&OutboxEvent::new(
            "Order",
            order_id.to_string(),
            "OrderCreated",
            serde_json::to_vec(&order_id)?,
        ))
        .await?;
    Ok(())
}
```

## 架构与顺序

- 写侧固定 default 或命名 datasource；关键双写使用 `append_transactional`，缺少 ambient transaction
  或 datasource 不一致时在 SQL 前拒绝。
- 事件写入明确设置待投递初值，只有同 `event_id` 的持久内容、租户与通道一致才接受重放。
  追加事务按事件身份串行核实已存事实；新写入必须由 INSERT 返回行身份并核实初值。
  `ON CONFLICT` 只以完整 `event_id` 的立即唯一索引为仲裁，其它唯一约束错误继续向上传递。
  同源追加开始后，存储失败或取消会令外层事务只可回滚。正常配额耗尽仍由调用方裁决。
- 同源追加在最后一次关联写入后核对事件和账本，保留调用方事务的约束执行时点。部署方需要确保
  提交时才执行的业务约束或触发器不会改写 Outbox 事件及其配额账本。
- global dispatcher 与每个 lane 使用独立 owner 行。取得 owner 会递增 fencing token；失权 owner 不能
  标记成功、累计死信预算或执行保留删除。
- owner 仲裁索引必须立即生效并区分完整的角色和通道身份。实例在提交领取事务前核对实际 owner 身份与租约。
  事件表和 owner 表中由 INSERT 省略的列须可空、有默认值或由数据库生成。校验同时考虑 domain 的非空
  约束及列或声明类型的默认值。
- `outbox_dispatch_owner` 由运行时管理，须移除或禁用用户触发器。受管验表和独立 owner 写入均检查该边界，
  以免续租或释放产生事件、配额和处置事务之外的关联写入。
- 单 lane 的积压与候选以持久通道的精确名称匹配。发布前核对整批事件属于当前 lane，避免列的排序规则合并通道。
- 每条发布前限时取得 owner 行锁，按数据库当前时钟核对原租期，续租后复核身份和持久租期。确认提交后
  剩余租期须覆盖 25 秒单条发布预算；失权、续租超时或租期不足时停止后续发布。已开始的发布等待超时按
  `Transient` 保留重投。
  每个已取得权威的批次按 `id` 升序发布，遇首个失败停止，只确认本轮成功前缀。
- 取消、断连或提交结果不确定时，未确认行保持可重投；下游必须按 `event_id` 幂等去重。
- append 唤醒只在最外层事务明确提交后产生，并限定到 PostgreSQL driver、datasource_ref 与 lane。
  回滚与提交结果不确定不产生唤醒，数据库轮询始终是最终事实。
- global dispatcher 与 lane dispatcher 是两种互斥运行模式，不能同时处理同一张 `outbox_event` 表；
  lane 模式必须为每个已配置 lane 启动对应 dispatcher。

## 独立聚合根轮转

宿主可持有一个 `AggregateCursor::default()`，持续调用
`PgOutbox::dispatch_next_aggregate(&publisher, &mut cursor, max_payload_bytes)`。
一次只尝试当前聚合根最早的一个待投递事件，下轮从 `(aggregate_type, aggregate_id)` 后继开始，
到达末尾后回绕。正文只读取一份并移入发布链；游标只保存两个有界身份，不持有正文或持久调度权威。
失败、头行被锁或正文超限时保留原事件，后续轮次可以服务其它聚合根。同一聚合根不会越过该头事件。

使用前须显式应用 `migrations/create_outbox_aggregate_dispatch_index.sql`；`ensure_schema` 的显式自举
也创建该索引。游标和索引的两个聚合键都使用 `"C"` 排序规则，以区分大小写、重音和标点不同的聚合身份。
聚合键可以使用 `text` 或由默认 `text_ops` 索引的 `varchar`。
每轮验证索引的有效性、键序和待投递谓词，缺失或漂移时拒绝派发。如果同名旧索引使用其他排序规则，
须在停止轮转后显式重建该索引；已有 `"C"` 索引可以继续使用。
该入口与原 global 批次入口竞争同一 owner，仍不能与 lane 模式混用。不同聚合根没有全局顺序保证；
普通批次和聚合轮转都以持久 `id` 定序。若同一聚合根需要按提交次序投递，生产者须串行提交，且
ID 序列须正向递增、`NO CYCLE`、`CACHE 1`，运维不得回拨序列或写入自定义 ID。较大的序列缓存会在不同
会话预留号段，即使串行提交也可能按不同顺序取得 ID。需要独立的业务顺序时，应持久化业务序号，由业务按其判定。

`max_payload_bytes` 必须为 1 至 16 MiB；超限正文不传到客户端，不自动确认或记入死信。
候选事务的语句等待上限为 2 秒、锁等待上限为 250 毫秒；头行使用 `NOWAIT`，不会跳过被锁头行。
单次调用总上限为 30 秒，发布仍受原有 25 秒上限约束。未取得 owner 返回空报告；明确暂缓返回
`first_error`，数据库、结构或整轮超时返回错误。宿主应对空轮次和失败施加有界退避。

取消或重启允许原事件重投，原 owner 未释放时需等待租约到期；未知提交不等同未执行。
`AggregateCursor::reset()` 只清除本地位置，不改变持久事件、租约或配额。该接口提供轮转机会，
不提供并行执行、跨根事务或下游恰好一次副作用；下游仍须按 `event_id` 幂等。
Application 的受管 dispatcher 不会自动切换到该策略，使用者须显式拥有轮转任务的生命周期。

## lane、配额与保留

受管应用在 UserHook 登记计划，Prepare 在 DI 工厂和 initializer 前一起核对并安装两项策略。
独立宿主可在开放写入前调用 `install_outbox_write_policy(quotas, routes)`。任一项非空时冻结两项，
启动失败后同进程也须重放原内容。省略非空项或换值会导致整份计划被拒绝，拒绝不会部分安装新配置。
未安装路由时全部事件进入 `global`。未设配额的租户投递和死信无需访问账本。列入配额的租户
必须先在同源事务中完成账本对账，再使用 `append_transactional_with_context` 和受信租户上下文
原子预留名额；兼容写入入口不承担该预留。投递或进入死信与名额释放同事务提交。
同一 `event_id` 的幂等追加不新增待投递事实、不重复占用配额，也不产生无效提交唤醒。

保留清理只处理达到最小年龄的已投递行，或具备独立批准和归档收据的死信。保留期从取得事件行锁后采样的
终态写入时间计算。最终回写在等待事件锁后及结算延迟约束后复验 owner，失权时回滚。待投递行永不进入候选；
删除使用有界批次、精确主键集合和 retention owner fencing，不运行无界 `DELETE`。owner 竞争、候选查询、
归档等待、取连接和提交前步骤共用单轮期限。owner 领取和释放另有短事务期限，阶段超时保留原错误分类。
当所有到期候选均因行锁被跳过时，记录数据库锁竞争并保留最老候选年龄。删除复验发现候选变化时保留源行，
累计 `napp_outbox_retention_candidate_deferred_total`。候选延期、锁竞争、阶段失败和预算耗尽均保持
原最近成功时间。预算耗尽时回滚未提交的删除，发送 COMMIT 后等待明确结果。
后续批次失败时，已确认的归档和删除仍计入受管累计值。独立调用方可通过
`retention_round_with_progress` 同时读取已确认进度和轮次错误。
清理前核对现行事件与归档快照和年龄条件；跨轮恢复要用 `receipt_for_event` 复验证据，仅有事件 ID 的旧收据
不足以授权删除。清理事务在写入前锁定本批仍存在的身份。最后一次关联写入及延迟约束结算后，
逐项核对已删除身份确实已离开源表，未处置的锁定候选仍保有原行号、终态标记、时刻和失败次数。
启用死信删除时先校验处置表中凭据 INSERT 省略的列可空、有默认值或由数据库生成。处置表必须为已删事件
保留唯一且匹配的批准和收据，触发器写回事件、连带删除、改回待投递
或留下冲突凭据都会回滚该批删除。含另一种终态时刻的行不能按当前标记归档删除。

## 配置与观测

生产结构由 migration 创建；`ensure_schema` 只用于显式自举。时间统一存 epoch milliseconds，业务布尔
使用 PostgreSQL `BOOLEAN`，payload 使用 `BYTEA`。

- 新库使用 `migrations/create_outbox.sql`。通用写入需要 `tenant` 和 `channel`，即使不分片也要提供通道列。
- 死信策略或保留清理需要可空的 `dead_at_ms BIGINT`。即使只清理成功行，候选查询仍会解析该列。
  普通阻塞模式且未启用清理时可以省略该列。
- 新表的 `attempts BIGINT` 支持全部正数 `u32` 死信阈值。存量 `INTEGER` 列仅支持不超过 2147483647 的阈值。
  提高预算前先停写、暂停投递并备份，在维护窗口执行 `migrations/widen_outbox_attempts.sql`。
  扩列需要独占表锁，可能重写表。核实计数及非负约束后再恢复流量，自举不会自动扩列。
- 受管应用在 Ready 核对上述依赖。独立应用可在首轮投递前调用
  `verify_outbox_dispatch_schema_for(datasource, max_attempts, retention)`，其中 `None` 表示阻塞模式，
  `retention` 传入 `Some(&policy)` 或 `None`。按通道投递时用 `verify_outbox_dispatch_schema_for_lanes`
  传入实际运行的通道名。投递依赖 `outbox_dispatch_owner` 的租约与 fencing 列，
  清理死信还需要 `outbox_dead_disposal` 记录处置凭据。启用配额时还需调用 `verify_outbox_tenant_quota_schema_for`。
  `outbox_dispatch_owner` 需要 `(owner_role, lane)` 的立即唯一索引以及可写的非空 `BIGINT` 租约和令牌列。
  owner 的 `owner_id` 字符列须容纳 36 字符 UUID，`owner_role` 和 `lane` 须容纳所启用计划的实际值。
  事件表的 `BIGINT id` 必须使用 identity 或序列默认值，并与 `event_id` 分别具有完整的单列唯一索引。
  事件表 `channel` 还须容纳全部启用通道及 `global`。`event_id` 至少须容纳默认 36 字符 UUID，
  自定义 ID 的长度上限是 128 字节并受实际列宽限制。死信处置表的两个 ID 列须承载源事件身份，
  `approval` 须容纳已配置的批准值，`disposed_at_ms` 使用可写的非空 `BIGINT`。
  事件表 `tenant` 须容纳普通写入的 `system` 和已设限的租户。自定义租户名称同时受实际列宽和
  受信写入上下文的字节上限约束。启用配额时，账本 `tenant_id` 需要完整且立即生效的单列唯一键，
  `in_flight` 与 `updated_at_ms` 使用可写非空 `BIGINT`，`initialized` 使用可写非空 `BOOLEAN`。
  对账、用量、预留和释放按租户原始字节匹配，即使旧列的排序规则折叠了大小写或重音也保持独立。
  对账在锁定账本后核对事件状态与在飞数，写入后再次复验。遇到未决状态、重复账本或关联写入改变
  在飞数时，事务不能提交。已产生错误基线的旧库应先核对源事件，再重新对账。
  `payload` 使用非空 `BYTEA`，`attempts` 使用非空且能表示失败预算的整数。已有空计数须核对失败历史后
  补齐再添加 `NOT NULL`。追踪字段和 `BIGINT` 终态时间列必须可空。

本 crate 不读取 Application YAML，也不自行启动后台任务。standalone 宿主需要显式初始化
`natx-pgsql` registry、安装冻结策略并拥有 dispatcher 生命周期；通过 `nasa` 同时开启 `application` 与
`outbox-pgsql` 时，`napp` 根据 `datasource_ref` 选择本后端并托管 dispatcher、readiness 与停机。

standalone 观测可调用 `pending_count`、`dead_count` 与 `pending_count_channel` 读取已提交低基数事实；
Application 受管模式会把积压、失败轮次、owner、lane、配额和 retention 状态汇入统一指标与 readiness。
指标标签不包含 event id、tenant、payload 或 datasource endpoint。
