# naoutbox-mysql

`naoutbox-mysql` 提供同事务 Outbox 写入和基于 claim 的轮询 dispatcher。写侧通过 `natx` 感知 ambient
事务；投递侧使用绑定 MySQL session 的 advisory claim，全表或每个已配置通道使用各自的锁。
事务明确提交后会发送按 MySQL driver、datasource_ref 与 lane 限定的进程内代际通知，对应受管
dispatcher 立即尝试投递；配置的轮询周期只负责跨进程写入、
进程重启和通知合并后的持久化兜底。

**同事务写入要求业务表与 `outbox_event` 都是同一 MySQL 数据库中的 InnoDB 基表。** 自举和受管
Ready 会核对当前库的事件表引擎，无法确认时拒绝继续。业务表由应用在写入前核验。直接使用写侧
或在 Ready 前写入时，应在事务外完成表结构准备，使用
`naoutbox_mysql::verify_outbox_event_schema_for` 复验既有事件表。
普通追加不逐笔查询元数据。设限追加还会核对事件与账本的实际引擎，运行期间不要并发切换表引擎。
追加省略的列须可空、有默认值或由数据库生成，验表会指出不能满足 INSERT 的列。

`outbox_event.id` 必须是单列主键、带符号整数且可自增，供 dispatcher 按 `i64` 读取。
`event_id` 必须有完整的单列唯一索引。启用死信删除时会先核对处置表可写，凭据 INSERT 省略的列须可空、
有默认值或由数据库生成。清理最终核对归档使用的事件身份、内容、终态时间及保留期，
只为实际删除的死信写入和复验处置凭据。已有归档须通过 `receipt_for_event` 核对完整内容，已有处置
凭据有冲突时保留源行。事件 ID、聚合类型、聚合 ID、事件类型、租户和通道使用字符列，
`traceparent` 使用可空字符列。二进制列无法按投递所需的字符串类型解码，自举和 Ready 会拒绝此结构。
配额、通道、投递回写和保留删除的文本身份统一转换到 `utf8mb4` 再按字节核对，保留大小写、尾空格和 NULL
的区别。旧字符列必须能无损存储实际写入的值。曾在旧编码列上对账的租户应在核对存量后重新建立配额基线。
`payload` 使用 `VARBINARY` 或 `BLOB` 系列列，保留正文的全部字节。按正文上限选择容量，定长
`BINARY` 会填充短值，字符、JSON 和数值列会引入编码或转换约束。

`dispatched` 和 `dead` 的有效值为 0、1，同一事件最多置位一个。未知状态会阻止积压探测和领取。
Ready 还会核对旧表中可空但实际读取必需的列，发现 NULL 时拒绝接流，干净的旧表仍可启动。
待投递行不得带有终态时刻，已投递行与死信行不得带有另一种终态时刻。Ready 核对存量，领取在
发布前核对整批，保留清理也排除终态矛盾的行。仅运行 Block 的旧表可没有 `dead_at`，缺少自身
终态时刻的历史记录不会进入对应的保留清理。
升级时先停止写入和投递，按事件 ID 核对已确认发布、历史失败和死信事实，再补齐缺失值并加 `NOT NULL`。
从未记录的状态或次数须先完成对账，不能将 NULL 直接归为未投递或零次失败。

新事件的 INSERT 显式设置 `dispatched=0`、`dead=0`、`attempts=0` 和 `dispatched_at=NULL`。
所有追加都写入 `channel`，未分片时使用 `global`。普通追加不依赖死信时间列，已提供 `dead_at`
的表须将该列默认值设为 `NULL`。`dispatched_at` 和已有的 `dead_at` 都须可空，且不得自动更新。
自动赋时可能使投递或失败记录留下相互矛盾的时间，受管启动会在首次投递前拒绝此结构。`append_transactional`
成功说明 INSERT 已执行且已登记提交后唤醒，事务仍由调用方提交。若有触发器可能改写事件，尤其是
需要永久保留业务与事件绑定的场景，请在同库事务内按 `event_id` 回读并核对实际身份、路由、载荷
和以上初值。缺行、身份不符或状态异常时回滚整笔业务，避免提交凭据阻止后续补发。

受信事务可用 `append_idempotent_transactional_with_context` 原样重放稳定事件。仅当留存行的事件身份、
租户、路由、正文和追踪上下文全量匹配时返回成功。匹配的重放不新增事件或消耗在飞名额，
也不登记重复唤醒。普通追加仍按唯一键正常裁决。超出事件留存期的重试需要业务保存自己的受理凭据。

标准表的 `aggregate_id` 支持 `utf8mb4 VARCHAR(256)`。既有标准表可应用
`outbox_aggregate_identity.up.sql` 以承载最长 256 字节的 Saga 聚合身份；自定义列迁移应保留所需
的排序规则和索引。

首写条件只适用于本事务刚追加的事件。重启核对旧记录时，待投递事件可能已有失败次数，已投递和
死信事件应分别核对 `dispatched_at` 和 `dead_at`。提交凭据能证明曾经入库，投递与下游处理需分别确认。

业务通过 `nasa` 门面开启写侧与受管 dispatcher：

```toml
[dependencies]
nasa = { version = "2.0.6", features = ["application", "outbox"] }
```

```rust
use nasa::outbox::{MySqlOutbox, OutboxEvent};
use nasa::tx::transactional;

#[transactional(datasource = "orders")]
async fn create_order(order_id: i64) -> anyhow::Result<()> {
    insert_order(order_id).await?;
    MySqlOutbox::with_datasource("orders")?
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

不使用 Application 时，dispatcher 可通过 `dispatch_batch(publisher, limit)` 保序发布。选择
`dispatch_batch_with_dlt(publisher, limit, max_attempts)` 时，毒丸达到阈值后移入死信，后续事件
可以继续，这会明确放弃毒丸位置上的严格局部顺序。全表和按 lane 的死信策略均需可空的
`dead_at`，与是否清理死信无关。受管计划在 Ready 核对终态时间和 `attempts` 能否表示配置的阈值。
独立运行者可以调用 `verify_outbox_dispatch_schema_for` 完成相同的事件表核验。仅清理已投递事件时，
可调用 `verify_outbox_dispatched_retention_schema_for` 校验 `dispatched_at`。保留清理依赖的终态列须为
`TIMESTAMP`。启用死信删除时，Ready 还检查 `dead_at`、同库的 InnoDB 处置基表及其完整
`event_id` 单列唯一索引。
新库可直接使用 `outbox_schema.up.sql`，已有 `dead_at` 的旧库可独立应用 `outbox_dead_disposal.up.sql`。
处置表的 `event_id` 和 `receipt_event_id` 均须容纳源表事件 ID 的声明宽度。清理事务再次核对实际
引擎及处置结构，并在删除前锁定本批源事件。所有关联写入结束后逐项核对，已删除的事件必须离开
源表且具备所需凭据，未处置的锁定候选须保持行号、终态标记、时刻和失败次数。触发器重插事件、
连带删除、重启待投递状态或留下冲突凭据都会回滚该批删除。投递回写在独占会话的 UTC 时区取得符合列精度的
绝对终态，最终回读不一致时回滚。保留清理的年龄、阈值和删除复验也在 UTC 会话中完成，避免夏令时的重复时段。
原会话时区在归还前恢复，无法确认恢复时关闭该连接。清理根据终态值能对齐的最粗历史精度保留时间余量。
终态为零日期或 NULL 的行保留供对账。待投年龄按标准表 `created_at TIMESTAMP` 的 epoch 计算，
跨夏令时切换仍使用同一绝对时间轴。
存量 `DATETIME` 终态须依据可信记录核对并迁移后才可启用保留清理。

Application 服务声明 `#[nasa::application("outbox")]`，并在启动钩子提交
`OutboxApplicationPlan::new(publisher)` 后，由组件持续投递、退避、发布 readiness 和反向停机。Saga
声明会隐式加入同一组件，不需要再写 `"outbox"`。

## Saga 所需的故障语义

受管 Saga 默认采用 `Block`，并要求同一 `outbox_event` 表的唯一 publisher 能处理表内全部事件类型。
若审计或其它领域事件需要不同失败策略，应使用独立事务数据库和独立受管 Outbox，不能让一个永久失败
扩大为所有 Saga command/result 的停摆。

发布端必须把确定性拒绝构造为 `Terminal`，把网络失败、deadline、断连、回包丢失和结果不确定构造为
`Transient`。后者不消耗死信预算、永不自动标死；远端可能已提交时只能以同一 `event_id` 重投并由
Inbox 收敛。

## YML 配置

持久化复用 `database:` / `datasources:`；Application dispatcher 使用独立 `outbox:` 预算段。
`datasource_ref` 默认为 `default`，并在 Ready 前复验；probe、dispatcher、lane、配额、retention 和指标
查询始终复用同一个绑定句柄。

```yaml
datasources:
  orders:
    url: ${APP_ORDERS_MYSQL_URL}
    max_connections: 16

outbox:
  datasource_ref: orders
  poll_interval_ms: 500
  error_backoff_ms: 1000
  operation_timeout_ms: 5000
  batch_size: 100
  failure_threshold: 3
```

生产环境按 [Outbox 数据库迁移](migrations/README.md) 创建和升级 `outbox_event`；`ensure_schema` 只用于
受控自举。当前投递索引为 `(dispatched, dead, id)`，死信计数索引为 `(dead, id)`；两者必须在开放指标
抓取和 dispatcher 前完成。

## 分片、配额与保留清理

受管计划在 Service UserHook 登记。Prepare 按实际后端绑定写入策略，DI 工厂和 initializer 取得的
写入句柄已使用该策略。请勿在 UserHook 提前追加。Ready 仍负责核对持久结构与启动投递。
独立应用可在首笔写入前调用 `install_outbox_write_policy` 一起核对配额和路由。
任一策略非空时两份目录在进程内冻结，启动失败也保留已有约束。同进程重试应提交相同内容，
避免先前已提交的同一聚合落入另一通道。

- `with_channel_lanes` 按冻结的 aggregate type 路由把停摆半径缩小到 lane。启用后同库禁止同时运行
  未分片 dispatcher；每条 lane 有独立 session claim、积压、健康与失败轮次指标。
- `with_tenant_quotas` 对列出的租户在受信 append 事务内原子预留在飞事件名额，投递或死信裁决时
  随状态同事务释放。账本与事件表须同库使用 InnoDB。存量库须先让全部写入走 `OutboxWriteContext`，
  再按租户对账并置初始化标记，最后启用上限。账本的 `tenant_id` 需要完整单列唯一键，
  `in_flight` 和 `initialized` 分别使用可写非空的 `BIGINT UNSIGNED` 和有符号 `TINYINT`。
  对账持有租户账本锁，从同库当前读核对全部事件状态并计算基线，写入后复核状态与在飞数。
  遇到重复账本、状态或时间冲突，或同步触发器改变在飞数时，初始化与计数随事务回滚。
  核对并恢复存量事实后须重新对账。租户按完整字节身份匹配，未列出租户不记账、不设限。
  设限追加在释放保存点前一起核对新事件与账本。成功前缀、失败重试和死信在所有关联写入后
  核对事件和受影响的账本，跨表触发器撤销其中任一变更时都不能提交。验表、锁定读取、预留或回读发生存储错误时，即使调用方捕获错误，
  当前业务事务也只可回滚。正常额度耗尽返回 `outbox_tenant_quota_exceeded`，由业务决定其它操作
  是否提交。投递与死信裁决在归还名额失败时回滚对应事件状态。
- `reconcile_outbox_tenant_quota` 先锁租户账本，再用锁定读统计当前待投递事件，避免复用业务事务
  的旧快照。追加、投递和死信裁决遵循同一锁顺序。事务锁冲突由数据库裁决，调用方应在新事务中重试。
- `with_retention` 是显式治理计划，不会因启用 Outbox 自动删除。删除前也核对候选的失败次数，归档后
  若删除复验发现候选变化，保留源行并等待下一轮，累计 `napp_outbox_retention_candidate_deferred_total`，
  最近成功时刻保持上次完成值。本批触发器改写未处置事件的失败次数会回滚该批。待投递行永不进入候选；已投递行满足
  保留期后才可归档/删除；死信还要求独立批准标识、`dead_at` 年龄与可复验归档收据。
  保留期以取得事件行锁后采样的终态写入时间为基准。独立清理在查收据前、发起新归档前和写库前复验原会话的锁归属。
- retention 使用独立 session claim 和有界批次。行锁等待最多 5 秒，并沿用会话中更短的限制。
  提交前步骤服从单轮 deadline；删除 `COMMIT` 发出后
  等待数据库应答。提交应答不确定单独计入
  `napp_outbox_retention_commit_uncertain_total`，不虚增删除数或最近成功时刻，下一轮按数据库事实收敛。
  后续批次失败时，已确认的归档和删除仍计入受管累计值。独立调用方可通过
  `retention_round_with_progress` 同时读取已确认进度和轮次错误。

## 主要边界

- 关键双写使用 `append_transactional`；普通 `append` 在事务外会走独立提交。
- `new()` 绑定 `default`，`with_datasource(name)` 绑定命名库；ambient 事务来自其它库时在 SQL 前失败。
- 提交通知只在最外层事务确认成功后产生；回滚、rollback-only 和提交失败不会唤醒投递。
- 进程内通知不替代数据库事实，dispatcher 即使漏通知也会在下一轮重新读取待投递行。
- dispatcher 不能在业务 ambient 事务内运行。
- 正常完成显式释放 advisory claim；错误、panic 或取消通过关闭 session 兜底释放。
- 每次开始发布前在原物理会话复验锁归属，单次复验最多等待 2 秒；失权或无法确认时停止本轮剩余发送。
  已经发出的请求仍可能到达下游，重新领取后按 `event_id` 幂等处理。
- 成功只按本轮精确 ID 标记，不能用范围更新跨越并发或死信空洞。
- 领取时拒绝负的 `attempts`。成功前缀与本轮首个确定性失败的裁决在同一事务提交，每个租户只写一次净用量。
  最后一次关联写入后复核成功事件和已交给下游的首个失败事件，瞬时失败保持原次数字段。
  成功行的历史失败次数与领取时相同。回写按字节核对领取时的租户、通道、聚合类型、
  聚合 ID、事件 ID、事件类型、追踪上下文及原始载荷。计数被改写、SQL 执行失败、标记未推进或终态
  矛盾时，本次回写及名额释放回滚，受管 dispatcher 报失败轮次并退避。提交结果不明确时，下轮
  依据数据库实际状态重新领取。下游可能已收到消息，须按稳定的 `event_id` 去重。
- 确定性发布失败计入尝试次数。达到死信阈值时须确认事件身份、次数和 `dead_at` 均已落库，
  该校验也适用于未启用配额的部署。状态不完整时回滚并保留待投递事件。
- 待投递与死信计数必须命中覆盖索引；投递批次必须通过 `idx_dispatchable` 只定位真实候选，再按主键
  回表读取 payload 等事件列，不能让 Prometheus 抓取或批次领取退化为全表扫描。
- `dispatch_batch` 按整张表的 `id` 串行前移；首个永久失败事件会阻塞其后的所有事件类型。
- 同表复用时唯一 publisher 必须覆盖全部事件类型；不能共享发布合同的领域应使用独立事务数据库和独立
  Outbox，避免审计或辅助事件扩大 Saga command/result 的停摆半径。
- 配额、lane 和 retention 都是显式 opt-in；未提交对应计划时不得假定运行时已经限流、分片或清理。
