# 用 Java、Rust 和 Go 共享 RedisJob 与幂等计数

[中文](redis-interop.md) | [English](redis-interop.en.md)

同一笔结算可以由 Java 发起、Rust 查询或重试、Go 接续处理。三端通过同一 Redis 数据源中的任务记录和计数凭证互通。各进程仍需独立配置连接、注册业务处理器并管理退出。

| 业务需要 | 三端共用的身份 | 重试后应看到什么 |
| --- | --- | --- |
| 提交一次手工任务 | 来源、命名空间、任务定义、`requestId` | 在去重记录有效期内沿用原 Run ID 和首份参数 |
| 调整余额或排名 | 计数器种类、键、字段或成员的字节、`nonce` | 在凭证窗口内返回首次值，后续独立变动仍然保留 |
| 执行普通任务 | 匹配的 Worker、定义与载荷合同，当前领取的租约和令牌 | 进程退出后可能再次交付，外部写入仍需业务幂等 |

## RedisJob 手工触发

三个示例表达同一个请求。可以先用任一端提交，再用另一端重试。要独立发起下一笔结算，请分配新的 `requestId`。同一应用只在启动阶段登记一次，后续复用已准备好的对象。

- 使用同一个 Redis 数据库或集群，来源 `primary`，命名空间 `billing`，协议值 `1`，调度分片数 `64`，Fanout 桶数 `32`，消费组 `redis-job-executor`，通知模式 `SHARDED`。实例身份应各自唯一。已有布局不匹配时先停止写入并核实配置，保留原标记。
- 任务名、Worker 和 schema ID 均为 `wallet-sweep`，手工触发，合同修订号为 `1`，编码为 JSON。`settle-42` 是请求标识，载荷为 `{"account":"42"}`，账号是字符串。把超出 JSON 安全整数范围的标识作为字符串传递。
- 提交成功或采用已有 Run 只说明请求已登记。沿 Run ID 查看状态和终态，检查执行器心跳、Stream 积压和租约恢复。若应答丢失，保留相同来源、定义、请求标识和参数重试。遇到定义冲突、暂停或删除，先核实持久状态。

### Java

使用 `io.github.nasaruntime.redis.cache.redis.job` 中的类型和 `java.util.Map`。以下方法体返回 `String`，`proxy` 是已连接的 `RedisProxy("primary", template)`，`handler` 实现 `RedisJobHandler`。这个短生命周期调用只登记并提交任务，已有运行中的执行器负责消费。

```java
var properties = new RedisJobProperties();
properties.setNamespace("billing");
try (var scheduler = new RedisJobScheduler(proxy, properties)) {
    var definition = RedisJobDefinition.builder()
            .name("wallet-sweep")
            .worker("wallet-sweep")
            .contract(1, "wallet-sweep", RedisJobWireCodec.JSON)
            .build();
    scheduler.register(definition, handler);
    String runId = scheduler.triggerJson("wallet-sweep", "settle-42", Map.of("account", "42"));
    return runId;
}
```

Spring 应用使用 `@EnableRedisJob` 和 `nasa.redis.job.enabled=true`，设置 `nasa.redis.job.namespace=billing`。用 `@RedisJob` 登记同一合同后，通过 `RedisJobSchedulers.scheduler("primary")` 取得容器管理的调度器并调用 `triggerJson`。避免重复登记，也不要在请求结束时关闭容器管理的调度器。

### Rust

为 `nasa` 启用 `redis-job`。异步代码中传入已连接的 `client`、本进程的 `instance_id: String` 和接受 `JobContext` 的异步 `handler`。保留运行句柄直至服务停机，启动只做一次，后续从 `control` 发起请求。

```rust
use nasa::redis::job::{
    JobConfig, JobDefinition, JobPayload, JobWireCodec, RedisJobPlan, RedisJobSources,
};

let definition = JobDefinition::builder("wallet-sweep")
    .qualifier("primary")
    .worker_name("wallet-sweep")
    .schema_id("wallet-sweep")
    .manual()
    .build()?;
let config = JobConfig {
    namespace: "billing".into(),
    instance_identity: instance_id,
    ..Default::default()
};
let sources = RedisJobSources::primary(client.clone())?;
let running = RedisJobPlan::new()
    .register(definition.clone(), handler)?
    .prepare_sources(sources, config)
    .await?
    .start()
    .await?;
let payload = JobPayload::new(
    br#"{"account":"42"}"#.to_vec(),
    JobWireCodec::Json,
    "wallet-sweep",
);
let outcome = running
    .control("primary")?
    .trigger(&definition, "settle-42", &payload)
    .await?;
```

从 `ManualFireOutcome::Fired` 或 `Adopted` 取 `run_id`。`NotFound` 和 `StateMismatch` 需要核查定义和状态。若宿主已持有 `JobRepository`，先 `confirm_layout`、`register(&definition, 0)`，仅在 `Registered` 或 `Adopted` 后调用 `manual_fire(&definition, "settle-42", &payload)`。这一入口不启动执行器。

### Go

导入 `fmt` 和 `nasa/nadis/job`。下例是返回 `(string, error)` 的方法体，`ctx` 带有限截止时间。`client` 使用 go-redis 直连或 Cluster 客户端，启用 `ContextTimeoutEnabled`，配置正的拨号、读写和连接池超时，设置 `MaxRetries: -1`。Cluster 另设 `MaxRedirects: -1` 和 `DisableRoutingPolicies: true`。

```go
sources, err := job.NewSources([]job.SourceConfig{
	{
		Qualifier:   "primary",
		Client:      client,
		MaxInFlight: 16,
	},
})
if err != nil {
	return "", err
}
source, err := sources.Source("primary")
if err != nil {
	return "", err
}
layout, err := source.NewLayout(job.LayoutConfig{
	Namespace:         "billing",
	ShardCount:        64,
	FanoutBucketCount: 32,
	ProtocolVersion:   1,
	DispatchGroup:     "redis-job-executor",
	PubSubMode:        job.PubSubSharded,
})
if err != nil {
	return "", err
}
profile, err := layout.NewRuntimeProfile(job.DefaultRuntimeConfig())
if err != nil {
	return "", err
}
if err := profile.Confirm(ctx); err != nil {
	return "", err
}
space, err := layout.Keyspace()
if err != nil {
	return "", err
}
cfg := job.DefaultDefinitionConfig("wallet-sweep")
cfg.WorkerName = "wallet-sweep"
cfg.SchemaID = "wallet-sweep"
definition, err := space.NewDefinition(cfg)
if err != nil {
	return "", err
}
reg, err := layout.Register(ctx, definition, 0)
if err != nil {
	return "", err
}
if reg.Code != job.RegistrationCreated && reg.Code != job.RegistrationAdopted {
	return "", fmt.Errorf("registration rejected (%v)", reg.Code)
}
payload, err := job.NewPayload(job.PayloadConfig{
	SchemaID: "wallet-sweep",
	Codec:    job.WireCodecJSON,
	Bytes:    []byte(`{"account":"42"}`),
	MaxBytes: job.MaxPayloadBytes,
})
if err != nil {
	return "", err
}
out, err := profile.ManualFire(ctx, definition, "settle-42", payload)
if err != nil {
	return "", err
}
if out.Code != job.ManualFireCreated && out.Code != job.ManualFireAdopted {
	return "", fmt.Errorf("trigger rejected (%v)", out.Code)
}
return out.RunID, nil
```

执行节点还应调用 `profile.ProbeCapabilities(ctx)`，绑定 Handler，按角色创建 `RuntimeNode` 并调用 `Run`。退出时先 `StopAdmission`，再 `Wait` 等执行结束后关闭依赖。仅执行上面的提交代码不会启动消费循环。

## 多个 Redis 数据源

把数据源标识当作任务身份的一部分。以 `primary` 和 `archive` 为例，三个进程都将同一个标识绑定到同一份数据。两个标识可以指向同一实例或不同实例。即使共用命名空间，同名任务使用相同的 `requestId` 也会在两边各自登记。重试时必须保留原数据源。切换到另一个源提交会创建独立任务。

共享来源名保留大小写、连字符、下划线和点。`east-1` 与 `east1`、`orders` 与 `Orders` 分别是不同来源。
原文最多 1,024 字节，仅可去掉外侧普通 ASCII 空格。规范名称为 1 至 128 个 ASCII 字符，首字符为字母或数字，其余还允许 `.`、`_`、`-`。

默认来源统一写 `primary`。不要把它的大小写变体、以 `RedisProxy` 结尾的任何拼写（忽略后缀大小写）或小写 `default` 登记成独立来源。
Java 调度器可在本地把 `PRIMARY`、`redisProxy` 解析成 `primary`，把 `ledgerRedisProxy` 解析成 `ledger`。Rust 仅在 `RedisJobSources::insert` 和 `register` 的资源绑定入口把 `default` 映射为 `primary`。
Go 和 Rust 的共享标识校验拒绝保留别名。若已有任务使用保留名，请先停止该来源的新增调度、排空在途任务并核对旧数据，再让各端统一使用不冲突的名称。修改名称不会迁移既有 Redis 键。

Java 逐源配置优先匹配已登记来源的完整拼写。例如 `nasa.redis.job.sources.east-1.enabled=false` 只关闭已登记的 `east-1`，同样已登记的 `east1` 仍可用。无法唯一归属的配置别名会阻止相关来源启动，改用精确来源名即可。

在 Go 和 Rust 中分别按原名登记 `east.1` 和 `east_1`。Java 同时登记这两个来源时，环境变量 `NASA_REDIS_JOB_SOURCES_EAST_1_ENABLED` 无法区分它们，两个来源都拒绝启动。
请移除该变量，在配置文件中写 `nasa.redis.job.sources[east.1].enabled=false`，这样只关闭 `east.1`。
命名空间同样受此限制。Spring 组合属性源按子源顺序逐字段查找。即使子源只能按名查询，若 `east.1` 与 `east_1` 都读到同一个 `NASA_REDIS_JOB_SOURCES_EAST_1_NAMESPACE` 值，Java 也会拒绝启动这两个来源。请移除该变量，在能列出原始键的属性文件中分别设置 `nasa.redis.job.sources[east.1].namespace` 和 `nasa.redis.job.sources[east_1].namespace`，并在 Go、Rust 中使用对应的原名和命名空间。
关闭默认来源可用 `nasa.redis.job.sources.primary.enabled=false` 或环境变量 `NASA_REDIS_JOB_SOURCES_PRIMARY_ENABLED=false`。普通属性中的 `PRIMARY` 会被忽略。
Java 按字段使用最高优先级配置层提供的值，包括只能按名称查询的 Spring 属性源。例如高层已指定 `nasa.redis.job.sources.ledger.enabled` 时，低层启停别名的取值冲突不影响 `ledger`。低层仍能提供高层未设置的 `namespace`。

在三端登记来源时保留相同的大小写和下划线。Java 按名查询时先用登记原名。例如，`nasa.redis.job.sources.ArchiveEast.enabled=false` 禁止启动 `ArchiveEast`，`nasa.redis.job.sources.north_1.namespace=finance` 将 `north_1` 的任务写入 `finance`。Go 和 Rust 访问这些任务时也要使用 `north_1` 和 `finance`。若按名查询无法区分多个同形来源，请改用能列出原始键的属性源并分别配置。
生效层的同一字段存在冲突时，请保留唯一值或在同层用精确来源名指定该字段。配置优先级不能消除来源身份的歧义。

| 端 | 绑定与调用 |
| --- | --- |
| Java | 为两个源登记 `RedisProxy`，启用 `@EnableRedisJob` 和 `nasa.redis.job.enabled=true`。分别用 `@RedisJob(qualifier = "primary", name = "billing")` 和 `@RedisJob(qualifier = "archive", name = "billing")` 标注处理方法。用 `RedisJobSchedulers.scheduler("archive").triggerJson("billing", requestId, payload)` 选择归档源。逐源命名空间用 `nasa.redis.job.sources.archive.namespace`。 |
| Rust | 两个 `RedisConfig.qualifier` 分别与来源一致。用 `RedisJobSources::new().insert("primary", primary)?.insert("archive", archive)?` 建表。两份定义分别调用 `.qualifier("primary")` 和 `.qualifier("archive")`，注册到同一个计划后调用 `prepare_sources` 和 `start`。由 `running.control("archive")?` 触发，`running.query("archive")?` 查询。 |
| Go | 把两份含 `Qualifier` 和对应 `Client` 的 `job.SourceConfig` 一起传给 `job.NewSources`。分别调用 `sources.Source("primary")` 和 `sources.Source("archive")`，检查错误后各自创建布局、定义、运行参数和节点。用归档源的 `profile.ManualFire(ctx, definition, requestID, payload)` 提交。 |

Rust 的任务定义、键空间和客户端须使用相同的 `qualifier`。手工组合普通仓库与 Fanout 仓库或注册表时，还需对齐命名空间、分片数与桶数。错绑会返回 `JobError::SourceMismatch`。批量触发在发送前检查整批。底层扫描器和监视器的本地登记没有返回值，混入其它来源定义后必须按源重建，下一次扫描或对账会拒绝执行。三端均需自行确认各自配置的实际 Redis 地址指向同一份数据。

各源分别对齐布局和运行参数。Java 的 Bean 别名只用于 Java 本地查找，跨端统一使用 `archive`。遇到未知来源、来源禁用或绑定不一致时停止提交，禁止回退到其它源。暂停、排空、心跳、租约与分片完成均按来源处理。按来源检查监控和积压，保留其它来源的服务。共用同一个 Redis 实例会共用它的故障范围。

## 让三端共同调度一个任务

在手工示例的定义上选用下面一行，三端使用相同的任务名、Worker、schema、调度参数和修订号。变更已有手工定义时三端一致提高定义修订号。相同修订号对应不同内容会使调度进入冲突状态。

| 调度方式 | Java 定义构造器 | Rust 定义构造器 | Go 的 `DefinitionConfig` |
| --- | --- | --- | --- |
| UTC 每分钟整点 | `.cron("0 * * * * *", ZoneId.of("UTC"))` | `.cron("0 * * * * *", "UTC")?` | `Cron` 设为 `"0 * * * * *"`，`Zone` 设为 `"UTC"` |
| 固定频率一分钟 | `.fixedRate(Duration.ofMinutes(1))` | `.fixed_rate_ms(60_000)` | `FixedRateMillis` 设为 `60_000` |
| 完成后延迟一分钟 | `.fixedDelay(Duration.ofMinutes(1))` | `.fixed_delay_ms(60_000)` | `FixedDelayMillis` 设为 `60_000` |

Java 使用 `java.time` 的 `ZoneId` 和 `Duration`。Rust 将 `.manual()` 换成所选调度方式。Go 使用 `definition.NextFireAt(redisNowMillis)` 计算首次逻辑时刻，把结果传给 `layout.Register` 的第三个参数。Java 和 Rust 由注册流程计算首个时刻。启动各端执行器后由调度器触发，处理器应能接收没有手工参数的定时任务。

固定频率沿逻辑时间推进。固定延迟在终态后从 Redis 时间重新计算。错过调度后执行的 `MISFIRE` 仍须为同一修订、已启用的固定延迟定义重挂下一次调度。重试等待、手工触发、已暂停的定义和旧修订不能改写该锚点。

三端对共同的 Redis 原子操作使用相同的 Lua 资源。客户端负责选择调用所需的键、参数和回执格式。部分操作有基础与扩展两种调用，扩展请求还会校验执行身份和持久快照。应通过对应客户端调用，不能省略校验参数或自行拼接另一端的脚本调用。

租约截止点以 Redis 的时间为准。即使所有者和令牌尚未被替换，到达截止点后也不能续租。记录中的截止点必须与到期索引一致。Rust 和 Java 的基础单项和批量协议用 `STALE_OWNER` 表示已失权，用 `STATE_MISMATCH` 表示到期索引缺失或与记录不符。批量回执须逐项检查。Go 的扩展续租会进一步校验执行合同，明确的到期拒绝码为 `LEASE_EXPIRED`。失权后停止外部写入，等待恢复流程取得新的执行权。

普通任务的重试和串行交接由可见性索引推进。Go 的 `OrdinaryNode` 和 `RuntimeNode` 收到确定的完成提示后提前复查本分片。独立调用 `FinishRun` 的宿主仍须自行安排扫描。上一执行器失联时，接管必须等 Redis 确认租约到期，新执行器使用更高的 attempt token。外部系统应拒绝旧令牌，并按稳定的业务键去重。

## Fanout 的互通范围

三端以兼容执行器快照冻结成员，将分片投递给指定执行器。目标声明为 `FANOUT_ONLY`，并对齐 Worker、schema、编码和合同修订号。通知只用于唤醒，持久接收、领取和完成是不同状态。执行器失去租约或令牌后应停止产生外部写入，重投时按稳定的 `executionKey` 去重。

| 端 | 在有效根任务上下文中提交分片 |
| --- | --- |
| Java | 从 `context.fanout(worker)` 开始，调用 `partition(items, RedisJobPartitioners.balanced())`，再调用 `dispatch()` |
| Rust | 用 `context.fanout(worker)?` 创建构造器，传入与快照对应的 `shards(payloads)`，再 `dispatch().await?` |
| Go | 先 `Execution.PrepareFanoutRoot`，再由 `RuntimeProfile` 执行 `BeginFanout`、`AddFanoutShards`、`CommitFanout` 和 `MarkFanoutRootWaiting`，按阶段检查回执 |

Go 处理 Rust 或 Java 创建的批次时，先核实原提交事件、冻结快照、已发布分片、当前收件、目标登记和仍在等待的普通根。通过后可直接领取原生首投，重复唤醒不会提前开放业务重试。原生批次不需要补写 `deliveryRootProof`。Go 创建的批次仍须保留该证明和摘要。缺少原消息、出现未完成的提交或证据相互矛盾时，停止接单并核查原批次。三端处理同一批次时，按各自的 `executionKey` 识别分片。

同一来源和命名空间内，Fanout 的取消与回收只交给一种兼容的协调器实现。各端对取消状态、清理游标和载荷回收阶段的处理有差异。尤其不要让 Go 的 `CLEANING`、`CLEANED` 流程与 Java 或 Rust 协调器并行推进同一批次。切换时先停旧协调器，核对未完批次与清理进度，必要时隔离命名空间。RedisJob 的脚本拆分和入参可能不同，不要跨端替换脚本。

## 共享 nonce 计数凭证

三个示例分别操作同一 Hash 和同一 ZSET。示例使用尚未使用的业务键、独立的 nonce。先写入的一端得到首次值，另外两端按任意顺序重试应得到相同值。

1. 选择 Java 共享协议，Rust 用 `LegacyV1`，Go 用 `NonceLegacyV1`。`RustV2` 只供 Go 与 Rust 配对。Java 的默认来源 `primary` 对应 `RedisProxy.getQualifier()` 的结果 `redisProxy`，自定义 `orders` 对应 `ordersRedisProxy`。Rust 和 Go 显式将布局标识设为该规范值。RedisJob 的来源名仍是 `primary`。
2. 共享前缀 `rpidem`、7 天凭证窗口、1 天桶宽和 256 个账本分片。三端必须选择相同的有效布局。所有主节点都支持 `HPEXPIRE` 时可用字段过期，否则统一使用时间桶。自动选择也要核对实际布局。时间桶按整桶回收，凭证可能保留至窗口结束之后。已有布局冲突时先核对标记，不能靠改名绕过。
3. 键、Hash 字段和 ZSET 成员使用一致的 UTF-8 字节。Java 的 key、hash key 和 value 序列化器可使用 `StringRedisSerializer`。空串和纯 Unicode 空白 nonce 会被拒绝。有效 nonce 周围的空白参与判重。

### Java 计数

在 `RedisProxy` 上先传增量，再传 nonce。Spring 的计数配置前缀是 `nasa.redis-proxy.idempotent-counter`。

```java
long value = proxy.hDecrByIdempotent("wallet:{42}", "available", 0L, "order-42");
double score = proxy.zIncrByIdempotent("rank:{42}", "alice", -1e-25, "rank-42");
```

### Rust 计数

启用 `redis`，在连接前配置账本。`url` 是 Redis 连接地址。多个操作共用该客户端。

```rust
use nasa::redis::{CompatibilityProfile, RedisClient, RedisConfig, idempotent};

let mut cfg = RedisConfig::new(url, "primary", CompatibilityProfile::LegacyV1);
cfg.idempotent_counter = Some(idempotent::IdempotentCounterCfg {
    layout_marker_id: "redisProxy".into(),
    ..Default::default()
});
let client = RedisClient::connect(cfg).await?;
let value = client
    .h_decr_by_idempotent("wallet:{42}", "available", 0, "order-42")
    .await?;
let score = client
    .z_incr_by_idempotent("rank:{42}", "alice", -1e-25, "rank-42")
    .await?;
```

### Go 计数

导入 `fmt` 和 `nasa/nadis`，在返回 `error` 的方法中准备计数器并复用。Go 先传 nonce，再传增量。

```go
cfg := nadis.DefaultNonceCounterConfig()
cfg.Profile = nadis.NonceLegacyV1
cfg.LayoutMarkerID = "redisProxy"
counter, err := nadis.PrepareNonceCounter(ctx, client, cfg)
if err != nil {
	return err
}
balance, err := counter.HDecrBy(ctx, "wallet:{42}", "available", "order-42", 0)
if err != nil {
	return err
}
score, err := counter.ZIncrBy(ctx, "rank:{42}", "alice", "rank-42", -1e-25)
if err != nil {
	return err
}
fmt.Println(balance.Code, balance.Value, score.Code, score.Value)
return nil
```

| 操作 | Java | Rust | Go |
| --- | --- | --- | --- |
| String 加减 | `incrementIdempotent` / `decrementIdempotent` | `incr_by_idempotent` / `decr_by_idempotent` | `IncrBy` / `DecrBy` |
| Hash 加减 | `hIncrByIdempotent` / `hDecrByIdempotent` | `h_incr_by_idempotent` / `h_decr_by_idempotent` | `HIncrBy` / `HDecrBy` |
| ZSET 加分 | `zIncrByIdempotent` | `z_incr_by_idempotent` | `ZIncrBy` |

### 结果、权限和重试

- Hash 首次减零会登记凭证。字段缺失时创建值 `0`，已有整数保持原值。假设首次得到 `0`，用另一 nonce 加 `9` 后，重放 `order-42` 仍返回 `0`，实际余额为 `9`。方向和增量不参与判重，每笔新业务都要另分配 nonce。
- ZSET 示例的首次分数为 `-1e-25`。同一布局的三端使用相同 Lua。除写入和账本权限外，ZSET 需要 `ZSCORE`，当 Lua 从后端读到数值零时还需 `ZRANK` 和 `ZCOUNT` 来区分真实零与极小分数。权限不足可能在写入前被拒绝。
- `DUPLICATE` 返回首份凭证。`APPLIED_TTL_MISSING` 表示写入已经发生，需排查过期配置与权限。网络超时或管线回执不明时，按原 nonce 核实，切勿换号补写。超出凭证保留期或凭证被删除后，再次提交可能再次生效。历史凭证不从当前分数反推，发现不一致时按业务流水对账。

相关组件文档见 [Java](https://github.com/nasa-runtime/nasa-redis/blob/main/README.md) · [Rust](https://github.com/nasa-runtime/nasa-runtime-rust/blob/master/README.md) · [Go](https://github.com/nasa-runtime/nasa-runtime-go/blob/master/README.md)。
