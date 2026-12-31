## `#[resource]` 字段属性

`#[resource]` 用在 `#[nasa::compoment]` 的具名字段上，由组件宏读取。启用 `nasa` 的 `application` feature
即可使用字段注入。应用组件输出 `Arc<组件类型>`，`#[nasa::compoment(name = "...")]` 设定该输出的资源名。

| 字段声明 | 查找规则 |
| --- | --- |
| `#[resource] value: T` | 读取无名 `T`，缺席时拒绝启动 |
| `#[resource(name = "orders")] value: T` | 读取名称为 `orders` 的 `T` |
| `#[resource(required = false)] value: Option<T>` | 无名 `T` 存在时注入 `Some`，缺席时为 `None` |
| `#[resource(name = "orders", required = false)] value: Option<T>` | 按指定名称可选地读取 `T` |

匹配键是实际 Rust 类型和可选名称。字段名只用于诊断，`default` 是普通具名键。`T` 必须实现
`Clone + Send + Sync + 'static`。组件保存克隆后的句柄，例如 `ProducerLane` 或 `Arc<RedisClient>`。
登记 `Arc<Concrete>` 时，字段须使用同一类型。要注入 `Arc<dyn Trait>`，先将共享对象转换为该接口再登记。
可选字段须显式写 `required = false`，并使用单层 `Option<T>`。目录冲突、资源失效或构造失败仍会报告错误。

默认构造会给没有 `#[resource]` 的字段取 `Default::default()`。需要显式构造时使用
`#[nasa::compoment(factory = build)]`，异步工厂按字段声明顺序接收带标记的字段并返回
`ApplicationResult<组件类型>`，其余字段由工厂初始化。带 `#[cfg(...)]` 的字段应直接书写
`#[resource]`，让字段与依赖在相同条件下生效。组件依赖由声明字段表达，宿主按依赖顺序构造。

## 手动登记与装配时点

- **Service** 在 `#[nasa::application(...)]` 的 UserHook 内调用 `app.register(value)?` 发布无名键，
  调用 `app.register_named(name, value)?` 发布具名键。登记须在 Hook 返回前完成。随后宿主完成全部
  Prepare，检查、构造并发布组件图，然后执行 initializer。先前已由 Start 发布的能力可在 UserHook 中
  取得，例如用 `app.kafka("orders")?.producer_lane("default")?` 选择并登记 Kafka 生产通道。
- **Batch** 在工作负载开始前就完成 Prepare、字段装配和静态 initializer。工作负载内的
  `app.register` 仍可供该工作负载后续查找，但本轮已装配组件不会重新注入。需要作为 Batch 装配输入时，
  使用内置配置提供者、`#[compoment]` 工厂，或由宿主组件在 Start/Prepare 通过上下文登记。
- **initializer 和运行期** initializer 可以读取已发布的组件。它登记的新资源可供后续阶段查找，
  已完成的本轮字段装配不会重跑。UserHook 关闭后，`app.register` 和 `app.register_named` 拒绝登记。
- **关闭权** 通过 `app.register_managed` 或 `app.register_named_managed` 登记的资源携带异步关闭责任，
  字段注入会拒绝这种条目。需要注入时，将可克隆、无关闭权的使用句柄以普通资源另行登记；
  保持一个明确的关闭 owner。`app.resource` 和 `app.named_resource` 返回借用守卫，需要跨异步任务
  使用时先克隆句柄并归还守卫。

下面的 Service 示例使用无名键、具名键和可选键。配置中设置 `application.mode: service`。

```rust,ignore
use std::sync::Arc;

use nasa::Application;

struct Limits {
    max_batch: usize,
}

#[nasa::compoment(name = "order-service")]
struct OrderService {
    #[resource]
    limits: Arc<Limits>,
    #[resource(name = "orders")]
    queue: Arc<str>,
    #[resource(name = "shadow", required = false)]
    shadow_queue: Option<Arc<str>>,
}

#[nasa::application]
async fn main(app: Application) -> anyhow::Result<()> {
    app.register(Arc::new(Limits { max_batch: 64 }))?;
    app.register_named("orders", Arc::<str>::from("orders-live"))?;

    let ready = app.clone();
    app.serve_when_ready("serve-orders", move |stop| async move {
        let service = ready
            .named_resource::<Arc<OrderService>>("order-service")
            .await?
            .clone();
        println!(
            "{}: batch={}, shadow={:?}",
            service.queue, service.limits.max_batch, service.shadow_queue,
        );
        stop.cancelled().await;
        Ok(())
    })
    .await?;
    Ok(())
}
```

## 内置组件与已发布的资源类型

下表列出 Application 直接发布到资源表的公开类型。应用同时启用 `application` 和相应门面 feature，
按需声明组件并启用实例。表中给出的名称用于 `#[resource(name = "...")]`。已启用 feature 但未配置
对应实例时，该实例的键仍然缺席。

| 来源与条件 | 直接可注入的字段类型 | 名称与发布时点 |
| --- | --- | --- |
| 数据库；声明 `"db"`，启用对应的 `tx`、`tx-pgsql`、`tx-sqlite` 或 Mapper feature | `nasa::tx::MySqlPool`、`nasa::tx::pgsql::PgPool`、`nasa::tx::sqlite::SqliteDataSource` | 使用 datasource 名，单源使用具名 `default`。Start 发布常规池，延迟接管的默认池在 Prepare 发布；DI 装配前须完成迁移门禁 |
| 数据库目录；取决于实际启用的数据库模式 | `Arc<DataSourceCatalog>`、`Arc<DataSourceRegistry>`、`Arc<PgDataSourceRegistry>`、`Arc<SqliteDataSourceRegistry>`，分别由启用的 `nasa::tx`、`tx::pgsql` 或 `tx::sqlite` 门面导出 | 实际发布的 catalog 和各驱动 registry 使用无名键。业务访问具体来源时使用具名池、文件数据源或 Mapper |
| Redis 连接；`redis`，声明 `"redis"` | `Arc<nasa::redis::RedisClient>` | 使用来源名；`primary` 也以 `default` 发布。在 Start 建连后发布 |
| Redis Proxy；`redis`，Service，配置 `redis_proxies.<name>` 并在 UserHook 调用 `configure_redis_proxy` | `nasa::application::ManagedRedisProxy` | 使用 Proxy 计划名，Prepare 发布。业务发布等待 Service Ready |
| Redis AutoPipeline；`redis`，配置 `redis_pipelines.<name>` | `nasa::application::ManagedRedisPipeline` | 使用 Pipeline 计划名，Prepare 发布。Service 等待 Ready，Batch 工作负载开始前开放微批入口 |
| Redis 选主；`redis`，Service，配置 `redis_leaders.<name>` | `nasa::application::ManagedRedisLeader` | 使用选主计划名，Prepare 发布；使用时遵守 Ready 与租约检查 |
| Redis Snowflake；`redis`，配置 `redis.snowflake.<name>` 及已初始化的 namespace | `Arc<nasa::redis::snowflake::ManagedSnowflake>` | 使用发号计划名，Start 领取完成后发布 |
| Redis 分区；`redis`，Service，在来源上启用 `partition.enabled` 并调用 `configure_redis_partition` | `nasa::application::ManagedRedisPartitionPublisher` | 使用 Redis 来源的 canonical 名称，例如 `primary`，Prepare 发布；Service Ready 后可发布 |
| 独立 Partition Runner；`partition`，声明 `"partition"` 并提交计划 | `nasa::application::PartitionApplicationHandle` | 使用 Runner 名，默认 Runner 另有无名键，Prepare 发布 |
| REST 出站；`rest-discovery` 或 `rest-client`，配置 `rest_clients.<name>` | `Arc<nasa::discovery::rest::RestDiscoveryClient>` | 使用 REST 客户端名，Prepare 发布 |
| TLS HTTP 出站；`secret-http`，配置 `http_clients.<name>` | `nasa::application::ManagedHttpClient` | 使用 HTTP 客户端名，Prepare 发布 |
| 原生 TCP 帧出站客户端；`ws-client`，配置 `ws_clients.<name>` | `nasa::application::ManagedWsClient` | 使用出站客户端名，Prepare 发布；Service 等待 Ready，Batch 工作负载前放行发送 |
| Kafka Schema Registry；`kafka-schema-registry`，配置 `schema_registries.<name>` | `Arc<dyn nasa::kafka::SchemaRegistryClient>` | 使用 Registry 名，Prepare 发布；独立于 Kafka 消费组件 |
| Redis 分组缓存；`cache` 与 `redis`，配置 `grouped_caches.<name>` | `nasa::application::ManagedGroupedCache` | 使用分组缓存名，Prepare 发布 |
| 对象存储；`object-store`，配置 `object_stores.<name>` | `Arc<dyn nasa::object::ObjectStore>` | 使用存储计划名，Prepare 发布 |
| 幂等存储；`idempotency-mysql`、`idempotency-pgsql` 或 `idempotency-redis`，配置 `idempotency_stores.<name>` | `Arc<dyn nasa::idempotency::IdempotencyStore + Send + Sync>` | 使用存储计划名，Prepare 发布 |
| 事务审计；`audit` 或 `audit-pgsql`，配置 `audit_sinks.<name>` | `Arc<dyn nasa::audit::TransactionalAuditSink>` | 使用审计计划名，Prepare 发布；写入遵守原数据源与事务约束 |
| 指标资源；`grafana`，按观测配置启用资源采样或出口 | `Arc<nasa::grafana::observability::resources::ResourceCollector>`、`Arc<nasa::grafana::observability::Exporter>` | 已启用实例分别使用无名键，Start 发布；用于观测 |
| 自定义业务组件、SQL Mapper、声明式 REST | `#[compoment]` 产生 `Arc<组件类型>`；`#[Mapper(resource)]` 和 `#[rest_client(resource)]` 产生 `Arc<生成的 Client>` 与 `Arc<dyn 业务接口>` | 按提供者的 `name` 查找，未指定则用无名键；具体 Client 和接口别名共享同一实例 |

Mapper 和声明式 REST 的 `resource` 入口可用 `name` 设置注入键。
Mapper 的 `datasource` 仍选择数据库，REST Mapping 的 `qualifier` 仍选择发现连接。
例如 `#[Mapper(resource, name = "order-store", datasource = "orders")]` 生成具名
`order-store` 的接口与具体 Client，字段写 `#[resource(name = "order-store")]`。

## 通过显式登记注入的能力

`#[resource]` 也能引用上表以外的业务对象，只要在装配前按同一字段类型和名称登记可克隆的使用句柄。

- **Kafka 生产端**。启用 `kafka` 并声明 `"kafka"`。在 UserHook 选择 `app.kafka(client)?.producer_lane(lane)?`，
  用 `register_named` 登记 `ProducerLane`，字段使用同名 `ProducerLane`。client 名来自 `kafka.client_name`
  或 `kafkas` 的映射键，lane 名来自该 client 的生产通道，资源名由业务选择。需要健康、查询或领域控制时可
  按需显式登记 `KafkaHandle` 或只读管理句柄。
- **MySQL Outbox 写入端**。启用 `outbox`。在 Service UserHook 中用
  `app.register(nasa::outbox::MySqlOutbox::new())?` 登记默认库句柄，字段写
  `#[resource] outbox: nasa::outbox::MySqlOutbox`。指定库时可调用
  `app.register_named("events", nasa::outbox::MySqlOutbox::with_datasource("orders")?)?`，
  字段改用 `#[resource(name = "events")]`。`events` 是注入键，`orders` 是写入和投递应绑定的数据源。
  独立投递计划也在同一 UserHook 调用 `app.configure_outbox(plan)?` 提交。Prepare 按数据源安装
  租户配额和分片路由，使用这些策略的写入应放在 initializer 或后续阶段。先在事务外准备表并核对
  业务表和事件表的 InnoDB 引擎，再在同源事务中调用 `append_transactional`。租户事件须用
  `append_transactional_with_context` 传入受信身份，设限租户须先对账。登记句柄不会创建表，
  dispatcher 到 Ready 验表成功后才启动。
- **PostgreSQL Outbox 写入端**。启用 `outbox-pgsql`，在 Service UserHook 内登记
  `app.register(nasa::outbox::pgsql::PgOutbox::new())?`，默认库字段写
  `#[resource] outbox: nasa::outbox::pgsql::PgOutbox`。若写入 `orders` 数据源，改用
  `app.register_named("events", nasa::outbox::pgsql::PgOutbox::with_datasource("orders")?)?`，
  字段写 `#[resource(name = "events")] outbox: nasa::outbox::pgsql::PgOutbox`。独立投递计划在
  同一 UserHook 用 `app.configure_outbox(plan.with_datasource_ref("orders")?)?` 绑定同一数据源。
  Prepare 核对完整路由与租户配额，冲突会在组件工厂执行前终止。业务在 initializer 或运行期使用
  同源 PostgreSQL 事务，设限租户先完成账本对账，再通过 `append_transactional_with_context`
  写入。登记写入句柄不会自动建表或开始投递。
- **发现与出站 gRPC**。`app.discovery()?` 提供 `DiscoveryDirectory`；按逻辑连接选择可共享的 REST 客户端，
  或启用 `grpc-discovery` 后用 `grpc_factory` 获取 `DiscoveryGrpcFactory`，再登记所选句柄。客户端使用固定的
  发现连接和服务别名。业务自建的仓储、API 客户端或其他适配器使用相同的登记方式。
- **运行期能力**。Outbox、Saga、RedisJob 门面、入站 WS 发送器和 gRPC listener 观察对象在 Ready 发布，
  业务通过 `app.outbox()`、`app.saga()`、`app.redis_job()`、`app.ws_sender()`、`app.grpc()`
  等入口取得。需要在启动构造时共享这些能力，可注入受控业务门面，由门面在调用时检查运行态。
  Web、配置中心、日志、普通缓存观测、鉴权与调度也走各自的入口；Redis 普通 Stream 和 Pub/Sub、Kafka
  消费端使用原组件的回调登记。组件名、配置键与公开 getter 的存在本身不创建资源键。

Redis Proxy 与 Kafka 可以同时作为同一个业务组件的字段。

```rust,ignore
use nasa::application::{Application, ManagedRedisProxy};
use nasa::kafka::ProducerLane;

#[nasa::compoment]
struct OrderTransport {
    #[resource(name = "order-proxy")]
    proxy: ManagedRedisProxy,
    #[resource(name = "order-events")]
    producer: ProducerLane,
}

impl OrderTransport {
    async fn enqueue_order(&self, order_id: &str) -> anyhow::Result<String> {
        Ok(self.proxy.publish("orders", "created", &order_id).await?)
    }

    async fn publish_order_event(&self, order_id: &str) -> anyhow::Result<()> {
        self.producer
            .publish_raw("orders.created", order_id.as_bytes())
            .key(order_id)
            .send()
            .await?;
        Ok(())
    }
}

#[nasa::application("redis", "kafka")]
async fn main(app: Application) -> anyhow::Result<()> {
    app.configure_redis_proxy("order-proxy", |proxy| {
        proxy.register::<String, _, _>("orders", "created", |orders| async move {
            for order in orders {
                println!("收到订单 {order}");
            }
            Ok(())
        });
    })?;

    let lane = app.kafka("orders")?.producer_lane("default")?;
    app.register_named("order-events", lane)?;
    Ok(())
}
```

示例的 YAML 配置如下，连接地址应指向实际运行的 Redis 和 Kafka。

```yaml
application:
  mode: service

redis:
  url: redis://127.0.0.1:6379
  profile: RustV2
  namespace: order-service

redis_proxies:
  order-proxy:
    enabled: true
    redis_ref: primary
    stream: order-proxy-events
    group: order-workers

kafkas:
  orders:
    bootstrap_servers: "127.0.0.1:9092"
    group_id: order-service
    container:
      consumers: disabled
```

`order-proxy` 是 Proxy 配置键，`orders` 是 Kafka client 名，`order-events` 是 UserHook 登记的
注入键，`orders.created` 是 Kafka topic。在 Ready 后用 `app.resource::<Arc<OrderTransport>>().await?.clone()` 获取组件并调用业务方法。
Redis 返回 stream entry ID，Kafka 返回生产端投递结果，两者都不表示下游已经完成业务处理。

[应用容器使用指南](https://github.com/nasa-runtime/nasa-runtime-rust/blob/master/napp/README.md#资源注入)
