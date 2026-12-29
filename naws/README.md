# naws

**`naws` 是受管 TCP/WebSocket 协议宿主与长连接消息框架。** 它统一拥有监听、连接容量、首次认证期限和可等待的关闭，应用不必另建一套接流及任务排空循环。

应用可选择内置 NASA wire codec、endpoint/handler、鉴权、背压、心跳与可选 Redis/Kafka 集群 transport；也可通过 `ServerBuilder::protocol_handler` 接管原始连接，自行实现协议与身份授权。两种接入路径的责任不同，见[应用协议宿主](#应用协议宿主)。

原生 TCP `Client` 也可单独用于出站连接：Application 的 `ws-client` feature 按名称拥有首连认证、
统一启动许可、重连健康和全部连接子任务的退出责任，无需入站 listener。Service 与 Batch 均可发送，
协议与生命周期边界见[出站 Client](#原生-tcp-client-与-application)。

业务项目通过门面开启 `ws`：

```toml
[dependencies]
nasa = { version = "2.0.6", features = ["ws"] }
```

## 服务端

启用 `application,ws` 并声明 `#[nasa::application("ws")]` 时，通过 `app.configure_ws` 提交鉴权与
endpoint 定制，由组件统一拥有监听、会话排空和关闭。业务一次性收尾可在 UserHook 使用
`register_graceful_shutdown`；其执行晚于入站会话收口，不能再依靠这些会话发送必须成功的最后一条消息，
也不应重复关闭受管 server。确有最终通知需求时，应放在会话自身的可确认协议或排空合同中。

以下为独立服务端装配，调用方持有 `RunningServer` 并负责显式等待有预算的关闭；不要与受管组件同时
创建相同 listener。

```rust
use nasa::ws::{AuthResult, Endpoint, Server};

async fn start() -> anyhow::Result<()> {
    let endpoint = Endpoint::builder("/ws")
        .on_event_async("ping", |_session, _payload| async move {
            // 处理客户端事件。
        })
        .build();

    let server = Server::builder()
        .addr("0.0.0.0:19091")
        .ws_addr("0.0.0.0:19092")
        .authorize(|_req, _ctx| async move {
            AuthResult::ok("uid-1001")
        })
        .endpoint(endpoint)
        .max_connections(50_000)
        .max_unauthenticated(1_000)
        .build()?;

    let running = server.bind().await?;
    tracing::info!(tcp = %running.local_addr, ws = ?running.ws_local_addr);
    Ok(())
}
```

## 同端口与宿主 listener

独立 TCP/WS 端口仍是默认行为。显式调用 `ServerBuilder::multiplex(true)` 时，主 listener 同时接收原生 TCP 与 HTTP/1.1 WebSocket 握手；编入 Socket.IO 能力时沿用同一 WebSocket 处理路径。此模式不允许再配置 `ws_addr`，且 `max_frame` 不超过 64 MiB，绑定前会拒绝歧义配置。

协议分类不消费字节、不按客户端长度分配缓冲，分类、握手和认证共享接入时确定的 `auth_timeout`。未知前缀、超时或停机关闭连接，未认证容量也覆盖分类阶段。它不提供 TLS 终止或任意 HTTP 服务。

宿主已有监听 socket 时，可把标准 `tokio::net::TcpListener` 传给 `Server::bind_suspended_on(listener)`。此调用接管所有权，不再次 bind；集群准备完成后返回尚未接流的 `RunningServer`，宿主完成自身准备再调用 `activate()`。`addr` 不重新覆盖移交 socket 的真实地址；此入口不接受额外 `ws_addr`。端口范围、自动分配、配额与对外地址发布由宿主负责。

`ServerBuilder::endpoint_registry()` 返回同一端点目录，后续注册/注销遵守既有会话代际清理。`SessionHandle::disconnect()` 关闭该连接的出站准入并通知协议循环退出；它不解释业务撤权原因，也不是等待连接任务排空的证明。完整服务退出仍需等待 `shutdown_graceful` 的结果。

## 应用协议宿主

`ServerBuilder::protocol_handler` 接管整条已接收连接，供有独立握手、帧布局或授权模型的应用使用。
框架传入 `TcpStream` 和 `server::ProtocolContext`，继续限制总连接数、未认证名额和首次认证时间，
并把处理器及通过 `context.spawn` 登记的子任务纳入服务关闭屏障。

```text
监听接纳 → 连接及未认证名额 → 固定认证截止点 → 应用协议任务
                                             ├─ 自行校验身份 → authenticated()
                                             └─ 有界读写与子任务 → 取消 → 实际退出
```

- `auth_deadline()` 从 accept 起算，HTTP Upgrade、协议分类和异步授权不能重新计时。
  `authenticated()` 只在期限内首次确认且未取消时成功；它释放首次认证名额，不建立应用的用户、路由或订阅权限。
- `peer_addr()` 是操作系统确认的 TCP 对端，不能把代理头当作该事实；可信代理身份由应用单独验证。
- 应用持续观察 `cancellation()`，并通过 `spawn` 登记读写或业务子任务。上下文结束会取消其连接，
  但登记任务仍必须实际结束，不能用父 future 已返回替代排空。
- 此路径不执行内置 Message、endpoint、bridge 或 relay；不能同时配置 naws 内置集群 transport。
  需要产品自己的控制或下行协议时，可另外使用具名 MQ 来源，但须自行维护权限和确认边界。
- `transport::Connection::accept_with_budget` 可在分配前共用接收容量；共享正文切片保留预算到最后一个 owner 释放。
  它不限制整个进程 RSS，JSON 转换、WebSocket 掩码、TLS 和外部客户端仍可能复制。

受管应用在 UserHook 使用 `Application::configure_ws` 提交 builder 定制，由 napp 在接流前装配。
独立宿主使用 `bind_suspended`，或将已绑定 listener 移交给 `bind_suspended_on`，准备完成后再 `activate()`；
移交 listener 不会重新 bind，也不会决定对外地址、端口目录或业务路由。
完整说明见[协议接线](https://github.com/nasa-runtime/nasa-runtime-rust/blob/master/docs/protocol-hosting.md)。

## 发送消息

`RunningServer::sender()` 可向会话、用户、群组或 endpoint 发送消息。

```rust
let sender = running.sender().clone();
let msg = nasa::ws::Message {
    events: Some(vec![Some("notice".to_string())]),
    uids: Some(vec![Some("uid-1001".to_string())]),
    payload: Some(b"hello".to_vec()),
    ..Default::default()
};
let report = sender.send(&msg, nasa::ws::Mode::BitpackTlv);
tracing::info!(queued = report.queued, dropped = report.dropped, closed = report.closed);
```

## Endpoint 生命周期

原生协议和 Socket.IO 共用会话发布门。停机先撤销集群输入和本地接流，再调用传输通知器。封口后返回的认证结果无法登记会话、发送认证成功帧或启动 `on_connect`，已有会话也不会再接纳入站中继和业务回调。封口前已接纳的工作按各自的取消和排空规则收尾。

会话在认证时绑定端点快照。路由策略允许转发后、每次调用入站事件处理器前，以及异步工厂返回后登记任务前，服务端都复验宿主、会话和绑定代次。策略执行期间注销或替换发送方端点会阻止该消息继续中继。异步工厂若注销或替换自己的端点，服务端会直接释放它返回的 future，归还并发名额，并停止分派同帧后续事件。此前已登记的异步处理器仍可以继续执行，宿主停机时遵循服务的取消规则。

```rust
let endpoint = nasa::ws::Endpoint::builder("/trade")
    .on_connect(|session| {
        tracing::info!(sid = %session.id(), "connected");
    })
    .on_disconnect(|session| {
        tracing::info!(sid = %session.id(), "disconnected");
    })
    .on_event_inline("subscribe", |session, msg| {
        let _ = (session, msg);
    })
    .build();
```

## 客户端

```rust
let client = nasa::ws::Client::builder("127.0.0.1:19091")
    .endpoint("/ws")
    .token("demo-token")
    .auto_heartbeat(true)
    .build();

let auth = client.connect().await?;
client.send("ping", b"hello");
client.close_and_wait().await;
```

客户端的连接超时、重连退避以及服务端下发的心跳周期统一收敛到 1ms–365 天；零退避或极端
`Duration` 不会进入 Tokio timer。`NodeRegistry` 的 TTL 最长 365 天，墙钟回拨和极端观测时间戳
使用饱和差值判断，不触发整数溢出。

## 集群广播

开启 `redis` feature 后，可用 `RedisNotifier` 做跨节点 fan-out。生产集群必须使用稳定 `node_id` 和外部分配的 `Incarnation` fencing token，避免重启旧实例的迟到消息污染新实例。

装配入口在 Server builder 上：

```rust
let server = nasa::ws::Server::builder()
    .addr(cfg.tcp_addr)
    .cluster(cfg.node_id.clone(), std::sync::Arc::new(redis_notifier)) // 节点 ID + 广播 transport
    .cluster_incarnation(incarnation)                                   // 本次进程 boot id(fencing)
    .build()?;
```

`build()` 会校验:配了 `cluster` 必须同时给 `cluster_incarnation`,`node_id` 不能为空。

`cluster_ready_timeout` 从调用通知器启动方法前开始计时。就绪结果和计时器同时可读时，按超时处理。就绪对象释放后，集群还会在返回成功前复验截止时间。同步扩展需要自行保证及时返回，超时无法中断正在执行的同步代码。

通知器启动超时、启动调用或就绪轮询发生 panic 时，服务按启动失败处理。默认 `FailFast` 会返回监听错误，启用 `cluster_degraded(true)` 时，服务以降级状态启动。

`Sender::send` 与 `Sender::relay` 的报告反映已经完成的本地扇出。跨节点发布回调发生 panic 时，通知器通道增加 `publish_dropped`，独立数据通道增加 `data_rejected`。两者均保留本地报告，框架不会自动重发。通过 `RunningServer::cluster_stats` 可读取计数。

接收端的本地投递回调发生 panic 时，集群记录该次异常并继续接收后续消息。当前消息已经产生的本地副作用可能保留，集群不会重投该消息。

调用 `Cluster::shutdown` 或 `Cluster::shutdown_join` 后，该实例永久停止接收消息和启动新任务。
再次调用 `start` 或 `start_with_timeout` 会返回 `StartError::NotReady`，不会调用 `Notifier::start`。
`start_presence` 也不会再创建周期任务。重新上线时请创建新的集群实例并分配递增的 `Incarnation`。

自定义通知器应让 `start` 和就绪 future 的每次轮询尽快返回。停机时若其中一步正在执行，集群会等该步返回后再发出唯一一次停机通知，使这一步登记的传输任务也能收到通知。
就绪 future 返回 `Pending` 后无需等它就绪即可停机。后台任务应登记到 `Notifier::task_tracker` 提供的目录中，集群只能确认受跟踪任务已经退出。

`RunningServer::shutdown_graceful` 与 `Cluster::shutdown_join` 共用一个绝对截止时间。优雅停机在阻塞任务中调用通知器的同步扩展。
只有在截止时间前确认通知成功、任务目录查询完成且所有受跟踪任务已退出，才返回 `true`。
即使恢复调度时结果已经可读，超过截止时间的等待仍返回 `false`。可用新预算再次等待，已开始的同步操作会继续执行。
如果原运行时在执行前取消了停机通知或任务目录查询，新的等待者可以重新提交该操作。周期 presence 任务仍在退出时，新的等待者也能补交通知。集群会等通知和 presence 均结束后再查询传输任务目录。已调用过的通知和任务目录查询不会重复执行，包括扩展发生 panic 的情况。

路由与 fencing 的两条硬语义:

- **空目标列表 = 不发给任何节点,不是广播。** `publish_to(&[])`(以及元素全为空串的列表)在 wire 上
  编成"存在但为空"的 target 列表,接收端一律不投递。只有 `target_nodes` **缺省**才表示广播。
  否则"发给零个节点"会退化成"发给所有节点",路由原语失败开放。
- **incarnation 接收侧只接受 1 至 20 位 ASCII 十进制正数。** `Incarnation::from_epoch` 使用
  `{epoch:020}` 生成固定宽度文本。接收端在更新 fence 前拒绝超长值，防止异常大值永久抬高
  节点围栏并持续拒绝正常事件；tombstone 不依靠过期回收。

## 背压与安全

- `max_connections` 限制活跃连接总数。
- `max_unauthenticated` 限制慢握手/慢鉴权连接。
- `max_inflight_handlers` 和 `max_inflight_handlers_per_conn` 防止事件 handler 过载。
- 出站队列按条数和字节双限，队列满时按 `BackpressurePolicy` 丢弃业务帧，控制帧优先。

## YML 配置与使用

`nasa::ws::ServerConfig` 不是 `Deserialize` 目标，推荐应用定义自己的 `ws:` 段，再通过 builder
映射。这样可以把 `Duration`、背压枚举、鉴权回调和 endpoint 注册留在业务启动代码中。

完整示例：

```yaml
ws:
  addr: 0.0.0.0:19091
  ws_addr: 0.0.0.0:19092
  auth_timeout_ms: 5000
  heartbeat_timeout_ms: 60000
  max_frame_bytes: 16777216
  max_ws_message_bytes: 67108880
  outbox_cap: 256
  outbox_max_bytes: 67108864
  backpressure: drop_new
  max_inflight_handlers: 4096
  max_inflight_handlers_per_conn: 256
  max_connections: 100000
  max_unauthenticated: 4096
  cluster_degraded: false
  redis_notifier:
    uri: ${APP_WS_REDIS_URL}
    stream_key: myapp:ws:cluster
    read_block_ms: 5000
    read_count: 256
    maxlen: 10000
```

字段说明：

| 键 | 默认值 | 说明 |
| --- | --- | --- |
| `addr` | `127.0.0.1:9090` | TCP 监听地址。 |
| `ws_addr` | `null` | WebSocket 监听地址；为空不启用 WS 端口。 |
| `auth_timeout_ms` | `5000` | 连接建立后等待认证的最长时间；必须在 1ms–365 天。 |
| `heartbeat_timeout_ms` | `60000` | 认证后允许多久未收到 PING；必须在 1ms–365 天。 |
| `max_frame_bytes` | `16777216` | 单条内部 frame 的长度上限。 |
| `max_ws_message_bytes` | 自动 | WS 外层聚合消息上限；必须大于等于 frame + 4。 |
| `outbox_cap` | `256` | 单连接出站队列条数上限。 |
| `outbox_max_bytes` | `67108864` | 单连接出站队列字节上限。 |
| `backpressure` | `drop_new` | 队列满时业务帧处理策略；控制帧仍优先。 |
| `max_inflight_handlers` | `4096` | 全局 async handler 并发上限。 |
| `max_inflight_handlers_per_conn` | `256` | 单连接 async handler 并发上限；0 表示不单独限制。 |
| `max_connections` | `100000` | 活跃连接总数上限；0 表示不限制。 |
| `max_unauthenticated` | `4096` | 未认证连接上限；0 表示不限制。 |
| `cluster_degraded` | `false` | 集群 transport 未就绪时是否允许降级启动。 |
| `redis_notifier.*` | 见示例 | 开启 `redis` feature 后的跨节点广播配置。 |

启动映射示例：

```rust
let mut builder = nasa::ws::Server::builder()
    .addr(&cfg.ws.addr)
    .auth_timeout(std::time::Duration::from_millis(cfg.ws.auth_timeout_ms))
    .heartbeat_timeout(std::time::Duration::from_millis(cfg.ws.heartbeat_timeout_ms))
    .max_frame_bytes(cfg.ws.max_frame_bytes)
    .outbox_capacity(cfg.ws.outbox_cap)
    .outbox_max_bytes(cfg.ws.outbox_max_bytes)
    .max_connections(cfg.ws.max_connections)
    .max_unauthenticated(cfg.ws.max_unauthenticated)
    .cluster_degraded(cfg.ws.cluster_degraded)
    .authorize(authorize)
    .endpoint(endpoint);

if let Some(addr) = &cfg.ws.ws_addr {
    builder = builder.ws_addr(addr);
}

let server = builder.build()?;
```

Redis 集群广播是 at-most-once 语义，适合 presence 对账、订阅状态同步和最新值覆盖；需要强可靠投递的业务不要直接把它当任务队列。

## WebSocket + Kafka 集群推送与少拷贝

### Feature 与组件职责

业务经统一门面接入时应显式启用组合 feature：

```toml
[dependencies]
nasa = { version = "2.0.6", features = ["ws-kafka"] }
# 生产使用 SASL_SSL 时再加 "kafka-tls"；使用 Zstd 时再加 "kafka-zstd"。
```

直接依赖实现 crate 时使用 `naws = { features = ["kafka"] }` 并同时依赖 `nafka`。单独的 `ws`、`kafka`
以及当前门面的 `full` 都不表示已经启用 `ws + kafka` 组合，业务必须明确选择 `ws-kafka`。

| 组件 | 平面 | 职责 |
|---|---|---|
| `WsKafkaRuntime` | 统一生命周期 | 冻结 topic、group、producer lane、内存预算，启动 consumer，等待精确 assignment，监控 topic 漂移并统一关闭。 |
| `KafkaNotifier` | control | 承载 presence/join/leave 等 `ClusterEvent`；固定使用 control topic、group 和物理 producer lane。 |
| `KafkaClusterDataPublisher` | data producer | 从 `Message` 借用路由和 payload；路由写 header，payload 用 `publish_raw` 写 Kafka value，不构造 `ClusterEvent`。 |
| `HeaderPassthroughAdapter` | data consumer | 在 Kafka owner 回调内借用解析 header、过滤节点/代际、解析本地目标，并把 payload 一次写入最终 NASA frame。 |
| `WsKafkaPublisher` | 显式业务发布 | 提供受约束的 raw builder；固定 data lane，但调用方仍须传入已配置的 data topic。 |

control 与 data 必须使用不同 topic、consumer group 和物理 producer lane；DLT lane 可以与 data 共用，但不能
与 control 共用。Redis 和 Kafka 也不能同时作为 active 集群 transport，否则同一业务消息会被发布两次。

### 数据面协议与执行路径

数据面不把业务 payload 包进 JSON、`Message` 或 `ClusterEvent` 信封：

```text
Sender::send / relay
  ├─ 本节点 Sender fan-out
  └─ KafkaClusterDataPublisher
       ├─ Message 路由字段 → X-Nasa-WS-* headers
       └─ Message.payload  → Kafka raw value
                                │
                             broker
                                │
                     BorrowedKafkaRecord
                       ├─ 借用解析 headers
                       ├─ loopback / stale / target-node / local-target 过滤
                       └─ MessageRef → 最终 NASA Bytes → 有界 outbox × N
```

`X-Nasa-Event=NAWS_PUSH` 负责把记录路由到 data adapter。`X-Nasa-WS-*` header 负责 socket 路由：

| Header | 基数 | 说明 |
|---|---:|---|
| `X-Nasa-WS-Event` | 1..N | 客户端事件；至少一个。 |
| `X-Nasa-WS-Router` | 0..N | endpoint/router；与 uid/group 至少有一类目标。 |
| `X-Nasa-WS-Uid` | 0..N | 目标用户；typed builder 禁止与 group 同时设置。 |
| `X-Nasa-WS-Group` | 0..1 | 目标群组。 |
| `X-Nasa-WS-Exclude-Uid` | 0..N | 排除用户。 |
| `X-Nasa-WS-From-Uid` / `X-Nasa-WS-From-Client` | 各 0..1 | 来源与回送排除信息。 |
| `X-Nasa-WS-Source-Node` / `X-Nasa-WS-Source-Incarnation` | 成对出现 | cluster relay 必填，用于 loopback 与旧实例 fencing。 |
| `X-Nasa-WS-Target-Node` | 0..N | 可选逻辑节点过滤；不能提供任意 IP、host 或端口。 |
| `X-Nasa-WS-Sink-Id` | 0..1 | 只能选择启动期 `SenderSlot` 白名单中的本地 Sender。 |
| `X-Nasa-WS-Message-Mode` | 0..1 | 缺省使用配置默认值；必须属于 allowlist。 |
| `X-Nasa-WS-Payload-Layout` | 0..1 | v1 只允许 `raw`；安全 publisher 总会显式写入。 |

所有 `X-Nasa-WS-*` 值都必须是非空、无控制字符的 UTF-8。未知 `X-Nasa-WS-*` header、singleton 重复、来源身份不成对、
超出 header 数量/字节预算或空目标都会被确定拒绝。Kafka key 不参与 socket 路由，只用于分区与顺序；cluster
publisher 默认以 source node 为 key，因此同一来源在冻结分区数下保持顺序。

### 完整装配顺序

下面省略业务配置反序列化，但保留不能调换的生命周期顺序。通过 `nasa` 门面使用时，长连接类型从
`nasa::ws::*` 引入，`WsKafka*`/`SenderSlot` 从 `nasa::ws::kafka::*` 引入，底层 `KafkaConfig` 等 nafka
类型从 `nasa::kafka::*` 引入。

```rust
use std::sync::Arc;
use std::time::Duration;

use nasa::ws::kafka::{
    SenderSlot, WsKafkaRuntime, WsKafkaRuntimeConfig, WsKafkaTopicContract,
};
use nasa::ws::{AuthResult, Incarnation, Notifier, Server};

async fn start_cluster(
    kafka_config: nasa::kafka::KafkaConfig,
    contract: WsKafkaTopicContract,
    incarnation_epoch: i64, // 必须来自 Redis INCR 等外部持久单调源
) -> anyhow::Result<(nasa::ws::RunningServer, WsKafkaRuntime)> {
    let node_id = "socket-node-a";
    let mut runtime_config = WsKafkaRuntimeConfig::new(node_id);
    runtime_config.control_topic = contract.control.name.clone();
    runtime_config.data_topic = contract.data.name.clone();
    runtime_config.control_lane = "control".into();
    runtime_config.data_lane = "data".into();
    runtime_config.dlt_lane = "data".into();

    let ready_timeout = runtime_config
        .ready_timeout_ms
        .checked_add(5_000)
        .ok_or_else(|| anyhow::anyhow!("Kafka ready timeout 余量溢出"))?;
    let runtime = WsKafkaRuntime::connect(kafka_config, runtime_config, contract)?;
    let notifier: Arc<dyn Notifier> = Arc::new(runtime.notifier());
    let incarnation = Incarnation::from_epoch(incarnation_epoch)?;

    let server = Server::builder()
        .addr("0.0.0.0:19091")
        .ws_addr("0.0.0.0:19092")
        .authorize(|_req, _ctx| async move { AuthResult::ok("uid-1001") })
        .cluster(node_id, notifier)
        .cluster_data_publisher(runtime.cluster_data_publisher())
        .cluster_ready_timeout(Duration::from_millis(ready_timeout))
        .cluster_incarnation(incarnation)
        .build()?;

    // build 后才能取得最终 Sender/NodeRegistry，bind 前必须回绑；否则 listener 不得 accept。
    runtime.bind_data_plane(
        SenderSlot::new(server.sender().clone()),
        server.kafka_source_fence(),
    )?;

    // bind 内部调用 KafkaNotifier::start；TopicContract 和 control/data assignment 全部 ready
    // 后才返回。生产不要打开 cluster_degraded。
    let running = match server.bind().await {
        Ok(running) => running,
        Err(error) => {
            let _ = runtime.shutdown().await;
            return Err(error.into());
        }
    };
    Ok((running, runtime))
}
```

直接调用 `KafkaNotifier::start` 时，要在运行中的 Tokio 上下文内发起调用，启动任务在调用时就会派发。若首次调用缺少上下文，返回的 future 会报告 `StartError::NotReady`，可以在 Tokio 中用同一通知器重新调用。启动一经接纳，丢弃结果或启动失败都不会恢复启动资格，再次调用会收到 `StartError::AlreadyStarted`。

正常停机应检查两个阶段的结果。先调用 `running.shutdown_graceful(deadline).await` 撤销集群输入与本地接流，再在同一截止时间内等待停机通知和受跟踪任务。随后调用 `runtime.shutdown().await` 幂等收尾 consumer 和 producer lane。

Kafka 通知器收到停机请求时会同步撤销集群发布许可，并在派发异步关闭任务前停止接纳新消费者。即使任务尚未执行或被宿主丢弃，同一 `KafkaProxy` 也会拒绝启动普通订阅、`assign` 和 `assign_batch`。此时 `stop_requested` 已为真，底层资源仍可能在使用中。

若从没有 Tokio 上下文的普通线程调用 `Cluster::shutdown()` 或 `RunningServer::shutdown()`，请保留 `WsKafkaRuntime`，回到可运行的 Tokio 宿主后先执行 `runtime.shutdown().await`，再通过 `shutdown_join` 或 `shutdown_graceful` 确认排空。

通知器停机和显式关闭可以并发调用。若通知器先登记关闭任务，`runtime.shutdown().await` 会等它退出，即使该任务还没有被 Tokio 调度。若显式关闭先完成，迟到的通知不会新增任务或把 `Stopped` 改回 `ShuttingDown`。迟到的启动结果和契约检查也不能恢复发布或覆盖停机状态。

Kafka 通知器的任务目录还持有底层资源的关闭凭证。若原 Tokio 运行时退出导致异步关闭任务被取消，或底层关闭失败，集群在预算耗尽时返回 `false`。应在仍可运行的宿主上调用 `runtime.shutdown().await` 继续关闭。底层关闭成功后凭证才会归还，此时可用新预算再次等待集群排空。
不能直接 drop runtime，也不能在 Tokio runtime 已停止后再等待 Kafka shutdown。启动失败分支同样必须显式
`runtime.shutdown().await`，如上例所示。`shutdown_graceful` 的非 fallible `Duration` 参数最长按
365 天执行，极端值不会使绝对 deadline 加法溢出。

`Sender::send/relay` 的返回值只统计本节点 outbox；Kafka data 发布使用有界 `fire`，远端 broker delivery 通过
`WsKafkaRuntime::plane_stats()` 观察，不能从本地 `SendReport` 推断远端已收到。需要等待 broker delivery 的显式
业务发布可在 runtime ready 后使用 `runtime.publisher()?.publish(data_topic, payload)...send().await`，但它不会
替调用方补做本地 fan-out，也不能绕过 source identity、route、mode 和 header 容量校验。

### 启动与配置硬约束

- 生产 `TopicManagement` 必须是 `ValidateOnly`，`strict_describe_configs=true`；control/data/DLT topic 预建且
  精确匹配分区数、`cleanup.policy=delete`、retention、`max.message.bytes`，RF 至少 3、min ISR 至少 2。
- producer 必须存在独立 `control`、`data` lane；生产 lane 要求 `acks=all`、idempotence，并显式限制 native
  queue 条数、字节和 fire observer。所有物理 lane queue 加 DLT backlog 不得超过
  `kafka_memory_budget_bytes`。
- consumer 必须使用 `auto_offset_reset=latest`；`max_partition_fetch_bytes`、nafka `max_record_bytes`、NASA
  `max_frame_bytes`、topic `max.message.bytes` 和 route header 预算必须按同一最大消息口径配置。
  启动期会交叉核对 `behavior.max_record_bytes + 帧信封开销` 与全部目标 Sender 的最小 `max_frame`，
  装不下时打 **warn 而非拒绝启动**：nafka 的 `max_record_bytes` 与 naws 的 `max_frame` 默认都是 16MiB，
  topic 契约又要求 `max.message.bytes >= max_record_bytes + header 预算`，任何硬拒绝形式的判据都会让
  **全默认配置无法启动**（合法区间为空）。默认值不变，要消除风险二选一：调小 `behavior.max_record_bytes`，
  或调大 `max_frame_bytes`。这条取舍留给业务侧，组件只负责给出确定信号。
  已知局限：该告警取的是各 `Sender` 的编码器上限，而实际投递还会按每个 session 的 `max_frame` 再查一次；
  绕过 `Server` 直接用 `Sender::new()` 装配时前者恒为 16MiB 默认值，此时告警可能与真实投递上限不一致。
- `EphemeralNode` 让每个进程实例收到完整 data 流，适合广播与滚动；`Durable` group 必须按逻辑节点唯一，不能
  让不同节点共享同一个 group，否则 Kafka 会分摊分区并造成节点漏收。
- `local_node` 必须稳定且唯一；`Incarnation` 必须来自外部持久单调源。首次跨节点发布时会比对
  egress 的 `Source-Node` 与 ingress 回环判定所用的 `local_node`，不一致即 `error` 告警一次
  ——两者不同会让本节点的消息被自己重复投递。注意该自检只在经 `WsKafkaRuntime::cluster_data_publisher()`
  装配时生效；直接用 `KafkaClusterDataPublisher::new()` 自行装配的路径没有期望值可比，检查静默关闭。cluster relay 固定使用
  `SourceIdentityPolicy::Required`，旧 incarnation、loopback 和未命中 target node 都在 frame 物化前安全跳过。
- `cluster_ready_timeout` 应覆盖 `ready_timeout_ms` 并留出外层余量。生产保持 `cluster_degraded=false`，topic
  契约或 assignment 未就绪时不得开始接收连接。运行期发现确定 topic 漂移会关闭 Kafka ingress。
- readiness 通过后仍要监控 `health()`、`control_group_health()`、`data_group_health()` 与 `plane_stats()`；至少对
  lifecycle 非 Running、group paused/degraded/crashed、topic contract error、native/observer queue full 和
  delivery failed 告警。control 与 data 指标必须分开，不能用总量掩盖 presence 被 data 面挤压。

### ACK、重试与投递边界

data adapter 在同步 Kafka owner 回调内完成“路由→最终 frame→本地有界 outbox 入队决策”，随后由 nafka 的连续
安全水位和批量 commit 推进 offset。这里的“成功”只表示本地 outbox 已接受，不表示客户端已经收到或处理：

| 情况 | 默认结果 |
|---|---|
| 无本地目标、target node 不匹配、loopback、旧 incarnation | `Skipped`，安全前移；不物化最终 frame。 |
| 全部目标成功入队 | `Handled`，进入可提交安全水位。 |
| 部分 outbox dropped/closed + `RequireAllEnqueued` | retry；已经入队的目标可能因 Kafka 重放再次收到，业务须接受 at-least-once。 |
| 部分 outbox dropped/closed + `BestEffort` | 记录丢弃后安全前移；这是显式弱化可靠性的选择。 |
| fan-out 超限 | 默认 `Halt`；也可配置为先写 DLT 再前移。 |
| 非法 header、非法 mode、未知 sink、tombstone | `InvalidRecord`，按 nafka 策略 Halt 或 DLT；不能静默 ACK。 |

passthrough 热路径不使用 `#[kafka_consumer]` 的业务手动 ACK token；它用类型化 disposition 表达 ACK 决策。
socket ACK 的边界是“完成本地 outbox 入队决策”，不是客户端回执。若业务要求客户端端到端确认，需要在应用协议
中另设 ACK/去重 ID，不能把 Kafka offset commit 当客户端确认。

nafka 的统一不变量仍然成立：Auto 只在 handler 成功返回后产生确认，`Err`、panic 或 timeout 绝不 ACK；Manual
handler 即使已经调用 `ack()`，之后返回 `Err`/panic/timeout 时，本次 provisional ACK 也全部作废。passthrough 是
同步借用回调，没有 async timeout，但 `Err`/panic 同样不能推进 offset。

### “零拷贝”口径与复制账本

必须区分三件事：Kafka broker 的 `sendfile` zero-copy 是 broker 侧优化；librdkafka 的 borrowed payload/header
只在 poll 回调内有效；应用无法无复制地把这段借用内存交给异步 socket outbox，`detach()` 反而会复制整条记录。

本项目承诺的 **“one-copy payload + zero-copy fan-out”** 仅指接收端应用层的
`BorrowedKafkaRecord → 最终 NASA frame → N 个原生会话 outbox`，不是 producer→broker→socket 端到端一次复制：

```text
生产端 Message.payload
  → publish_raw(&[u8])：不构造 serde/Vec 中间信封
  → librdkafka producer queue：RD_KAFKA_MSG_F_COPY 取得所有权                 [一次 producer 侧 copy]
  → broker / 网络 / consumer 内核缓冲                                      [系统与协议层 copy]
  → librdkafka fetch buffer：payload/header 以 BorrowedKafkaRecord 借用       [应用 0 copy]
  → encode_event_frame_ref：路由字段 + payload 写入最终 BytesMut              [一次 consumer 应用层 payload copy]
  → Bytes::clone 到 N 个 NASA TCP/WS outbox                                 [0 payload copy]
  → writer 写 socket                                                         [内核/依赖可能继续缓冲或复制]
```

为什么保留 consumer 侧这一次物化：借用不能逃逸 poll 回调，而 frame 必须进入有界异步 outbox；同步直写 socket
会让一个慢客户端阻塞 Kafka poll/heartbeat，破坏背压、帧序和 consumer group 稳定性。最终 `Bytes` 对 NASA TCP
和原生 NASA WebSocket 会话共享同一 backing allocation；WS writer 使用 binary message 接管该 `Bytes`。这不等于
内核 `MSG_ZEROCOPY`，也不承诺第三方 WebSocket/TLS 实现内部永不缓冲。

收益和边界如下：

- payload 不做 decode→对象→re-encode；headers 只做借用 UTF-8/契约校验。
- 有 NASA 目标时只构造一个最终 frame；N 个 outbox 只做 `Bytes::clone`，双 session 的 `as_ptr()` 相同。
- `NoLocalTarget`、loopback、旧 incarnation 和 target mismatch 都是 **0 次最终 frame 物化、0 次 payload copy**；
  路由索引查询自身仍可能创建临时集合，不能宣称整条路径“0 分配”。
- 混合协议 fan-out 时，NASA 会话共享上述 frame；Socket.IO 会话另走 JSON/base64 文本转换，不属于 one-copy SLO。
- `BITPACK_TLV`、`VARINT_TLV` 属于少拷贝路径；`JSON_BYTES` 只有显式加入 allowlist 才可用，并会构造拥有型
  JSON/临时缓冲；内置变长信封的 `FAST_FIXED` 明确拒绝。
- tombstone 不是空 payload：空 Kafka value 是合法 `Some(&[])`，null value 是非法 data record，必须进入
  Invalid/DLT/Halt 流程。只有失败耗尽需要 DLT 时才复制 borrowed record。

实现落点：`sender.rs` 负责一次 frame 物化和共享 outbox backing allocation；`wire.rs` 负责
borrowed/owned 编码一致性；`nafka/src/consumer/passthrough.rs` 的公开生命周期合同限制 borrowed record
不能逃逸 poll 回调。

## Application 接入

Application 用 `configure_ws_redis` 或 `configure_ws_kafka` 绑定来源组件、节点与显式 `Incarnation`，
框架装配集群依赖并管理退出。`Incarnation` 的持久单调性由部署方保证；Kafka 来源不能同时启用
collected consumers，避免两个消费 owner 竞争同一来源。

`bind_suspended` 可先绑定端口，统一 Ready 后 `activate` 才处理连接，启动失败不会提前接流。
健康任务与 listener 共用停机 owner；SIGTERM 和主动关闭都先撤销准入，等待 listener 与集群任务
退出后才释放来源。端口已绑定不能作为业务就绪的依据。

配置与完整生命周期边界见 [受管能力合同](https://github.com/nasa-runtime/nasa-runtime-rust/blob/master/docs/managed-capabilities.md)。

## 原生 TCP Client 与 Application

`Client` 使用 NASA 原生 TCP 帧协议；WebSocket/socket.io 属于服务端能力，Client 不接受 ws/wss URL。
门面组合 `application,ws-client` 后，以 `ws_clients.<name>` 显式启用，无需入站 listener。
Service 在 UserHook 调用 `configure_ws_client_event`，框架完成首连认证并在 Ready 后放行业务回调；
Batch 可取得 `app.ws_client(name).await` 发送句柄，不登记长期回调。
Service 的发送、回调与宿主任务共用一次启动许可，公开 Ready 时无需再等待监控激活。
关键连接在 Ready 发布前失去认证则拒绝启动；运行期断连或重连时为 NotReady，重新认证后恢复。
可选连接断连时为 Degraded；关键 owner 退出触发停机。健康包含协议检测和周期采样间隔。
配置、健康和容量见 [napp](https://github.com/nasa-runtime/nasa-runtime-rust/blob/master/napp/README.md#纯出站-tcp-帧客户端)。

### 出站运行架构

```text
ws_clients + 同代认证材料 → Prepare 首连与 AUTH → 等待宿主启动许可
        → Service 发送与回调 / Batch 发送
        → 断连撤销连接事实 → 等待旧 writer、heartbeat → 重连与重新认证
关闭 → 拒绝发送与重新连接 → 等待 supervisor、writer、heartbeat 全部退出
```

首连超时或认证失败拒绝启动；运行期重连不会重放业务消息。Ready 前的连接保护只覆盖本地已观察
到的认证与任务事实，不承诺同步检测网络隔离。关闭与状态发布串行，晚到认证不能重新开放旧句柄。

独立 Client 可使用 `capacity(queue_capacity, max_frame_bytes)` 与 `start_suspended()`；默认立即允许
业务分发。暂停激活期间最多保留 64 条业务帧，合计正文不超过单帧限制，控制帧持续处理，超限断线。
多个入口需要共同开放时可传入 `activation_barrier(token)`，token 的取消表示发布许可；仅由宿主
取消该信号，不逐项调用 `activate()`。`with_authenticated_connection` 可在本地认证事实的保护范围
内提交短小同步的宿主状态；闭包不能阻塞、重入客户端或执行业务，不证明远端此刻存活。
`connect()` future 被丢弃或外层超时会取消首连；TCP 与 AUTH 使用同一连接超时。
每次重连先等待旧 writer、heartbeat 退出，再发布新连接。无 PONG 超过两个心跳周期会关闭本连接；
周期为服务端 timeout 的一半，至少 1 秒，未提供 timeout 时为 30 秒。

`close()` 只请求关闭；`wait_closed()` / `close_and_wait()` 等待 supervisor、writer、heartbeat
全部退出后才释放再次 connect 的门禁。`active_tasks()` 是任务存活数，`callback_failures()` 记录被隔离的
回调 panic。回调必须同步且不阻塞；阻塞回调会延迟整个连接退出。
执行器销毁时也由各任务 future 的释放守卫归还责任，收尾 owner 与连接任务全部释放后才清除
会话并解除运行门禁；这类中断记录 `Disconnected`，不表示排队消息已经送达。
`observation()` 分开给出认证、PONG 的最近间隔与固定失败类别，正常对端关闭、认证拒绝、读写、
协议、心跳、容量和回调异常不会混成一个 connected 标志。初始没有 PONG 时保持 None，不能用认证
成功替代心跳证据；历史失败保留到下一次失败，重新认证不会清除已有故障事实。
`send_message()` 的帧限制含 type/mode，返回 true 仅表示本地有界队列接受；关闭、断线可丢弃排队消息，
不保证远端收到或执行。认证 token 固定到本次配置，不支持自动轮换、透明重发或 TLS。

## 原始传输的共享接收预算

原始 TCP/WebSocket 入口可通过 `transport::Connection::accept_with_budget` 共享字节容量，在读取或分配前取得责任；导出的文本、二进制与共享切片由最后一个 owner 归还容量。既有无共享预算入口保持原行为。接口、WebSocket 缓冲高水位及关闭边界见[接收预算](docs/receive-budget.md) / [English](docs/receive-budget.en.md)。
