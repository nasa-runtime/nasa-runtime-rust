use std::{
    net::SocketAddr,
    sync::{
        atomic::{AtomicBool, AtomicU32, Ordering},
        Arc, Mutex as StdMutex, OnceLock, Weak,
    },
    time::{Instant, SystemTime},
};

use serde::de::DeserializeOwned;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

#[cfg(any(
    feature = "web",
    feature = "redis",
    feature = "kafka",
    feature = "ws",
    feature = "ws-client"
))]
use crate::future::StartupCleanup;
use crate::{
    config::{ConfigStore, ConfigView},
    global,
    resources::ResourceRegistry,
    shutdown::ShutdownTaskOutput,
    state::{StateCell, TerminalCell, TerminalIntent},
    supervisor::{ManagedTaskFuture, SupervisorClient, TaskKind, TaskSupervisor},
    ApplicationError, ApplicationMode, ApplicationPhase, ApplicationResult, ApplicationState,
    ComponentId, ConfigSnapshot, ManagedResource, ResourceRef, TaskId,
};

/// `configure_router` 登记的一次路由定制。
///
/// 定制作用在**尚未补齐状态**的 `Router<Application>` 上：业务在这里挂手写路由、全局中间件和
/// per-route 层，框架随后才 merge 探针、`with_state` 并 nest context path。
#[cfg(feature = "web")]
pub type RouterTransform =
    Box<dyn FnOnce(axum::Router<Application>) -> axum::Router<Application> + Send>;

#[cfg(feature = "web")]
pub(crate) struct RouterRegistration {
    pub(crate) transform: StartupCleanup<RouterTransform>,
    pub(crate) scope: Option<String>,
}

/// `configure_mapping` 登记的一次类型化拦截器/安全运行时计划变换。
///
/// 该队列与 Router 逃生舱分离：这里登记的手动 binding 会与 `global = true` 自动 binding 一起参与
/// mapping 的作用域合并、auth-before-decrypt 排序和监听前审计。
#[cfg(feature = "web")]
pub type MappingTransform = Box<
    dyn FnOnce(
            naweb::MappingPlan<Application>,
        ) -> Result<naweb::MappingPlan<Application>, naweb::MappingBuildError>
        + Send,
>;

/// `configure_ws` 登记的一次长连接服务定制。
///
/// 鉴权回调、endpoint 事件表和集群 notifier 都是业务闭包，配置文件表达不了；定制在声明式配置
/// 之后应用，因此既能补齐这些闭包，也能覆盖 YAML 里的取值。
#[cfg(feature = "ws")]
pub type WsCustomization = Box<dyn FnOnce(naws::ServerBuilder) -> naws::ServerBuilder + Send>;

/// `configure_kafka` 登记的一次消费者注册表定制。
///
/// 闭包在 Kafka Ready 阶段按登记顺序取得并归还 builder；业务依赖已经在 UserHook
/// 构造完成，因此不需要运行时反射或把原始 KafkaProxy 暴露给资源容器。
#[cfg(feature = "kafka")]
pub(crate) type KafkaCustomization = Box<
    dyn FnOnce(nafka::ConsumerRegistryBuilder) -> nafka::Result<nafka::ConsumerRegistryBuilder>
        + Send,
>;

/// `configure_migrations` 登记的一次数据源迁移门禁项:`(数据源名, 业务嵌入 migrator)`。
///
/// migrator 由业务 `sqlx::migrate!("./migrations")` 在 UserHook 构造并登记;DB 组件在 Prepare
/// 阶段(监听器就绪、Web/Kafka consumer 接流之前)按数据源逐项取出,依 `database.migrations.mode`
/// 运行 [`namigrate::run_gate`]。migrator 是嵌入式常量数据,`Send + 'static`,可跨阶段存放。
#[cfg(any(feature = "db", feature = "db-pgsql", feature = "db-sqlite"))]
pub(crate) type MigrationRegistration = (String, crate::Migrator);

#[derive(Debug, Clone)]
/// 启动期固定的应用身份、profile、运行模式和计时基准。
pub struct ApplicationInfo {
    name: Arc<str>,
    profile: Option<Arc<str>>,
    mode: ApplicationMode,
    started_at: SystemTime,
    started_instant: Instant,
}

impl ApplicationInfo {
    /// 业务作用：校验并创建不会在运行期热替换的应用元数据。
    ///
    /// 参数说明：
    ///
    /// - `name`：配置名或编译期包名缺省值，trim 后必须非空。
    /// - `profile`：显式启用的本地 profile；空白值按未启用处理。
    /// - `mode`：preflight 已解析完成的 Service 或 Batch 模式。
    ///
    /// 返回：成功返回名称去空白、profile 规范化并记录启动时刻的元数据；空应用名返回 Bootstrap 错误。
    pub fn new(
        name: impl AsRef<str>,
        profile: Option<&str>,
        mode: ApplicationMode,
    ) -> ApplicationResult<Self> {
        let name = name.as_ref().trim();
        if name.is_empty() {
            return Err(ApplicationError::new(
                ComponentId::Application,
                ApplicationPhase::Bootstrap,
                "application name cannot be empty",
            ));
        }
        Ok(Self {
            name: Arc::from(name),
            profile: profile
                .map(str::trim)
                .filter(|profile| !profile.is_empty())
                .map(Arc::from),
            mode,
            started_at: SystemTime::now(),
            started_instant: Instant::now(),
        })
    }

    /// 业务作用：返回稳定应用名。
    ///
    /// 返回借用与当前元数据共同存活。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：启动期确定的应用名借用，生命周期与当前元数据一致。
    pub fn name(&self) -> &str {
        &self.name
    }

    /// 业务作用：返回显式启用的本地 profile。
    ///
    /// 未设置或只包含空白时返回 `None`。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：显式非空 profile 的借用；未设置或仅含空白时为 None。
    pub fn profile(&self) -> Option<&str> {
        self.profile.as_deref()
    }

    /// 业务作用：返回 preflight 固定的运行模式。
    ///
    /// 运行期配置刷新不会改变该值。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：preflight 固定的 Service 或 Batch 模式，配置热更不会改变它。
    pub fn mode(&self) -> ApplicationMode {
        self.mode
    }

    /// 业务作用：返回用于展示的墙上时钟启动时间。
    ///
    /// 持续时间计算应改用 `uptime`。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：初始化时记录的系统时刻，仅用于展示；运行时长由 uptime 的单调时钟计算。
    pub fn started_at(&self) -> SystemTime {
        self.started_at
    }

    /// 业务作用：使用单调时钟返回进程已运行时长。
    ///
    /// 结果不受系统时间校正影响。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：自初始化以来的单调时长，不受系统时钟校正影响。
    pub fn uptime(&self) -> std::time::Duration {
        self.started_instant.elapsed()
    }
}

/// Application 共享的所有权根，集中保存配置、资源、状态和控制通道。
pub(crate) struct ApplicationInner {
    info: ApplicationInfo,
    config: Arc<ConfigStore>,
    resources: ResourceRegistry,
    /// Service 装配窗口中受理、随后由 Runner 一次性冻结的业务 initializer。
    ///
    /// 登记还必须通过 `user_registration_gate` 和 `user_hook_open`，因此计划关闭与
    /// UserHook 关闭共享同一线性化边界，不借用资源封口表示 initializer 状态。
    initializers: crate::initialization::InitializerRegistry,
    /// UserHook 期间登记、Seal 后冻结并在业务资源释放前执行的一次性业务停机任务。
    shutdown_tasks: crate::shutdown::ShutdownTaskRegistry,
    state: Arc<StateCell>,
    terminal: TerminalCell,
    shutdown_requested: CancellationToken,
    supervisor: SupervisorClient,
    /// 业务启动 Hook 是否仍允许登记资源、任务和定制。
    ///
    /// Runner 在开始轮询 Hook 前打开，在观察到任一完成、失败、取消或超时事件后立即关闭。
    /// 该原子门把公共扩展 API 的有效期绑定到真实 Hook 生命周期，而不是宽松地延长到 Ready。
    user_hook_open: AtomicBool,
    /// 资源与同步定制登记共用的 Hook 边界线性化锁。
    ///
    /// 公共同步登记先持锁再复查 `user_hook_open`；Runner 持同一把锁关闭门。因此一次登记要么完整
    /// 发生在关闭之前，要么确定性失败，不会出现“检查时开放、写入时 Hook 已结束”的竞态。
    user_registration_gate: StdMutex<()>,
    /// Runner 已装配组件的位集合，是全部强类型能力入口判断“是否声明”的唯一来源。
    ///
    /// 组件表只在运行前构造，之后只读；用原子位集合可以让同步与异步 getter 共用同一判断，且无需
    /// 让能力句柄反向持有 Runner 或组件 trait object。
    declared_components: AtomicU32,
    #[cfg(feature = "redis")]
    redis_partitions: Arc<crate::redis_partition::RedisPartitionState>,
    #[cfg(feature = "redis")]
    redis_tasks: Arc<crate::redis_tasks::RedisTasks>,
    #[cfg(feature = "redis")]
    redis_derived: Arc<crate::redis_derived::RedisDerived>,
    #[cfg(feature = "ws-client")]
    ws_clients: Arc<crate::ws_client::WsClients>,
    #[cfg(feature = "hystrix")]
    hystrix_commands:
        Arc<std::sync::Mutex<std::collections::BTreeMap<String, Arc<hystrix::Command>>>>,
    #[cfg(feature = "hystrix")]
    hystrix_owner: OnceLock<(
        std::sync::Weak<hystrix::ManagedRuntime>,
        crate::ReadinessContributor,
    )>,
    /// 汇总运行依赖动态健康的通用就绪注册表；没有贡献项时保持既有语义。
    readiness: Arc<crate::readiness::ReadinessRegistry>,
    /// UserHook 登记的数据源迁移门禁队列;DB 组件 Prepare 取走后封口。
    ///
    /// 语义与 `ws_customizations`/`router_transforms` 一致:`None` 表示队列已被 DB 组件在 Prepare
    /// 阶段一次性取走,此后再登记不可能生效,必须报阶段错误而非静默丢弃。同步互斥锁只保护一次
    /// push/take,不跨 await 持有。
    #[cfg(any(feature = "db", feature = "db-pgsql", feature = "db-sqlite"))]
    migrations: StdMutex<Option<Vec<MigrationRegistration>>>,
    /// UserHook 移交、Prepare 消费的唯一 RedisJob 核心计划。
    #[cfg(feature = "redis-job")]
    redis_job_runtime: crate::redis_job::RedisJobRuntimeState,
    /// 遥测组件 Start 发布的有界 span 导出器;span 生产者(如 Web trace 中间件)据此非阻塞入队。
    #[cfg(feature = "telemetry")]
    telemetry_exporter: OnceLock<std::sync::Arc<natelemetry::BoundedSpanExporter>>,
    /// OTLP 指标出口的进程级统计；只在显式配置指标端点时发布。
    #[cfg(feature = "telemetry")]
    otlp_metrics_state: OnceLock<std::sync::Arc<crate::telemetry::OtlpMetricsState>>,
    strict_source: OnceLock<Arc<crate::config_source::StrictSource>>,
    web_addr: OnceLock<SocketAddr>,
    /// Web 组件一次写入、能力句柄只读访问的运行时元数据和请求计数器。
    #[cfg(feature = "web")]
    web_runtime: Arc<crate::web_handle::WebRuntimeState>,
    #[cfg(feature = "web")]
    web_tasks: OnceLock<Arc<crate::web::tasks::WebTasks>>,
    /// 长连接组件发布发送器与真实监听地址、能力句柄只读访问的运行时状态。
    #[cfg(feature = "ws")]
    ws_runtime: Arc<crate::capabilities::WsRuntimeState>,
    /// UserHook 登记的长连接服务定制队列；语义与路由定制队列一致，取走即封口。
    #[cfg(feature = "ws")]
    ws_customizations: StdMutex<Option<Vec<StartupCleanup<WsCustomization>>>>,
    #[cfg(any(feature = "ws-redis", feature = "ws-kafka"))]
    ws_cluster_plan: StdMutex<Option<crate::ws_cluster::WsClusterPlan>>,
    /// UserHook 登记的路由定制队列。
    ///
    /// `None` 表示队列已被 Web 组件在构造 Router 时一次性取走：此后再登记的定制不可能生效，
    /// 必须报阶段错误而不是静默丢弃。同步互斥锁只保护一次 push/take，不跨 await 持有。
    #[cfg(feature = "web")]
    router_transforms: StdMutex<Option<Vec<RouterRegistration>>>,
    /// UserHook 登记的 mapping 计划变换；Ready 取走后永久封口。
    #[cfg(feature = "web")]
    mapping_transforms: StdMutex<Option<Vec<StartupCleanup<MappingTransform>>>>,
    /// Web Ready 审计成功后发布的只读 MappingRuntime。
    #[cfg(feature = "web")]
    mapping_runtime: OnceLock<Arc<naweb::MappingRuntime>>,
    /// 可热刷组件在 Start 阶段登记的配置重应用句柄。
    ///
    /// 登记只发生在组件启动阶段（配置热刷新驱动尚不存在），驱动创建于 Ready、此后只读；
    /// 同步互斥锁只保护登记与整表克隆，不跨 await 持有。
    #[cfg(any(feature = "log", feature = "nacos-config", feature = "config-watch"))]
    config_appliers: StdMutex<Vec<Arc<dyn crate::reload::ConfigApplier>>>,
    /// 日志组件的初始化发布状态，不包含日志管理器或刷盘 guard。
    #[cfg(feature = "log")]
    log_runtime: Arc<crate::capabilities::LogRuntimeState>,
    /// 配置中心底层客户端的弱引用发布状态。
    #[cfg(feature = "nacos-config")]
    nacos_config_runtime: Arc<crate::capabilities::NacosConfigRuntimeState>,
    /// 服务发现会话的弱引用发布状态。
    #[cfg(feature = "nacos-discovery")]
    nacos_discovery_runtime: Arc<crate::capabilities::NacosDiscoveryRuntimeState>,
    #[cfg(feature = "discovery-runtime")]
    discovery_runtime: Arc<crate::managed_discovery::RuntimeState>,
    /// 调度器启动结果和可选选主对象的只读发布状态。
    #[cfg(feature = "scheduling")]
    scheduling_runtime: Arc<crate::capabilities::SchedulingRuntimeState>,
    /// UserHook 计划、Prepare 发布和运行期强类型访问共用的保序执行器状态。
    #[cfg(feature = "partition")]
    partition_runtime: Arc<crate::partition::PartitionRuntimeState>,
    /// UserHook Router 计划、Ready listener 发布和运行期观察共用的 gRPC 状态。
    #[cfg(feature = "grpc")]
    grpc_runtime: Arc<crate::grpc::GrpcRuntimeState>,
    /// Kafka client 能力、UserHook consumer 定制和指标桥的受控发布状态。
    #[cfg(feature = "kafka")]
    kafka_runtime: Arc<crate::kafka::KafkaRuntimeState>,
    /// UserHook 注入、Saga Ready 门禁和运行期只读访问共用的受管状态。
    #[cfg(any(feature = "saga", feature = "saga-pgsql"))]
    saga_runtime: Arc<crate::saga::SagaRuntimeState>,
    /// UserHook 注入、Outbox Ready 发布和 dispatcher 监督共用的受管状态。
    #[cfg(any(feature = "outbox", feature = "outbox-pgsql"))]
    outbox_runtime: Arc<crate::outbox::OutboxRuntimeState>,
    /// UserHook 登记、Ready 后受管执行并在停机时先于数据库收口的 Inbox 保留清理状态。
    #[cfg(any(feature = "inbox", feature = "inbox-pgsql"))]
    inbox_retention_runtime: Arc<crate::inbox::InboxRetentionRuntimeState>,
    /// 进程级统一指标注册表:各领域按 descriptor 记录到同一 hub。
    ///
    /// nafka 域为原生记录(fan-out 到本 hub,取代业务手工 sink);naweb 域经
    /// `NawebMetricsSource` 兼容源并入。nafana 迁移属门面层增量,不在 napp。
    metrics_hub: Arc<nametrics_core::MetricHub>,
    /// 业务经 UserHook 注入的幂等 store;注入后 Web 组件在 Ready 装配幂等中间件。
    ///
    /// `OnceLock` 保证只注入一次;未注入则不启用幂等层(默认零行为)。
    #[cfg(feature = "web")]
    idempotency_store: OnceLock<crate::idempotency::SharedIdempotencyStore>,
    /// 业务经 UserHook 注入的授权策略注册表;注入后 Web 组件在 Ready 装配授权中间件。
    ///
    /// `OnceLock` 保证只注入一次;未注入则不启用授权层(默认零行为)。
    #[cfg(feature = "web")]
    authz_registry: OnceLock<crate::authz::SharedPolicyRegistry>,
    /// route 未命中任何授权策略时的缺省裁决；未设置时按兼容语义放行。
    #[cfg(feature = "web")]
    authz_unmatched: OnceLock<naauthz::UnmatchedRoutePolicy>,
    /// `configure_router` 动态路由经 UserHook 显式登记的类型化合同；
    /// 进入 OpenAPI 与授权覆盖对账，杜绝"逃生舱路由游离在一切审计之外"。
    #[cfg(feature = "web")]
    dynamic_route_contracts: std::sync::Mutex<Vec<naopenapi::RouteContract>>,
    /// 对象级授权 provider 与固定调用预算；请求边界冻结进 RequestSecurityContext。
    #[cfg(feature = "web")]
    object_authorizer: OnceLock<(crate::authz::SharedObjectAuthorizer, std::time::Duration)>,
    /// 业务经 UserHook 注入的认证器;注入后 Web 组件在 Ready 装配 authentication 中间件。
    ///
    /// `OnceLock` 保证只注入一次;未注入则不启用认证层(受保护 route 因无 Principal 被 authz 拒)。
    #[cfg(feature = "web")]
    authenticator: OnceLock<crate::authn::SharedAuthenticator>,
}

#[derive(Clone)]
/// 业务和组件共享的应用上下文；克隆只增加共享所有权，不复制资源或状态。
pub struct Application {
    pub(crate) inner: Arc<ApplicationInner>,
}

/// 不延长应用生命周期的弱句柄；长生命周期业务适配器用它避免形成 Application 资源所有权环。
#[derive(Clone)]
pub struct WeakApplication {
    inner: Weak<ApplicationInner>,
}

impl WeakApplication {
    /// 业务作用：仅在应用仍存活时取得本次调用所需的强句柄。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：应用仍存活时返回共享上下文；生命周期已经结束时返回 `None`。
    pub fn upgrade(&self) -> Option<Application> {
        self.inner.upgrade().map(|inner| Application {
            inner,
        })
    }
}

impl Application {
    /// 业务作用：创建不延长 Application 生命周期的弱句柄，供受管 Handler 和回调安全保存。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：可在每次业务调用时尝试升级的弱句柄。
    pub fn downgrade(&self) -> WeakApplication {
        WeakApplication {
            inner: Arc::downgrade(&self.inner),
        }
    }

    /// 业务作用：创建 Application、全部受管组件共享状态与唯一 TaskSupervisor 所有者。
    ///
    /// 参数说明：
    /// - `info`：同步 preflight 已固定的应用元数据。
    /// - `initial_config`：初始不可变配置视图。
    ///
    /// 返回：共享应用句柄与必须由 Runner 独占消费的任务监督端。
    pub(crate) fn create(
        info: ApplicationInfo,
        initial_config: Arc<ConfigView>,
    ) -> (Self, TaskSupervisor) {
        let (supervisor, task_supervisor) = TaskSupervisor::channel();
        #[cfg(feature = "redis")]
        let redis_activation = if info.mode == ApplicationMode::Service {
            task_supervisor.activation_token()
        } else {
            CancellationToken::new()
        };
        let metrics_hub = Arc::new(nametrics_core::MetricHub::new());
        crate::initialization::register_metrics(&metrics_hub)
            .expect("initializer metric descriptors must be internally consistent");
        let application = Self {
            inner: Arc::new(ApplicationInner {
                info,
                config: Arc::new(ConfigStore::new(initial_config)),
                resources: ResourceRegistry::new(),
                initializers: crate::initialization::InitializerRegistry::new(),
                shutdown_tasks: crate::shutdown::ShutdownTaskRegistry::new(),
                state: Arc::new(StateCell::new(task_supervisor.activation_token())),
                terminal: TerminalCell::new(),
                shutdown_requested: CancellationToken::new(),
                supervisor,
                user_hook_open: AtomicBool::new(false),
                user_registration_gate: StdMutex::new(()),
                declared_components: AtomicU32::new(0),
                #[cfg(feature = "redis")]
                redis_partitions: Arc::new(crate::redis_partition::RedisPartitionState::default()),
                #[cfg(feature = "redis")]
                redis_tasks: Arc::new(crate::redis_tasks::RedisTasks::default()),
                #[cfg(feature = "redis")]
                redis_derived: Arc::new(crate::redis_derived::RedisDerived::new(redis_activation)),
                #[cfg(feature = "ws-client")]
                ws_clients: Arc::new(crate::ws_client::WsClients::default()),
                #[cfg(feature = "hystrix")]
                hystrix_commands: Arc::new(
                    std::sync::Mutex::new(std::collections::BTreeMap::new()),
                ),
                #[cfg(feature = "hystrix")]
                hystrix_owner: OnceLock::new(),
                readiness: Arc::new(crate::readiness::ReadinessRegistry::new()),
                #[cfg(any(feature = "db", feature = "db-pgsql", feature = "db-sqlite"))]
                migrations: StdMutex::new(Some(Vec::new())),
                #[cfg(feature = "redis-job")]
                redis_job_runtime: crate::redis_job::RedisJobRuntimeState::new(),
                #[cfg(feature = "telemetry")]
                telemetry_exporter: OnceLock::new(),
                #[cfg(feature = "telemetry")]
                otlp_metrics_state: OnceLock::new(),
                strict_source: OnceLock::new(),
                web_addr: OnceLock::new(),
                #[cfg(feature = "web")]
                web_runtime: Arc::new(crate::web_handle::WebRuntimeState::new()),
                #[cfg(feature = "web")]
                web_tasks: OnceLock::new(),
                #[cfg(feature = "ws")]
                ws_runtime: Arc::new(crate::capabilities::WsRuntimeState::new()),
                #[cfg(feature = "ws")]
                ws_customizations: StdMutex::new(Some(Vec::new())),
                #[cfg(any(feature = "ws-redis", feature = "ws-kafka"))]
                ws_cluster_plan: StdMutex::new(None),
                #[cfg(feature = "web")]
                router_transforms: StdMutex::new(Some(Vec::new())),
                #[cfg(feature = "web")]
                mapping_transforms: StdMutex::new(Some(Vec::new())),
                #[cfg(feature = "web")]
                mapping_runtime: OnceLock::new(),
                #[cfg(any(feature = "log", feature = "nacos-config", feature = "config-watch"))]
                config_appliers: StdMutex::new(Vec::new()),
                #[cfg(feature = "log")]
                log_runtime: Arc::new(crate::capabilities::LogRuntimeState::new()),
                #[cfg(feature = "nacos-config")]
                nacos_config_runtime: Arc::new(crate::capabilities::NacosConfigRuntimeState::new()),
                #[cfg(feature = "discovery-runtime")]
                discovery_runtime: Arc::new(crate::managed_discovery::RuntimeState::new()),
                #[cfg(feature = "nacos-discovery")]
                nacos_discovery_runtime: Arc::new(
                    crate::capabilities::NacosDiscoveryRuntimeState::new(),
                ),
                #[cfg(feature = "scheduling")]
                scheduling_runtime: Arc::new(crate::capabilities::SchedulingRuntimeState::new()),
                #[cfg(feature = "partition")]
                partition_runtime: Arc::new(crate::partition::PartitionRuntimeState::new()),
                #[cfg(feature = "grpc")]
                grpc_runtime: Arc::new(crate::grpc::GrpcRuntimeState::new()),
                #[cfg(feature = "kafka")]
                kafka_runtime: Arc::new(crate::kafka::KafkaRuntimeState::new()),
                #[cfg(any(feature = "saga", feature = "saga-pgsql"))]
                saga_runtime: Arc::new(crate::saga::SagaRuntimeState::new()),
                #[cfg(any(feature = "outbox", feature = "outbox-pgsql"))]
                outbox_runtime: Arc::new(crate::outbox::OutboxRuntimeState::new()),
                #[cfg(any(feature = "inbox", feature = "inbox-pgsql"))]
                inbox_retention_runtime: Arc::new(crate::inbox::InboxRetentionRuntimeState::new()),
                metrics_hub,
                #[cfg(feature = "web")]
                idempotency_store: OnceLock::new(),
                #[cfg(feature = "web")]
                authz_registry: OnceLock::new(),
                #[cfg(feature = "web")]
                authz_unmatched: OnceLock::new(),
                #[cfg(feature = "web")]
                dynamic_route_contracts: std::sync::Mutex::new(Vec::new()),
                #[cfg(feature = "web")]
                object_authorizer: OnceLock::new(),
                #[cfg(feature = "web")]
                authenticator: OnceLock::new(),
            }),
        };
        (application, task_supervisor)
    }

    /// 业务作用：返回启动期固定的应用元数据。
    ///
    /// 返回借用不能越过当前 Application 句柄。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：本应用固定元数据的借用，不复制或改变生命周期信息。
    pub fn info(&self) -> &ApplicationInfo {
        &self.inner.info
    }

    /// 业务作用：以 Acquire 语义读取公开生命周期状态。
    ///
    /// 读取到 Stopping 后即可安全观察已先提交的首次终态。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：当前公开状态；观察到 Stopping 后可读取此前提交的首次终态。
    pub fn state(&self) -> ApplicationState {
        self.inner.state.load()
    }

    #[cfg(feature = "redis")]
    pub(crate) fn state_cell(&self) -> Arc<crate::state::StateCell> {
        self.inner.state.clone()
    }

    /// 业务作用：订阅进程生命周期转换，供受管组件在 Ready 与停机边界被精确唤醒。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：初值为当前状态的内部接收端；只授予观察权，不允许组件推进生命周期。
    pub(crate) fn subscribe_state(&self) -> watch::Receiver<ApplicationState> {
        self.inner.state.subscribe()
    }

    /// 业务作用：判断应用是否已经完成所有 Ready action且全部动态运行依赖当前可用。
    ///
    /// Stopping、Stopped、Failed 或任一 readiness contributor 为 false 时返回 false。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：仅生命周期为 Ready 且动态依赖全部满足策略时为 true；停机或依赖失效时为 false。
    pub fn is_ready(&self) -> bool {
        self.state() == ApplicationState::Ready && self.inner.readiness.all_ready()
    }

    /// 业务作用：读取各依赖的有效就绪状态及聚合结果，供管理端定位未就绪或降级的来源。
    ///
    /// 读取持有注册表读锁并依次取得各贡献项锁，按同一次单调时刻裁决 stale 与租约期限。
    /// 各项可能在读取期间分别更新，因此结果不是同一瞬间的原子快照，也不保留后续接流权威。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：按名称排序的依赖和聚合 ready/degraded 状态；不执行外部探测、不修改已发布状态，也不包含 Application 生命周期判断。完整就绪判断应使用 is_ready。
    pub fn readiness_snapshot(&self) -> crate::readiness::ReadinessSnapshot {
        self.inner.readiness.snapshot(std::time::Instant::now())
    }

    /// 业务作用：从 Ready 阶段已封存的目录取得发现确认所需的关键业务贡献项。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：只含本地业务贡献项的证据入口，不读发现自身的就绪结果。
    #[cfg(feature = "discovery-runtime")]
    pub(crate) fn local_discovery_readiness(&self) -> crate::readiness::LocalDiscoveryReadiness {
        self.inner.readiness.local_discovery_readiness()
    }

    /// 业务作用：保持应用的 Ready 生命周期资格，直到发现启动结果提交。
    ///
    /// 参数说明：
    /// - `confirm`：复验依赖及协议入口并提交发现启动结果的同步动作。
    ///
    /// 返回：仅应用处于 Ready 时执行动作，停机状态提交与该动作串行。
    #[cfg(feature = "discovery-runtime")]
    pub(crate) fn with_discovery_startup(&self, confirm: impl FnOnce()) {
        self.inner.state.with_discovery_ready(confirm);
    }

    /// 业务作用：封口就绪注册表:此后组件/业务不能再注册 readiness contributor。
    ///
    /// 由 Runner 在 Initialization 成功后、Ready 之前调用(与 `resources().seal()` 同处),
    /// 防止运行期无界新增贡献项名称。组件必须在 Start/UserHook 登记，hosted
    /// initializer 必须在 Initialization 登记。
    ///
    /// 幂等,重复调用无副作用。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：无返回值；关闭新增贡献项入口，已有项仍可更新，重复封口无副作用。
    pub(crate) fn seal_readiness(&self) {
        self.inner.readiness.seal();
    }

    /// 业务作用：返回 Web 监听器实际绑定的地址。
    ///
    /// Web Ready 尚未成功或应用未声明 Web 时返回 `None`。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：已发布的实际监听地址；未发布时为 None，此值本身不证明当前仍就绪。
    pub fn web_addr(&self) -> Option<SocketAddr> {
        self.inner.web_addr.get().copied()
    }

    /// 业务作用：获取当前配置视图中的不可变期望快照。
    ///
    /// 返回的 `Arc` 保证一次业务读取始终停留在同一版本。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：当前视图内配置快照的共享引用；持有期间内容不随后续发布改变。
    pub fn config(&self) -> Arc<ConfigSnapshot> {
        self.inner.config.load().snapshot().clone()
    }

    /// 业务作用：获取包含快照和各目标应用状态的同版本配置视图。
    ///
    /// 返回值可跨 await 保持一致。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：同次原子读取的配置与目标应用状态，可跨 await 保持该视图的一致性。
    pub fn config_view(&self) -> Arc<ConfigView> {
        self.inner.config.load()
    }

    /// 业务作用：区分来源观察进度与期望快照版本，允许同值来源变化独立被观测。
    ///
    /// 参数说明：无。
    ///
    /// 返回：严格加载入口已经受理的来源序号与规模，兼容入口或远端首拉前为空。
    pub fn config_observation(&self) -> Option<crate::ConfigObservation> {
        self.inner
            .strict_source
            .get()
            .and_then(|source| source.observation())
    }

    /// 业务作用：从一次原子配置视图读取中取得对应的 secret 快照。
    ///
    /// 真实值只能经其 `get(id).expose()` 取得,
    /// 不进普通 `config()` 树(树里 fragment 已 `<redacted>`)。secret 消费者据此取 material 并用
    /// `changed_ids` 判轮换。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：本次配置视图对应的凭据快照；与另一次独立 config() 调用之间可能发生重载。
    pub fn secrets(&self) -> Arc<nasecret::SecretSnapshot> {
        Arc::clone(self.inner.config.load().secrets())
    }

    /// 业务作用：让受管凭据资源与公开配置读取共享同一个原子发布点。
    ///
    /// 参数说明：无。
    ///
    /// 返回：配置存储的共享所有权；资源不持有 Application，从而不形成生命周期引用环。
    #[cfg(any(feature = "saga", feature = "saga-pgsql"))]
    pub(crate) fn saga_config_store(&self) -> Arc<ConfigStore> {
        Arc::clone(&self.inner.config)
    }

    /// 业务作用：从当前单一快照反序列化完整强类型配置。
    ///
    /// 目标类型 `T` 必须拥有反序列化结果。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：当前完整配置的拥有型值；目标类型与配置结构不匹配时返回反序列化错误。
    pub fn config_as<T: DeserializeOwned>(&self) -> ApplicationResult<T> {
        self.config().deserialize()
    }

    /// 业务作用：从当前单一快照读取并反序列化指定配置段。
    ///
    /// 参数说明：
    ///
    /// - `path`：使用 `.` 或 `/` 分隔的配置节点路径。
    ///
    /// 返回：指定节点的拥有型值；路径缺失或类型不匹配时返回配置错误。
    pub fn config_section<T: DeserializeOwned>(&self, path: &str) -> ApplicationResult<T> {
        self.config().section(path)
    }

    /// 业务作用：订阅配置视图的原子版本更新。
    ///
    /// 新 receiver 的初值就是调用时的完整当前视图。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：以当前视图为初值的 watch 接收端；慢消费者可合并中间更新，不承诺逐版本排队。
    pub fn subscribe_config(&self) -> watch::Receiver<Arc<ConfigView>> {
        self.inner.config.subscribe()
    }

    /// 业务作用：在 UserHook 开放阶段登记一个无 qualifier 的业务资源。
    ///
    /// 参数说明：
    ///
    /// - `value`：把所有权交给 Application 的线程安全业务资源。
    ///
    /// 返回：资源登记成功后归应用所有；窗口已关闭、类型键重复或资源表封口时拒绝。
    ///
    /// # 字段注入
    ///
    /// Service 在 UserHook 返回前登记；Prepare 完成后，具有 `#[resource]` 字段的组件可克隆同类型的值。
    /// 注入的类型须实现 `Clone + Send + Sync + 'static`，例如登记 `Arc<Client>` 对应
    /// `#[resource] client: Arc<Client>`。Batch 的工作负载在组件装配之后运行，其中的登记供后续查找。
    /// 同类型具名键使用 [`Self::register_named`]。
    pub fn register<T>(&self, value: T) -> ApplicationResult<()>
    where
        T: Send + Sync + 'static,
    {
        self.register_user_resource(None::<&str>, value, None)
    }

    /// 业务作用：在同一资源类型下登记一个带 qualifier 的业务资源。
    ///
    /// 参数说明：
    ///
    /// - `qualifier`：区分同类型实例的非空稳定名称。
    /// - `value`：把所有权交给 Application 的线程安全业务资源。
    ///
    /// 返回：按类型与 qualifier 唯一登记；窗口关闭、名称非法、同键重复或资源表封口时拒绝。
    ///
    /// # 字段注入
    ///
    /// 在 Service UserHook 返回前登记 `app.register_named("orders", lane)?`，组件可用
    /// `#[resource(name = "orders")] producer: ProducerLane` 读取。类型必须与传入值一致，
    /// 名称必须与 qualifier 一致。initializer 已晚于本轮字段装配；UserHook 结束后登记门关闭。
    pub fn register_named<T>(&self, qualifier: impl AsRef<str>, value: T) -> ApplicationResult<()>
    where
        T: Send + Sync + 'static,
    {
        self.register_user_resource(Some(qualifier), value, None)
    }

    /// 业务作用：登记一个需要显式异步 shutdown 的业务资源。
    ///
    /// 参数说明：
    ///
    /// - `value`：实现 ManagedResource 且 Drop 保持非阻塞的资源所有权。
    ///
    /// 返回：登记资源及异步关闭责任；窗口关闭、同类型键重复或封口时拒绝，成功项由应用统一停机。
    /// 该条目持有独占关闭责任，字段装配会拒绝直接注入。需要共享该能力时，用 [`Self::register`]
    /// 另行登记一个可克隆的使用句柄。
    pub fn register_managed<T>(&self, value: T) -> ApplicationResult<()>
    where
        T: ManagedResource,
    {
        self.register_user_resource(
            None::<&str>,
            value,
            Some(crate::resources::shutdown_managed::<T>),
        )
    }

    /// 业务作用：登记一个带 qualifier 且需要显式异步 shutdown 的业务资源。
    ///
    /// 参数说明：
    ///
    /// - `qualifier`：区分同类型受管资源的非空稳定名称。
    /// - `value`：实现 ManagedResource 且 Drop 保持非阻塞的资源所有权。
    ///
    /// 返回：按类型与 qualifier 登记资源及关闭责任；非法名称、重名、关闭窗口或封口时拒绝。
    /// 有异步关闭责任的条目由容器独占。组件用 `#[resource]` 共享该能力时，请通过
    /// [`Self::register_named`] 另行发布可克隆的使用句柄。
    pub fn register_named_managed<T>(
        &self,
        qualifier: impl AsRef<str>,
        value: T,
    ) -> ApplicationResult<()>
    where
        T: ManagedResource,
    {
        self.register_user_resource(
            Some(qualifier),
            value,
            Some(crate::resources::shutdown_managed::<T>),
        )
    }

    /// 业务作用：在 UserHook 内提交业务资源，并让被拒资源在登记门外归还。
    ///
    /// 参数说明：
    /// - `name`：具名资源键，省略时使用类型键。
    /// - `value`：待移交给业务资源 owner 的值。
    /// - `shutdown`：受管资源的异步关闭入口，普通资源省略。
    ///
    /// 返回：资源成功发布时返回成功；名称、窗口或目录拒绝时不发布值，原错误不受值析构影响。
    fn register_user_resource<T: Send + Sync + 'static>(
        &self,
        name: Option<impl AsRef<str>>,
        value: T,
        shutdown: Option<crate::resources::ErasedShutdown>,
    ) -> ApplicationResult<()> {
        use crate::resources::{prepare_resource_name, PendingResource, ResourceOwner};

        let operation = if shutdown.is_some() {
            "managed resource registration"
        } else {
            "resource registration"
        };
        let mut pending = PendingResource::new(value, ResourceOwner::Business, shutdown);
        let open = self.ensure_user_hook_open(operation);
        let name = prepare_resource_name(name, open.is_ok());
        open?;
        // 名称转换在锁外完成；在锁内复查封口状态，避免前一次检查与停机交错时迟到发布。
        let result = {
            let _gate = self
                .inner
                .user_registration_gate
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            self.ensure_user_hook_open(operation)
                .and_then(|()| self.inner.resources.commit_resource(&mut pending, name?))
        };
        drop(pending);
        result
    }

    /// 业务作用：在 UserHook 期间登记一个只在应用停机阶段执行一次的异步业务任务。
    ///
    /// 任务所有权在登记成功后立即交给 Application；Runner 会在受监督任务收口之后、业务资源释放
    /// 之前按优先级顺序执行，并将单项失败、超时或 panic 隔离到停机报告中。
    /// 已接管 future 在注册表、待执行列表和执行中均隔离单次析构展开；外层直接取消时只同步告警，
    /// 不保证运行异步停机主体，也不生成正常停机报告。
    ///
    /// 参数说明：
    /// - `priority`：业务停机任务集合内的顺序，数值越小越先执行。
    /// - `name`：应用内唯一的稳定任务名；首尾空白会被去除，名称不能为空、超长、含控制字符、URL、
    ///   凭据语义词或明显随机标识。调用方必须使用固定业务名称，不能拼接对象身份或秘密。
    /// - `task`：已经构造完成、只在停机阶段由 Runner 执行一次的异步任务；任务不能执行阻塞 I/O。
    ///
    /// 返回：任务完整写入当前 Application 的登记集合时成功；UserHook 尚未开放或已经关闭、名称非法、
    /// 重名、达到数量上限或拒绝后析构发生 panic 时返回错误，失败登记不会把 future 留在容器中。
    pub fn register_graceful_shutdown<N, F, O>(
        &self,
        priority: i32,
        name: N,
        task: F,
    ) -> ApplicationResult<()>
    where
        N: Into<Arc<str>>,
        F: std::future::Future<Output = O> + Send + 'static,
        O: ShutdownTaskOutput,
    {
        let name = name.into();
        let future: crate::shutdown::ShutdownTaskFuture =
            Box::pin(async move { task.await.into_shutdown_task_result() });
        let mut future = Some(future);
        let result = {
            let _gate = self
                .inner
                .user_registration_gate
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            self.ensure_user_hook_open("graceful shutdown task registration")
                .and_then(|()| {
                    self.inner
                        .shutdown_tasks
                        .register(priority, name, &mut future)
                })
        };
        // 名称转换与拒绝后的析构都可能重入 Application；必须位于登记门之外，避免业务代码自锁。
        if future.is_some_and(crate::shutdown::release_shutdown_task) {
            return Err(ApplicationError::new(
                ComponentId::Application,
                ApplicationPhase::UserHook,
                "rejected graceful shutdown task panicked while being released",
            ));
        }
        result
    }

    /// 业务作用：在 Service UserHook 装配窗口登记一个运行时 initializer。
    ///
    /// 参数说明：
    /// - `spec`：包含 canonical 身份、顺序、依赖与生存类型的元数据。
    /// - `initializer`：在三轮全局屏障之间保持状态的唯一实例。
    ///
    /// 返回：整项在 UserHook 结束前线性化写入时成功；拒绝时隔离实例释放，保留 Batch、窗口或规格错误。
    pub fn register_initializer<I>(
        &self,
        spec: crate::InitializerSpec,
        initializer: I,
    ) -> ApplicationResult<()>
    where
        I: crate::Initialization,
    {
        // 门禁拒绝也会释放调用方移交的实例；先建立保护，避免析构展开覆盖登记错误。
        let mut initializer = Some(crate::initialization::own_initializer(Box::new(
            initializer,
        )));
        let _gate = self
            .inner
            .user_registration_gate
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        self.ensure_user_hook_open("initializer registration")?;
        if self.info().mode() != ApplicationMode::Service {
            return Err(ApplicationError::new(
                ComponentId::Application,
                ApplicationPhase::UserHook,
                "runtime initializers are only accepted during the Service user hook",
            ));
        }
        self.inner.initializers.register(spec, &mut initializer)
    }

    /// 业务作用：异步借用一个无 qualifier 的已登记资源。
    ///
    /// 类型 `T` 参与资源 key，并把返回守卫生命周期绑定到当前 Application 借用。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：该类型的借用守卫，约束资源释放时序；未登记或资源已进入关闭态时失败。
    pub async fn resource<T>(&self) -> ApplicationResult<ResourceRef<'_, T>>
    where
        T: Send + Sync + 'static,
    {
        self.inner.resources.get().await
    }

    /// 业务作用：异步借用一个指定 qualifier 的已登记资源。
    ///
    /// 参数说明：
    ///
    /// - `qualifier`：登记时使用的非空稳定名称。
    ///
    /// 返回：匹配类型和 qualifier 的借用守卫；名称非法、资源不存在或关闭时失败。
    pub async fn named_resource<T>(
        &self,
        qualifier: impl AsRef<str>,
    ) -> ApplicationResult<ResourceRef<'_, T>>
    where
        T: Send + Sync + 'static,
    {
        self.inner.resources.get_named(qualifier).await
    }

    /// 业务作用：登记一个异常退出只进入报告、不主动终止 Service 的后台任务。
    ///
    /// 参数说明：
    ///
    /// - `name`：同一任务组内唯一且非空的稳定任务名。
    /// - `task`：接收组级子取消令牌并返回拥有所有捕获值的 future 的工厂。
    ///
    /// 返回：监督器确认登记后的任务 ID；窗口关闭、名称非法或登记被拒绝时返回错误，不代表任务已经完成。
    pub async fn spawn_background<N, F, Fut>(&self, name: N, task: F) -> ApplicationResult<TaskId>
    where
        N: Into<Arc<str>>,
        F: FnOnce(CancellationToken) -> Fut + Send + 'static,
        Fut: std::future::Future<Output = anyhow::Result<()>> + Send + 'static,
    {
        self.spawn_task(name.into(), TaskKind::Background, task)
            .await
    }

    /// 业务作用：登记一个在 Running 状态提前退出就触发失败停机的关键任务。
    ///
    /// 参数说明：
    ///
    /// - `name`：同一任务组内唯一且非空的稳定任务名。
    /// - `task`：接收组级子取消令牌并返回拥有所有捕获值的 future 的工厂。
    ///
    /// 返回：监督器确认登记后的关键任务 ID；登记失败返回错误，运行期提前退出由 Runner 触发失败停机。
    pub async fn spawn_critical<N, F, Fut>(&self, name: N, task: F) -> ApplicationResult<TaskId>
    where
        N: Into<Arc<str>>,
        F: FnOnce(CancellationToken) -> Fut + Send + 'static,
        Fut: std::future::Future<Output = anyhow::Result<()>> + Send + 'static,
    {
        if self.info().mode() == ApplicationMode::Batch {
            return Err(ApplicationError::new(
                ComponentId::Supervisor,
                ApplicationPhase::UserHook,
                "critical managed tasks are not allowed in batch mode",
            ));
        }
        self.spawn_task(name.into(), TaskKind::Critical, task).await
    }

    /// 业务作用：在 UserHook 登记一个只有 Application 发布 Ready 后才构造并 poll 的关键服务任务。
    ///
    /// 该入口用于业务自管 listener 或其它入站端点：启动失败、初始化未完成或已进入
    /// 停机时，任务工厂不会被调用。运行后提前退出与 `spawn_critical` 相同，触发故障停机。
    ///
    /// 参数说明：
    /// - `name`：应用任务组内唯一且非空的稳定名称。
    /// - `serve`：Ready 发布后才接收组级取消令牌并构造服务 future 的一次性工厂。
    ///
    /// 返回：Supervisor 完整受理等待任务后返回真实 `TaskId`；Batch、非 UserHook、重名或通道关闭时返回错误。
    pub async fn serve_when_ready<N, F, Fut>(&self, name: N, serve: F) -> ApplicationResult<TaskId>
    where
        N: Into<Arc<str>>,
        F: FnOnce(CancellationToken) -> Fut + Send + 'static,
        Fut: std::future::Future<Output = anyhow::Result<()>> + Send + 'static,
    {
        self.ensure_user_hook_open("ready-gated service registration")?;
        if self.info().mode() != ApplicationMode::Service {
            return Err(ApplicationError::new(
                ComponentId::Supervisor,
                ApplicationPhase::UserHook,
                "ready-gated services are not allowed in Batch mode",
            ));
        }
        let name = name.into();
        if name.trim().is_empty() {
            return Err(ApplicationError::new(
                ComponentId::Supervisor,
                ApplicationPhase::UserHook,
                "ready-gated service name cannot be empty",
            ));
        }
        let token = self.inner.supervisor.task_token();
        let application = self.clone();
        let guarded: ManagedTaskFuture = Box::pin(async move {
            let mut states = application.subscribe_state();
            loop {
                match *states.borrow() {
                    ApplicationState::Starting => {}
                    ApplicationState::Ready => break,
                    ApplicationState::Stopping
                    | ApplicationState::Stopped
                    | ApplicationState::Failed => return Ok(()),
                }
                tokio::select! {
                    _ = token.cancelled() => return Ok(()),
                    changed = states.changed() => {
                        if changed.is_err() {
                            return Ok(());
                        }
                    }
                }
            }
            serve(token).await
        });
        self.inner
            .supervisor
            .register(name, TaskKind::Critical, guarded)
            .await
    }

    /// 业务作用：按名称获取数据源连接池句柄。
    ///
    /// 返回 clone handle 是 `MySqlPool` 自身的共享语义（内部就是 `Arc` 池），不等于把资源移出容器；
    /// 单库配置 `database` 注册在 `default` 名下。
    ///
    /// 参数说明：
    /// - `name`：数据源 qualifier；单库配置固定使用 `default`。
    ///
    /// 返回：当前 Application 仍处于 Starting/Ready 且名称存在时返回共享 pool；停机、缺失或
    /// 组件未声明时返回类型化错误。
    #[cfg(feature = "db")]
    pub async fn datasource(&self, name: &str) -> ApplicationResult<natx::MySqlPool> {
        self.ensure_component_declared(
            ComponentId::Db,
            ApplicationPhase::Running,
            "datasource access",
        )?;
        self.ensure_infrastructure_lookup_open(ComponentId::Db, "datasource access")?;
        crate::db::datasource_handle(self, name).await
    }

    /// 业务作用：获取规范化 `default` datasource，作为单库兼容配置与无参装载的唯一快捷入口。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：`default` 已由当前 Application 发布时返回共享 pool；缺失时失败且不猜测其它实例。
    #[cfg(feature = "db")]
    pub async fn default_datasource(&self) -> ApplicationResult<natx::MySqlPool> {
        self.datasource(crate::db::DEFAULT_DATASOURCE).await
    }

    /// 业务作用：按名称获取受 Application catalog 保护的 PostgreSQL datasource。
    ///
    /// 参数说明：
    /// - `name`：跨 driver 唯一的 datasource qualifier。
    ///
    /// 返回：名称存在且 driver 为 PostgreSQL 时返回共享 PgPool；错配、缺失或停机时返回类型化错误。
    #[cfg(feature = "db-pgsql")]
    pub async fn pg_datasource(&self, name: &str) -> ApplicationResult<natx_pgsql::PgPool> {
        self.ensure_component_declared(
            ComponentId::Db,
            ApplicationPhase::Running,
            "PostgreSQL datasource access",
        )?;
        self.ensure_infrastructure_lookup_open(ComponentId::Db, "PostgreSQL datasource access")?;
        crate::db::pg_datasource_handle(self, name).await
    }

    /// 业务作用：获取 `default` 名下的 PostgreSQL datasource，不猜测其它唯一实例。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：`default` 实际绑定 PostgreSQL 时返回 pool；绑定 MySQL 或缺失时返回明确错误。
    #[cfg(feature = "db-pgsql")]
    pub async fn default_pg_datasource(&self) -> ApplicationResult<natx_pgsql::PgPool> {
        self.pg_datasource(crate::db::DEFAULT_DATASOURCE).await
    }

    /// 业务作用：按名称获取受 Application catalog 保护的 SQLite datasource。
    ///
    /// 参数说明：
    /// - `name`：跨 driver 唯一的 datasource qualifier。
    ///
    /// 返回：名称存在且 driver 为 SQLite 时返回共享来源使用句柄；错配、缺失或停机时返回类型化错误。
    #[cfg(feature = "db-sqlite")]
    pub async fn sqlite_datasource(
        &self,
        name: &str,
    ) -> ApplicationResult<natx_sqlite::SqliteDataSource> {
        self.ensure_component_declared(
            ComponentId::Db,
            ApplicationPhase::Running,
            "SQLite datasource access",
        )?;
        self.ensure_infrastructure_lookup_open(ComponentId::Db, "SQLite datasource access")?;
        crate::db::sqlite_datasource_handle(self, name).await
    }

    /// 业务作用：获取 `default` 名下的 SQLite datasource，不猜测其它唯一实例。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：`default` 实际绑定 SQLite 时返回来源使用句柄；绑定其它 driver 或缺失时返回明确错误。
    #[cfg(feature = "db-sqlite")]
    pub async fn default_sqlite_datasource(
        &self,
    ) -> ApplicationResult<natx_sqlite::SqliteDataSource> {
        self.sqlite_datasource(crate::db::DEFAULT_DATASOURCE).await
    }

    /// 业务作用：为某数据源登记一组业务嵌入 migration,交由 DB 组件在监听器 Ready 前运行门禁。
    ///
    /// migration 属**业务 schema**,不进共享 runtime;业务在 UserHook 用
    /// `sqlx::migrate!("./migrations")` 构造 [`Migrator`](crate::Migrator) 并按数据源名登记。
    /// 具体裁决(disabled/validate/apply)由配置 `database.migrations.mode`(多库为
    /// `datasources.<名>.migrations.mode`)决定,生产默认 `validate`(只读校验版本一致,绝不改
    /// schema)。门禁在 DB 组件 Prepare 阶段执行，早于 initializer 与任何
    /// 监听器接流、任何 Kafka consumer 启动之前完成;校验失败(未应用、checksum 漂移)直接 fail
    /// startup,监听端口从不对外服务。
    ///
    /// 不新增 `"migration"` 组件字符串:它是已声明 `db` 组件的 Prepare 子阶段。
    ///
    /// 参数说明：
    ///
    /// - `datasource`:目标数据源 qualifier，trim 后为 1 至 128 字节；单库配置固定 `default`，须与已配置数据源同名。
    /// - `migrator`:业务 `sqlx::migrate!(...)` 生成的嵌入式 migrator。
    ///
    /// 返回：Service UserHook 内登记成功时返回 `Ok`；非 UserHook 阶段、未声明 `db` 组件、
    /// 数据源名为空或超过 128 字节、同一数据源重复登记、计划超过 128 项，或 Ready 已封口时返回
    /// 阶段错误。门禁运行期的未应用/漂移/后端错误在 DB 组件 Prepare 阶段转成启动失败(只含版本与稳定
    /// reason,不含 SQL 正文)。
    ///
    /// # 示例
    ///
    /// ```ignore
    /// app.configure_migrations("default", sqlx::migrate!("./migrations"))?;
    /// ```
    #[cfg(any(feature = "db", feature = "db-pgsql", feature = "db-sqlite"))]
    pub fn configure_migrations(
        &self,
        datasource: &str,
        migrator: crate::Migrator,
    ) -> ApplicationResult<()> {
        // 与 ws/router 定制登记同一把 Hook 边界线性化锁:先持锁再复查门,消除"检查时开放、写入时
        // Hook 已结束"的竞态。
        let _gate = self
            .inner
            .user_registration_gate
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        self.ensure_user_hook_open("migration registration")?;
        self.ensure_component_declared(
            ComponentId::Db,
            ApplicationPhase::UserHook,
            "migration registration",
        )?;
        // Batch 的 Prepare 早于其工作负载 UserHook，此时登记迁移已经错过该边界。
        // 因此只接纳 Service 动态计划；Batch 须用静态 MIGRATION_PLANS 参与工作负载之前的门禁。
        if self.inner.info.mode() == ApplicationMode::Batch {
            return Err(ApplicationError::new(
                ComponentId::Db,
                ApplicationPhase::UserHook,
                "configure_migrations requires Service mode; Batch must register static MIGRATION_PLANS before its workload",
            ));
        }
        let datasource = datasource.trim();
        if datasource.is_empty() || datasource.len() > 128 {
            return Err(ApplicationError::new(
                ComponentId::Db,
                ApplicationPhase::UserHook,
                "configure_migrations datasource name must contain 1 to 128 bytes",
            ));
        }
        let mut slot = self
            .inner
            .migrations
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let Some(registrations) = slot.as_mut() else {
            return Err(ApplicationError::new(
                ComponentId::Db,
                ApplicationPhase::Ready,
                "migration registration is closed; configure_migrations is only available while the application startup hook is running",
            ));
        };
        // 同一数据源只能登记一组 migration:门禁按数据源执行一次,重复登记会产生歧义。
        if registrations.iter().any(|(name, _)| name == datasource) {
            return Err(ApplicationError::new(
                ComponentId::Db,
                ApplicationPhase::UserHook,
                format!("datasource `{datasource}` already has a registered migration set"),
            ));
        }
        // 在 Hook 内即限制保留容量；Prepare 仍会合并静态工厂并复验总量，不能用动态上限代替总量门禁。
        if registrations.len() >= 128 {
            return Err(ApplicationError::new(
                ComponentId::Db,
                ApplicationPhase::UserHook,
                "configure_migrations supports at most 128 datasource plans",
            ));
        }
        registrations.push((datasource.to_owned(), migrator));
        Ok(())
    }

    /// 业务作用：由 `TelemetryComponent` 在 Start 阶段发布配置驱动的有界 span 导出器。
    ///
    /// 早于流量入口 Ready 发布,使 Web 等生产者在其 Ready 装配时即可取到 exporter 入队。重复发布返回
    /// 带 Telemetry 组件身份的错误。
    ///
    /// 参数说明：
    ///
    /// - `exporter`:遥测组件按 `telemetry.queue_capacity` 创建的有界导出器。
    ///
    /// 返回：首次发布导出器成功；重复发布返回 Telemetry Start 错误并保留原导出器。
    #[cfg(feature = "telemetry")]
    pub(crate) fn publish_telemetry_exporter(
        &self,
        exporter: std::sync::Arc<natelemetry::BoundedSpanExporter>,
    ) -> ApplicationResult<()> {
        self.inner.telemetry_exporter.set(exporter).map_err(|_| {
            ApplicationError::new(
                ComponentId::Telemetry,
                ApplicationPhase::Start,
                "telemetry exporter was already published",
            )
        })
    }

    /// 业务作用：由遥测组件发布唯一 OTLP 指标出口状态，供管理面读取导出结果。
    ///
    /// 参数说明：
    /// - `state`: 导出任务与 Application 共享的原子计数状态。
    ///
    /// 返回：首次发布成功；重复发布以 Telemetry Start 错误拒绝。
    #[cfg(feature = "telemetry")]
    pub(crate) fn publish_otlp_metrics_state(
        &self,
        state: std::sync::Arc<crate::telemetry::OtlpMetricsState>,
    ) -> ApplicationResult<()> {
        self.inner.otlp_metrics_state.set(state).map_err(|_| {
            ApplicationError::new(
                ComponentId::Telemetry,
                ApplicationPhase::Start,
                "OTLP metrics state was already published",
            )
        })
    }

    /// 业务作用：获取遥测组件发布的有界 span 导出器;未声明遥测组件或未启用时返回 `None`。
    ///
    /// span 生产者用它非阻塞入队,拿不到即表示遥测未激活,直接跳过入队。
    /// Web、调度与消息组件都只取得该只写能力，不能接管 exporter 生命周期。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：已发布导出器的共享句柄；尚未发布时为 None，不在读取时启动导出任务。
    #[cfg(feature = "telemetry")]
    pub(crate) fn telemetry_exporter(
        &self,
    ) -> Option<std::sync::Arc<natelemetry::BoundedSpanExporter>> {
        self.inner.telemetry_exporter.get().cloned()
    }

    /// 业务作用：返回只写 span 记录器，不暴露 exporter 接收端、flush 或关闭权限。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：仅具备写入能力的记录器；导出器未发布时为 None，不开放 flush 或关闭权。
    #[cfg(feature = "telemetry")]
    pub fn span_recorder(&self) -> Option<natelemetry::SpanRecorder> {
        self.telemetry_exporter()
            .map(natelemetry::SpanRecorder::new)
    }

    /// 业务作用：返回遥测有界队列/丢弃计数摘要；组件未启用时返回 `None`。
    ///
    /// 摘要不包含 OTLP endpoint、span 名或属性正文，可安全用于受保护的管理端。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：当前有界导出队列的计数快照；导出器未发布时为 None，不包含端点和 span 正文。
    #[cfg(feature = "telemetry")]
    pub fn telemetry_snapshot(&self) -> Option<natelemetry::ExporterSnapshot> {
        self.inner
            .telemetry_exporter
            .get()
            .map(|exporter| exporter.snapshot())
    }

    /// 业务作用：返回 OTLP 指标批次、样本与失败摘要，不暴露 endpoint 或 label 值。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：显式配置 `telemetry.otlp_metrics_endpoint` 时返回当前累计值；未启用时返回 `None`。
    #[cfg(feature = "telemetry")]
    pub fn otlp_metrics_snapshot(&self) -> Option<crate::telemetry::OtlpMetricsSnapshot> {
        self.inner
            .otlp_metrics_state
            .get()
            .map(|state| state.snapshot())
    }

    /// 业务作用：显式记录一个业务子 span。
    ///
    /// 给 db/redis/kafka 等**非 web 调用点**用的显式插桩入口:业务把 handler 里拿到的
    /// [`TraceContext`](natelemetry::TraceContext)(Web trace 中间件写入请求扩展)**显式传入**,本方法
    /// 以其为父派生一个新 span-id 的子 span 并非阻塞入队——同一 trace-id 串起 Web 服务端 span 与业务
    /// 子操作 span。不做任何隐式 ambient 上下文透传:拿不到/不想传上下文就不产 span,纪律与全框架一致。
    ///
    /// 遥测组件未声明/未启用时为无副作用空操作;队列满时丢弃并计数,绝不阻塞业务。`name` 必须低基数
    /// (如 `"db select order"`),不得含用户输入或主键值。
    ///
    /// 参数说明：
    ///
    /// - `name`:低基数 span 名。
    /// - `trace`:父链路上下文(通常来自请求扩展),子 span 沿用其 trace-id。
    ///
    /// 返回：无；遥测未启用时直接结束，启用时仅尝试非阻塞入队。
    #[cfg(feature = "telemetry")]
    pub fn record_span(&self, name: impl Into<String>, trace: &natelemetry::TraceContext) {
        let Some(exporter) = self.inner.telemetry_exporter.get() else {
            return;
        };
        // child() 把新 span-id 写进 parent_id 段,故 parent_id_hex() 即本子 span 的 span-id(与 Web
        // trace 中间件 `trace_context_export` 的取法一致)。
        let child = trace.child(natelemetry::random_span_id());
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|elapsed| elapsed.as_nanos().min(u128::from(u64::MAX)) as u64)
            .unwrap_or(0);
        let _ = exporter.export(natelemetry::SpanRecord {
            name: name.into(),
            trace_id_hex: child.trace_id_hex(),
            span_id_hex: child.parent_id_hex(),
            parent_span_id_hex: Some(trace.parent_id_hex()),
            // 业务子操作是进程内 span,不得冒充服务端 span(SERVER 由 Web trace 中间件产)。
            kind: natelemetry::SpanKind::Internal,
            start_unix_nano: now,
            end_unix_nano: now,
            http_status_code: None,
            attributes: Vec::new(),
        });
    }

    /// 业务作用：取走并封口 UserHook 登记的全部迁移门禁项(DB 组件 Prepare 阶段调用一次)。
    ///
    /// 取走后队列置 `None`,此后 `configure_migrations` 一律返回封口错误。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：合并静态工厂后的迁移集合或收集错误；无论后续收集是否成功，动态登记队列都已封口。
    #[cfg(any(feature = "db", feature = "db-pgsql", feature = "db-sqlite"))]
    pub(crate) fn take_migrations(&self) -> ApplicationResult<Vec<MigrationRegistration>> {
        let runtime = self
            .inner
            .migrations
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take()
            .unwrap_or_default();
        crate::migrations::collect(runtime)
    }

    /// 业务作用：按名称获取 Redis 客户端句柄。
    ///
    /// 参数说明：
    /// - `name`： Redis 实例 qualifier；单实例配置固定使用 `default`。
    ///
    /// 返回：当前 Application 仍处于 Starting/Ready 且名称存在时返回同一受管客户端；停机、
    /// 缺失或组件未声明时返回类型化错误。
    #[cfg(feature = "redis")]
    pub async fn redis(&self, name: &str) -> ApplicationResult<Arc<nadis::RedisClient>> {
        self.ensure_component_declared(
            ComponentId::Redis,
            ApplicationPhase::Running,
            "redis client access",
        )?;
        self.ensure_infrastructure_lookup_open(ComponentId::Redis, "redis client access")?;
        crate::redis::redis_handle(self, name).await
    }

    /// 业务作用：获取 Redis 的规范化默认 source，对应无参资源装载语义。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：`primary`/`default` 配置已发布时返回同一 `Arc<RedisClient>`；缺失时失败。
    #[cfg(feature = "redis")]
    pub async fn default_redis(&self) -> ApplicationResult<Arc<nadis::RedisClient>> {
        self.redis(crate::redis::DEFAULT_REDIS).await
    }

    /// 业务作用：按 client name 获取 Kafka 的受控发布、健康和运行控制句柄。
    ///
    /// 句柄不会暴露 `KafkaProxy`、consumer registry 或 shutdown 权；最终关闭始终由
    /// Application active stack 执行。
    ///
    /// 参数说明：
    /// - `name`： `kafka.client_name` 或 `kafkas` map key；必须非空且已经在 Start 发布。
    ///
    /// 返回：当前 Application 仍处于 Starting/Ready 且名称存在时返回共享底层 client 的轻量
    /// 受控句柄，克隆不会新建连接。
    ///
    /// # 错误
    ///
    /// 组件未声明、Application 已进入停机、client 不存在或尚未完成 Start 发布时返回 Kafka 组件错误。
    #[cfg(feature = "kafka")]
    pub fn kafka(&self, name: &str) -> ApplicationResult<crate::capabilities::KafkaHandle> {
        self.ensure_component_declared(
            ComponentId::Kafka,
            ApplicationPhase::Running,
            "kafka capability access",
        )?;
        self.ensure_infrastructure_lookup_open(ComponentId::Kafka, "kafka capability access")?;
        let capability = self.inner.kafka_runtime.client(name).ok_or_else(|| {
            ApplicationError::new(
                ComponentId::Kafka,
                ApplicationPhase::Running,
                format!("kafka client `{name}` is not configured or has not completed Start"),
            )
        })?;
        Ok(crate::capabilities::KafkaHandle::new(
            capability,
            Arc::clone(&self.inner.state),
        ))
    }

    /// 业务作用：获取显式命名为 `default` 的 Kafka client，不猜测唯一 client 或第一个条目。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：完整受管 client 表中存在 `default` 时返回受控句柄；否则返回 Kafka 组件错误。
    #[cfg(feature = "kafka")]
    pub fn default_kafka(&self) -> ApplicationResult<crate::capabilities::KafkaHandle> {
        self.kafka("default")
    }

    /// 业务作用：获取日志组件的只读运行时能力句柄。
    ///
    /// 日志底层是进程级订阅器而不是实例客户端；句柄用于确认容器管理的初始化与生命周期，日志事件
    /// 继续通过公开日志门面写入，配置重应用和文件关闭权不对业务开放。
    ///
    /// 应用未声明日志组件时返回带日志组件身份的错误。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：已声明组件的受限观测句柄；未声明时返回 Log 错误，取得句柄不代表日志已初始化完成。
    #[cfg(feature = "log")]
    pub fn log(&self) -> ApplicationResult<crate::capabilities::LogHandle> {
        self.ensure_component_declared(
            ComponentId::Log,
            ApplicationPhase::Running,
            "log capability access",
        )?;
        Ok(crate::capabilities::LogHandle::new(
            Arc::clone(&self.inner.log_runtime),
            Arc::clone(&self.inner.state),
        ))
    }

    /// 业务作用：获取配置中心组件的受控拉取能力句柄。
    ///
    /// 句柄复用组件已经建立的连接，只开放读取远端原文；发布、删除、监听注册和关闭仍由容器统一管理。
    ///
    /// 应用未声明配置中心组件时返回明确错误。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：已声明组件的受控读取句柄；未声明时返回 NacosConfig 错误，连接可用性在实际读取时复验。
    #[cfg(feature = "nacos-config")]
    pub fn nacos_config(&self) -> ApplicationResult<crate::capabilities::NacosConfigHandle> {
        self.ensure_component_declared(
            ComponentId::NacosConfig,
            ApplicationPhase::Running,
            "config center capability access",
        )?;
        Ok(crate::capabilities::NacosConfigHandle::new(
            Arc::clone(&self.inner.nacos_config_runtime),
            Arc::clone(&self.inner.state),
        ))
    }

    /// 业务作用：获取 Web 组件的只读运行时能力句柄。
    ///
    /// 句柄可以查询真实监听地址、上下文前缀、预检路由清单、就绪状态和请求指标；它不持有也不返回
    /// 路由服务图、监听器、服务任务或资源容器，路由修改仍只能在 UserHook 使用 `configure_router`。
    ///
    /// 应用未声明 Web 组件时返回带 Web 组件身份的明确错误。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：已声明组件的只读 Web 句柄；未声明时返回 Web 错误，不授予监听器或路由变更权。
    #[cfg(feature = "web")]
    pub fn web(&self) -> ApplicationResult<crate::web_handle::WebHandle> {
        self.ensure_component_declared(
            ComponentId::Web,
            ApplicationPhase::Running,
            "web capability access",
        )?;
        Ok(crate::web_handle::WebHandle::new(
            Arc::clone(&self.inner.web_runtime),
            Arc::clone(&self.inner.state),
        ))
    }

    /// 业务作用：获取两级缓存运行时的只读能力句柄。
    ///
    /// 句柄只提供 generation、装配摘要和只读健康探针，不持有停机 owner，也不能替换后端。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：已声明组件对应的缓存观测句柄；未声明时拒绝，实际装配状态由句柄继续报告。
    #[cfg(feature = "cache")]
    pub fn cache(&self) -> ApplicationResult<cacheable::CacheHandle> {
        self.ensure_component_declared(
            ComponentId::Cache,
            ApplicationPhase::Running,
            "cache capability access",
        )?;
        Ok(cacheable::cache_handle())
    }

    /// 业务作用：从 Ready 阶段发布的静态业务路由事实与已登记的动态路由合同生成 OpenAPI 3.1 文档。
    ///
    /// `configure_router` 追加的不透明路由默认没有可审计的类型元数据，不自动入档；确有对外合同的
    /// 动态路由经 [`Self::register_route_contract`] 显式提交后与静态路由同等入档。授权标记同时合并
    /// 端点声明和当前 route policy 快照，避免把运行时收紧的路由误报成公开接口。
    ///
    /// 参数说明：
    /// - `title`：公开 API 文档标题。
    /// - `version`：应用对外声明的 API 版本。
    ///
    /// 返回：Web 能力已发布时返回合并静态与显式动态合同的 OpenAPI 3.1 JSON；能力未就绪时返回应用错误。
    #[cfg(feature = "web")]
    pub fn openapi_document(
        &self,
        title: &str,
        version: &str,
    ) -> ApplicationResult<serde_json::Value> {
        let web = self.web()?;
        let context_path = web.context_path().trim_end_matches('/');
        let policy_set = self.authz_registry().map(|registry| registry.current());
        let manifest = web.routes();
        let routes = manifest
            .iter()
            .filter(|route| matches!(route.origin(), crate::web_handle::WebRouteOrigin::Business))
            .map(|route| {
                let path = if context_path.is_empty() {
                    route.path().to_owned()
                } else {
                    format!("{context_path}{}", route.path())
                };
                let route_id = format!("{} {path}", route.method());
                // Axum 0.8 的 catch-all 写作 `{*tail}`，OpenAPI 路径模板仍是 `{tail}`。
                // route_id 保留真实 Axum 形式用于授权查找，只有文档路径去掉 `*`。
                let openapi_path = path
                    .split('/')
                    .map(|segment| {
                        segment
                            .strip_prefix("{*")
                            .and_then(|tail| tail.strip_suffix('}'))
                            .map_or_else(|| segment.to_owned(), |name| format!("{{{name}}}"))
                    })
                    .collect::<Vec<_>>()
                    .join("/");
                let mut parameters = Vec::new();
                for (location, factory) in [
                    (
                        naopenapi::ParameterLocation::Query,
                        route.query_parameters(),
                    ),
                    (
                        naopenapi::ParameterLocation::Header,
                        route.header_parameters(),
                    ),
                ] {
                    if let Some(factory) = factory {
                        parameters.extend(factory().iter().map(|parameter| {
                            let schema = (parameter.schema)();
                            naopenapi::ParameterContract {
                                name: parameter.name.to_owned(),
                                location,
                                required: parameter.required,
                                schema: naopenapi::SchemaContract {
                                    name: schema.name.to_owned(),
                                    json_schema: schema.json_schema.to_owned(),
                                },
                            }
                        }));
                    }
                }
                let additional_responses = route
                    .additional_responses()
                    .map(|factory| {
                        factory()
                            .iter()
                            .map(|response| naopenapi::ResponseContract {
                                status: response.status,
                                description: response.description.to_owned(),
                                media_type: response.produces.map(str::to_owned),
                                schema: response.schema.map(|factory| {
                                    let schema = factory();
                                    naopenapi::SchemaContract {
                                        name: schema.name.to_owned(),
                                        json_schema: schema.json_schema.to_owned(),
                                    }
                                }),
                            })
                            .collect()
                    })
                    .unwrap_or_default();
                naopenapi::RouteContract {
                    method: route.method().to_owned(),
                    path: openapi_path,
                    operation_id: route.handler().to_owned(),
                    consumes: route.consumes().map(str::to_owned),
                    produces: route.produces().map(str::to_owned),
                    request_schema: route.request_schema().map(|factory| {
                        let schema = factory();
                        naopenapi::SchemaContract {
                            name: schema.name.to_owned(),
                            json_schema: schema.json_schema.to_owned(),
                        }
                    }),
                    response_schema: route.response_schema().map(|factory| {
                        let schema = factory();
                        naopenapi::SchemaContract {
                            name: schema.name.to_owned(),
                            json_schema: schema.json_schema.to_owned(),
                        }
                    }),
                    parameters,
                    success_status: route.success_status(),
                    additional_responses,
                    streaming: route.streaming(),
                    auth_required: route.auth_required()
                        || policy_set
                            .as_ref()
                            .is_some_and(|policies| policies.is_protected(&route_id)),
                }
            });
        // 动态路由的显式合同与静态路由同等入档;同 method/path 与 operation_id 冲突由
        // generate 的既有校验统一拒绝,不在此处重复实现。授权标记同样合并当前策略快照,
        // 避免运行时被策略收紧的动态路由在文档中误报为公开接口。
        let routes = routes.chain(self.dynamic_route_contracts().into_iter().map(
            |mut contract| {
                let effective_path = if context_path.is_empty() {
                    contract.path.clone()
                } else {
                    format!("{context_path}{}", contract.path)
                };
                let route_id = format!("{} {effective_path}", contract.method);
                contract.auth_required = contract.auth_required
                    || policy_set
                        .as_ref()
                        .is_some_and(|policies| policies.is_protected(&route_id));
                // 授权仍使用真实 Axum route ID；OpenAPI 只转换 catch-all 语法，并必须把
                // Application 的挂载前缀写进公开 path，避免文档把不存在的根路径暴露给调用方。
                contract.path = effective_path
                    .split('/')
                    .map(|segment| {
                        segment
                            .strip_prefix("{*")
                            .and_then(|tail| tail.strip_suffix('}'))
                            .map_or_else(|| segment.to_owned(), |name| format!("{{{name}}}"))
                    })
                    .collect::<Vec<_>>()
                    .join("/");
                contract
            },
        ));
        naopenapi::generate(title, version, routes).map_err(|error| {
            ApplicationError::with_source(
                ComponentId::Web,
                ApplicationPhase::Running,
                "OpenAPI document generation failed",
                error,
            )
        })
    }

    /// 业务作用：获取 Web Ready 发布的只读 mapping 安全运行时句柄。
    ///
    /// 返回：Web 已完成路由计划审计时返回句柄；尚未发布或未声明 Web 组件时返回阶段错误。
    ///
    /// 参数说明: 无。
    #[cfg(feature = "web")]
    pub fn mapping(&self) -> ApplicationResult<crate::MappingHandle> {
        self.ensure_component_declared(
            ComponentId::Web,
            ApplicationPhase::Running,
            "mapping capability access",
        )?;
        let runtime = self.mapping_runtime().ok_or_else(|| {
            ApplicationError::new(
                ComponentId::Web,
                ApplicationPhase::Running,
                "mapping runtime has not completed Web Ready publication",
            )
        })?;
        Ok(crate::MappingHandle::new(
            runtime,
            Arc::clone(&self.inner.state),
        ))
    }

    /// 业务作用：获取长连接组件的发送与只读运行状态句柄。
    ///
    /// 句柄可取得底层广播发送器和真实监听地址，但不返回 server、builder、监听器或关闭入口。
    ///
    /// 应用未声明长连接组件时返回明确错误。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：已声明组件的发送与观测句柄；未声明时返回 Ws 错误，发送器仍须等待 Ready 发布。
    #[cfg(feature = "ws")]
    pub fn ws(&self) -> ApplicationResult<crate::capabilities::WsHandle> {
        self.ensure_component_declared(
            ComponentId::Ws,
            ApplicationPhase::Running,
            "ws capability access",
        )?;
        Ok(crate::capabilities::WsHandle::new(
            Arc::clone(&self.inner.ws_runtime),
            Arc::clone(&self.inner.state),
        ))
    }

    /// 业务作用：获取服务发现组件的出站请求与注册状态句柄。
    ///
    /// 句柄可取得底层带负载均衡能力的 HTTP 客户端；注册、摘流和关闭 provider 仍由生命周期组件执行。
    ///
    /// 应用未声明服务发现组件时返回明确错误。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：已声明组件的受限发现句柄；未声明时拒绝，注册和关闭权仍由生命周期组件保有。
    #[cfg(feature = "nacos-discovery")]
    pub fn nacos_discovery(&self) -> ApplicationResult<crate::capabilities::NacosDiscoveryHandle> {
        self.ensure_component_declared(
            ComponentId::NacosDiscovery,
            ApplicationPhase::Running,
            "discovery capability access",
        )?;
        Ok(crate::capabilities::NacosDiscoveryHandle::new(
            Arc::clone(&self.inner.nacos_discovery_runtime),
            Arc::clone(&self.inner.state),
        ))
    }

    /// 业务作用：获取调度组件的只读底层运行时句柄。
    ///
    /// 句柄提供运行状态、任务数量和可选选主状态，不开放停止或重启调度器的能力。
    ///
    /// 应用未声明调度组件时返回明确错误。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：已声明组件的调度观测句柄；未声明时拒绝，不向调用方移交调度器关闭权。
    #[cfg(feature = "scheduling")]
    pub fn scheduling(&self) -> ApplicationResult<crate::capabilities::SchedulingHandle> {
        self.ensure_component_declared(
            ComponentId::Scheduling,
            ApplicationPhase::Running,
            "scheduling capability access",
        )?;
        Ok(crate::capabilities::SchedulingHandle::new(
            Arc::clone(&self.inner.scheduling_runtime),
            Arc::clone(&self.inner.state),
        ))
    }

    /// 业务作用：为受管 Redis 来源登记独立分区消费计划，等待宿主统一 Ready 才消费。
    ///
    /// 参数说明：
    /// - `source`：受管 Redis 来源的配置名称。
    /// - `critical`：该分区消费任务异常退出是否触发应用失败停机。
    /// - `register`：在来源准备期间登记领域处理器的一次性闭包，不在登记时消费消息。
    ///
    /// 返回：Service UserHook 中首次登记成功；晚到、重复、错误模式或未声明 Redis 时拒绝。
    #[cfg(feature = "redis")]
    pub fn configure_redis_partition<F>(
        &self,
        source: &str,
        critical: bool,
        register: F,
    ) -> ApplicationResult<()>
    where
        F: FnOnce(&mut nadis::partition::PreparedPartition) -> Result<(), nadis::NasaRedisError>
            + Send
            + 'static,
    {
        // 拒绝时捕获值必须在登记门外析构，允许其安全观察封口结果。
        let mut pending = Some(StartupCleanup::new(
            Box::new(register) as crate::redis_partition::Register,
            ComponentId::Redis,
            ApplicationPhase::Prepare,
            "releasing an unexecuted Redis partition plan",
        ));
        let _gate = self
            .inner
            .user_registration_gate
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.ensure_user_hook_open("Redis partition plan registration")?;
        self.ensure_component_declared(
            ComponentId::Redis,
            ApplicationPhase::UserHook,
            "Redis partition plan registration",
        )?;
        if self.info().mode() != ApplicationMode::Service {
            return Err(ApplicationError::new(
                ComponentId::Redis,
                ApplicationPhase::UserHook,
                "Redis partition requires Service mode",
            ));
        }
        self.inner
            .redis_partitions
            .configure(source, critical, &mut pending)
    }

    /// 业务作用：取得已经准备的指定来源消费器，复用其独立发布和执行预算。
    ///
    /// 参数说明：
    /// - `source`：受管 Redis qualifier。
    ///
    /// 返回：已准备句柄；应用关闭或来源未准备时拒绝，不惰性建立运行态。
    #[cfg(feature = "redis")]
    pub fn redis_partition(
        &self,
        source: &str,
    ) -> ApplicationResult<Arc<nadis::partition::RunningPartition>> {
        self.ensure_infrastructure_lookup_open(ComponentId::Redis, "Redis partition access")?;
        self.inner.redis_partitions.runtime(source)
    }

    /// 业务作用：取得各受管来源的独立运行快照。
    ///
    /// 参数说明：无。
    ///
    /// 返回：有界且不包含消息内容或业务键的观察值。
    #[cfg(feature = "redis")]
    pub fn redis_partition_observations(&self) -> Vec<crate::RedisPartitionObservation> {
        self.inner.redis_partitions.observations()
    }

    /// 业务作用：查询聚合停机已经采集的逐来源责任报告。
    ///
    /// 参数说明：无。
    ///
    /// 返回：最近等待的证明；调用不会重新请求停止。
    #[cfg(feature = "redis")]
    pub fn redis_partition_stop_results(&self) -> Vec<crate::RedisPartitionStopResult> {
        self.inner.redis_partitions.reports()
    }

    /// 业务作用：让生命周期执行器共享唯一 Redis 分区聚合 owner。
    ///
    /// 参数说明：无。
    ///
    /// 返回：当前应用的内部状态，不复用通用 partition 注册表。
    #[cfg(feature = "redis")]
    pub(crate) fn redis_partitions(&self) -> Arc<crate::redis_partition::RedisPartitionState> {
        self.inner.redis_partitions.clone()
    }

    /// 业务作用：在启动期登记订阅处理策略，由 Redis 子能力负责连接、监听、监督与停止。
    ///
    /// 参数说明：
    /// - `name`：redis_subscriptions 中的命名订阅计划。
    /// - `handler`：逐条处理 Pub/Sub 消息的异步回调；处理失败交由宿主任务监督。
    ///
    /// 返回：合法唯一登记成功；不在此处开放消息处理。Pub/Sub 不提供持久重投。
    #[cfg(feature = "redis")]
    pub fn configure_redis_subscription<F, Fut>(
        &self,
        name: &str,
        handler: F,
    ) -> ApplicationResult<()>
    where
        F: Fn(nadis::pubsub::Message) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = ApplicationResult<()>> + Send + 'static,
    {
        // 拒绝时保留锁外的释放责任，允许捕获值析构期间重入登记。
        let handler: crate::redis_tasks::Handler =
            Arc::new(move |message| Box::pin(handler(message)));
        let mut pending = Some(StartupCleanup::new(
            handler,
            ComponentId::Redis,
            ApplicationPhase::Prepare,
            "releasing a Redis subscription callback",
        ));
        let _gate = self
            .inner
            .user_registration_gate
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.ensure_user_hook_open("Redis subscription registration")?;
        self.ensure_component_declared(
            ComponentId::Redis,
            ApplicationPhase::UserHook,
            "Redis subscription registration",
        )?;
        self.inner.redis_tasks.register(name, &mut pending)
    }

    /// 业务作用：供 Redis 组件访问本应用的派生任务 owner。
    ///
    /// 参数说明：无。
    ///
    /// 返回：与其它应用隔离的所有权句柄。
    #[cfg(feature = "redis")]
    pub(crate) fn redis_tasks(&self) -> Arc<crate::redis_tasks::RedisTasks> {
        self.inner.redis_tasks.clone()
    }

    /// 业务作用：在 Service 装配窗口登记普通 Stream 的事件处理目录。
    ///
    /// 参数说明：
    /// - `name`：redis_streams 中要定制的计划名。
    /// - `setup`：为预装配订阅者登记事件处理策略的闭包，不接管其连接和停机。
    ///
    /// 返回：合法唯一登记成功；封口、来源能力缺失或重复时拒绝。
    #[cfg(feature = "redis")]
    pub fn configure_redis_stream<F>(&self, name: &str, setup: F) -> ApplicationResult<()>
    where
        F: FnOnce(nadis::stream::StreamSubscriber) -> nadis::stream::StreamSubscriber
            + Send
            + 'static,
    {
        // 只有登记成功才移交闭包；名称冲突或封口时在登记门外释放。
        let mut pending = Some(StartupCleanup::new(
            Box::new(setup) as crate::redis_derived::StreamSetup,
            ComponentId::Redis,
            ApplicationPhase::Prepare,
            "releasing a Redis Stream setup",
        ));
        let _gate = self
            .inner
            .user_registration_gate
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.ensure_user_hook_open("Redis Stream registration")?;
        self.ensure_component_declared(
            ComponentId::Redis,
            ApplicationPhase::UserHook,
            "Redis Stream registration",
        )?;
        self.inner.redis_derived.register_stream(name, &mut pending)
    }

    /// 业务作用：登记共享组 Proxy 路由，消费与回收由宿主统一激活。
    ///
    /// 参数说明：
    /// - `name`：redis_proxies 中要定制的计划名。
    /// - `setup`：登记共享组 Proxy 主题与事件处理器的闭包，实际消费由宿主激活。
    ///
    /// 返回：登记成功不创建连接，错误阻止后续业务放行。
    #[cfg(feature = "redis")]
    pub fn configure_redis_proxy<F>(&self, name: &str, setup: F) -> ApplicationResult<()>
    where
        F: FnOnce(&mut nadis::proxy::PreparedProxy) + Send + 'static,
    {
        // 被拒计划的捕获值不能在全局登记门下运行析构。
        let mut pending = Some(StartupCleanup::new(
            Box::new(setup) as crate::redis_derived::ProxySetup,
            ComponentId::Redis,
            ApplicationPhase::Prepare,
            "releasing a Redis Proxy setup",
        ));
        let _gate = self
            .inner
            .user_registration_gate
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.ensure_user_hook_open("Redis Proxy registration")?;
        self.ensure_component_declared(
            ComponentId::Redis,
            ApplicationPhase::UserHook,
            "Redis Proxy registration",
        )?;
        self.inner.redis_derived.register_proxy(name, &mut pending)
    }

    /// 业务作用：取得配置预装配的受管微批，不将最终关闭权交给业务。
    ///
    /// 参数说明：
    /// - `name`：redis_pipelines 对应的已装配资源名称。
    ///
    /// 返回：命名调用句柄，Service Ready 或 Batch 工作负载前完成装配。
    #[cfg(feature = "redis")]
    pub async fn redis_pipeline(
        &self,
        name: &str,
    ) -> ApplicationResult<crate::ManagedRedisPipeline> {
        Ok(self
            .named_resource::<crate::ManagedRedisPipeline>(name)
            .await?
            .clone())
    }

    /// 业务作用：取得受管 Proxy 发布入口，保持原消息与未知结果语义。
    ///
    /// 参数说明：
    /// - `name`：redis_proxies 对应的已装配发布入口名称。
    ///
    /// 返回：本代命名发布句柄；未准备或名称错误时拒绝。
    #[cfg(feature = "redis")]
    pub async fn redis_proxy(&self, name: &str) -> ApplicationResult<crate::ManagedRedisProxy> {
        Ok(self
            .named_resource::<crate::ManagedRedisProxy>(name)
            .await?
            .clone())
    }

    /// 业务作用：读取普通 Stream、Proxy 和微批任务的有界运行观测。
    ///
    /// 参数说明：无。
    ///
    /// 返回：命名计划状态，采样不创建业务副作用。
    #[cfg(feature = "redis")]
    pub fn redis_derived_observations(&self) -> Vec<crate::RedisDerivedObservation> {
        self.inner.redis_derived.observations()
    }

    /// 业务作用：向 Redis 生命周期提供本应用独占的派生资源 owner。
    ///
    /// 参数说明：无。
    ///
    /// 返回：不跨应用复用的状态句柄。
    #[cfg(feature = "redis")]
    pub(crate) fn redis_derived(&self) -> Arc<crate::redis_derived::RedisDerived> {
        self.inner.redis_derived.clone()
    }

    /// 业务作用：在 Service 装配期间登记命名出站客户端的有界事件回调。
    ///
    /// 参数说明：
    /// - `name`：ws_clients 中目标出站客户端名称。
    /// - `event`：协议事件名。
    /// - `handler`：协议事件的同步回调，必须非阻塞，不接管连接重建与停机。
    ///
    /// 返回：合法唯一登记成功，不启动连接；Ready 前不会调用业务回调。
    #[cfg(feature = "ws-client")]
    pub fn configure_ws_client_event<F>(
        &self,
        name: &str,
        event: &str,
        handler: F,
    ) -> ApplicationResult<()>
    where
        F: Fn(naws::proto::Message) + Send + Sync + 'static,
    {
        // 拒绝时由调用方在锁外释放；准备阶段取走注册表后仍保留逐项析构保护。
        let mut pending = Some(StartupCleanup::new(
            Arc::new(handler) as naws::client::EventCallback,
            ComponentId::Application,
            ApplicationPhase::Prepare,
            "releasing an outbound WebSocket callback",
        ));
        let _gate = self
            .inner
            .user_registration_gate
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.ensure_user_hook_open("outbound client callback registration")?;
        self.inner.ws_clients.register(name, event, &mut pending)
    }

    /// 业务作用：取得无需入站服务的命名出站客户端业务句柄。
    ///
    /// 参数说明：
    /// - `name`： ws_clients 中启用的名称。
    ///
    /// 返回：本代发送与观察句柄，不授予重连配置或最终关闭权。
    #[cfg(feature = "ws-client")]
    pub async fn ws_client(&self, name: &str) -> ApplicationResult<crate::ManagedWsClient> {
        Ok(self
            .named_resource::<crate::ManagedWsClient>(name)
            .await?
            .clone())
    }

    /// 业务作用：读取命名出站客户端的本地连接与任务状态。
    ///
    /// 参数说明：无。
    ///
    /// 返回：固定目录下的名称、连接状态和活动子任务数量。
    #[cfg(feature = "ws-client")]
    pub fn ws_client_observations(&self) -> Vec<(String, bool, usize)> {
        self.inner.ws_clients.observations()
    }

    /// 业务作用：向标准装配提供本应用的出站客户端 owner。
    ///
    /// 参数说明：无。
    ///
    /// 返回：本代独占的目录与关闭状态。
    #[cfg(feature = "ws-client")]
    pub(crate) fn ws_clients(&self) -> Arc<crate::ws_client::WsClients> {
        self.inner.ws_clients.clone()
    }

    /// 业务作用：让出站领域入口等待宿主唯一的 Ready 发布。
    ///
    /// 参数说明：无。
    ///
    /// 返回：领域 owner 仅等待、不主动开放的启动信号。
    #[cfg(feature = "ws-client")]
    pub(crate) fn startup_activation(&self) -> CancellationToken {
        self.inner.state.activation_token()
    }

    /// 业务作用：向标准装配移交本代命令目录的访问权，目录与业务收尾保持相同生存期。
    ///
    /// 参数说明：无。
    ///
    /// 返回：当前 Application 独占的有界配置目录。
    #[cfg(feature = "hystrix")]
    pub(crate) fn hystrix_commands(
        &self,
    ) -> Arc<std::sync::Mutex<std::collections::BTreeMap<String, Arc<hystrix::Command>>>> {
        self.inner.hystrix_commands.clone()
    }

    /// 业务作用：登记隔离命令的关键 owner 供最终接流复验，不延长其清理责任。
    ///
    /// 参数说明：
    /// - `runtime`：当前代次 owner。
    /// - `health`：对应健康证据。
    ///
    /// 返回：首次登记成功，重复安装返回准备错误。
    #[cfg(feature = "hystrix")]
    pub(crate) fn set_hystrix_owner(
        &self,
        runtime: &Arc<hystrix::ManagedRuntime>,
        health: crate::ReadinessContributor,
    ) -> ApplicationResult<()> {
        self.inner
            .hystrix_owner
            .set((Arc::downgrade(runtime), health))
            .map_err(|_| {
                ApplicationError::new(
                    ComponentId::Application,
                    ApplicationPhase::Prepare,
                    "hystrix owner already registered",
                )
            })
    }

    /// 业务作用：取得受管配置中预装配的显式隔离命令，不向业务移交全局安装权。
    ///
    /// 参数说明：
    /// - `name`： hystrix.commands 中的固定名称。
    ///
    /// 返回：当前代次命令；不存在或装配尚未完成时失败，旧命令关闭后拒绝调用。
    #[cfg(feature = "hystrix")]
    pub async fn hystrix_command(&self, name: &str) -> ApplicationResult<Arc<hystrix::Command>> {
        self.inner
            .hystrix_commands
            .lock()
            .unwrap()
            .get(name)
            .cloned()
            .ok_or_else(|| {
                ApplicationError::new(
                    ComponentId::Application,
                    ApplicationPhase::Prepare,
                    "managed hystrix command unavailable",
                )
            })
    }

    /// 业务作用：在 Service UserHook 内提交 default 保序执行器的启动期容量计划，作为同名 YAML 计划的代码入口。
    ///
    /// 本入口只移交纯参数，不创建 worker。组件会在 UserHook 成功结束后的 Prepare 阶段构造并
    /// 发布执行器，因此 Hook 后续失败不会遗留脱离 Application 所有权的后台任务。
    ///
    /// 参数说明：
    /// - `plan`: 已完成容量与停机预算校验的执行器计划。
    ///
    /// 返回：UserHook 开放、已声明 `partition` 且首次提交时成功；同名 YAML、重复、晚到或 Batch
    /// 调用返回阶段错误，两个入口不会合并。Running 阶段需要新增执行域时，应由业务直接持有
    /// napart 注册表，不能绕过受管集合的冻结边界。
    #[cfg(feature = "partition")]
    pub fn configure_partition(
        &self,
        plan: crate::partition::PartitionApplicationPlan,
    ) -> ApplicationResult<()> {
        self.configure_partition_runner(napart::DEFAULT_RUNNER, plan)
    }

    /// 业务作用：在 Service UserHook 内为稳定名称提交一份分区 Runner 计划。
    ///
    /// 本入口只登记纯参数并注册独立 readiness；Runner 在 Prepare 按名称顺序启动。YAML 与
    /// UserHook 可以配置不同名称，但同名配置必须拒绝，不能合并推断。调用成功不表示 Runner 已经
    /// 发布，同一 UserHook 内不能立即通过 `partition_runner` 取得该句柄。
    ///
    /// 参数说明：
    /// - `name`: 配置常量中的有界稳定 Runner 名称。
    /// - `plan`: 已校验的独立容量、控制和停机计划。
    ///
    /// 返回：UserHook 开放、组件已声明且名称首次登记时成功；同名 YAML、重复或晚到返回错误。
    #[cfg(feature = "partition")]
    pub fn configure_partition_runner(
        &self,
        name: impl AsRef<str>,
        plan: crate::partition::PartitionApplicationPlan,
    ) -> ApplicationResult<()> {
        let _gate = self
            .inner
            .user_registration_gate
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        self.ensure_user_hook_open("partition plan configuration")?;
        if self.info().mode() != ApplicationMode::Service {
            return Err(ApplicationError::new(
                ComponentId::Partition,
                ApplicationPhase::UserHook,
                "partition plans are only accepted during the Service user hook",
            ));
        }
        self.ensure_component_declared(
            ComponentId::Partition,
            ApplicationPhase::UserHook,
            "partition plan configuration",
        )?;
        let name = crate::partition::runner_name(name.as_ref(), ApplicationPhase::UserHook)?;
        if self.inner.partition_runtime.has_yaml_plan(&name) {
            return Err(ApplicationError::new(
                ComponentId::Partition,
                ApplicationPhase::UserHook,
                "partition plan conflict: use either YAML `partition` or configure_partition for the same Runner, not both",
            ));
        }
        let critical = plan.critical();
        self.inner.partition_runtime.configure(name.clone(), plan)?;
        let contributor = crate::partition::register_runner_readiness(self, &name, critical)?;
        self.inner
            .partition_runtime
            .install_contributor(name, contributor)
    }

    /// 业务作用：在 Service UserHook 内把本进程唯一 RedisJob 计划移交给独立生命周期组件。
    ///
    /// 该入口只冻结定义与 Handler，不接触 Redis；组件在 Prepare 精确绑定 source 并执行外部门禁，
    /// Ready 才开放消费，因此 Hook 或 initializer 失败不会留下脱管执行器。
    ///
    /// 参数说明：
    /// - `plan`: 尚未 prepare 的拥有式核心计划。
    ///
    /// 返回：UserHook 开放、已声明 `redis-job` 且首次提交时成功；重复或晚到提交返回阶段错误。
    #[cfg(feature = "redis-job")]
    pub fn configure_redis_jobs(&self, plan: nadis::job::RedisJobPlan) -> ApplicationResult<()> {
        // 计划先由锁外守卫接管，拒绝登记时处理器析构可重入应用。
        let mut pending = Some(crate::redis_job::PendingRedisJobPlan::new(plan));
        let _gate = self
            .inner
            .user_registration_gate
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        self.ensure_user_hook_open("RedisJob plan configuration")?;
        if self.info().mode() != ApplicationMode::Service {
            return Err(ApplicationError::new(
                ComponentId::RedisJob,
                ApplicationPhase::UserHook,
                "RedisJob plans are only accepted during the Service user hook",
            ));
        }
        self.ensure_component_declared(
            ComponentId::RedisJob,
            ApplicationPhase::UserHook,
            "RedisJob plan configuration",
        )?;
        self.inner.redis_job_runtime.configure(&mut pending)
    }

    /// 业务作用：取得 Ready 后发布的多 source RedisJob 业务门面，不取得后台任务或停机所有权。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：已声明组件且应用处于 Ready 时返回门面；启动中、停机中或未声明时返回阶段错误。
    #[cfg(feature = "redis-job")]
    pub fn redis_job(&self) -> ApplicationResult<nadis::job::JobRuntimeHandle> {
        self.ensure_component_declared(
            ComponentId::RedisJob,
            ApplicationPhase::Running,
            "RedisJob capability access",
        )?;
        if self.state() != ApplicationState::Ready {
            return Err(ApplicationError::new(
                ComponentId::RedisJob,
                ApplicationPhase::Running,
                "RedisJob capability is available only while the application is Ready",
            ));
        }
        self.inner.redis_job_runtime.handle().ok_or_else(|| {
            ApplicationError::new(
                ComponentId::RedisJob,
                ApplicationPhase::Running,
                "RedisJob runtime handle is not published",
            )
        })
    }

    /// 业务作用：显式选择 source 并取得结构化 RedisJob 控制 API，业务不接触 Lua 或裸返回码。
    ///
    /// 参数说明：
    /// - `qualifier`：冻结计划中的 canonical source id。
    ///
    /// 返回：应用 Ready 且 source 存在并接受准入时返回控制门面；否则保留结构化根因。
    #[cfg(feature = "redis-job")]
    pub fn redis_job_control(&self, qualifier: &str) -> ApplicationResult<nadis::job::JobControl> {
        self.redis_job()?.control(qualifier).map_err(|error| {
            ApplicationError::with_source(
                ComponentId::RedisJob,
                ApplicationPhase::Running,
                "RedisJob control source is unavailable",
                error,
            )
        })
    }

    /// 业务作用：显式选择 source 并取得 RedisJob 查询、健康与指标 API。
    ///
    /// 参数说明：
    /// - `qualifier`：冻结计划中的 canonical source id。
    ///
    /// 返回：应用 Ready 且 source 存在时返回查询门面；未知 source 保留结构化根因。
    #[cfg(feature = "redis-job")]
    pub fn redis_job_query(&self, qualifier: &str) -> ApplicationResult<nadis::job::JobQuery> {
        self.redis_job()?.query(qualifier).map_err(|error| {
            ApplicationError::with_source(
                ComponentId::RedisJob,
                ApplicationPhase::Running,
                "RedisJob query source is unavailable",
                error,
            )
        })
    }

    /// 业务作用：向独立 RedisJob 生命周期组件提供私有的一次性计划槽，不向业务侧暴露阶段绕行入口。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：与当前 Application 绑定的计划状态容器。
    #[cfg(feature = "redis-job")]
    pub(crate) fn redis_job_runtime_state(&self) -> &crate::redis_job::RedisJobRuntimeState {
        &self.inner.redis_job_runtime
    }

    /// 业务作用：取得由 Application 唯一拥有且仍开放准入的保序执行器业务句柄。
    ///
    /// Prepare 发布后即可调用，因此静态工厂与 initializer 三阶段能使用同一容器句柄；停机开始后
    /// 新调用会被拒绝，已经取得的句柄仍由执行器自身的 ShuttingDown 错误阻止新任务。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：已声明组件、Prepare 已完成且执行器仍接受任务时返回共享句柄；否则返回明确阶段错误。
    #[cfg(feature = "partition")]
    pub fn partition(&self) -> ApplicationResult<crate::partition::PartitionApplicationHandle> {
        self.ensure_component_declared(
            ComponentId::Partition,
            ApplicationPhase::Running,
            "partition executor access",
        )?;
        if matches!(
            self.state(),
            ApplicationState::Stopping | ApplicationState::Stopped | ApplicationState::Failed
        ) {
            return Err(ApplicationError::new(
                ComponentId::Partition,
                ApplicationPhase::Running,
                "partition executor access is closed during application shutdown",
            ));
        }
        self.inner.partition_runtime.default_runner()
    }

    /// 业务作用：按稳定名称取得由 Application 唯一管理的分区 Runner 业务句柄。
    ///
    /// 返回句柄不含启停权；停止、重启和损耗报告仍归 Application 生命周期 action。名称只允许
    /// 来自 YAML 或 UserHook 冻结计划，不能用请求字段动态创建执行域。
    ///
    /// 参数说明：
    /// - `name`: 已配置的稳定 Runner 名称。
    ///
    /// 返回：Prepare 已发布且该 Runner 仍接纳任务时返回句柄；未知、未就绪或停机中返回错误。
    #[cfg(feature = "partition")]
    pub fn partition_runner(
        &self,
        name: impl AsRef<str>,
    ) -> ApplicationResult<crate::partition::PartitionApplicationHandle> {
        self.ensure_component_declared(
            ComponentId::Partition,
            ApplicationPhase::Running,
            "named partition Runner access",
        )?;
        if matches!(
            self.state(),
            ApplicationState::Stopping | ApplicationState::Stopped | ApplicationState::Failed
        ) {
            return Err(ApplicationError::new(
                ComponentId::Partition,
                ApplicationPhase::Running,
                "partition Runner access is closed during application shutdown",
            ));
        }
        self.inner.partition_runtime.runner(name.as_ref())
    }

    /// 业务作用：把保序执行器的计划与发布状态借给唯一生命周期组件。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：共享状态所有权副本；仅组件内部用于 Prepare 线性化消费与发布。
    #[cfg(feature = "partition")]
    pub(crate) fn partition_runtime(&self) -> Arc<crate::partition::PartitionRuntimeState> {
        Arc::clone(&self.inner.partition_runtime)
    }

    /// 业务作用：在 Service UserHook 内登记一个 generated gRPC server，由 Application 统一装配。
    ///
    /// 本入口不构造 Router、不绑定端口。组件在 Prepare 封口 registry，并在全部 initializer 成功后的
    /// Ready 阶段自动加入 health/reflection 和消息边界，因此业务初始化失败时不会提前接流。
    ///
    /// 参数说明：
    /// - `service`: `nagrpc-build` 生成且尚未加入其它 Router 的 server。
    ///
    /// 返回：UserHook 开放、已声明 `grpc` 且 service 身份唯一时成功；晚到、重复或 Batch 调用返回错误。
    #[cfg(feature = "grpc")]
    pub fn register_grpc_service<S>(&self, service: S) -> ApplicationResult<()>
    where
        S: nagrpc::ManagedGrpcService,
    {
        // 先建立释放边界，两个登记锁都退出后才允许被拒服务执行析构。
        let mut pending = crate::grpc::pending_service(Box::new(service));
        let _gate = self
            .inner
            .user_registration_gate
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        self.ensure_user_hook_open("gRPC service registration")?;
        if self.info().mode() != ApplicationMode::Service {
            return Err(ApplicationError::new(
                ComponentId::Grpc,
                ApplicationPhase::UserHook,
                "gRPC services are only accepted during the Service user hook",
            ));
        }
        self.ensure_component_declared(
            ComponentId::Grpc,
            ApplicationPhase::UserHook,
            "gRPC service registration",
        )?;
        self.inner.grpc_runtime.register(pending.value_mut())
    }

    /// 业务作用：取得已由 Ready 阶段发布且不含 shutdown 权限的 gRPC listener 观察句柄。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：已声明组件且 listener 已绑定时返回地址、状态、连接、accept 失败计数与持续时长视图；
    /// 否则返回阶段错误。Bound 只表示预绑定；全应用放行后才会转为 Running，句柄存在不是接流证明。
    #[cfg(feature = "grpc")]
    pub fn grpc(&self) -> ApplicationResult<nagrpc::GrpcServerObserver> {
        self.ensure_component_declared(
            ComponentId::Grpc,
            ApplicationPhase::Running,
            "gRPC listener access",
        )?;
        self.inner.grpc_runtime.observer()
    }

    /// 业务作用：把 gRPC registry 与观察发布状态借给唯一生命周期组件。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：共享状态所有权副本；仅用于 Prepare 线性消费和 Ready 发布。
    #[cfg(feature = "grpc")]
    pub(crate) fn grpc_runtime(&self) -> Arc<crate::grpc::GrpcRuntimeState> {
        Arc::clone(&self.inner.grpc_runtime)
    }

    /// 业务作用：在 UserHook 内提交本进程唯一的 Saga 运行计划，交由组件执行 Ready 门禁和托管。
    ///
    /// 计划提交不等于能力已发布。组件会在 UserHook 结束后先校验本地步骤合同与历史非终态实例，
    /// 只有全部通过才开放 [`Application::saga`] 并启动 durable timer。
    ///
    /// 参数说明：
    /// - `plan`：包含 Orchestrator、命名参与方或两者的完整运行计划。
    ///
    /// 返回：UserHook 开放、已声明 `saga` 且首次提交时成功；重复、晚到或空计划返回阶段错误。
    #[cfg(any(feature = "saga", feature = "saga-pgsql"))]
    pub fn configure_saga(
        &self,
        mut plan: crate::saga::SagaApplicationPlan,
    ) -> ApplicationResult<()> {
        // 组合计划中的拒绝项要等公共登记门退出后释放。
        #[cfg(any(feature = "saga-grpc", feature = "saga-grpc-pgsql"))]
        let mut grpc_services;
        let mut outbox_plans;
        let _gate = self
            .inner
            .user_registration_gate
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        self.ensure_user_hook_open("saga runtime configuration")?;
        self.ensure_component_declared(
            ComponentId::Saga,
            ApplicationPhase::UserHook,
            "saga runtime configuration",
        )?;
        self.ensure_component_declared(
            ComponentId::Outbox,
            ApplicationPhase::UserHook,
            "saga managed outbox configuration",
        )?;
        crate::saga::validate_custom_plan_submission(self, &plan)?;
        // 先验证角色拓扑，再把 publisher 移交给 Outbox；否则空计划失败会留下无法由调用方重试
        // 覆盖的半配置 Outbox，破坏 UserHook 内一次纠错的原子性。
        plan.validate()?;
        #[cfg(any(feature = "saga-grpc", feature = "saga-grpc-pgsql"))]
        {
            grpc_services = plan
                .take_grpc_services()
                .into_iter()
                .map(crate::grpc::pending_service)
                .collect::<Vec<_>>();
            if !grpc_services.is_empty() {
                self.ensure_component_declared(
                    ComponentId::Grpc,
                    ApplicationPhase::UserHook,
                    "saga gRPC transport registration",
                )?;
            }
            // Saga transport 与普通业务 service 必须在 Prepare 封口前进入同一个 registry；任何
            // 重名或 descriptor 冲突在此拒绝，不能到 listener 绑定后再形成第二套路由。
            for service in &mut grpc_services {
                self.inner.grpc_runtime.register(service.value_mut())?;
            }
        }
        outbox_plans = plan
            .take_outbox_plans()?
            .into_iter()
            .map(Some)
            .collect::<Vec<_>>();
        for outbox in &mut outbox_plans {
            self.inner.outbox_runtime.configure(outbox)?;
        }
        self.inner.saga_runtime.configure(plan)
    }

    /// 业务作用：为脱离 Saga 使用的事务型 Outbox 提交唯一受管发布计划。
    ///
    /// Saga 调用方不使用本入口；`configure_saga` 会自动把 Saga 计划内的 publisher 移交给同一
    /// 生命周期。独立领域事件、审计或缓存失效发布可声明 `outbox` 后在 UserHook 调用本方法。
    ///
    /// 参数说明：
    /// - `plan`：包含 publisher 与明确毒丸策略的完整计划。
    ///
    /// 返回：UserHook 开放、组件已声明且首次提交时成功；重复或晚到配置返回阶段错误。
    #[cfg(any(feature = "outbox", feature = "outbox-pgsql"))]
    pub fn configure_outbox(
        &self,
        plan: crate::outbox::OutboxApplicationPlan,
    ) -> ApplicationResult<()> {
        // 拒绝时默认发布端仍由此处持有，析构须等登记门退出。
        let mut pending = Some(plan);
        let _gate = self
            .inner
            .user_registration_gate
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        self.ensure_user_hook_open("outbox configuration")?;
        self.ensure_component_declared(
            ComponentId::Outbox,
            ApplicationPhase::UserHook,
            "outbox configuration",
        )?;
        self.inner.outbox_runtime.configure(&mut pending)
    }

    /// 业务作用：为既有 Outbox 计划登记业务事件发布目标，使业务与 Saga 可以共享同一事务域和 dispatcher。
    ///
    /// 参数说明：
    /// - `datasource`：持久事件所属计划的事务数据源名称。
    /// - `aggregate_type`：精确匹配持久事件的聚合类型，不接受通配覆盖。
    /// - `event_type`：精确匹配持久事件的事件类型。
    ///
    /// - `publisher`：负责下游投递及确认的共享实现，失败须区分可重试和永久拒绝。
    ///
    /// 返回：UserHook 内登记成功；重复、非法名称或覆盖 Saga 保留协议均拒绝。Prepare 核对独立或受管 Saga 计划的事务域，Ready 在移交投递前复验。
    /// 业务目标继承计划的顺序、毒丸与重试策略；瞬态故障应返回 `OutboxPublishError::transient`。
    #[cfg(any(feature = "outbox", feature = "outbox-pgsql"))]
    pub fn register_outbox_publisher(
        &self,
        datasource: &str,
        aggregate_type: &str,
        event_type: &str,
        publisher: Arc<dyn naoutbox_core::OutboxPublisher + Send + Sync>,
    ) -> ApplicationResult<()> {
        // 拒绝时保留发布端的独立释放边界，避免在路由表或公共登记门内运行析构。
        let mut pending = Some(crate::outbox::pending_publisher(publisher));
        let _gate = self
            .inner
            .user_registration_gate
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.ensure_user_hook_open("outbox publisher registration")?;
        self.ensure_component_declared(
            ComponentId::Outbox,
            ApplicationPhase::UserHook,
            "outbox publisher registration",
        )?;
        self.inner.outbox_runtime.register_publisher(
            datasource,
            aggregate_type,
            event_type,
            &mut pending,
        )
    }

    /// 业务作用：取得 Outbox Ready 后发布的只读积压与投递观测入口。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：组件已声明且通过 Ready 时返回句柄；未声明、未就绪或停机后返回错误。
    #[cfg(any(feature = "outbox", feature = "outbox-pgsql"))]
    pub fn outbox(&self) -> ApplicationResult<crate::outbox::OutboxHandle> {
        self.ensure_component_declared(
            ComponentId::Outbox,
            ApplicationPhase::Running,
            "outbox capability access",
        )?;
        self.inner.outbox_runtime.ensure_ready()?;
        Ok(crate::outbox::OutboxHandle {
            state: Arc::clone(&self.inner.outbox_runtime),
        })
    }

    /// 业务作用：取得 Saga Ready 后发布的只读能力入口，不授予关闭或替换运行拓扑的权限。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：应用声明 `saga` 且已通过 Ready 门禁时返回句柄；未声明、未就绪或停机后返回错误。
    #[cfg(any(feature = "saga", feature = "saga-pgsql"))]
    pub fn saga(&self) -> ApplicationResult<crate::saga::SagaHandle> {
        self.ensure_component_declared(
            ComponentId::Saga,
            ApplicationPhase::Running,
            "saga capability access",
        )?;
        self.inner.saga_runtime.ensure_ready()?;
        Ok(crate::saga::SagaHandle {
            state: Arc::clone(&self.inner.saga_runtime),
        })
    }

    /// 业务作用：在 UserHook 阶段为指定 Kafka client 登记一次有状态 consumer 装配。
    ///
    /// 自动收集的属性 consumer 会先进入 builder，本闭包随后按登记顺序执行；闭包只能
    /// 注册业务 consumer，不能取得原始运行时或关闭权。
    ///
    /// 参数说明：
    ///
    /// - `name`：目标 Kafka client 的稳定名称，必须已经在 Start 配置并发布。
    /// - `configure`：取得并归还 `ConsumerRegistryBuilder` 的一次性闭包；捕获的 DB、Redis
    ///   等业务依赖必须拥有所有权并可跨线程移动。
    ///
    /// 返回：闭包成功进入该 client 的有序定制队列时返回 `Ok(())`。
    ///
    /// # 错误
    ///
    /// UserHook 已关闭、Kafka 组件未声明、client 不存在或 Ready 已取走队列时返回错误。
    #[cfg(feature = "kafka")]
    pub fn configure_kafka<F>(&self, name: &str, configure: F) -> ApplicationResult<()>
    where
        F: FnOnce(nafka::ConsumerRegistryBuilder) -> nafka::Result<nafka::ConsumerRegistryBuilder>
            + Send
            + 'static,
    {
        // 闭包先由锁外的守卫持有，只有队列实际受理才转移所有权。
        let mut pending = Some(StartupCleanup::new(
            Box::new(configure) as KafkaCustomization,
            ComponentId::Kafka,
            ApplicationPhase::Ready,
            "releasing an unexecuted Kafka consumer customization",
        ));
        let _gate = self
            .inner
            .user_registration_gate
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        self.ensure_user_hook_open("kafka consumer configuration")?;
        self.ensure_component_declared(
            ComponentId::Kafka,
            ApplicationPhase::UserHook,
            "kafka consumer configuration",
        )?;
        self.inner
            .kafka_runtime
            .push_customization(name, &mut pending)
    }

    /// Registers a typed single-consumer factory for Kafka Ready.
    #[cfg(feature = "kafka")]
    pub fn configure_kafka_di<C: nafka::SingleConsumer>(
        &self,
        name: &str,
        factory: impl FnOnce() -> nafka::Result<C> + Send + 'static,
    ) -> ApplicationResult<()> {
        self.configure_kafka_factory(
            name,
            Box::new(move |builder, hold| builder.__register_managed_single(factory()?, hold)),
        )
    }

    /// Registers a typed batch-consumer factory for Kafka Ready.
    #[cfg(feature = "kafka")]
    pub fn configure_kafka_di_batch<C: nafka::BatchConsumer>(
        &self,
        name: &str,
        factory: impl FnOnce() -> nafka::Result<C> + Send + 'static,
    ) -> ApplicationResult<()> {
        self.configure_kafka_factory(
            name,
            Box::new(move |builder, hold| builder.__register_managed_batch(factory()?, hold)),
        )
    }

    /// 业务作用：为已声明的 Kafka client 登记由 Ready 接管的受管消费者工厂。
    ///
    /// 参数说明：
    /// - `name`：目标 client 的稳定配置名。
    /// - `factory`：准备时构造消费者并将其与路由依赖凭证绑定的工厂。
    ///
    /// 返回：队列受理时成功；登记期、client 或队列状态不符时拒绝，并在锁外释放工厂。
    #[cfg(feature = "kafka")]
    fn configure_kafka_factory(
        &self,
        name: &str,
        factory: crate::kafka::KafkaFactory,
    ) -> ApplicationResult<()> {
        // 保留未受理工厂的唯一释放权，避免其捕获值的析构重入登记锁。
        let mut pending = Some(StartupCleanup::new(
            factory,
            ComponentId::Kafka,
            ApplicationPhase::Ready,
            "releasing an unexecuted Kafka consumer factory",
        ));
        let _gate = self
            .inner
            .user_registration_gate
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        self.ensure_user_hook_open("kafka consumer factory")?;
        self.ensure_component_declared(
            ComponentId::Kafka,
            ApplicationPhase::UserHook,
            "kafka consumer factory",
        )?;
        self.inner.kafka_runtime.push_factory(name, &mut pending)
    }

    pub(crate) fn hold_task_lifetime(&self) -> Option<Arc<dyn Send + Sync>> {
        self.inner.supervisor.hold_lifetime()
    }

    /// 业务作用：在 UserHook 阶段为指定 Kafka client 安装一次后端无关指标接收端。
    ///
    /// sink 会通过 Start 时创建的内部桥接层立即接管后续指标；它必须无阻塞、不可 panic，
    /// 且不能持有需要在 consumer 之前关闭的业务资源。
    ///
    /// 参数说明：
    ///
    /// - `name`：目标 Kafka client 的稳定名称。
    /// - `sink`：业务提供的共享指标出口；同一 client 只允许安装一次。
    ///
    /// 返回：指标桥首次安装成功时返回 `Ok(())`。
    ///
    /// # 错误
    ///
    /// UserHook 已关闭、组件/client 不存在、重复安装或 bridge 已在 Ready 封口时返回错误。
    #[cfg(feature = "kafka")]
    pub fn configure_kafka_metrics(
        &self,
        name: &str,
        sink: Arc<dyn nafka::MetricsSink>,
    ) -> ApplicationResult<()> {
        // 指标桥只接管受理的出口，拒绝时最后一份业务引用在登记门外释放。
        let mut pending = StartupCleanup::new(
            sink,
            ComponentId::Kafka,
            ApplicationPhase::UserHook,
            "releasing an uninstalled Kafka metrics sink",
        );
        let _gate = self
            .inner
            .user_registration_gate
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        self.ensure_user_hook_open("kafka metrics configuration")?;
        self.ensure_component_declared(
            ComponentId::Kafka,
            ApplicationPhase::UserHook,
            "kafka metrics configuration",
        )?;
        self.inner.kafka_runtime.install_metrics(name, &mut pending)
    }

    /// 业务作用：在 UserHook 阶段登记一次原始 Axum Router 变换。
    ///
    /// 这是自动 mapping 端点之外的 Web 逃生舱，适合完成下列工作：
    ///
    /// - 用 `route` 增加手写 HTTP 端点，例如运维接口、流式响应、Webhook 或未使用 mapping 宏的接口；
    /// - 用 `merge`/`nest` 接入第三方或独立模块构造的 Router；
    /// - 用 `layer` 给当前已经存在的自动端点和手写端点增加普通 Tower/Axum 中间件，例如
    ///   CORS、压缩、响应头、业务日志或限流；
    /// - 挂载无法用声明式 mapping 表达的静态资源、监控导出或协议适配端点。
    ///
    /// 本入口**不参与** [`Self::configure_mapping`] 的 effective plan、interceptor 排序、auth/crypto
    /// 安全审计，也不会把手写路由补进 `Application::web().routes()` 的自动端点清单。需要身份阶段、
    /// 解密前后定位或启动前安全审计的接口，应使用 mapping 端点和 `configure_mapping`，不能用一个
    /// 原始 Axum layer 冒充类型化安全拦截器。
    ///
    /// # 装配顺序与覆盖范围
    ///
    /// Web Ready 的固定顺序是：`手动 mapping plan -> 自动 global binding -> 自动端点 ->
    /// configure_router -> 框架探针 -> with_state(Application) -> context path ->
    /// 框架 body-limit/trace/metrics 外层`。
    /// 因此：
    ///
    /// - transform 收到的是已经包含全部自动端点、但尚未补齐 State 和 context path 的
    ///   `Router<Application>`；手写路径应写相对路径，最终会统一套用 `server.context_path`；
    /// - 业务 `layer` 不覆盖随后才加入的 `/healthz`、`/readyz`，避免探针被业务鉴权、限流或统计拦截；
    /// - 框架的 body limit、HTTP trace 和 Web 指标位于更外层，仍会覆盖手写路由、探针和 404；
    /// - 多次登记按登记顺序执行。Axum 的 `layer` 只作用于当时已经存在的路由，因此先挂 layer、
    ///   后由另一个 transform 新增的路由，不保证被前一个 layer 覆盖。
    ///
    /// 该 API 只在启动 Hook 期间开放。Web 组件在 Ready 构造 Router 时一次性取走队列，之后再调用
    /// 返回阶段错误，而不是静默丢弃定制。
    ///
    /// # 示例
    ///
    /// ```ignore
    /// use nasa::web::{from_fn, get};
    ///
    /// app.configure_router(|router| {
    ///     router
    ///         .route("/ops/version", get(version))
    ///         .merge(metrics_router())
    ///         .layer(from_fn(add_business_header))
    /// })?;
    /// ```
    ///
    /// 参数说明：
    ///
    /// - `transform`：接收尚未补齐状态的路由并返回改造结果的一次性闭包；它必须能跨线程移动，
    ///   且捕获值的所有权全部移入闭包，因为它会在 Ready 阶段由 Runner 线程执行。
    ///
    /// # 错误
    ///
    /// 未声明 `web` 组件、调用时已离开 UserHook，或 Ready 已取走定制队列时返回阶段错误。
    /// transform 自身若在 Ready 构造路由时 panic，在 `panic = "unwind"` 构建中会被转换成 Web
    /// 启动错误；启用框架探针时，重复占用其保留路径也会拒绝启动。
    /// 启用 Saga HTTP 入站时拒绝这种不透明变换；应使用 `configure_router_scoped` 提供可验证的业务作用域。
    ///
    /// 返回：变换入队时成功；窗口、组件或队列状态不符时拒绝，真正的路由构造留到 Web Ready。
    #[cfg(feature = "web")]
    pub fn configure_router<F>(&self, transform: F) -> ApplicationResult<()>
    where
        F: FnOnce(axum::Router<Application>) -> axum::Router<Application> + Send + 'static,
    {
        self.register_router_transform(None, Box::new(transform))
    }

    /// 业务作用：把手写 Router 限定在静态业务前缀内，允许与 Saga 专用认证链共享 listener。
    ///
    /// 参数说明：
    /// - `prefix`：不含 context path 的非根静态路径。
    /// - `transform`：仅使用该前缀内相对路径构造子 Router 的一次性变换，不能改写其它作用域。
    ///
    /// 同一前缀的变换按登记顺序接收已有子路由；其它前缀和自动端点不会进入该变换。
    ///
    /// 返回：UserHook 期间登记成功返回 `Ok`；非法前缀或阶段错误拒绝，Ready 前复验与保留前缀的交集。
    #[cfg(feature = "web")]
    pub fn configure_router_scoped<F>(&self, prefix: &str, transform: F) -> ApplicationResult<()>
    where
        F: FnOnce(axum::Router<Application>) -> axum::Router<Application> + Send + 'static,
    {
        self.register_router_transform(Some(prefix.to_owned()), Box::new(transform))
    }

    /// 业务作用：在统一登记门禁内保存路由变换及可证明的作用域，阻止 Ready 后修改服务图。
    ///
    /// 参数说明：
    /// - `scope`：空表示不透明原始变换，非空表示只开放该业务前缀。
    /// - `transform`：一次性路由构造。
    ///
    /// 返回：启动 Hook 开放时保存登记；组件缺失或队列封口时拒绝且不改变已发布路由。
    #[cfg(feature = "web")]
    fn register_router_transform(
        &self,
        scope: Option<String>,
        transform: RouterTransform,
    ) -> ApplicationResult<()> {
        // 验证或登记拒绝时先释放锁，再隔离捕获值的析构；受理后守卫随队列移交。
        let transform = StartupCleanup::new(
            transform,
            ComponentId::Web,
            ApplicationPhase::Ready,
            "releasing an unexecuted configure_router customization",
        );
        if let Some(prefix) = scope.as_deref() {
            crate::web::router_boundary::validate_business_scope(prefix)?;
        }
        let _gate = self
            .inner
            .user_registration_gate
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        self.ensure_user_hook_open("router configuration")?;
        self.ensure_component_declared(
            ComponentId::Web,
            ApplicationPhase::UserHook,
            "router configuration",
        )?;
        let mut slot = self
            .inner
            .router_transforms
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let Some(transforms) = slot.as_mut() else {
            return Err(ApplicationError::new(
                ComponentId::Web,
                ApplicationPhase::Ready,
                "router configuration is closed; configure_router is only available while the application startup hook is running",
            ));
        };
        transforms.push(RouterRegistration {
            transform,
            scope,
        });
        Ok(())
    }

    /// 业务作用：在 UserHook 阶段登记一次自动 mapping 端点的拦截器与安全运行时计划变换。
    ///
    /// 它是 mapping 端点的类型化装配入口，可以完成下列工作：
    ///
    /// - `#[interceptor(..., global = true)]` 会由 `mvc_router!` 自动收集并全局装配，无需在本入口
    ///   重复登记；缺省 `global = false` 的声明仍按以下方式手动激活；
    /// - `plan.global(binding)`：给全部匹配安全合同的自动 mapping 业务端点安装全局 interceptor；
    /// - `plan.scope("/orders", binding)`：只给指定静态路径前缀及其子路径安装 interceptor；
    /// - `binding.when_route(...)`：按每条端点的静态 `RoutePolicy` 再筛选 HTTP 方法、路由 ID、
    ///   auth/crypto 合同等；selector 在启动期求值，不读取请求 Header 或动态路径参数；
    /// - `plan.with_runtime(runtime)`：注入同一个共享 [`naweb::MappingRuntime`]，让端点、
    ///   interceptor、认证 provider、密钥环、重放防护、指标和 last-good 热更新读取同一代快照；
    /// - 把 `#[interceptor]` 声明的业务拦截器放进三个固定阶段：
    ///   - `edge`：最外层，可观察原始请求和最终响应，适合关联 ID、审计、统一响应观察；
    ///   - `auth`：位于 `AuthContext` 门禁和请求解密之前，适合 Token、签名、设备身份认证；
    ///   - `plaintext`：位于请求解密之后、响应加密之前，适合必须面对明文语义的业务校验；
    /// - 将自动 global、手动 global、由外到内的 scope、端点 `interceptors(...)` 合并成每条路由
    ///   唯一的 effective plan，再依据 interceptor 的 `order`、`before`、`after` 做同阶段内排序；
    /// - 在监听端口之前统一审计重复 ID、缺失依赖、循环/跨阶段依赖、required/optional 身份门禁、
    ///   auth provider/condition、crypto key、replay guard 等合同；错误会直接阻止应用进入 Ready。
    ///
    /// `public`/未声明 auth 的路由会自动排除 global/scope 的 auth-stage binding，避免把公开端点
    /// 意外变成隐式鉴权端点；端点若显式绑定 auth interceptor 却未声明 required/optional，则拒绝启动。
    ///
    /// 请求入站的安全顺序固定为
    /// `edge -> auth -> AuthContext gate -> request decrypt/replay -> plaintext -> handler`，
    /// 响应按 Tower 套层反向返回，因此 plaintext 位于响应加密之前，edge 能看到最终响应。
    /// 业务只能调整同一固定阶段、同一 global/scope/endpoint 边界内的先后关系，不能用
    /// `order`/`before`/`after` 跨越安全边界。
    ///
    /// # 与 configure_router 的边界
    ///
    /// 本入口只影响 `mvc_router!` 收集的自动 mapping 端点，不新增 HTTP 路由，也不覆盖框架
    /// `/healthz`、`/readyz`。手写 Axum 路由、Router 合并和普通全局 layer 应使用
    /// [`Self::configure_router`]；反过来，原始 Router layer 不会进入上述排序和安全审计。
    /// `global = true` 同样只覆盖自动 mapping 端点，并只支持无 State 或根 `State<Application>`；
    /// 需要自定义窄 State、scope、`when_route` 或动态配置开关时，应继续使用本入口。
    ///
    /// # 示例
    ///
    /// ```ignore
    /// app.configure_mapping(move |plan| {
    ///     plan.with_runtime(mapping_runtime)
    ///         .global(request_audit::binding())
    ///         .scope(
    ///             "/orders",
    ///             account_auth::binding_with::<nasa::Application>(auth_state),
    ///         )
    /// })?;
    /// ```
    ///
    /// 参数说明：
    ///
    /// - `transform`：接收当前计划并返回新计划；调用顺序与登记顺序一致。闭包必须拥有捕获值并
    ///   可跨线程移动，因为真正的计划构建发生在 Runner 的 Ready 阶段。
    ///
    /// # 错误
    ///
    /// 非 UserHook 阶段、未声明 `web` 组件或 Ready 已封口时返回阶段错误。transform 返回的
    /// [`naweb::MappingBuildError`]、transform panic、effective plan 排序失败或安全运行时审计失败，
    /// 都会转换成带 Web/Ready 阶段信息的启动错误；此时监听端口尚未对外服务。
    ///
    /// 返回：计划变换登记成功；窗口关闭、未声明 Web 或队列已取走时拒绝，不在登记时执行变换。
    #[cfg(feature = "web")]
    pub fn configure_mapping<F>(&self, transform: F) -> ApplicationResult<()>
    where
        F: FnOnce(
                naweb::MappingPlan<Application>,
            ) -> Result<naweb::MappingPlan<Application>, naweb::MappingBuildError>
            + Send
            + 'static,
    {
        // 只在登记成功时把释放责任交给队列，拒绝和 Ready 的剩余项均逐项隔离。
        let transform = StartupCleanup::new(
            Box::new(transform) as MappingTransform,
            ComponentId::Web,
            ApplicationPhase::Ready,
            "releasing an unexecuted configure_mapping customization",
        );
        let _gate = self
            .inner
            .user_registration_gate
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        self.ensure_user_hook_open("mapping configuration")?;
        self.ensure_component_declared(
            ComponentId::Web,
            ApplicationPhase::UserHook,
            "mapping configuration",
        )?;
        let mut slot = self
            .inner
            .mapping_transforms
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let Some(transforms) = slot.as_mut() else {
            return Err(ApplicationError::new(
                ComponentId::Web,
                ApplicationPhase::Ready,
                "mapping configuration is closed; configure_mapping is only available while the application startup hook is running",
            ));
        };
        transforms.push(transform);
        Ok(())
    }

    /// 业务作用：在 UserHook 阶段登记一次独立 TCP/WebSocket 长连接服务的 builder 定制。
    ///
    /// 该入口操作的是 `naws::ServerBuilder`，不是 HTTP Web 组件的 Axum Router。它可以完成：
    ///
    /// - `authorize(...)`：提供握手鉴权回调，根据认证请求和连接上下文返回服务端可信 UID；
    /// - `endpoint(...)`：按长连接 path/namespace 注册事件表，并配置 `on_connect`、
    ///   `on_disconnect`、不可阻塞的 `on_event_inline` 和可 await 的 `on_event_async`；
    /// - `policy(...)`：设置客户端入站消息是否允许触发自动 relay 的授权策略；
    /// - `payload_bridge(...)`：替换 socket.io JSON 参数与内部二进制 payload 的转换桥；
    /// - 覆盖监听和保护参数：TCP/WebSocket 地址、鉴权/心跳超时、全局与单连接 handler 并发、
    ///   活跃/未认证连接上限、frame/message 上限、出站队列容量与字节上限、背压策略；
    /// - `cluster(...)`：注入稳定 node ID 与跨节点 notifier；还可配置独立 data publisher、
    ///   incarnation fencing token、集群初始就绪超时和未就绪时是否降级启动。
    ///
    /// 底层 builder 没有鉴权回调就直接拒绝 `build()`，因此**声明 `ws` 组件的应用必须在所有
    /// configure_ws 定制合并后至少提供一个 `authorize`**；这不是可选装饰，而是长连接服务的
    /// 最小可用契约。endpoint 内的业务身份必须采用鉴权结果，不能信任客户端自报 UID。
    ///
    /// # 装配顺序与覆盖规则
    ///
    /// Ready 阶段固定执行 `application.yml 的 ws 配置 -> configure_ws 登记顺序 -> build ->
    /// 发布 Sender -> bind`。因此业务定制可以覆盖 YAML 已预填的 builder 值；多次调用按登记顺序
    /// 执行，后一次设置同一标量项会覆盖前一次，endpoint 则持续累加。`Sender` 在 bind 前发布，
    /// 所以连接开始触发 handler 时，业务已经可以通过 [`Self::ws_sender`] 广播消息。
    ///
    /// 该 API 只在启动 Hook 期间开放：组件在 Ready 构建服务时一次性取走队列，之后再调用返回
    /// 阶段错误，而不是把定制静默丢弃。
    ///
    /// # 示例
    ///
    /// ```ignore
    /// use nasa::ws::{AuthResult, Endpoint};
    ///
    /// app.configure_ws(|builder| {
    ///     builder
    ///         .authorize(|request, _context| async move {
    ///             authenticate(request).await
    ///         })
    ///         .endpoint(
    ///             Endpoint::builder("/ws/orders")
    ///                 .on_connect(on_connect)
    ///                 .on_disconnect(on_disconnect)
    ///                 .on_event_async("submit", handle_submit)
    ///                 .build(),
    ///         )
    /// })?;
    /// ```
    ///
    /// 参数说明：
    ///
    /// - `customize`：接收预填好声明式配置的 builder 并返回改造结果的一次性闭包；它在 Ready 阶段由
    ///   Runner 线程执行，因此必须拥有全部捕获值并可跨线程移动。
    ///
    /// # 错误
    ///
    /// 未声明 `ws` 组件、调用时已离开 UserHook，或 Ready 已取走定制队列时返回阶段错误。定制合并后
    /// 缺少 `authorize`、集群参数不完整、限额非法或监听失败，会在 Ready/build/bind 阶段拒绝启动。
    ///
    /// # Panics
    ///
    /// `customize` 在 Ready 执行时不得 panic。底层 endpoint builder 把空事件名、重复事件名和重复
    /// endpoint path 视为配置期编程错误并会 panic，因此这些名称应在启动前保持非空且唯一。
    ///
    /// 返回：定制入队时成功；窗口关闭、未声明 Ws 或队列已取走时拒绝，连接监听仍待 Ready 完成。
    #[cfg(feature = "ws")]
    pub fn configure_ws<F>(&self, customize: F) -> ApplicationResult<()>
    where
        F: FnOnce(naws::ServerBuilder) -> naws::ServerBuilder + Send + 'static,
    {
        // 先保护捕获值，拒绝时在锁外析构，Ready 取出队列后仍可逐项释放未执行的定制。
        let customize = StartupCleanup::new(
            Box::new(customize) as WsCustomization,
            ComponentId::Ws,
            ApplicationPhase::Ready,
            "releasing an inbound WebSocket customization",
        );
        let _gate = self
            .inner
            .user_registration_gate
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        self.ensure_user_hook_open("ws configuration")?;
        self.ensure_component_declared(
            ComponentId::Ws,
            ApplicationPhase::UserHook,
            "ws configuration",
        )?;
        let mut slot = self
            .inner
            .ws_customizations
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let Some(customizations) = slot.as_mut() else {
            return Err(ApplicationError::new(
                ComponentId::Ws,
                ApplicationPhase::Ready,
                "ws configuration is closed; configure_ws is only available while the application startup hook is running",
            ));
        };
        customizations.push(customize);
        Ok(())
    }

    /// 业务作用：登记以受管 Redis 来源承载的 WS 集群策略，连接和任务由宿主管理。
    ///
    /// 参数说明：
    /// - `redis_ref`：承载集群流的受管 Redis 来源名称。
    /// - `node_id`：稳定节点。
    /// - `stream_key`：广播流。
    /// - `incarnation`：外部持久权威授予的单调节点代次。
    ///
    /// 返回：UserHook 内首次登记成功；来源组件未声明、名称非法或重复策略时拒绝。
    #[cfg(feature = "ws-redis")]
    pub fn configure_ws_redis(
        &self,
        redis_ref: &str,
        node_id: &str,
        stream_key: &str,
        incarnation: naws::cluster::Incarnation,
    ) -> ApplicationResult<()> {
        self.set_ws_cluster_plan(
            crate::ws_cluster::WsClusterPlan::redis(redis_ref, node_id, stream_key, incarnation)?,
            ComponentId::Redis,
        )
    }

    /// 业务作用：登记 WS Kafka 协议计划，复用命名 Kafka client 并统一接管消费、发布与停机。
    ///
    /// 参数说明：
    /// - `kafka_ref`：独占 WS 消费的 client。
    /// - `config`：节点消费、发布、容量与停机的协议运行策略。
    /// - `contract`：集群主题、分区和 broker 配置的预期合同，Ready 时核验实际来源。
    /// - `incarnation`：外部持久权威授予的单调节点代次。
    ///
    /// 返回：UserHook 内首次登记成功；重复策略或组件未声明时拒绝，协议与来源校验在 Ready 装配时完成。
    #[cfg(feature = "ws-kafka")]
    pub fn configure_ws_kafka(
        &self,
        kafka_ref: &str,
        config: naws::kafka::WsKafkaRuntimeConfig,
        contract: naws::kafka::WsKafkaTopicContract,
        incarnation: naws::cluster::Incarnation,
    ) -> ApplicationResult<()> {
        self.set_ws_cluster_plan(
            crate::ws_cluster::WsClusterPlan::kafka(kafka_ref, config, contract, incarnation)?,
            ComponentId::Kafka,
        )
    }

    /// 业务作用：在 UserHook 边界内原子接收唯一 WS 集群计划。
    ///
    /// 参数说明：
    /// - `plan`：无副作用领域策略。
    /// - `dependency`：必须先声明的来源组件。
    ///
    /// 返回：登记成功后由 WS Ready 消费；窗口关闭或重复登记不改变已有计划。
    #[cfg(any(feature = "ws-redis", feature = "ws-kafka"))]
    fn set_ws_cluster_plan(
        &self,
        plan: crate::ws_cluster::WsClusterPlan,
        dependency: ComponentId,
    ) -> ApplicationResult<()> {
        let _gate = self
            .inner
            .user_registration_gate
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.ensure_user_hook_open("WS cluster plan")?;
        self.ensure_component_declared(
            ComponentId::Ws,
            ApplicationPhase::UserHook,
            "WS cluster plan",
        )?;
        self.ensure_component_declared(
            dependency,
            ApplicationPhase::UserHook,
            "WS cluster source",
        )?;
        let mut slot = self
            .inner
            .ws_cluster_plan
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if slot.is_some() {
            return Err(ApplicationError::new(
                ComponentId::Ws,
                ApplicationPhase::UserHook,
                "WS cluster plan is already registered",
            ));
        }
        *slot = Some(plan);
        Ok(())
    }

    /// 业务作用：在 Ready 装配阶段移交 WS 集群计划的唯一所有权。
    ///
    /// 参数说明：无。
    ///
    /// 返回：已登记计划；未启用集群时为空，不建立连接。
    #[cfg(any(feature = "ws-redis", feature = "ws-kafka"))]
    pub(crate) fn take_ws_cluster_plan(&self) -> Option<crate::ws_cluster::WsClusterPlan> {
        self.inner
            .ws_cluster_plan
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
    }

    /// 业务作用：返回长连接服务实际绑定的 TCP 地址。
    ///
    /// 未声明 ws 组件或尚未 bind 时返回 `None`。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：已发布的 TCP 监听地址；未声明组件或尚未发布时为 None，不由此断言当前准入开放。
    #[cfg(feature = "ws")]
    pub fn ws_addr(&self) -> Option<SocketAddr> {
        self.ws().ok().and_then(|handle| handle.local_addr())
    }

    /// 业务作用：返回长连接服务实际绑定的 WebSocket 地址。
    ///
    /// 未启用独立 WebSocket 端口时返回 `None`。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：已发布的独立 WebSocket 地址；未启用、未发布或组件未声明时为 None。
    #[cfg(feature = "ws")]
    pub fn ws_websocket_addr(&self) -> Option<SocketAddr> {
        self.ws().ok().and_then(|handle| handle.websocket_addr())
    }

    /// 业务作用：获取长连接广播发送器。
    ///
    /// 发送器在 ws 组件 Ready 构建服务时发布；业务事件处理只会在服务开始接受连接之后被触发，
    /// 因此 handler 内调用一定能取到。
    ///
    /// 未声明 ws 组件或尚未完成 Ready 时返回错误。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：Ready 发布的共享发送器；组件缺失、未就绪或发送能力不可用时返回错误。
    #[cfg(feature = "ws")]
    pub fn ws_sender(&self) -> ApplicationResult<Arc<naws::Sender>> {
        self.ws()?.sender()
    }

    /// 业务作用：Service 模式请求优雅停机；重复调用为 no-op，Batch 模式返回阶段错误。
    ///
    /// 这里只唤醒 Runner，不直接取消各任务组。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：Service 模式设置请求令牌后返回成功；重复请求幂等，Batch 模式拒绝，不等待实际清理完成。
    pub fn shutdown(&self) -> ApplicationResult<()> {
        if self.info().mode() == ApplicationMode::Batch {
            return Err(ApplicationError::new(
                ComponentId::Application,
                ApplicationPhase::Running,
                "shutdown requests are not supported in batch mode",
            ));
        }
        // 这里只发请求；terminal intent 只能由单线程 Runner 提交。
        self.inner.shutdown_requested.cancel();
        Ok(())
    }

    /// 业务作用：尝试升级迁移期全局 Weak 槽。
    ///
    /// 返回 `Result` 而不是 `Option`：调用点通常在遗留静态入口里用 `?` 传播，错误值需要携带组件与阶段，
    /// 才能把“容器尚未发布/已进入 Closing”和普通业务错误区分开。框架不提供会 panic 的 `global()`。
    ///
    /// Batch、UserHook 尚未封存或业务资源进入 Closing 后都会失败。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：仍满足全局访问条件的应用强句柄；槽未发布、目标已释放或资源关闭时返回生命周期错误。
    pub fn try_global() -> ApplicationResult<Self> {
        global::get().ok_or_else(|| {
            ApplicationError::new(
                ComponentId::Application,
                ApplicationPhase::Running,
                "no application is published for global access; \
                 pass the Application explicitly or check the lifecycle phase",
            )
        })
    }

    /// 业务作用：在 Service sealed 后发布迁移期全局 Weak 槽。
    ///
    /// Runner 是唯一调用者。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：成功安装当前应用的弱引用；全局槽存在冲突时拒绝，不覆盖其它活跃应用。
    pub(crate) fn install_global(&self) -> ApplicationResult<()> {
        global::install(self)
    }

    /// 业务作用：仅在槽仍指向当前 Application 时清除全局 Weak。
    ///
    /// 指针比较避免误删另一个实例。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：无返回值；仅清除指向当前实例的槽，不影响另一实例已发布的弱引用。
    pub(crate) fn clear_global(&self) {
        global::clear(self);
    }

    /// 业务作用：记录 Runner 组件表中出现的一个组件身份。
    ///
    /// 参数说明：
    ///
    /// - `component`：即将由当前 Runner 托管生命周期的稳定组件身份。
    ///
    /// 返回：无返回值；以 Release 语义合入该组件的声明位，不启动组件或发布就绪状态。
    pub(crate) fn mark_component_declared(&self, component: ComponentId) {
        self.inner
            .declared_components
            .fetch_or(component_mask(component), Ordering::Release);
    }

    pub(crate) fn is_component_declared(&self, component: ComponentId) -> bool {
        self.inner.declared_components.load(Ordering::Acquire) & component_mask(component) != 0
    }

    /// 业务作用：校验某个强类型能力入口对应的组件确实存在于 Runner 组件表。
    ///
    /// 该检查必须先于资源查找：否则“组件未声明”会被误报成通用资源缺失，调用方无法区分漏写属性组件
    /// 与组件已经声明但仍未发布底层对象这两类问题。
    ///
    /// 参数说明：
    ///
    /// - `component`：能力入口所属的稳定组件身份。
    /// - `phase`：本次访问所在阶段，用于形成可定位的统一错误。
    /// - `capability`：不含业务输入的能力名称，用于说明哪一次访问被拒绝。
    ///
    /// 返回：声明位存在时通过；不存在时返回带目标组件和调用阶段的错误，不查找或创建资源。
    #[cfg(any(
        feature = "log",
        feature = "nacos-config",
        feature = "db",
        feature = "db-pgsql",
        feature = "db-sqlite",
        feature = "redis",
        feature = "redis-job",
        feature = "cache",
        feature = "saga",
        feature = "outbox",
        feature = "kafka",
        feature = "web",
        feature = "ws",
        feature = "nacos-discovery",
        feature = "scheduling",
        feature = "partition",
        feature = "grpc"
    ))]
    pub(crate) fn ensure_component_declared(
        &self,
        component: ComponentId,
        phase: ApplicationPhase,
        capability: &'static str,
    ) -> ApplicationResult<()> {
        let declared = self.inner.declared_components.load(Ordering::Acquire);
        if declared & component_mask(component) != 0 {
            return Ok(());
        }
        Err(ApplicationError::new(
            component,
            phase,
            format!(
                "{capability} requires the `{component}` component, but it is not declared for this application"
            ),
        ))
    }

    /// 业务作用：在 Application 进入停机或终态后封口基础设施 getter，阻止新句柄越过资源所有权边界。
    ///
    /// Starting 仍允许 UserHook、Prepare 与 Ready 组件选择已经发布的受管资源；Stopping 之后只有此前
    /// 已借出的句柄可以在全局预算内排空，新的 datasource、Redis 或 Kafka 句柄一律拒绝。
    ///
    /// 参数说明：
    /// - `component`：拥有目标基础设施资源的组件。
    /// - `capability`：不含 qualifier、endpoint 或凭据的稳定能力名称。
    ///
    /// 返回：Starting/Ready 时允许继续查找；Stopping、Stopped 或 Failed 时返回对应阶段的类型化错误。
    #[cfg(any(
        feature = "db",
        feature = "db-pgsql",
        feature = "db-sqlite",
        feature = "redis",
        feature = "kafka"
    ))]
    fn ensure_infrastructure_lookup_open(
        &self,
        component: ComponentId,
        capability: &'static str,
    ) -> ApplicationResult<()> {
        let state = self.state();
        if matches!(state, ApplicationState::Starting | ApplicationState::Ready) {
            return Ok(());
        }
        let phase = match state {
            ApplicationState::Stopping => ApplicationPhase::Stopping,
            ApplicationState::Stopped | ApplicationState::Failed => ApplicationPhase::Stopped,
            ApplicationState::Starting | ApplicationState::Ready => unreachable!(),
        };
        Err(ApplicationError::new(
            component,
            phase,
            format!("{capability} is unavailable while application state is {state:?}"),
        ))
    }

    /// 业务作用：取走全部路由定制并关闭登记入口。
    ///
    /// 取走即封口：这是"定制能否生效"的线性化点，之后的 `configure_router` 一律得到阶段错误。
    ///
    /// 只有 Web 组件在 Ready 构造 Router 时调用一次。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：首次返回登记顺序的路由变换并封口；再次调用返回空集合，不重新开放登记。
    #[cfg(feature = "web")]
    pub(crate) fn take_router_transforms(&self) -> Vec<RouterRegistration> {
        self.inner
            .router_transforms
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take()
            .unwrap_or_default()
    }

    /// 业务作用：取走全部 mapping 计划变换并关闭登记入口。
    ///
    /// Web Ready 必须先封口并构建计划，再调用自动路由工厂；这样监听开始后不会出现
    /// 路由图或拦截器顺序漂移。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：首次返回完整计划变换并封口；后续取走返回空集合，已消费计划不能再次执行。
    #[cfg(feature = "web")]
    pub(crate) fn take_mapping_transforms(&self) -> Vec<StartupCleanup<MappingTransform>> {
        self.inner
            .mapping_transforms
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take()
            .unwrap_or_default()
    }

    /// 业务作用：发布已经通过路由审计的共享 MappingRuntime。
    ///
    /// 参数说明：
    /// - `runtime`：已经完成路由计划与安全规则审计的共享运行时，不在发布时再次构建。
    ///
    /// 返回：首次发布成功；重复发布返回 Web Ready 错误并保留原运行时。
    #[cfg(feature = "web")]
    pub(crate) fn publish_mapping_runtime(
        &self,
        runtime: Arc<naweb::MappingRuntime>,
    ) -> ApplicationResult<()> {
        self.inner.mapping_runtime.set(runtime).map_err(|_| {
            ApplicationError::new(
                ComponentId::Web,
                ApplicationPhase::Ready,
                "mapping runtime was already published",
            )
        })
    }

    /// 业务作用：返回 Web Ready 发布的只读 MappingRuntime 句柄。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：已发布安全运行时的共享引用；Web Ready 尚未发布时为 None。
    #[cfg(feature = "web")]
    pub(crate) fn mapping_runtime(&self) -> Option<Arc<naweb::MappingRuntime>> {
        self.inner.mapping_runtime.get().cloned()
    }

    /// 业务作用：返回 Web 请求观测中间件使用的共享运行时状态。
    ///
    /// 返回值不包含 Application、路由服务图、监听器或清理动作。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：同一个请求观测状态的共享引用，不包含服务图、监听器和清理动作。
    #[cfg(feature = "web")]
    pub(crate) fn install_web_tasks(&self) -> ApplicationResult<Arc<crate::web::tasks::WebTasks>> {
        let tasks = crate::web::tasks::WebTasks::new(self.inner.supervisor.weak_lifetime());
        self.inner.web_tasks.set(tasks.clone()).map_err(|_| {
            ApplicationError::new(
                ComponentId::Web,
                ApplicationPhase::Ready,
                "web task registry was already installed",
            )
        })?;
        Ok(tasks)
    }

    #[cfg(feature = "web")]
    pub(crate) fn force_web_stop(&self) {
        if let Some(tasks) = self.inner.web_tasks.get() {
            tasks.force_stop();
        }
    }

    #[cfg(feature = "web")]
    pub(crate) fn web_runtime(&self) -> Arc<crate::web_handle::WebRuntimeState> {
        Arc::clone(&self.inner.web_runtime)
    }

    /// 业务作用：返回日志组件写入初始化结果的共享运行时状态。
    ///
    /// 状态不包含日志管理器和文件刷盘 guard。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：日志初始化和运行状态的共享引用，不转移文件刷盘或关闭责任。
    #[cfg(feature = "log")]
    pub(crate) fn log_runtime(&self) -> Arc<crate::capabilities::LogRuntimeState> {
        Arc::clone(&self.inner.log_runtime)
    }

    /// 业务作用：返回配置中心组件发布底层客户端弱引用的共享状态。
    ///
    /// 能力句柄不会通过该状态取得关闭所有权。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：配置客户端发布槽的共享引用；槽内保持弱引用，不能通过读取接管关闭权。
    #[cfg(feature = "nacos-config")]
    pub(crate) fn nacos_config_runtime(&self) -> Arc<crate::capabilities::NacosConfigRuntimeState> {
        Arc::clone(&self.inner.nacos_config_runtime)
    }

    /// 业务作用：返回服务发现组件发布会话弱引用的共享状态。
    ///
    /// 强引用仍只存在于组件和清理动作中。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：服务发现状态的共享引用，实际会话仍由组件及清理动作持有。
    #[cfg(feature = "nacos-discovery")]
    pub(crate) fn nacos_discovery_runtime(
        &self,
    ) -> Arc<crate::capabilities::NacosDiscoveryRuntimeState> {
        Arc::clone(&self.inner.nacos_discovery_runtime)
    }

    /// 业务作用：返回调度组件发布启动和选主状态的共享单元。
    ///
    /// 底层关闭入口不在该状态中。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：调度启动与选主状态的共享引用，不复制底层调度器或授予停止能力。
    #[cfg(feature = "scheduling")]
    pub(crate) fn scheduling_runtime(&self) -> Arc<crate::capabilities::SchedulingRuntimeState> {
        Arc::clone(&self.inner.scheduling_runtime)
    }

    /// 业务作用：返回 Kafka 组件发布 client 与 UserHook 定制队列的共享状态。
    ///
    /// 返回值不把原始 proxy 或 shutdown action 暴露给业务资源容器。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：Kafka 客户端表和定制队列的内部共享状态；不通过业务资源表暴露原始 proxy。
    #[cfg(feature = "kafka")]
    pub(crate) fn kafka_runtime(&self) -> Arc<crate::kafka::KafkaRuntimeState> {
        Arc::clone(&self.inner.kafka_runtime)
    }

    /// 业务作用：返回 Saga 组件持有的共享状态，供生命周期阶段线性化计划与能力发布。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：只增加共享所有权、不复制 Orchestrator 或参与方运行时的状态句柄。
    #[cfg(any(feature = "saga", feature = "saga-pgsql"))]
    pub(crate) fn saga_runtime(&self) -> Arc<crate::saga::SagaRuntimeState> {
        Arc::clone(&self.inner.saga_runtime)
    }

    /// 业务作用：导出 Saga Redis Streams 消费面的 Prometheus 指标文本——受管消费的
    /// 积压、PEL 年龄、处理时长与死信计数按 (stream, group) 分组,供外部采集器或
    /// 诊断路径在 `/metrics` 端点之外直接读取。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：Prometheus exposition 文本;未装配任何 stream 消费者时为空串。纯内存
    /// 读取,不触发 I/O,任何生命周期阶段可安全调用。
    #[cfg(any(feature = "saga-redis-stream", feature = "saga-redis-stream-pgsql"))]
    pub fn saga_stream_metrics_prometheus(&self) -> String {
        crate::saga::render_stream_metrics(&self.saga_runtime())
    }

    /// 业务作用：取得 Outbox 生命周期共享状态，供组件与公开能力使用同一权限源。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：共享状态句柄；克隆不复制 publisher 或计数。
    #[cfg(any(feature = "outbox", feature = "outbox-pgsql"))]
    pub(crate) fn outbox_runtime(&self) -> Arc<crate::outbox::OutboxRuntimeState> {
        Arc::clone(&self.inner.outbox_runtime)
    }

    /// 业务作用：取得 Inbox 保留清理的 Application 级唯一性与指标所有权根。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：共享运行时状态；克隆不会复制计划、计数或清理任务。
    #[cfg(any(feature = "inbox", feature = "inbox-pgsql"))]
    pub(crate) fn inbox_retention_runtime(&self) -> Arc<crate::inbox::InboxRetentionRuntimeState> {
        Arc::clone(&self.inner.inbox_retention_runtime)
    }

    /// 业务作用：返回进程级统一指标 hub:各领域按 descriptor 记录到此。
    ///
    /// 返回共享 hub 的 Arc 副本,克隆只增加所有权不复制注册表。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：当前应用统一指标表的共享引用，不复制 descriptor 注册和计数状态。
    pub(crate) fn metrics_hub(&self) -> Arc<nametrics_core::MetricHub> {
        Arc::clone(&self.inner.metrics_hub)
    }

    /// 业务作用：在 UserHook 窗口为可选的 YAML 命名引用登记通知渠道，由框架调度投递。
    /// 进程默认通知使用 nanotify_core::init，不需要本入口；default 为保留名称。
    ///
    /// 参数说明：
    /// - `provider_ref`：YAML 中已启用的 custom 通知渠道引用；default 为保留名称。
    /// - `provider`：渠道实现。
    ///
    /// 返回：登记成功；非 UserHook、重复或未配置引用拒绝，登记本身不发送消息。
    #[cfg(feature = "mapper-observability")]
    pub async fn register_notify_provider(
        &self,
        provider_ref: &str,
        provider: Arc<dyn nanotify_core::Notify>,
    ) -> ApplicationResult<()> {
        self.ensure_user_hook_open("notification provider registration")?;
        let runtime = self
            .resources()
            .get::<Arc<crate::sql_observability::SqlObservabilityRuntime>>()
            .await?;
        let _gate = self
            .inner
            .user_registration_gate
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        // 资源读取经过 await，必须在注册锁内重新确认窗口，封口后不允许追加入站渠道。
        self.ensure_user_hook_open("notification provider registration")?;
        runtime.register_custom(provider_ref, provider)
    }

    /// 业务作用：提供当前实际使用的 SQL 观测策略，业务无需读取可能等待重启的候选配置。
    ///
    /// 参数说明：
    /// - `datasource`：冻结数据源名。
    /// - `method`：可选完整 Mapper 方法身份。
    ///
    /// 返回：逐叶继承后的脱敏策略；未启用组件或目录外身份返回错误。
    #[cfg(feature = "mapper-observability")]
    pub async fn sql_observability_effective(
        &self,
        datasource: &str,
        method: Option<&str>,
    ) -> ApplicationResult<namapper_core::observability::config::EffectivePolicy> {
        let runtime = self
            .resources()
            .get::<Arc<crate::sql_observability::SqlObservabilityRuntime>>()
            .await?;
        runtime.effective(datasource, method)
    }

    /// 业务作用：在统一文本或 OTLP 快照前请求刷新已提交外部事实；各源按自身低频窗口复用缓存。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：所有已声明外部源的缓存可用或完整发布新快照时成功；查询失败时返回对应组件错误、
    /// 保留上一份值并更新源级失败与快照年龄指标，调用出口不得据此丢弃无关指标族。
    #[cfg(any(feature = "telemetry", feature = "web", feature = "observability"))]
    pub(crate) async fn refresh_metric_sources(&self) -> ApplicationResult<()> {
        #[cfg(any(feature = "outbox", feature = "outbox-pgsql"))]
        if self
            .ensure_component_declared(
                ComponentId::Outbox,
                ApplicationPhase::Running,
                "outbox metric refresh",
            )
            .is_ok()
        {
            crate::outbox::refresh_metrics(&self.outbox_runtime()).await?;
        }
        Ok(())
    }

    /// 业务作用：把一个自持 registry 的兼容领域源并入进程级统一 hub。
    ///
    /// 供独立持有的领域指标源接入同一目录；对象存储和 Schema Registry 的标准受管计划已自动登记，
    /// 不能再为同一受管资源重复调用本方法。
    /// 门面构造领域源后在业务 UserHook 调用本方法，其族即随 Prometheus 与 OTLP 一并发布，
    /// 并纳入 descriptor 冲突审计。登记能力属于 Application 核心合同，不依赖 Web 或 Kafka feature。
    ///
    /// 参数说明：
    /// - `source`: 领域指标源；descriptor 并入统一 catalog，结构化快照供 Prometheus 与 OTLP 共用，
    ///   空快照旧源只回落到自身文本入口。
    ///
    /// 返回：UserHook 仍开放且全部 descriptor 与既有目录兼容时成功；阶段已封口或任一族语义冲突时
    /// 返回 Application 阶段错误。
    pub fn register_metrics_source(
        &self,
        source: Arc<dyn nametrics_core::LegacyMetricsSource>,
    ) -> ApplicationResult<()> {
        self.ensure_user_hook_open("metrics source registration")?;
        self.inner
            .metrics_hub
            .register_legacy_source(source)
            .map_err(|conflict| {
                ApplicationError::new(
                    ComponentId::Application,
                    ApplicationPhase::UserHook,
                    format!(
                        "metric source descriptor `{}` conflicts with an existing registration",
                        conflict.name
                    ),
                )
            })
    }

    /// 业务作用：在业务装配期为结构化指标源同时登记目录和最坏序列容量，动态样本不能挤占其它源预算。
    ///
    /// 参数说明：
    /// - `source`：描述符固定、标签集合有界的结构化指标源。
    /// - `worst_case_series`：该源全部允许标签和直方图 bucket、sum、count 展开后的最大序列数。
    ///
    /// 返回：目录和预留一起成功；阶段不符、描述符冲突或容量不足均不开放源。
    pub fn register_metrics_source_reserved(
        &self,
        source: Arc<dyn nametrics_core::LegacyMetricsSource>,
        worst_case_series: usize,
    ) -> ApplicationResult<()> {
        self.ensure_user_hook_open("reserved metrics source registration")?;
        self.inner
            .metrics_hub
            .register_legacy_source_reserved(source, worst_case_series)
            .map_err(|error| {
                ApplicationError::new(
                    ComponentId::Application,
                    ApplicationPhase::UserHook,
                    format!("reserved metric source registration failed: {error}"),
                )
            })
    }

    /// 业务作用：在 DB Prepare 阶段原子登记冻结 datasource 与后端对应关系的指标源。
    ///
    /// 参数说明：
    /// - `catalog`：当前 Application 已发布且仍受 owner 保护的 catalog。
    ///
    /// 返回：descriptor 和最坏序列预算同时登记成功时完成；冲突或预算不足会阻止 Ready。
    #[cfg(any(feature = "db-pgsql", feature = "db-sqlite"))]
    pub(crate) fn register_database_backend_metrics(
        &self,
        catalog: Arc<natx_core::DataSourceCatalog>,
    ) -> ApplicationResult<()> {
        let (source, worst_case_series) = crate::db::backend_metrics_source(&catalog);
        self.inner
            .metrics_hub
            .register_legacy_source_reserved(source, worst_case_series)
            .map_err(|error| {
                ApplicationError::new(
                    ComponentId::Db,
                    ApplicationPhase::Prepare,
                    format!("datasource backend metrics registration failed: {error}"),
                )
            })
    }

    /// 业务作用：在 DB Prepare 内登记固定来源的 SQLite 维护诊断，不使用 UserHook 业务注册入口。
    ///
    /// 参数说明：
    /// - `sources`：已经创建并由 DB 组件拥有的来源句柄。
    ///
    /// 返回：descriptor 与序列容量原子预留成功后允许继续 Ready。
    #[cfg(feature = "db-sqlite")]
    pub(crate) fn register_sqlite_metrics(
        &self,
        sources: Vec<natx_sqlite::SqliteDataSource>,
    ) -> ApplicationResult<()> {
        if sources.is_empty() {
            return Ok(());
        }
        let source = natx_sqlite::SqliteMetricsSource::new(sources).map_err(|_| {
            ApplicationError::new(
                ComponentId::Db,
                ApplicationPhase::Prepare,
                "invalid SQLite metrics sources",
            )
        })?;
        let budget = source.series_budget();
        self.inner
            .metrics_hub
            .register_legacy_source_reserved(Arc::new(source), budget)
            .map_err(|error| {
                ApplicationError::new(
                    ComponentId::Db,
                    ApplicationPhase::Prepare,
                    format!("SQLite metrics registration failed: {error}"),
                )
            })
    }

    /// 业务作用：注入业务幂等 store,在 UserHook 阶段调用一次。
    ///
    /// 注入后 Web 组件在 Ready 装配阶段把幂等中间件接进请求路径(最内层包裹 handler,重放短路)。
    /// 未注入则不启用幂等层。重复注入返回 UserHook 阶段错误。
    ///
    /// 参数说明：
    ///
    /// - `store`:幂等 store 句柄(内存/DB/Redis 实现同一 trait)。
    ///
    /// 返回：窗口开放且槽为空时安装成功；阶段不符或已有 store 时拒绝，不替换现有实现。
    #[cfg(feature = "web")]
    pub fn set_idempotency_store(
        &self,
        store: crate::idempotency::SharedIdempotencyStore,
    ) -> ApplicationResult<()> {
        self.ensure_user_hook_open("idempotency store injection")?;
        self.inner.idempotency_store.set(store).map_err(|_| {
            ApplicationError::new(
                ComponentId::Web,
                ApplicationPhase::UserHook,
                "idempotency store has already been injected".to_string(),
            )
        })
    }

    /// 业务作用：由标准装配路径在 Web Ready 前安装已经验证的幂等 store。
    ///
    /// 参数说明：
    /// - `store`：当前应用拥有的命名受管 store。
    ///
    /// 返回：未被自定义或其它标准路径占用时安装成功；重复安装拒绝。
    #[cfg(all(
        feature = "web",
        any(
            feature = "idempotency-mysql",
            feature = "idempotency-pgsql",
            feature = "idempotency-redis"
        )
    ))]
    pub(crate) fn install_managed_idempotency_store(
        &self,
        store: crate::idempotency::SharedIdempotencyStore,
    ) -> ApplicationResult<()> {
        self.inner.idempotency_store.set(store).map_err(|_| {
            ApplicationError::new(
                ComponentId::Web,
                ApplicationPhase::Prepare,
                "managed idempotency store conflicts with an existing installation",
            )
        })
    }

    /// 业务作用：注入业务授权策略注册表,在 UserHook 阶段调用一次。
    ///
    /// 注入后 Web 组件在 Ready 装配阶段把授权中间件接进请求路径(授权在幂等之外——未授权请求
    /// 不进入幂等/handler)。未注入则不启用授权层。重复注入返回 UserHook 阶段错误。
    ///
    /// 参数说明：
    ///
    /// - `registry`:授权策略注册表(热更新保 last-good)。
    ///
    /// 返回：窗口开放且首次注入时成功；窗口关闭或重复注入时拒绝，不覆盖已装配的策略表。
    #[cfg(feature = "web")]
    pub fn set_authz_registry(
        &self,
        registry: crate::authz::SharedPolicyRegistry,
    ) -> ApplicationResult<()> {
        self.ensure_user_hook_open("authz registry injection")?;
        self.inner.authz_registry.set(registry).map_err(|_| {
            ApplicationError::new(
                ComponentId::Web,
                ApplicationPhase::UserHook,
                "authz policy registry has already been injected".to_string(),
            )
        })
    }

    /// 业务作用：已注入的幂等 store(Web 装配用);未注入返回 `None`。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：已注入 store 的共享引用；未配置时为 None，不隐式创建内存实现。
    #[cfg(feature = "web")]
    pub(crate) fn idempotency_store(&self) -> Option<crate::idempotency::SharedIdempotencyStore> {
        self.inner.idempotency_store.get().cloned()
    }

    /// 业务作用：已注入的授权策略注册表(Web 装配用);未注入返回 `None`。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：已注入授权策略表的共享引用；未配置时为 None，不在读取时改变未命中策略。
    #[cfg(feature = "web")]
    pub(crate) fn authz_registry(&self) -> Option<crate::authz::SharedPolicyRegistry> {
        self.inner.authz_registry.get().cloned()
    }

    /// 业务作用：设置 route 未命中任何授权策略时的缺省裁决，在 UserHook 阶段调用一次。
    ///
    /// 兼容缺省 `Permit` 会让漏配策略的受保护 route 静默放行；`Observe` 保持放行但记录命中
    /// 证据(计数+每 route 首次警示日志)供灰度清点；`Deny` 把缺省翻转为 fail-closed。声明公开
    /// (auth_required=false)的路由与框架探针路由自动豁免于 Observe/Deny;`Deny` 下仍存在未命中
    /// 策略的鉴权 route 时 Web 装配在 Ready 期失败,漏配在部署期显形而不是上线后全量 403。
    /// `Observe`/`Deny` 要求已注入策略注册表,否则 Ready 期拒绝装配;未注入注册表且保持缺省
    /// `Permit` 时授权层行为不变。同一缺省也可经 YAML `server.authz_unmatched_route` 配置
    /// (词表 permit/observe/deny);两处同时出现且不一致时 Web 装配拒绝,不做静默优先级。
    ///
    /// 参数说明：
    /// - `policy`: 三态未命中缺省。
    ///
    /// 返回：首次注入成功时返回 `Ok(())`；UserHook 已封口或策略已经注入时拒绝覆盖。
    #[cfg(feature = "web")]
    pub fn set_authz_unmatched_policy(
        &self,
        policy: naauthz::UnmatchedRoutePolicy,
    ) -> ApplicationResult<()> {
        self.ensure_user_hook_open("authz unmatched policy injection")?;
        self.inner.authz_unmatched.set(policy).map_err(|_| {
            ApplicationError::new(
                ComponentId::Web,
                ApplicationPhase::UserHook,
                "authz unmatched-route policy has already been injected".to_string(),
            )
        })
    }

    /// 业务作用：读取 UserHook 是否注入了未命中缺省(Web 装配用);最终生效值由 Web Ready 期
    /// 与 YAML `server.authz_unmatched_route` 统一解析,双源冲突拒绝装配。
    ///
    /// 参数说明：无。
    ///
    /// 返回：已注入时返回对应策略，否则返回 `None`，不在读取路径隐式写入默认值。
    #[cfg(feature = "web")]
    pub(crate) fn authz_unmatched_policy_injected(&self) -> Option<naauthz::UnmatchedRoutePolicy> {
        self.inner.authz_unmatched.get().copied()
    }

    /// 业务作用：为 `configure_router` 动态路由登记显式类型化合同，在 UserHook 阶段调用。
    ///
    /// 逃生舱路由没有可审计的类型元数据，默认游离在 OpenAPI 与授权覆盖对账之外;确有对外合同的
    /// 动态路由经本入口提交 method、path、schema 与授权要求后，与静态路由同等进入文档生成和
    /// 启动期授权对账。合同事实由业务声明,框架不从任意 Router 运行时猜测;同 method/path 或
    /// 重复 operation_id 与静态路由冲突时,由文档生成的既有冲突校验拒绝。
    ///
    /// 参数说明：
    /// - `contract`: 动态路由的完整类型化合同;`path` 不含 context_path 前缀,与静态路由口径一致。
    ///
    /// 返回：合同形态有效且 UserHook 仍开放时完成登记；method、path、operation_id 非法或阶段
    /// 已封口时返回定位明确的生命周期错误。
    #[cfg(feature = "web")]
    pub fn register_route_contract(
        &self,
        contract: naopenapi::RouteContract,
    ) -> ApplicationResult<()> {
        self.ensure_user_hook_open("dynamic route contract registration")?;
        // 启动期只做定位友好的形态校验;完整冲突与 schema 校验由 generate 的既有门禁承担。
        if contract.method.trim().is_empty()
            || !contract
                .method
                .chars()
                .all(|character| character.is_ascii_uppercase())
        {
            return Err(ApplicationError::new(
                ComponentId::Web,
                ApplicationPhase::UserHook,
                "dynamic route contract method must be non-empty uppercase".to_string(),
            ));
        }
        if !contract.path.starts_with('/') {
            return Err(ApplicationError::new(
                ComponentId::Web,
                ApplicationPhase::UserHook,
                "dynamic route contract path must start with '/'".to_string(),
            ));
        }
        if contract.operation_id.trim().is_empty() {
            return Err(ApplicationError::new(
                ComponentId::Web,
                ApplicationPhase::UserHook,
                "dynamic route contract operation_id must be non-empty".to_string(),
            ));
        }
        self.inner
            .dynamic_route_contracts
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push(contract);
        Ok(())
    }

    /// 业务作用：读取已登记的动态路由合同(文档生成与授权对账用)。
    ///
    /// 参数说明：无。
    ///
    /// 返回：当前已登记合同的拥有型快照；调用方修改返回值不会改变容器内冻结账目。
    #[cfg(feature = "web")]
    pub(crate) fn dynamic_route_contracts(&self) -> Vec<naopenapi::RouteContract> {
        self.inner
            .dynamic_route_contracts
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    /// 业务作用：在 UserHook 注入对象级授权 provider；provider 错误/超时均 fail closed。
    ///
    /// 参数说明：
    /// - `provider`：按当前主体和目标对象作出授权裁决的共享实现。
    /// - `timeout`：每次对象授权的固定正预算，不能超过框架生命周期预算上限。
    ///
    /// 返回：窗口开放、预算在允许范围且首次注入时成功；否则拒绝并保留原授权器与预算。
    #[cfg(feature = "web")]
    pub fn set_object_authorizer(
        &self,
        provider: crate::authz::SharedObjectAuthorizer,
        timeout: std::time::Duration,
    ) -> ApplicationResult<()> {
        self.ensure_user_hook_open("object authorizer injection")?;
        if timeout.is_zero() || timeout > crate::runner::MAX_LIFECYCLE_TIMEOUT {
            return Err(ApplicationError::new(
                ComponentId::Web,
                ApplicationPhase::UserHook,
                "object authorizer timeout must be within (0, 365 days]",
            ));
        }
        self.inner
            .object_authorizer
            .set((provider, timeout))
            .map_err(|_| {
                ApplicationError::new(
                    ComponentId::Web,
                    ApplicationPhase::UserHook,
                    "object authorizer has already been injected",
                )
            })
    }

    /// 业务作用：返回已冻结的对象授权 provider 与请求预算，供 Web Ready 阶段装配授权中间件。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：已冻结授权器和固定调用预算；尚未注入时为 None，不在读取时执行授权。
    #[cfg(feature = "web")]
    pub(crate) fn object_authorizer(
        &self,
    ) -> Option<(crate::authz::SharedObjectAuthorizer, std::time::Duration)> {
        self.inner.object_authorizer.get().cloned()
    }

    /// 业务作用：注入业务认证器,在 UserHook 阶段调用一次。
    ///
    /// 注入后 Web 组件在 Ready 装配阶段把 authentication 中间件接进请求路径(装在授权之外——认证永远
    /// 早于授权)。未注入则不启用认证层。重复注入返回 UserHook 阶段错误。
    ///
    /// 参数说明：
    ///
    /// - `authenticator`:JWKS 注册表 + token 校验策略的组合句柄。
    ///
    /// 返回：窗口开放且槽为空时安装成功；阶段不符或重复注入返回 Web UserHook 错误。
    #[cfg(feature = "web")]
    pub fn set_authenticator(
        &self,
        authenticator: crate::authn::SharedAuthenticator,
    ) -> ApplicationResult<()> {
        self.ensure_user_hook_open("authenticator injection")?;
        self.inner.authenticator.set(authenticator).map_err(|_| {
            ApplicationError::new(
                ComponentId::Web,
                ApplicationPhase::UserHook,
                "authenticator has already been injected".to_string(),
            )
        })
    }

    /// 业务作用：已注入的认证器(Web 装配用);未注入返回 `None`。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：已安装认证器的共享引用；未安装时为 None，不把缺失认证解释为认证通过。
    #[cfg(feature = "web")]
    pub(crate) fn authenticator(&self) -> Option<crate::authn::SharedAuthenticator> {
        self.inner.authenticator.get().cloned()
    }

    /// 业务作用：由 `AuthComponent` 在 Ready 阶段发布配置驱动的认证器。
    ///
    /// 与业务 UserHook 的 `set_authenticator` 写同一槽位:若业务已手动注入,则冲突并返回带 Auth 组件
    /// 身份的错误——同一进程只能二选一(声明 `auth` 组件由配置驱动,或业务手动注入),不允许双写。
    ///
    /// 参数说明：
    ///
    /// - `authenticator`:`AuthComponent` 由 `auth` 配置 warmup 出的 JWKS + 策略组合句柄。
    ///
    /// 返回：首次发布成功；与业务注入或既有发布冲突时返回 Auth Ready 错误，不覆盖另一认证来源。
    #[cfg(feature = "web")]
    pub(crate) fn publish_authenticator_from_component(
        &self,
        authenticator: crate::authn::SharedAuthenticator,
    ) -> ApplicationResult<()> {
        self.inner.authenticator.set(authenticator).map_err(|_| {
            ApplicationError::new(
                ComponentId::Auth,
                ApplicationPhase::Ready,
                "authenticator already injected; declare the `auth` component or call set_authenticator, not both",
            )
        })
    }

    /// 业务作用：为一个运行依赖注册初始未就绪的动态贡献项。
    ///
    /// 参数说明：
    /// - `component`：贡献项归属的稳定组件身份，用于形成可定位错误。
    /// - `name`：框架构造的非空稳定名称（如 `db:default`），不含地址、凭据或业务负载。
    /// - `policy`：该依赖影响全局就绪的策略（关键/非关键、失败/恢复阈值、stale 窗）。
    ///
    /// 返回：首次注册成功时返回该组件独占的原子更新句柄；名称、策略或阶段非法时失败。
    ///
    /// # 错误
    ///
    /// 名称为空、重名、封口后或阈值非法时返回 Start 阶段错误。
    #[cfg_attr(
        not(any(
            feature = "redis",
            feature = "kafka",
            feature = "outbox",
            feature = "db",
            feature = "web",
            feature = "grpc",
            feature = "saga",
            feature = "nacos-discovery",
            feature = "partition",
            feature = "nacos-config",
            feature = "cache",
            feature = "telemetry"
        )),
        allow(dead_code)
    )]
    pub(crate) fn register_readiness(
        &self,
        component: ComponentId,
        name: impl Into<Arc<str>>,
        policy: crate::readiness::ReadinessPolicy,
    ) -> ApplicationResult<crate::readiness::ReadinessContributor> {
        self.inner
            .readiness
            .register_component(Arc::<str>::from(component.to_string()), name, policy)
            .map_err(|err| {
                let detail = match err {
                    crate::readiness::RegisterError::EmptyName => {
                        "readiness contributor name is empty"
                    }
                    crate::readiness::RegisterError::Duplicate => {
                        "readiness contributor name is already registered"
                    }
                    crate::readiness::RegisterError::Sealed => {
                        "readiness registry is sealed; contributors must register before user-hook completes"
                    }
                    crate::readiness::RegisterError::InvalidPolicy => {
                        "readiness policy thresholds must be greater than zero"
                    }
                };
                ApplicationError::new(component, ApplicationPhase::Start, detail)
            })
    }

    /// 业务作用：为 hosted initializer 登记一个受封口约束的动态就绪贡献项。
    ///
    /// 参数说明：
    /// - `initializer`：冻结计划中的 canonical initializer 身份。
    /// - `name`：已限定在 initializer 下的稳定贡献项名。
    /// - `policy`：影响全局就绪的阈值与 stale 策略。
    ///
    /// 返回：首次登记返回独占更新句柄；重名、策略非法或 Seal 后返回初始化错误。
    pub(crate) fn register_initializer_readiness(
        &self,
        initializer: Arc<str>,
        name: Arc<str>,
        policy: crate::readiness::ReadinessPolicy,
    ) -> ApplicationResult<crate::readiness::ReadinessContributor> {
        self.inner
            .readiness
            .register_component(
                Arc::<str>::from(format!("initializer/{initializer}")),
                name,
                policy,
            )
            .map_err(|error| {
                let detail = match error {
                    crate::readiness::RegisterError::EmptyName => {
                        "initializer readiness contributor name is empty"
                    }
                    crate::readiness::RegisterError::Duplicate => {
                        "initializer readiness contributor name is already registered"
                    }
                    crate::readiness::RegisterError::Sealed => {
                        "initializer readiness registration is closed after Seal"
                    }
                    crate::readiness::RegisterError::InvalidPolicy => {
                        "initializer readiness thresholds must be greater than zero"
                    }
                };
                ApplicationError::new(
                    ComponentId::Application,
                    ApplicationPhase::Initialization,
                    detail,
                )
            })
    }

    /// 业务作用：发布 Start 阶段已经校验通过的 Web 上下文前缀。
    ///
    /// 参数说明：
    ///
    /// - `context_path`：本次进程固定使用的统一路径前缀。
    ///
    /// 返回：首次发布固定前缀成功；重复发布返回 Web Start 错误，不能在运行期切换前缀。
    #[cfg(feature = "web")]
    pub(crate) fn set_web_context_path(&self, context_path: Arc<str>) -> ApplicationResult<()> {
        self.inner
            .web_runtime
            .set_context_path(context_path)
            .map_err(|_| {
                ApplicationError::new(
                    ComponentId::Web,
                    ApplicationPhase::Start,
                    "web context path is already published",
                )
            })
    }

    /// 业务作用：发布长连接服务 bind 成功后的真实监听地址。
    ///
    /// 参数说明：
    ///
    /// - `addr`：TCP 监听地址，端口可能由系统分配。
    /// - `websocket`：独立 WebSocket 监听地址；未启用时为 `None`。
    ///
    /// 返回：首次发布监听地址成功；地址已发布时返回 Ws Ready 错误，不替换监听器身份。
    #[cfg(feature = "ws")]
    pub(crate) fn set_ws_addrs(
        &self,
        addr: SocketAddr,
        websocket: Option<SocketAddr>,
    ) -> ApplicationResult<()> {
        if self.inner.ws_runtime.publish_addrs(addr, websocket) {
            return Ok(());
        }
        Err(ApplicationError::new(
            ComponentId::Ws,
            ApplicationPhase::Ready,
            "ws listener address is already published",
        ))
    }

    /// 业务作用：发布长连接广播发送器。
    ///
    /// 参数说明：
    ///
    /// - `sender`：ws 组件构建服务后取得的共享发送器句柄。
    ///
    /// 返回：首次发布发送器弱引用成功；已发布时返回 Ws Ready 错误，强所有权仍由服务持有。
    #[cfg(feature = "ws")]
    pub(crate) fn set_ws_sender(&self, sender: Arc<naws::Sender>) -> ApplicationResult<()> {
        if self.inner.ws_runtime.publish_sender(&sender) {
            return Ok(());
        }
        Err(ApplicationError::new(
            ComponentId::Ws,
            ApplicationPhase::Ready,
            "ws sender is already published",
        ))
    }

    /// 业务作用：取走全部长连接定制并关闭登记入口。
    ///
    /// 由 ws 组件在 Ready 接管，或由退出路径归还尚未移交的闭包。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：首次取得登记顺序的定制列表并封口；再次调用返回空列表，不重复构造服务。
    #[cfg(feature = "ws")]
    pub(crate) fn take_ws_customizations(&self) -> Vec<StartupCleanup<WsCustomization>> {
        self.inner
            .ws_customizations
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take()
            .unwrap_or_default()
    }

    /// 业务作用：登记一个组件的配置重应用句柄，使配置中心在 Ready 后按组件边界应用候选快照。
    ///
    /// 只允许可热刷组件在自身 Start 阶段调用：驱动创建于 Ready，因此登记与消费天然分段，
    /// 不需要额外的阶段封口协议。
    ///
    /// 参数说明：
    ///
    /// - `applier`：持有该组件运行态共享句柄的重应用实现。
    ///
    /// 返回：本方法无返回值；句柄按登记顺序进入配置重应用集合。
    // 仅启用配置驱动但未启用可热刷新组件时，该登记入口可以空置。
    #[cfg(any(feature = "log", feature = "nacos-config", feature = "config-watch"))]
    #[cfg_attr(not(feature = "log"), allow(dead_code))]
    pub(crate) fn register_config_applier(&self, applier: Arc<dyn crate::reload::ConfigApplier>) {
        self.inner
            .config_appliers
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push(applier);
    }

    /// 业务作用：返回全部已登记的配置重应用句柄。
    ///
    /// 只有配置热刷新驱动在 Ready 阶段读取一次。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：当前已登记句柄的克隆列表，保留原顺序；读取本身不执行配置变更。
    #[cfg(any(feature = "log", feature = "nacos-config", feature = "config-watch"))]
    #[cfg_attr(
        not(any(feature = "nacos-config", feature = "config-watch")),
        allow(dead_code)
    )]
    pub(crate) fn config_appliers(&self) -> Vec<Arc<dyn crate::reload::ConfigApplier>> {
        self.inner
            .config_appliers
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    /// 业务作用：返回只用于唤醒 Runner 的停机请求令牌。
    ///
    /// 该令牌不是用户任务组的父令牌。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：共享停机请求信号的克隆；取消它只唤醒 Runner，由 Runner 决定终态和任务收口。
    pub(crate) fn cancellation_token(&self) -> CancellationToken {
        self.inner.shutdown_requested.clone()
    }

    /// 业务作用：在 Runner 即将轮询业务启动 Hook 时开放公共登记入口。
    ///
    /// 每个 Application 生命周期只允许调用一次。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：无返回值；原子开放登记窗口，断言要求此前未开放，调用者必须由启动流程串行控制。
    pub(crate) fn open_user_hook(&self) {
        let was_open = self.inner.user_hook_open.swap(true, Ordering::AcqRel);
        debug_assert!(!was_open, "user hook registration gate must open only once");
    }

    /// 业务作用：在 Service UserHook 开始前同步开放 initializer 运行时登记。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：无返回值；Runner 每个 Service 生命周期只调用一次。
    pub(crate) fn open_initializer_registration(&self) {
        self.inner.initializers.open();
    }

    /// 业务作用：在 UserHook 登记门关闭后取走完整运行时 initializer 集合。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：首次冻结返回全部已受理项；重复冻结返回 Initialization 阶段错误。
    pub(crate) fn freeze_initializers(
        &self,
    ) -> ApplicationResult<Vec<crate::initialization::InitializerRegistration>> {
        let _gate = self
            .inner
            .user_registration_gate
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        self.inner.initializers.freeze()
    }

    /// 业务作用：关闭公共登记后归还尚未被启动阶段接管的扩展值，保持先捕获值后依赖的清理次序。
    ///
    /// 参数说明：无。
    ///
    /// 返回：各实例和闭包的次要释放错误；已移交的运行态由对应组件收尾，首次终止原因保留。
    pub(crate) fn release_pending_startup_extensions(&self) -> Vec<ApplicationError> {
        // 先等最后一次合法登记完成，再从各队列取出所有权；用户析构只能在登记锁和队列锁外执行。
        self.close_user_hook();
        let mut failures = Vec::new();
        #[cfg(feature = "discovery-runtime")]
        failures.extend(self.inner.discovery_runtime.take_release_failures());
        failures.extend(self.inner.initializers.release_pending());
        #[cfg(feature = "web")]
        {
            for mut entry in self.take_router_transforms() {
                failures.extend(entry.transform.release());
            }
            for mut transform in self.take_mapping_transforms() {
                failures.extend(transform.release());
            }
        }
        #[cfg(feature = "redis")]
        {
            failures.extend(self.inner.redis_partitions.release_pending_plans());
            failures.extend(self.inner.redis_tasks.release_pending());
            failures.extend(self.inner.redis_derived.release_pending());
        }
        #[cfg(feature = "ws")]
        for mut customize in self.take_ws_customizations() {
            failures.extend(customize.release());
        }
        #[cfg(feature = "ws-client")]
        failures.extend(self.inner.ws_clients.release_pending());
        #[cfg(feature = "kafka")]
        failures.extend(self.inner.kafka_runtime.release_pending_customizations());
        #[cfg(feature = "grpc")]
        failures.extend(self.inner.grpc_runtime.release_pending());
        #[cfg(feature = "redis-job")]
        failures.extend(self.inner.redis_job_runtime.release_pending());
        #[cfg(any(feature = "outbox", feature = "outbox-pgsql"))]
        failures.extend(self.inner.outbox_runtime.release_pending());
        failures
    }

    /// 业务作用：在 Runner 观察到 Hook 终止或被直接释放时关闭公共登记入口。
    ///
    /// 关闭先于任务通道收口、资源封存和反向清理。这样仍在运行的业务 future 即使晚一步获得调度，
    /// 也只能得到阶段错误，不能在清理开始后继续增加资源或任务。
    ///
    /// 参数说明：无。
    ///
    /// 返回：无返回值；重复关闭安全，返回后已通过登记检查的同步写入均已完成。
    pub(crate) fn close_user_hook(&self) {
        // 关闭与全部同步登记共用一个临界区；取得锁之后没有已通过检查但尚未写入的调用。
        let _gate = self
            .inner
            .user_registration_gate
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        self.inner.user_hook_open.store(false, Ordering::Release);
        // 队列锁仍需在门关闭后短暂取得，确保后续 Ready 的一次性 take 不与末次合法 push 交叠。
        #[cfg(feature = "web")]
        drop(
            self.inner
                .router_transforms
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()),
        );
        #[cfg(feature = "ws")]
        drop(
            self.inner
                .ws_customizations
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()),
        );
    }

    /// 业务作用：冻结业务停机任务登记，使停机计划与 UserHook 的结束边界保持一致。
    ///
    /// 参数说明：无。
    ///
    /// 返回：首次封存或重复封存均成功；已经进入执行或关闭阶段时保持现有状态。
    pub(crate) fn seal_shutdown_tasks(&self) -> ApplicationResult<()> {
        let _gate = self
            .inner
            .user_registration_gate
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        self.inner.shutdown_tasks.seal()
    }

    pub(crate) fn pending_shutdown_task_count(&self) -> usize {
        self.inner.shutdown_tasks.pending_count()
    }

    /// 业务作用：一次性移交业务停机任务所有权给 Runner。
    ///
    /// 参数说明：无。
    ///
    /// 返回：首次调用返回按稳定顺序排列的任务；重复调用返回空集合，未封口时返回阶段错误。
    pub(crate) fn take_shutdown_tasks(
        &self,
    ) -> ApplicationResult<Vec<crate::shutdown::ShutdownTaskEntry>> {
        self.inner.shutdown_tasks.take_for_shutdown()
    }

    /// 业务作用：关闭业务停机任务注册表并释放容器仍持有的任务 future。
    ///
    /// 参数说明：无。
    ///
    /// 返回：释放任务时收集的次要错误；重复调用安全，任务 future 在同步锁释放后逐项隔离析构。
    pub(crate) fn close_shutdown_tasks(&self) -> Vec<ApplicationError> {
        self.inner.shutdown_tasks.close()
    }

    /// 业务作用：在组件构造前登记本应用的固定配置来源。
    ///
    /// 参数说明：
    /// - `source`： preflight 创建的唯一读取权威。
    ///
    /// 返回：首次登记成功；重复登记返回错误。
    pub(crate) fn set_strict_source(
        &self,
        source: Arc<crate::config_source::StrictSource>,
    ) -> ApplicationResult<()> {
        self.inner.strict_source.set(source).map_err(|_| {
            ApplicationError::new(
                ComponentId::Config,
                ApplicationPhase::Bootstrap,
                "strict source already installed",
            )
        })
    }

    /// 业务作用：让启动和重载共享来源快照，避免重读真实进程环境。
    ///
    /// 参数说明：无。
    ///
    /// 返回：显式严格装配时存在来源 owner。
    #[cfg(any(feature = "config-watch", feature = "nacos-config"))]
    pub(crate) fn strict_source(&self) -> Option<Arc<crate::config_source::StrictSource>> {
        self.inner.strict_source.get().cloned()
    }

    /// 业务作用：返回 Runner 和组件使用的资源注册表。
    ///
    /// 返回借用不暴露内部容器所有权。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：当前应用资源表的借用；不移交所有权，资源访问仍受注册表自身生命周期约束。
    pub(crate) fn resources(&self) -> &ResourceRegistry {
        &self.inner.resources
    }

    /// 业务作用：原子发布已经校验完成的下一配置视图。
    ///
    /// 参数说明：
    ///
    /// - `next`：版本、快照和目标状态已经保持一致的新视图。
    ///
    /// 返回：无返回值；新读取及订阅观察到新视图，已借出的旧 Arc 保持原内容。
    pub(crate) fn publish_config(&self, next: Arc<ConfigView>) {
        self.inner.config.publish(next);
    }

    /// 业务作用：用 Nacos 合并后的最终配置树替换初始 bootstrap 视图。
    ///
    /// 保持 version=1 与既有 reload 状态：初始合并仍属版本 1，此刻尚无订阅者（Bootstrap 阶段）。
    ///
    /// 参数说明：
    ///
    /// - `value`：本地树与远端 overlay 合并、插值后的完整最终树。
    /// - `sources`：形成该版本的来源摘要（本地文件 + Nacos 文档）。
    ///
    /// 返回：凭据解析成功后以当前版本和重载状态发布完整视图；解析失败返回 Bootstrap 错误且不发布候选。
    #[cfg(feature = "nacos-config")]
    pub(crate) async fn set_bootstrap_config(
        &self,
        value: serde_json::Value,
        sources: Vec<crate::ConfigSource>,
    ) -> ApplicationResult<()> {
        let current = self.config_view();
        let version = current.snapshot().version();
        // secret 在脱敏前解析;Bootstrap 合并失败即 fail-closed。
        let view = crate::config::resolve_candidate_async(version, value, sources)
            .await
            .map(|prepared| prepared.finish(current.reload_statuses().clone()))
            .map_err(|error| {
                ApplicationError::with_source(
                    ComponentId::Config,
                    ApplicationPhase::Bootstrap,
                    "secret resolution failed while merging bootstrap config",
                    error,
                )
            })?;
        self.publish_config(view);
        Ok(())
    }

    /// 业务作用：完成候选 secret 和安全资源准备，尚不安装任何运行态。
    ///
    /// 参数说明：
    /// - `expected`：当前版本。
    /// - `value`：原始候选。
    /// - `sources`：来源摘要。
    ///
    /// 返回：同代准备材料；准备失败保持当前配置与日志。
    #[cfg(any(feature = "nacos-config", feature = "config-watch"))]
    pub(crate) async fn prepare_reloaded_config(
        &self,
        expected: u64,
        value: serde_json::Value,
        sources: Vec<crate::ConfigSource>,
    ) -> ApplicationResult<crate::config::ResolvedCandidate> {
        let version = expected.checked_add(1).ok_or_else(|| {
            ApplicationError::new(
                ComponentId::Config,
                ApplicationPhase::Running,
                "config snapshot version reached its maximum value",
            )
        })?;
        let prepared = crate::config::resolve_candidate_async(version, value, sources)
            .await
            .map_err(|error| {
                ApplicationError::with_source(
                    ComponentId::Config,
                    ApplicationPhase::Running,
                    "secret candidate preparation failed",
                    error,
                )
            })?;
        #[cfg(any(feature = "saga", feature = "saga-pgsql"))]
        let prepared = {
            let mut prepared = prepared;
            prepared.saga_security =
                crate::saga::security::prepare_security_materials(self, prepared.secrets.clone())?;
            prepared
        };
        Ok(prepared)
    }

    /// 业务作用：复验当前候选权威后同步安装并发布真实状态，安装开始后不再响应取消。
    ///
    /// 参数说明：
    /// - `expected`：准备时版本。
    /// - `prepared`：完整材料。
    /// - `cancel`：驱动取消信号。
    /// - `install`：同步提交已经全部准备的资源并返回各目标状态；失败须先恢复旧运行态，只有最终版本与取消门禁通过后才调用。
    ///
    /// 返回：安装与发布完成时返回新版本；失去权威、已取消或安装拒绝时保持旧视图，不发送新版本通知。
    #[cfg(any(feature = "nacos-config", feature = "config-watch"))]
    pub(crate) fn publish_prepared_config(
        &self,
        expected: u64,
        prepared: crate::config::ResolvedCandidate,
        cancel: &tokio_util::sync::CancellationToken,
        install: impl FnOnce() -> ApplicationResult<
            std::collections::HashMap<crate::ReloadTarget, crate::ReloadStatus>,
        >,
    ) -> ApplicationResult<u64> {
        let version = prepared.snapshot.version();
        let published = self.inner.config.publish_with(expected, || {
            // 取消只在最终同步段之前裁决，避免日志已生效而配置状态未发布。
            if cancel.is_cancelled() || self.cancellation_token().is_cancelled() {
                return Err(ApplicationError::new(
                    ComponentId::Config,
                    ApplicationPhase::Running,
                    "config candidate cancelled before installation",
                ));
            }
            Ok(prepared.finish(install()?))
        })?;
        if !published {
            return Err(ApplicationError::new(
                ComponentId::Config,
                ApplicationPhase::Running,
                "config candidate no longer owns the publication version",
            ));
        }
        Ok(version)
    }

    /// 业务作用：一次性发布 Web Ready 阶段得到的运行时身份。
    ///
    /// 能力句柄使用同一个 OnceLock 同时观察监听地址和路由清单；兼容地址入口随后复制地址值。
    /// 同一 Application 不允许替换监听器身份或路由清单。
    ///
    /// 参数说明：
    ///
    /// - `address`：监听器 bind 成功后读取的实际本地地址，端口可以来自系统分配。
    /// - `routes`：已经完成冲突预检并按稳定顺序排列的不可变路由清单。
    ///
    /// 返回：首次先发布地址与路由清单，再发布兼容地址槽；重复发布返回 Web Ready 错误，不替换既有身份。
    #[cfg(feature = "web")]
    pub(crate) fn publish_web_runtime(
        &self,
        address: SocketAddr,
        routes: Arc<[crate::web_handle::RouteInfo]>,
    ) -> ApplicationResult<()> {
        if self.inner.web_addr.get().is_some() || self.inner.web_runtime.is_published() {
            return Err(ApplicationError::new(
                ComponentId::Web,
                ApplicationPhase::Ready,
                "web runtime information is already published",
            ));
        }
        // 能力句柄首先得到不可分割的地址与清单记录；兼容地址槽随后只复制一次 Copy 地址值。
        if !self.inner.web_runtime.publish(address, routes) {
            return Err(ApplicationError::new(
                ComponentId::Web,
                ApplicationPhase::Ready,
                "web runtime information is already published",
            ));
        }
        self.inner.web_addr.set(address).map_err(|_| {
            ApplicationError::new(
                ComponentId::Web,
                ApplicationPhase::Ready,
                "web listener address is already published",
            )
        })
    }

    /// 业务作用：在关键领域本地状态保护范围内发布唯一 Ready 状态及共同启动许可。
    ///
    /// 参数说明：
    /// - `deadline`：全局启动截止时刻，取得所有保护后再次复验。
    ///
    /// 返回：领域失效或预算耗尽时保持屏障关闭，否则统一开放领域与受管任务。
    pub(crate) fn mark_ready(&self, deadline: tokio::time::Instant) -> ApplicationResult<()> {
        #[cfg(any(feature = "redis", feature = "ws-client", feature = "hystrix"))]
        let mut evidence = Vec::new();
        #[cfg(feature = "redis")]
        evidence.extend(self.inner.redis_derived.critical_health());
        #[cfg(feature = "ws-client")]
        evidence.extend(self.inner.ws_clients.critical_health());
        #[cfg(feature = "hystrix")]
        if let Some((_, health)) = self.inner.hystrix_owner.get() {
            evidence.push(health.clone());
        }
        let publish = &mut || {
            if tokio::time::Instant::now() >= deadline {
                return Err(ApplicationError::new(
                    ComponentId::Application,
                    ApplicationPhase::Ready,
                    "startup deadline exceeded before Ready publication",
                ));
            }
            // 取得较晚领域的保护可能耗时；最终状态提交前不能沿用已经过期的较早证据。
            #[cfg(any(feature = "redis", feature = "ws-client", feature = "hystrix"))]
            if evidence.iter().any(|health| !health.ready_now()) {
                return Err(ApplicationError::new(
                    ComponentId::Application,
                    ApplicationPhase::Ready,
                    "critical readiness evidence expired before Ready publication",
                ));
            }
            self.inner
                .state
                .transition(ApplicationState::Starting, ApplicationState::Ready)
        };
        #[cfg(feature = "redis")]
        let publish = &mut || self.inner.redis_derived.publish_ready(publish);
        #[cfg(feature = "hystrix")]
        let publish = &mut || {
            let Some((owner, health)) = self.inner.hystrix_owner.get() else {
                return publish();
            };
            let result = owner.upgrade().and_then(|owner| {
                owner.with_running(|| {
                    health.observe(
                        crate::DependencyState::Ready,
                        crate::readiness::reason::HEALTHY,
                        std::time::Instant::now(),
                    );
                    publish()
                })
            });
            result.unwrap_or_else(|| {
                health.observe(
                    crate::DependencyState::NotReady,
                    crate::readiness::reason::DEGRADED,
                    std::time::Instant::now(),
                );
                Err(ApplicationError::new(
                    ComponentId::Application,
                    ApplicationPhase::Ready,
                    "hystrix owner exited before Ready",
                ))
            })
        };
        #[cfg(feature = "ws-client")]
        let publish = &mut || self.inner.ws_clients.publish_ready(publish);
        publish()
    }

    /// 业务作用：发布 Ready 到 Stopping 的转换。
    ///
    /// 首次终态必须先于该状态写入。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：仅当前为 Ready 时转换成功；状态不匹配返回错误，本方法不替代首次终态的先行提交。
    pub(crate) fn mark_stopping(&self) -> ApplicationResult<()> {
        self.inner
            .state
            .transition(ApplicationState::Ready, ApplicationState::Stopping)
    }

    /// 业务作用：发布 Starting 到 Stopping 的启动失败、启动信号或 Batch 完成转换。
    ///
    /// 首次终态必须先于该状态写入。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：仅当前为 Starting 时转换成功；状态不匹配返回错误，调用前须已记录终止意图。
    pub(crate) fn mark_startup_stopping(&self) -> ApplicationResult<()> {
        self.inner
            .state
            .transition(ApplicationState::Starting, ApplicationState::Stopping)
    }

    /// 业务作用：在清理完成后发布正常终态 Stopped。
    ///
    /// 只允许从 Stopping 转换。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：仅当前为 Stopping 时发布正常终态；状态不匹配返回错误，调用者须已完成清理。
    pub(crate) fn mark_stopped(&self) -> ApplicationResult<()> {
        self.inner
            .state
            .transition(ApplicationState::Stopping, ApplicationState::Stopped)
    }

    /// 业务作用：在清理完成后发布失败终态 Failed。
    ///
    /// 只允许从 Stopping 转换，禁止发现故障时提前写入。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：仅当前为 Stopping 时发布失败终态；状态不匹配返回错误，不用于跳过清理直接宣布失败。
    pub(crate) fn mark_failed(&self) -> ApplicationResult<()> {
        self.inner
            .state
            .transition(ApplicationState::Stopping, ApplicationState::Failed)
    }

    /// 业务作用：尝试一次提交首次终态。
    ///
    /// 参数说明：
    ///
    /// - `intent`：Runner 已经分类的非空终止意图；后到事件不能覆盖它。
    ///
    /// 返回：首次有效意图写入时为 true；已有终态时为 false，后来事件不能覆盖首次原因。
    pub(crate) fn set_terminal(&self, intent: TerminalIntent) -> bool {
        self.inner.terminal.try_set(intent)
    }

    /// 业务作用：以 Acquire 语义读取首次终态。
    ///
    /// 信号控制面只在观察到 Stopping 后使用结果。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：当前首次终止意图；尚未提交时为 None 意图，不能仅凭读取发起生命周期转换。
    pub(crate) fn terminal_intent(&self) -> TerminalIntent {
        self.inner.terminal.load()
    }

    /// 业务作用：把公共任务工厂装箱后送入 bounded Supervisor 队列并等待 ACK。
    ///
    /// 参数说明：
    ///
    /// - `name`：已经转换为共享字符串的任务名。
    /// - `kind`：决定提前退出是否触发主失败的任务角色。
    /// - `task`：接收独立子取消令牌的任务 future 工厂。
    ///
    /// 返回：监督器确认接管后返回任务 ID；窗口关闭、名称空白或监督器拒绝时返回错误，不承诺任务执行成功。
    async fn spawn_task<N, F, Fut>(
        &self,
        name: N,
        kind: TaskKind,
        task: F,
    ) -> ApplicationResult<TaskId>
    where
        N: Into<Arc<str>>,
        F: FnOnce(CancellationToken) -> Fut + Send + 'static,
        Fut: std::future::Future<Output = anyhow::Result<()>> + Send + 'static,
    {
        self.ensure_user_hook_open("managed task registration")?;
        let name = name.into();
        if name.trim().is_empty() {
            return Err(ApplicationError::new(
                ComponentId::Supervisor,
                ApplicationPhase::UserHook,
                "managed task name cannot be empty",
            ));
        }
        let token = self.inner.supervisor.task_token();
        self.inner
            .supervisor
            .register_factory(name, kind, move || task(token))
            .await
    }

    /// 业务作用：校验当前调用仍发生在业务启动 Hook 的有效登记窗口内。
    ///
    /// 参数说明：
    ///
    /// - `operation`：只包含 API 类别、不包含业务输入的稳定诊断名称。
    ///
    /// 返回：UserHook 登记窗口仍开放时成功；封口后返回稳定阶段错误。
    pub(crate) fn ensure_user_hook_open(&self, operation: &str) -> ApplicationResult<()> {
        if self.inner.user_hook_open.load(Ordering::Acquire) {
            return Ok(());
        }
        Err(ApplicationError::new(
            ComponentId::UserHook,
            ApplicationPhase::UserHook,
            format!(
                "{operation} is closed; it is only available while the application startup hook is running"
            ),
        ))
    }
}

/// 业务作用：把稳定组件身份映射为声明位集合中的唯一 bit，用于常数时间校验能力声明。
///
/// 参数说明：
/// - `component`：需要编码到 Runner 声明集合中的组件身份。
///
/// 返回：只包含该组件声明位的掩码。
const fn component_mask(component: ComponentId) -> u32 {
    // 位集合升到 u32:14 个现有 offset(0..=13)之外仍余 18 位,容纳后续 Cache、Telemetry、
    // Auth 等组件。显式 match 而非 `component as u32` 位移：新增内部身份时不会悄悄改变
    // 已分配 bit 或超出位宽，唯一性由编译期断言保证。
    let offset = component_bit_offset(component);
    1_u32 << offset
}

/// 业务作用：维护每个 `ComponentId` 到声明位集合中唯一 bit 偏移的稳定映射。
///
/// 新增组件时必须在此追加一个此前未用、且小于 32 的偏移;唯一性与上界由发布门禁校验。
///
/// 参数说明：
/// - `component`：需要取得固定位序的组件身份。
///
/// 返回：小于 32 且与其它组件不重复的固定位序。
const fn component_bit_offset(component: ComponentId) -> u32 {
    match component {
        ComponentId::Application => 0,
        ComponentId::Config => 1,
        ComponentId::Log => 2,
        ComponentId::NacosConfig => 3,
        ComponentId::Db => 4,
        ComponentId::Redis => 5,
        ComponentId::RedisJob => 21,
        ComponentId::Web => 6,
        ComponentId::Ws => 7,
        ComponentId::NacosDiscovery => 8,
        ComponentId::Discovery => 24,
        ComponentId::Scheduling => 9,
        ComponentId::Resources => 10,
        ComponentId::Supervisor => 11,
        ComponentId::UserHook => 12,
        ComponentId::Kafka => 13,
        ComponentId::Auth => 14,
        ComponentId::Telemetry => 15,
        ComponentId::Cache => 16,
        ComponentId::Saga => 17,
        ComponentId::Outbox => 18,
        ComponentId::Partition => 19,
        ComponentId::Grpc => 20,
        ComponentId::SqlObservability => 22,
        ComponentId::Observability => 23,
    }
}

/// 编译期断言:所有 `ComponentId` 的 bit 偏移唯一且小于 32。
///
/// 新增 `ComponentId` 变体时必须同步扩充 `component_bit_offset` 的 match(exhaustive,漏写
/// 直接编译失败)与下面的 `ALL` 列表;偏移重复或越界会在编译期报错,不会退化成运行期误判。
const _: () = {
    const ALL: [ComponentId; 25] = [
        ComponentId::Application,
        ComponentId::Config,
        ComponentId::Log,
        ComponentId::NacosConfig,
        ComponentId::Db,
        ComponentId::Redis,
        ComponentId::RedisJob,
        ComponentId::Web,
        ComponentId::Ws,
        ComponentId::NacosDiscovery,
        ComponentId::Discovery,
        ComponentId::Scheduling,
        ComponentId::Resources,
        ComponentId::Supervisor,
        ComponentId::UserHook,
        ComponentId::Kafka,
        ComponentId::Auth,
        ComponentId::Telemetry,
        ComponentId::Cache,
        ComponentId::Saga,
        ComponentId::Outbox,
        ComponentId::Partition,
        ComponentId::Grpc,
        ComponentId::SqlObservability,
        ComponentId::Observability,
    ];
    let mut i = 0;
    while i < ALL.len() {
        assert!(
            component_bit_offset(ALL[i]) < 32,
            "component bit offset must be < 32 for the u32 declared-components bitmap"
        );
        let mut j = i + 1;
        while j < ALL.len() {
            assert!(
                component_bit_offset(ALL[i]) != component_bit_offset(ALL[j]),
                "component bit offsets must be unique"
            );
            j += 1;
        }
        i += 1;
    }
};

#[cfg(feature = "discovery-runtime")]
impl Application {
    /// 业务作用：取得受管多注册中心目录，业务句柄只有发现和查询权。
    ///
    /// 参数说明：无。
    ///
    /// 返回：组件已声明且资源仍开放时返回目录，否则返回生命周期错误。
    pub fn discovery(&self) -> ApplicationResult<crate::managed_discovery::DiscoveryDirectory> {
        self.inner.discovery_runtime.directory()
    }

    /// 业务作用：将自定义 listener 和其独立本地资格登记到注册计划解析目录。
    /// 多个必需注册使用独立本地证据时，各端点应使用 `nadisc_runtime::Eligibility::channel`，
    /// 由实际维护端点的任务续期和撤权。多个必需项可以共用同一个 `from_check` 信号的克隆。
    /// 必需的内置入口和独立 `from_check` 混用会在冻结注册计划时被拒绝。
    ///
    /// 参数说明：
    /// - `name`：配置引用名。
    /// - `endpoint`：已绑定端点。
    /// - `eligibility`：端点当前可服务的本地资格信号；不得以远端注册成功反向决定资格。
    ///
    /// 返回：初始化期且名称唯一时登记；Ready 封存后拒绝新增。
    pub fn configure_discovery_endpoint(
        &self,
        name: &str,
        endpoint: nadisc_runtime::assembly::ListenerEndpoint,
        eligibility: nadisc_runtime::Eligibility,
    ) -> ApplicationResult<()> {
        self.inner
            .discovery_runtime
            .endpoint(self, name, endpoint, eligibility)
    }

    /// 业务作用：供生命周期组件读取同一受管装配状态。
    ///
    /// 参数说明：无。
    ///
    /// 返回：内部状态不通过此方法向业务暴露关闭权限。
    pub(crate) fn discovery_runtime(&self) -> Arc<crate::managed_discovery::RuntimeState> {
        self.inner.discovery_runtime.clone()
    }
}
