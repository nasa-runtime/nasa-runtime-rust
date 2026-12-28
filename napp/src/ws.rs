use std::{sync::Arc, time::Duration};

use naws::{RunningServer, Server, ServerBuilder};
use serde::Deserialize;

use crate::{
    Application, ApplicationComponent, ApplicationError, ApplicationFuture, ApplicationPhase,
    ApplicationResult, ComponentId, ReadyContext, ShutdownAction, ShutdownContext, StartContext,
};

/// 完整配置树中长连接组件负责读取的顶层投影。
///
/// 独立配置根 `ws`：Web 组件独占 `server`，两者监听不同端口、生命周期也各自独立，共用一个根只会让
/// 任一侧新增字段就打破另一侧的 `deny_unknown_fields`。
#[derive(Default, Deserialize)]
#[serde(default)]
struct WsConfigRoot {
    /// 与 HTTP server 配置独立的长连接配置段。
    ws: WsConfig,
}

/// 长连接服务的监听、握手与背压参数。
///
/// 鉴权回调和 endpoint 事件表由 `Application::configure_ws` 登记；集群来源可通过
/// `configure_ws_redis` 或 `configure_ws_kafka` 的标准计划交给宿主装配。
#[derive(Clone, Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct WsConfig {
    /// 关闭时不构造监听、发送器或集群消费资源；默认开启以保持已有配置语义。
    enabled: bool,
    /// TCP 长连接监听地址；`host:port`，端口 0 表示由系统分配。
    addr: String,
    /// 可选 WebSocket 监听地址；缺省表示只跑 TCP 接入。
    ws_addr: Option<String>,
    /// 由同一个 naws listener 接收原生 TCP 与 WebSocket。
    multiplex: bool,
    /// 连接建立后等待鉴权帧的上限，毫秒。
    auth_timeout_ms: u64,
    /// 鉴权成功后允许的最长心跳静默，毫秒。
    heartbeat_timeout_ms: u64,
    /// 单条协议帧的内层长度上限，字节。
    max_frame_bytes: Option<usize>,
    /// WebSocket 单条 message 的外层聚合上限，字节；缺省由帧上限派生。
    max_ws_message_bytes: Option<usize>,
    /// 单连接出站队列的条数上限。
    outbox_capacity: Option<usize>,
    /// 单连接出站队列的字节上限。
    outbox_max_bytes: Option<usize>,
    /// 全局在飞事件处理并发上限。
    max_inflight_handlers: Option<usize>,
    /// 单连接在飞事件处理并发上限；0 表示只受全局上限约束。
    max_inflight_handlers_per_conn: Option<usize>,
    /// 活跃连接总数上限；0 表示不限制。
    max_connections: Option<usize>,
    /// 未完成鉴权的连接数上限；0 表示不限制。
    max_unauthenticated: Option<usize>,
    /// 集群未就绪时是否降级继续启动；false 表示 bind 直接失败。
    cluster_degraded: bool,
    /// 停机摘流子预算，毫秒；实际上限取它与全局剩余停机预算的较小值。
    graceful_shutdown_timeout_ms: u64,
}

impl Default for WsConfig {
    /// 业务作用：返回只监听本机回环、不启用 WebSocket 端口的安全缺省配置。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：启用监听，未显式配置的限额沿用底层框架默认值。
    fn default() -> Self {
        Self {
            enabled: true,
            addr: "127.0.0.1:9090".to_owned(),
            ws_addr: None,
            multiplex: false,
            auth_timeout_ms: 5_000,
            heartbeat_timeout_ms: 60_000,
            max_frame_bytes: None,
            max_ws_message_bytes: None,
            outbox_capacity: None,
            outbox_max_bytes: None,
            max_inflight_handlers: None,
            max_inflight_handlers_per_conn: None,
            max_connections: None,
            max_unauthenticated: None,
            cluster_degraded: false,
            graceful_shutdown_timeout_ms: 10_000,
        }
    }
}

impl WsConfig {
    /// 业务作用：校验监听地址与各项限额。
    ///
    /// 参数说明：
    ///
    /// - `phase`：配置被校验时所属的生命周期阶段。
    ///
    /// 返回：监听与限额满足共同约束时成功；配置歧义在建立监听前拒绝。
    fn validate(&self, phase: ApplicationPhase) -> ApplicationResult<()> {
        // 共享入口只允许唯一监听地址和无歧义帧前缀，不等到 Ready 后才拒绝。
        if self.multiplex
            && (self.ws_addr.is_some()
                || self
                    .max_frame_bytes
                    .is_some_and(|value| value > 64 * 1024 * 1024))
        {
            return Err(ws_error(
                phase,
                "ws.multiplex requires no ws_addr and max_frame_bytes <= 64 MiB",
            ));
        }
        if self.addr.trim().is_empty() {
            return Err(ws_error(phase, "ws.addr cannot be empty"));
        }
        if self
            .ws_addr
            .as_deref()
            .is_some_and(|addr| addr.trim().is_empty())
        {
            return Err(ws_error(
                phase,
                "ws.ws_addr must be a bind address or be omitted",
            ));
        }
        for (name, value) in [
            ("ws.auth_timeout_ms", self.auth_timeout_ms),
            ("ws.heartbeat_timeout_ms", self.heartbeat_timeout_ms),
            (
                "ws.graceful_shutdown_timeout_ms",
                self.graceful_shutdown_timeout_ms,
            ),
        ] {
            if value == 0 {
                return Err(ws_error(phase, format!("{name} must be greater than zero")));
            }
            if Duration::from_millis(value) > crate::runner::MAX_LIFECYCLE_TIMEOUT {
                return Err(ws_error(phase, format!("{name} cannot exceed 365 days")));
            }
        }
        for (name, value) in [
            ("ws.max_frame_bytes", self.max_frame_bytes),
            ("ws.max_ws_message_bytes", self.max_ws_message_bytes),
            ("ws.outbox_capacity", self.outbox_capacity),
            ("ws.outbox_max_bytes", self.outbox_max_bytes),
            ("ws.max_inflight_handlers", self.max_inflight_handlers),
        ] {
            if value == Some(0) {
                return Err(ws_error(phase, format!("{name} must be greater than zero")));
            }
        }
        if self
            .max_inflight_handlers
            .is_some_and(|value| value > tokio::sync::Semaphore::MAX_PERMITS)
        {
            return Err(ws_error(
                phase,
                "ws.max_inflight_handlers exceeds the runtime semaphore limit",
            ));
        }
        Ok(())
    }

    /// 业务作用：把声明式配置写进底层 builder。
    ///
    /// 只覆盖配置显式给出的项，其余保持底层默认值，避免框架把"没配"翻译成"配了个默认数"。
    ///
    /// 参数说明：
    ///
    /// - `builder`：尚未接收业务定制的初始 builder。
    ///
    /// 返回：携带显式配置的构建器；不绑定端口，最终准入仍由组件生命周期控制。
    fn apply(&self, mut builder: ServerBuilder) -> ServerBuilder {
        builder = builder
            .addr(self.addr.clone())
            .multiplex(self.multiplex)
            .auth_timeout(Duration::from_millis(self.auth_timeout_ms))
            .heartbeat_timeout(Duration::from_millis(self.heartbeat_timeout_ms))
            .cluster_degraded(self.cluster_degraded);
        if let Some(ws_addr) = &self.ws_addr {
            builder = builder.ws_addr(ws_addr.clone());
        }
        if let Some(value) = self.max_frame_bytes {
            builder = builder.max_frame_bytes(value);
        }
        if let Some(value) = self.max_ws_message_bytes {
            builder = builder.max_ws_message_bytes(value);
        }
        if let Some(value) = self.outbox_capacity {
            builder = builder.outbox_capacity(value);
        }
        if let Some(value) = self.outbox_max_bytes {
            builder = builder.outbox_max_bytes(value);
        }
        if let Some(value) = self.max_inflight_handlers {
            builder = builder.max_inflight_handlers(value);
        }
        if let Some(value) = self.max_inflight_handlers_per_conn {
            builder = builder.max_inflight_handlers_per_conn(value);
        }
        if let Some(value) = self.max_connections {
            builder = builder.max_connections(value);
        }
        if let Some(value) = self.max_unauthenticated {
            builder = builder.max_unauthenticated(value);
        }
        builder
    }
}

/// 长连接组件：Start 冻结配置，Ready 装配 builder、绑定监听并交出可逆停机动作。
///
/// 与 Web 组件同构地分两段：可失败的配置解析发生在没有网络副作用的 Start，真正的 bind 发生在
/// 业务资源封存之后的 Ready——因此 UserHook 失败时进程从未对外接受过一条长连接。
pub(crate) struct WsComponent {
    /// Start 阶段读取并校验后冻结的配置。
    config: Option<WsConfig>,
    /// 绑定后等待交给 Runner 的准入与健康观测任务。
    /// Start 登记并在 Ready 移交给健康任务的就绪贡献者。
    health: Option<crate::ReadinessContributor>,
}

impl WsComponent {
    /// 业务作用：创建尚未读取配置的长连接组件。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：未保存配置、关键任务和就绪贡献者的组件，不建立监听；监听器在 Ready 阶段装配。
    pub(crate) fn new() -> Self {
        Self {
            config: None,
            health: None,
        }
    }
}

impl ApplicationComponent for WsComponent {
    /// 业务作用：返回长连接组件稳定身份。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：固定的 Ws 组件身份，供 Runner 分类错误与生命周期动作；不表示监听已开放。
    fn id(&self) -> ComponentId {
        ComponentId::Ws
    }

    /// 业务作用：从最终配置读取并冻结长连接设置。
    ///
    /// 参数说明：
    /// - `context`：提供最终配置树的 Start 上下文。
    ///
    /// 返回：启用时登记就绪贡献；禁用时只保存配置，不分配网络资源。
    fn start<'a>(&'a mut self, context: &'a mut StartContext<'_>) -> ApplicationFuture<'a> {
        Box::pin(async move {
            let config = read_ws_config(context.application())?;
            config.validate(ApplicationPhase::Start)?;
            if !config.enabled {
                self.config = Some(config);
                return Ok(());
            }
            self.health = Some(context.application().register_readiness(
                ComponentId::Ws,
                Arc::<str>::from("ws:listener"),
                crate::ReadinessPolicy {
                    affects_ready: true,
                    failure_threshold: 1,
                    recovery_threshold: 1,
                    stale_after: Some(Duration::from_secs(5)),
                },
            )?);
            self.config = Some(config);
            Ok(())
        })
    }

    /// 业务作用：应用业务定制、构建并绑定长连接服务。
    ///
    /// 装配顺序固定为"配置预填 → configure_ws 注册序 → build → bind"：业务定制在配置之后，
    /// 因此可以覆盖声明式取值，也能注入配置无法表达的鉴权回调与 endpoint 事件表；
    /// `Sender` 在 bind 之前发布到晚绑定运行态；监听器准入在全应用 Ready 后由受监督任务开放。
    ///
    /// 参数说明：
    /// - `context`：提供 Application、组件资源登记入口和 active stack 的 Ready 上下文。
    ///
    /// 返回：启用时登记监听和关闭责任；禁用时不发布发送器或地址。
    fn ready<'a>(&'a mut self, context: &'a mut ReadyContext<'_>) -> ApplicationFuture<'a> {
        Box::pin(async move {
            let config = self.config.clone().ok_or_else(|| {
                ws_error(
                    ApplicationPhase::Ready,
                    "ws configuration was not prepared during start",
                )
            })?;
            if !config.enabled {
                return Ok(());
            }
            let application = context.application().clone();

            let mut builder = config.apply(Server::builder());
            // 取走即封口：此后业务再调 configure_ws 会得到阶段错误，而不是被静默丢弃。
            for mut customize in application.take_ws_customizations() {
                // 只执行当前定制，失败退出时余项仍受逐项析构保护。
                builder = customize.take()(builder);
            }
            #[cfg(any(feature = "ws-redis", feature = "ws-kafka"))]
            let (builder, cluster) = crate::ws_cluster::prepare(context, builder).await?;
            let server = builder.build().map_err(|error| {
                // BuildError 只含结构性原因（缺 authorize、帧上限非法等），不含业务负载。
                ws_error(
                    ApplicationPhase::Ready,
                    format!("ws server build failed: {error}"),
                )
            })?;
            #[cfg(any(feature = "ws-redis", feature = "ws-kafka"))]
            if let Some(cluster) = &cluster {
                cluster.bind(&server)?;
            }

            let health = self.health.take().ok_or_else(|| {
                ws_error(
                    ApplicationPhase::Ready,
                    "WS readiness was not registered during start",
                )
            })?;

            // Sender 是 Ready 才存在的晚绑定状态：资源容器此刻已封存，只能进 RuntimeState。
            // 发送器先于挂起绑定准备；监听尚不接流，实际准入由全应用 Ready 后的受管任务开放。
            application.set_ws_sender(server.sender().clone())?;

            let running = server.bind_suspended().await.map_err(|error| {
                ApplicationError::with_source(
                    ComponentId::Ws,
                    ApplicationPhase::Ready,
                    format!("ws listener bind failed on {}", config.addr),
                    error,
                )
            })?;
            let running = Arc::new(running);
            let cancel = tokio_util::sync::CancellationToken::new();
            // bind 成功即接管资源，后续地址发布失败同样走完整排干。
            context.activate(Box::new(WsShutdown {
                server: Some(running.clone()),
                budget: Duration::from_millis(config.graceful_shutdown_timeout_ms),
                cancel: cancel.clone(),
            }));
            application.set_ws_addrs(running.local_addr, running.ws_local_addr)?;
            match running.ws_local_addr {
                Some(ws_addr) => tracing::info!(
                    "ws listening on {} (websocket {ws_addr})",
                    running.local_addr
                ),
                None => tracing::info!("ws listening on {}", running.local_addr),
            }

            if context.stages_critical_tasks() {
                context.stage_critical_task(
                    "ws-listener",
                    Box::pin(async move {
                        // 此主体由 Runner 在全应用 Ready 之后释放，启动失败不可能绕过屏障接流。
                        if cancel.is_cancelled() {
                            return Ok(());
                        }
                        running.activate();
                        let mut interval = tokio::time::interval(Duration::from_secs(1));
                        loop {
                            tokio::select! {
                                biased;
                                _ = cancel.cancelled() => {
                                    running.shutdown();
                                    return Ok(());
                                }
                                _ = interval.tick() => {
                                    #[cfg(any(feature = "ws-redis", feature = "ws-kafka"))]
                                    let healthy = match &cluster {
                                        Some(cluster) => cluster.healthy().await,
                                        None => true,
                                    };
                                    #[cfg(not(any(feature = "ws-redis", feature = "ws-kafka")))]
                                    let healthy = true;
                                    health.observe(
                                        if healthy {
                                            crate::DependencyState::Ready
                                        } else {
                                            crate::DependencyState::Degraded
                                        },
                                        if healthy {
                                            crate::readiness::reason::HEALTHY
                                        } else {
                                            crate::readiness::reason::DEGRADED
                                        },
                                        std::time::Instant::now(),
                                    );
                                }
                            }
                        }
                    }),
                )?;
            }
            Ok(())
        })
    }
}

/// 停机时取消 accept 并在预算内 join 全部连接任务的可逆 action。
struct WsShutdown {
    /// 待排干的监听所有者，首次执行清理时取走。
    server: Option<Arc<RunningServer>>,
    /// 配置给出的清理上限，执行时还要受全局剩余预算约束。
    budget: Duration,
    /// 同时关闭准入激活任务和健康观测循环的通知源。
    cancel: tokio_util::sync::CancellationToken,
}

impl ShutdownAction for WsShutdown {
    /// 业务作用：返回清理报告使用的稳定动作名称。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：固定的 ws-active 清理动作名，不包含监听地址或会话身份。
    fn label(&self) -> &'static str {
        "ws-active"
    }

    /// 业务作用：在自身子预算与全局提前截止预算内排空长连接，为后续逆序清理保留时间。
    ///
    /// 未排空必须报告失败：底层已通知取消，但未取得全部退出证明，
    /// 不把"到点仍有连接在跑"静默说成优雅停机。
    ///
    /// 参数说明：
    ///
    /// - `context`：提供全局剩余停机预算的清理上下文。
    ///
    /// 返回：调用时即通知健康任务退出；返回的异步动作接管监听并在子预算内排干。无剩余监听或排干成功时完成，停机通知异常或超时返回 Stopping 错误；监听一经取走，后续调用不会再次等待同一实例。
    fn shutdown<'a>(&'a mut self, context: &'a ShutdownContext) -> ApplicationFuture<'a> {
        // SIGTERM、启动回滚和主动关闭都经过同一 owner，健康循环不能依赖某一种停机来源。
        self.cancel.cancel();
        Box::pin(async move {
            let Some(server) = self.server.take() else {
                return Ok(());
            };
            // 长连接排空必须早于全局 deadline 返回结构化结果，不能与 Runner 外层超时竞速。
            let budget = context.child_budget(self.budget);
            if server.shutdown_graceful(budget).await {
                return Ok(());
            }
            Err(ws_error(
                ApplicationPhase::Stopping,
                "ws shutdown could not be confirmed: cluster notification failed or drain did not complete",
            ))
        })
    }
}

impl Drop for WsShutdown {
    /// 业务作用：停机动作被取消或启动回滚时同步撤销监听健康任务。
    ///
    /// 参数说明：无。
    ///
    /// 返回：通知任务退出；监听与连接仍由 RunningServer 的 owner 收尾。
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

/// 业务作用：从最终配置读取 `ws` 段；段缺失时使用回环缺省配置。
///
/// 参数说明：
///
/// - `application`：提供当前不可变配置快照的共享上下文。
///
/// 返回：当前快照反序列化出的长连接配置，缺段使用默认值；结构非法时返回 Start 错误，地址与限额的取值校验由调用方执行。
fn read_ws_config(application: &Application) -> ApplicationResult<WsConfig> {
    let snapshot = application.config();
    let root: WsConfigRoot =
        serde_json::from_value((*snapshot.value()).clone()).map_err(|error| {
            ApplicationError::with_source(
                ComponentId::Ws,
                ApplicationPhase::Start,
                "invalid `ws` configuration section",
                error,
            )
        })?;
    Ok(root.ws)
}

/// 业务作用：在不创建监听器的前提下校验候选配置树中的 `ws` 段。
///
/// 参数说明：
///
/// - `tree`：合并、插值完成但尚未发布的候选配置树。
/// - `phase`：本次无副作用校验所属的生命周期阶段。
///
/// 返回：缺段或配置结构与本地限额约束满足时成功；非法配置返回指定阶段错误。禁用配置也执行校验，不解析域名或尝试绑定端口。
pub(crate) fn validate_ws_section(
    tree: &serde_json::Value,
    phase: ApplicationPhase,
) -> ApplicationResult<()> {
    let Some(section) = tree.get("ws") else {
        return Ok(());
    };
    let config: WsConfig = serde_json::from_value(section.clone()).map_err(|error| {
        ApplicationError::with_source(
            ComponentId::Ws,
            phase,
            "invalid `ws` configuration section",
            error,
        )
    })?;
    config.validate(phase)
}

/// 业务作用：创建长连接组件的稳定生命周期错误。
///
/// 参数说明：
///
/// - `phase`：故障被观察到的生命周期阶段。
/// - `message`：不含会话负载与鉴权信息的稳定摘要。
///
/// 返回：归属 Ws、绑定指定生命周期阶段的应用错误，不建立连接或改变监听状态。
fn ws_error(phase: ApplicationPhase, message: impl Into<String>) -> ApplicationError {
    ApplicationError::new(ComponentId::Ws, phase, message)
}
