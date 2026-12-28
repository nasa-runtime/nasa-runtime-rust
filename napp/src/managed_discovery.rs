//! 具名多注册中心的应用装配。监听器放行、本地资格与远端注册确认分别管理。

#[cfg(any(feature = "web", feature = "grpc"))]
use crate::readiness::DependencyState;
use crate::readiness::{ReadinessContributor, ReadinessPolicy};
use crate::Application;
use crate::{
    ApplicationComponent, ApplicationError, ApplicationFuture, ApplicationPhase, ApplicationResult,
    ApplicationState, ComponentId, ReadyContext, ShutdownAction, ShutdownContext, StartContext,
};
#[cfg(any(
    feature = "web",
    feature = "grpc",
    feature = "saga",
    feature = "saga-pgsql"
))]
use nadisc_runtime::StartupEligibility;
use nadisc_runtime::{
    assembly::{DiscoveryConfig, ListenerEndpoint},
    DiscoveryHandle, DiscoveryOwner, Eligibility, OwnerPhase, RegistrationState,
    RegistrationStatus,
};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, OnceLock, Weak},
    time::Duration,
};
use tokio::sync::watch;

#[cfg(any(
    feature = "web",
    feature = "grpc",
    feature = "saga",
    feature = "saga-pgsql"
))]
const WEB_STARTUP: u8 = 1;
#[cfg(any(
    feature = "web",
    feature = "grpc",
    feature = "saga",
    feature = "saga-pgsql"
))]
const GRPC_STARTUP: u8 = 2;
#[cfg(any(feature = "saga", feature = "saga-pgsql"))]
const SAGA_RECOVERY_STARTUP: u8 = 4;

/// 应用多注册中心的只读能力。目录不延长 owner 生命周期，也不授予关闭权限。
#[derive(Clone)]
pub struct DiscoveryDirectory {
    /// 发现 owner 的弱引用；目录本身不延长其生命周期。
    owner: Weak<DiscoveryOwner>,
    #[cfg(feature = "grpc-discovery")]
    grpc_aliases: Arc<BTreeMap<String, std::collections::BTreeSet<String>>>,
    #[cfg(feature = "grpc-discovery")]
    grpc_default: Option<Arc<str>>,
    /// 各具名连接共用的 REST 客户端；空名称仅表示纯外部 URL 默认入口。
    #[cfg(feature = "rest")]
    rest: Arc<Mutex<BTreeMap<String, Arc<rest_discovery::RestDiscoveryClient>>>>,
}

impl DiscoveryDirectory {
    /// 业务作用：按 qualifier 选择独立发现环境，省略时采用 primary 或兼容配置的显式默认引用。
    ///
    /// 参数说明：
    /// - `qualifier`：`qualifier` 是冻结连接目录中的精确名称。
    ///
    /// 返回：受管发现句柄；未知连接或 owner 已关闭时失败。
    pub fn client(&self, qualifier: Option<&str>) -> ApplicationResult<DiscoveryHandle> {
        self.owner
            .upgrade()
            .ok_or_else(|| error(ApplicationPhase::Running, "discovery owner is unavailable"))?
            .client(qualifier)
            .map_err(|_| {
                error(
                    ApplicationPhase::Running,
                    "discovery connection is unavailable",
                )
            })
    }

    /// 业务作用：查询注册事实供业务运维展示，不输出凭据和 metadata。
    ///
    /// 参数说明：无。
    ///
    /// 返回：资源仍存在时的状态集合，否则返回错误。
    pub fn registrations(&self) -> ApplicationResult<Vec<RegistrationStatus>> {
        Ok(self
            .owner
            .upgrade()
            .ok_or_else(|| error(ApplicationPhase::Running, "discovery owner is unavailable"))?
            .registrations())
    }

    /// 业务作用：建立直接注入 generated client 的动态 gRPC Service，连接与正文归同一 owner。
    ///
    /// 参数说明：
    /// - `qualifier`：`qualifier` 选择连接。
    /// - `service`：`service` 选择绑定服务。
    /// - `options`：`options` 冻结容量与 TLS 身份政策。
    ///
    /// 返回：无独立注册后台的调用器；clone 共享其连接池。
    #[cfg(feature = "grpc-discovery")]
    pub fn grpc(
        &self,
        qualifier: Option<&str>,
        service: &str,
        options: nagrpc::discovery::DiscoveryClientOptions,
    ) -> ApplicationResult<nagrpc::discovery::DiscoveryGrpcService> {
        nagrpc::discovery::DiscoveryGrpcService::new(self.client(qualifier)?, service, options)
            .map_err(|_| {
                error(
                    ApplicationPhase::Running,
                    "invalid gRPC discovery client configuration",
                )
            })
    }

    /// 业务作用：按本轮冻结的连接与服务别名构造可共享的出站 gRPC 传输工厂。
    ///
    /// 参数说明：
    /// - `qualifier`：指定连接逻辑名，省略时采用本轮默认连接。
    /// - `service`：所选连接声明的本地服务别名。
    /// - `options`：工厂共享的传输容量和 TLS 配置。
    ///
    /// 返回：绑定本轮连接且可跨调用共享的工厂；连接、别名或配置无效，或 owner 已关闭时返回错误。
    #[cfg(feature = "grpc-discovery")]
    pub fn grpc_factory(
        &self,
        qualifier: Option<&str>,
        service: &str,
        options: nagrpc::discovery::DiscoveryClientOptions,
    ) -> ApplicationResult<nagrpc::discovery::DiscoveryGrpcFactory> {
        let selected = qualifier.or(self.grpc_default.as_deref());
        // 别名只在选定连接的冻结目录内有效，不能因配置缺失而改用另一环境。
        if !selected
            .and_then(|name| self.grpc_aliases.get(name))
            .is_some_and(|aliases| aliases.contains(service))
        {
            return Err(error(
                ApplicationPhase::Running,
                "gRPC discovery connection or alias is unavailable",
            ));
        }
        nagrpc::discovery::DiscoveryGrpcFactory::new(self.client(selected)?, service, options)
            .map_err(|_| {
                error(
                    ApplicationPhase::Running,
                    "invalid gRPC discovery client configuration",
                )
            })
    }

    /// 业务作用：取得同一具名连接共享的 REST 调用器，避免每个业务对象重复创建后台资源。
    ///
    /// 参数说明：
    /// - `qualifier`：`qualifier` 选择连接。
    ///
    /// 返回：由 Application 停机阶段关闭的 REST 客户端；响应正文应使用 send_managed 接口。
    #[cfg(feature = "rest")]
    pub fn rest(
        &self,
        qualifier: Option<&str>,
    ) -> ApplicationResult<Arc<rest_discovery::RestDiscoveryClient>> {
        if qualifier.is_none() {
            if let Some(external) = self
                .rest
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .get("")
                .cloned()
            {
                return Ok(external);
            }
        }
        let handle = self.client(qualifier)?;
        self.rest
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(handle.name())
            .cloned()
            .ok_or_else(|| {
                error(
                    ApplicationPhase::Running,
                    "REST discovery client is unavailable",
                )
            })
    }

    /// 业务作用：为声明式 REST 宏提供以 qualifier 选择的共享客户端集合。
    ///
    /// 参数说明：无。
    ///
    /// 返回：当前连接的调用能力及配置默认项；owner 已释放、已关闭或目录非法时拒绝，不新建连接池和监督任务。
    #[cfg(feature = "rest")]
    pub fn rest_clients(&self) -> ApplicationResult<Arc<rest_discovery::RestClientSet>> {
        let owner = self
            .owner
            .upgrade()
            .ok_or_else(|| error(ApplicationPhase::Running, "discovery owner is unavailable"))?;
        // 纯外部 URL 目录没有具名项可逐项复验，也必须拒绝从已关闭的 owner 派生调用入口。
        if owner.phase() == OwnerPhase::Closed {
            return Err(error(
                ApplicationPhase::Running,
                "discovery owner is closed",
            ));
        }
        let clients = self
            .rest
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        if let Some(external) = clients.get("") {
            return Ok(Arc::new(rest_discovery::RestClientSet::from_client(
                external.clone(),
            )));
        }
        // 目录快照只共享原客户端；逐项复验 owner 生命周期，不能从已关闭的目录生成新的调用入口。
        for qualifier in clients.keys() {
            owner.client(Some(qualifier)).map_err(|_| {
                error(
                    ApplicationPhase::Running,
                    "discovery connection is unavailable",
                )
            })?;
        }
        let default = owner
            .observer()
            .snapshot()
            .and_then(|snapshot| snapshot.default_connection);
        rest_discovery::RestClientSet::new(clients, default.as_deref())
            .map(Arc::new)
            .map_err(|_| error(ApplicationPhase::Running, "invalid REST qualifier set"))
    }
}

struct Endpoints {
    /// Ready 开始解析注册计划后永久封存，禁止再改变地址与资格对应关系。
    sealed: bool,
    /// 自定义和内置入口的地址目录，供 listener_ref 解析。
    listeners: BTreeMap<String, ListenerEndpoint>,
    /// 对应入口的本地资格来源，独立于远端注册确认。
    eligibility: BTreeMap<String, Eligibility>,
}

#[derive(Default)]
struct RegistrationReadiness {
    /// 撤权时产生的次要错误，交给 Runner 的统一停机报告。
    release_failures: Vec<ApplicationError>,
    stopped: bool,
    startup: Option<ReadinessContributor>,
    contributors: BTreeMap<String, ReadinessContributor>,
}

pub(crate) struct RuntimeState {
    /// Start 阶段一次性安装的只读目录。
    directory: OnceLock<DiscoveryDirectory>,
    /// 在同一锁内登记和封存的入口及资格映射。
    endpoints: Mutex<Endpoints>,
    /// 必需注册的启动确认状态；禁用发现时保持 true。
    pub(crate) startup: watch::Sender<bool>,
    /// 注册名称对应的本地资格，供独立探针查询，不读取远端注册状态。
    qualification: Mutex<BTreeMap<String, Eligibility>>,
    registration_readiness: Mutex<RegistrationReadiness>,
    shutdown_deadline: Arc<OnceLock<tokio::time::Instant>>,
}

impl RuntimeState {
    /// 业务作用：建立无网络活动的资源槽，默认不增加启动确认门禁。
    ///
    /// 参数说明：无。
    ///
    /// 返回：Start 才安装 owner，Ready 封存端点目录。
    pub(crate) fn new() -> Self {
        Self {
            directory: OnceLock::new(),
            endpoints: Mutex::new(Endpoints {
                sealed: false,
                listeners: BTreeMap::new(),
                eligibility: BTreeMap::new(),
            }),
            startup: watch::channel(true).0,
            qualification: Mutex::new(BTreeMap::new()),
            registration_readiness: Mutex::new(RegistrationReadiness::default()),
            shutdown_deadline: Arc::default(),
        }
    }

    pub(crate) fn record_shutdown_deadline(&self, deadline: std::time::Instant) {
        let _ = self.shutdown_deadline.set(deadline.into());
    }

    /// 业务作用：读取已经安装的受管目录。
    ///
    /// 参数说明：无。
    ///
    /// 返回：尚未安装时拒绝，不隐式构造另一个 owner。
    pub(crate) fn directory(&self) -> ApplicationResult<DiscoveryDirectory> {
        self.directory.get().cloned().ok_or_else(|| {
            error(
                ApplicationPhase::UserHook,
                "declare discovery before requesting its directory",
            )
        })
    }

    /// 业务作用：一次性撤销注册权和就绪贡献，封存端点并收回两份资格目录。
    ///
    /// 参数说明：无。
    ///
    /// 返回：不等待远端注销。资格在目录锁外逐项释放，次要错误由 Runner 统一收集。
    pub(crate) fn begin_stopping(&self) {
        {
            let mut gate = self
                .registration_readiness
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if gate.stopped {
                return;
            }
            gate.stopped = true;
            if let Some(startup) = &gate.startup {
                startup.set_ready(false);
            }
            for contributor in gate.contributors.values() {
                contributor.set_ready(false);
            }
            self.startup.send_replace(false);
        }

        if let Some(owner) = self
            .directory
            .get()
            .and_then(|directory| directory.owner.upgrade())
        {
            owner.revoke_registrations();
        }
        let retired = {
            let mut endpoints = self
                .endpoints
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            endpoints.sealed = true;
            endpoints.listeners.clear();
            std::mem::take(&mut endpoints.eligibility)
        };
        let probes = std::mem::take(
            &mut *self
                .qualification
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        );
        // 同一资格可被多个注册引用。先移出两个目录，再逐项归还，最后一份引用才会运行用户析构。
        let failures: Vec<_> = retired
            .into_values()
            .chain(probes.into_values())
            .filter_map(|eligibility| {
                crate::future::StartupCleanup::new(
                    eligibility,
                    ComponentId::Discovery,
                    ApplicationPhase::Stopping,
                    "releasing discovery eligibility",
                )
                .release()
            })
            .collect();
        if !failures.is_empty() {
            self.registration_readiness
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .release_failures
                .extend(failures);
        }
    }

    /// 仅首次收集返回撤权时的释放错误，重复停机或 Runner 取消不会重复报告。
    pub(crate) fn take_release_failures(&self) -> Vec<ApplicationError> {
        std::mem::take(
            &mut self
                .registration_readiness
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .release_failures,
        )
    }

    /// 业务作用：登记自定义入站端点，确保最终注册地址有本地资格来源。
    ///
    /// 参数说明：
    /// - `name`：最多 64 字节的唯一引用，仅含 ASCII 字母、数字、下划线或连字符，不能使用内置名称。
    /// - `endpoint`：该入口的监听地址和非零端口，供注册计划解析；此处不绑定端口或验证地址可达性。
    /// - `eligibility`：同一入口的本地接流资格，供后续注册监督判断是否可以发布实例。
    ///
    /// 返回：发现目录已安装且尚未封存、名称及端口符合约束时同步登记两项；否则不修改目录。
    /// 登记成功不等于远端注册成功，也不会直接开放监听器。
    pub(crate) fn endpoint(
        &self,
        application: &Application,
        name: &str,
        endpoint: ListenerEndpoint,
        eligibility: Eligibility,
    ) -> ApplicationResult<()> {
        // 守卫早于锁创建，登记被拒后先解锁再释放尚未移交的资格。
        let mut pending = crate::future::StartupCleanup::new(
            eligibility,
            ComponentId::Discovery,
            ApplicationPhase::UserHook,
            "releasing rejected discovery eligibility",
        );
        let mut endpoints = self
            .endpoints
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if application.state() != ApplicationState::Starting
            || self.directory.get().is_none()
            || endpoints.sealed
            || name.is_empty()
            || name.len() > 64
            || !name
                .bytes()
                .all(|ch| ch.is_ascii_alphanumeric() || b"_-".contains(&ch))
            || matches!(name, "web" | "grpc" | "saga-recovery")
            || endpoints.listeners.contains_key(name)
            || endpoint.port == 0
        {
            return Err(error(
                ApplicationPhase::UserHook,
                "discovery endpoint is invalid, duplicated or sealed",
            ));
        }
        endpoints.listeners.insert(name.into(), endpoint);
        endpoints.eligibility.insert(name.into(), pending.take());
        Ok(())
    }

    /// 业务作用：为独立资格探针读取注册目标绑定的本地事实。
    ///
    /// 参数说明：
    /// - `registration`：`registration` 是已经冻结的目标名称。
    ///
    /// 返回：目标存在且本地业务可接流才返回 true，不读取远端注册状态。
    #[cfg(feature = "web")]
    pub(crate) fn qualified(&self, registration: &str) -> bool {
        let eligibility = self
            .qualification
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(registration)
            .cloned();
        eligibility.is_some_and(|eligibility| eligibility.is_ready())
    }
}

mod metrics;

pub(crate) struct DiscoveryComponent {
    /// 本次应用装配的发现 owner，清理动作另持有关闭责任。
    owner: Option<Arc<DiscoveryOwner>>,
    /// Start 读取并准备、Ready 消费以冻结注册计划的配置。
    config: Option<DiscoveryConfig>,
    /// 必需注册完成启动确认前阻止整体就绪的贡献项。
    startup: Option<ReadinessContributor>,
    /// 各注册目标的就绪贡献项，影响范围由 readiness_critical 决定。
    contributors: BTreeMap<String, ReadinessContributor>,
}

impl DiscoveryComponent {
    /// 业务作用：建立尚未连接的中性装配组件。
    ///
    /// 参数说明：无。
    ///
    /// 返回：连接、注册和关闭权均在生命周期阶段内取得。
    pub(crate) fn new() -> Self {
        Self {
            owner: None,
            config: None,
            startup: None,
            contributors: BTreeMap::new(),
        }
    }
}

impl ApplicationComponent for DiscoveryComponent {
    /// 业务作用：标识中性服务发现组件。
    ///
    /// 参数说明：无。
    ///
    /// 返回：固定组件身份。
    fn id(&self) -> ComponentId {
        ComponentId::Discovery
    }

    /// 业务作用：先登记资源清理权，再在共享启动期限内准备出站发现连接。
    ///
    /// 参数说明：
    /// - `context`：`context` 提供最终配置、启动预算和反向清理栈。
    ///
    /// 返回：所有启动必需连接准备完成；不发布入站实例。
    fn start<'a>(&'a mut self, context: &'a mut StartContext<'_>) -> ApplicationFuture<'a> {
        Box::pin(async move {
            let config = read_config(context.application().config().value())?;
            #[cfg(not(feature = "rest"))]
            if config
                .connections
                .values()
                .any(|connection| connection.rest.is_some())
            {
                return Err(error(
                    ApplicationPhase::Start,
                    "REST policy requires REST feature",
                ));
            }
            let owner = Arc::new(config.build().await.map_err(|_| {
                error(
                    ApplicationPhase::Start,
                    "cannot build discovery connections",
                )
            })?);
            let state = context.application().discovery_runtime();
            #[cfg(feature = "rest")]
            let rest = Arc::new(Mutex::new(BTreeMap::new()));
            #[cfg(feature = "rest")]
            let global = Arc::new(Mutex::new(None));
            context.activate(Box::new(RuntimeShutdown {
                state: Arc::downgrade(&state),
                owner: owner.clone(),
                shutdown_deadline: state.shutdown_deadline.clone(),
                #[cfg(feature = "rest")]
                rest: rest.clone(),
                #[cfg(feature = "rest")]
                global: global.clone(),
            }));
            state
                .directory
                .set(DiscoveryDirectory {
                    owner: Arc::downgrade(&owner),
                    #[cfg(feature = "grpc-discovery")]
                    grpc_aliases: Arc::new(
                        config
                            .connections
                            .iter()
                            .map(|(name, connection)| {
                                (
                                    name.clone(),
                                    connection.service_aliases().map(str::to_owned).collect(),
                                )
                            })
                            .collect(),
                    ),
                    #[cfg(feature = "grpc-discovery")]
                    grpc_default: config
                        .default_connection
                        .as_deref()
                        .or_else(|| {
                            config
                                .connections
                                .contains_key("primary")
                                .then_some("primary")
                        })
                        .map(Arc::from),
                    #[cfg(feature = "rest")]
                    rest: rest.clone(),
                })
                .map_err(|_| {
                    error(
                        ApplicationPhase::Start,
                        "discovery owner was already installed",
                    )
                })?;
            if config.enabled {
                // 每个固定标签组合都预留 series，运行期间的服务输入不能扩大指标目录。
                context
                    .application()
                    .metrics_hub()
                    .register_legacy_source_reserved(
                        Arc::new(metrics::DiscoveryMetrics(owner.observer())),
                        6 + config.connections.len() * 7 + config.registrations.len() * 4,
                    )
                    .map_err(|_| {
                        error(
                            ApplicationPhase::Start,
                            "discovery metric capacity is unavailable",
                        )
                    })?;
                self.startup = Some(context.application().register_readiness(
                    ComponentId::Discovery,
                    "discovery:startup",
                    ReadinessPolicy::critical_immediate(),
                )?);
                state.startup.send_replace(false);
                for (name, registration) in &config.registrations {
                    let mut policy = ReadinessPolicy::critical_immediate();
                    policy.affects_ready = registration.readiness_critical;
                    let contributor = context.application().register_readiness(
                        ComponentId::Discovery,
                        format!("discovery:registration:{name}"),
                        policy,
                    )?;
                    self.contributors.insert(name.clone(), contributor);
                }
                {
                    let mut gate = state
                        .registration_readiness
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    gate.startup = self.startup.clone();
                    gate.contributors.clone_from(&self.contributors);
                }
                #[cfg(feature = "rest")]
                for name in config.connections.keys() {
                    let handle = owner.client(Some(name)).map_err(|_| {
                        error(ApplicationPhase::Start, "unknown discovery connection")
                    })?;
                    let client = rest_discovery::RestDiscoveryClient::try_new(
                        Arc::new(handle),
                        rest_options(config.connections[name].rest.as_ref()),
                    )
                    .map_err(|_| {
                        error(
                            ApplicationPhase::Start,
                            "cannot construct REST discovery client",
                        )
                    })?;
                    rest.lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .insert(name.clone(), Arc::new(client));
                }
            }
            self.owner = Some(owner.clone());
            self.config = Some(config);
            owner.prepare(tokio::time::Instant::from_std(context.deadline())).await
                .map_err(|_| error(ApplicationPhase::Start, "required discovery connections did not prepare before the startup deadline"))?;
            #[cfg(feature = "rest")]
            {
                let default = owner.client(None).ok();
                // 有具名连接但没有 primary 时只开放显式选择，不能伪造外部默认项绕过缺省选择错误。
                if default.is_none()
                    && !self
                        .config
                        .as_ref()
                        .expect("discovery config is installed")
                        .connections
                        .is_empty()
                {
                    return Ok(());
                }
                let client = if let Some(handle) = &default {
                    rest.lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .get(handle.name())
                        .cloned()
                        .ok_or_else(|| {
                            error(ApplicationPhase::Start, "default REST client is absent")
                        })?
                } else {
                    let client = Arc::new(
                        rest_discovery::RestDiscoveryClient::try_external_only(Default::default())
                            .map_err(|_| {
                                error(
                                    ApplicationPhase::Start,
                                    "external REST client could not be constructed",
                                )
                            })?,
                    );
                    rest.lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .insert(String::new(), client.clone());
                    client
                };
                let runtime = Arc::new(rest_discovery::RemoteRuntime::new(
                    client,
                    default.map(|handle| Arc::new(handle) as Arc<dyn nadisc::DiscoveryClient>),
                ));
                // 默认门面只有一个明确 owner；已有槽位不能被具名连接的安装顺序覆盖。
                rest_discovery::RestDiscovery::install_runtime(runtime.clone()).map_err(|_| {
                    error(
                        ApplicationPhase::Start,
                        "default REST runtime is already owned",
                    )
                })?;
                *global
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(runtime);
            }
            Ok(())
        })
    }

    /// 业务作用：以已绑定 listener 和独立本地资格冻结所有计划，外部注册等待统一放行。
    ///
    /// 参数说明：
    /// - `context`：`context` 提供实际监听地址和原启动截止点。
    ///
    /// 返回：计划和摘流所有权一次性登记；任一非法计划阻止所有注册。
    fn ready<'a>(&'a mut self, context: &'a mut ReadyContext<'_>) -> ApplicationFuture<'a> {
        Box::pin(async move {
            let owner = self.owner.clone().ok_or_else(|| {
                error(ApplicationPhase::Ready, "discovery owner was not prepared")
            })?;
            let config = self.config.take().ok_or_else(|| {
                error(
                    ApplicationPhase::Ready,
                    "discovery configuration is unavailable",
                )
            })?;
            let application = context.application().clone();
            let runtime = application.discovery_runtime();
            #[cfg(any(
                feature = "web",
                feature = "grpc",
                feature = "saga",
                feature = "saga-pgsql"
            ))]
            let startup_eligibility = {
                let app = application.downgrade();
                let readiness = application.local_discovery_readiness();
                StartupEligibility::new(move |scope, confirm| {
                    if let Some(app) = app.upgrade() {
                        confirm_local_discovery_startup(&app, &readiness, scope, confirm);
                    }
                })
            };
            let mut endpoints = runtime
                .endpoints
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            #[cfg(feature = "web")]
            if let Some(address) = application.web_addr() {
                endpoints.listeners.insert(
                    "web".into(),
                    ListenerEndpoint {
                        ip: address.ip().to_string(),
                        port: address.port(),
                    },
                );
                let app = application.downgrade();
                endpoints.eligibility.insert(
                    "web".into(),
                    startup_eligibility.bind(WEB_STARTUP, move || {
                        app.upgrade().is_some_and(|app| local_ready(&app))
                    }),
                );
            }
            #[cfg(feature = "grpc")]
            if let Some(endpoint) = application.grpc_runtime().endpoint_registration() {
                endpoints.listeners.insert(
                    "grpc".into(),
                    ListenerEndpoint {
                        ip: endpoint.authority.unwrap_or_default(),
                        port: endpoint.port,
                    },
                );
                let app = application.downgrade();
                endpoints.eligibility.insert(
                    "grpc".into(),
                    startup_eligibility.bind(GRPC_STARTUP, move || {
                        app.upgrade().is_some_and(|app| {
                            local_ready(&app)
                                && app.grpc_runtime().observer().is_ok_and(|observer| {
                                    matches!(observer.state(), nagrpc::GrpcServerState::Running)
                                })
                        })
                    }),
                );
            }
            #[cfg(any(feature = "saga", feature = "saga-pgsql"))]
            if config.registrations.values().any(|registration| {
                registration.eligibility_ref.as_deref() == Some("saga-recovery")
            }) {
                let app = application.downgrade();
                // 恢复入口不等待待续租的业务目录，但全局停机与 Saga 生命周期仍同步撤销资格。
                endpoints.eligibility.insert(
                    "saga-recovery".into(),
                    startup_eligibility.bind(SAGA_RECOVERY_STARTUP, move || {
                        app.upgrade().is_some_and(|app| {
                            app.state() == ApplicationState::Ready
                                && app.saga_runtime().ensure_running().is_ok()
                        })
                    }),
                );
            }
            // 先封存再解析，避免后续登记改变已经验证的地址与资格；解析失败由启动失败流程清理。
            endpoints.sealed = true;
            let mut plans = config
                .resolve(&endpoints.listeners, &endpoints.eligibility)
                .map_err(|_| {
                    error(
                        ApplicationPhase::Ready,
                        "discovery registration endpoint or eligibility reference is invalid",
                    )
                })?;
            #[cfg(feature = "grpc")]
            let implicit_grpc_listener =
                endpoints.listeners.len() == 1 && endpoints.listeners.contains_key("grpc");
            drop(endpoints);
            #[cfg(any(feature = "saga", feature = "saga-pgsql"))]
            let mut saga_projections = BTreeMap::new();
            for plan in &mut plans {
                if plan.plan.instance.metadata.keys().any(|key| {
                    key.starts_with("nasa.grpc.")
                        || key.starts_with("nasa.saga.")
                        || key.starts_with("nasa.discovery.")
                }) {
                    return Err(error(
                        ApplicationPhase::Ready,
                        "framework registration metadata is reserved",
                    ));
                }
                // 协议投影必须归属于计划选中的 listener；自定义端点不能继承另一入口的 TLS 与协议声明。
                #[cfg(feature = "grpc")]
                if config.registrations[&plan.plan.id].listener_ref.as_deref() == Some("grpc")
                    || (config.registrations[&plan.plan.id].listener_ref.is_none()
                        && implicit_grpc_listener)
                {
                    let endpoint = application
                        .grpc_runtime()
                        .endpoint_registration()
                        .ok_or_else(|| {
                            error(ApplicationPhase::Ready, "gRPC listener is unavailable")
                        })?;
                    plan.plan.instance.metadata.extend([
                        ("nasa.grpc.protocol".into(), "grpc".into()),
                        ("nasa.grpc.port".into(), plan.plan.instance.port.to_string()),
                        ("nasa.grpc.tls_mode".into(), endpoint.tls_mode.into()),
                        ("nasa.grpc.authority".into(), plan.plan.instance.ip.clone()),
                    ]);
                }
                #[cfg(any(feature = "saga", feature = "saga-pgsql"))]
                for (key, value) in crate::saga::discovery_registration_metadata(
                    &application,
                    &plan.plan.instance.ip,
                    plan.plan.instance.port,
                    Some(
                        if plan
                            .plan
                            .instance
                            .metadata
                            .contains_key("nasa.grpc.protocol")
                        {
                            "grpc"
                        } else {
                            "http"
                        },
                    ),
                )? {
                    plan.plan.instance.metadata.insert(key, value);
                }
                #[cfg(any(feature = "saga", feature = "saga-pgsql"))]
                if plan
                    .plan
                    .instance
                    .metadata
                    .contains_key("nasa.saga.incarnation")
                {
                    let key = owner
                        .service_key(&plan.connection_ref, &plan.plan.service)
                        .map_err(|_| {
                            error(
                                ApplicationPhase::Ready,
                                "Saga registration service scope is unavailable",
                            )
                        })?;
                    let projection: BTreeMap<_, _> = plan
                        .plan
                        .instance
                        .metadata
                        .iter()
                        .filter(|(key, _)| key.starts_with("nasa.saga."))
                        .map(|(key, value)| (key.clone(), value.clone()))
                        .collect();
                    // 同一 incarnation 在同一查询集合不能出现不同 origin；不同环境可各自映射可达端点。
                    if saga_projections
                        .insert(key, projection.clone())
                        .is_some_and(|previous| previous != projection)
                    {
                        return Err(error(
                            ApplicationPhase::Ready,
                            "Saga registration projections conflict in the same service scope",
                        ));
                    }
                }
                runtime
                    .qualification
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .insert(plan.plan.id.clone(), plan.eligibility.clone());
            }
            owner.freeze_registrations(plans).map_err(|source| {
                ApplicationError::with_source(
                    ComponentId::Discovery,
                    ApplicationPhase::Ready,
                    "discovery registration plans failed preflight",
                    source,
                )
            })?;
            let cancel = tokio_util::sync::CancellationToken::new();
            context.activate(Box::new(RegistrationShutdown {
                owner: owner.clone(),
                cancel: cancel.clone(),
                shutdown_deadline: runtime.shutdown_deadline.clone(),
            }));
            let deadline = tokio::time::Instant::from_std(context.deadline());
            if context.stages_critical_tasks() {
                context.stage_critical_task("discovery-supervision", Box::pin(async move {
                let mut phase = application.subscribe_state();
                while application.state() == ApplicationState::Starting {
                    phase.changed().await.map_err(|_| {
                        error(ApplicationPhase::Ready, "application startup state closed")
                    })?;
                }
                if application.state() != ApplicationState::Ready {
                    cancel.cancelled().await;
                    return Ok(());
                }
                // listener 已放行，但普通就绪仍由启动确认贡献项阻断；沿用原期限等待远端确认。
                let published = owner.publish(deadline).await;
                {
                    let gate = runtime.registration_readiness.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                    if gate.stopped || application.state() != ApplicationState::Ready {
                        return Ok(());
                    }
                    published.map_err(|_| error(ApplicationPhase::Ready, "required discovery registrations were not confirmed before the startup deadline"))?;
                    if let Some(startup) = &gate.startup {
                        startup.set_ready(true);
                    }
                    runtime.startup.send_replace(true);
                }
                let mut changes = owner.changes();
                let cancellation = cancel;
                loop {
                    if matches!(
                        application.state(),
                        ApplicationState::Stopping
                            | ApplicationState::Stopped
                            | ApplicationState::Failed
                    ) {
                        cancellation.cancelled().await;
                        return Ok(());
                    }
                    if owner.phase() != OwnerPhase::Serving {
                        return Err(error(
                            ApplicationPhase::Running,
                            "discovery supervision is unavailable",
                        ));
                    }
                    let observations = owner.registration_observations();
                    {
                        let gate = runtime.registration_readiness.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                        if gate.stopped {
                            return Ok(());
                        }
                        for (status, evidence) in observations {
                            if let Some(contributor) = gate.contributors.get(&status.id) {
                                // 在贡献项写入时复验期限，避免用采样后已续期的旧本地截止点撤下同代证据。
                                if let Some(until) = status.valid_until.filter(|_| status.state == RegistrationState::Active) {
                                    contributor.observe_discovery_ready(until.into_std(), evidence);
                                } else {
                                    contributor.set_ready(false);
                                }
                            }
                        }
                    }
                    tokio::select! {
                        _ = cancellation.cancelled() => return Ok(()),
                        _ = changes.changed() => {},
                        _ = tokio::time::sleep(Duration::from_millis(100)) => {},
                    }
                }
            }))?;
            }
            Ok(())
        })
    }
}

struct RegistrationShutdown {
    /// 负责撤销注册许可及远端摘流的 owner，保留出站发现用于业务排空。
    owner: Arc<DiscoveryOwner>,
    /// 结束宿主注册监督任务的信号，不代替远端注销确认。
    cancel: tokio_util::sync::CancellationToken,
    shutdown_deadline: Arc<OnceLock<tokio::time::Instant>>,
}
impl ShutdownAction for RegistrationShutdown {
    /// 业务作用：提供固定的注册摘流动作名称。
    ///
    /// 参数说明：无。
    ///
    /// 返回：不含实例地址的标识。
    fn label(&self) -> &'static str {
        "discovery-registration"
    }
    /// 业务作用：先撤销注册许可并摘流，出站发现保留供业务排空。
    ///
    /// 参数说明：
    /// - `context`：`context` 是全局停机预算。
    ///
    /// 返回：所有目标明确移除才成功，残留或未知结果进入停机摘要。
    fn shutdown<'a>(&'a mut self, context: &'a ShutdownContext) -> ApplicationFuture<'a> {
        self.cancel.cancel();
        let ticket = self
            .owner
            .begin_quiesce(tokio::time::Instant::from_std(context.deadline()));
        Box::pin(async move {
            let statuses = ticket
                .wait()
                .await
                .map_err(|_| error(ApplicationPhase::Stopping, "discovery withdrawal failed"))?;
            if statuses
                .iter()
                .any(|status| status.state != RegistrationState::Removed)
            {
                return Err(error(
                    ApplicationPhase::Stopping,
                    "discovery registrations may remain at a provider",
                ));
            }
            Ok(())
        })
    }
}

struct RuntimeShutdown {
    state: Weak<RuntimeState>,
    /// 业务排空后关闭发现连接与残留注册的 owner。
    owner: Arc<DiscoveryOwner>,
    shutdown_deadline: Arc<OnceLock<tokio::time::Instant>>,
    /// 同步关闭准入后按共享截止点等待的 REST 客户端集合。
    #[cfg(feature = "rest")]
    rest: Arc<Mutex<BTreeMap<String, Arc<rest_discovery::RestDiscoveryClient>>>>,
    /// 本次安装的默认门面实例，清理时按实例身份匹配，避免关闭其他 owner 的门面。
    #[cfg(feature = "rest")]
    global: Arc<Mutex<Option<Arc<rest_discovery::RemoteRuntime>>>>,
}
impl ShutdownAction for RuntimeShutdown {
    /// 业务作用：提供固定的出站资源清理动作名称。
    ///
    /// 参数说明：无。
    ///
    /// 返回：不含配置的标识。
    fn label(&self) -> &'static str {
        "discovery-runtime"
    }
    /// 业务作用：业务排空后关闭全部出站发送和共享观察，并等待有限清理。
    ///
    /// 参数说明：
    /// - `context`：`context` 延续摘流阶段的同一停机截止点。
    ///
    /// 返回：注销和 provider 均关闭才成功，超时与残留保留为错误。
    fn shutdown<'a>(&'a mut self, context: &'a ShutdownContext) -> ApplicationFuture<'a> {
        let deadline = tokio::time::Instant::from_std(context.deadline());
        let ticket = self.owner.begin_close(deadline);
        Box::pin(async move {
            #[cfg(feature = "rest")]
            let mut rest_failed = false;
            #[cfg(feature = "rest")]
            {
                if let Some(runtime) = self
                    .global
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .take()
                {
                    rest_discovery::RestDiscovery::shutdown_if_current(&runtime);
                }
                let clients: Vec<_> = self
                    .rest
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .values()
                    .cloned()
                    .collect();
                for client in &clients {
                    client.shutdown_background();
                }
                for client in clients {
                    rest_failed |= client.shutdown(deadline).await.is_err();
                }
            }
            let report = ticket.wait().await.map_err(|_| {
                error(
                    ApplicationPhase::Stopping,
                    "discovery resource close failed",
                )
            })?;
            #[cfg(feature = "rest")]
            if rest_failed {
                return Err(error(
                    ApplicationPhase::Stopping,
                    "REST response tasks did not finish before discovery shutdown",
                ));
            }
            if report.deadline_elapsed
                || !report.provider_errors.is_empty()
                || report
                    .registrations
                    .iter()
                    .any(|status| status.state != RegistrationState::Removed)
            {
                return Err(error(
                    ApplicationPhase::Stopping,
                    "discovery close has residual or incomplete resources",
                ));
            }
            Ok(())
        })
    }
}

fn drop_deadline(recorded: &OnceLock<tokio::time::Instant>) -> tokio::time::Instant {
    *recorded.get_or_init(|| tokio::time::Instant::now() + Duration::from_secs(3))
}

impl Drop for RegistrationShutdown {
    /// 业务作用：宿主提前释放清理动作时同步关闭注册监督许可。
    ///
    /// 参数说明：无。
    ///
    /// 返回：触发有限摘流；已存在的停机期限不会延长。
    fn drop(&mut self) {
        self.cancel.cancel();
        self.owner
            .begin_quiesce(drop_deadline(&self.shutdown_deadline));
    }
}

impl Drop for RuntimeShutdown {
    /// 业务作用：宿主被丢弃时清除本次安装的默认槽位，并关闭受管出站资源。
    ///
    /// 参数说明：无。
    ///
    /// 返回：旧 action 不会关闭另一个 owner 的默认门面，清理任务由 owner 保留。
    fn drop(&mut self) {
        if let Some(state) = self.state.upgrade() {
            state.begin_stopping();
        }
        #[cfg(feature = "rest")]
        {
            if let Some(runtime) = self
                .global
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take()
            {
                rest_discovery::RestDiscovery::shutdown_if_current(&runtime);
            }
            for client in self
                .rest
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .values()
            {
                client.shutdown_background();
            }
        }
        self.owner
            .begin_close(drop_deadline(&self.shutdown_deadline));
    }
}

/// 业务作用：在应用、关键业务依赖及必需协议入口的资格边界内确认发现启动。
///
/// 参数说明：
/// - `application`：持有本轮启动的宿主和协议状态。
/// - `readiness`：启动前已封存的本地关键业务贡献项。
/// - `scope`：已冻结计划选中的必需内置入口。
/// - `confirm`：宿主证据同时有效时同步提交 owner 状态的动作。
///
/// 返回：全部所需资格仍成立时交付最早业务证据期限；缺少任一资格时不提交。
#[cfg(any(
    feature = "web",
    feature = "grpc",
    feature = "saga",
    feature = "saga-pgsql"
))]
fn confirm_local_discovery_startup(
    application: &Application,
    readiness: &crate::readiness::LocalDiscoveryReadiness,
    scope: u8,
    confirm: &mut dyn FnMut(Option<tokio::time::Instant>),
) {
    // 固定按应用、业务依赖、gRPC、Saga 的顺序取得证据，只对实际参与启动的入口持锁。
    application.with_discovery_startup(|| {
        let confirm_endpoints = move |until: Option<std::time::Instant>| {
            let confirm_recovery = move || {
                let confirm = confirm;
                let mut commit = || confirm(until.map(tokio::time::Instant::from_std));
                #[cfg(any(feature = "saga", feature = "saga-pgsql"))]
                if scope & SAGA_RECOVERY_STARTUP != 0 {
                    application.saga_runtime().with_discovery_running(commit);
                    return;
                }
                commit();
            };
            #[cfg(feature = "grpc")]
            if scope & GRPC_STARTUP != 0 {
                if let Ok(listener) = application.grpc_runtime().observer() {
                    listener.with_discovery_running(confirm_recovery);
                }
                return;
            }
            confirm_recovery();
        };
        if scope & (WEB_STARTUP | GRPC_STARTUP) != 0 {
            readiness.with_ready(confirm_endpoints);
        } else {
            confirm_endpoints(None);
        }
    });
}

/// 业务作用：判断普通 listener 的本地业务资格，排除远端注册结果以避免健康检查循环。
///
/// 参数说明：
/// - `application`：`application` 提供本地生命周期和已登记业务依赖。
///
/// 返回：应用处于 Ready 且所有影响就绪的非 discovery 依赖为 Ready 或 Degraded 时为 true。
/// 本地资格不等待远端注册确认；它是当前快照判断，不能作为后续调用持续有效的授权。
#[cfg(any(feature = "web", feature = "grpc"))]
fn local_ready(application: &Application) -> bool {
    application.state() == ApplicationState::Ready
        && application
            .readiness_snapshot()
            .entries
            .iter()
            .filter(|entry| entry.component.as_ref() != "discovery" && entry.affects_ready)
            .all(|entry| {
                matches!(
                    entry.state,
                    DependencyState::Ready | DependencyState::Degraded
                )
            })
}

/// 业务作用：在候选配置发布前校验中性发现配置和引用。
///
/// 参数说明：
/// - `tree`：`tree` 是最终配置树。
/// - `phase`：`phase` 是当前校验阶段。
///
/// 返回：配置有效时成功；不产生网络副作用。
pub(crate) fn validate_section(
    tree: &serde_json::Value,
    phase: ApplicationPhase,
) -> ApplicationResult<()> {
    read_config(tree)
        .map_err(|_| error(phase, "invalid discovery configuration"))?
        .validate()
        .map_err(|_| error(phase, "invalid discovery configuration"))
}

/// 业务作用：从完整配置中读取发现投影，不把敏感值带入错误链。
///
/// 参数说明：
/// - `tree`：`tree` 已完成占位符与导入处理。
///
/// 返回：缺省时禁用，未知字段或非法结构返回稳定错误。
pub(crate) fn read_config(tree: &serde_json::Value) -> ApplicationResult<DiscoveryConfig> {
    tree.get("discovery").map_or_else(
        || Ok(DiscoveryConfig::default()),
        |value| {
            serde_json::from_value(value.clone())
                .map_err(|_| error(ApplicationPhase::Start, "invalid discovery configuration"))
        },
    )
}

/// 业务作用：创建不携带 provider 内容的生命周期错误。
///
/// 参数说明：
/// - `phase`：`phase` 是失败阶段。
/// - `message`：`message` 是静态安全说明。
///
/// 返回：归属于中性发现组件的错误。
fn error(phase: ApplicationPhase, message: &'static str) -> ApplicationError {
    ApplicationError::new(ComponentId::Discovery, phase, message)
}

/// 业务作用：仅在显式启用时为 HTTP listener 保留本地资格探针。
///
/// 参数说明：
/// - `application`：`application` 提供启动阶段冻结配置。
///
/// 返回：禁用 discovery 或未声明探针时为 false。
#[cfg(feature = "web")]
pub(crate) fn probe_enabled(application: &Application) -> bool {
    read_config(application.config().value())
        .is_ok_and(|config| config.enabled && config.eligibility_probe)
}

/// 业务作用：将当前连接的 HTTP 策略投影到独立客户端，发现缓存与资格继续由共同 owner 裁决。
///
/// 参数说明：
/// - `policy`：`policy` 已由公共配置校验。
///
/// 返回：没有全量服务扫描或额外发现缓存宽限的调用选项。
#[cfg(feature = "rest")]
fn rest_options(
    policy: Option<&nadisc_runtime::assembly::RestPolicy>,
) -> rest_discovery::RestDiscoveryOptions {
    use rest_discovery::{InstanceScheme, LbStrategy, RestDiscoveryOptions};
    let policy = policy.cloned().unwrap_or_default();
    let mut options = RestDiscoveryOptions::default();
    options.http.timeout = Duration::from_millis(policy.request_timeout_ms);
    options.http.connect_timeout = Duration::from_millis(policy.connect_timeout_ms);
    options.lb_strategy = if policy.lb_strategy == "weighted" {
        LbStrategy::Weighted
    } else {
        LbStrategy::RoundRobin
    };
    options.default_instance_scheme = if policy.instance_scheme == "https" {
        InstanceScheme::Https
    } else {
        InstanceScheme::Http
    };
    options.retry.retry_get_head_on_transport_error = policy.retry_get_head_on_transport_error;
    options.retry.retry_get_head_on_retryable_status = policy.retry_get_head_on_retryable_status;
    options.retry.max_attempts = policy.max_attempts;
    options
}
