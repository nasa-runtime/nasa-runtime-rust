//! 受管多数据源 Kafka 的命名装配、业务权限、Ready 与两段停机。
//!
//! 单源和多源配置归一为同一目录；显式来源不存在时拒绝，不回退到其它集群。
//! 业务句柄不交出原生 owner 或整源关闭权，Admin 默认只读；关闭准入不撤销已接受的实际责任。
//! 事务、有限回放和转发沿用 nafka 的身份与持久合同，额外服从 Application 状态与共同停止期限。

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex, OnceLock, RwLock, Weak},
    time::{Duration, Instant},
};

use futures::{stream::FuturesUnordered, StreamExt};
use serde::Deserialize;
use serde_json::Value;

use crate::{
    application::KafkaCustomization, capabilities::KafkaClientCapability, future::StartupCleanup,
    Application, ApplicationComponent, ApplicationError, ApplicationFuture, ApplicationPhase,
    ApplicationResult, ApplicationState, ComponentId, PrepareContext, ReadyContext, ShutdownAction,
    ShutdownContext, StartContext,
};

/// Kafka 启动门禁相对 Application 全局 deadline 预留的固定诊断余量。
///
/// 余量只用于让带 client/group/topic 的组件错误先于 Runner 通用超时完成，不会扩大全局预算。
const STARTUP_DIAGNOSTIC_RESERVE: Duration = Duration::from_millis(50);
/// 受管 Kafka client 数量上限，防止配置在启动期无界放大 native 资源。
const MAX_MANAGED_KAFKA_CLIENTS: usize = 64;
/// Kafka client name 长度上限，与其它受管 qualifier 共用有界诊断语义。
const MAX_KAFKA_CLIENT_NAME_BYTES: usize = 128;

/// 受管 client 是否启动 consumer registry。
#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum ConsumerMode {
    /// 自动属性项与 UserHook 定制共同组成一次性 registry。
    #[default]
    Collected,
    /// 不启动普通 consumer registry，Ready 使用 metadata 探测；事务和有限任务仍须业务显式创建并观察各自状态。
    Disabled,
}

/// 单个 consumer group 的动态就绪规则。
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum ReadyRule {
    /// 完成真实 join 即可就绪，允许竞争组健康 standby 暂时没有分区。
    #[default]
    Joined,
    /// 当前 assignment 至少包含给定数量的分区。
    Assigned {
        /// 最小分区数，必须大于零。
        min_partitions: usize,
    },
    /// 当前 assignment 必须覆盖全部指定 topic。
    AssignedTopics {
        /// 非空、无空值且不重复的必需 topic 集合。
        topics: Vec<String>,
    },
    /// 当前 assignment 必须拥有全部具体分区，不以同 topic 的其它分区代替。
    AssignedPartitions {
        /// 非空、无重复的具体分区坐标。
        partitions: Vec<ReadyPartition>,
    },
}

/// 受管配置的分区坐标，配置解析拒绝多余字段。
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ReadyPartition {
    /// 必须分配的 topic。
    topic: String,
    /// 必须分配的非负分区号。
    partition: i32,
}

impl ReadyRule {
    /// 业务作用：拒绝结构上非法的消费组就绪规则，避免无效条件进入启动等待。
    ///
    /// 参数说明：无。
    ///
    /// 返回：参数满足当前规则的本地约束时成功；零分区下限、空或重复 topic、非法分区坐标返回固定原因。
    /// 不查询 broker，也不证明订阅范围和当前分区数量能满足该规则。
    fn validate(&self) -> Result<(), &'static str> {
        match self {
            Self::Joined => Ok(()),
            Self::Assigned {
                min_partitions: 0,
            } => Err("assigned readiness requires min_partitions greater than zero"),
            Self::Assigned {
                ..
            } => Ok(()),
            Self::AssignedTopics {
                topics,
            } => {
                let mut unique = BTreeSet::new();
                if topics.is_empty()
                    || topics.iter().any(|topic| topic.trim().is_empty())
                    || topics.iter().any(|topic| !unique.insert(topic))
                {
                    Err("assigned_topics readiness requires non-empty unique topics")
                } else {
                    Ok(())
                }
            }
            Self::AssignedPartitions {
                ..
            } => self.requirement().validate().map_err(|_| {
                "assigned_partitions readiness requires non-empty unique valid coordinates"
            }),
        }
    }

    /// 业务作用：投影为 nafka 启动期 broker Ready 要求。
    ///
    /// 参数说明：无。
    ///
    /// 返回：复制 topic 或分区集合形成拥有型规则，供底层启动等待与运行期健康检查复用；不执行校验或 broker I/O。
    fn requirement(&self) -> nafka::ReadyRequirement {
        match self {
            Self::Joined => nafka::ReadyRequirement::Joined,
            Self::Assigned {
                min_partitions,
            } => nafka::ReadyRequirement::Assigned {
                min_partitions: *min_partitions,
            },
            Self::AssignedTopics {
                topics,
            } => nafka::ReadyRequirement::AssignedTopics(topics.clone()),
            Self::AssignedPartitions {
                partitions,
            } => nafka::ReadyRequirement::AssignedPartitions(
                partitions
                    .iter()
                    .map(|tp| nafka::Tp::new(tp.topic.clone(), tp.partition))
                    .collect(),
            ),
        }
    }

    /// 业务作用：用数据面的统一门禁判断该消费组当前是否满足受管 Ready 规则。
    ///
    /// 参数说明：
    ///
    /// - `health`：同一实际组的最新脱敏健康快照。
    ///
    /// 返回：仅 Running 且分配事实满足规则时为 true；重试、保护和 rebalance 不因仍保留旧分配而被判为就绪。
    fn is_satisfied(&self, health: &nafka::GroupHealth) -> bool {
        // 容器不能独立放宽数据面门禁，否则本地仍有分配时会把重试或保护误报为可服务。
        self.requirement().satisfied_by(health)
    }
}

/// 一个 client 的 consumer 与 producer-only Ready 规则。
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct KafkaReadinessOptions {
    /// 未被 group map 覆盖时使用的规则。
    default: ReadyRule,
    /// resolved group id 到专属规则的稳定映射。
    groups: BTreeMap<String, ReadyRule>,
    /// producer-only client 可选的指定 topic metadata 探测目标。
    producer_probe_topic: Option<String>,
}

/// napp 从 Kafka 配置中剥离的容器编排字段。
#[derive(Clone, Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct KafkaContainerOptions {
    /// 允许业务通过独立 administration 入口取得管理写能力；默认仅只读。
    admin_write: bool,
    /// 是否自动启动 consumer registry。
    consumers: ConsumerMode,
    /// 运行期 group 健康轮询周期，单位毫秒，合法范围 100..=10_000。
    monitor_interval_ms: u64,
    /// broker 启动门禁与动态健康规则。
    readiness: KafkaReadinessOptions,
}

impl Default for KafkaContainerOptions {
    /// 业务作用：返回 consumer 自动收集、500ms 健康轮询和 Joined Ready 的安全默认值。
    ///
    /// 参数说明：无。
    ///
    /// 返回：只影响 Application 编排、不改变 nafka 数据面默认值的配置。
    fn default() -> Self {
        Self {
            admin_write: false,
            consumers: ConsumerMode::Collected,
            monitor_interval_ms: 500,
            readiness: KafkaReadinessOptions::default(),
        }
    }
}

impl KafkaContainerOptions {
    /// 业务作用：校验容器专属字段及其交叉约束。
    ///
    /// 参数说明：无。
    ///
    /// 返回：全部字段合法且与 consumer mode 一致时返回 `Ok(())`。
    ///
    /// # 错误
    ///
    /// 监控周期越界、规则非法、group key 不满足实际消费组输入域或 producer probe 与 consumer 模式冲突时返回摘要。
    fn validate(&self) -> Result<(), &'static str> {
        if !(100..=10_000).contains(&self.monitor_interval_ms) {
            return Err("container.monitor_interval_ms must be within 100..=10000");
        }
        self.readiness.default.validate()?;
        for (group, rule) in &self.readiness.groups {
            // 就绪规则必须引用原始消费组身份；在创建 owner 前复用数据面合同，避免合法组被容器拒绝或非法别名进入监控。
            nafka::KafkaConfig::validate_group_id(group)
                .map_err(|_| "container.readiness.groups contains an invalid group id")?;
            rule.validate()?;
        }
        if let Some(topic) = self.readiness.producer_probe_topic.as_deref() {
            if topic.trim().is_empty() {
                return Err("container.readiness.producer_probe_topic cannot be empty");
            }
            if self.consumers != ConsumerMode::Disabled {
                return Err("producer_probe_topic requires consumers=disabled");
            }
        }
        if self.consumers == ConsumerMode::Disabled && !self.readiness.groups.is_empty() {
            return Err("consumers=disabled cannot declare group readiness overrides");
        }
        Ok(())
    }
}

/// 解析完成后供 Start 使用的单一 client 内部表征。
#[derive(Clone)]
struct KafkaClientConfig {
    /// 已剥离 container 且通过 nafka 校验的数据面配置。
    config: nafka::KafkaConfig,
    /// Application 专属编排选项。
    container: KafkaContainerOptions,
}

/// Start 已构造并由 KafkaComponent 独占推进的单个 client 计划。
struct KafkaClientPlan {
    /// consumer、monitor 与 producer probe 的编排选项。
    container: KafkaContainerOptions,
    /// 容器私有的原始运行时句柄。
    proxy: nafka::KafkaProxy,
    /// 业务只能经 KafkaHandle 访问的受控能力根。
    capability: Arc<KafkaClientCapability>,
    /// Ready 后冻结的 resolved group 与规则列表。
    groups: Vec<(String, ReadyRule)>,
}

/// 指标桥内部可变状态；业务私有 sink 只允许 UserHook 安装一次，Ready 后永久封口。
struct KafkaMetricsBridgeState {
    /// 业务经 `install` 追加的私有 sink;`None` 时指标仍恒进框架默认 sink(统一 hub),不丢弃。
    sink: Option<Arc<dyn nafka::MetricsSink>>,
    /// Ready 取走定制后为 true，阻止晚到安装被静默忽略。
    sealed: bool,
}

/// Start 与 UserHook 之间传递指标 sink 的 crate 私有时序桥。
pub(crate) struct KafkaMetricsBridge {
    /// 框架默认 sink:恒接收 nafka 上报并转发到进程级统一 `MetricHub`。
    ///
    /// 与业务 `install` 的可选 sink 是 fan-out 关系:业务无需再手工装 sink 也能让指标进 hub;
    /// 若业务另装私有 sink(如自有埋点系统),两者同时收到。
    default_sink: Arc<dyn nafka::MetricsSink>,
    /// 读多写一次的业务 sink 状态；回调只短暂持读锁并先克隆 Arc 再调用业务实现。
    state: RwLock<KafkaMetricsBridgeState>,
}

impl KafkaMetricsBridge {
    /// 业务作用：创建以 `default_sink` 为框架默认出口的桥。
    ///
    /// 参数说明：
    ///
    /// - `default_sink`:框架装配的统一 hub 适配器,恒接收 nafka 上报。
    ///
    /// 返回：新桥立即把指标转发到 `default_sink`;业务可再经 `install` 追加私有 sink。
    fn new(default_sink: Arc<dyn nafka::MetricsSink>) -> Self {
        Self {
            default_sink,
            state: RwLock::new(KafkaMetricsBridgeState {
                sink: None,
                sealed: false,
            }),
        }
    }

    /// 业务作用：尝试安装本 client 唯一的真实指标 sink。
    ///
    /// 参数说明：
    ///
    /// - `pending`：待移交的无阻塞业务指标出口，拒绝时由调用方在锁外释放。
    ///
    /// 返回：首次安装且尚未封口时返回 true；重复或晚到安装返回 false。
    pub(crate) fn install(
        &self,
        pending: &mut StartupCleanup<Arc<dyn nafka::MetricsSink>>,
    ) -> bool {
        let mut state = self
            .state
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        // 指标来源在启动封口后必须稳定，拒绝替换已有出口或迟到安装，避免运行期混用不同观察责任。
        if state.sealed || state.sink.is_some() {
            return false;
        }
        state.sink = Some(pending.take());
        true
    }

    /// 业务作用：永久关闭指标安装入口，保留已安装 sink 继续接收运行期指标。
    ///
    /// 参数说明：无。
    ///
    /// 返回：在写锁内永久标记 sealed；重复调用保持原状，不等待正在执行的指标回调，也不关闭既有出口。
    pub(crate) fn seal(&self) {
        self.state
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .sealed = true;
    }

    /// 业务作用：在最终关闭责任交还时撤下私有指标出口，解除应用对业务 sink 的持有。
    ///
    /// 参数说明：无。
    ///
    /// 返回：首次取回的业务出口；后续上报只向框架默认出口，已经克隆的引用仍供在途回调使用。
    fn detach_private_sink(&self) -> Option<Arc<dyn nafka::MetricsSink>> {
        let mut state = self
            .state
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        // 先封口再取走私有引用，调用方离开写锁后才能运行析构。
        state.sealed = true;
        state.sink.take()
    }

    /// 业务作用：克隆当前 sink，使业务回调不在 bridge 锁内执行。
    ///
    /// 参数说明：无。
    ///
    /// 返回：未安装私有出口时为 None，已安装时克隆 Arc；封口不影响读取，不包含框架默认出口。
    fn sink(&self) -> Option<Arc<dyn nafka::MetricsSink>> {
        self.state
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .sink
            .clone()
    }
}

impl nafka::MetricsSink for KafkaMetricsBridge {
    /// 业务作用：将 counter 先交给框架默认出口，再按需同步转发给业务私有出口。
    ///
    /// 参数说明：
    ///
    /// - `name`：nafka 固定指标名。
    /// - `delta`：本次单调增量。
    /// - `labels`：nafka 提供的低基数借用标签。
    ///
    /// 返回：完成两次顺序回调；未安装私有出口时仍发送默认出口，不做后台排队或异常隔离，出口必须快速且不 panic。
    fn counter(&self, name: &'static str, delta: u64, labels: nafka::MetricLabels<'_>) {
        self.default_sink.counter(name, delta, labels);
        if let Some(sink) = self.sink() {
            sink.counter(name, delta, labels);
        }
    }

    /// 业务作用：将 gauge 先交给框架默认出口，再同步交给可选的业务私有出口，保持观测来源一致。
    ///
    /// 参数说明：
    ///
    /// - `name`：nafka 固定指标名。
    /// - `value`：当前瞬时值。
    /// - `labels`：nafka 提供的低基数借用标签。
    ///
    /// 返回：已配置出口依次收到当前值；私有出口缺省不影响默认出口，回调失败不回滚已发送样本。
    /// 桥不隔离 panic 或阻塞，两个出口不是原子提交。
    fn gauge(&self, name: &'static str, value: i64, labels: nafka::MetricLabels<'_>) {
        self.default_sink.gauge(name, value, labels);
        if let Some(sink) = self.sink() {
            sink.gauge(name, value, labels);
        }
    }
}

pub(crate) type KafkaFactory = Box<
    dyn FnOnce(
            nafka::ConsumerRegistryBuilder,
            Arc<dyn Send + Sync>,
        ) -> nafka::Result<nafka::ConsumerRegistryBuilder>
        + Send,
>;

#[derive(Default)]
struct ConsumerConfiguration {
    transforms: Vec<StartupCleanup<KafkaCustomization>>,
    factories: Vec<StartupCleanup<KafkaFactory>>,
}

#[derive(Default)]
struct RouteControl {
    closed: bool,
    clients: BTreeMap<String, Weak<KafkaClientCapability>>,
}

/// ApplicationInner 持有的 Kafka client 发布与 UserHook 定制状态。
pub(crate) struct KafkaRuntimeState {
    /// Start 完整成功后一次性发布的有序 client 能力表。
    clients: OnceLock<BTreeMap<String, Arc<KafkaClientCapability>>>,
    /// UserHook 和受管 Saga 可依次追加，Kafka Ready 一次性取走并封口。
    customizations: Mutex<Option<BTreeMap<String, ConsumerConfiguration>>>,
    routes: Mutex<RouteControl>,
}

impl KafkaRuntimeState {
    /// 业务作用：创建尚未发布 client 且定制入口开放的运行时状态。
    ///
    /// 参数说明：无。
    ///
    /// 返回：空发布槽及开放的定制队列，不构造 Kafka 客户端或发起 broker I/O。
    pub(crate) fn new() -> Self {
        Self {
            clients: OnceLock::new(),
            customizations: Mutex::new(Some(BTreeMap::new())),
            routes: Mutex::new(RouteControl::default()),
        }
    }

    /// 业务作用：一次性发布完整有序 client 能力表。
    ///
    /// 参数说明：
    ///
    /// - `clients`：Start 已为每个条目激活 final shutdown action 的完整表。
    ///
    /// 返回：首次发布返回 `Ok(())`。
    ///
    /// # 错误
    ///
    /// 表为空或重复发布时返回 Kafka Start 错误。
    pub(crate) fn publish_clients(
        &self,
        clients: BTreeMap<String, Arc<KafkaClientCapability>>,
    ) -> ApplicationResult<()> {
        if clients.is_empty() {
            return Err(kafka_error(
                ApplicationPhase::Start,
                "kafka client table cannot be empty",
            ));
        }
        self.clients
            .set(clients)
            .map_err(|_| kafka_error(ApplicationPhase::Start, "kafka clients already published"))
    }

    /// 业务作用：按稳定名称克隆一个私有能力根。
    ///
    /// 参数说明：
    ///
    /// - `name`：单 client 的 client_name 或多 client map key。
    ///
    /// 返回：Start 已发布且名称存在时返回 Arc 副本，否则返回 None。
    pub(crate) fn client(&self, name: &str) -> Option<Arc<KafkaClientCapability>> {
        self.clients
            .get()
            .and_then(|clients| clients.get(name))
            .cloned()
    }

    /// 业务作用：为目标客户端接管一次消费者定制，供 UserHook 与受管 Saga 在 Kafka Ready 封口前登记。
    ///
    /// 参数说明：
    ///
    /// - `name`：已经发布的目标 client name。
    /// - `pending`：尚归调用方负责释放的一次性 builder 转换闭包，由队列受理后取走。
    ///
    /// 返回：定制进入目标 client 有序队列时返回 `Ok(())`。
    ///
    /// # 错误
    ///
    /// 名称不存在或 Ready 已取走队列时返回阶段错误。
    pub(crate) fn push_customization(
        &self,
        name: &str,
        pending: &mut Option<StartupCleanup<KafkaCustomization>>,
    ) -> ApplicationResult<()> {
        if self.client(name).is_none() {
            return Err(kafka_error(
                ApplicationPhase::UserHook,
                format!("kafka client `{name}` is not configured"),
            ));
        }
        let mut slot = self
            .customizations
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        // Ready 已取走闭包后不能再接受定制，否则新登记无法进入实际 consumer 目录。
        let Some(customizations) = slot.as_mut() else {
            return Err(kafka_error(
                ApplicationPhase::Ready,
                "kafka consumer configuration is already sealed",
            ));
        };
        customizations
            .entry(name.to_owned())
            .or_default()
            .transforms
            .push(pending.take().expect("pending Kafka customization"));
        Ok(())
    }

    /// 业务作用：为目标 client 安装一次真实指标 sink。
    ///
    /// 参数说明：
    ///
    /// - `name`：已经发布的目标 client name。
    /// - `pending`：业务提供的待安装出口，bridge 受理后才取走。
    ///
    /// 返回：首次安装成功时返回 `Ok(())`。
    ///
    /// # 错误
    ///
    /// client 不存在、重复安装或 Ready 已封口时返回错误。
    pub(crate) fn install_metrics(
        &self,
        name: &str,
        pending: &mut StartupCleanup<Arc<dyn nafka::MetricsSink>>,
    ) -> ApplicationResult<()> {
        let capability = self.client(name).ok_or_else(|| {
            kafka_error(
                ApplicationPhase::UserHook,
                format!("kafka client `{name}` is not configured"),
            )
        })?;
        if capability.install_metrics(pending) {
            Ok(())
        } else {
            Err(kafka_error(
                ApplicationPhase::UserHook,
                format!("kafka metrics for client `{name}` are already installed or sealed"),
            ))
        }
    }

    /// 业务作用：取走全部 consumer 定制并永久关闭 UserHook 配置入口。
    ///
    /// 参数说明：无。
    ///
    /// 返回：首次调用移交按 client name 排序、每个 client 内按登记顺序保存的闭包队列；重复调用为空。
    /// 只关闭定制登记，不执行闭包，也不自动封口独立的指标安装入口。
    fn take_customizations(&self) -> BTreeMap<String, ConsumerConfiguration> {
        self.customizations
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
            .unwrap_or_default()
    }

    /// 业务作用：归还 Ready 尚未接管的消费者定制及工厂，避免捕获值保留旧应用。
    ///
    /// 参数说明：无。
    ///
    /// 返回：逐项析构的次要错误；消费组和已移交路由仍由运行态 owner 排空。
    pub(crate) fn release_pending_customizations(&self) -> Vec<ApplicationError> {
        // 先封口并在锁外独占队列，防止捕获值析构重入，也避免清理已转交的运行态。
        let customizations = self.take_customizations();
        let mut failures = Vec::new();
        for configuration in customizations.into_values() {
            for mut transform in configuration.transforms {
                failures.extend(transform.release());
            }
            for mut factory in configuration.factories {
                failures.extend(factory.release());
            }
        }
        failures
    }
}

impl KafkaRuntimeState {
    /// 业务作用：在 UserHook 为已发布的 client 登记构造受管消费者的工厂。
    ///
    /// 参数说明：
    /// - `name`：目标 Kafka client 的稳定配置名。
    /// - `pending`：调用方持有的待登记工厂，成功入队时转移释放责任。
    ///
    /// 返回：登记成功后工厂由 Ready 接管；client 缺席或队列封口时拒绝，调用方在锁外释放工厂。
    pub(crate) fn push_factory(
        &self,
        name: &str,
        pending: &mut Option<StartupCleanup<KafkaFactory>>,
    ) -> ApplicationResult<()> {
        if self.client(name).is_none() {
            return Err(kafka_error(
                ApplicationPhase::UserHook,
                format!("kafka client `{name}` is not configured"),
            ));
        }
        let mut queue = self
            .customizations
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        // 封口后新工厂无法进入消费组装配，仍由登记调用方持有。
        let queue = queue.as_mut().ok_or_else(|| {
            kafka_error(
                ApplicationPhase::UserHook,
                "kafka consumer configuration is closed",
            )
        })?;
        queue
            .entry(name.to_owned())
            .or_default()
            .factories
            .push(pending.take().expect("pending Kafka factory"));
        Ok(())
    }

    /// 业务作用：在组启动前登记需要受宿主停机封口约束的消费 client。
    ///
    /// 参数说明：
    /// - `name`：目标 client 的稳定配置名。
    /// - `client`：本轮已发布的 client 能力，目录只保存弱引用。
    ///
    /// 返回：路由准入开放时保存 client 身份；停机已经封口时拒绝，避免启动新路由。
    fn add_route_client(
        &self,
        name: &str,
        client: &Arc<KafkaClientCapability>,
    ) -> ApplicationResult<()> {
        let mut routes = self
            .routes
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        // 与 begin_stopping 共用门禁，避免停机取快照后仍注册需要排空的 client。
        if routes.closed {
            return Err(kafka_error(
                ApplicationPhase::Ready,
                "kafka managed route admission is closed",
            ));
        }
        routes
            .clients
            .insert(name.to_owned(), Arc::downgrade(client));
        Ok(())
    }

    /// 业务作用：给即将装配的路由取得本轮依赖凭证，让关闭等待实际消费者释放资源。
    ///
    /// 参数说明：
    /// - `app`：提供监督器生命周期凭证的本轮应用。
    /// - `name`：已受理路由的 Kafka client 名称。
    ///
    /// 返回：路由和监督器均允许时返回独立的依赖凭证；封口、缺少 client 或失去凭证时拒绝。
    fn hold_route(&self, app: &Application, name: &str) -> ApplicationResult<Arc<dyn Send + Sync>> {
        let routes = self
            .routes
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        // 在路由门内取得任务凭证，已获许可的装配保留依赖，门关闭后拒绝新增。
        if !routes.closed && routes.clients.contains_key(name) {
            if let Some(hold) = app.hold_task_lifetime() {
                return Ok(hold);
            }
        }
        Err(kafka_error(
            ApplicationPhase::Ready,
            "kafka managed route lifetime is unavailable",
        ))
    }

    /// 业务作用：同步关闭 Kafka 受管路由准入并撤销所有 client 的就绪贡献。
    ///
    /// 参数说明：无。
    ///
    /// 返回：无返回值；已受理的 client 收到停止请求，真实排空继续由各消费 owner 负责。
    pub(crate) fn begin_stopping(&self) {
        // 封口与快照同步，停止请求在锁外派发，避免回调与目录互相等待。
        let clients = {
            let mut routes = self
                .routes
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            routes.closed = true;
            routes.clients.values().cloned().collect::<Vec<_>>()
        };
        if let Some(all_clients) = self.clients.get() {
            for client in all_clients.values() {
                client.revoke_readiness();
            }
        }
        for client in clients.into_iter().filter_map(|client| client.upgrade()) {
            client.request_consumer_stop();
        }
    }
}

/// `#[application("kafka")]` 对应的受管生命周期组件。
pub(crate) struct KafkaComponent {
    /// Start 构造、Prepare 探测、Ready 启动并由 monitor 只读观察的有序 client 表。
    clients: BTreeMap<String, KafkaClientPlan>,
}

impl KafkaComponent {
    /// 业务作用：创建尚未产生任何 Kafka 副作用的组件。
    ///
    /// 参数说明：无。
    ///
    /// 返回：可由 Runner 依次推进 Start、Prepare 和 Ready 的空组件。
    pub(crate) fn new() -> Self {
        Self {
            clients: BTreeMap::new(),
        }
    }
}

type ClientReadiness<'a> = (&'a KafkaClientCapability, bool, Vec<nafka::GroupHealth>);

async fn publish_initial_readiness<'a>(
    mut initial: FuturesUnordered<ApplicationFuture<'_>>,
    deadline: Instant,
    mut sample: impl FnMut() -> ApplicationResult<Vec<ClientReadiness<'a>>>,
) -> ApplicationResult<()> {
    while let Some(result) = initial.next().await {
        result?;
    }

    let deadline = tokio::time::Instant::from_std(deadline);
    loop {
        let observations = sample()?;
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return Err(kafka_error(
                ApplicationPhase::Ready,
                "kafka readiness revalidation exceeded its deadline",
            ));
        }
        if observations.iter().all(|(_, ready, _)| *ready) {
            for (capability, ready, health) in observations {
                capability.publish_readiness(ready, health);
            }
            return Ok(());
        }
        tokio::time::sleep(remaining.min(Duration::from_millis(20))).await;
    }
}

impl KafkaComponent {
    fn sample_readiness(&self) -> ApplicationResult<Vec<ClientReadiness<'_>>> {
        self.clients
            .iter()
            .map(|(name, plan)| {
                if plan.groups.is_empty() {
                    return Ok((plan.capability.as_ref(), true, Vec::new()));
                }
                let requirements = plan
                    .groups
                    .iter()
                    .map(|(group, rule)| (group.clone(), rule.requirement()))
                    .collect::<Vec<_>>();
                let statuses = plan
                    .proxy
                    .snapshot_groups_readiness(&requirements)
                    .map_err(|source| {
                        plan.capability.publish_readiness(false, Vec::new());
                        kafka_source_error(
                            ApplicationPhase::Ready,
                            format!("kafka client `{name}` readiness revalidation failed"),
                            source,
                        )
                    })?;
                let ready = statuses.iter().all(nafka::ReadyStatus::ready);
                let health = statuses.into_iter().map(|status| status.health).collect();
                Ok((plan.capability.as_ref(), ready, health))
            })
            .collect()
    }
}

impl ApplicationComponent for KafkaComponent {
    /// 业务作用：返回稳定 Kafka 组件身份。
    ///
    /// 参数说明：无。
    ///
    /// 返回：始终返回 `ComponentId::Kafka`。
    fn id(&self) -> ComponentId {
        ComponentId::Kafka
    }

    fn validate_ready(&self) -> ApplicationResult<()> {
        let observations = self.sample_readiness()?;
        let all_ready = observations.iter().all(|(_, ready, _)| *ready);
        for (capability, ready, health) in observations {
            capability.publish_readiness(ready, health);
        }
        if !all_ready {
            return Err(kafka_error(
                ApplicationPhase::Ready,
                "kafka group changed before application readiness",
            ));
        }
        Ok(())
    }

    /// 业务作用：使用最终初始配置构造全部本地 client，并为每个成功 client 立即激活 final action。
    ///
    /// 参数说明：
    ///
    /// - `context`：提供最终配置、共享 Application 和 Start 层 action 栈。
    ///
    /// 返回：启用来源全部登记后成功；显式关闭不创建客户端，非法配置或建连失败终止启动。
    fn start<'a>(&'a mut self, context: &'a mut StartContext<'_>) -> ApplicationFuture<'a> {
        Box::pin(async move {
            let configured = parse_kafka_clients(
                context.application().config().value(),
                ApplicationPhase::Start,
            )?;
            // 显式禁用时不构造 producer、consumer 或指标运行态，引用缺失 client 仍会被拒绝。
            if configured.is_empty() {
                return Ok(());
            }
            let application = context.application().clone();
            let runtime = application.kafka_runtime();
            let mut capabilities = BTreeMap::new();

            // 把 nafka 域接到进程级统一 hub。descriptor 一次性注册(幂等,
            // register 对完全一致的 descriptor 幂等);hub 适配器作为每个桥的框架默认 sink,取代
            // 业务手工 install。冲突审计失败视为启动期配置错误(同名 descriptor 语义不一致)。
            let hub = application.metrics_hub();
            crate::metrics::register_nafka_descriptors(&hub).map_err(|conflict| {
                kafka_error(
                    ApplicationPhase::Start,
                    format!(
                        "nafka metric descriptor `{}` conflicts with an existing registration",
                        conflict.name
                    ),
                )
            })?;
            let hub_sink: Arc<dyn nafka::MetricsSink> = Arc::new(
                crate::metrics::NafkaMetricSinkAdapter::new(Arc::clone(&hub)),
            );

            for (name, client) in configured {
                let bridge = Arc::new(KafkaMetricsBridge::new(Arc::clone(&hub_sink)));
                let metrics: Arc<dyn nafka::MetricsSink> = bridge.clone();
                #[cfg(feature = "telemetry")]
                let span_recorder = application.span_recorder();
                #[cfg(not(feature = "telemetry"))]
                let span_recorder = None;
                let proxy = nafka::KafkaProxy::connect_with_observability(
                    client.config,
                    metrics,
                    span_recorder,
                )
                .map_err(|error| {
                    kafka_source_error(
                        ApplicationPhase::Start,
                        format!("kafka client `{name}` local construction failed"),
                        error,
                    )
                })?;

                // connect 成功后先压 final action，再做任何可能失败的发布；否则后续 readiness
                // 注册或 OnceLock 发布失败会只靠 Drop，丢失 producer flush。
                let access_scope = nafka::KafkaAccessScope::new();
                context.activate(Box::new(KafkaFinalShutdown {
                    client_name: name.clone(),
                    proxy: proxy.clone(),
                    access_scope: access_scope.clone(),
                    metrics: bridge.clone(),
                }));
                let contributor = application.register_readiness(
                    ComponentId::Kafka,
                    Arc::<str>::from(format!("kafka:{name}")),
                    // kafka 由自身健康 monitor 通过 set_ready 周期发布,沿用关键、立即生效策略;
                    // group Ready/断连由 monitor 翻转,不用 registry stale 兜底。
                    crate::readiness::ReadinessPolicy::critical_immediate(),
                )?;
                let capability = Arc::new(KafkaClientCapability::new(
                    Arc::from(name.as_str()),
                    proxy.clone(),
                    contributor,
                    bridge,
                    access_scope,
                    client.container.admin_write,
                    client.container.consumers == ConsumerMode::Disabled,
                ));
                capabilities.insert(name.clone(), Arc::clone(&capability));
                self.clients.insert(
                    name,
                    KafkaClientPlan {
                        container: client.container,
                        proxy,
                        capability,
                        groups: Vec::new(),
                    },
                );
            }
            runtime.publish_clients(capabilities)?;
            Ok(())
        })
    }

    /// 业务作用：在 initializer 之前验证全部 Kafka client 的真实 broker metadata 能力。
    ///
    /// 参数说明：
    /// - `context`：提供完整启动流程共享的绝对 deadline。
    ///
    /// 返回：所有 client 的只读 metadata 探针通过时成功；配置收集目标、broker
    /// 连通性或 topic 门禁失败时拒绝进入业务初始化。
    fn prepare<'a>(&'a mut self, context: &'a mut PrepareContext<'_>) -> ApplicationFuture<'a> {
        Box::pin(async move {
            validate_collected_targets(&self.clients)?;
            let deadline = kafka_startup_subdeadline(
                context.deadline(),
                ApplicationPhase::Prepare,
                "kafka metadata probe",
            )?;

            // producer 出站句柄在 initializer 可见前必须已通过真实 broker 往返；
            // consumer owner 仍保留到 Ready 才启动，避免初始化期抢先收消。
            probe_all_clients_metadata(&self.clients, deadline).await
        })
    }

    /// 业务作用：在初始化封口后启动 consumer、等待真实 group Ready 并创建运行期健康 monitor。
    ///
    /// 参数说明：
    ///
    /// - `context`：提供 UserHook 后的 Application、共享启动 deadline 和 Ready 层 action 栈。
    ///
    /// 返回：已启动消费组满足就绪规则并完成初始健康发布时成功，有启用来源时留下待 Runner 接管的监控任务。
    /// 禁用来源不创建任务；定制、规则、启动或等待失败返回错误，已启动的 owner 由登记的清理动作收口，不在本函数内统一回滚。
    /// 各 client 使用同一绝对期限；producer-only 来源沿用 Prepare 的探针结果，就绪发布不保证随后分配不再变化。
    fn ready<'a>(&'a mut self, context: &'a mut ReadyContext<'_>) -> ApplicationFuture<'a> {
        Box::pin(async move {
            let application = context.application().clone();
            let deadline = kafka_startup_subdeadline(
                context.deadline(),
                ApplicationPhase::Ready,
                "kafka consumer readiness",
            )?;

            let runtime = application.kafka_runtime();
            let mut customizations = runtime.take_customizations();
            let consumer_action_clients = Arc::new(Mutex::new(Vec::new()));
            let mut consumer_action_active = false;

            // metadata 探针通过后再启动 consumer（建立 owner 副作用），并按回滚纪律压栈排空 action。
            for (name, plan) in &mut self.clients {
                plan.capability.seal_metrics();
                match plan.container.consumers {
                    ConsumerMode::Collected => {
                        let has_static = nafka::COLLECTED_CONSUMERS
                            .iter()
                            .any(|entry| entry.client == name);
                        let mut builder = plan.proxy.consumers();
                        if has_static {
                            builder = builder.with_collected_for(name).map_err(|error| {
                                kafka_source_error(
                                    ApplicationPhase::Ready,
                                    format!(
                                        "kafka client `{name}` static consumer collection failed"
                                    ),
                                    error,
                                )
                            })?;
                        }
                        let configuration = customizations.remove(name).unwrap_or_default();
                        for mut customize in configuration.transforms {
                            // 只交出正在执行的定制，未执行的队尾和其它 client 仍受析构隔离保护。
                            builder = customize.take()(builder).map_err(|error| {
                                kafka_source_error(
                                    ApplicationPhase::Ready,
                                    format!("kafka client `{name}` consumer customization failed"),
                                    error,
                                )
                            })?;
                        }
                        if !configuration.factories.is_empty() {
                            builder.__check_owner(&plan.proxy).map_err(|source| {
                                kafka_source_error(
                                    ApplicationPhase::Ready,
                                    format!("kafka client `{name}` changed during customization"),
                                    source,
                                )
                            })?;
                            runtime.add_route_client(name, &plan.capability)?;
                            for mut factory in configuration.factories {
                                let hold = runtime.hold_route(&application, name)?;
                                builder = factory.take()(builder, hold).map_err(|source| {
                                    kafka_source_error(
                                        ApplicationPhase::Ready,
                                        format!("kafka client `{name}` consumer factory failed"),
                                        source,
                                    )
                                })?;
                            }
                        }
                        let consumer = builder.start().await.map_err(|error| {
                            kafka_source_error(
                                ApplicationPhase::Ready,
                                format!("kafka client `{name}` consumer start failed"),
                                error,
                            )
                        })?;
                        let resolved_groups = consumer.groups().to_vec();
                        // start 成功已经产生 owner 副作用，必须先把 client 加入共享排空
                        // action，再做任何可能失败的 ReadyRule 解析；否则拼错 override 会让
                        // 已启动 owner 越过 Ready 回滚层，只能拖到 final shutdown 才被发现。
                        consumer_action_clients
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner)
                            .push((
                                name.clone(),
                                plan.proxy.clone(),
                                Arc::clone(&plan.capability),
                            ));
                        if !consumer_action_active {
                            context.activate(Box::new(KafkaConsumersShutdown {
                                clients: Arc::clone(&consumer_action_clients),
                            }));
                            consumer_action_active = true;
                        }
                        plan.groups = resolve_group_rules(name, &resolved_groups, &plan.container)?;
                    }
                    ConsumerMode::Disabled => {
                        // 明确关闭消费时不能静默丢弃已登记处理器，拒绝矛盾配置而非忽略业务消费责任。
                        if customizations.contains_key(name) {
                            return Err(kafka_error(
                                ApplicationPhase::Ready,
                                format!(
                                    "kafka client `{name}` has consumer customizations but consumers are disabled"
                                ),
                            ));
                        }
                    }
                }
            }
            if let Some((name, _)) = customizations.into_iter().next() {
                return Err(kafka_error(
                    ApplicationPhase::Ready,
                    format!("kafka client `{name}` is not configured"),
                ));
            }

            // consumer client 必须等待真实 group join/assignment 满足 ReadyRequirement；producer-only
            // client 的就绪已由 metadata 探针确认，此处不再重复探测。group 超时构建含每 group 快照
            // (state/assignment/ready_epoch/last_error)的富诊断,无需 librdkafka 旁路日志即可定位。
            let ready_budget_ms = deadline
                .saturating_duration_since(Instant::now())
                .as_millis();
            let waits: FuturesUnordered<ApplicationFuture<'static>> = FuturesUnordered::new();
            for (name, plan) in &self.clients {
                if plan.groups.is_empty() {
                    continue;
                }
                let name = name.clone();
                let proxy = plan.proxy.clone();
                let groups = plan.groups.clone();
                waits.push(Box::pin(async move {
                    let requirements = groups
                        .iter()
                        .map(|(group, rule)| (group.clone(), rule.requirement()))
                        .collect();
                    proxy
                        .await_groups_ready(requirements, deadline)
                        .await
                        .map_err(|error| {
                            group_ready_error(&name, &groups, ready_budget_ms, error)
                        })?;
                    Ok(())
                }));
            }

            publish_initial_readiness(waits, deadline, || self.sample_readiness()).await?;

            // 没有启用的来源时不创建空健康循环；缺失 consumer 引用已经由准备与定制门禁拒绝。
            if self.clients.is_empty() {
                return Ok(());
            }
            let monitor_clients = self
                .clients
                .iter()
                .map(|(name, plan)| KafkaMonitorClient {
                    client_name: name.clone(),
                    proxy: plan.proxy.clone(),
                    capability: Arc::clone(&plan.capability),
                    monitor_interval: Duration::from_millis(plan.container.monitor_interval_ms),
                    producer_probe_topic: plan.container.readiness.producer_probe_topic.clone(),
                    groups: plan.groups.clone(),
                })
                .collect();
            if context.stages_critical_tasks() {
                context.stage_critical_task(
                    "kafka-health-monitor",
                    Box::pin(run_kafka_monitor(application, monitor_clients)),
                )?;
            }
            Ok(())
        })
    }
}

/// Ready action 共享的已启动 consumer client 列表。
type ConsumerShutdownClients =
    Arc<Mutex<Vec<(String, nafka::KafkaProxy, Arc<KafkaClientCapability>)>>>;

/// Ready 层先于 UserTasks 执行的多 client consumer 排空 action。
struct KafkaConsumersShutdown {
    /// 每个 consumer start 成功后立即追加的稳定 client 列表。
    clients: ConsumerShutdownClients,
}

impl ShutdownAction for KafkaConsumersShutdown {
    /// 业务作用：返回稳定 action 名称。
    ///
    /// 参数说明：无。
    ///
    /// 返回：名称不包含 client 或配置值。
    fn label(&self) -> &'static str {
        "kafka-consumers"
    }

    /// 业务作用：在共享全局 deadline 内并发排空全部已启动 consumer。
    ///
    /// 参数说明：
    ///
    /// - `context`：Runner 提供的首次停机原因和绝对截止时刻。
    ///
    /// 返回：全部已启动 client 在同一期限内完成消费排空时成功；等待全部结果后按 client 名排序，返回首个失败来源。
    /// 每个等待先撤销该 client 的就绪状态，本层不完成 producer/admin 最终关闭，取消也不恢复已撤销的就绪状态。
    fn shutdown<'a>(&'a mut self, context: &'a ShutdownContext) -> ApplicationFuture<'a> {
        let clients = self
            .clients
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        for (_, proxy, capability) in &clients {
            capability.revoke_readiness();
            proxy.request_consumer_stop();
        }
        Box::pin(async move {
            let results =
                futures::future::join_all(clients.into_iter().map(|(name, proxy, _)| async move {
                    let result = proxy.stop_consumers_until(context.deadline()).await;
                    (name, result)
                }))
                .await;
            let mut failures = results
                .into_iter()
                .filter_map(|(name, result)| result.err().map(|error| (name, error)))
                .collect::<Vec<_>>();
            failures.sort_by(|left, right| left.0.cmp(&right.0));
            if let Some((_, source)) = failures.into_iter().next() {
                Err(kafka_source_error(
                    ApplicationPhase::Stopping,
                    "one or more kafka consumer clients did not drain",
                    source,
                ))
            } else {
                Ok(())
            }
        })
    }
}

/// Start 层在 UserTasks 和业务资源之后执行的单 client 最终关闭 action。
struct KafkaFinalShutdown {
    /// 只用于稳定错误归因的 client name。
    client_name: String,
    /// 拥有最终 producer/admin 关闭权的原始运行时句柄。
    proxy: nafka::KafkaProxy,
    /// final action 释放时关闭业务域，覆盖正常返回、取消与未获执行预算。
    access_scope: nafka::KafkaAccessScope,
    /// 最终动作负责撤下业务指标出口，即使异步等待未运行也能解除持有。
    metrics: Arc<KafkaMetricsBridge>,
}

impl Drop for KafkaFinalShutdown {
    /// 业务作用：在最终清理责任交还宿主时永久撤销导出句柄的新准入，并解除对私有指标出口的持有。
    ///
    /// 参数说明：无。
    ///
    /// 返回：发出本地关闭意图并在锁外释放桥持有的引用；在途指标回调保留自身引用。
    fn drop(&mut self) {
        // 最终动作可能根本没得到执行预算；门禁必须由 action 所有权终结保证。
        self.access_scope.close();
        // 原运行时退出前仍须通知消费失权，不能因异步 action 被放弃而继续派发或接受迟到确认。
        self.proxy.request_consumer_stop();
        // 正常等待结束或关闭动作被放弃后均撤下出口，已有回调继续持有自己的 Arc。
        drop(self.metrics.detach_private_sink());
    }
}

impl ShutdownAction for KafkaFinalShutdown {
    /// 业务作用：返回稳定 action 名称。
    ///
    /// 参数说明：无。
    ///
    /// 返回：名称不包含 client 或配置值。
    fn label(&self) -> &'static str {
        "kafka-final"
    }

    /// 业务作用：在全局剩余预算内完成本 client 的 lane/admin 最终关闭。
    ///
    /// 参数说明：
    ///
    /// - `context`：Runner 提供的首次停机原因和绝对截止时刻。
    ///
    /// 返回：底层确认关闭完成时成功，超时或关闭失败保留带 client 归属的底层错误；不因失败延长期限或重新发送消息。
    /// 导出句柄的永久关闭门由本 action 的析构保证；返回错误或等待被取消不等于全部 native 资源已退出。
    fn shutdown<'a>(&'a mut self, context: &'a ShutdownContext) -> ApplicationFuture<'a> {
        Box::pin(async move {
            self.proxy
                .shutdown_until(context.deadline())
                .await
                .map_err(|error| {
                    kafka_source_error(
                        ApplicationPhase::Stopping,
                        format!("kafka client `{}` final shutdown failed", self.client_name),
                        error,
                    )
                })
        })
    }
}

/// 运行期健康 monitor 所需的单 client 不可变输入。
struct KafkaMonitorClient {
    /// 稳定 client name，只用于低基数错误归因。
    client_name: String,
    /// 只读健康查询使用的原始运行时句柄。
    proxy: nafka::KafkaProxy,
    /// 发布脱敏快照和全局 readiness 的受控能力根。
    capability: Arc<KafkaClientCapability>,
    /// 本 client 配置的轮询周期。
    monitor_interval: Duration,
    /// producer-only client 的可选指定 metadata 探测 topic。
    producer_probe_topic: Option<String>,
    /// Ready 冻结的 resolved group 与规则列表；producer-only 为空。
    groups: Vec<(String, ReadyRule)>,
}

/// 业务作用：按每个 client 的到期时刻刷新动态 readiness，并把消费组硬故障升级为关键任务失败。
///
/// 参数说明：
///
/// - `application`：用于区分运行期意外退出与 Runner 已先发布的主动 Stopping。
/// - `clients`：Ready 冻结的全部 client、group 与规则。
///
/// 返回：观察到应用停止或失败状态时撤销就绪并正常退出；运行期消费组崩溃、停止或健康查询失败返回关键错误。
/// producer-only 探针失败只标记不可用并继续探测，各 client 顺序检查；等待不监听取消，不承诺严格的刷新延迟上限。
async fn run_kafka_monitor(
    application: Application,
    clients: Vec<KafkaMonitorClient>,
) -> ApplicationResult<()> {
    let idle_interval = clients
        .iter()
        .map(|client| client.monitor_interval)
        .min()
        .unwrap_or(Duration::from_millis(500));
    let mut next_checks = vec![tokio::time::Instant::now(); clients.len()];
    loop {
        match application.state() {
            ApplicationState::Stopping | ApplicationState::Stopped | ApplicationState::Failed => {
                for client in &clients {
                    client.capability.publish_readiness(false, Vec::new());
                }
                return Ok(());
            }
            ApplicationState::Starting => {
                tokio::time::sleep(idle_interval).await;
                continue;
            }
            ApplicationState::Ready => {}
        }

        let now = tokio::time::Instant::now();
        for (index, client) in clients.iter().enumerate() {
            if next_checks[index] > now {
                continue;
            }
            if client.groups.is_empty() {
                // producer-only client 没有 GroupHealth 可读，必须继续用只读 metadata
                // 刷新动态 readiness；否则 broker 在初次 Ready 后失联会永久保留假就绪。
                let deadline = Instant::now() + client.monitor_interval;
                let ready = probe_client_metadata(
                    &client.client_name,
                    &client.proxy,
                    client.producer_probe_topic.as_deref(),
                    deadline,
                    ApplicationPhase::Running,
                )
                .await
                .is_ok();
                client.capability.publish_readiness(ready, Vec::new());
                next_checks[index] = tokio::time::Instant::now() + client.monitor_interval;
                continue;
            }
            let mut all_ready = true;
            let mut snapshots = Vec::with_capacity(client.groups.len());
            for (group, rule) in &client.groups {
                let health = match client.proxy.group_health(group).await {
                    Ok(health) => health,
                    Err(error) => {
                        client
                            .capability
                            .publish_readiness(false, snapshots.clone());
                        // Runner 会先发布 Stopping 再执行 consumer action。查询与该状态切换
                        // 竞争时按主动排空正常退出，不能把预期的 group 消失升级成运行期崩溃。
                        if application.state() != ApplicationState::Ready {
                            return Ok(());
                        }
                        return Err(kafka_source_error(
                            ApplicationPhase::Running,
                            format!(
                                "kafka client `{}` group health query failed",
                                client.client_name
                            ),
                            error,
                        ));
                    }
                };
                let hard_failure = matches!(
                    health.state,
                    nafka::GroupState::Crashed
                        | nafka::GroupState::Stopping
                        | nafka::GroupState::Stopped
                );
                all_ready &= rule.is_satisfied(&health);
                snapshots.push(health);
                if hard_failure {
                    client
                        .capability
                        .publish_readiness(false, snapshots.clone());
                    if application.state() != ApplicationState::Ready {
                        return Ok(());
                    }
                    return Err(kafka_error(
                        ApplicationPhase::Running,
                        format!(
                            "kafka client `{}` has an unexpectedly stopped consumer group",
                            client.client_name
                        ),
                    ));
                }
            }
            client.capability.publish_readiness(all_ready, snapshots);
            next_checks[index] = tokio::time::Instant::now() + client.monitor_interval;
        }
        let next_check = next_checks
            .iter()
            .copied()
            .min()
            .unwrap_or_else(|| tokio::time::Instant::now() + idle_interval);
        tokio::time::sleep_until(next_check).await;
    }
}

/// 业务作用：在产生连接副作用前校验声明中的 `kafka`/`kafkas` 配置。
///
/// 参数说明：
///
/// - `tree`：已经合并、插值但尚未发布的完整配置候选树。
/// - `phase`：启动或热刷新本轮校验所属阶段。
///
/// 返回：配置可归一成有序 client 表或显式关闭时返回 `Ok(())`。
///
/// # 错误
///
/// 根冲突、未知字段、client 身份或 nafka/container 不变量非法时返回 Kafka 组件错误。
pub(crate) fn validate_kafka_sections(
    tree: &Value,
    phase: ApplicationPhase,
) -> ApplicationResult<()> {
    parse_kafka_clients(tree, phase).map(|_| ())
}

/// 业务作用：把单/多 client 配置根归一成唯一有序内部表征。
///
/// 参数说明：
///
/// - `tree`：包含 `kafka` 或 `kafkas` 的完整配置树。
/// - `phase`：错误归因使用的生命周期阶段。
///
/// 返回：启用时返回按最终 client name 排序的配置表；显式关闭时返回空表。
///
/// # 错误
///
/// 两根同时存在、两根都缺失、根形状非法或任一 client 解析失败时返回错误，不发布半份结果。
fn parse_kafka_clients(
    tree: &Value,
    phase: ApplicationPhase,
) -> ApplicationResult<BTreeMap<String, KafkaClientConfig>> {
    match (tree.get("kafka"), tree.get("kafkas")) {
        (Some(_), Some(_)) => Err(kafka_error(
            phase,
            "config roots `kafka` and `kafkas` are mutually exclusive",
        )),
        (None, None) => Err(kafka_error(
            phase,
            "kafka component requires config root `kafka` or `kafkas`",
        )),
        (Some(value), None) => {
            if let Some(enabled) = value.get("enabled") {
                let enabled = enabled
                    .as_bool()
                    .ok_or_else(|| kafka_error(phase, "kafka.enabled must be boolean"))?;
                let mut fields = value
                    .as_object()
                    .cloned()
                    .ok_or_else(|| kafka_error(phase, "kafka must be an object"))?;
                fields.remove("enabled");
                if !enabled {
                    // 不把无效 broker 或消费声明藏在关闭分支，重新启用必须给出完整来源。
                    if !fields.is_empty() {
                        return Err(kafka_error(phase, "disabled kafka accepts only enabled"));
                    }
                    return Ok(BTreeMap::new());
                }
                let client = parse_kafka_client(&Value::Object(fields), None, phase)?;
                return Ok(BTreeMap::from([(
                    client.config.client_name.clone(),
                    client,
                )]));
            }
            let client = parse_kafka_client(value, None, phase)?;
            let mut clients = BTreeMap::new();
            clients.insert(client.config.client_name.clone(), client);
            Ok(clients)
        }
        (None, Some(value)) => {
            let entries = value.as_object().ok_or_else(|| {
                kafka_error(phase, "config root `kafkas` must be a non-empty object")
            })?;
            if entries.is_empty() {
                return Err(kafka_error(
                    phase,
                    "config root `kafkas` must be a non-empty object",
                ));
            }
            if entries.len() > MAX_MANAGED_KAFKA_CLIENTS {
                return Err(kafka_error(
                    phase,
                    "configured Kafka client count exceeds the managed limit",
                ));
            }
            let mut clients = BTreeMap::new();
            for (name, value) in entries {
                if name.trim().is_empty() {
                    return Err(kafka_error(phase, "kafkas client name cannot be empty"));
                }
                let client = parse_kafka_client(value, Some(name), phase)?;
                clients.insert(name.clone(), client);
            }
            Ok(clients)
        }
    }
}

/// 业务作用：解析一个严格受管 client 节点并剥离 container 字段。
///
/// 参数说明：
///
/// - `value`：单 client 的对象节点。
/// - `authoritative_name`：多 client map key；存在时覆盖缺省 client_name 并拒绝显式不一致。
/// - `phase`：错误归因使用的生命周期阶段。
///
/// 返回：通过 KafkaConfig::validate 和容器规则校验的拥有型配置。
///
/// # 错误
///
/// 节点不是对象、包含未知顶层键、反序列化失败或任一不变量非法时返回错误。
fn parse_kafka_client(
    value: &Value,
    authoritative_name: Option<&str>,
    phase: ApplicationPhase,
) -> ApplicationResult<KafkaClientConfig> {
    let mut fields = value
        .as_object()
        .cloned()
        .ok_or_else(|| kafka_error(phase, "each kafka client config must be an object"))?;
    for field in fields.keys() {
        if field != "container" && !nafka::KAFKA_CONFIG_FIELDS.contains(&field.as_str()) {
            return Err(kafka_error(
                phase,
                format!("unknown managed kafka client field `{field}`"),
            ));
        }
    }

    let container = match fields.remove("container") {
        Some(value) => serde_json::from_value(value).map_err(|error| {
            kafka_source_error(phase, "cannot deserialize kafka container options", error)
        })?,
        None => KafkaContainerOptions::default(),
    };
    if let Some(name) = authoritative_name {
        match fields.get("client_name") {
            Some(Value::String(configured)) if configured == name => {}
            Some(Value::String(_)) => {
                return Err(kafka_error(
                    phase,
                    "kafkas map key has a mismatched client_name",
                ));
            }
            Some(_) => {
                return Err(kafka_error(
                    phase,
                    "kafkas explicit client_name must be a string",
                ));
            }
            None => {
                fields.insert("client_name".into(), Value::String(name.to_owned()));
            }
        }
    }

    let config: nafka::KafkaConfig =
        serde_json::from_value(Value::Object(fields)).map_err(|error| {
            kafka_source_error(phase, "cannot deserialize managed kafka config", error)
        })?;
    config.validate().map_err(|error| {
        kafka_source_error(phase, "managed kafka config validation failed", error)
    })?;
    if config.client_name.len() > MAX_KAFKA_CLIENT_NAME_BYTES {
        return Err(kafka_error(
            phase,
            "Kafka client name exceeds the managed length limit",
        ));
    }
    container
        .validate()
        .map_err(|message| kafka_error(phase, message))?;
    Ok(KafkaClientConfig {
        config,
        container,
    })
}

/// 业务作用：校验所有静态属性 consumer 都指向已配置且允许消费的 client。
///
/// 参数说明：
///
/// - `clients`：Start 已构造的完整受管 client 表。
///
/// 返回：每个收集项都能被唯一 client 接管时返回 `Ok(())`。
///
/// # 错误
///
/// 收集项指向未知或 producer-only client 时返回 Prepare 错误，避免静默漏消费。
fn validate_collected_targets(
    clients: &BTreeMap<String, KafkaClientPlan>,
) -> ApplicationResult<()> {
    for collected in nafka::COLLECTED_CONSUMERS {
        let Some(client) = clients.get(collected.client) else {
            return Err(kafka_error(
                ApplicationPhase::Prepare,
                format!(
                    "collected kafka consumer `{}` targets an unconfigured client",
                    collected.id
                ),
            ));
        };
        if client.container.consumers == ConsumerMode::Disabled {
            return Err(kafka_error(
                ApplicationPhase::Prepare,
                format!(
                    "collected kafka consumer `{}` targets a producer-only client",
                    collected.id
                ),
            ));
        }
    }
    Ok(())
}

/// 业务作用：为实际启动的 resolved group 冻结运行期 ReadyRule 列表。
///
/// 参数说明：
///
/// - `client_name`：只用于稳定错误归因的 client name。
/// - `groups`：ConsumerRuntime 返回的有序 resolved group id 列表。
/// - `container`：本 client 已校验的默认规则和 group override。
///
/// 返回：与实际 group 一一对应的有序规则列表。
///
/// # 错误
///
/// 配置存在未命中任何实际 group 的 override 时返回 Ready 错误，避免拼写错误静默失效。
fn resolve_group_rules(
    client_name: &str,
    groups: &[String],
    container: &KafkaContainerOptions,
) -> ApplicationResult<Vec<(String, ReadyRule)>> {
    let actual: BTreeSet<&str> = groups.iter().map(String::as_str).collect();
    if let Some(unknown) = container
        .readiness
        .groups
        .keys()
        .find(|group| !actual.contains(group.as_str()))
    {
        return Err(kafka_error(
            ApplicationPhase::Ready,
            format!(
                "kafka client `{client_name}` readiness override targets an unknown resolved group `{unknown}`"
            ),
        ));
    }
    Ok(groups
        .iter()
        .map(|group| {
            let rule = container
                .readiness
                .groups
                .get(group)
                .cloned()
                .unwrap_or_else(|| container.readiness.default.clone());
            (group.clone(), rule)
        })
        .collect())
}

/// 业务作用：计算严格早于 Application 全局时刻的 Kafka 子 deadline。
///
/// 参数说明：
///
/// - `application_deadline`：Runner 为完整启动流程建立的绝对截止时刻。
/// - `phase`：本次 Kafka 门禁所属的 Application 阶段。
/// - `operation`：不含配置值的稳定操作名。
///
/// 返回：剩余时间足够时返回扣除固定诊断余量后的绝对时刻；预算不足时返回
/// 归因到 `phase` 的 Kafka 启动错误。
fn kafka_startup_subdeadline(
    application_deadline: Instant,
    phase: ApplicationPhase,
    operation: &'static str,
) -> ApplicationResult<Instant> {
    let now = Instant::now();
    let remaining = application_deadline.saturating_duration_since(now);
    if remaining <= STARTUP_DIAGNOSTIC_RESERVE {
        return Err(kafka_error(
            phase,
            format!("{operation} has no remaining startup budget"),
        ));
    }
    Ok(application_deadline - STARTUP_DIAGNOSTIC_RESERVE)
}

/// 业务作用：整理 bootstrap 地址列表的展示文本，供 metadata 失败归因使用。
///
/// 参数说明：
/// - `bootstrap`：配置中的逗号分隔地址列表，调用方必须保证其中不含凭据或不宜公开的内容。
///
/// 返回：按原顺序裁剪各项空白并去掉空项后的文本，空集合返回固定占位符；不解析地址、去重或执行脱敏。
fn safe_bootstrap_endpoint(bootstrap: &str) -> String {
    let joined = bootstrap
        .split(',')
        .map(str::trim)
        .filter(|part| !part.is_empty())
        .collect::<Vec<_>>()
        .join(",");
    if joined.is_empty() {
        "<unknown-endpoint>".to_owned()
    } else {
        joined
    }
}

/// 业务作用：对单个 client 执行**只读** broker metadata 探针:配了 `producer_probe_topic` 则验证该 topic
/// 可见且至少一个分区,否则请求 cluster metadata。只读——不建 topic、不改配置、不提交 offset。
/// 失败错误携带 client 名、bootstrap 展示文本、metadata 阶段与底层 broker 根因；凭据应只放在独立安全配置中。
///
/// 参数说明：
///
/// - `client_name`:逻辑 client 名。
/// - `proxy`:该 client 的 KafkaProxy(取 admin 连接与 bootstrap endpoint)。
/// - `topic`:producer-only client 可选的指定探测 topic;consumer client 为 None,走 cluster metadata。
/// - `deadline`：本次探针的绝对期限；启动期预留全局诊断余量，运行期由当前 client 的监控周期限定。
/// - `phase`：探针失败应归因的当前生命周期阶段。
///
/// 返回：metadata 满足配置合同时成功；超时、broker 失败或 topic 无分区时返回
/// 归因到 `phase` 的错误。等待超时不证明底层 native 查询已经退出，也不保证之后仍能发布或消费消息。
async fn probe_client_metadata(
    client_name: &str,
    proxy: &nafka::KafkaProxy,
    topic: Option<&str>,
    deadline: Instant,
    phase: ApplicationPhase,
) -> ApplicationResult<()> {
    let endpoint = safe_bootstrap_endpoint(&proxy.config().bootstrap_servers);
    let remaining = deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
        return Err(kafka_error(
            phase,
            format!(
                "kafka client `{client_name}` timed out during metadata on {endpoint} (no remaining startup budget)"
            ),
        ));
    }
    let admin = proxy.admin();
    let result = if let Some(topic) = topic {
        tokio::time::timeout(remaining, admin.partitions_for(topic))
            .await
            .map_err(|_| {
                kafka_error(
                    phase,
                    format!("kafka client `{client_name}` timed out during metadata on {endpoint} (topic `{topic}` after {}ms)", remaining.as_millis()),
                )
            })?
            .and_then(|partitions| {
                if partitions.is_empty() {
                    Err(nafka::NafkaError::Broker(format!(
                        "topic `{topic}` metadata contains no partitions"
                    )))
                } else {
                    Ok(())
                }
            })
    } else {
        tokio::time::timeout(remaining, admin.list_topics())
            .await
            .map_err(|_| {
                kafka_error(
                    phase,
                    format!("kafka client `{client_name}` timed out during metadata on {endpoint} (cluster metadata after {}ms)", remaining.as_millis()),
                )
            })?
            .map(|_| ())
    };
    result.map_err(|error| {
        kafka_source_error(
            phase,
            format!("kafka client `{client_name}` probe failed during metadata on {endpoint}"),
            error,
        )
    })
}

/// 业务作用：在启动任何 consumer 之前,对**所有** client 并发执行只读 metadata 探针。
///
/// 探针只读、无 owner 副作用,失败时无需回滚(尚未启动任何 consumer)。全部失败按 client 名**稳定排序**,
/// 主错误只输出第一个(名序最小)以避免多源覆盖首因,其余以 `warn` 记录(仍稳定有序)。
///
/// 参数说明：
///
/// - `clients`:Start 已构造的全部 client 计划。
/// - `deadline`:所有探针共享、严格早于 Application 启动 deadline 的子 deadline。
///
/// 返回：全部 client 已完成真实 metadata 往返时成功；任一失败时按 client 名稳定选择
/// 主错误，且不启动任何 consumer。
async fn probe_all_clients_metadata(
    clients: &BTreeMap<String, KafkaClientPlan>,
    deadline: Instant,
) -> ApplicationResult<()> {
    let mut probes: FuturesUnordered<ApplicationFuture<'static, (String, ApplicationResult<()>)>> =
        FuturesUnordered::new();
    for (name, plan) in clients {
        let name = name.clone();
        let proxy = plan.proxy.clone();
        let topic = plan.container.readiness.producer_probe_topic.clone();
        probes.push(Box::pin(async move {
            let result = probe_client_metadata(
                &name,
                &proxy,
                topic.as_deref(),
                deadline,
                ApplicationPhase::Prepare,
            )
            .await;
            Ok((name, result))
        }));
    }
    let mut failures: Vec<(String, ApplicationError)> = Vec::new();
    while let Some(item) = probes.next().await {
        // 外层 ApplicationResult 恒为 Ok(future 内不返错);`?` 只为满足 ApplicationFuture 别名的类型。
        let (name, result) = item?;
        if let Err(error) = result {
            failures.push((name, error));
        }
    }
    if failures.is_empty() {
        return Ok(());
    }
    // 稳定按 client 名排序,不由 FuturesUnordered 完成顺序决定。
    failures.sort_by(|a, b| a.0.cmp(&b.0));
    for (name, error) in failures.iter().skip(1) {
        tracing::warn!(
            client = %name,
            "additional kafka client metadata probe failed: {}",
            error.message()
        );
    }
    Err(failures.into_iter().next().expect("failures non-empty").1)
}

/// 业务作用：把 group ready 等待错误转成富诊断。
///
/// `GroupReadyTimeout` 展开每个未就绪 group 的紧凑快照:要求的 `ReadyRequirement`、等待预算、`GroupState`、
/// assignment 分区数、`ready_assignment_epoch` 是否存在、脱敏 `last_error`——无需 librdkafka 旁路日志即可定位。
/// 其它错误按通用摘要 + 类型化 source。
///
/// 参数说明：
///
/// - `client_name`:逻辑 client 名。
/// - `groups`:该 client 的 (group, 规则) 列表,用于把 group id 映射回其 `ReadyRequirement`。
/// - `budget_ms`:group ready 等待的大致预算毫秒(用于诊断 "before ~Xms")。
/// - `error`:`await_groups_ready` 返回的底层错误。
///
/// 返回：组等待超时时按组名排序拼接最后健康事实，不保留原 source；其它错误保留类型化来源。
/// 结果归属 Kafka Ready 阶段，仅整理已有快照，不重查 broker 或延长等待。
fn group_ready_error(
    client_name: &str,
    groups: &[(String, ReadyRule)],
    budget_ms: u128,
    error: nafka::NafkaError,
) -> ApplicationError {
    if let nafka::NafkaError::GroupReadyTimeout {
        last_health,
        readiness,
        ..
    } = &error
    {
        let mut lines: Vec<String> = last_health
            .iter()
            .map(|health| {
                let requirement = groups
                    .iter()
                    .find(|(group, _)| group == &health.group)
                    .map(|(_, rule)| describe_requirement(&rule.requirement()))
                    .unwrap_or_else(|| "<unknown>".to_owned());
                let reason = readiness.iter().find(|status| status.health.group == health.group)
                    .map(|status| format!("{:?}", status.reason)).unwrap_or_else(|| "unknown".to_owned());
                format!(
                    "group `{}` did not satisfy `{}` before ~{}ms: reason={} state={:?} assignment={} ready_epoch={} last_error={}",
                    health.group,
                    requirement,
                    budget_ms,
                    reason,
                    health.state,
                    health.assignment.len(),
                    if health.ready_assignment_epoch.is_some() {
                        "present"
                    } else {
                        "none"
                    },
                    health
                        .last_error
                        .as_deref()
                        .map(|reason| format!("\"{reason}\""))
                        .unwrap_or_else(|| "none".to_owned()),
                )
            })
            .collect();
        // group id 领起每行,排序即按 group 名稳定。
        lines.sort();
        return kafka_error(
            ApplicationPhase::Ready,
            format!(
                "kafka client `{client_name}` group readiness timed out: {}",
                lines.join("; ")
            ),
        );
    }
    kafka_source_error(
        ApplicationPhase::Ready,
        format!("kafka client `{client_name}` group readiness failed"),
        error,
    )
}

/// 业务作用：把 `ReadyRequirement` 转成诊断用短名。
///
/// 参数说明：
///
/// - `requirement`:group 的就绪要求。
///
/// 返回：规则种类的稳定文本，Assigned 同时携带最小分区数；topic 与具体分区规则不展开目标集合。
/// 本函数不验证规则、读取分配或判定当前是否就绪。
fn describe_requirement(requirement: &nafka::ReadyRequirement) -> String {
    match requirement {
        nafka::ReadyRequirement::Joined => "joined".to_owned(),
        nafka::ReadyRequirement::Assigned {
            min_partitions,
        } => {
            format!("assigned>={min_partitions}")
        }
        nafka::ReadyRequirement::AssignedTopics(_) => "assigned_topics".to_owned(),
        nafka::ReadyRequirement::AssignedPartitions(_) => "assigned_partitions".to_owned(),
    }
}

/// 业务作用：创建没有底层 source 的 Kafka 组件错误。
///
/// 参数说明：
///
/// - `phase`：错误被观察到的 Application 生命周期阶段。
/// - `message`：不包含 broker、凭据或业务负载的稳定摘要。
///
/// 返回： component 固定为 Kafka 的统一错误。
fn kafka_error(phase: ApplicationPhase, message: impl Into<String>) -> ApplicationError {
    ApplicationError::new(ComponentId::Kafka, phase, message)
}

/// 业务作用：创建保留类型化底层 source 的 Kafka 组件错误。
///
/// 参数说明：
///
/// - `phase`：错误被观察到的 Application 生命周期阶段。
/// - `message`：不复制底层配置值或消息正文的稳定摘要。
/// - `source`：serde 或 nafka 返回的类型化根因。
///
/// 返回： component 固定为 Kafka 且保留 source 链的统一错误。
fn kafka_source_error(
    phase: ApplicationPhase,
    message: impl Into<String>,
    source: impl Into<anyhow::Error>,
) -> ApplicationError {
    ApplicationError::with_source(ComponentId::Kafka, phase, message, source)
}
