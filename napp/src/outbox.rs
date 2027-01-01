//! 事务型 Outbox 的 Application 生命周期组件。
//!
//! 业务在 UserHook 提交发布计划。Prepare 绑定写侧配额和通道路由，Ready 核对数据库与持久结构，随后持续执行
//! 当前 datasource 对应的 dispatcher，并把连续失败映射到统一 readiness。停机顺序固定为先停止投递，再释放 transport
//! 和数据库，避免发布中途失去下游或持久化连接。

use std::{
    collections::BTreeMap,
    sync::{
        atomic::{AtomicBool, AtomicU64, AtomicU8, Ordering},
        Arc, Mutex, OnceLock,
    },
    time::{Duration, Instant},
};

use naoutbox_core::{
    DurableOutbox, OutboxArchive, OutboxEvent, OutboxPublishError, OutboxPublisher,
    OutboxRetentionPolicy,
};
use serde::Deserialize;
use tokio::sync::{watch, Mutex as AsyncMutex};

use crate::readiness::{reason, DependencyState, ReadinessContributor, ReadinessPolicy};
use crate::{
    Application, ApplicationComponent, ApplicationError, ApplicationFuture, ApplicationPhase,
    ApplicationResult, ApplicationState, ComponentId, ReadyContext, ShutdownAction,
    ShutdownContext, StartContext,
};

const DEFAULT_POLL_INTERVAL_MS: u64 = 500;
const DEFAULT_ERROR_BACKOFF_MS: u64 = 1_000;
const DEFAULT_OPERATION_TIMEOUT_MS: u64 = 5_000;
const DEFAULT_BATCH_SIZE: u32 = 100;
const MAX_INTERVAL_MS: u64 = 60_000;
const MAX_BATCH_SIZE: u32 = 10_000;
const MAX_FAILURE_THRESHOLD: u32 = 100;
/// 持久化积压指标的最短刷新间隔，避免高频出口按 lane 放大数据库全量计数负载。
const OUTBOX_METRICS_REFRESH_INTERVAL: Duration = Duration::from_secs(30);
/// 持久化指标刷新失败后的重试间隔，避免瞬时故障让 last-good 快照长期停滞。
const OUTBOX_METRICS_FAILURE_RETRY_INTERVAL: Duration = Duration::from_secs(1);
const DEFAULT_CHANNEL: &str = "global";

type SharedPublisher = Arc<dyn OutboxPublisher + Send + Sync>;
type PendingPublisher = crate::future::StartupCleanup<SharedPublisher>;
type PublisherRoutes = BTreeMap<(String, String), PendingPublisher>;

/// 业务作用：隔离发布端的析构，使路由校验或关停可以继续释放其它发布端。
///
/// 参数说明：
/// - `publisher`：等待安装的独立业务发布端。
///
/// 返回：保留发布语义且具备独立释放边界的发布端守卫。
pub(crate) fn pending_publisher(publisher: SharedPublisher) -> PendingPublisher {
    PendingPublisher::new(
        publisher,
        ComponentId::Outbox,
        ApplicationPhase::Ready,
        "releasing an Outbox publisher",
    )
}

#[async_trait::async_trait]
impl OutboxPublisher for PendingPublisher {
    /// 业务作用：保持受管发布端的业务投递语义，在 dispatcher 持有守卫期间使用其下游。
    ///
    /// 参数说明：
    /// - `event`：当前持久事件。
    ///
    /// 返回：原发布端的确认或失败分类。
    async fn publish(&self, event: &OutboxEvent) -> Result<(), OutboxPublishError> {
        self.value().publish(event).await
    }
}

/// 一个事务域共享同一 dispatcher；业务事件按精确身份选择发布端，其余事件保留原计划语义。
struct RoutedOutboxPublisher {
    /// 未命中精确事件规则时沿用的计划发布端。
    fallback: Arc<dyn OutboxPublisher + Send + Sync>,
    /// 按聚合类型与事件类型匹配的冻结发布规则，不改变数据库 claim 范围。
    routes: PublisherRoutes,
}

#[async_trait::async_trait]
impl OutboxPublisher for RoutedOutboxPublisher {
    /// 业务作用：在取得同一 Outbox claim 后选择事件目标，保持数据库顺序与原有失败策略。
    ///
    /// 参数说明：
    /// - `event`：`event` 是已提交的待投递事件。
    ///
    /// 返回：目标确认才成功；失败分类原样交给 dispatcher，未登记事件委托原计划。
    async fn publish(&self, event: &OutboxEvent) -> Result<(), OutboxPublishError> {
        match self
            .routes
            .get(&(event.aggregate_type.clone(), event.event_type.clone()))
        {
            Some(publisher) => publisher.publish(event).await,
            None => self.fallback.publish(event).await,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OutboxBackend {
    #[cfg(feature = "outbox")]
    MySql,
    #[cfg(feature = "outbox-pgsql")]
    PostgreSql,
}

/// 业务作用：把受管 Outbox 的后端身份与后端中立能力绑定，避免运行循环按具体数据库复制。
#[derive(Clone)]
struct ManagedOutbox {
    /// 与创建时数据源一致的驱动身份，用于结构门禁和进程级策略选择。
    backend: OutboxBackend,
    /// 绑定指定数据源的持久能力，投递、积压读取和保留清理共用。
    store: Arc<dyn DurableOutbox>,
}

impl std::ops::Deref for ManagedOutbox {
    type Target = dyn DurableOutbox;

    /// 业务作用：把 dispatcher、指标与 retention 调用统一委托给 Ready 时冻结的后端能力。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：同一 datasource 绑定的后端中立 Outbox 引用。
    fn deref(&self) -> &Self::Target {
        self.store.as_ref()
    }
}

/// 业务作用：校验一个受管发布计划对应一个实际事件表，避免连接别名争用同一批持久事件。
///
/// 参数说明：
/// - `phase`：本次结构核对所属的启动阶段。
/// - `sources`：已冻结的计划数据源和实际后端。
///
/// 返回：实际目标互不重叠时成功；重复目标或数据库身份无法核实则拒绝启动。
async fn verify_distinct_outbox_tables<'a>(
    phase: ApplicationPhase,
    sources: impl ExactSizeIterator<Item = (&'a str, OutboxBackend)>,
) -> ApplicationResult<()> {
    if sources.len() < 2 {
        return Ok(());
    }
    #[cfg(feature = "outbox")]
    let mut mysql_databases = std::collections::BTreeSet::new();
    #[cfg(feature = "outbox-pgsql")]
    let probe = rand::random::<i64>();
    #[cfg(feature = "outbox-pgsql")]
    let mut pg_held = Vec::new();
    for (datasource, backend) in sources {
        let distinct = match backend {
            #[cfg(feature = "outbox")]
            OutboxBackend::MySql => {
                let database = naoutbox_mysql::outbox_startup_database(datasource)
                    .await
                    .map_err(|error| {
                        outbox_source_error(
                            phase,
                            "outbox physical database could not be verified",
                            error,
                        )
                    })?;
                mysql_databases.insert(database)
            }
            #[cfg(feature = "outbox-pgsql")]
            OutboxBackend::PostgreSql => {
                let claim = naoutbox_pgsql::claim_outbox_startup_namespace(datasource, probe)
                    .await
                    .map_err(|error| {
                        outbox_source_error(
                            phase,
                            "outbox physical namespace could not be verified",
                            error,
                        )
                    })?;
                // 每个已核对的命名空间都持锁到本次检查完成，后续连接才能发现实际重叠。
                match claim {
                    Some(claim) => {
                        pg_held.push(claim);
                        true
                    }
                    None => false,
                }
            }
        };
        if !distinct {
            return Err(outbox_error(
                phase,
                "outbox plans resolve to the same physical event table",
            ));
        }
    }
    Ok(())
}

/// 业务作用：按当前编译能力校验 lane 名，保证配置在具体 adapter 安装前得到一致裁决。
///
/// 参数说明：
/// - `channel`：`channel` 是待进入路由表与指标 label 的 lane 名。
///
/// 返回：任一已编入 adapter 接受该规范名称时返回真。
fn valid_channel_name(channel: &str) -> bool {
    #[cfg(feature = "outbox")]
    return naoutbox_mysql::valid_channel_name(channel);
    #[cfg(all(not(feature = "outbox"), feature = "outbox-pgsql"))]
    return naoutbox_pgsql::valid_channel_name(channel);
}

/// 业务作用：从冻结 catalog 解析 datasource 后端，并构造对应的受管 Outbox 能力。
///
/// 参数说明：
/// - `application`：提供当前 Application 的 catalog 与类型化 pool getter。
/// - `datasource`：Outbox 配置绑定的规范名称。
/// - `phase`：区分首次绑定写入策略和启动投递时的失败。
///
/// 返回：名称、driver 与已编入能力一致时返回后端中立句柄；任何错配在 dispatcher 启动前失败。
async fn create_managed_outbox(
    application: &Application,
    datasource: &str,
    phase: ApplicationPhase,
) -> ApplicationResult<ManagedOutbox> {
    #[cfg(any(feature = "db-pgsql", feature = "db-sqlite"))]
    let driver = {
        let catalog = application
            .resource::<Arc<natx_core::DataSourceCatalog>>()
            .await?;
        let reference = natx_core::DatasourceRef::new(datasource).map_err(|error| {
            outbox_source_error(phase, "outbox datasource_ref is invalid", error)
        })?;
        catalog
            .entries()
            .into_iter()
            .find_map(|(candidate, driver)| (candidate == reference).then_some(driver))
            .ok_or_else(|| {
                outbox_error(
                    phase,
                    "outbox datasource_ref is not present in the managed catalog",
                )
            })?
    };

    #[cfg(not(any(feature = "db-pgsql", feature = "db-sqlite")))]
    let driver = natx_core::DatabaseDriver::MySql;

    match driver {
        natx_core::DatabaseDriver::Sqlite => {
            Err(outbox_error(phase, "SQLite outbox backend is unavailable"))
        }
        natx_core::DatabaseDriver::MySql => {
            #[cfg(feature = "outbox")]
            {
                let _pool = application.datasource(datasource).await?;
                let store =
                    naoutbox_mysql::MySqlOutbox::with_datasource(datasource).map_err(|error| {
                        outbox_source_error(phase, "outbox MySQL datasource_ref is invalid", error)
                    })?;
                Ok(ManagedOutbox {
                    backend: OutboxBackend::MySql,
                    store: Arc::new(store),
                })
            }
            #[cfg(not(feature = "outbox"))]
            Err(outbox_error(
                phase,
                "outbox datasource requires the MySQL Outbox capability",
            ))
        }
        natx_core::DatabaseDriver::PostgreSql => {
            #[cfg(feature = "outbox-pgsql")]
            {
                let _pool = application.pg_datasource(datasource).await?;
                let store =
                    naoutbox_pgsql::PgOutbox::with_datasource(datasource).map_err(|error| {
                        outbox_source_error(
                            phase,
                            "outbox PostgreSQL datasource_ref is invalid",
                            error,
                        )
                    })?;
                Ok(ManagedOutbox {
                    backend: OutboxBackend::PostgreSql,
                    store: Arc::new(store),
                })
            }
            #[cfg(not(feature = "outbox-pgsql"))]
            Err(outbox_error(
                phase,
                "outbox datasource requires the PostgreSQL Outbox capability",
            ))
        }
    }
}

/// 在 UserHook 关闭后提取的写入配置。发布端与归档端仍由原计划持有，直到 Ready 或回滚。
#[derive(Default)]
struct OutboxWritePolicy {
    datasource: String,
    quotas: Option<BTreeMap<String, u64>>,
    routes: Option<BTreeMap<String, String>>,
}

impl OutboxWritePolicy {
    /// 业务作用：按已确认的数据源驱动冻结首笔写入所需的路由与配额。
    ///
    /// 参数说明：
    /// - `backend`：来自本轮受管数据源的驱动身份。
    ///
    /// 返回：策略与已冻结目录兼容时成功，后端不接受配置时阻止业务组件构造。
    fn install(self, backend: OutboxBackend) -> Result<(), naoutbox_core::OutboxStoreError> {
        match backend {
            #[cfg(feature = "outbox")]
            OutboxBackend::MySql => naoutbox_mysql::install_outbox_write_policy(
                self.quotas.unwrap_or_default(),
                self.routes.unwrap_or_default(),
            ),
            #[cfg(feature = "outbox-pgsql")]
            OutboxBackend::PostgreSql => naoutbox_pgsql::install_outbox_write_policy(
                self.quotas.unwrap_or_default(),
                self.routes.unwrap_or_default(),
            ),
        }
    }
}

/// 业务作用：在 Ready 阶段按实际后端和计划检查事件表、死信时刻及可选配额账本。
///
/// 参数说明：
/// - `outbox`：提供当前已选后端身份的句柄，本函数不通过其 store 执行检查。
/// - `datasource`：调用方保证与句柄相同的受管数据源名称，底层检查按此名称取得数据库连接。
/// - `plan`：决定是否要求配额账本或死信时间列的发布计划。
///
/// 返回：后端要求的结构满足时完成，任一连接或结构检查失败立即返回；不建表或迁移数据。
/// 这是后端定义的必要结构门禁，不是全部数据库结构与业务数据完整性的证明。
async fn verify_outbox_schema(
    outbox: &ManagedOutbox,
    datasource: &str,
    plan: &OutboxApplicationPlan,
) -> Result<(), naoutbox_core::OutboxStoreError> {
    let max_attempts = match plan.poison_policy {
        OutboxPoisonPolicy::Block => None,
        OutboxPoisonPolicy::DeadLetter {
            max_attempts,
        } => Some(max_attempts),
    };
    match outbox.backend {
        #[cfg(feature = "outbox")]
        OutboxBackend::MySql => {
            naoutbox_mysql::verify_outbox_dispatch_schema_for(
                datasource,
                max_attempts,
                plan.retention
                    .as_ref()
                    .is_some_and(|retention| retention.policy.delete_dead),
            )
            .await?;
            if plan
                .retention
                .as_ref()
                .is_some_and(|retention| !retention.policy.delete_dead)
            {
                // 保留期删除必须依赖能还原绝对时刻的列，防止旧 DATETIME 的历史时区被当前会话误解释。
                naoutbox_mysql::verify_outbox_dispatched_retention_schema_for(datasource).await?;
            }
            if plan.tenant_quotas.is_some() {
                naoutbox_mysql::verify_outbox_tenant_quota_schema_for(datasource).await?;
            }
        }
        #[cfg(feature = "outbox-pgsql")]
        OutboxBackend::PostgreSql => {
            // PostgreSQL 的清理查询始终解析两种终态时间，必须在启动投递前一并核实。
            naoutbox_pgsql::verify_outbox_dispatch_schema_for_lanes(
                datasource,
                max_attempts,
                plan.retention.as_ref().map(|retention| &retention.policy),
                plan.channels
                    .as_ref()
                    .map(|channels| channels.lanes.as_slice()),
            )
            .await?;
            if plan.tenant_quotas.is_some() {
                naoutbox_pgsql::verify_outbox_tenant_quota_schema_for(datasource).await?;
            }
        }
    }
    Ok(())
}

/// 业务作用：读取当前受管 Outbox 后端的低基数配额拒绝累计值。
///
/// 参数说明：
/// - `outbox`：用于选择后端的可选句柄，不作为数据源或租户过滤条件。
///
/// 返回：所选后端在本进程内因配额拒绝写入的累计次数；未提供句柄时为零。
/// 该值不代表单个数据源或租户的计数，也不查询持久积压或集群总量。
fn quota_rejections_total(outbox: Option<&ManagedOutbox>) -> u64 {
    match outbox.map(|outbox| outbox.backend) {
        #[cfg(feature = "outbox")]
        Some(OutboxBackend::MySql) => naoutbox_mysql::outbox_quota_rejections_total(),
        #[cfg(feature = "outbox-pgsql")]
        Some(OutboxBackend::PostgreSql) => naoutbox_pgsql::outbox_quota_rejections_total(),
        None => 0,
    }
}

macro_rules! outbox_metric {
    ($ident:ident, $name:literal, $help:literal, $kind:expr, $labels:expr) => {
        static $ident: nametrics_core::MetricDescriptor = nametrics_core::MetricDescriptor {
            name: $name,
            help: $help,
            unit: "",
            kind: $kind,
            label_names: $labels,
            histogram_bounds: &[],
        };
    };
}

outbox_metric!(
    OUTBOX_ROUNDS,
    "napp_outbox_rounds_total",
    "Dispatcher completed rounds.",
    nametrics_core::MetricKind::Counter,
    &[]
);
outbox_metric!(
    OUTBOX_PUBLISHED,
    "napp_outbox_published_total",
    "Events confirmed by the downstream publisher.",
    nametrics_core::MetricKind::Counter,
    &[]
);
outbox_metric!(
    OUTBOX_FAILED_ROUNDS,
    "napp_outbox_failed_rounds_total",
    "Dispatcher rounds ending in storage, timeout, or publish failure.",
    nametrics_core::MetricKind::Counter,
    &[]
);
outbox_metric!(
    OUTBOX_PENDING,
    "napp_outbox_pending",
    "Durable events waiting for downstream confirmation.",
    nametrics_core::MetricKind::Gauge,
    &[]
);
outbox_metric!(
    OUTBOX_DEAD,
    "napp_outbox_dead",
    "Durable events retained in the local dead-letter set.",
    nametrics_core::MetricKind::Gauge,
    &[]
);
outbox_metric!(
    OUTBOX_METRICS_SNAPSHOT_AGE,
    "napp_outbox_metrics_snapshot_age_seconds",
    "Age in seconds of the last complete durable metrics snapshot; zero before the first success.",
    nametrics_core::MetricKind::Gauge,
    &[]
);
outbox_metric!(
    OUTBOX_METRICS_REFRESH_FAILED,
    "napp_outbox_metrics_refresh_failed",
    "Whether the latest durable metrics refresh attempt failed.",
    nametrics_core::MetricKind::Gauge,
    &[]
);
outbox_metric!(
    OUTBOX_METRICS_REFRESH_FAILURES,
    "napp_outbox_metrics_refresh_failures_total",
    "Durable metrics refresh attempts ending in a storage query failure.",
    nametrics_core::MetricKind::Counter,
    &[]
);
outbox_metric!(
    OUTBOX_QUOTA_REJECTIONS,
    "napp_outbox_tenant_quota_rejections_total",
    "Appends rejected by the per-tenant in-flight quota.",
    nametrics_core::MetricKind::Counter,
    &[]
);
outbox_metric!(
    OUTBOX_RETENTION_ROUNDS,
    "napp_outbox_retention_rounds_total",
    "Retention rounds completed, including idle and contended rounds.",
    nametrics_core::MetricKind::Counter,
    &[]
);
outbox_metric!(
    OUTBOX_RETENTION_ARCHIVED,
    "napp_outbox_retention_archived_total",
    "Events confirmed archived with a verifiable receipt.",
    nametrics_core::MetricKind::Counter,
    &[]
);
outbox_metric!(
    OUTBOX_RETENTION_DELETED_DISPATCHED,
    "napp_outbox_retention_deleted_dispatched_total",
    "Dispatched rows deleted under the approved policy.",
    nametrics_core::MetricKind::Counter,
    &[]
);
outbox_metric!(
    OUTBOX_RETENTION_DELETED_DEAD,
    "napp_outbox_retention_deleted_dead_total",
    "Dead-letter rows deleted under the approved dead policy.",
    nametrics_core::MetricKind::Counter,
    &[]
);
outbox_metric!(
    OUTBOX_RETENTION_FAILED_ROUNDS,
    "napp_outbox_retention_failed_rounds_total",
    "Retention rounds ending in storage, archive, or timeout failure.",
    nametrics_core::MetricKind::Counter,
    &[]
);
outbox_metric!(
    OUTBOX_RETENTION_CLAIM_CONTENDED,
    "napp_outbox_retention_claim_contended_total",
    "Retention rounds skipped because another owner held the claim.",
    nametrics_core::MetricKind::Counter,
    &[]
);
outbox_metric!(
    OUTBOX_RETENTION_BUDGET_EXHAUSTED,
    "napp_outbox_retention_budget_exhausted_total",
    "Retention rounds ended by budget before candidates were fully processed.",
    nametrics_core::MetricKind::Counter,
    &[]
);
outbox_metric!(
    OUTBOX_RETENTION_OLDEST_AGE,
    "napp_outbox_retention_oldest_candidate_age_ms",
    "Age of the oldest retention candidate observed in the latest round.",
    nametrics_core::MetricKind::Gauge,
    &[]
);
outbox_metric!(
    OUTBOX_RETENTION_LOCK_CONTENTION,
    "napp_outbox_retention_lock_contention_total",
    "Rounds yielded because disposal statements encountered row-lock contention.",
    nametrics_core::MetricKind::Counter,
    &[]
);
outbox_metric!(
    OUTBOX_RETENTION_CANDIDATE_DEFERRED,
    "napp_outbox_retention_candidate_deferred_total",
    "Retention rounds deferred because a candidate changed before deletion.",
    nametrics_core::MetricKind::Counter,
    &[]
);
outbox_metric!(
    OUTBOX_RETENTION_COMMIT_UNCERTAIN,
    "napp_outbox_retention_commit_uncertain_total",
    "Rounds whose deletion commit acknowledgement could not be confirmed.",
    nametrics_core::MetricKind::Counter,
    &[]
);
outbox_metric!(
    OUTBOX_RETENTION_INTERVAL,
    "napp_outbox_retention_interval_ms",
    "Configured pause between retention rounds.",
    nametrics_core::MetricKind::Gauge,
    &[]
);
outbox_metric!(
    OUTBOX_RETENTION_LAST_SUCCESS,
    "napp_outbox_retention_last_success_ms",
    "Epoch milliseconds of the last successful retention round.",
    nametrics_core::MetricKind::Gauge,
    &[]
);
outbox_metric!(
    OUTBOX_LANE_PUBLISHED,
    "napp_outbox_lane_published_total",
    "Events confirmed by the downstream publisher in one frozen channel lane.",
    nametrics_core::MetricKind::Counter,
    &["channel"]
);
outbox_metric!(
    OUTBOX_LANE_FAILED,
    "napp_outbox_lane_failed_rounds_total",
    "Failed dispatcher rounds in one frozen channel lane.",
    nametrics_core::MetricKind::Counter,
    &["channel"]
);
outbox_metric!(
    OUTBOX_LANE_HEALTHY,
    "napp_outbox_lane_healthy",
    "Whether the latest round in one frozen channel lane was healthy.",
    nametrics_core::MetricKind::Gauge,
    &["channel"]
);
outbox_metric!(
    OUTBOX_LANE_PENDING,
    "napp_outbox_lane_pending",
    "Durable events waiting in one frozen channel lane.",
    nametrics_core::MetricKind::Gauge,
    &["channel"]
);

const OUTBOX_AGE_EVENT_TYPES: [&str; 3] = ["saga.command", "saga.result", "saga.start.requested"];
static OUTBOX_EVENT_AGE: nametrics_core::MetricDescriptor = nametrics_core::MetricDescriptor {
    name: "napp_outbox_oldest_pending_age_seconds",
    help: "按固定 Saga 事件合同观测最老未确认事件的排队时间。",
    unit: "seconds",
    kind: nametrics_core::MetricKind::Gauge,
    label_names: &["event_type"],
    histogram_bounds: &[],
};

/// 无 label 的 Outbox family 数;快照对每个 family 恒产一条,是预算的固定项。
const OUTBOX_FIXED_METRIC_SERIES: usize = 24;
/// 每个冻结 channel lane 的 family 数(published/failed/healthy/pending);预算按 lane 数线性扩展。
const OUTBOX_LANE_METRIC_SERIES: usize = 4;

static OUTBOX_DESCRIPTORS: [&nametrics_core::MetricDescriptor; 27] = [
    &OUTBOX_EVENT_AGE,
    &OUTBOX_ROUNDS,
    &OUTBOX_PUBLISHED,
    &OUTBOX_FAILED_ROUNDS,
    &OUTBOX_PENDING,
    &OUTBOX_DEAD,
    &OUTBOX_METRICS_SNAPSHOT_AGE,
    &OUTBOX_METRICS_REFRESH_FAILED,
    &OUTBOX_METRICS_REFRESH_FAILURES,
    &OUTBOX_QUOTA_REJECTIONS,
    &OUTBOX_RETENTION_ROUNDS,
    &OUTBOX_RETENTION_ARCHIVED,
    &OUTBOX_RETENTION_DELETED_DISPATCHED,
    &OUTBOX_RETENTION_DELETED_DEAD,
    &OUTBOX_RETENTION_FAILED_ROUNDS,
    &OUTBOX_RETENTION_CLAIM_CONTENDED,
    &OUTBOX_RETENTION_BUDGET_EXHAUSTED,
    &OUTBOX_RETENTION_OLDEST_AGE,
    &OUTBOX_RETENTION_LOCK_CONTENTION,
    &OUTBOX_RETENTION_CANDIDATE_DEFERRED,
    &OUTBOX_RETENTION_COMMIT_UNCERTAIN,
    &OUTBOX_RETENTION_INTERVAL,
    &OUTBOX_RETENTION_LAST_SUCCESS,
    &OUTBOX_LANE_PUBLISHED,
    &OUTBOX_LANE_FAILED,
    &OUTBOX_LANE_HEALTHY,
    &OUTBOX_LANE_PENDING,
];

#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
/// 业务作用：承载 Outbox dispatcher 的轮询、退避、单轮预算、批次与摘流配置。
struct OutboxSettings {
    /// 未在计划中显式覆盖时使用的规范数据源名称。
    datasource_ref: String,
    /// 健康轮次后的最大等待毫秒数；本进程提交通知可以提前唤醒。
    poll_interval_ms: u64,
    /// 故障轮次后的退避毫秒数，不因新事件提交提前结束。
    error_backoff_ms: u64,
    /// 单轮投递的等待预算毫秒数，不代表超时后外部副作用已经撤销。
    operation_timeout_ms: u64,
    /// 单轮最多处理的事件行数，约束本轮工作量。
    batch_size: u32,
    /// 就绪贡献连续失败达到该次数后影响整体接流。
    failure_threshold: u32,
}

impl Default for OutboxSettings {
    /// 业务作用：提供不会忙循环且单轮工作量有界的 Outbox 运行参数。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：500ms 轮询、1s 故障退避、5s 单轮预算、100 行批次和三次失败摘流。
    fn default() -> Self {
        Self {
            datasource_ref: crate::db::DEFAULT_DATASOURCE.to_owned(),
            poll_interval_ms: DEFAULT_POLL_INTERVAL_MS,
            error_backoff_ms: DEFAULT_ERROR_BACKOFF_MS,
            operation_timeout_ms: DEFAULT_OPERATION_TIMEOUT_MS,
            batch_size: DEFAULT_BATCH_SIZE,
            failure_threshold: 3,
        }
    }
}

/// 业务作用：明确 Outbox 首个毒丸是否允许让出有序投递通道。
///
/// 默认 `Block` 保持严格顺序并等待人工处置；`DeadLetter` 是显式可用性让步，达到预算后把毒丸留在
/// 数据库死信集合，并允许后续事件继续投递。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutboxPoisonPolicy {
    /// 首个失败事件持续阻塞后续事件，不自动改变持久化事实。
    Block,
    /// 同一事件达到正数失败预算后进入数据库死信集合。
    DeadLetter {
        /// 标记死信前允许的失败轮次。
        max_attempts: u32,
    },
}

/// 业务作用：描述一个受管数据源的 Outbox 发布计划；同一应用内数据源必须唯一。
///
/// 发布端负责把事件映射到 Kafka、Redis Streams 或其它下游；组件只负责持久化轮询和生命周期，
/// 因而 Outbox 可以脱离 Saga 独立使用。
pub struct OutboxApplicationPlan {
    /// 可选数据源覆盖，省略时按运行参数中的数据源绑定写入与投递。
    datasource_ref: Option<String>,
    /// 默认发布端，必须以真实下游确认作为成功条件。
    publisher: Arc<dyn OutboxPublisher + Send + Sync>,
    /// 首个失败事件继续阻塞或达到次数后进入死信的明确选择。
    poison_policy: OutboxPoisonPolicy,
    /// 显式批准的保留清理计划；缺省不启动删除循环。
    retention: Option<OutboxRetentionPlan>,
    /// 显式启用的通道划分与固定路由；缺省使用未分片投递。
    channels: Option<OutboxChannelPlan>,
    /// 可选进程级租户在途上限，不能与多数据源计划同时启用。
    tenant_quotas: Option<std::collections::BTreeMap<String, u64>>,
}

/// 业务作用：冻结多通道分片子计划——路由与 lane 集合在 UserHook 一次提交，Prepare
/// 安装进程级写入路由，Ready 按 lane 拆分 dispatcher 所有权。
///
/// 分片是显式 opt-in：未提交本计划时保持单一 `global` lane 的未分片 dispatcher，
/// 升级不会静默开启并行发布。
pub struct OutboxChannelPlan {
    /// 聚合类型到通道的冻结写侧映射，未列出的类型使用 global。
    routes: std::collections::BTreeMap<String, String>,
    /// 为每个通道创建独立 dispatcher 的唯一名称集合，包含默认通道。
    lanes: Vec<String>,
}

/// 业务作用：单个 lane 的进程级观测状态，区分"某个领域停摆"与"整个 dispatcher 退出"。
pub(crate) struct LaneRuntime {
    /// 启动冻结的通道名，作为有限指标标签而非运行期事件输入。
    channel: String,
    /// 本通道从成功返回的投递报告累计的已确认事件数。
    published: AtomicU64,
    /// 本通道发生存储、发布失败或等待超时的轮次数。
    failed_rounds: AtomicU64,
    /// 最近一轮健康状态，创建时为 true，停机时置为 false；不证明已完成首轮投递。
    healthy: AtomicBool,
    /// 最近一次持久指标刷新读到的积压，不随每次发布实时调整。
    pending: AtomicU64,
}

impl LaneRuntime {
    /// 业务作用：读取 lane 名，作为按 lane 指标的有界标签值。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：lane 名切片。
    pub(crate) fn channel_name(&self) -> &str {
        &self.channel
    }

    /// 业务作用：读取本 lane 已获下游确认的事件累计数。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：本 lane 的发布累计值。
    pub(crate) fn published_total(&self) -> u64 {
        self.published.load(Ordering::Relaxed)
    }

    /// 业务作用：读取本 lane 的失败轮次，定位单领域停摆。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：本 lane 的失败轮次累计。
    pub(crate) fn failed_rounds_total(&self) -> u64 {
        self.failed_rounds.load(Ordering::Relaxed)
    }

    /// 业务作用：读取本通道对整体就绪裁决的当前健康标记。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：创建后初始为 true，此后随投递轮次结果更新，停机时为 false；不能单凭 true 判断首轮已完成。
    pub(crate) fn is_healthy(&self) -> bool {
        self.healthy.load(Ordering::Relaxed)
    }

    /// 业务作用：读取最近一次观测的 lane 持久化积压。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：指标出口最近一次查询到的未确认事件数。
    fn pending_count(&self) -> u64 {
        self.pending.load(Ordering::Relaxed)
    }
}

/// 业务作用：冻结受管 Outbox 的保留清理子计划——策略、归档端与轮询节奏在 UserHook
/// 一次提交，Ready 前完成全部校验，没有已批准策略就没有清理任务。
pub struct OutboxRetentionPlan {
    /// 已校验的保留期限、删除权限和单轮执行预算。
    policy: OutboxRetentionPolicy,
    /// 可选归档端；策略要求归档时必须在删除前取得有效收据。
    archive: Option<crate::future::StartupCleanup<Arc<dyn OutboxArchive + Send + Sync>>>,
    /// 清理轮次之间的固定等待毫秒数，失败不缩短间隔。
    interval_ms: u64,
}

impl OutboxApplicationPlan {
    /// 业务作用：创建默认严格保序的受管发布计划。
    ///
    /// 参数说明：
    /// - `publisher`：线程安全的下游发布端；成功必须代表下游已经确认接收。
    ///
    /// 返回：使用 `Block` 毒丸策略的计划。
    pub fn new<P>(publisher: Arc<P>) -> Self
    where
        P: OutboxPublisher + Send + Sync + 'static,
    {
        Self {
            datasource_ref: None,
            publisher: Arc::new(pending_publisher(publisher)),
            poison_policy: OutboxPoisonPolicy::Block,
            retention: None,
            channels: None,
            tenant_quotas: None,
        }
    }

    /// 业务作用：把发布计划精确绑定到一个命名 datasource，供多事务域服务启动独立 dispatcher。
    ///
    /// 参数说明：
    /// - `datasource_ref`：`datasource_ref` 是 Application datasource catalog 中的规范名称。
    ///
    /// 返回：名称合法且首次绑定时返回计划；重复或非法引用返回配置错误。
    pub fn with_datasource_ref(
        mut self,
        datasource_ref: impl Into<String>,
    ) -> ApplicationResult<Self> {
        if self.datasource_ref.is_some() {
            return Err(outbox_error(
                ApplicationPhase::UserHook,
                "outbox plan datasource can be configured only once",
            ));
        }
        let datasource_ref = datasource_ref.into();
        natx_core::DatasourceRef::new(&datasource_ref).map_err(|error| {
            outbox_source_error(
                ApplicationPhase::UserHook,
                "outbox plan datasource_ref is invalid",
                error,
            )
        })?;
        self.datasource_ref = Some(datasource_ref);
        Ok(self)
    }

    /// 业务作用：提交每租户在飞事件配额——限制单租户挤占 Outbox 积压容量的显式 opt-in。
    ///
    /// Prepare 时安装为进程级冻结配额，列出的租户在受信 append 事务内原子预留、投递/死信
    /// 裁决时同事务释放,未列出的租户不记账不设限。**把某租户纳入配额前,该租户全部
    /// 写入必须已改走受信上下文入口**,否则释放路径会造成账本漂移(由有界对账收敛)。
    ///
    /// 参数说明：
    /// - `quotas`：租户到在飞事件上限的冻结映射。MySQL 的 `0` 表示禁止新增，PostgreSQL 要求正数。
    ///
    /// 返回：租户名合法且首次提交时返回自身，重复提交或名称越界返回 UserHook 错误。后端上限在 Prepare 核对。
    pub fn with_tenant_quotas(
        mut self,
        quotas: std::collections::BTreeMap<String, u64>,
    ) -> ApplicationResult<Self> {
        if self.tenant_quotas.is_some() {
            return Err(outbox_error(
                ApplicationPhase::UserHook,
                "outbox tenant quotas can be configured only once",
            ));
        }
        for tenant in quotas.keys() {
            if tenant.is_empty() || tenant.len() > 256 || tenant.chars().any(char::is_control) {
                return Err(outbox_error(
                    ApplicationPhase::UserHook,
                    "outbox tenant quotas require bounded tenant names",
                ));
            }
        }
        self.tenant_quotas = Some(quotas);
        Ok(self)
    }

    /// 业务作用：为计划附加多通道分片子计划——显式 opt-in 改变停摆半径，不改变投递
    /// 不变量（每 lane 仍是"成功前缀才标记"，`Block` 语义不变）。
    ///
    /// 校验在 UserHook 立即执行：lane 名与路由目标必须 canonical、路由目标必须落在
    /// lane 集合内、lane 集合必须包含默认 `global` lane（未路由类型的归属）。启用后
    /// 同库不得再运行未分片 dispatcher——本组件内部自动切换，跨进程部署纪律见迁移说明。
    ///
    /// 参数说明：
    /// - `routes`：aggregate_type 到 lane 名的冻结映射；未列出的类型归入 `global`。
    /// - `lanes`：本进程要运行的 lane 集合（含 `global`）。
    ///
    /// 返回：校验通过返回更新后的计划；任何不自洽返回 UserHook 配置错误。
    pub fn with_channel_lanes(
        mut self,
        routes: std::collections::BTreeMap<String, String>,
        lanes: Vec<String>,
    ) -> ApplicationResult<Self> {
        if lanes.is_empty() {
            return Err(outbox_error(
                ApplicationPhase::UserHook,
                "outbox channel plan requires at least one lane",
            ));
        }
        let mut seen = std::collections::BTreeSet::new();
        for lane in &lanes {
            if !valid_channel_name(lane) {
                return Err(outbox_error(
                    ApplicationPhase::UserHook,
                    "outbox lane names must be canonical identifiers",
                ));
            }
            if !seen.insert(lane.as_str()) {
                return Err(outbox_error(
                    ApplicationPhase::UserHook,
                    "outbox lanes must be unique",
                ));
            }
        }
        if !seen.contains(DEFAULT_CHANNEL) {
            // 未路由类型都会落入默认 lane;不服务它就会留下永远无人投递的行。
            return Err(outbox_error(
                ApplicationPhase::UserHook,
                "outbox lanes must include the default 'global' lane",
            ));
        }
        for (aggregate_type, channel) in &routes {
            if aggregate_type.is_empty()
                || aggregate_type.len() > 128
                || !valid_channel_name(channel)
            {
                return Err(outbox_error(
                    ApplicationPhase::UserHook,
                    "outbox channel routes must be canonical",
                ));
            }
            if !seen.contains(channel.as_str()) {
                return Err(outbox_error(
                    ApplicationPhase::UserHook,
                    "outbox channel routes must target a declared lane",
                ));
            }
        }
        self.channels = Some(OutboxChannelPlan {
            routes,
            lanes,
        });
        Ok(self)
    }

    /// 业务作用：为计划附加保留清理子计划——执行器绝不从"开启了 Outbox"推断保留期，
    /// 未调用本方法就没有任何删除。
    ///
    /// 校验在 UserHook 立即执行、Ready 前 fail-closed：策略值不自洽、`archive_required`
    /// 或 `delete_dead` 缺归档端、清理间隔越界都拒绝启动，不做"自动修正"。
    ///
    /// 参数说明：
    /// - `policy`：已获治理批准并冻结的保留策略。
    /// - `interval_ms`：两轮清理之间的间隔（1s..=1h）；清理是低频治理动作，不是热路径。
    /// - `archive`：归档端；策略要求收据时必须提供。
    ///
    /// 返回：校验通过返回更新后的计划；配置不自洽时返回 UserHook 错误，归档端释放异常独立记录。
    pub fn with_retention(
        mut self,
        policy: OutboxRetentionPolicy,
        interval_ms: u64,
        archive: Option<Arc<dyn OutboxArchive + Send + Sync>>,
    ) -> ApplicationResult<Self> {
        // 归档端由业务实现；拒绝策略和回滚计划都必须先保留原错误与后续停机步骤。
        let archive = archive.map(|archive| {
            crate::future::StartupCleanup::new(
                archive,
                ComponentId::Outbox,
                ApplicationPhase::UserHook,
                "releasing an Outbox archive",
            )
        });
        if let Err(reason) = policy.validate() {
            return Err(outbox_error(
                ApplicationPhase::UserHook,
                format!("outbox retention policy is invalid: {reason}"),
            ));
        }
        if (policy.archive_required || policy.delete_dead) && archive.is_none() {
            return Err(outbox_error(
                ApplicationPhase::UserHook,
                "outbox retention policy requires an archive target",
            ));
        }
        if !(1_000..=3_600_000).contains(&interval_ms) {
            return Err(outbox_error(
                ApplicationPhase::UserHook,
                "outbox retention interval must be within 1s..=1h",
            ));
        }
        self.retention = Some(OutboxRetentionPlan {
            policy,
            archive,
            interval_ms,
        });
        Ok(self)
    }

    /// 业务作用：显式允许毒丸达到预算后进入死信集合，避免永久阻塞后续事件。
    ///
    /// MySQL 的全表和按 lane 投递均需可空的 `dead_at` 列，即使未启用保留清理，缺列也会拒绝 Ready。
    ///
    /// 参数说明：
    /// - `max_attempts`：同一首个失败事件进入死信前的正数失败轮次。
    ///
    /// 返回：预算有效时返回更新后的计划；零预算返回 UserHook 配置错误。
    pub fn dead_letter_after(mut self, max_attempts: u32) -> ApplicationResult<Self> {
        if max_attempts == 0 {
            return Err(outbox_error(
                ApplicationPhase::UserHook,
                "outbox dead-letter attempts must be greater than zero",
            ));
        }
        self.poison_policy = OutboxPoisonPolicy::DeadLetter {
            max_attempts,
        };
        Ok(self)
    }
}

/// 业务作用：提供 Outbox 当前累计投递状态的低基数快照。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OutboxSnapshot {
    /// 投递轮次累计值，包含空轮次、返回错误与等待超时。
    rounds: u64,
    /// 已返回投递报告中的确认事件累计值，不包含结果不明轮次的推测值。
    published: u64,
    /// 发布、存储或单轮超时导致的失败轮次数。
    failed_rounds: u64,
    /// 已结束清理轮次数，包含空轮、竞争让路和失败。
    retention_rounds: u64,
    /// 已返回清理报告中确认取得归档收据的事件累计值。
    retention_archived: u64,
    /// 已返回清理报告中确认删除的已投递行数。
    retention_deleted_dispatched: u64,
    /// 已返回清理报告中经批准并确认删除的死信行数。
    retention_deleted_dead: u64,
    /// 清理失败轮次数，包含提交不确定，不包含单独记录的行锁竞争。
    retention_failed_rounds: u64,
    /// 因其他持有者占用清理 claim 而让路的轮次数。
    retention_claim_contended: u64,
    /// 未处理完候选即耗尽清理预算的轮次数，不刷新最近成功时刻。
    retention_budget_exhausted: u64,
    /// 最近一次清理报告中的最老候选年龄毫秒数，尚无报告或无候选时为零。
    retention_oldest_candidate_age_ms: u64,
    /// 因行锁等待超时或死锁让路的清理轮次数。
    retention_lock_contention: u64,
    /// 删除复验发现候选变化，保留源行待重新裁决的轮数。
    retention_candidate_deferred: u64,
    /// 已发送提交但未确认结果的清理轮次数，不计入已确认删除数。
    retention_commit_uncertain: u64,
    /// 清理循环记录的固定间隔毫秒数，未运行清理时为零。
    retention_interval_ms: u64,
    /// 最近完成候选或确认无候选的清理轮起始 epoch 毫秒；零表示尚无成功记录。
    retention_last_success_ms: u64,
}

impl OutboxSnapshot {
    /// 业务作用：读取当前进程已完成的 dispatcher 轮次。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：包含空轮次与失败轮次的累计值。
    pub fn rounds(self) -> u64 {
        self.rounds
    }

    /// 业务作用：读取当前进程已获得下游确认的事件累计数。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：不包含仍待投递或已进入死信集合的事件数。
    pub fn published(self) -> u64 {
        self.published
    }

    /// 业务作用：读取发生存储错误、超时或发布失败的 dispatcher 轮次。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：进程启动以来的累计失败轮次。
    pub fn failed_rounds(self) -> u64 {
        self.failed_rounds
    }

    /// 业务作用：读取保留清理已完成的轮次（含空轮次与竞争让路轮次）。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：进程启动以来的累计清理轮次；未配置保留计划时恒为 0。
    pub fn retention_rounds(self) -> u64 {
        self.retention_rounds
    }

    /// 业务作用：读取已取得可复验归档收据的事件累计数。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：真实写入或收据重查确认的累计值。
    pub fn retention_archived(self) -> u64 {
        self.retention_archived
    }

    /// 业务作用：读取按保留策略删除的已投递行累计数。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：已提交 DELETE 的行数。
    pub fn retention_deleted_dispatched(self) -> u64 {
        self.retention_deleted_dispatched
    }

    /// 业务作用：读取按独立批准清理的死信行累计数。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：已提交 DELETE 的死信行数。
    pub fn retention_deleted_dead(self) -> u64 {
        self.retention_deleted_dead
    }

    /// 业务作用：读取保留清理失败轮次，长期增长即"严格治理 degraded"信号。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：存储、归档或超时导致的失败轮次累计。
    pub fn retention_failed_rounds(self) -> u64 {
        self.retention_failed_rounds
    }

    /// 业务作用：读取 retention claim 竞争让路的轮次，观察多副本清理互斥。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：claim 已被其它 owner 持有的轮次累计。
    pub fn retention_claim_contended(self) -> u64 {
        self.retention_claim_contended
    }

    /// 业务作用：读取因预算耗尽而未走完候选的清理轮累计——它们不刷新"最近成功"。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：预算耗尽轮累计值。
    pub fn retention_budget_exhausted(self) -> u64 {
        self.retention_budget_exhausted
    }

    /// 业务作用：读取删除/处置语句因行锁竞争(锁等待超时/死锁)让路的轮次累计。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：锁竞争轮累计值。
    pub fn retention_lock_contention(self) -> u64 {
        self.retention_lock_contention
    }

    /// 业务作用：读取因候选变化而延期的清理轮数。
    /// 参数说明: 无。
    /// 返回：进程内已观察到的候选延期累计值。
    pub fn retention_candidate_deferred(self) -> u64 {
        self.retention_candidate_deferred
    }

    /// 业务作用：读取删除事务已发出 COMMIT、但数据库应答无法确认的轮次累计。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：提交不确定轮次累计值；这些轮次同时计入 retention 失败总数，但不会计入
    /// 已确认删除数或刷新最近成功时刻。
    pub fn retention_commit_uncertain(self) -> u64 {
        self.retention_commit_uncertain
    }

    /// 业务作用：读取清理循环的固定间隔——失败不缩短,它就是可观测的退避量。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：两轮之间的间隔毫秒。
    pub fn retention_interval_ms(self) -> u64 {
        self.retention_interval_ms
    }

    /// 业务作用：读取最近一轮观察到的最老清理候选年龄——候选长期滞留的直接证据。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：最老候选年龄毫秒;本轮无候选为 0。
    pub fn retention_oldest_candidate_age_ms(self) -> u64 {
        self.retention_oldest_candidate_age_ms
    }

    /// 业务作用：读取最近一轮成功清理的时刻，服务"最后成功时刻"告警。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：epoch 毫秒；0 表示从未成功（或未配置保留计划）。
    pub fn retention_last_success_ms(self) -> u64 {
        self.retention_last_success_ms
    }
}

/// 业务作用：提供 Ready 后的 Outbox 只读能力，不授予替换 publisher 或停止 dispatcher 的权限。
#[derive(Clone)]
pub struct OutboxHandle {
    /// 供只读查询的共享状态，保留句柄不授予修改发布计划或阻止停机的权限。
    pub(crate) state: Arc<OutboxRuntimeState>,
}

impl OutboxHandle {
    /// 业务作用：读取当前数据库仍等待发布的事件数。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：组件 Ready 时返回持久化积压；停机或数据库失败返回统一错误。
    pub async fn pending_count(&self) -> ApplicationResult<u64> {
        self.state.ensure_ready()?;
        let mut total = 0u64;
        for outbox in self.state.outboxes()?.into_values() {
            let count = outbox.pending_count().await.map_err(|error| {
                outbox_source_error(
                    ApplicationPhase::Running,
                    "outbox pending count failed",
                    error,
                )
            })?;
            total = total.saturating_add(count);
        }
        Ok(total)
    }

    /// 业务作用：读取数据库中保留的 Outbox 死信事件数。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：组件 Ready 时返回死信累计值；停机或数据库失败返回统一错误。
    pub async fn dead_count(&self) -> ApplicationResult<u64> {
        self.state.ensure_ready()?;
        let mut total = 0u64;
        for outbox in self.state.outboxes()?.into_values() {
            let count = outbox.dead_count().await.map_err(|error| {
                outbox_source_error(ApplicationPhase::Running, "outbox dead count failed", error)
            })?;
            total = total.saturating_add(count);
        }
        Ok(total)
    }

    /// 业务作用：读取不含事件正文和业务身份的进程级投递计数。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：组件 Ready 时返回原子快照；停机或尚未发布时返回阶段错误。
    pub fn snapshot(&self) -> ApplicationResult<OutboxSnapshot> {
        self.state.ensure_ready()?;
        Ok(self.state.snapshot())
    }

    /// 业务作用：导出 Outbox 串行通道的积压、死信和 dispatcher 进程计数，区分空闲、下游故障与毒丸停摆。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：组件 Ready 时返回无业务标签的 Prometheus 文本；持久化查询失败时保留 last-good
    /// 数据，并用刷新失败与快照年龄指标公开其可信边界；停机或尚未 Ready 时返回统一错误。
    pub async fn render_prometheus(&self) -> ApplicationResult<String> {
        let snapshot = self.snapshot()?;
        // 单一持久化源不可决定整个指标出口的可用性；失败状态已进入同一快照供告警判断。
        let _ = refresh_metrics(&self.state).await;
        let pending = self.state.metrics_pending.load(Ordering::Relaxed);
        let dead = self.state.metrics_dead.load(Ordering::Relaxed);
        let snapshot_age = self.state.metrics_snapshot_age_seconds();
        let refresh_failed = u8::from(self.state.metrics_refresh_failed.load(Ordering::Acquire));
        let refresh_failures = self.state.metrics_refresh_failures.load(Ordering::Relaxed);
        // 拒绝计数来自当前后端 adapter 的进程内累计:低基数、不携带租户标签,
        // 精确租户用量只经受鉴权管理查询返回。
        let quota_rejections = self
            .state
            .outboxes
            .get()
            .and_then(|outboxes| outboxes.values().next())
            .map_or(0, |outbox| quota_rejections_total(Some(outbox)));
        // lane 标签值来自 Ready 时冻结的 lane 集合,基数有界;未分片时不输出 lane 行。
        let mut lane_lines = String::new();
        lane_lines.push_str("# TYPE napp_outbox_oldest_pending_age_seconds gauge\n");
        for (index, event_type) in OUTBOX_AGE_EVENT_TYPES.iter().enumerate() {
            lane_lines.push_str(&format!(
                "napp_outbox_oldest_pending_age_seconds{{event_type=\"{event_type}\"}} {}\n",
                self.state.metrics_event_age_ms[index].load(Ordering::Relaxed) as f64 / 1000.0
            ));
        }

        for lane in self.state.lanes() {
            let lane_pending = lane.pending_count();
            lane_lines.push_str(&format!(
                "napp_outbox_lane_published_total{{channel=\"{channel}\"}} {published}\n\
                 napp_outbox_lane_failed_rounds_total{{channel=\"{channel}\"}} {failed}\n\
                 napp_outbox_lane_healthy{{channel=\"{channel}\"}} {healthy}\n\
                 napp_outbox_lane_pending{{channel=\"{channel}\"}} {lane_pending}\n",
                channel = lane.channel_name(),
                published = lane.published_total(),
                failed = lane.failed_rounds_total(),
                healthy = u8::from(lane.is_healthy()),
            ));
        }
        Ok(format!(
            "# HELP napp_outbox_rounds_total Dispatcher completed rounds.\n\
             # TYPE napp_outbox_rounds_total counter\n\
             napp_outbox_rounds_total {}\n\
             # HELP napp_outbox_published_total Events confirmed by the downstream publisher.\n\
             # TYPE napp_outbox_published_total counter\n\
             napp_outbox_published_total {}\n\
             # HELP napp_outbox_failed_rounds_total Dispatcher rounds ending in storage, timeout, or publish failure.\n\
             # TYPE napp_outbox_failed_rounds_total counter\n\
             napp_outbox_failed_rounds_total {}\n\
             # HELP napp_outbox_pending Durable events waiting for downstream confirmation.\n\
             # TYPE napp_outbox_pending gauge\n\
             napp_outbox_pending {pending}\n\
             # HELP napp_outbox_dead Durable events retained in the local dead-letter set.\n\
             # TYPE napp_outbox_dead gauge\n\
             napp_outbox_dead {dead}\n\
             # HELP napp_outbox_metrics_snapshot_age_seconds Age in seconds of the last complete durable metrics snapshot (0 before the first success).\n\
             # TYPE napp_outbox_metrics_snapshot_age_seconds gauge\n\
             napp_outbox_metrics_snapshot_age_seconds {snapshot_age}\n\
             # HELP napp_outbox_metrics_refresh_failed Whether the latest durable metrics refresh attempt failed.\n\
             # TYPE napp_outbox_metrics_refresh_failed gauge\n\
             napp_outbox_metrics_refresh_failed {refresh_failed}\n\
             # HELP napp_outbox_metrics_refresh_failures_total Durable metrics refresh attempts ending in a storage query failure.\n\
             # TYPE napp_outbox_metrics_refresh_failures_total counter\n\
             napp_outbox_metrics_refresh_failures_total {refresh_failures}\n\
             # HELP napp_outbox_tenant_quota_rejections_total Appends rejected by the per-tenant in-flight quota (no tenant labels; exact usage is an authorized management query).\n\
             # TYPE napp_outbox_tenant_quota_rejections_total counter\n\
             napp_outbox_tenant_quota_rejections_total {quota_rejections}\n\
             # HELP napp_outbox_retention_rounds_total Retention rounds completed (including idle and contended).\n\
             # TYPE napp_outbox_retention_rounds_total counter\n\
             napp_outbox_retention_rounds_total {}\n\
             # HELP napp_outbox_retention_archived_total Events confirmed archived with a verifiable receipt.\n\
             # TYPE napp_outbox_retention_archived_total counter\n\
             napp_outbox_retention_archived_total {}\n\
             # HELP napp_outbox_retention_deleted_dispatched_total Dispatched rows deleted under the approved policy.\n\
             # TYPE napp_outbox_retention_deleted_dispatched_total counter\n\
             napp_outbox_retention_deleted_dispatched_total {}\n\
             # HELP napp_outbox_retention_deleted_dead_total Dead-letter rows deleted under the approved dead policy.\n\
             # TYPE napp_outbox_retention_deleted_dead_total counter\n\
             napp_outbox_retention_deleted_dead_total {}\n\
             # HELP napp_outbox_retention_failed_rounds_total Retention rounds ending in storage, archive, or timeout failure.\n\
             # TYPE napp_outbox_retention_failed_rounds_total counter\n\
             napp_outbox_retention_failed_rounds_total {}\n\
             # HELP napp_outbox_retention_claim_contended_total Retention rounds skipped because another owner held the claim.\n\
             # TYPE napp_outbox_retention_claim_contended_total counter\n\
             napp_outbox_retention_claim_contended_total {}\n\
             # HELP napp_outbox_retention_budget_exhausted_total Retention rounds ended by budget before candidates were fully processed (these do not refresh last-success).\n\
             # TYPE napp_outbox_retention_budget_exhausted_total counter\n\
             napp_outbox_retention_budget_exhausted_total {}\n\
             # HELP napp_outbox_retention_oldest_candidate_age_ms Age of the oldest retention candidate observed in the latest round (0 = none).\n\
             # TYPE napp_outbox_retention_oldest_candidate_age_ms gauge\n\
             napp_outbox_retention_oldest_candidate_age_ms {}\n\
             # HELP napp_outbox_retention_lock_contention_total Rounds deferred because eligible rows could not be locked or storage reported a lock conflict.\n\
             # TYPE napp_outbox_retention_lock_contention_total counter\n\
             napp_outbox_retention_lock_contention_total {}\n\
             # HELP napp_outbox_retention_candidate_deferred_total Rounds deferred because a candidate changed before deletion.\n\
             # TYPE napp_outbox_retention_candidate_deferred_total counter\n\
             napp_outbox_retention_candidate_deferred_total {}\n\
             # HELP napp_outbox_retention_commit_uncertain_total Rounds whose deletion COMMIT was sent but acknowledgement could not be confirmed.\n\
             # TYPE napp_outbox_retention_commit_uncertain_total counter\n\
             napp_outbox_retention_commit_uncertain_total {}\n\
             # HELP napp_outbox_retention_interval_ms Configured pause between retention rounds (fixed; failures never shorten it).\n\
             # TYPE napp_outbox_retention_interval_ms gauge\n\
             napp_outbox_retention_interval_ms {}\n\
             # HELP napp_outbox_retention_last_success_ms Epoch milliseconds of the last successful retention round (0 = never).\n\
             # TYPE napp_outbox_retention_last_success_ms gauge\n\
             napp_outbox_retention_last_success_ms {}\n{lane_lines}",
            snapshot.rounds,
            snapshot.published,
            snapshot.failed_rounds,
            snapshot.retention_rounds,
            snapshot.retention_archived,
            snapshot.retention_deleted_dispatched,
            snapshot.retention_deleted_dead,
            snapshot.retention_failed_rounds,
            snapshot.retention_claim_contended,
            snapshot.retention_budget_exhausted,
            snapshot.retention_oldest_candidate_age_ms,
            snapshot.retention_lock_contention,
            snapshot.retention_candidate_deferred,
            snapshot.retention_commit_uncertain,
            snapshot.retention_interval_ms,
            snapshot.retention_last_success_ms
        ))
    }
}

/// 业务作用：保存 Outbox 计划、生命周期门禁、累计计数和最近一份完整持久化指标快照。
pub(crate) struct OutboxRuntimeState {
    /// UserHook 提交、Ready 一次性取走的计划集合，None 表示已消费。
    pending: Mutex<Option<Vec<OutboxApplicationPlan>>>,
    /// 按数据源隔离的精确事件发布规则，Ready 取走后绑定到原计划。
    routes: Mutex<BTreeMap<String, PublisherRoutes>>,
    /// Ready 开始消费计划后永久封口，拒绝晚到的计划与发布规则。
    sealed: AtomicBool,
    /// 能力访问门禁：0 未就绪、1 已就绪、2 已停止。
    lifecycle: AtomicU8,
    /// Ready 门禁、dispatcher、retention 与指标查询共用的命名 datasource Outbox。
    outboxes: OnceLock<BTreeMap<String, ManagedOutbox>>,
    /// 所有数据源及通道已经结束的投递轮次数，包含失败和空轮次。
    rounds: AtomicU64,
    /// 从返回的投递报告累计确认事件，不对超时轮次补记推测值。
    published: AtomicU64,
    /// 投递报告有失败、存储返回错误或等待超时的轮次数。
    failed_rounds: AtomicU64,
    /// 清理执行器已经返回的轮次数，包含错误与竞争让路。
    retention_rounds: AtomicU64,
    /// 清理报告确认取得有效归档收据的累计事件数。
    retention_archived: AtomicU64,
    /// 清理报告确认已提交删除的已投递事件数。
    retention_deleted_dispatched: AtomicU64,
    /// 清理报告确认经批准删除的死信事件数。
    retention_deleted_dead: AtomicU64,
    /// 清理错误累计，包含提交结果不明，行锁竞争单独计数。
    retention_failed_rounds: AtomicU64,
    /// 清理 claim 由其他持有者占用而本轮让路的次数。
    retention_claim_contended: AtomicU64,
    /// 清理报告表明预算耗尽的次数，不据此更新最近成功时刻。
    retention_budget_exhausted: AtomicU64,
    /// 最近一次有效清理报告的候选年龄毫秒数；错误时保留此前观测。
    retention_oldest_candidate_age_ms: AtomicU64,
    /// 清理因行锁超时或死锁让路的轮次数，不与普通存储失败合并。
    retention_lock_contention: AtomicU64,
    /// 删除复验发现候选变化，推迟至下一轮的次数。
    retention_candidate_deferred: AtomicU64,
    /// 清理提交结果不明的轮次数，同时计入清理失败总数。
    retention_commit_uncertain: AtomicU64,
    /// 清理驱动启动时记录的固定间隔毫秒数，失败不会缩短它。
    retention_interval_ms: AtomicU64,
    /// 最近一轮成功清理的 epoch 毫秒；0 表示从未成功。长期不前进即"严格治理 degraded"
    /// 信号，但清理停摆绝不反向停止 dispatcher。
    retention_last_success_ms: AtomicU64,
    /// 指标出口最近一次从已提交事实查询到的待投递数。
    metrics_pending: AtomicU64,
    /// 按 OUTBOX_AGE_EVENT_TYPES 固定顺序保存的最老未确认事件年龄毫秒数。
    metrics_event_age_ms: [AtomicU64; 3],
    /// 指标出口最近一次从已提交事实查询到的死信数。
    metrics_dead: AtomicU64,
    /// 持久化指标年龄使用的单调时钟起点，避免系统时间校准造成快照年龄跳变。
    metrics_clock_started: Instant,
    /// 最近一次完整持久化指标快照相对单调时钟起点的毫秒数加一；0 表示尚未成功。
    metrics_last_success_tick: AtomicU64,
    /// 持久化指标刷新失败累计值。
    metrics_refresh_failures: AtomicU64,
    /// 最近一次持久化指标刷新是否失败。
    metrics_refresh_failed: AtomicBool,
    /// 串行化持久化指标查询，并缓存最近一次尝试的时间与结果。
    metrics_refresh: AsyncMutex<OutboxMetricsRefreshGate>,
    /// 分片模式下的 lane 观测状态;未分片时为空。Ready 时一次发布,此后只读。
    lanes: Mutex<Option<Vec<Arc<LaneRuntime>>>>,
    /// 多数据源模式下逐 dispatcher 的健康位；整体 Ready 只在全部健康位为真时恢复。
    datasource_health: OnceLock<Vec<Arc<AtomicBool>>>,
}

impl OutboxRuntimeState {
    /// 业务作用：创建开放 UserHook 计划入口、尚未授予 dispatcher 权限的状态。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：空的 configuring 状态。
    pub(crate) fn new() -> Self {
        Self {
            pending: Mutex::new(Some(Vec::new())),
            routes: Mutex::new(BTreeMap::new()),
            sealed: AtomicBool::new(false),
            lifecycle: AtomicU8::new(0),
            outboxes: OnceLock::new(),
            rounds: AtomicU64::new(0),
            published: AtomicU64::new(0),
            failed_rounds: AtomicU64::new(0),
            retention_rounds: AtomicU64::new(0),
            retention_archived: AtomicU64::new(0),
            retention_deleted_dispatched: AtomicU64::new(0),
            retention_deleted_dead: AtomicU64::new(0),
            retention_failed_rounds: AtomicU64::new(0),
            retention_claim_contended: AtomicU64::new(0),
            retention_budget_exhausted: AtomicU64::new(0),
            retention_oldest_candidate_age_ms: AtomicU64::new(0),
            retention_lock_contention: AtomicU64::new(0),
            retention_candidate_deferred: AtomicU64::new(0),
            retention_commit_uncertain: AtomicU64::new(0),
            retention_interval_ms: AtomicU64::new(0),
            retention_last_success_ms: AtomicU64::new(0),
            metrics_pending: AtomicU64::new(0),
            metrics_event_age_ms: std::array::from_fn(|_| AtomicU64::new(0)),
            metrics_dead: AtomicU64::new(0),
            metrics_clock_started: Instant::now(),
            metrics_last_success_tick: AtomicU64::new(0),
            metrics_refresh_failures: AtomicU64::new(0),
            metrics_refresh_failed: AtomicBool::new(false),
            metrics_refresh: AsyncMutex::new(OutboxMetricsRefreshGate::new()),
            lanes: Mutex::new(None),
            datasource_health: OnceLock::new(),
        }
    }

    /// 业务作用：发布多数据源 dispatcher 健康集合，供任一循环恢复时复验整体状态。
    ///
    /// 参数说明：
    /// - `health`：`health` 与 Ready 时冻结的 datasource 计划一一对应。
    ///
    /// 返回：首次发布成功；重复发布返回 Ready 错误。
    fn publish_datasource_health(&self, health: Vec<Arc<AtomicBool>>) -> ApplicationResult<()> {
        self.datasource_health.set(health).map_err(|_| {
            outbox_error(
                ApplicationPhase::Ready,
                "outbox datasource health was already published",
            )
        })
    }

    /// 业务作用：判断全部命名 datasource dispatcher 是否已经完成健康轮次。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：未启用多数据源或全部健康时为真；任一停摆时为假。
    fn all_datasources_healthy(&self) -> bool {
        self.datasource_health
            .get()
            .is_none_or(|health| health.iter().all(|entry| entry.load(Ordering::Acquire)))
    }

    /// 业务作用：Ready 时一次性发布 lane 观测状态,供快照与指标读取。
    ///
    /// 参数说明：
    /// - `lanes`：按计划冻结的 lane 运行状态集合。
    ///
    /// 返回：无返回值。
    fn publish_lanes(&self, lanes: Vec<Arc<LaneRuntime>>) {
        *self
            .lanes
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(lanes);
    }

    /// 业务作用：读取 lane 观测状态快照。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：分片模式返回 lane 集合;未分片返回空。
    pub(crate) fn lanes(&self) -> Vec<Arc<LaneRuntime>> {
        self.lanes
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
            .unwrap_or_default()
    }

    /// 业务作用：计算最近完整持久化指标快照的非负年龄，供出口显式标识缓存边界。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：距最近成功刷新的秒数；尚无成功快照时返回 0，并由 refresh_failed 指标共同判定。
    fn metrics_snapshot_age_seconds(&self) -> f64 {
        let last_success_tick = self.metrics_last_success_tick.load(Ordering::Acquire);
        if last_success_tick == 0 {
            return 0.0;
        }
        let now_ms =
            u64::try_from(self.metrics_clock_started.elapsed().as_millis()).unwrap_or(u64::MAX);
        now_ms.saturating_sub(last_success_tick - 1) as f64 / 1_000.0
    }

    /// 业务作用：线性化接收唯一发布计划，禁止多个 publisher 竞争同一数据库顺序通道。
    ///
    /// 参数说明：
    /// - `submission`：等待登记的发布计划，调用方负责在登记门外释放拒绝项。
    ///
    /// 返回：接受计划时取走所有权；已封口或重复提交时保持原所有权。
    pub(crate) fn configure(
        &self,
        submission: &mut Option<OutboxApplicationPlan>,
    ) -> ApplicationResult<()> {
        let plan = submission.as_ref().expect("pending Outbox plan");
        if self.sealed.load(Ordering::Acquire) {
            return Err(outbox_error(
                ApplicationPhase::UserHook,
                "outbox configuration is sealed before Ready",
            ));
        }
        let mut pending = self
            .pending
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if self.sealed.load(Ordering::Acquire) {
            return Err(outbox_error(
                ApplicationPhase::UserHook,
                "outbox configuration is sealed before Ready",
            ));
        }
        let plans = pending.as_mut().ok_or_else(|| {
            outbox_error(
                ApplicationPhase::UserHook,
                "outbox configuration is sealed before Ready",
            )
        })?;
        if plan.datasource_ref.is_none() && plans.iter().any(|entry| entry.datasource_ref.is_none())
        {
            return Err(outbox_error(
                ApplicationPhase::UserHook,
                "only one outbox plan may inherit outbox.datasource_ref",
            ));
        }
        if let Some(datasource) = plan.datasource_ref.as_deref() {
            if plans
                .iter()
                .any(|entry| entry.datasource_ref.as_deref() == Some(datasource))
            {
                return Err(outbox_error(
                    ApplicationPhase::UserHook,
                    "outbox plans must use unique datasource_ref values",
                ));
            }
        }
        plans.push(submission.take().expect("validated Outbox plan"));
        Ok(())
    }

    /// 业务作用：为同一 dispatcher 登记精确的业务事件发布目标，不产生额外 claim 域。
    ///
    /// 参数说明：
    /// - `datasource`：规范数据源名称，限定这条发布规则所属的事务域。
    /// - `aggregate_type`：聚合类型选择条件，与事件类型构成精确匹配键；禁止使用 Saga 前缀。
    /// - `event_type`：事件种类选择条件，不匹配单条事件 ID；禁止使用 saga. 前缀。
    /// - `publisher`：匹配事件的待登记发布端，调用方负责在登记门外释放拒绝项。
    ///
    /// 返回：登记成功后由 Ready 冻结；名称非法、协议保留名称、重复或晚到时保留待登记发布端。
    pub(crate) fn register_publisher(
        &self,
        datasource: &str,
        aggregate_type: &str,
        event_type: &str,
        publisher: &mut Option<PendingPublisher>,
    ) -> ApplicationResult<()> {
        let mut routes = self
            .routes
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if self.sealed.load(Ordering::Acquire)
            || natx_core::DatasourceRef::new(datasource).is_err()
            || [aggregate_type, event_type]
                .iter()
                .any(|value| value.trim() != *value || value.is_empty() || value.len() > 128)
            || aggregate_type.starts_with("Saga")
            || event_type.starts_with("saga.")
        {
            // Saga 协议只能由受管计划的认证与路由合同处理，业务登记不得覆盖该权威。
            return Err(outbox_error(
                ApplicationPhase::UserHook,
                "outbox business publisher registration is invalid or sealed",
            ));
        }
        let entries = routes.entry(datasource.to_owned()).or_default();
        let key = (aggregate_type.to_owned(), event_type.to_owned());
        if entries.contains_key(&key) {
            return Err(outbox_error(
                ApplicationPhase::UserHook,
                "outbox business publisher is already registered",
            ));
        }
        entries.insert(key, publisher.take().expect("validated Outbox publisher"));
        Ok(())
    }

    /// 业务作用：在 Ready 入口永久封口并移交发布计划唯一所有权。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：已提交计划；缺失时拒绝启动空 dispatcher。
    fn take_plans(&self) -> ApplicationResult<Vec<OutboxApplicationPlan>> {
        self.sealed.store(true, Ordering::Release);
        self.pending
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
            .filter(|plans| !plans.is_empty())
            .ok_or_else(|| {
                outbox_error(
                    ApplicationPhase::Ready,
                    "outbox component requires a publishing plan during the application startup hook",
                )
            })
    }

    /// 业务作用：启动中止时回收尚未交给 dispatcher 的发布计划与业务路由。
    ///
    /// 参数说明：无。
    ///
    /// 返回：逐项保留路由释放错误；计划发布端与归档端的次要错误由各自守卫记录。
    pub(crate) fn release_pending(&self) -> Vec<ApplicationError> {
        // 先封口再取走两类登记，业务析构可重入且不会接触仍持锁的目录。
        self.sealed.store(true, Ordering::Release);
        let plans = self
            .pending
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        let routes = self.take_routes();
        drop(plans);
        routes
            .into_values()
            .flat_map(BTreeMap::into_values)
            .filter_map(|mut publisher| publisher.release())
            .collect()
    }

    /// 业务作用：移交业务路由，由 Ready 绑定事务域或由启动中止逐项释放。
    ///
    /// 参数说明：无。
    ///
    /// 返回：原路由表，发布端所有权全部移出目录锁。
    fn take_routes(&self) -> BTreeMap<String, PublisherRoutes> {
        std::mem::take(
            &mut *self
                .routes
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        )
    }

    /// 业务作用：在数据库探针成功且停机动作已压栈后发布运行权限。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：首次发布成功；内部重复发布返回 Ready 错误。
    fn publish_ready(&self) -> ApplicationResult<()> {
        self.lifecycle
            .compare_exchange(0, 1, Ordering::AcqRel, Ordering::Acquire)
            .map(|_| ())
            .map_err(|_| {
                outbox_error(
                    ApplicationPhase::Ready,
                    "outbox runtime was already published",
                )
            })
    }

    /// 业务作用：在 Ready 前一次性发布受管 Outbox 的 datasource 绑定。
    ///
    /// 参数说明：
    /// - `outboxes`：`outbox` 是已经过资源存在性与数据库探针复验的句柄。
    ///
    /// 返回：首次发布成功；重复发布返回 Ready 阶段错误。
    fn publish_outboxes(&self, outboxes: BTreeMap<String, ManagedOutbox>) -> ApplicationResult<()> {
        if outboxes.is_empty() {
            return Err(outbox_error(
                ApplicationPhase::Ready,
                "outbox datasource bindings cannot be empty",
            ));
        }
        self.outboxes.set(outboxes).map_err(|_| {
            outbox_error(
                ApplicationPhase::Ready,
                "outbox datasource bindings were already published",
            )
        })
    }

    /// 业务作用：取得 Ready 时冻结的 Outbox datasource 句柄。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：已发布时返回同源句柄 clone；未发布时返回阶段错误。
    fn outboxes(&self) -> ApplicationResult<BTreeMap<String, ManagedOutbox>> {
        self.outboxes.get().cloned().ok_or_else(|| {
            outbox_error(
                ApplicationPhase::Ready,
                "outbox datasource bindings have not been published",
            )
        })
    }

    /// 业务作用：确认 Outbox 能力仍处于 Ready，阻止停机后继续发起管理读取。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：Ready 时成功；尚未发布或已停止时返回阶段错误。
    pub(crate) fn ensure_ready(&self) -> ApplicationResult<()> {
        match self.lifecycle.load(Ordering::Acquire) {
            1 => Ok(()),
            2 => Err(outbox_error(
                ApplicationPhase::Stopping,
                "outbox runtime is stopping",
            )),
            _ => Err(outbox_error(
                ApplicationPhase::Ready,
                "outbox runtime has not passed its Ready gate",
            )),
        }
    }

    /// 业务作用：发布 Outbox 只读能力入口的停止状态，阻止旧句柄继续开始受保护查询。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：同步设置能力门禁为已停止；不等待在途查询，也不直接终止 dispatcher。
    /// 投递循环另由 Application 停机状态控制，调用方必须先进入统一停机流程。
    fn stop(&self) {
        self.lifecycle.store(2, Ordering::Release);
    }

    /// 业务作用：读取进程投递与保留清理的累计计数和最近观测，形成只读摘要。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：各原子字段分别读取的近似快照，不保证所有值属于同一轮次；年龄和时间读数也不保证单调。
    /// 不携带事件或发布端身份，不重置计数，也不访问数据库。
    fn snapshot(&self) -> OutboxSnapshot {
        OutboxSnapshot {
            rounds: self.rounds.load(Ordering::Relaxed),
            published: self.published.load(Ordering::Relaxed),
            failed_rounds: self.failed_rounds.load(Ordering::Relaxed),
            retention_rounds: self.retention_rounds.load(Ordering::Relaxed),
            retention_archived: self.retention_archived.load(Ordering::Relaxed),
            retention_deleted_dispatched: self.retention_deleted_dispatched.load(Ordering::Relaxed),
            retention_deleted_dead: self.retention_deleted_dead.load(Ordering::Relaxed),
            retention_failed_rounds: self.retention_failed_rounds.load(Ordering::Relaxed),
            retention_claim_contended: self.retention_claim_contended.load(Ordering::Relaxed),
            retention_budget_exhausted: self.retention_budget_exhausted.load(Ordering::Relaxed),
            retention_oldest_candidate_age_ms: self
                .retention_oldest_candidate_age_ms
                .load(Ordering::Relaxed),
            retention_lock_contention: self.retention_lock_contention.load(Ordering::Relaxed),
            retention_candidate_deferred: self.retention_candidate_deferred.load(Ordering::Relaxed),
            retention_commit_uncertain: self.retention_commit_uncertain.load(Ordering::Relaxed),
            retention_interval_ms: self.retention_interval_ms.load(Ordering::Relaxed),
            retention_last_success_ms: self.retention_last_success_ms.load(Ordering::Relaxed),
        }
    }
}

/// 持久化指标刷新门禁；同一进程的 Prometheus 与 OTLP 出口共享该状态。
struct OutboxMetricsRefreshGate {
    /// 最近一次刷新尝试开始的单调时刻，用于限制后续数据库查询频率。
    last_attempt: Option<Instant>,
    /// 最近尝试是否成功，决定采用常规刷新间隔还是较短失败重试间隔。
    last_succeeded: bool,
}

impl OutboxMetricsRefreshGate {
    /// 业务作用：创建尚未访问数据库的刷新门禁，确保第一次指标请求立即取得持久化事实。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：没有历史尝试且未发布成功结果的门禁。
    fn new() -> Self {
        Self {
            last_attempt: None,
            last_succeeded: false,
        }
    }
}

/// 将 Outbox 已提交事实与进程计数接入唯一指标目录的兼容源。
struct OutboxMetricsSource {
    /// 进程计数和最近持久观测的共享来源，读取不主动修改投递事实。
    state: Arc<OutboxRuntimeState>,
}

impl nametrics_core::LegacyMetricsSource for OutboxMetricsSource {
    /// 业务作用：返回 Outbox 固定 family 与有界 channel label 目录。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：启动期登记并用于结构化样本校验的全部 Outbox descriptor。
    fn descriptors(&self) -> &'static [&'static nametrics_core::MetricDescriptor] {
        &OUTBOX_DESCRIPTORS
    }

    /// 业务作用：读取 Outbox 当前进程计数与最近持久化快照，不清零任何值。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：始终为 `Some`，其中是进程计数、完整持久化缓存与冻结 channel lane 的当前结构化样本。
    fn snapshot(&self) -> Option<Vec<nametrics_core::MetricSample>> {
        let snapshot = self.state.snapshot();
        let mut samples = vec![
            outbox_counter(OUTBOX_ROUNDS.name, snapshot.rounds),
            outbox_counter(OUTBOX_PUBLISHED.name, snapshot.published),
            outbox_counter(OUTBOX_FAILED_ROUNDS.name, snapshot.failed_rounds),
            outbox_gauge(
                OUTBOX_PENDING.name,
                self.state.metrics_pending.load(Ordering::Relaxed),
            ),
            outbox_gauge(
                OUTBOX_DEAD.name,
                self.state.metrics_dead.load(Ordering::Relaxed),
            ),
            outbox_float_gauge(
                OUTBOX_METRICS_SNAPSHOT_AGE.name,
                self.state.metrics_snapshot_age_seconds(),
            ),
            outbox_gauge(
                OUTBOX_METRICS_REFRESH_FAILED.name,
                u64::from(self.state.metrics_refresh_failed.load(Ordering::Acquire)),
            ),
            outbox_counter(
                OUTBOX_METRICS_REFRESH_FAILURES.name,
                self.state.metrics_refresh_failures.load(Ordering::Relaxed),
            ),
            outbox_counter(
                OUTBOX_QUOTA_REJECTIONS.name,
                self.state
                    .outboxes
                    .get()
                    .and_then(|outboxes| outboxes.values().next())
                    .map_or(0, |outbox| quota_rejections_total(Some(outbox))),
            ),
            outbox_counter(OUTBOX_RETENTION_ROUNDS.name, snapshot.retention_rounds),
            outbox_counter(OUTBOX_RETENTION_ARCHIVED.name, snapshot.retention_archived),
            outbox_counter(
                OUTBOX_RETENTION_DELETED_DISPATCHED.name,
                snapshot.retention_deleted_dispatched,
            ),
            outbox_counter(
                OUTBOX_RETENTION_DELETED_DEAD.name,
                snapshot.retention_deleted_dead,
            ),
            outbox_counter(
                OUTBOX_RETENTION_FAILED_ROUNDS.name,
                snapshot.retention_failed_rounds,
            ),
            outbox_counter(
                OUTBOX_RETENTION_CLAIM_CONTENDED.name,
                snapshot.retention_claim_contended,
            ),
            outbox_counter(
                OUTBOX_RETENTION_BUDGET_EXHAUSTED.name,
                snapshot.retention_budget_exhausted,
            ),
            outbox_gauge(
                OUTBOX_RETENTION_OLDEST_AGE.name,
                snapshot.retention_oldest_candidate_age_ms,
            ),
            outbox_counter(
                OUTBOX_RETENTION_LOCK_CONTENTION.name,
                snapshot.retention_lock_contention,
            ),
            outbox_counter(
                OUTBOX_RETENTION_CANDIDATE_DEFERRED.name,
                snapshot.retention_candidate_deferred,
            ),
            outbox_counter(
                OUTBOX_RETENTION_COMMIT_UNCERTAIN.name,
                snapshot.retention_commit_uncertain,
            ),
            outbox_gauge(
                OUTBOX_RETENTION_INTERVAL.name,
                snapshot.retention_interval_ms,
            ),
            outbox_gauge(
                OUTBOX_RETENTION_LAST_SUCCESS.name,
                snapshot.retention_last_success_ms,
            ),
        ];
        for (index, event_type) in OUTBOX_AGE_EVENT_TYPES.iter().enumerate() {
            samples.push(nametrics_core::MetricSample {
                name: OUTBOX_EVENT_AGE.name,
                labels: vec![("event_type", (*event_type).to_owned())],
                value: nametrics_core::MetricValue::Gauge(
                    self.state.metrics_event_age_ms[index].load(Ordering::Relaxed) as f64 / 1000.0,
                ),
            });
        }
        for lane in self.state.lanes() {
            let labels = vec![("channel", lane.channel_name().to_owned())];
            samples.push(nametrics_core::MetricSample {
                name: OUTBOX_LANE_PUBLISHED.name,
                labels: labels.clone(),
                value: nametrics_core::MetricValue::Counter(lane.published_total()),
            });
            samples.push(nametrics_core::MetricSample {
                name: OUTBOX_LANE_FAILED.name,
                labels: labels.clone(),
                value: nametrics_core::MetricValue::Counter(lane.failed_rounds_total()),
            });
            samples.push(nametrics_core::MetricSample {
                name: OUTBOX_LANE_HEALTHY.name,
                labels: labels.clone(),
                value: nametrics_core::MetricValue::Gauge(f64::from(lane.is_healthy())),
            });
            samples.push(nametrics_core::MetricSample {
                name: OUTBOX_LANE_PENDING.name,
                labels,
                value: nametrics_core::MetricValue::Gauge(lane.pending_count() as f64),
            });
        }
        Some(samples)
    }

    /// 业务作用：保留旧 trait 入口；统一 hub 对本源始终使用非空结构化快照渲染。
    ///
    /// 参数说明：
    /// - `_output`: 兼容 trait 的文本缓冲区；本源不直接写入。
    ///
    /// 返回：无；文本出口由统一 hub 使用 `snapshot()` 结果生成。
    fn render_prometheus(&self, _output: &mut String) {}
}

/// 业务作用：构造无 label 的 Outbox 单调计数样本。
///
/// 参数说明：
/// - `name`: 已登记 family 名。
/// - `value`: 当前累计值。
///
/// 返回：不含业务身份的 counter 样本。
fn outbox_counter(name: &'static str, value: u64) -> nametrics_core::MetricSample {
    nametrics_core::MetricSample {
        name,
        labels: Vec::new(),
        value: nametrics_core::MetricValue::Counter(value),
    }
}

/// 业务作用：构造无 label 的 Outbox 当前状态样本。
///
/// 参数说明：
/// - `name`: 已登记 family 名。
/// - `value`: 最近观测值。
///
/// 返回：不含业务身份的 gauge 样本。
fn outbox_gauge(name: &'static str, value: u64) -> nametrics_core::MetricSample {
    nametrics_core::MetricSample {
        name,
        labels: Vec::new(),
        value: nametrics_core::MetricValue::Gauge(value as f64),
    }
}

/// 业务作用：构造保留小数精度的无 label Outbox gauge 样本。
///
/// 参数说明：
/// - `name`: 已登记 family 名。
/// - `value`: 当前浮点状态值。
///
/// 返回：不含业务身份的 gauge 样本。
fn outbox_float_gauge(name: &'static str, value: f64) -> nametrics_core::MetricSample {
    nametrics_core::MetricSample {
        name,
        labels: Vec::new(),
        value: nametrics_core::MetricValue::Gauge(value),
    }
}

/// 业务作用：按独立低频窗口从 Outbox 已提交持久化事实刷新 pending/dead gauge。
///
/// Prometheus 与 OTLP 共享一次串行刷新；窗口内直接复用缓存，避免导出周期和 lane 数量相乘形成
/// 数据库查询风暴。全部查询成功后才一次发布新值，任一查询失败都保留上一份完整快照。
///
/// 参数说明：
/// - `state`: 已冻结 lane 集合与快照原子单元。
///
/// 返回：缓存仍有效或全局和全部 lane 查询成功时返回成功；最近一次刷新失败且仍在短重试窗口时
/// 返回稳定错误，数据库失败时保留上一份完整快照并更新失败观测值。
pub(crate) async fn refresh_metrics(state: &Arc<OutboxRuntimeState>) -> ApplicationResult<()> {
    refresh_metrics_with_policy(state, false).await
}

/// 业务作用：停机前忽略刷新窗口并读取最后一份持久化事实，供数据库释放后的最终导出使用。
///
/// 参数说明：
/// - `state`: 已冻结 lane 集合与快照原子单元。
///
/// 返回：完整查询并发布成功时返回成功；数据库失败时保留上一份完整快照并返回统一错误。
async fn force_refresh_metrics(state: &Arc<OutboxRuntimeState>) -> ApplicationResult<()> {
    refresh_metrics_with_policy(state, true).await
}

/// 业务作用：串行裁决持久化指标应复用缓存还是访问数据库，并原子发布完整查询结果。
///
/// 参数说明：
/// - `state`: 已冻结 lane 集合、缓存与刷新门禁。
/// - `force`: 为真时忽略冷却窗口，用于依赖释放前的最终快照。
///
/// 返回：缓存可复用或新查询完整成功时返回成功；冷却中的失败状态或数据库查询失败返回统一错误。
async fn refresh_metrics_with_policy(
    state: &Arc<OutboxRuntimeState>,
    force: bool,
) -> ApplicationResult<()> {
    let mut gate = state.metrics_refresh.lock().await;
    let refresh_interval = if gate.last_succeeded {
        OUTBOX_METRICS_REFRESH_INTERVAL
    } else {
        OUTBOX_METRICS_FAILURE_RETRY_INTERVAL
    };
    if !force
        && gate
            .last_attempt
            .is_some_and(|last| last.elapsed() < refresh_interval)
    {
        return if gate.last_succeeded {
            Ok(())
        } else {
            Err(outbox_error(
                ApplicationPhase::Running,
                "outbox metrics snapshot refresh remains unavailable during the retry interval",
            ))
        };
    }

    let result = query_and_publish_metrics(state).await;
    gate.last_attempt = Some(Instant::now());
    gate.last_succeeded = result.is_ok();
    if result.is_ok() {
        // 完整查询发布后再清除失败态，确保 age=0 与 last-good 数值来自同一成功批次。
        let success_tick = u64::try_from(state.metrics_clock_started.elapsed().as_millis())
            .unwrap_or(u64::MAX)
            .saturating_add(1);
        state
            .metrics_last_success_tick
            .store(success_tick, Ordering::Release);
        state.metrics_refresh_failed.store(false, Ordering::Release);
    } else {
        state
            .metrics_refresh_failures
            .fetch_add(1, Ordering::Relaxed);
        state.metrics_refresh_failed.store(true, Ordering::Release);
    }
    result
}

/// 业务作用：查询全局与各 lane 的持久化计数，并仅在全部成功后发布同一批次快照。
///
/// 参数说明：
/// - `state`: 已冻结 lane 集合与待更新的原子指标单元。
///
/// 返回：全部数据库计数成功时发布并返回成功；任一查询失败时不改变既有缓存。
async fn query_and_publish_metrics(state: &Arc<OutboxRuntimeState>) -> ApplicationResult<()> {
    let outboxes = state.outboxes()?;
    let mut pending = 0u64;
    let mut dead = 0u64;
    let mut ages = [0u64; 3];
    for outbox in outboxes.values() {
        let (current_pending, current_dead) =
            tokio::try_join!(outbox.pending_count(), outbox.dead_count()).map_err(|error| {
                outbox_source_error(
                    ApplicationPhase::Running,
                    "outbox metrics snapshot query failed",
                    error,
                )
            })?;
        for (index, event_type) in OUTBOX_AGE_EVENT_TYPES.iter().enumerate() {
            let age = outbox
                .oldest_pending_age_ms(event_type)
                .await
                .map_err(|error| {
                    outbox_source_error(
                        ApplicationPhase::Running,
                        "outbox age metrics query failed",
                        error,
                    )
                })?;
            ages[index] = ages[index].max(age);
        }
        pending = pending.saturating_add(current_pending);
        dead = dead.saturating_add(current_dead);
    }
    let lanes = state.lanes();
    let mut lane_pending = Vec::with_capacity(lanes.len());
    for lane in &lanes {
        let outbox = outboxes.values().next().ok_or_else(|| {
            outbox_error(
                ApplicationPhase::Running,
                "outbox datasource binding is absent",
            )
        })?;
        let value = outbox
            .pending_count_channel(lane.channel_name())
            .await
            .map_err(|error| {
                outbox_source_error(
                    ApplicationPhase::Running,
                    "outbox lane metrics snapshot query failed",
                    error,
                )
            })?;
        lane_pending.push(value);
    }
    for (target, age) in state.metrics_event_age_ms.iter().zip(ages) {
        target.store(age, Ordering::Relaxed);
    }
    state.metrics_pending.store(pending, Ordering::Relaxed);
    state.metrics_dead.store(dead, Ordering::Relaxed);
    for (lane, value) in lanes.iter().zip(lane_pending) {
        lane.pending.store(value, Ordering::Relaxed);
    }
    Ok(())
}

/// 业务作用：在 Application 生命周期内建立、监督并逆序关闭 Outbox dispatcher 与清理循环。
pub(crate) struct OutboxComponent {
    /// Start 校验后供 Ready 冻结各数据源投递预算的设置。
    settings: Option<OutboxSettings>,
    /// 所有受管投递任务共用、在 Ready 移交的整体就绪贡献项。
    contributor: Option<ReadinessContributor>,
    /// 仅使用直接调用的 Saga 客户端时不启用持久发布；仍拒绝未绑定计划的业务事件规则。
    inactive_direct_client: bool,
}

impl OutboxComponent {
    /// 业务作用：创建尚未读取配置和发布计划的 Outbox 生命周期组件。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：由 Runner 独占的空组件。
    pub(crate) fn new() -> Self {
        Self {
            settings: None,
            contributor: None,
            inactive_direct_client: false,
        }
    }
}

impl ApplicationComponent for OutboxComponent {
    /// 业务作用：返回 Outbox 生命周期的稳定组件身份。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：固定 Outbox 身份，用于生命周期排序和错误归属，不表示投递当前健康。
    fn id(&self) -> ComponentId {
        ComponentId::Outbox
    }

    /// 业务作用：声明 Outbox 的准备与投递依赖数据库组件先完成对应生命周期阶段。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：只包含 `ComponentId::Db` 的静态依赖。
    fn dependencies(&self) -> &'static [ComponentId] {
        &[ComponentId::Db]
    }

    /// 业务作用：校验轮询预算并登记关键 readiness 贡献项。
    ///
    /// 参数说明：
    /// - `context`：提供最终配置与 readiness 注册入口。
    ///
    /// 返回：配置合法且贡献项登记成功时完成；否则阻止进入 UserHook。
    fn start<'a>(&'a mut self, context: &'a mut StartContext<'_>) -> ApplicationFuture<'a> {
        Box::pin(async move {
            let application = context.application();
            #[cfg(any(feature = "saga", feature = "saga-pgsql"))]
            if application
                .ensure_component_declared(
                    ComponentId::Saga,
                    ApplicationPhase::Start,
                    "Saga direct client Outbox isolation",
                )
                .is_ok()
                && crate::saga::is_managed_direct_client(application, ApplicationPhase::Start)?
            {
                // direct client 没有本地 start-intent；角色门禁要求隐式 Outbox 保持空闲，不得
                // 建表、启动 dispatcher 或要求业务提交一个无意义的发布计划。
                self.inactive_direct_client = true;
                return Ok(());
            }
            let settings = read_outbox_settings(application, ApplicationPhase::Start)?;
            let contributor = application.register_readiness(
                ComponentId::Outbox,
                Arc::<str>::from("outbox:dispatcher"),
                ReadinessPolicy {
                    affects_ready: true,
                    failure_threshold: settings.failure_threshold,
                    recovery_threshold: 1,
                    stale_after: None,
                },
            )?;
            self.settings = Some(settings);
            self.contributor = Some(contributor);
            Ok(())
        })
    }

    /// 业务作用：在 DI 工厂和 initializer 能取得写入句柄前绑定配额与分片，保留建表和对账窗口。
    ///
    /// 参数说明：
    /// - `context`：已完成数据库 Prepare 的本轮应用，提供封口后的用户计划与数据源目录。
    ///
    /// 返回：存在发布计划且写入策略与实际后端一致时成功，缺计划或策略冲突时终止启动。
    fn prepare<'a>(
        &'a mut self,
        context: &'a mut crate::PrepareContext<'_>,
    ) -> ApplicationFuture<'a> {
        Box::pin(async move {
            if self.inactive_direct_client {
                return Ok(());
            }
            let application = context.application();
            let settings = self.settings.as_ref().ok_or_else(|| {
                outbox_error(ApplicationPhase::Prepare, "outbox settings are missing")
            })?;
            // 只复制写入所需的数据。异步取池前释放锁，不能取走 Ready 仍须合并的发布计划。
            #[cfg_attr(not(any(feature = "saga", feature = "saga-pgsql")), allow(unused_mut))]
            let mut policies: Vec<_> = application
                .outbox_runtime()
                .pending
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .iter()
                .flatten()
                .map(|plan| OutboxWritePolicy {
                    datasource: plan
                        .datasource_ref
                        .clone()
                        .unwrap_or_else(|| settings.datasource_ref.clone()),
                    quotas: plan.tenant_quotas.clone(),
                    routes: plan
                        .channels
                        .as_ref()
                        .map(|channels| channels.routes.clone()),
                })
                .collect();
            #[cfg(any(feature = "saga", feature = "saga-pgsql"))]
            if application
                .ensure_component_declared(
                    ComponentId::Saga,
                    ApplicationPhase::Prepare,
                    "Saga Outbox write policy",
                )
                .is_ok()
            {
                // 受管 Saga 到 Ready 才移交发布端。提前计入这些事务域，避免独立计划越界影响它们。
                for datasource in crate::saga::managed_outbox_datasources(application)? {
                    policies.push(OutboxWritePolicy {
                        datasource,
                        ..Default::default()
                    });
                }
            }
            // 登记窗口已关闭。既没有独立计划也没有受管 Saga 事务域时，禁止 DI 或 initializer 取得可能沿用旧策略的句柄。
            if policies.is_empty() {
                return Err(outbox_error(
                    ApplicationPhase::Prepare,
                    "outbox component requires a publishing plan during the application startup hook",
                ));
            }
            // 默认继承与显式名称在冻结后可能指向同一事务域，必须在 initializer 可写之前统一裁决。
            let mut sources = std::collections::BTreeSet::new();
            for policy in &policies {
                if !sources.insert(policy.datasource.as_str()) {
                    return Err(outbox_error(
                        ApplicationPhase::Prepare,
                        "outbox plans resolve to the same datasource_ref",
                    ));
                }
            }
            if application
                .outbox_runtime()
                .routes
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .keys()
                .any(|datasource| !sources.contains(datasource.as_str()))
            {
                return Err(outbox_error(
                    ApplicationPhase::Prepare,
                    "outbox business publisher has no datasource publishing plan",
                ));
            }
            // 进程策略不能按数据源隔离。必须先检查全部计划，再做不可撤销的目录安装。
            if policies.len() > 1
                && policies
                    .iter()
                    .any(|policy| policy.routes.is_some() || policy.quotas.is_some())
            {
                return Err(outbox_error(
                    ApplicationPhase::Prepare,
                    "multi-datasource Outbox plans cannot share process-wide channel routes or tenant quotas",
                ));
            }
            let mut resolved = Vec::with_capacity(policies.len());
            for policy in policies {
                let outbox = create_managed_outbox(
                    application,
                    &policy.datasource,
                    ApplicationPhase::Prepare,
                )
                .await?;
                resolved.push((policy, outbox.backend));
            }
            // 写入策略冻结和 DI 发布前先核对物理表，连接别名不得把不同发布端接到同一队列上。
            verify_distinct_outbox_tables(
                ApplicationPhase::Prepare,
                resolved
                    .iter()
                    .map(|(policy, backend)| (policy.datasource.as_str(), *backend)),
            )
            .await?;
            for (policy, backend) in resolved {
                policy.install(backend).map_err(|error| {
                    outbox_source_error(
                        ApplicationPhase::Prepare,
                        "outbox write policy could not be installed",
                        error,
                    )
                })?;
            }
            Ok(())
        })
    }

    /// 业务作用：封口发布计划、验证数据库通道并把持续 dispatcher 移交监督器。
    ///
    /// 参数说明：
    /// - `context`：提供 Application、启动预算和反向停机 action 登记入口。
    ///
    /// 返回：计划和数据库均可用时发布 Ready；缺失计划、探针失败或超时拒绝启动。
    fn ready<'a>(&'a mut self, context: &'a mut ReadyContext<'_>) -> ApplicationFuture<'a> {
        Box::pin(async move {
            if self.inactive_direct_client {
                // direct client 没有持久发布计划，业务目标不能被静默丢弃后仍报告启动成功。
                if !context
                    .application()
                    .outbox_runtime()
                    .routes
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .is_empty()
                {
                    return Err(outbox_error(
                        ApplicationPhase::Ready,
                        "direct Saga client has no Outbox publishing plan for business events",
                    ));
                }
                return Ok(());
            }
            let application = context.application().clone();
            let state = application.outbox_runtime();
            let mut plans = state.take_plans()?;
            let settings = self.settings.clone().ok_or_else(|| {
                outbox_error(ApplicationPhase::Ready, "outbox settings are missing")
            })?;
            let mut routes = state.take_routes();
            // 每个业务目标必须依附一个既有事务域计划，遗漏绑定时在任何 dispatcher 启动前拒绝。
            if routes.keys().any(|datasource| {
                !plans.iter().any(|plan| {
                    plan.datasource_ref
                        .as_deref()
                        .unwrap_or(&settings.datasource_ref)
                        == datasource
                })
            }) {
                return Err(outbox_error(
                    ApplicationPhase::Ready,
                    "outbox business publisher has no datasource publishing plan",
                ));
            }
            for plan in &mut plans {
                let datasource = plan
                    .datasource_ref
                    .as_deref()
                    .unwrap_or(&settings.datasource_ref);
                if let Some(routes) = routes.remove(datasource) {
                    plan.publisher = Arc::new(RoutedOutboxPublisher {
                        fallback: Arc::clone(&plan.publisher),
                        routes,
                    });
                }
            }
            let contributor = self.contributor.as_ref().cloned().ok_or_else(|| {
                outbox_error(
                    ApplicationPhase::Ready,
                    "outbox readiness contributor is missing",
                )
            })?;
            let multiple_datasources = plans.len() > 1;
            let datasource_health = multiple_datasources.then(|| {
                (0..plans.len())
                    .map(|_| Arc::new(AtomicBool::new(true)))
                    .collect::<Vec<_>>()
            });
            let mut prepared = Vec::with_capacity(plans.len());
            let mut published_outboxes = BTreeMap::new();
            let mut metric_lanes = None;
            for mut plan in plans.drain(..) {
                let datasource = plan
                    .datasource_ref
                    .clone()
                    .unwrap_or_else(|| settings.datasource_ref.clone());
                if multiple_datasources && (plan.channels.is_some() || plan.tenant_quotas.is_some())
                {
                    return Err(outbox_error(
                        ApplicationPhase::Ready,
                        "multi-datasource Outbox plans cannot share process-wide channel routes or tenant quotas",
                    ));
                }
                if published_outboxes.contains_key(&datasource) {
                    return Err(outbox_error(
                        ApplicationPhase::Ready,
                        "outbox plans resolve to the same datasource_ref",
                    ));
                }
                // 每个 datasource 都独立完成真实连接与结构门禁，任何一个失败都不能回退到默认库。
                let outbox =
                    create_managed_outbox(&application, &datasource, ApplicationPhase::Ready)
                        .await?;
                let probe_budget = context
                    .remaining()
                    .min(Duration::from_millis(settings.operation_timeout_ms));
                tokio::time::timeout(probe_budget, outbox.pending_count())
                    .await
                    .map_err(|error| {
                        outbox_source_error(
                            ApplicationPhase::Ready,
                            "outbox database probe timed out",
                            error,
                        )
                    })?
                    .map_err(|error| {
                        outbox_source_error(
                            ApplicationPhase::Ready,
                            "outbox database probe failed",
                            error,
                        )
                    })?;
                verify_outbox_schema(&outbox, &datasource, &plan)
                    .await
                    .map_err(|error| {
                        outbox_source_error(
                            ApplicationPhase::Ready,
                            "outbox event schema is incomplete",
                            error,
                        )
                    })?;
                let lanes = match plan.channels.take() {
                    Some(channel_plan) => {
                        let lanes: Vec<Arc<LaneRuntime>> = channel_plan
                            .lanes
                            .iter()
                            .map(|channel| {
                                Arc::new(LaneRuntime {
                                    channel: channel.clone(),
                                    published: AtomicU64::new(0),
                                    failed_rounds: AtomicU64::new(0),
                                    healthy: AtomicBool::new(true),
                                    pending: AtomicU64::new(0),
                                })
                            })
                            .collect();
                        state.publish_lanes(lanes.clone());
                        metric_lanes = Some(lanes.clone());
                        Some(lanes)
                    }
                    None => None,
                };
                let mut datasource_settings = settings.clone();
                datasource_settings.datasource_ref = datasource.clone();
                published_outboxes.insert(datasource, outbox.clone());
                prepared.push((outbox, plan, datasource_settings, lanes));
            }

            // initializer 可能刚完成建表，移交发布权限前按实际解析出的表再核对一次。
            verify_distinct_outbox_tables(
                ApplicationPhase::Ready,
                published_outboxes
                    .iter()
                    .map(|(name, outbox)| (name.as_str(), outbox.backend)),
            )
            .await?;
            // 指标源在 lane 计划冻结后注册,最坏序列数因此可精确承诺:
            // 21 个无 label family 各一条 + 每个冻结 channel lane 四条。
            let worst_case_series = OUTBOX_FIXED_METRIC_SERIES.saturating_add(
                metric_lanes
                    .as_ref()
                    .map_or(0, |lanes| lanes.len())
                    .saturating_mul(OUTBOX_LANE_METRIC_SERIES),
            );
            context
                .application()
                .metrics_hub()
                .register_legacy_source_reserved(
                    Arc::new(OutboxMetricsSource {
                        state: Arc::clone(&state),
                    }),
                    worst_case_series,
                )
                .map_err(|error| match error {
                    nametrics_core::MetricSourceRegistrationError::Conflict(conflict) => {
                        outbox_error(
                            ApplicationPhase::Ready,
                            format!(
                                "outbox metric descriptor `{}` conflicts with an existing registration",
                                conflict.name
                            ),
                        )
                    }
                    nametrics_core::MetricSourceRegistrationError::SeriesBudgetExceeded => {
                        outbox_error(
                            ApplicationPhase::Ready,
                            "outbox metric series reservation exceeds the process limit",
                        )
                    }
                })?;

            state.publish_outboxes(published_outboxes)?;
            if let Some(health) = datasource_health.as_ref() {
                state.publish_datasource_health(health.clone())?;
            }
            // 停机保护必须先于权限发布入栈；否则后续 Ready 失败时 dispatcher 状态可能游离于
            // Application 反向清理之外，并在 transport 或数据库开始释放后继续投递。
            context.activate(Box::new(OutboxShutdown {
                state: Arc::clone(&state),
            }));
            state.publish_ready()?;
            contributor.observe(DependencyState::Ready, reason::HEALTHY, Instant::now());

            // 保留清理与 dispatcher 在同一关键任务内并行:清理停摆只降级观测面,绝不
            // 反向终止投递;全部循环只在应用停机边界退出。启用分片时未分片 dispatcher
            // 被按 lane 循环整体取代,同进程不存在两种 claim 并行。
            if context.stages_critical_tasks() {
                context.stage_critical_task(
                    "outbox-dispatcher",
                    Box::pin(async move {
                        let mut datasource_tasks = tokio::task::JoinSet::new();
                        for (index, (outbox, mut plan, settings, lanes)) in prepared.into_iter().enumerate()
                        {
                            let application = application.clone();
                            let state = Arc::clone(&state);
                            let contributor = contributor.clone();
                            let datasource_health = datasource_health
                                .as_ref()
                                .and_then(|health| health.get(index))
                                .cloned();
                            datasource_tasks.spawn(async move {
                                let retention = plan.retention.take();
                                let dispatch: ApplicationFuture<'static> = match lanes {
                                    Some(lanes) => {
                                        let mut lane_tasks = tokio::task::JoinSet::new();
                                        for lane in lanes {
                                            lane_tasks.spawn(run_lane_dispatch_loop(
                                                application.clone(),
                                                Arc::clone(&state),
                                                outbox.clone(),
                                                Arc::clone(&plan.publisher),
                                                plan.poison_policy,
                                                settings.clone(),
                                                contributor.clone(),
                                                lane,
                                            ));
                                        }
                                        Box::pin(async move {
                                            while let Some(joined) = lane_tasks.join_next().await {
                                                joined.map_err(|error| {
                                                    outbox_source_error(
                                                        ApplicationPhase::Running,
                                                        "outbox lane dispatcher terminated abnormally",
                                                        error,
                                                    )
                                                })??;
                                            }
                                            Ok(())
                                        })
                                    }
                                    None => Box::pin(run_dispatch_loop(
                                        application.clone(),
                                        Arc::clone(&state),
                                        outbox.clone(),
                                        plan,
                                        settings,
                                        contributor,
                                        datasource_health,
                                    )),
                                };
                                match retention {
                                    Some(retention_plan) => {
                                        let retention =
                                            run_retention_loop(application, state, outbox, retention_plan);
                                        let (dispatch_outcome, retention_outcome) =
                                            tokio::join!(dispatch, retention);
                                        dispatch_outcome.and(retention_outcome)
                                    }
                                    None => dispatch.await,
                                }
                            });
                        }
                        while let Some(joined) = datasource_tasks.join_next().await {
                            joined.map_err(|error| {
                                outbox_source_error(
                                    ApplicationPhase::Running,
                                    "outbox datasource dispatcher terminated abnormally",
                                    error,
                                )
                            })??;
                        }
                        Ok(())
                    }),
                )?;
            }
            Ok(())
        })
    }
}

/// 业务作用：在数据库释放前刷新最终事实并关闭新的 Outbox 投递轮次。
struct OutboxShutdown {
    /// 停机时关闭能力门禁并尝试刷新最终持久指标的共享状态。
    state: Arc<OutboxRuntimeState>,
}

impl ShutdownAction for OutboxShutdown {
    /// 业务作用：返回不含 publisher 或数据库身份的稳定清理动作名。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：固定 Outbox 停机标签。
    fn label(&self) -> &'static str {
        "outbox-runtime"
    }

    /// 业务作用：在数据库释放前保存最后一份完整持久化事实，再关闭新投递轮次。
    ///
    /// 参数说明：
    /// - `_context`：Runner 共享停机预算；本动作不创建独立超时。
    ///
    /// 返回：即使最终指标读取失败也发布保护态并成功；失败只保留上一份完整快照，不能阻断业务停机。
    fn shutdown<'a>(&'a mut self, _context: &'a ShutdownContext) -> ApplicationFuture<'a> {
        Box::pin(async move {
            // 先在数据库仍可用时发布最终缓存，使稍后执行的 telemetry flush 不依赖已释放连接。
            if let Err(error) = force_refresh_metrics(&self.state).await {
                tracing::warn!(
                    "outbox final metric refresh failed; retaining the last complete snapshot: {error}"
                );
            }
            self.state.stop();
            Ok(())
        })
    }
}

/// 业务作用：持续执行有界 Outbox 投递轮次，并把发布和存储健康映射到 readiness。
///
/// 参数说明：
/// - `application`：提供统一进程停机状态。
/// - `state`：提供 Outbox 权限状态和低基数计数。
/// - `outbox`：Ready 时冻结且绑定 `datasource_ref` 的持久句柄。
/// - `plan`：冻结的 publisher 与毒丸策略。
/// - `settings`：轮询、退避、单轮预算和批次上限。
/// - `contributor`：Outbox 整体就绪贡献项，多数据源投递循环共用。
/// - `datasource_health`：当前数据源的健康标记；存在时逐轮更新，并与其它数据源共同裁决整体恢复。
///
/// 返回：观察到应用停止阶段时标记不可用并正常退出；启动中等待，瞬时失败记录计数并退避后继续。
/// 单轮受操作期限限制，超时不证明下游尚未接收；重试和持久标记由后端契约约束，不能保证只投递一次。
async fn run_dispatch_loop(
    application: Application,
    state: Arc<OutboxRuntimeState>,
    outbox: ManagedOutbox,
    plan: OutboxApplicationPlan,
    settings: OutboxSettings,
    contributor: ReadinessContributor,
    datasource_health: Option<Arc<AtomicBool>>,
) -> ApplicationResult<()> {
    let mut application_states = application.subscribe_state();
    let mut committed_appends = outbox.store.subscribe_committed_appends(None);
    loop {
        match application.state() {
            ApplicationState::Stopping | ApplicationState::Stopped | ApplicationState::Failed => {
                if let Some(health) = datasource_health.as_ref() {
                    health.store(false, Ordering::Release);
                }
                contributor.observe(DependencyState::NotReady, reason::NOT_READY, Instant::now());
                return Ok(());
            }
            ApplicationState::Starting => {
                wait_for_next_round(
                    &mut application_states,
                    &mut committed_appends,
                    settings.poll_interval_ms,
                    false,
                )
                .await;
                continue;
            }
            ApplicationState::Ready => {}
        }

        let max_attempts = match plan.poison_policy {
            OutboxPoisonPolicy::Block => None,
            OutboxPoisonPolicy::DeadLetter {
                max_attempts,
            } => Some(max_attempts),
        };
        let deadline =
            tokio::time::Instant::now() + Duration::from_millis(settings.operation_timeout_ms);
        let operation = outbox.dispatch_round_until(
            plan.publisher.as_ref(),
            None,
            settings.batch_size,
            max_attempts,
            deadline.into_std(),
        );
        let outcome = tokio::time::timeout_at(deadline, operation).await;
        state.rounds.fetch_add(1, Ordering::Relaxed);
        let healthy = match outcome {
            Ok(Ok(None)) => {
                // 没有可用投递证据时只按固定轮询让路，保留本轮之前的健康与失败状态。
                wait_for_next_round(
                    &mut application_states,
                    &mut committed_appends,
                    settings.poll_interval_ms,
                    false,
                )
                .await;
                continue;
            }
            Ok(Ok(Some(report))) => {
                state
                    .published
                    .fetch_add(report.published as u64, Ordering::Relaxed);
                report.first_error.is_none()
            }
            Ok(Err(error)) => {
                tracing::debug!(%error, "outbox dispatch storage operation failed");
                false
            }
            Err(_) => false,
        };
        let delay = if healthy {
            if let Some(health) = datasource_health.as_ref() {
                health.store(true, Ordering::Release);
            }
            // 单个 datasource 恢复不能覆盖其它 dispatcher 的失败观察；只有全体健康才恢复接流。
            if state.all_datasources_healthy() {
                contributor.observe(DependencyState::Ready, reason::HEALTHY, Instant::now());
            }
            settings.poll_interval_ms
        } else {
            state.failed_rounds.fetch_add(1, Ordering::Relaxed);
            if let Some(health) = datasource_health.as_ref() {
                health.store(false, Ordering::Release);
            }
            // 未确认的发布必须留在数据库并退避；禁止为保持 Ready 而跳过首个失败事件。
            contributor.observe(DependencyState::NotReady, reason::NOT_READY, Instant::now());
            settings.error_backoff_ms
        };
        // 健康轮次允许提交信号提前结束等待，使步骤预算不再承担固定轮询相位；失败轮次保持完整
        // 退避，避免持续业务写在下游故障时绕过重试预算。数据库轮询仍覆盖跨进程与崩溃恢复。
        wait_for_next_round(
            &mut application_states,
            &mut committed_appends,
            delay,
            healthy,
        )
        .await;
    }
}

/// 业务作用：持续执行单个 lane 的有界投递轮次——lane 独占 claim,毒丸停摆半径收窄到
/// 本 lane,其余 lane 不受影响。
///
/// readiness 口径:整体 contributor 在"全部 lane 健康"时 Ready,任一 lane 失败时
/// NotReady;lane 级健康另经 `napp_outbox_lane_healthy{channel=...}` 区分"某个领域
/// 停摆"与"整个 dispatcher 退出"。
///
/// 参数说明：
/// - `application`：提供统一进程停机状态。
/// - `state`：共享轮次计数(rounds/published/failed_rounds 聚合全部 lane)。
/// - `outbox`：Ready 时冻结且绑定 `datasource_ref` 的持久句柄。
/// - `publisher`：下游发布端。
/// - `poison_policy`：本 lane 的毒丸策略。
/// - `settings`：轮询、退避、单轮预算和批次上限。
/// - `contributor`：Outbox 整体 readiness 贡献项(各 lane 共享)。
/// - `lane`：本 lane 的观测状态。
///
/// 返回：应用停机时正常退出。
#[allow(clippy::too_many_arguments)]
async fn run_lane_dispatch_loop(
    application: Application,
    state: Arc<OutboxRuntimeState>,
    outbox: ManagedOutbox,
    publisher: Arc<dyn OutboxPublisher + Send + Sync>,
    poison_policy: OutboxPoisonPolicy,
    settings: OutboxSettings,
    contributor: ReadinessContributor,
    lane: Arc<LaneRuntime>,
) -> ApplicationResult<()> {
    let mut application_states = application.subscribe_state();
    let mut committed_appends = outbox
        .store
        .subscribe_committed_appends(Some(&lane.channel));
    loop {
        match application.state() {
            ApplicationState::Stopping | ApplicationState::Stopped | ApplicationState::Failed => {
                contributor.observe(DependencyState::NotReady, reason::NOT_READY, Instant::now());
                return Ok(());
            }
            ApplicationState::Starting => {
                wait_for_next_round(
                    &mut application_states,
                    &mut committed_appends,
                    settings.poll_interval_ms,
                    false,
                )
                .await;
                continue;
            }
            ApplicationState::Ready => {}
        }

        let max_attempts = match poison_policy {
            OutboxPoisonPolicy::Block => None,
            OutboxPoisonPolicy::DeadLetter {
                max_attempts,
            } => Some(max_attempts),
        };
        let deadline =
            tokio::time::Instant::now() + Duration::from_millis(settings.operation_timeout_ms);
        let operation = outbox.dispatch_round_until(
            publisher.as_ref(),
            Some(&lane.channel),
            settings.batch_size,
            max_attempts,
            deadline.into_std(),
        );
        let outcome = tokio::time::timeout_at(deadline, operation).await;
        state.rounds.fetch_add(1, Ordering::Relaxed);
        let healthy = match outcome {
            Ok(Ok(None)) => {
                // 没有可用投递证据时只按固定轮询让路，保留本轮之前的健康与失败状态。
                wait_for_next_round(
                    &mut application_states,
                    &mut committed_appends,
                    settings.poll_interval_ms,
                    false,
                )
                .await;
                continue;
            }
            Ok(Ok(Some(report))) => {
                state
                    .published
                    .fetch_add(report.published as u64, Ordering::Relaxed);
                lane.published
                    .fetch_add(report.published as u64, Ordering::Relaxed);
                report.first_error.is_none()
            }
            Ok(Err(error)) => {
                tracing::debug!(%error, "outbox dispatch storage operation failed");
                false
            }
            Err(_) => false,
        };
        lane.healthy.store(healthy, Ordering::Relaxed);
        let delay = if healthy {
            // 整体 readiness 只有在全部 lane 健康时回到 Ready:单 lane 恢复不能掩盖
            // 其它领域仍在停摆的事实。
            let all_healthy = state
                .lanes()
                .iter()
                .all(|entry| entry.healthy.load(Ordering::Relaxed));
            if all_healthy {
                contributor.observe(DependencyState::Ready, reason::HEALTHY, Instant::now());
            }
            settings.poll_interval_ms
        } else {
            state.failed_rounds.fetch_add(1, Ordering::Relaxed);
            lane.failed_rounds.fetch_add(1, Ordering::Relaxed);
            // 本 lane 未确认的发布留在数据库并退避;其余 lane 继续独立推进——这正是
            // 停摆半径从整表收窄到单 lane 的行为面。
            contributor.observe(DependencyState::NotReady, reason::NOT_READY, Instant::now());
            settings.error_backoff_ms
        };
        wait_for_next_round(
            &mut application_states,
            &mut committed_appends,
            delay,
            healthy,
        )
        .await;
    }
}

/// 业务作用：按批准策略周期执行保留清理轮次，并把结果累计进组件观测面。
///
/// 清理与 dispatcher 完全隔离：独立 retention claim、独立退避；清理失败或长期停摆只
/// 反映在 `retention_failed_rounds` 与"最后成功时刻"上（严格治理 degraded 信号），
/// 绝不改变 dispatcher 的运行与 readiness。停机顺序天然满足"先停新批次"：应用切出
/// Ready 后本循环不再开启新轮。进行中轮次的提交前步骤受单轮时间预算约束；一旦发出
/// COMMIT 就等待数据库明确应答，不再用外层 timeout 取消可能已经生效的删除，随后释放 claim。
///
/// 参数说明：
/// - `application`：提供统一进程停机状态。
/// - `state`：观测计数累计目标。
/// - `outbox`：Ready 时冻结且绑定 `datasource_ref` 的持久句柄。
/// - `plan`：冻结的策略、归档端与轮询间隔。
///
/// 返回：应用停机时正常退出。
async fn run_retention_loop(
    application: Application,
    state: Arc<OutboxRuntimeState>,
    outbox: ManagedOutbox,
    plan: OutboxRetentionPlan,
) -> ApplicationResult<()> {
    // 清理节奏是显式配置的固定间隔(失败不缩短):把它导出为 gauge,锁冲突/失败告警
    // 才能换算成"最长多久没有推进"。
    state
        .retention_interval_ms
        .store(plan.interval_ms, Ordering::Relaxed);
    let mut application_states = application.subscribe_state();
    loop {
        match application.state() {
            ApplicationState::Stopping | ApplicationState::Stopped | ApplicationState::Failed => {
                return Ok(());
            }
            ApplicationState::Starting | ApplicationState::Ready => {}
        }
        if application.state() == ApplicationState::Ready {
            let now_ms = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|elapsed| elapsed.as_millis().min(u128::from(u64::MAX)) as i64)
                .unwrap_or(0);
            // 执行器内部对连接、claim、会话配置、查询、归档和释放逐步应用统一 deadline；
            // 此处不能再包整体 timeout，否则可能在 COMMIT 已发出后丢弃 future，制造
            // “服务端已提交、进程却按超时记账”的不确定窗口。
            let archive = plan
                .archive
                .as_ref()
                .map(|archive| archive.value().as_ref() as &(dyn OutboxArchive + Sync));
            let mut report = naoutbox_core::RetentionRoundReport::default();
            let outcome = outbox
                .retention_round_with_progress(&plan.policy, archive, now_ms, &mut report)
                .await;
            state.retention_rounds.fetch_add(1, Ordering::Relaxed);
            // 每个批次独立提交。后续归档或删除失败时也累计已确认进度，未知 COMMIT 仍单独计数。
            state
                .retention_archived
                .fetch_add(report.archived, Ordering::Relaxed);
            state
                .retention_deleted_dispatched
                .fetch_add(report.deleted_dispatched, Ordering::Relaxed);
            state
                .retention_deleted_dead
                .fetch_add(report.deleted_dead, Ordering::Relaxed);
            if outcome.is_ok() || report.oldest_candidate_age_ms.is_some() {
                state.retention_oldest_candidate_age_ms.store(
                    report.oldest_candidate_age_ms.unwrap_or(0).max(0) as u64,
                    Ordering::Relaxed,
                );
            }
            match outcome {
                Ok(()) => {
                    if report.budget_exhausted {
                        state
                            .retention_budget_exhausted
                            .fetch_add(1, Ordering::Relaxed);
                    }
                    if report.claim_contended {
                        state
                            .retention_claim_contended
                            .fetch_add(1, Ordering::Relaxed);
                    } else if !report.budget_exhausted {
                        // "最近成功"只表达"候选处理到完成或确认无候选":预算耗尽的轮
                        // 没有走完候选,刷新它会让长期零进展的清理在监控面持续显示健康。
                        state
                            .retention_last_success_ms
                            .store(now_ms.max(0) as u64, Ordering::Relaxed);
                    }
                }
                Err(error)
                    if error.reason == naoutbox_core::RETENTION_CANDIDATE_DEFERRED_REASON =>
                {
                    // 唯一可见结果是保留源行等待复验；不能把部分成功当作到期候选已处理完毕。
                    state
                        .retention_candidate_deferred
                        .fetch_add(1, Ordering::Relaxed);
                }
                Err(error) => {
                    // 锁竞争与归档/存储故障分开计数:行锁冲突是并发治理信号,折叠进
                    // 通用失败会掩盖"谁在和清理抢行"。候选保留等待下一轮;失败不缩短
                    // 间隔,清理不进入忙重试。
                    let lock_contention = match outbox.backend {
                        #[cfg(feature = "outbox")]
                        OutboxBackend::MySql => {
                            error.reason == naoutbox_mysql::RETENTION_LOCK_CONTENTION_REASON
                        }
                        #[cfg(feature = "outbox-pgsql")]
                        OutboxBackend::PostgreSql => {
                            error.reason == naoutbox_pgsql::RETENTION_LOCK_CONTENTION_REASON
                        }
                    };
                    if lock_contention {
                        state
                            .retention_lock_contention
                            .fetch_add(1, Ordering::Relaxed);
                    } else {
                        let commit_uncertain = match outbox.backend {
                            #[cfg(feature = "outbox")]
                            OutboxBackend::MySql => {
                                error.reason == naoutbox_mysql::RETENTION_COMMIT_UNCERTAIN_REASON
                            }
                            #[cfg(feature = "outbox-pgsql")]
                            OutboxBackend::PostgreSql => {
                                error.reason == naoutbox_pgsql::RETENTION_COMMIT_UNCERTAIN_REASON
                            }
                        };
                        if commit_uncertain {
                            // 提交不确定必须单独告警，不能混入普通连接失败后让运维误以为
                            // 本批确定回滚；下一轮只依赖持久候选事实继续收敛。
                            state
                                .retention_commit_uncertain
                                .fetch_add(1, Ordering::Relaxed);
                        }
                        state
                            .retention_failed_rounds
                            .fetch_add(1, Ordering::Relaxed);
                    }
                }
            }
        }
        // 间隔等待可被停机边界打断:清理是治理动作,停机时不需要"最后一轮"。
        let interval = Duration::from_millis(plan.interval_ms);
        let _ = tokio::time::timeout(interval, async {
            loop {
                if application_states.changed().await.is_err() {
                    return;
                }
                let state = *application_states.borrow();
                if matches!(
                    state,
                    ApplicationState::Stopping
                        | ApplicationState::Stopped
                        | ApplicationState::Failed
                ) {
                    return;
                }
            }
        })
        .await;
    }
}

/// 业务作用：等待轮询兜底、已提交事件或停机信号中的最早者，控制下一轮 Outbox 投递时机。
///
/// 参数说明：
/// - `application_states`：提供不会丢失最新值的 Ready 与停机边界通知。
/// - `committed_appends`：当前进程数据库提交代际订阅。
/// - `delay_ms`：没有新提交时的轮询或故障退避上限。
/// - `accept_commit_wake`：健康路径允许提交打断等待；故障路径关闭以保持退避。
///
/// 返回：任一条件先满足即返回；不解释数据库事实，调用方下一轮仍以持久化待投递行为准。
async fn wait_for_next_round(
    application_states: &mut watch::Receiver<ApplicationState>,
    committed_appends: &mut watch::Receiver<u64>,
    delay_ms: u64,
    accept_commit_wake: bool,
) {
    let delay = tokio::time::sleep(Duration::from_millis(delay_ms));
    tokio::pin!(delay);
    if accept_commit_wake {
        tokio::select! {
            biased;
            _ = application_states.changed() => {},
            _ = committed_appends.changed() => {},
            _ = &mut delay => {},
        }
    } else {
        tokio::select! {
            biased;
            _ = application_states.changed() => {},
            _ = &mut delay => {},
        }
    }
}

/// 业务作用：读取并校验 Outbox 配置段，缺失时使用保守默认预算。
///
/// 参数说明：
/// - `application`：提供当前不可变配置快照。
/// - `phase`：错误发生的真实生命周期阶段。
///
/// 返回：设置合法时返回强类型值；未知字段或越界预算返回阶段错误。
fn read_outbox_settings(
    application: &Application,
    phase: ApplicationPhase,
) -> ApplicationResult<OutboxSettings> {
    let snapshot = application.config();
    let settings = match snapshot.value().get("outbox") {
        Some(value) => serde_json::from_value(value.clone()).map_err(|error| {
            outbox_source_error(phase, "invalid outbox configuration section", error)
        })?,
        None => {
            #[cfg_attr(not(any(feature = "saga", feature = "saga-pgsql")), allow(unused_mut))]
            let mut settings = OutboxSettings::default();
            #[cfg(any(feature = "saga", feature = "saga-pgsql"))]
            if let Some(datasource) =
                crate::saga::managed_outbox_datasource_ref(application, phase)?
            {
                settings.datasource_ref = datasource;
            }
            settings
        }
    };
    validate_settings(&settings, phase)?;
    Ok(settings)
}

/// 业务作用：读取受管 Outbox 冻结的 datasource 引用，供 Saga 组合在启动前复验同源性。
///
/// 参数说明：
/// - `application`: 提供同一份最终配置快照。
/// - `phase`: 读取失败应归属的生命周期阶段。
///
/// 返回：配置合法时返回 canonical datasource qualifier；结构或名称错误时阻止组合启动。
#[cfg(any(feature = "saga", feature = "saga-pgsql"))]
pub(crate) fn datasource_ref(
    application: &Application,
    phase: ApplicationPhase,
) -> ApplicationResult<String> {
    Ok(read_outbox_settings(application, phase)?.datasource_ref)
}

/// 业务作用：在配置发布前验证 Outbox 段，阻止不可执行预算进入运行快照。
///
/// 参数说明：
/// - `tree`：合并完成但尚未发布的候选配置树。
/// - `phase`：启动或运行期配置校验阶段。
///
/// 返回：段缺失或设置合法时成功；反序列化和预算错误拒绝整帧配置。
pub(crate) fn validate_outbox_section(
    tree: &serde_json::Value,
    phase: ApplicationPhase,
) -> ApplicationResult<()> {
    let settings = match tree.get("outbox") {
        Some(value) => serde_json::from_value(value.clone()).map_err(|error| {
            outbox_source_error(phase, "invalid outbox configuration section", error)
        })?,
        None => OutboxSettings::default(),
    };
    validate_settings(&settings, phase)
}

/// 业务作用：约束轮询周期、单轮预算、批次和失败阈值，防止忙循环与无界占用。
///
/// 参数说明：
/// - `settings`：待校验的 Outbox 设置。
/// - `phase`：形成错误时的真实生命周期阶段。
///
/// 返回：全部字段处于封闭范围时成功，否则返回脱敏配置错误。
fn validate_settings(settings: &OutboxSettings, phase: ApplicationPhase) -> ApplicationResult<()> {
    natx_core::DatasourceRef::new(&settings.datasource_ref).map_err(|error| {
        outbox_source_error(
            phase,
            "outbox.datasource_ref is not a canonical datasource qualifier",
            error,
        )
    })?;
    for value in [
        settings.poll_interval_ms,
        settings.error_backoff_ms,
        settings.operation_timeout_ms,
    ] {
        if !(10..=MAX_INTERVAL_MS).contains(&value) {
            return Err(outbox_error(
                phase,
                "outbox interval is outside the supported range",
            ));
        }
    }
    if !(1..=MAX_BATCH_SIZE).contains(&settings.batch_size) {
        return Err(outbox_error(
            phase,
            "outbox batch size is outside the supported range",
        ));
    }
    if !(1..=MAX_FAILURE_THRESHOLD).contains(&settings.failure_threshold) {
        return Err(outbox_error(
            phase,
            "outbox failure threshold is outside the supported range",
        ));
    }
    Ok(())
}

/// 业务作用：创建不含配置值、事件内容或下游身份的 Outbox 生命周期错误。
///
/// 参数说明：
/// - `phase`：失败所属生命周期阶段。
/// - `message`：稳定脱敏摘要。
///
/// 返回：归因到 Outbox 组件的统一错误。
fn outbox_error(phase: ApplicationPhase, message: impl Into<String>) -> ApplicationError {
    ApplicationError::new(ComponentId::Outbox, phase, message)
}

/// 业务作用：创建保留诊断链、公开摘要保持脱敏的 Outbox 生命周期错误。
///
/// 参数说明：
/// - `phase`：失败所属生命周期阶段。
/// - `message`：稳定脱敏摘要。
/// - `source`：只进入统一诊断链的底层错误。
///
/// 返回：归因到 Outbox 组件的统一错误。
fn outbox_source_error(
    phase: ApplicationPhase,
    message: impl Into<String>,
    source: impl Into<anyhow::Error>,
) -> ApplicationError {
    ApplicationError::with_source(ComponentId::Outbox, phase, message, source)
}
