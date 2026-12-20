//! RedisJob 分布式任务运行时：调度、执行器注册、租约、Fanout 与有预算停机。
//!
//! 所有节点都可以扫描，没有全局 leader；重复观察由 Lua CAS、Run 状态、owner、attempt token 与
//! assignment epoch 收敛。本模块的 key、标识与摘要是持久线协议，多实现共享同一 Redis 数据时必须字节
//! 稳定，否则同一逻辑 Run/Fanout 会被路由或识别成不同批次。
//!
//! # 多源调度与跨端接管
//!
//! 用 `RedisJobSources` 将规范来源名绑定到客户端，按来源登记 `JobDefinition` 和 Handler。
//! `RedisJobPlan::prepare_sources` 检查布局并登记定义，任一来源失败时不启动执行器，
//! 其他来源已提交的记录仍保留。调用 `PreparedJobRuntime::start` 后保存运行句柄。
//!
//! Java、Rust、Go 对同一任务使用相同的来源、命名空间、布局、Worker 和参数合同。
//! `JobControl::trigger` 返回手工请求的登记结果，通过 `JobQuery::run` 查询执行状态。
//! 租约过期后其他实例可持新令牌接管。外部写入前调用 `JobContext::checkpoint`，
//! 下游仍需拒绝旧令牌并按业务键去重。混合执行 Fanout 分片时，一个来源与命名空间内
//! 的取消和回收由一种兼容的协调器实现推进。
//!
//! 用 `JobQuery::health` 和 `JobQuery::metrics` 逐源观察运行状态。
//! 退出时调用 `RunningJobRuntime::shutdown`，等待在途任务退出后再释放连接。
//! 见[三端配置和调用示例](https://github.com/nasa-runtime/nasa-runtime-rust/blob/release/nadis/docs/redis-interop.md)。

mod api;
mod binding;
pub mod config;
pub mod coordinator;
pub mod definition;
pub mod dispatcher;
mod error;
pub mod fanout;
mod fanout_dispatcher;
pub mod handler;
pub mod identifiers;
pub mod keyspace;
pub mod metrics;
pub mod model;
pub mod monitor;
mod names;
pub mod payload;
pub mod plan;
mod pubsub;
pub mod registry;
pub mod repository;
pub mod run;
pub mod runtime;
pub mod scanner;
mod script;
pub mod source;
pub mod trigger;

pub use api::{
    JobControl, JobQuery, JobSourceHealthReason, JobSourceHealthSnapshot, JobSourceHealthState,
    NamespaceGovernanceReport,
};
pub use config::{JobConfig, JobConfigBuilder, JobSourceConfig, JobSourceConfigBuilder};
pub use coordinator::{FanoutBuilder, FanoutCoordinator, FanoutRootContext, FanoutSubmitOutcome};
pub use definition::{JobDefinition, JobDefinitionBuilder};
pub use dispatcher::JobDispatcher;
pub use error::JobError;
pub use fanout::{
    DueIndexScan, FanoutAcceptOutcome, FanoutAddShardsOutcome, FanoutAggregateOutcome,
    FanoutBeginOutcome, FanoutCancelBatchOutcome, FanoutCapabilityCursorOutcome,
    FanoutCleanupOutcome, FanoutCommitOutcome, FanoutContract, FanoutDeliverOutcome,
    FanoutDueScans, FanoutFailCreatingOutcome, FanoutMarkReconciledOutcome,
    FanoutReadyDeferOutcome, FanoutReadyPromoteOutcome, FanoutReassignOutcome,
    FanoutReceiptRetryOutcome, FanoutRepository, FanoutRoot, FanoutShard, FanoutWatchRootOutcome,
};
pub use handler::{
    FanoutContext, IntoJobHandlerResult, JobContext, JobExecution, JobHandler, JobHandlerFuture,
    JobOutcome, JobResult,
};
pub use keyspace::JobKeyspace;
pub use metrics::{
    JobFireResult, JobMetricsSnapshot, JobSupervisorLoop, JobSupervisorMetricsSnapshot,
    JobSupervisorResult,
};
pub use model::{
    JobConcurrency, JobDefinitionState, JobExecutorState, JobFanoutFailurePolicy, JobMisfire,
    JobPubSubMode, JobResultCode, JobScheduleType, JobSerialOverflowPolicy, JobState, JobTrigger,
    JobWireCodec,
};
pub use monitor::FanoutMonitor;
pub use payload::{decode_json_payload, validate_json_payload, JobParameter, JobPayload};
pub use plan::{JobRuntimeHandle, PreparedJobRuntime, RedisJobPlan, RunningJobRuntime};
pub use registry::{
    ClusterSnapshot, ExecutorIdentity, ExecutorMember, ExecutorRegistry, HeartbeatOutcome,
    RecordEvidenceOutcome, RegisterCapabilityOutcome, RegistryGc, SnapshotOutcome,
    UnregisterOutcome,
};
pub use repository::{
    CancelOutcome, CompletionTrimOutcome, DeferOutcome, DefinitionControlOutcome, DeleteOutcome,
    DueEntry, FailWaitingOutcome, FinishFanoutRootOutcome, FinishOutcome, FireDueBatchItem,
    FireDueBatchResult, FireDueOutcome, JobDefinitionRecord, JobReapOutcome, JobRegisterOutcome,
    JobRepository, ManualFireOutcome, NamespaceShardSnapshot, NamespaceStateOutcome,
    PrepareFanoutRootOutcome, Promotion, RecoverOutcome, RenewBatchItem, RenewBatchResult,
    RenewOutcome, ScheduleDueScan, StartOutcome,
};
pub use run::JobRun;
pub use scanner::JobScanner;
pub use source::{JobSourceId, RedisJobSources};
pub use trigger::{
    first_fire_at_after, next_fire_at, validate_cron_compatibility, CRON_SEMANTICS_ID,
    CRON_TZDB_VERSION,
};
