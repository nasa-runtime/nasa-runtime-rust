//! Outbox 保留、归档与清理执行器（MySQL）。
//!
//! 执行边界（与投递面完全隔离）：
//!
//! - 清理使用**独立** session-bound retention claim（`nasa-outbox-retention:` 命名空间），
//!   同一数据库任一时刻只有一个清理 owner；它不持有 dispatcher claim，claim 竞争失败即
//!   让路，不等待、不阻塞投递。
//! - 候选只可能来自 `dispatched = 1`（已投递）或按独立批准的 `dead = 1`（死信）；
//!   `dispatched = 0 AND dead = 0` 的待投递行被 WHERE 结构性排除，永不删除。
//! - 若启用归档，先按 `event_id` 幂等写归档端并取得可复验收据，才允许删除源行；
//!   回包不确定时用收据重查恢复，不盲目重写、不删源行。
//! - 删除按本批候选的主键逐行复验终态与归档事实，每批在一个显式事务内提交；遇到锁等待、
//!   语句超时或超出时间预算即停止本轮并弃用连接——未提交的事务随断连回滚,轮次返回后
//!   不存在迟到提交的未决副作用;绝不无上限 DELETE 或反复全表扫描。

use std::{
    collections::{HashMap, HashSet},
    time::Instant,
};

use naoutbox_core::{
    OutboxArchive, OutboxEvent, OutboxRetentionPolicy, RetentionRoundReport,
    RETENTION_CANDIDATE_DEFERRED_REASON,
};
use sqlx::{pool::PoolConnection, MySql, MySqlConnection, Row as _};

use crate::{
    enter_outbox_utc, has_dead_time, map_err, restore_outbox_time_zone,
    verify_dead_disposal_schema_on, verify_outbox_table_engine_on, MySqlOutbox, OutboxStoreError,
};

/// 存储锁竞争的稳定原因——保留清理的删除/处置语句等待行锁超时或死锁时使用。
/// 受管执行器据此把锁冲突与归档故障、普通存储失败分开计数与告警,不折叠成同一类。
pub const RETENTION_LOCK_CONTENTION_REASON: &str = "retention storage lock contention";

/// 删除事务的 COMMIT 已发出但数据库应答无法确认时使用的稳定原因。
///
/// 该分类表示源行可能已经删除，受管层只能记录失败并由下一轮根据持久候选事实收敛，
/// 不得把本批计入已确认删除或按普通预算耗尽处理。
pub const RETENTION_COMMIT_UNCERTAIN_REASON: &str =
    "retention database commit acknowledgement is uncertain";

/// 业务作用：把删除/处置语句的数据库错误按锁竞争分类——MySQL 1205(锁等待超时)与
/// 1213(死锁)映射为稳定原因,其余保持通用脱敏错误。
///
/// 参数说明：
/// - `error`: sqlx 数据库错误。
///
/// 返回：分类后的脱敏存储错误。
fn map_delete_err(error: sqlx::Error) -> OutboxStoreError {
    if let Some(db) = error.as_database_error() {
        // MySQL 驱动的 code() 是 SQLSTATE(1205/1213 同为 HY000/40001 类),错误号要走
        // 具体驱动错误的 number()。
        if let Some(mysql) = db.try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>() {
            if matches!(mysql.number(), 1205 | 1213) {
                return OutboxStoreError::new(RETENTION_LOCK_CONTENTION_REASON);
            }
        }
    }
    map_err(error)
}

/// 业务作用：对删除事务的 COMMIT 错误做封闭分类，保留“数据库明确拒绝”和“应答不确定”
/// 的安全差异，避免受管层把可能已经提交的删除当成普通存储失败。
///
/// 参数说明：
/// - `error`：COMMIT 返回的 sqlx 错误。
///
/// 返回：连接、TLS、协议或驱动工作线程中断映射为提交不确定；数据库明确拒绝及其它
/// 基础设施失败返回各自稳定的脱敏原因。
fn map_commit_err(error: sqlx::Error) -> OutboxStoreError {
    match error {
        sqlx::Error::Database(_) => {
            OutboxStoreError::new("retention database rejected transaction commit")
        }
        sqlx::Error::Io(_)
        | sqlx::Error::Tls(_)
        | sqlx::Error::Protocol(_)
        | sqlx::Error::WorkerCrashed => OutboxStoreError::new(RETENTION_COMMIT_UNCERTAIN_REASON),
        _ => OutboxStoreError::new("retention transaction commit infrastructure failed"),
    }
}

/// 清理会话的锁等待上界（秒）：候选行与业务写发生行锁冲突时快速让路，
/// 由下一轮重试，绝不让清理反压业务提交。
const RETENTION_LOCK_WAIT_SECONDS: u64 = 5;

/// 绑定 MySQL session named lock 的 retention claim。
///
/// 与 dispatcher claim 同一释放纪律：只有服务端确认 session 配置已复原且
/// `RELEASE_LOCK` 成功，连接才回池；释放不确定、错误返回或取消都走 `Drop` 关闭
/// 物理连接，锁随 session 终结而释放，绝不让带锁或带残留配置的 session 回到连接池。
struct RetentionClaim {
    connection: Option<PoolConnection<MySql>>,
    /// 进入清理前捕获的 `innodb_lock_wait_timeout` 原值。清理把它收紧到秒级只是
    /// 本轮策略,连接来自通用业务池——归还前必须恢复原值,否则后续借到这条连接的
    /// 业务事务会在正常冲突下被随机提前判 1205。
    restore_lock_wait: Option<u64>,
    /// 清理进入 UTC 前捕获的会话时区。
    restore_time_zone: Option<String>,
}

impl RetentionClaim {
    /// 业务作用：以独占池连接构造尚未释放的 claim guard，预置断线释放兜底。
    ///
    /// 参数说明：
    /// - `connection`：即将竞争 retention named lock 的池连接。
    ///
    /// 返回：持有连接关闭责任的 guard。
    fn new(connection: PoolConnection<MySql>) -> Self {
        Self {
            connection: Some(connection),
            restore_lock_wait: None,
            restore_time_zone: None,
        }
    }

    /// 业务作用：借用绑定锁的底层会话，保证候选查询、归档核对与删除都在同一 session。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：guard 独占的可变 MySQL 连接。
    fn connection(&mut self) -> &mut MySqlConnection {
        self.connection
            .as_mut()
            .expect("retention claim connection must exist until release")
    }

    /// 业务作用：在原清理会话复验 named lock，避免会话超时后继续发起归档或删除。
    /// 参数说明: 无。
    /// 返回：2 秒内确认锁仍归本会话时成功，失权、查询失败或超时返回错误。
    async fn ensure_held(&mut self) -> Result<(), OutboxStoreError> {
        let owns_lock: Option<bool> = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            sqlx::query_scalar(
                "SELECT IS_USED_LOCK(SHA2(CONCAT('nasa-outbox-retention:', DATABASE()), 256)) = CONNECTION_ID()",
            )
            .fetch_one(self.connection()),
        )
        .await
        .map_err(|_| OutboxStoreError::new("outbox retention ownership check timed out"))?
        .map_err(map_err)?;
        if owns_lock != Some(true) {
            return Err(OutboxStoreError::new("outbox retention ownership was lost"));
        }
        Ok(())
    }

    /// 业务作用：明确未取得 claim 时解除兜底关闭，让健康连接正常回池。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：无；消费 guard 并交还连接所有权。
    fn disarm(mut self) {
        let _ = self.connection.take();
    }

    /// 业务作用：为原清理会话设置唯一时间基准和有限行锁等待。
    /// 参数说明: 无。
    /// 返回：两项会话限制均生效时成功，失败时由守卫关闭连接并释放权威。
    async fn configure_session(&mut self) -> Result<(), OutboxStoreError> {
        // 阈值、候选、年龄和删除复验都在这条会话上使用 UTC，避免夏令时回拨导致提前归档删除。
        self.restore_time_zone = enter_outbox_utc(self.connection()).await?;
        self.tighten_lock_wait().await
    }

    /// 业务作用：捕获并收紧本 session 的 `innodb_lock_wait_timeout`——清理与业务写
    /// 争行锁时快速让路,由下一轮重试,绝不让清理反压业务提交。
    ///
    /// 原值先于收紧被捕获并记入 guard,归还路径据此复原;捕获或收紧任一失败都
    /// 返回错误,由调用方弃连,不让配置状态不明的连接继续执行清理。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：捕获与收紧都得到服务端确认时返回 `Ok`。
    async fn tighten_lock_wait(&mut self) -> Result<(), OutboxStoreError> {
        let prior: u64 = sqlx::query_scalar("SELECT @@SESSION.innodb_lock_wait_timeout")
            .fetch_one(self.connection())
            .await
            .map_err(map_err)?;
        // 清理只收紧会话限制。业务配置更严格时直接沿用，避免等待删除锁反压业务事务。
        if prior > RETENTION_LOCK_WAIT_SECONDS {
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "SET SESSION innodb_lock_wait_timeout = {RETENTION_LOCK_WAIT_SECONDS}"
            )))
            .execute(self.connection())
            .await
            .map_err(map_err)?;
            self.restore_lock_wait = Some(prior);
        }
        Ok(())
    }

    /// 业务作用：复原 session 配置并显式释放 retention named lock；两步都得到服务端
    /// 确认连接才回池。
    ///
    /// 复原必须先于释放:释放成功即解除关闭责任,若此时配置尚未复原,收紧到 5 秒的
    /// 锁等待会随连接回池污染后续业务事务。任一步失败或不确定都把关闭责任留给
    /// `Drop`,由 session 终结统一收口。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：无；复原或释放不确定时保留关闭责任给 `Drop`。
    async fn release(mut self) {
        let prior_zone = self.restore_time_zone.take();
        if restore_outbox_time_zone(self.connection(), prior_zone)
            .await
            .is_err()
        {
            return;
        }
        if let Some(prior) = self.restore_lock_wait {
            // 原值来自服务端捕获,数值拼装无外部输入。
            let restored = sqlx::query(sqlx::AssertSqlSafe(format!(
                "SET SESSION innodb_lock_wait_timeout = {prior}"
            )))
            .execute(self.connection())
            .await;
            if restored.is_err() {
                return;
            }
        }
        let released: Result<Option<i64>, _> = sqlx::query_scalar(
            "SELECT RELEASE_LOCK(SHA2(CONCAT('nasa-outbox-retention:', DATABASE()), 256))",
        )
        .fetch_one(self.connection())
        .await;
        if matches!(released, Ok(Some(1))) {
            let _ = self.connection.take();
        }
    }
}

impl Drop for RetentionClaim {
    /// 业务作用：未确认释放时关闭物理连接，阻止 retention lock 随池连接泄漏。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：无；只标记关闭，不做阻塞 I/O。
    fn drop(&mut self) {
        if let Some(connection) = self.connection.as_mut() {
            connection.close_on_drop();
        }
    }
}

/// 单轮清理主体的收束方式——决定 claim 连接的去向:完整走完才允许回池,
/// 预算中断意味着某个数据库步骤被截断,连接状态不明必须弃用。
enum InnerEnd {
    /// 候选清空或死信合同完成,本轮完整结束。
    Completed,
    /// 最终复验发现候选有所变化，保留该行和后继批次。
    Deferred,
    /// 剩余预算截断了数据库步骤;报告按预算耗尽上报,连接交由 Drop 关闭。
    BudgetAbandon,
}

/// 归档提交前仍须复验的候选事实。
struct RetentionCandidate {
    id: i64,
    terminal_time_us: i64,
    attempts: i64,
    channel: String,
    event: OutboxEvent,
}

/// 同一阶段的候选和最终删除共用这组冻结的时刻与分类条件。
struct RetentionWindow {
    time_column: &'static str,
    class_guard: &'static str,
    has_dead_at: bool,
    cutoff_ms: i64,
    history_cutoff_ms: i64,
}

/// 业务作用：确认清理使用的终态时间具有持久的绝对时刻及有效精度。
/// 参数说明：
/// - `connection`：受检事件表所在的独占数据库会话。
/// - `column`：当前保留策略依赖的标准终态时间列名。
/// 返回：TIMESTAMP 的列精度；无时区的旧 DATETIME 无法确认历史时刻，拒绝清理。
pub(super) async fn retention_time_precision_on(
    connection: &mut MySqlConnection,
    column: &'static str,
) -> Result<i64, OutboxStoreError> {
    let precision: Option<i64> = sqlx::query_scalar(
        "SELECT CAST(DATETIME_PRECISION AS SIGNED) FROM information_schema.COLUMNS \
         WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'outbox_event' AND COLUMN_NAME = ? \
           AND DATA_TYPE = 'timestamp'",
    )
    .bind(column)
    .fetch_optional(connection)
    .await
    .map_err(map_err)?;
    precision.ok_or_else(|| OutboxStoreError::new(format!(
        "outbox retention requires TIMESTAMP for {column}; reconcile and migrate legacy terminal times"
    )))
}

impl RetentionWindow {
    /// 业务作用：按当前精度和可能的历史采样精度计算最短保留期。
    ///
    /// 参数说明：
    /// - `connection`：清理使用的专用数据库会话。
    /// - `time_column`：由当前清理阶段选定的终态时刻。
    /// - `has_dead_at`：事件表是否保存死信时刻，旧 Block 表可能缺少该列。
    /// - `now_ms`：本轮冻结的 Unix 毫秒时间。
    /// - `min_age_ms`：所选终态的最短保留毫秒数。
    ///
    /// 返回：可用于候选与删除的共同截止；时间列缺失或类型无法校验时返回错误。
    async fn load(
        connection: &mut MySqlConnection,
        time_column: &'static str,
        has_dead_at: bool,
        now_ms: i64,
        min_age_ms: i64,
    ) -> Result<Self, OutboxStoreError> {
        let precision = retention_time_precision_on(connection, time_column).await?;
        let slack_ms = match precision {
            0 => 1_000,
            1 => 100,
            2 => 10,
            3..=5 => 1,
            6 => 0,
            _ => {
                return Err(OutboxStoreError::new(
                    "outbox terminal time precision is invalid",
                ))
            }
        };
        let cutoff_ms = now_ms.saturating_sub(min_age_ms);
        // 即使当前分类的时刻已到龄，另一个终态的证据仍会阻止清理。
        let class_guard = match (time_column, has_dead_at) {
            ("dead_at", _) => "dead = 1 AND dispatched = 0 AND dispatched_at IS NULL",
            (_, true) => "dispatched = 1 AND dead = 0 AND dead_at IS NULL",
            (_, false) => "dispatched = 1 AND dead = 0",
        };
        // 当前列精度只约束新写入，升级前的截断误差还要用历史时间值单独复验。
        Ok(Self {
            time_column,
            class_guard,
            has_dead_at,
            cutoff_ms: cutoff_ms.saturating_sub(slack_ms),
            history_cutoff_ms: cutoff_ms,
        })
    }

    /// 业务作用：生成候选读取和最终删除共享的分类与保留期谓词。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：只含内部固定列名和两个参数占位符的谓词，时间阈值由调用方绑定。
    fn eligibility(&self) -> String {
        let time = self.time_column;
        // UTC 下第一个合法 TIMESTAMP 是 epoch 后一秒。零日期与 NULL 都没有可证明的保留期。
        // 扩列后仍按时间值能对齐的最粗粒度留足一个刻度，避免把截断的旧值当成精确时刻。
        format!(
            "{} AND {time} >= FROM_UNIXTIME(1) AND {time} <= FROM_UNIXTIME(CAST(? AS DECIMAL(25,3)) / 1000) \
             AND {time} <= FROM_UNIXTIME((CAST(? AS DECIMAL(25,6)) * 1000 - CASE \
                 WHEN MICROSECOND({time}) = 0 THEN 1000000 \
                 WHEN MOD(MICROSECOND({time}), 100000) = 0 THEN 100000 \
                 WHEN MOD(MICROSECOND({time}), 10000) = 0 THEN 10000 \
                 WHEN MOD(MICROSECOND({time}), 1000) = 0 THEN 1000 \
                 WHEN MOD(MICROSECOND({time}), 100) = 0 THEN 100 \
                 WHEN MOD(MICROSECOND({time}), 10) = 0 THEN 10 \
                 ELSE 0 END) / 1000000)",
            self.class_guard,
        )
    }
}

impl MySqlOutbox {
    /// 业务作用：执行一轮受策略约束的保留清理——已投递行到龄归档/删除，死信只在独立
    /// 批准与收据齐备时清理，待投递行永不触碰。
    ///
    /// 每批在一个独立事务内提交；claim 竞争失败、时间预算耗尽或任一步骤不确定都停止
    /// 本轮并如实上报，由受管层退避后重试。归档收据缺失时该行**保留**，绝不先删后补。
    ///
    /// 参数说明：
    /// - `policy`: 已通过 [`OutboxRetentionPolicy::validate`] 的冻结策略。
    /// - `archive`: 归档端；`policy.archive_required` 或 `policy.delete_dead` 时必须提供。
    /// - `now_ms`: 当前 epoch 毫秒，由调用方注入统一时钟。
    ///
    /// 返回：本轮清理结果；策略/归档配置不自洽、连接失败或语句失败返回脱敏错误
    /// （已删除的批次保持已提交，未处理候选自然留在表内）。
    pub async fn retention_round<A>(
        &self,
        policy: &OutboxRetentionPolicy,
        archive: Option<&A>,
        now_ms: i64,
    ) -> Result<RetentionRoundReport, OutboxStoreError>
    where
        A: OutboxArchive + ?Sized,
    {
        let mut report = RetentionRoundReport::default();
        match self
            .retention_round_with_progress(policy, archive, now_ms, &mut report)
            .await
        {
            Ok(()) => Ok(report),
            // 旧入口继续返回部分进度；受管循环通过进度入口区分到期候选延期。
            Err(error) if error.reason == RETENTION_CANDIDATE_DEFERRED_REASON => Ok(report),
            Err(error) => Err(error),
        }
    }

    /// 业务作用：执行保留清理并在轮次失败时保留已获得的归档收据与已确认删除。
    /// 参数说明：
    /// - `policy`：冻结的保留策略。
    /// - `archive`：需要收据时使用的幂等归档端。
    /// - `now_ms`：固定的轮次候选时钟。
    /// - `report`：本轮进度，进入轮次时重置，只累计明确事实。
    /// 返回：候选已处理或按预算结束时成功。删除复验延期或存储失败返回分类，并保留已确认进度。
    pub async fn retention_round_with_progress<A>(
        &self,
        policy: &OutboxRetentionPolicy,
        archive: Option<&A>,
        now_ms: i64,
        report: &mut RetentionRoundReport,
    ) -> Result<(), OutboxStoreError>
    where
        A: OutboxArchive + ?Sized,
    {
        *report = RetentionRoundReport::default();
        policy.validate().map_err(|reason| {
            OutboxStoreError::new(format!("invalid retention policy: {reason}"))
        })?;
        if policy.archive_required && archive.is_none() {
            return Err(OutboxStoreError::new(
                "retention policy requires an archive target but none was provided",
            ));
        }
        // 死信删除无条件要求归档收据:死信是尚未成功投递的业务事实,没有归档副本的删除
        // 等于销毁唯一证据。
        if policy.delete_dead && archive.is_none() {
            return Err(OutboxStoreError::new(
                "dead-letter retention always requires an archive target",
            ));
        }
        if now_ms < 0 {
            return Err(OutboxStoreError::new(
                "retention clock must be non-negative",
            ));
        }

        // 预算从轮次入口起算:取连接、竞争 claim、会话配置与最终释放都是本轮墙钟的一部分,
        // 只从主体开始计时会让 round_time_budget_ms 不是完整轮次的上界。
        let deadline = Instant::now()
            + std::time::Duration::from_millis(policy.round_time_budget_ms.max(0) as u64);
        // 清理绝不复用 ambient 事务:候选查询、归档核对与逐批 DELETE 必须各自独立提交,
        // 也不允许把发布/归档网络 I/O 圈进业务长事务。
        let connection = match tokio::time::timeout(
            deadline.saturating_duration_since(Instant::now()),
            natx::conn_for(&self.datasource),
        )
        .await
        {
            Ok(Ok(connection)) => connection,
            Ok(Err(error)) => {
                // 数据源或连接池明确失败必须进入失败轮次；伪装成预算耗尽会掩盖存储
                // 故障并绕过失败指标。
                return Err(map_err(error));
            }
            Err(_) => {
                // 只有等待连接超过本轮 deadline 才属于预算耗尽；尚未取得任何权威，
                // 返回时没有数据库副作用。
                report.budget_exhausted = true;
                return Ok(());
            }
        };
        let natx::Conn::Pool(connection) = connection else {
            return Err(OutboxStoreError::new(
                "retention cannot run inside an ambient transaction",
            ));
        };
        let mut claim = RetentionClaim::new(connection);
        // 独立 retention claim:与 dispatcher 的 'nasa-outbox:' 命名空间不同,清理不
        // 持有投递权威;GET_LOCK 超时 0 表示竞争失败立即让路,不等待。
        let now = Instant::now();
        if now >= deadline {
            drop(claim);
            report.budget_exhausted = true;
            return Ok(());
        }
        // 服务端锁等待参数为 0 只约束锁竞争，不能约束连接层卡顿；客户端 deadline
        // 负责在提交前安全弃连，连接断开会释放可能已取得但未回包的 named lock。
        let acquired = match tokio::time::timeout(deadline - now, async {
            sqlx::query_scalar::<_, Option<i64>>(
                "SELECT GET_LOCK(SHA2(CONCAT('nasa-outbox-retention:', DATABASE()), 256), 0)",
            )
            .fetch_one(claim.connection())
            .await
        })
        .await
        {
            Ok(Ok(value)) => value,
            Ok(Err(error)) => {
                drop(claim);
                return Err(map_err(error));
            }
            Err(_) => {
                drop(claim);
                report.budget_exhausted = true;
                return Ok(());
            }
        };
        if acquired != Some(1) {
            claim.disarm();
            report.claim_contended = true;
            return Ok(());
        }
        // 临时时区和锁等待只作用于本轮，归还前由 release 复原。设置失败即弃连，避免状态不明的会话执行删除。
        let now = Instant::now();
        if now >= deadline {
            drop(claim);
            report.budget_exhausted = true;
            return Ok(());
        }
        match tokio::time::timeout(deadline - now, claim.configure_session()).await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => {
                drop(claim);
                return Err(error);
            }
            Err(_) => {
                // 会话配置尚未完整确认时绝不回池；断开同时释放 retention claim。
                drop(claim);
                report.budget_exhausted = true;
                return Ok(());
            }
        }

        let outcome = self
            .retention_round_inner(policy, archive, now_ms, deadline, &mut claim, report)
            .await;
        match outcome {
            // 只有本轮完整走完才允许把连接交还池:release 确认会话配置已复原且 named
            // lock 已释放。释放同样受本轮预算约束——超时即弃连,由服务端断开释放锁。
            Ok(end @ (InnerEnd::Completed | InnerEnd::Deferred)) => {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if tokio::time::timeout(remaining, claim.release())
                    .await
                    .is_err()
                {
                    report.budget_exhausted = true;
                    return Ok(());
                }
                match end {
                    InnerEnd::Deferred => {
                        Err(OutboxStoreError::new(RETENTION_CANDIDATE_DEFERRED_REASON))
                    }
                    _ => Ok(()),
                }
            }
            // 预算中断:某个数据库步骤被剩余预算截断,连接上可能残留半途协议状态或
            // 裸事务——弃用连接(Drop 标记关闭),服务端断开时隐式回滚并释放 named
            // lock;绝不把状态不明的连接放回池。
            Ok(InnerEnd::BudgetAbandon) => {
                report.budget_exhausted = true;
                drop(claim);
                Ok(())
            }
            // 任一错误(含处置事务中途失败):同样弃用连接。裸 BEGIN 不产生 SQLx 事务
            // guard,池归还路径只做 ping,不会替我们回滚——未回滚的处置行、行锁与
            // 事务上下文会被下一位借用者继承。close-on-drop 是唯一可靠的收口。
            Err(error) => {
                drop(claim);
                Err(error)
            }
        }
    }

    /// 业务作用：claim 生效期内的清理主体——已投递行与（可选）死信行的批次循环。
    ///
    /// 参数说明：
    /// - `policy`：已复验的投递、死信年龄与归档收据策略。
    /// - `archive`：要求归档时使用的可选幂等归档端。
    /// - `now_ms`：本轮冻结的 Unix 毫秒时刻，所有候选年龄使用同一基准。
    /// - `deadline`：数据库步骤及归档等待共用的单调截止时刻。
    /// - `claim`：已经取得且持有专用 session 的保留控制权。
    /// - `report`：逐批登记已确认归档与删除账目的累计目标。
    ///
    /// 返回：候选处理完毕返回 Completed，有候选在最终复验时延期返回 Deferred，剩余预算不足或步骤超时返回 BudgetAbandon；数据库与归档错误传播，已提交批次不回滚。COMMIT 已发出后由底层完成确认，不保证整个返回受 deadline 强制截断。
    async fn retention_round_inner<A>(
        &self,
        policy: &OutboxRetentionPolicy,
        archive: Option<&A>,
        now_ms: i64,
        deadline: Instant,
        claim: &mut RetentionClaim,
        report: &mut RetentionRoundReport,
    ) -> Result<InnerEnd, OutboxStoreError>
    where
        A: OutboxArchive + ?Sized,
    {
        /// 剩余预算内执行一个数据库步骤;超时即预算中断——被截断的连接由外层弃用。
        macro_rules! bounded_step {
            ($fut:expr) => {{
                let now = Instant::now();
                if now >= deadline {
                    return Ok(InnerEnd::BudgetAbandon);
                }
                match tokio::time::timeout(deadline - now, $fut).await {
                    Ok(result) => result?,
                    Err(_) => return Ok(InnerEnd::BudgetAbandon),
                }
            }};
        }
        let has_dead_at = bounded_step!(has_dead_time(claim.connection()));
        let dispatched = bounded_step!(RetentionWindow::load(
            claim.connection(),
            "dispatched_at",
            has_dead_at,
            now_ms,
            policy.dispatched_min_age_ms,
        ));
        let dead = match policy.dead_min_age_ms.filter(|_| policy.delete_dead) {
            Some(min_age_ms) => Some(bounded_step!(RetentionWindow::load(
                claim.connection(),
                "dead_at",
                has_dead_at,
                now_ms,
                min_age_ms,
            ))),
            None => None,
        };
        // 最老候选按终态时刻查询，id 与完成投递的次序可以不同。
        let oldest_dispatched = bounded_step!(oldest_candidate_age(
            claim.connection(),
            &dispatched,
            now_ms
        ));
        let oldest_dead = match &dead {
            Some(window) => bounded_step!(oldest_candidate_age(claim.connection(), window, now_ms)),
            None => None,
        };
        report.oldest_candidate_age_ms = oldest_dispatched.into_iter().chain(oldest_dead).max();

        for (window, approval) in std::iter::once((&dispatched, None)).chain(
            dead.as_ref()
                .map(|window| (window, policy.dead_approval.as_deref())),
        ) {
            loop {
                let candidates = bounded_step!(fetch_candidates(
                    claim.connection(),
                    window,
                    policy.batch_limit
                ));
                if candidates.is_empty() {
                    break;
                }
                // 独立清理也先确认能接纳处置凭据，避免给无法删除的死信反复发起归档。
                if approval.is_some() {
                    bounded_step!(verify_dead_disposal_schema_on(claim.connection()));
                }
                // 死信收据是处置凭据的来源，独立于已投递阶段的归档配置。
                let cleared = self
                    .settle_batch(
                        claim,
                        approval.is_some() || policy.archive_required,
                        archive,
                        &candidates,
                        deadline,
                        report,
                    )
                    .await?;
                if cleared == 0 {
                    return Ok(if report.budget_exhausted {
                        InnerEnd::BudgetAbandon
                    } else {
                        InnerEnd::Completed
                    });
                }
                // 归档回包时原会话可能已失效，写库前不得使用旧清理权限。
                bounded_step!(claim.ensure_held());
                match delete_candidates_committed(
                    claim.connection(),
                    window,
                    &candidates[..cleared],
                    approval,
                    deadline,
                )
                .await?
                {
                    TxOutcome::Committed(deleted) => {
                        if approval.is_some() {
                            report.deleted_dead += deleted;
                        } else {
                            report.deleted_dispatched += deleted;
                        }
                        // 并发维护改变过的候选留给下一轮重新检查年龄和归档证据。
                        if deleted < cleared as u64 {
                            return Ok(InnerEnd::Deferred);
                        }
                    }
                    TxOutcome::BudgetAbandon => return Ok(InnerEnd::BudgetAbandon),
                }
            }
        }
        Ok(InnerEnd::Completed)
    }

    /// 业务作用：为一批候选完成"归档收据在手"的删除前置，返回可进入最终复验的候选前缀长度。 收据获取顺序固定:先 `receipt_for_event` 重查（回包丢失后的幂等恢复），未归档才真实写入； 任一行拿不到收据即停止收集（保序：后续行留待下一轮），绝不跳行删除。
    ///
    /// 参数说明：
    /// - `claim`：领取本批候选的原清理会话。
    /// - `require_receipt`：本批是否必须取得匹配事件身份的归档收据。
    /// - `archive`：需要收据时使用的归档接口，缺失时报错。
    /// - `candidates`：按删除次序提供的完整候选快照。
    /// - `deadline`：本轮归档等待共用的绝对截止时刻。
    /// - `report`：累计归档确认次数及预算耗尽标记的目标。
    ///
    /// 返回：不要求收据时返回全批长度；要求时返回已取得匹配收据的前缀长度。预算耗尽时设置报告并停止，归档错误或收据身份错误返回失败，不执行数据库删除。
    async fn settle_batch<A>(
        &self,
        claim: &mut RetentionClaim,
        require_receipt: bool,
        archive: Option<&A>,
        candidates: &[RetentionCandidate],
        deadline: Instant,
        report: &mut RetentionRoundReport,
    ) -> Result<usize, OutboxStoreError>
    where
        A: OutboxArchive + ?Sized,
    {
        if !require_receipt {
            return Ok(candidates.len());
        }
        let archive = archive.ok_or_else(|| {
            OutboxStoreError::new("receipt-gated retention requires an archive target")
        })?;
        let mut cleared = 0;
        for candidate in candidates {
            // 单轮时间预算贯穿到逐候选归档:预算耗尽即停止收集(已取得收据的前缀仍可
            // 删除,后续候选留待下一轮);归档端悬挂由剩余预算作超时上界,超时按预算
            // 耗尽处理而不是错误——候选原位保留,公开执行器的 round_time_budget_ms
            // 合同不再被慢归档击穿。
            let now = Instant::now();
            if now >= deadline {
                report.budget_exhausted = true;
                break;
            }
            let remaining = deadline - now;
            let event = &candidate.event;
            let settled = tokio::time::timeout(remaining, async {
                // 查询旧收据和发起新归档是两个外部调用，任一等待期间都可能失去原会话。
                claim.ensure_held().await?;
                let receipt = match archive.receipt_for_event(event).await {
                    Ok(Some(receipt)) => receipt,
                    Ok(None) => {
                        claim.ensure_held().await?;
                        archive.archive(event).await?
                    }
                    Err(error) => return Err(error.into()),
                };
                if receipt.event_id != event.event_id {
                    return Err(OutboxStoreError::new(
                        "archive receipt identity does not match the outbox event",
                    ));
                }
                Ok(())
            })
            .await;
            match settled {
                Ok(result) => {
                    result?;
                }
                Err(_) => {
                    report.budget_exhausted = true;
                    break;
                }
            }
            report.archived += 1;
            cleared += 1;
        }
        Ok(cleared)
    }
}

/// 业务作用：按可清理事实的最早终态时间报告积压年龄。
///
/// 参数说明：
/// - `connection`：持有清理权威的会话。
/// - `window`：当前阶段冻结的分类与保留期。
/// - `now_ms`：本轮固定的时钟样本。
///
/// 返回：最老候选的毫秒年龄；没有候选时返回 None，查询失败返回错误。
async fn oldest_candidate_age(
    connection: &mut MySqlConnection,
    window: &RetentionWindow,
    now_ms: i64,
) -> Result<Option<i64>, OutboxStoreError> {
    let sql = format!(
        "SELECT CAST(ROUND((? / 1000.0 - UNIX_TIMESTAMP(MIN({}))) * 1000) AS SIGNED) \
         FROM outbox_event WHERE {}",
        window.time_column,
        window.eligibility(),
    );
    sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
        .bind(now_ms)
        .bind(window.cutoff_ms)
        .bind(window.history_cutoff_ms)
        .fetch_one(connection)
        .await
        .map_err(map_err)
}

/// 业务作用：按固定行数收集候选全量快照，为归档和提交前复验保留同一事实。
///
/// 参数说明：
/// - `connection`：持有清理权威的会话。
/// - `window`：当前阶段冻结的分类与保留期。
/// - `limit`：单批最多持有的候选数。
///
/// 返回：按主键升序返回候选，查询或字段解码失败时拒绝后续删除。
async fn fetch_candidates(
    connection: &mut MySqlConnection,
    window: &RetentionWindow,
    limit: u32,
) -> Result<Vec<RetentionCandidate>, OutboxStoreError> {
    let sql = format!(
        "SELECT id, event_id, aggregate_type, aggregate_id, event_type, payload, traceparent, tenant, channel, \
                CAST(attempts AS SIGNED) AS attempts, \
                CAST(UNIX_TIMESTAMP({}) * 1000000 AS SIGNED) AS terminal_time_us \
         FROM outbox_event WHERE {} ORDER BY id ASC LIMIT ?",
        window.time_column,
        window.eligibility(),
    );
    let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(window.cutoff_ms)
        .bind(window.history_cutoff_ms)
        .bind(limit)
        .fetch_all(connection)
        .await
        .map_err(map_err)?;
    rows.iter()
        .map(|row| {
            Ok(RetentionCandidate {
                id: row.try_get("id").map_err(map_err)?,
                terminal_time_us: row.try_get("terminal_time_us").map_err(map_err)?,
                attempts: row.try_get("attempts").map_err(map_err)?,
                channel: row.try_get("channel").map_err(map_err)?,
                event: OutboxEvent {
                    event_id: row.try_get("event_id").map_err(map_err)?,
                    aggregate_type: row.try_get("aggregate_type").map_err(map_err)?,
                    aggregate_id: row.try_get("aggregate_id").map_err(map_err)?,
                    event_type: row.try_get("event_type").map_err(map_err)?,
                    payload: row.try_get("payload").map_err(map_err)?,
                    traceparent: row.try_get("traceparent").map_err(map_err)?,
                    // 受信租户归因唯一来源是持久列;归档端据此选择隔离空间与授权,
                    // 绝不从 payload 或聚合字段推导身份。
                    tenant: row.try_get("tenant").map_err(map_err)?,
                },
            })
        })
        .collect()
}

/// 单个删除事务的收束方式——提交与预算中断是互斥的两种确定结果。
enum TxOutcome {
    /// 服务端已确认提交,行数为已生效事实。
    Committed(u64),
    /// 提交前被剩余预算截断;事务未提交,调用方弃连后由服务端回滚。
    BudgetAbandon,
}

/// 业务作用：在剩余预算内执行一个可取消的事务前语句;超时表示事务尚未提交,
/// 由调用方按预算中断处理。
macro_rules! before_commit {
    ($deadline:expr, $fut:expr) => {{
        let now = Instant::now();
        if now >= $deadline {
            return Ok(TxOutcome::BudgetAbandon);
        }
        match tokio::time::timeout($deadline - now, $fut).await {
            Ok(result) => result?,
            Err(_) => return Ok(TxOutcome::BudgetAbandon),
        }
    }};
}

/// 业务作用：在独占清理会话内，按归档快照复验并删除候选，仅为实际删除的死信写入处置凭据。
///
/// 参数说明：
/// - `connection`：持有清理权威的会话。
/// - `window`：与候选读取相同的分类和保留期截止。
/// - `candidates`：满足归档收据要求的有界候选前缀。
/// - `approval`：死信清理时使用的独立批准标识。
/// - `deadline`：提交前步骤共用的单轮时间预算。
///
/// 返回：提交明确成功时返回实际删除数；提交前预算耗尽时中断；提交应答未知时保留结果不确定语义。
async fn delete_candidates_committed(
    connection: &mut MySqlConnection,
    window: &RetentionWindow,
    candidates: &[RetentionCandidate],
    approval: Option<&str>,
    deadline: Instant,
) -> Result<TxOutcome, OutboxStoreError> {
    before_commit!(deadline, async {
        sqlx::raw_sql("BEGIN")
            .execute(&mut *connection)
            .await
            .map_err(map_err)
    });
    // 在删除前取得事务内的元数据锁，避免验表后被 DDL 换成无法回滚的表。
    before_commit!(deadline, async {
        sqlx::query("SELECT event_id FROM outbox_event LIMIT 0")
            .fetch_all(&mut *connection)
            .await
            .map_err(map_delete_err)?;
        verify_outbox_table_engine_on(connection, "outbox_event").await
    });
    if approval.is_some() {
        before_commit!(deadline, async {
            sqlx::query("SELECT event_id FROM outbox_dead_disposal LIMIT 0")
                .fetch_all(&mut *connection)
                .await
                .map_err(map_delete_err)?;
            verify_dead_disposal_schema_on(connection).await
        });
    }
    let event_ids: Vec<&str> = candidates
        .iter()
        .map(|candidate| candidate.event.event_id.as_str())
        .collect();
    // 在任何触发器可能改写事件前按主键顺序锁住本批身份，记录归档期间已消失的候选。
    let locked = before_commit!(
        deadline,
        lock_retention_events(connection, &event_ids, window.has_dead_at)
    );
    // 归档记录包含解码后的文本，统一编码才能按内容核对旧列；正文继续核对原始字节。
    let sql = format!(
        "DELETE FROM outbox_event WHERE id = ? AND {} \
         AND CAST(UNIX_TIMESTAMP({}) * 1000000 AS SIGNED) = ? \
         AND CAST(CONVERT(event_id USING utf8mb4) AS BINARY) = CAST(CONVERT(? USING utf8mb4) AS BINARY) \
         AND CAST(CONVERT(aggregate_type USING utf8mb4) AS BINARY) = CAST(CONVERT(? USING utf8mb4) AS BINARY) \
         AND CAST(CONVERT(aggregate_id USING utf8mb4) AS BINARY) = CAST(CONVERT(? USING utf8mb4) AS BINARY) \
         AND CAST(CONVERT(event_type USING utf8mb4) AS BINARY) = CAST(CONVERT(? USING utf8mb4) AS BINARY) \
         AND CAST(payload AS BINARY) = CAST(? AS BINARY) \
         AND CAST(CONVERT(traceparent USING utf8mb4) AS BINARY) <=> CAST(CONVERT(? USING utf8mb4) AS BINARY) \
         AND CAST(CONVERT(tenant USING utf8mb4) AS BINARY) = CAST(CONVERT(? USING utf8mb4) AS BINARY) \
         AND CAST(CONVERT(channel USING utf8mb4) AS BINARY) = CAST(CONVERT(? USING utf8mb4) AS BINARY) AND CAST(attempts AS SIGNED) = ?",
        window.eligibility(),
        window.time_column,
    );
    let mut deleted = HashSet::with_capacity(candidates.len());
    for candidate in candidates {
        let event_id = candidate.event.event_id.as_str();
        if !locked.contains_key(event_id) {
            continue;
        }
        // 已锁的候选也可能在归档期间改变；只有完整终态和内容仍一致才能删除。
        let result = before_commit!(deadline, async {
            sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
                .bind(candidate.id)
                .bind(window.cutoff_ms)
                .bind(window.history_cutoff_ms)
                .bind(candidate.terminal_time_us)
                .bind(&candidate.event.event_id)
                .bind(&candidate.event.aggregate_type)
                .bind(&candidate.event.aggregate_id)
                .bind(&candidate.event.event_type)
                .bind(&candidate.event.payload)
                .bind(&candidate.event.traceparent)
                .bind(&candidate.event.tenant)
                .bind(&candidate.channel)
                .bind(candidate.attempts)
                .execute(&mut *connection)
                .await
                .map_err(map_delete_err)
        });
        if result.rows_affected() == 0 {
            continue;
        }
        if result.rows_affected() != 1 {
            return Err(OutboxStoreError::new(
                "outbox retention event identity is ambiguous",
            ));
        }
        deleted.insert(event_id);
        if let Some(approval) = approval {
            // 保留既有处置账目的原始批准与收据，冲突时回滚源行删除和本批的其它写入。
            match before_commit!(deadline, disposal_matches(connection, event_id, approval)) {
                Some(true) => {}
                Some(false) => {
                    return Err(OutboxStoreError::new(
                        "outbox dead disposal conflicts with the archive receipt",
                    ))
                }
                None => {
                    let inserted = before_commit!(deadline, async {
                        sqlx::query(
                            "INSERT INTO outbox_dead_disposal (event_id, approval, receipt_event_id) VALUES (?, ?, ?)",
                        )
                        .bind(event_id)
                        .bind(approval)
                        .bind(event_id)
                        .execute(&mut *connection)
                        .await
                        .map_err(map_delete_err)
                    });
                    if inserted.rows_affected() != 1 {
                        return Err(OutboxStoreError::new(
                            "outbox dead disposal was not inserted",
                        ));
                    }
                }
            }
        }
    }
    // 复验本批变更之前锁到的行号和生命周期，防止同一 ID 被保留却由触发器恢复为待投递。
    let remaining = before_commit!(
        deadline,
        lock_retention_events(connection, &event_ids, window.has_dead_at)
    );
    for event_id in event_ids {
        let Some(before) = locked.get(event_id) else {
            continue;
        };
        let after = remaining.get(event_id);
        if !deleted.contains(event_id) {
            match after {
                None => return Err(OutboxStoreError::new(
                    "outbox retention candidate disappeared without disposal in the current batch",
                )),
                Some(after) if before != after => {
                    return Err(OutboxStoreError::new(
                        "outbox retention candidate changed lifecycle during disposal",
                    ))
                }
                Some(_) => {}
            }
            continue;
        }
        if after.is_some() {
            return Err(OutboxStoreError::new(
                "outbox retention event still exists after deletion",
            ));
        }
        if let Some(approval) = approval {
            if before_commit!(deadline, disposal_matches(connection, event_id, approval))
                != Some(true)
            {
                return Err(OutboxStoreError::new(
                    "outbox dead disposal was not persisted",
                ));
            }
        }
    }
    // 发出 COMMIT 后等待明确答复，避免截止时间掩盖数据库可能已完成的删除。
    if Instant::now() >= deadline {
        return Ok(TxOutcome::BudgetAbandon);
    }
    sqlx::raw_sql("COMMIT")
        .execute(&mut *connection)
        .await
        .map_err(map_commit_err)?;
    Ok(TxOutcome::Committed(deleted.len() as u64))
}

/// 锁定事实依次记录行号、成功与死信标记、两种终态时刻及失败计数。
type LockedLifecycle = (
    i64,
    Option<i64>,
    Option<i64>,
    Option<String>,
    Option<String>,
    Option<i64>,
);

/// 业务作用：用事务内当前读锁定本批事件，记录每个稳定身份当前的行号和生命周期。
///
/// 参数说明：
/// - `connection`：最终删除使用的事务连接。
/// - `event_ids`：本批归档候选的稳定身份。
/// - `has_dead_at`：旧表缺少死信时刻时只读取存在的时刻列。
///
/// 返回：仍存在的精确身份及锁定时的生命周期，锁竞争或存储错误时拒绝推进清理。
async fn lock_retention_events(
    connection: &mut MySqlConnection,
    event_ids: &[&str],
    has_dead_at: bool,
) -> Result<HashMap<String, LockedLifecycle>, OutboxStoreError> {
    if event_ids.is_empty() {
        return Ok(HashMap::new());
    }
    let dead_at = if has_dead_at {
        "CAST(dead_at AS CHAR)"
    } else {
        "CAST(NULL AS CHAR)"
    };
    let mut query = sqlx::QueryBuilder::<MySql>::new(format!(
        "SELECT event_id,id,CAST(dispatched AS SIGNED),CAST(dead AS SIGNED),CAST(dispatched_at AS CHAR), \
         {dead_at},CAST(attempts AS SIGNED) FROM outbox_event WHERE event_id IN (",
    ));
    let mut identities = query.separated(", ");
    for event_id in event_ids {
        identities.push_bind(event_id);
    }
    query.push(") ORDER BY id FOR UPDATE");
    let rows = query
        .build_query_as::<(
            String,
            i64,
            Option<i64>,
            Option<i64>,
            Option<String>,
            Option<String>,
            Option<i64>,
        )>()
        .fetch_all(connection)
        .await
        .map_err(map_delete_err)?;
    // 调用方以原字节判断集合成员，索引因排序规则返回的近似身份不能授权处置。
    Ok(rows
        .into_iter()
        .map(
            |(event_id, id, dispatched, dead, dispatched_at, dead_at, attempts)| {
                (
                    event_id,
                    (id, dispatched, dead, dispatched_at, dead_at, attempts),
                )
            },
        )
        .collect())
}

/// 业务作用：锁定死信处置记录，并按完整字节复核事件身份、批准和收据。
///
/// 参数说明：
/// - `connection`：源事件删除和死信处置共用的事务连接。
/// - `event_id`：源事件的稳定 ID，也是已验证收据的事件身份。
/// - `approval`：清理策略提供的独立批准标识。
///
/// 返回：无记录返回 None，唯一记录返回是否精确匹配，历史重复或读取失败时拒绝提交。
async fn disposal_matches(
    connection: &mut MySqlConnection,
    event_id: &str,
    approval: &str,
) -> Result<Option<bool>, OutboxStoreError> {
    let rows: Vec<(String, String, String)> = sqlx::query_as(
        "SELECT event_id, approval, receipt_event_id FROM outbox_dead_disposal WHERE event_id = ? LIMIT 2 FOR UPDATE",
    )
    .bind(event_id)
    .fetch_all(connection)
    .await
    .map_err(map_delete_err)?;
    match rows.as_slice() {
        [] => Ok(None),
        [(id, actual_approval, receipt_id)] => Ok(Some(
            id == event_id && actual_approval == approval && receipt_id == event_id,
        )),
        _ => Err(OutboxStoreError::new(
            "outbox dead disposal has multiple records for one event",
        )),
    }
}
