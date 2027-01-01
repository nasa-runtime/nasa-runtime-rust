//! PostgreSQL Outbox 保留、归档与清理执行器。
//!
//! retention 使用独立数据库 owner 行，不持有 dispatcher owner。候选读取和删除都复验 fencing；
//! 待投递行被 SQL 条件结构性排除，死信删除还要求独立批准与归档收据。

use std::{
    collections::HashMap,
    time::{Duration, Instant},
};

use naoutbox_core::{
    confirm_archive_receipt, ArchiveReceipt, OutboxArchive, OutboxRetentionPolicy,
    RetentionRoundReport, RETENTION_CANDIDATE_DEFERRED_REASON,
};
use sqlx::{Postgres, Row as _, Transaction};

use super::{
    ensure_owner_with_errors, map_err, verify_dead_disposal_schema_on, verify_owner,
    OutboxStoreError, OwnerClaim, PendingRow, PgOutbox, TransactionBudget, MAX_EVENT_ID_BYTES,
    OWNER_LEASE_MS, OWNER_LOCKS_UNAVAILABLE, TRANSACTION_BEGIN_TIMED_OUT,
    TRANSACTION_BUDGET_EXHAUSTED,
};

pub(super) const RETENTION_OWNER_ROLE: &str = "retention";
pub(super) const RETENTION_OWNER_LANE: &str = "global";
const RETENTION_BUDGET_EXHAUSTED_REASON: &str = "retention round time budget exhausted";

/// 领取及空结果复验共用的到期谓词，避免把 `SKIP LOCKED` 跳过的行当作没有候选。
const DUE_CANDIDATE: &str =
    "(dispatched AND NOT dead AND dead_at_ms IS NULL AND dispatched_at_ms <= $1) \
    OR ($2 AND dead AND NOT dispatched AND dispatched_at_ms IS NULL AND dead_at_ms <= $3)";

/// PostgreSQL 锁当前不可获得、死锁或语句因锁预算取消时使用的稳定原因。
pub const RETENTION_LOCK_CONTENTION_REASON: &str = "retention storage lock contention";

/// 删除事务 COMMIT 已发出但数据库应答无法确认时使用的稳定原因。
pub const RETENTION_COMMIT_UNCERTAIN_REASON: &str =
    "retention database commit acknowledgement is uncertain";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CandidateKind {
    Dispatched,
    Dead,
}

#[derive(Debug, Clone)]
/// 业务作用：保存保留清理候选的持久行、终态类别与进入该终态的时间证据。
struct RetentionCandidate {
    row: PendingRow,
    kind: CandidateKind,
    lifecycle_at_ms: i64,
}

impl PgOutbox {
    /// 业务作用：执行一轮有界 PostgreSQL Outbox 保留清理，待投递行在任何策略下都不会成为候选。
    ///
    /// 已投递行只在满足最小年龄后删除；需要归档时必须先取得可复验收据。死信还必须具备独立批准、
    /// 最小年龄和归档收据，处置事实与源行删除同事务提交。
    ///
    /// 参数说明：
    /// - `policy`：冻结保留策略。
    /// - `archive`：策略要求归档或删除死信时提供的幂等归档端。
    /// - `now_ms`：调用方注入的统一 epoch 毫秒时钟。
    ///
    /// 返回：只累计已确认提交事实的轮次报告；owner 竞争返回 `claim_contended`，策略、归档或数据库失败返回错误。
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
        if now_ms < 0 {
            return Err(OutboxStoreError::new(
                "retention clock must be non-negative",
            ));
        }
        if policy.archive_required && archive.is_none() {
            return Err(OutboxStoreError::new(
                "retention policy requires an archive target",
            ));
        }
        if policy.delete_dead && archive.is_none() {
            return Err(OutboxStoreError::new(
                "dead-letter retention always requires an archive target",
            ));
        }
        if natx_pgsql::in_transaction() {
            return Err(OutboxStoreError::new(
                "retention cannot run inside an ambient transaction",
            ));
        }

        let deadline =
            Instant::now() + std::time::Duration::from_millis(policy.round_time_budget_ms as u64);
        let lease_ms = policy
            .round_time_budget_ms
            .saturating_add(60_000)
            .max(OWNER_LEASE_MS);
        // retention 使用独立 role 权威；只有数据库授予 claim 后才允许读取或删除治理候选。
        let claim = match tokio::time::timeout(
            deadline.saturating_duration_since(Instant::now()),
            self.try_claim_owner(
                RETENTION_OWNER_ROLE,
                RETENTION_OWNER_LANE,
                lease_ms,
                Some(deadline),
            ),
        )
        .await
        {
            Ok(Ok(Some(claim))) => claim,
            Ok(Ok(None)) => {
                report.claim_contended = true;
                return Ok(());
            }
            Ok(Err(error))
                if almost_at_retention_deadline(deadline)
                    && (retention_deadline_error(&error, deadline)
                        || error.reason == OWNER_LOCKS_UNAVAILABLE) =>
            {
                report.budget_exhausted = true;
                return Ok(());
            }
            Ok(Err(error)) if error.reason == OWNER_LOCKS_UNAVAILABLE => {
                return Err(OutboxStoreError::new(RETENTION_LOCK_CONTENTION_REASON));
            }
            Ok(Err(error))
                if matches!(
                    error.reason.as_str(),
                    TRANSACTION_BEGIN_TIMED_OUT | TRANSACTION_BUDGET_EXHAUSTED
                ) =>
            {
                return Err(OutboxStoreError::new(
                    "retention owner transaction exceeded its claim budget",
                ));
            }
            Ok(Err(error)) => return Err(error),
            Err(_) => {
                report.budget_exhausted = true;
                return Ok(());
            }
        };

        let outcome = self
            .retention_round_owned(&claim, policy, archive, now_ms, deadline, report)
            .await;
        let remaining = deadline.saturating_duration_since(Instant::now());
        if matches!(&outcome, Err(error) if error.reason != RETENTION_CANDIDATE_DEFERRED_REASON) {
            if !remaining.is_zero() {
                // 已知失败同样尝试释放，但释放失败不能覆盖原始原因，由原租约到期门禁兜底。
                let _ = tokio::time::timeout(remaining, claim.release()).await;
            }
            return outcome;
        }

        if remaining.as_millis() == 0 {
            report.budget_exhausted = true;
            return Ok(());
        }
        // 完整轮和候选延期都执行受限释放。短阶段失败保持原分类，只有到了整轮截止才记预算耗尽。
        match tokio::time::timeout(remaining, claim.release()).await {
            Ok(Ok(())) => outcome,
            Ok(Err(error))
                if almost_at_retention_deadline(deadline)
                    && (retention_deadline_error(&error, deadline)
                        || error.reason == OWNER_LOCKS_UNAVAILABLE) =>
            {
                report.budget_exhausted = true;
                Ok(())
            }
            Ok(Err(error)) if error.reason == OWNER_LOCKS_UNAVAILABLE => {
                Err(OutboxStoreError::new(RETENTION_LOCK_CONTENTION_REASON))
            }
            Ok(Err(error)) => Err(error),
            Err(_) => {
                report.budget_exhausted = true;
                Ok(())
            }
        }
    }

    /// 业务作用：在已取得 retention owner 后执行候选、归档与精确删除主体。
    ///
    /// 参数说明：
    /// - `claim`：本轮 retention owner 权威。
    /// - `policy`：冻结保留策略。
    /// - `archive`：需要收据时使用的幂等归档端。
    /// - `now_ms`：统一 epoch 毫秒时钟。
    /// - `deadline`：包含 owner 竞争与释放在内的墙钟截止时刻。
    /// - `report`：取得 owner 前已经初始化的轮次报告。
    ///
    /// 返回：候选清空或预算耗尽时返回已确认事实；归档、失权或数据库失败返回错误。
    async fn retention_round_owned<A>(
        &self,
        claim: &OwnerClaim,
        policy: &OutboxRetentionPolicy,
        archive: Option<&A>,
        now_ms: i64,
        deadline: Instant,
        report: &mut RetentionRoundReport,
    ) -> Result<(), OutboxStoreError>
    where
        A: OutboxArchive + ?Sized,
    {
        report.oldest_candidate_age_ms = match self
            .oldest_candidate_age(claim, policy, now_ms, deadline)
            .await
        {
            Ok(age) => age,
            Err(error) if retention_deadline_error(&error, deadline) => {
                report.budget_exhausted = true;
                return Ok(());
            }
            Err(error) => return Err(error),
        };

        loop {
            if Instant::now() >= deadline {
                report.budget_exhausted = true;
                break;
            }
            let candidates = match self
                .fetch_retention_candidates(claim, policy, now_ms, deadline)
                .await
            {
                Ok(rows) => rows,
                Err(error) if retention_deadline_error(&error, deadline) => {
                    report.budget_exhausted = true;
                    break;
                }
                Err(error) => return Err(error),
            };
            if candidates.is_empty() {
                break;
            }

            let mut receipts = Vec::with_capacity(candidates.len());
            for candidate in &candidates {
                if Instant::now() >= deadline {
                    report.budget_exhausted = true;
                    break;
                }
                let needs_receipt =
                    policy.archive_required || candidate.kind == CandidateKind::Dead;
                let receipt = if needs_receipt {
                    let archive = archive.ok_or_else(|| {
                        OutboxStoreError::new("retention archive target is required")
                    })?;
                    let remaining = deadline.saturating_duration_since(Instant::now());
                    if remaining.is_zero() {
                        report.budget_exhausted = true;
                        break;
                    }
                    match tokio::time::timeout(
                        remaining,
                        confirm_archive_receipt(archive, &candidate.row.event),
                    )
                    .await
                    {
                        Ok(result) => {
                            let receipt = result?;
                            report.archived = report.archived.saturating_add(1);
                            Some(receipt)
                        }
                        Err(_) => {
                            // 归档调用被截止时不删除源行；下一轮先用 receipt_for_event 复验远端可能已落地的事实。
                            report.budget_exhausted = true;
                            break;
                        }
                    }
                } else {
                    None
                };
                receipts.push(receipt);
            }
            if receipts.len() != candidates.len() {
                break;
            }

            let deleted = match self
                .delete_retention_candidates(
                    claim,
                    policy,
                    now_ms,
                    deadline,
                    &candidates,
                    &receipts,
                )
                .await
            {
                Ok(deleted) => deleted,
                Err(error) if retention_deadline_error(&error, deadline) => {
                    report.budget_exhausted = true;
                    break;
                }
                Err(error) => return Err(error),
            };
            let mut deferred_candidate = false;
            for ((candidate, _receipt), was_deleted) in
                candidates.iter().zip(&receipts).zip(deleted)
            {
                if !was_deleted {
                    deferred_candidate = true;
                    continue;
                }
                match candidate.kind {
                    CandidateKind::Dispatched => {
                        report.deleted_dispatched = report.deleted_dispatched.saturating_add(1);
                    }
                    CandidateKind::Dead => {
                        report.deleted_dead = report.deleted_dead.saturating_add(1);
                    }
                }
            }
            if deferred_candidate {
                // 保留变化后的行，交给下一轮重新核对年龄和已有归档证据。本轮没有耗尽候选。
                return Err(OutboxStoreError::new(RETENTION_CANDIDATE_DEFERRED_REASON));
            }
        }

        Ok(())
    }

    /// 业务作用：在 retention fencing 下读取本轮最老可清理候选年龄。
    ///
    /// 参数说明：
    /// - `claim`：本轮 retention owner 权威。
    /// - `policy`：冻结保留策略。
    /// - `now_ms`：统一 epoch 毫秒时钟。
    /// - `deadline`：从申请连接起共用的轮次截止时间。
    ///
    /// 返回：存在候选时返回非负年龄；无候选返回 `None`；失权或数据库失败返回错误。
    async fn oldest_candidate_age(
        &self,
        claim: &OwnerClaim,
        policy: &OutboxRetentionPolicy,
        now_ms: i64,
        deadline: Instant,
    ) -> Result<Option<i64>, OutboxStoreError> {
        let (mut transaction, budget) = begin_retention(claim, deadline).await?;
        // 年龄观测会驱动治理决策，先复验 owner，避免失权实例继续产出本轮报告。
        ensure_owner_with_errors(&mut transaction, claim, map_statement_error).await?;
        let dispatched_before = now_ms.saturating_sub(policy.dispatched_min_age_ms);
        let dead_before = policy.dead_min_age_ms.map(|age| now_ms.saturating_sub(age));
        budget.apply(&mut transaction, None).await?;
        let oldest: Option<i64> = sqlx::query_scalar(
            "SELECT MIN(lifecycle_at_ms) FROM ( \
             SELECT dispatched_at_ms AS lifecycle_at_ms FROM outbox_event \
             WHERE dispatched AND NOT dead AND dead_at_ms IS NULL \
               AND dispatched_at_ms <= $1 \
             UNION ALL \
             SELECT dead_at_ms AS lifecycle_at_ms FROM outbox_event \
             WHERE $2 AND dead AND NOT dispatched AND dispatched_at_ms IS NULL AND dead_at_ms <= $3 \
             ) candidates",
        )
        .bind(dispatched_before)
        .bind(policy.delete_dead)
        .bind(dead_before.unwrap_or(-1))
        .fetch_one(&mut *transaction)
        .await
        .map_err(map_statement_error)?;
        budget.apply(&mut transaction, None).await?;
        transaction.commit().await.map_err(map_commit_error)?;
        Ok(oldest.map(|value| now_ms.saturating_sub(value).max(0)))
    }

    /// 业务作用：在短事务中复验 retention owner，并用 `FOR UPDATE SKIP LOCKED` 领取有界候选。
    ///
    /// 参数说明：
    /// - `claim`：本轮 retention owner 权威。
    /// - `policy`：冻结保留策略。
    /// - `now_ms`：统一 epoch 毫秒时钟。
    /// - `deadline`：从申请连接起共用的轮次截止时间。
    ///
    /// 返回：按生命周期与 `id` 稳定排序的候选；失权、提交不确定或数据库失败返回错误。
    async fn fetch_retention_candidates(
        &self,
        claim: &OwnerClaim,
        policy: &OutboxRetentionPolicy,
        now_ms: i64,
        deadline: Instant,
    ) -> Result<Vec<RetentionCandidate>, OutboxStoreError> {
        let (mut transaction, budget) = begin_retention(claim, deadline).await?;
        // 在候选加锁前先锁定 owner 行，确保本轮领取与权威复验属于同一数据库事务。
        ensure_owner_with_errors(&mut transaction, claim, map_statement_error).await?;
        let dispatched_before = now_ms.saturating_sub(policy.dispatched_min_age_ms);
        let dead_before = policy
            .dead_min_age_ms
            .map(|age| now_ms.saturating_sub(age))
            .unwrap_or(-1);
        budget.apply(&mut transaction, None).await?;
        let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT id, event_id, aggregate_type, aggregate_id, event_type, payload, traceparent, \
             tenant, channel, attempts::bigint, CASE WHEN dead THEN 1 ELSE 0 END AS candidate_kind, \
             CASE WHEN dead THEN dead_at_ms ELSE dispatched_at_ms END AS lifecycle_at_ms \
             FROM outbox_event WHERE {DUE_CANDIDATE} \
             ORDER BY lifecycle_at_ms ASC, id ASC LIMIT $4 FOR UPDATE SKIP LOCKED",
        )))
        .bind(dispatched_before)
        .bind(policy.delete_dead)
        .bind(dead_before)
        .bind(i64::from(policy.batch_limit))
        .fetch_all(&mut *transaction)
        .await
        .map_err(map_statement_error)?;
        if rows.is_empty() {
            // 非锁定读取确认是否有到期行被本轮跳过。已有候选仍不可领取时不能刷新最近成功时间。
            budget.apply(&mut transaction, None).await?;
            let due: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                "SELECT EXISTS (SELECT 1 FROM outbox_event WHERE {DUE_CANDIDATE})"
            )))
            .bind(dispatched_before)
            .bind(policy.delete_dead)
            .bind(dead_before)
            .fetch_one(&mut *transaction)
            .await
            .map_err(map_statement_error)?;
            if due {
                transaction.rollback().await.map_err(map_err)?;
                return Err(OutboxStoreError::new(RETENTION_LOCK_CONTENTION_REASON));
            }
        }
        let candidates = rows
            .into_iter()
            .map(|row| {
                let kind: i32 = row.try_get("candidate_kind").map_err(map_err)?;
                let lifecycle_at_ms: i64 = row.try_get("lifecycle_at_ms").map_err(map_err)?;
                let pending = super::parse_pending(row)?;
                Ok(RetentionCandidate {
                    row: pending,
                    kind: if kind == 1 {
                        CandidateKind::Dead
                    } else {
                        CandidateKind::Dispatched
                    },
                    lifecycle_at_ms,
                })
            })
            .collect::<Result<Vec<_>, OutboxStoreError>>()?;
        // 独立清理也须在请求外部归档前确认死信处置表可接纳凭据。
        if candidates
            .iter()
            .any(|candidate| candidate.kind == CandidateKind::Dead)
        {
            budget.apply(&mut transaction, None).await?;
            let event_id_capacity: i32 = sqlx::query_scalar(
                "SELECT CASE WHEN atttypid = 'varchar'::regtype AND atttypmod >= 4 \
                    THEN LEAST(atttypmod - 4, $1) ELSE $1 END \
                 FROM pg_attribute WHERE attrelid = to_regclass('outbox_event') \
                    AND attname = 'event_id' AND NOT attisdropped",
            )
            .bind(MAX_EVENT_ID_BYTES as i32)
            .fetch_one(&mut *transaction)
            .await
            .map_err(map_err)?;
            budget.apply(&mut transaction, None).await?;
            verify_dead_disposal_schema_on(
                &mut transaction,
                event_id_capacity,
                policy
                    .dead_approval
                    .as_deref()
                    .map_or(0, |approval| approval.chars().count()),
            )
            .await?;
        }
        budget.apply(&mut transaction, None).await?;
        transaction.commit().await.map_err(map_commit_error)?;
        Ok(candidates)
    }

    /// 业务作用：在同一 fenced 事务中写死信处置证据并按精确身份删除仍符合策略的候选。
    ///
    /// 参数说明：
    /// - `claim`：本轮 retention owner 权威。
    /// - `policy`：冻结保留策略。
    /// - `now_ms`：统一 epoch 毫秒时钟。
    /// - `deadline`：本轮墙钟截止时刻，用于收紧事务级锁等待与语句执行上限。
    /// - `candidates`：已经按批次领取并完成必要归档的候选。
    /// - `receipts`：与候选一一对应的可选归档收据。
    ///
    /// 返回：与候选一一对应的删除结果；失权、收据缺失、提交不确定或数据库失败返回错误。
    async fn delete_retention_candidates(
        &self,
        claim: &OwnerClaim,
        policy: &OutboxRetentionPolicy,
        now_ms: i64,
        deadline: Instant,
        candidates: &[RetentionCandidate],
        receipts: &[Option<ArchiveReceipt>],
    ) -> Result<Vec<bool>, OutboxStoreError> {
        let (mut transaction, budget) = begin_retention(claim, deadline).await?;
        let result = async {
            // 先锁定并复验 owner；失权实例无权删除事件。接下来的事件行锁只可使用剩余时间。
            ensure_owner_with_errors(&mut transaction, claim, map_statement_error).await?;
            let deleted = delete_and_verify(
                &mut transaction,
                &budget,
                policy,
                now_ms,
                candidates,
                receipts,
            )
            .await?;
            // 处置或删除的关联写入可能撤销控制权，最终复验失败时撤销删除与凭据。
            budget.apply(&mut transaction, None).await?;
            verify_owner(&mut transaction, claim).await?;
            budget.apply(&mut transaction, None).await?;
            Ok::<_, OutboxStoreError>(deleted)
        }
        .await;
        match result {
            Ok(deleted) => {
                // COMMIT 发出前最后检查期限，发出后等待明确应答，不把已提交的事实当作预算耗尽。
                if Instant::now() >= deadline {
                    transaction.rollback().await.map_err(map_err)?;
                    return Err(OutboxStoreError::new(RETENTION_BUDGET_EXHAUSTED_REASON));
                }
                transaction.commit().await.map_err(map_commit_error)?;
                Ok(deleted)
            }
            Err(error) => {
                transaction.rollback().await.map_err(map_err)?;
                Err(error)
            }
        }
    }
}

/// 业务作用：从取连接起限制清理事务，保留会话限制并启用清理阶段的锁等待上限。
/// 参数说明：
/// - `claim`：本轮清理租约的同库连接池和身份。
/// - `deadline`：整个清理轮次的绝对截止时间。
/// 返回：已启用数据库侧预算的事务和预算对象，超时或数据库失败时拒绝读写。
async fn begin_retention(
    claim: &OwnerClaim,
    deadline: Instant,
) -> Result<(Transaction<'static, Postgres>, TransactionBudget), OutboxStoreError> {
    let (mut transaction, mut budget) = TransactionBudget::begin(&claim.pool, deadline).await?;
    budget.limit_lock_wait(Duration::from_secs(5));
    budget.apply(&mut transaction, None).await?;
    Ok((transaction, budget))
}

/// 业务作用：在当前持锁事务内，以归档时的完整事件和终态核对删除资格，并结算实际删除的死信凭据。
///
/// 参数说明：
/// - `transaction`：已复验清理 owner 的事务。
/// - `budget`：限制同事务后续锁等待和写入的剩余预算。
/// - `policy`：冻结保留策略。
/// - `now_ms`：本轮固定的 epoch 毫秒时刻。
/// - `candidates`：领取的有界候选快照。
/// - `receipts`：与候选一一对应的归档结果。
///
/// 返回：每个候选的实际删除结果；收据、处置凭据或数据库校验失败时禁止提交。
async fn delete_and_verify(
    transaction: &mut Transaction<'_, Postgres>,
    budget: &TransactionBudget,
    policy: &OutboxRetentionPolicy,
    now_ms: i64,
    candidates: &[RetentionCandidate],
    receipts: &[Option<ArchiveReceipt>],
) -> Result<Vec<bool>, OutboxStoreError> {
    let event_ids: Vec<&str> = candidates
        .iter()
        .map(|candidate| candidate.row.event.event_id.as_str())
        .collect();
    // 删除前锁住整个批次，发布在归档窗口中的变化和本事务触发的连带删除必须分别判定。
    budget.apply(transaction, None).await?;
    let locked = lock_retention_events(transaction, &event_ids).await?;
    let mut deleted = Vec::with_capacity(candidates.len());
    let mut disposals = Vec::new();
    for (candidate, receipt) in candidates.iter().zip(receipts) {
        if !locked.contains_key(candidate.row.event.event_id.as_str()) {
            deleted.push(false);
            continue;
        }
        let (terminal_predicate, min_age) = match candidate.kind {
            CandidateKind::Dispatched => (
                "dispatched AND NOT dead AND dead_at_ms IS NULL AND dispatched_at_ms = $3 AND dispatched_at_ms <= $4",
                policy.dispatched_min_age_ms,
            ),
            CandidateKind::Dead => (
                "dead AND NOT dispatched AND dispatched_at_ms IS NULL AND dead_at_ms = $3 AND dead_at_ms <= $4",
                policy.dead_min_age_ms.unwrap_or(i64::MAX),
            ),
        };
        if (policy.archive_required || candidate.kind == CandidateKind::Dead) && receipt.is_none() {
            return Err(OutboxStoreError::new(
                "retention requires a matching archive receipt",
            ));
        }
        let event = &candidate.row.event;
        let sql = format!(
            "DELETE FROM outbox_event WHERE id = $1 AND event_id COLLATE \"C\" = $2 AND {terminal_predicate} \
             AND aggregate_type COLLATE \"C\" = $5 AND aggregate_id COLLATE \"C\" = $6 \
             AND event_type COLLATE \"C\" = $7 AND payload = $8 \
             AND traceparent COLLATE \"C\" IS NOT DISTINCT FROM $9 \
             AND tenant COLLATE \"C\" = $10 AND channel COLLATE \"C\" = $11 AND attempts::bigint = $12"
        );
        // 归档期间未持行锁，DELETE 必须复验现行的内容、身份、终态和原保留截止。
        budget.apply(transaction, None).await?;
        let affected = sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(candidate.row.id)
            .bind(&event.event_id)
            .bind(candidate.lifecycle_at_ms)
            .bind(now_ms.saturating_sub(min_age))
            .bind(&event.aggregate_type)
            .bind(&event.aggregate_id)
            .bind(&event.event_type)
            .bind(&event.payload)
            .bind(&event.traceparent)
            .bind(&event.tenant)
            .bind(&candidate.row.channel)
            .bind(candidate.row.attempts)
            .execute(&mut **transaction)
            .await
            .map_err(map_statement_error)?
            .rows_affected();
        if affected > 1 {
            return Err(OutboxStoreError::new(
                "outbox retention event identity is ambiguous",
            ));
        }
        deleted.push(affected == 1);
        if affected == 1 && candidate.kind == CandidateKind::Dead {
            let approval = policy
                .dead_approval
                .as_deref()
                .ok_or_else(|| OutboxStoreError::new("dead-letter retention requires approval"))?;
            let receipt = receipt.as_ref().ok_or_else(|| {
                OutboxStoreError::new("dead-letter retention requires an archive receipt")
            })?;
            // 仅为本次实际删除的死信持久化处置事实，先核实已有记录，禁止覆盖历史冲突。
            budget.apply(transaction, None).await?;
            match disposal_matches(transaction, &event.event_id, approval, &receipt.event_id)
                .await?
            {
                Some(true) => {}
                Some(false) => {
                    return Err(OutboxStoreError::new(
                        "outbox dead disposal conflicts with the archive receipt",
                    ))
                }
                None => {
                    budget.apply(transaction, None).await?;
                    let inserted = sqlx::query(
                        "INSERT INTO outbox_dead_disposal (event_id, approval, receipt_event_id, disposed_at_ms) VALUES ($1, $2, $3, $4)",
                    )
                    .bind(&event.event_id)
                    .bind(approval)
                    .bind(&receipt.event_id)
                    .bind(now_ms)
                    .execute(&mut **transaction)
                    .await
                    .map_err(map_statement_error)?;
                    if inserted.rows_affected() != 1 {
                        return Err(OutboxStoreError::new(
                            "outbox dead disposal was not inserted",
                        ));
                    }
                }
            }
            disposals.push((event.event_id.as_str(), approval, receipt.event_id.as_str()));
        }
    }
    // 清理事务独占约束时序；结算延迟触发器后再核对，防止提交时改写处置凭据。
    budget.apply(transaction, None).await?;
    sqlx::query("SET CONSTRAINTS ALL IMMEDIATE")
        .execute(&mut **transaction)
        .await
        .map_err(map_statement_error)?;
    // 结算触发器后复查锁定的身份及生命周期，同一 ID 被改回待投递也会阻止提交。
    budget.apply(transaction, None).await?;
    let remaining = lock_retention_events(transaction, &event_ids).await?;
    for (index, event_id) in event_ids.iter().enumerate() {
        let Some(before) = locked.get(*event_id) else {
            continue;
        };
        let after = remaining.get(*event_id);
        let was_deleted = deleted.get(index).copied().unwrap_or(false);
        if was_deleted && after.is_some() {
            return Err(OutboxStoreError::new(
                "outbox retention event still exists after deletion",
            ));
        }
        if !was_deleted {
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
        }
    }
    for (event_id, approval, receipt_id) in disposals {
        budget.apply(transaction, None).await?;
        if disposal_matches(transaction, event_id, approval, receipt_id).await? != Some(true) {
            return Err(OutboxStoreError::new(
                "outbox dead disposal was not persisted",
            ));
        }
    }
    Ok(deleted)
}

/// 锁定事实依次记录行号、成功与死信标记、两种终态时刻及失败计数。
type LockedLifecycle = (i64, bool, bool, Option<i64>, Option<i64>, Option<i64>);

/// 业务作用：按主键顺序锁定本批事件，记录稳定身份对应的行号和生命周期。
///
/// 参数说明：
/// - `connection`：持有清理 owner 的最终写入事务。
/// - `event_ids`：本轮选中的稳定事件身份。
///
/// 返回：按原字节匹配的源表身份及锁定时的生命周期，数据库错误或锁竞争会停止清理。
async fn lock_retention_events(
    connection: &mut sqlx::PgConnection,
    event_ids: &[&str],
) -> Result<HashMap<String, LockedLifecycle>, OutboxStoreError> {
    let rows: Vec<(
        String,
        i64,
        bool,
        bool,
        Option<i64>,
        Option<i64>,
        Option<i64>,
    )> = sqlx::query_as(
        "SELECT event_id,id,dispatched,dead,dispatched_at_ms,dead_at_ms,attempts::bigint \
         FROM outbox_event WHERE event_id COLLATE \"C\" = ANY($1::text[]) ORDER BY id FOR UPDATE",
    )
    .bind(event_ids)
    .fetch_all(connection)
    .await
    .map_err(map_statement_error)?;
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

/// 业务作用：锁定并逐字核对死信处置账目的身份、批准和收据。
///
/// 参数说明：
/// - `connection`：删除与处置共用的事务连接。
/// - `event_id`：实际删除的源事件 ID。
/// - `approval`：本次生效的独立批准。
/// - `receipt_id`：已与归档快照匹配的收据身份。
///
/// 返回：缺行返回 None，唯一记录返回是否匹配，历史重复或存储失败时拒绝提交。
async fn disposal_matches(
    connection: &mut sqlx::PgConnection,
    event_id: &str,
    approval: &str,
    receipt_id: &str,
) -> Result<Option<bool>, OutboxStoreError> {
    let rows: Vec<bool> = sqlx::query_scalar(
        "SELECT event_id COLLATE \"C\" = $1 AND approval COLLATE \"C\" = $2 AND receipt_event_id COLLATE \"C\" = $3 \
         FROM outbox_dead_disposal WHERE event_id = $1 LIMIT 2 FOR UPDATE",
    )
    .bind(event_id)
    .bind(approval)
    .bind(receipt_id)
    .fetch_all(connection)
    .await
    .map_err(map_statement_error)?;
    match rows.as_slice() {
        [] => Ok(None),
        [matches] => Ok(Some(*matches)),
        _ => Err(OutboxStoreError::new(
            "outbox dead disposal has multiple records for one event",
        )),
    }
}

/// 业务作用：将本轮时间耗尽与会话施加的更短等待拒绝区分，保留准确的清理报告。
/// 参数说明：
/// - `error`：连接池或数据库返回的脱敏失败原因。
/// - `deadline`：整个清理轮次的绝对截止点。
/// 返回：确认耗尽本轮预算时为真，部署方的更短锁超时等存储错误保留原分类。
fn retention_deadline_error(error: &OutboxStoreError, deadline: Instant) -> bool {
    matches!(
        error.reason.as_str(),
        RETENTION_BUDGET_EXHAUSTED_REASON
            | TRANSACTION_BEGIN_TIMED_OUT
            | TRANSACTION_BUDGET_EXHAUSTED
    ) || (error.reason == RETENTION_LOCK_CONTENTION_REASON
        && almost_at_retention_deadline(deadline))
}

/// 业务作用：按 PostgreSQL 毫秒精度判断是否已经到达轮次期限，避免把提前结束的领取阶段记作整轮耗尽。
/// 参数说明：
/// - `deadline`：清理入口确定的绝对轮次期限。
/// 返回：剩余时间处于数据库毫秒计时的舍入范围内时为真。
fn almost_at_retention_deadline(deadline: Instant) -> bool {
    deadline
        .saturating_duration_since(Instant::now())
        .as_millis()
        <= 1
}

/// 业务作用：把候选/删除 SQL 的 PostgreSQL 错误按锁竞争与通用存储失败分类。
///
/// 参数说明：
/// - `error`：SQLx 数据库错误。
///
/// 返回：锁不可用、死锁或查询取消映射为稳定竞争原因；其它错误返回通用脱敏分类。
fn map_statement_error(error: sqlx::Error) -> OutboxStoreError {
    if error
        .as_database_error()
        .and_then(|database| database.code())
        .is_some_and(|code| matches!(code.as_ref(), "55P03" | "40P01" | "57014"))
    {
        OutboxStoreError::new(RETENTION_LOCK_CONTENTION_REASON)
    } else {
        map_err(error)
    }
}

/// 业务作用：把 retention COMMIT 错误区分为明确拒绝、应答不确定与基础设施失败。
///
/// 参数说明：
/// - `error`：SQLx 提交阶段返回的错误。
///
/// 返回：不含 SQL、endpoint 或事件内容的稳定错误。
fn map_commit_error(error: sqlx::Error) -> OutboxStoreError {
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
