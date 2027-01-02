//! Outbox 的 MySQL 后端。
//!
//! **写侧**：`append` 经 [`natx::conn_for`] 选择句柄绑定的数据源——在同源
//! `natx::run_for`/带 datasource 的 `#[transactional]` 事务内调用时，业务表和事件表须使用 InnoDB，
//! 事件 INSERT 才能与业务写**同一事务原子提交或回滚**。事务外则走所选连接池。
//!
//! **投递侧**：每轮先竞争同库全表或单通道的 session advisory claim，再按 `id` 顺序领取。
//! 每次调用发布端前在原会话复验 claim，失权时停止本轮后缀，已发出的请求仍可能到达下游。
//! **至少一次**：下游消费者按 `event_id` 幂等去重。回写在持锁会话内提交。
//! 成功只按本轮精确 id 标记，绝不使用 `id <= max` 越权标记其它 dispatcher 的记录。
//! 事务确认提交后会推进进程内提交代际，受管 dispatcher 据此立即尝试投递；定时轮询继续承担
//! 跨进程写入、进程崩溃和通知合并后的持久化兜底，不作为正常提交的固定等待时间。
//!
//! **可选 DLT(毒丸死信,opt-in)**:[`MySqlOutbox::dispatch_batch_with_dlt`] 在保序投递之上给**首个失败行**
//! 记 `attempts`;连续失败达 `max_attempts` 即标 `dead=1` 移出投递流(死信),下一轮从其后继续——毒丸不再
//! 永久阻塞后续事件。**代价是明确的**:死信之后、同聚合根的后续事件会先于它落地(局部有序对毒丸让步);
//! 不接受此让步的场景继续用 [`MySqlOutbox::dispatch_batch`],该入口永不跳过,毒丸会阻塞直到人工介入。死信行保留
//! 全部字段供人工核对与重放。重放时恢复待投递标志并清空终态时间，设限租户须同步对账。
//!
//! 底层错误一律脱敏为 [`OutboxStoreError`](不回显 SQL/凭据/payload)。

#![forbid(unsafe_code)]

mod retention;
pub use retention::{RETENTION_COMMIT_UNCERTAIN_REASON, RETENTION_LOCK_CONTENTION_REASON};

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, OnceLock};
use std::time::Duration;

use naoutbox_core::{
    DispatchReport, DurableOutboxAppend, DurableOutboxDispatch, DurableOutboxQuota,
    DurableOutboxRetention, DurableOutboxWakeup, OutboxArchive, OutboxEvent, OutboxPublisher,
    OutboxRetentionPolicy, OutboxWriteContext, TENANT_QUOTA_EXCEEDED_REASON,
};
pub use naoutbox_core::{OutboxStoreError, RetentionRoundReport};
use sqlx::{pool::PoolConnection, Connection as _, MySql, MySqlConnection, Row as _};
use tokio::sync::watch;

/// 进程内提交代际只承担低延迟唤醒；数据库轮询仍是跨进程和崩溃恢复的最终事实来源。
// 提交信号以 datasource 与 lane 共同定界，避免一个业务链的提交唤醒无关 dispatcher。
type CommitSignalRegistry = BTreeMap<(String, String), watch::Sender<u64>>;
static COMMIT_SIGNALS: OnceLock<Mutex<CommitSignalRegistry>> = OnceLock::new();

/// 未路由 aggregate_type 的默认 lane；未安装任何路由时全部事件归入本 lane,
/// 行为与未分片的单 dispatcher 完全一致(分片是显式 opt-in)。
pub const DEFAULT_CHANNEL: &str = "global";

/// 进程级冻结的 aggregate_type → channel 路由。写侧按它为新行落 channel 列;
/// 一经安装不可变更——运行期换路由会把同一聚合根的先后事件拆进两个 lane。
static CHANNEL_ROUTES: OnceLock<BTreeMap<String, String>> = OnceLock::new();

/// 独立安装入口与受管计划共用写锁，避免冲突时只冻结配额或路由中的一项。
static POLICY_INSTALL: Mutex<()> = Mutex::new(());

/// 业务作用：校验 lane/通道名落在封闭字符集,可安全进入列值、advisory lock 名与指标标签。
///
/// 参数说明：
/// - `channel`: 待校验通道名。
///
/// 返回：小写字母数字与 `_-.`、长度 1..=64 时返回真。
pub fn valid_channel_name(channel: &str) -> bool {
    !channel.is_empty()
        && channel.len() <= 64
        && channel.bytes().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'_' | b'-' | b'.')
        })
}

/// 业务作用：安装进程级冻结通道路由——分片的显式 opt-in 开关,决定新事件的 lane 归属。
///
/// 路由必须在任何业务 append 之前安装(应用装配阶段),且进程生命周期内只允许一份:
/// 重复安装同一内容按幂等成功,内容不同立即拒绝——变更路由必须走新部署,保证同一
/// 聚合根二元组自始至终落在同一 lane。
///
/// 参数说明：
/// - `routes`: aggregate_type 到通道名的冻结映射;未列出的类型归入 [`DEFAULT_CHANNEL`]。
///
/// 返回：安装成功或幂等重放返回 `Ok`;通道名非法或与已安装内容不一致返回错误。
pub fn install_channel_routes(routes: BTreeMap<String, String>) -> Result<(), OutboxStoreError> {
    install_policy(None, Some(routes))
}

/// 业务作用：在首次受管写入前同时核对两项进程策略，防止重启时沿用本轮未声明的策略。
///
/// 参数说明：
/// - `quotas`：本轮全部受限租户，空表表示不设限。
/// - `routes`：本轮完整聚合路由，空表表示全部使用默认通道。
///
/// 返回：两项均合法且与已冻结内容兼容时完成，冲突时不写入任一新目录。两项都为空时只核对已有内容。
/// 调用方须在放行业务写入前完成安装，启动中止也不撤销已生效的进程策略。
pub fn install_outbox_write_policy(
    quotas: BTreeMap<String, u64>,
    routes: BTreeMap<String, String>,
) -> Result<(), OutboxStoreError> {
    install_policy(Some(quotas), Some(routes))
}

/// 业务作用：将单项登记与整份登记串行化，保留独立调用方分步安装的能力。
///
/// 参数说明：
/// - `quotas`：需核对的租户上限，缺省时不触及该目录。
/// - `routes`：需核对的聚合路由，缺省时不触及该目录。
///
/// 返回：指定目录均可安装时冻结内容，非法配置或进程内冲突时返回稳定错误。
fn install_policy(
    quotas: Option<BTreeMap<String, u64>>,
    routes: Option<BTreeMap<String, String>>,
) -> Result<(), OutboxStoreError> {
    for (aggregate_type, channel) in routes.iter().flatten() {
        if aggregate_type.is_empty() || aggregate_type.len() > 128 || !valid_channel_name(channel) {
            return Err(OutboxStoreError::new(
                "channel routes require bounded aggregate types and canonical channel names",
            ));
        }
    }
    for tenant in quotas.iter().flat_map(BTreeMap::keys) {
        if tenant.is_empty() || tenant.len() > 256 || tenant.chars().any(char::is_control) {
            return Err(OutboxStoreError::new(
                "outbox tenant quotas require bounded tenant names",
            ));
        }
    }
    // 旧计划可能已有提交的事件。必须在第一次不可撤销的安装前排除两类冲突。
    let _guard = POLICY_INSTALL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if routes
        .as_ref()
        .zip(CHANNEL_ROUTES.get())
        .is_some_and(|(new, old)| new != old)
    {
        return Err(OutboxStoreError::new(
            "channel routes are frozen for the process lifetime",
        ));
    }
    if quotas
        .as_ref()
        .zip(TENANT_QUOTAS.get())
        .is_some_and(|(new, old)| new != old)
    {
        return Err(OutboxStoreError::new(
            "outbox tenant quotas are frozen for the process lifetime",
        ));
    }
    // 未选择策略的应用只核对没有遗留限制，不抢占独立调用方首次显式安装的机会。
    if quotas.as_ref().is_some_and(BTreeMap::is_empty)
        && routes.as_ref().is_some_and(BTreeMap::is_empty)
    {
        return Ok(());
    }
    if let Some(quotas) = quotas {
        TENANT_QUOTAS.get_or_init(|| quotas);
    }
    if let Some(routes) = routes {
        CHANNEL_ROUTES.get_or_init(|| routes);
    }
    Ok(())
}

/// 业务作用：按冻结路由解析事件的 lane 归属;路由缺失或类型未列出时归入默认 lane。
///
/// 参数说明：
/// - `aggregate_type`: 事件聚合根类型。
///
/// 返回：稳定通道名;派生只依赖聚合类型,同一聚合根二元组必然同 lane。
pub fn channel_of(aggregate_type: &str) -> &'static str {
    match CHANNEL_ROUTES.get() {
        // 静态 OnceLock 的内容借用天然 'static。
        Some(routes) => routes
            .get(aggregate_type)
            .map(String::as_str)
            .unwrap_or(DEFAULT_CHANNEL),
        None => DEFAULT_CHANNEL,
    }
}

/// 进程级冻结的租户在飞事件配额表。列出的租户在 append 事务内原子预留、投递/死信
/// 裁决时同事务释放;未列出的租户不记账不设限——账本行锁会把同租户并发 append 串行化,
/// 这是配额的固有代价,只应由显式选择配额的租户承担。
static TENANT_QUOTAS: OnceLock<BTreeMap<String, u64>> = OnceLock::new();

/// 当前进程按租户在飞配额拒绝的 append 数(低基数计数,不携带租户标签)。
static QUOTA_REJECTIONS: AtomicU64 = AtomicU64::new(0);

/// 业务作用：安装进程级冻结的租户在飞事件配额——配额的显式 opt-in 开关。
///
/// 配额必须在任何业务 append 之前安装(应用装配阶段),进程生命周期内只允许一份:
/// 重复安装同一内容按幂等成功,内容不同立即拒绝。把某租户纳入配额前,该租户的全部
/// 写入必须已改走受信上下文入口,否则旧路径写入的行会在释放时造成账本漂移
/// (由有界对账收敛)。
///
/// 参数说明：
/// - `quotas`: 租户到在飞事件上限的冻结映射;`0` 表示禁止该租户任何新 append。
///
/// 返回：安装成功或幂等重放返回 `Ok`;租户名越界或与已安装内容不一致返回错误。
pub fn install_outbox_tenant_quotas(quotas: BTreeMap<String, u64>) -> Result<(), OutboxStoreError> {
    install_policy(Some(quotas), None)
}

/// 业务作用：查询租户的在飞事件上限;未安装配额或未列出的租户返回 `None`(不设限)。
///
/// 参数说明：
/// - `tenant`: 租户身份。
///
/// 返回：列出的租户返回上限,其余返回 `None`。
pub fn outbox_tenant_quota_of(tenant: &str) -> Option<u64> {
    TENANT_QUOTAS
        .get()
        .and_then(|quotas| quotas.get(tenant).copied())
}

/// 业务作用：判定本进程是否真正启用了 Outbox 租户配额。
///
/// 配额是显式 opt-in。未启用时，投递与死信裁决只访问事件表，不依赖配额账本。
/// 空映射视为未启用——它表达"提交了计划但没有任何受限租户",语义上等同不启用。
///
/// 参数说明: 无。
///
/// 返回：安装了非空配额表返回真。
fn tenant_quotas_enabled() -> bool {
    TENANT_QUOTAS.get().is_some_and(|quotas| !quotas.is_empty())
}

/// 业务作用：校验默认库的事件表支持事务回滚，且租户列和所有追加都写入的通道列满足合同。
///
/// 与租户配额无关:`OutboxWriteContext` 的租户上界是公开合同,`outbox_event.tenant`
/// 是每一笔受信写入都会落的列。未启用配额的存量部署若仍是窄列,191..=256 字节的
/// 合法租户可以通过全部身份校验,却在第一笔业务写入处被数据库拒绝。因此本校验在
/// 任何启用 Outbox 的应用 Ready 前无条件执行。
///
/// 参数说明: 无。
///
/// 返回：事件基表为 InnoDB、租户与通道宽度达标且死信时间不会自动更新时成功，结构不符或读取失败时返回脱敏错误。
pub async fn verify_outbox_event_schema() -> Result<(), OutboxStoreError> {
    verify_outbox_event_schema_for(natx::DEFAULT_DATASOURCE).await
}

/// 业务作用：读取 MySQL 事件基表所在的物理实例与数据库，用于排除指向同一表的多个发布计划。
///
/// 参数说明：
/// - `datasource`：待核对的受管数据源。
///
/// 返回：服务器身份和按服务器规则规范化的当前库名，连接或身份不可用时返回错误。
#[doc(hidden)]
pub async fn outbox_startup_database(
    datasource: &str,
) -> Result<(String, String), OutboxStoreError> {
    let mut connection = natx::conn_for(datasource).await.map_err(map_err)?;
    sqlx::query_as(
        "SELECT CAST(@@server_uuid AS CHAR), \
         CASE WHEN @@lower_case_table_names = 0 THEN DATABASE() ELSE LOWER(DATABASE()) END",
    )
    .fetch_one(connection.as_mut())
    .await
    .map_err(map_err)
}

/// 业务作用：在指定 datasource 上校验 Outbox 通用事件表合同。
///
/// 参数说明：
/// - `datasource`：是受管 Outbox 计划绑定的数据源。
///
/// 返回：InnoDB 事件表的租户、通道与终态时间列符合写入合同时成功，否则返回脱敏错误。
pub async fn verify_outbox_event_schema_for(
    datasource: impl AsRef<str>,
) -> Result<(), OutboxStoreError> {
    let datasource = natx::DatasourceRef::new(datasource).map_err(map_err)?;
    let mut conn = natx::conn_for(&datasource).await.map_err(map_err)?;
    verify_outbox_event_schema_on(conn.as_mut()).await
}

/// 业务作用：为死信裁决和死信清理核对可持久化的进入时间，允许普通 Block 部署保留旧表。
///
/// 参数说明：
/// - `datasource`：投递计划实际绑定的数据源。
///
/// 返回：当前库存在可空且不会自动更新的死信时间列时成功，缺列或类型不兼容时提示迁移，连接失败时返回脱敏错误。
pub async fn verify_outbox_dead_letter_schema_for(
    datasource: impl AsRef<str>,
) -> Result<(), OutboxStoreError> {
    let datasource = natx::DatasourceRef::new(datasource).map_err(map_err)?;
    let mut conn = natx::conn_for(&datasource).await.map_err(map_err)?;
    verify_required_dead_time_on(conn.as_mut()).await
}

/// 业务作用：在同一 MySQL 会话核对计划的事件写入、投递解码及死信处置合同。
///
/// 参数说明：
/// - `datasource`：受管投递计划使用的数据源。
/// - `max_attempts`：死信阈值，Block 策略传 None。
/// - `delete_dead`：保留策略是否删除已处置的死信。
///
/// 返回：所选路径结构可用且存量事件可判定、可读取时成功，否则返回脱敏的部署错误。
pub async fn verify_outbox_dispatch_schema_for(
    datasource: impl AsRef<str>,
    max_attempts: Option<u32>,
    delete_dead: bool,
) -> Result<(), OutboxStoreError> {
    let datasource = natx::DatasourceRef::new(datasource).map_err(map_err)?;
    let mut conn = natx::conn_for(&datasource).await.map_err(map_err)?;
    verify_outbox_event_schema_on(conn.as_mut()).await?;
    if max_attempts.is_some() || delete_dead {
        // 首次永久拒绝和死信清理均依赖死信时刻，必须在发布任何事件前确认列存在。
        verify_required_dead_time_on(conn.as_mut()).await?;
    }
    if delete_dead {
        // 清理须能从两种持久终态得到唯一时刻，旧 DATETIME 历史不能用当前连接时区推断。
        retention::retention_time_precision_on(conn.as_mut(), "dispatched_at").await?;
        retention::retention_time_precision_on(conn.as_mut(), "dead_at").await?;
        // 处置凭据须和源行删除一起提交，仅投递和标记死信的计划不依赖这张表。
        verify_dead_disposal_schema_on(conn.as_mut()).await?;
    }
    if let Some(limit) = max_attempts {
        let counter: Option<(String, String)> = sqlx::query_as(
            "SELECT DATA_TYPE, COLUMN_TYPE FROM information_schema.COLUMNS \
             WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'outbox_event' AND COLUMN_NAME = 'attempts' \
               AND GENERATION_EXPRESSION = ''",
        )
        .fetch_optional(conn.as_mut())
        .await
        .map_err(map_err)?;
        let supported = counter.is_some_and(|(data_type, column_type)| {
            let unsigned = column_type.contains("unsigned");
            let maximum = match (data_type.as_str(), unsigned) {
                ("bigint", _) | ("int", true) => u32::MAX,
                ("int", false) => i32::MAX as u32,
                ("mediumint", true) => 16_777_215,
                ("mediumint", false) => 8_388_607,
                ("smallint", true) => u16::MAX.into(),
                ("smallint", false) => i16::MAX as u32,
                ("tinyint", true) => u8::MAX.into(),
                ("tinyint", false) => i8::MAX as u32,
                _ => 0,
            };
            limit > 0 && limit <= maximum
        });
        // 阈值不可写入时首个越界事件会反复占住队头，扩列完成前禁止启动投递。
        if !supported {
            return Err(OutboxStoreError::new(
                "outbox_event.attempts cannot represent the retry budget (run outbox_attempts_capacity.up.sql)",
            ));
        }
    }
    verify_event_flags_on(conn.as_mut(), None).await?;
    let dead_time = has_dead_time(conn.as_mut()).await?;
    let state = terminal_time_conflict(dead_time);
    let sql = format!("SELECT EXISTS (SELECT 1 FROM outbox_event WHERE {state})");
    let inconsistent: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
        .fetch_one(conn.as_mut())
        .await
        .map_err(map_err)?;
    if inconsistent {
        return Err(OutboxStoreError::new(INCONSISTENT_TERMINAL_TIME));
    }
    verify_nullable_event_data_on(conn.as_mut()).await?;
    Ok(())
}

/// 业务作用：在接流前核验仅清理已投递事件的计划具有无歧义的终态时间列。
/// 参数说明：
/// - `datasource`：受管清理所绑定的 MySQL 数据源。
/// 返回：成功终态为可按绝对时刻读取的 TIMESTAMP 时通过，旧 DATETIME 须对账迁移。
pub async fn verify_outbox_dispatched_retention_schema_for(
    datasource: impl AsRef<str>,
) -> Result<(), OutboxStoreError> {
    let datasource = natx::DatasourceRef::new(datasource).map_err(map_err)?;
    let mut conn = natx::conn_for(&datasource).await.map_err(map_err)?;
    retention::retention_time_precision_on(conn.as_mut(), "dispatched_at").await?;
    Ok(())
}

const INCONSISTENT_TERMINAL_TIME: &str =
    "outbox_event has a terminal time inconsistent with dispatch state; reconcile stored events before dispatch";

// 保留原列索引定位，统一文本编码后再精确确认通道，避免两个独立 claim 选中同一事件。
const EXACT_CHANNEL: &str =
    "channel = ? AND CAST(CONVERT(channel USING utf8mb4) AS BINARY) = CAST(CONVERT(? USING utf8mb4) AS BINARY)";

/// 业务作用：定义启动验表和配额对账共用的终态冲突，兼容未保留死信时刻的旧表。
///
/// 参数说明：
/// - `has_dead_at`：事件表是否具有可选死信时间列。
///
/// 返回：固定 SQL 谓词，匹配时间指向与当前标记不同的终态的行。
fn terminal_time_conflict(has_dead_at: bool) -> &'static str {
    if has_dead_at {
        "(dispatched = 0 AND dispatched_at IS NOT NULL) OR (dead = 0 AND dead_at IS NOT NULL)"
    } else {
        "dispatched = 0 AND dispatched_at IS NOT NULL"
    }
}

/// 业务作用：在积压计数和领取前识别会被待投递谓词静默排除的非法状态。
///
/// 参数说明：
/// - `connection`：读取实际事件表的同库连接。
/// - `channel`：当前 lane，None 核对全表。
///
/// 返回：状态始终可判定时成功，NULL、超出布尔范围或相互矛盾的标记阻止投递并提示核对历史。
async fn verify_event_flags_on(
    connection: &mut MySqlConnection,
    channel: Option<&str>,
) -> Result<(), OutboxStoreError> {
    // 全局探测先于结构校验，保持它不依赖通道列，让缺列诊断由验表给出。
    let scope = if channel.is_some() {
        format!(" AND {EXACT_CHANNEL}")
    } else {
        String::new()
    };
    let sql = format!(
        "SELECT EXISTS (SELECT 1 FROM outbox_event WHERE (dispatched IS NULL OR dispatched < 0 OR dispatched > 1){scope}) \
             OR EXISTS (SELECT 1 FROM outbox_event WHERE (dead IS NULL OR dead < 0 OR dead > 1){scope}) \
             OR EXISTS (SELECT 1 FROM outbox_event WHERE dispatched = 1 AND dead = 1{scope})",
    );
    let mut check = sqlx::query_scalar(sqlx::AssertSqlSafe(sql));
    if let Some(channel) = channel {
        for _ in 0..3 {
            check = check.bind(channel).bind(channel);
        }
    }
    let invalid: bool = check.fetch_one(connection).await.map_err(map_err)?;
    if invalid {
        // 未知状态既不能计为已送达，也不能擅自重投；运维需用业务与下游事实恢复标记。
        return Err(OutboxStoreError::new(
            "outbox_event.dispatched or outbox_event.dead contains an invalid delivery state; reconcile stored events before dispatch",
        ));
    }
    Ok(())
}

/// 业务作用：允许存量干净的旧列继续接流，同时在首次发布前拒绝会让整批无法解码的空值。
///
/// 参数说明：
/// - `connection`：已通过结构核对的事件表连接。
///
/// 返回：必需字段有非空约束或现有数据无空值时成功，否则指出首个需要核对的列。
async fn verify_nullable_event_data_on(
    connection: &mut MySqlConnection,
) -> Result<(), OutboxStoreError> {
    const REQUIRED: &[&str] = &[
        "event_id",
        "aggregate_type",
        "aggregate_id",
        "event_type",
        "payload",
        "tenant",
        "channel",
        "attempts",
    ];
    let nullable: Vec<String> = sqlx::query_scalar(
        "SELECT COLUMN_NAME FROM information_schema.COLUMNS \
         WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'outbox_event' AND IS_NULLABLE = 'YES'",
    )
    .fetch_all(&mut *connection)
    .await
    .map_err(map_err)?;
    let columns: Vec<&str> = REQUIRED
        .iter()
        .copied()
        .filter(|column| nullable.iter().any(|name| name == column))
        .collect();
    if columns.is_empty() {
        return Ok(());
    }
    // 动态 SQL 的列名只取自固定清单；合并扫描，避免每个旧列各扫描一次事件表。
    let cases = columns
        .iter()
        .map(|column| format!("WHEN {column} IS NULL THEN '{column}'"))
        .collect::<Vec<_>>()
        .join(" ");
    let predicates = columns
        .iter()
        .map(|column| format!("{column} IS NULL"))
        .collect::<Vec<_>>()
        .join(" OR ");
    let sql = format!("SELECT CASE {cases} END FROM outbox_event WHERE {predicates} LIMIT 1");
    let invalid: Option<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
        .fetch_optional(connection)
        .await
        .map_err(map_err)?;
    if let Some(column) = invalid {
        return Err(OutboxStoreError::new(format!(
            "outbox_event.{column} contains NULL; reconcile stored events before dispatch",
        )));
    }
    Ok(())
}

/// 业务作用：确认死信路径使用的时刻列存在且只能由显式写入更新。
///
/// 参数说明：
/// - `connection`：投递计划使用的数据库连接。
///
/// 返回：死信时间列可写且允许 NULL 时成功，否则提示补齐迁移。
async fn verify_required_dead_time_on(
    connection: &mut MySqlConnection,
) -> Result<(), OutboxStoreError> {
    let columns: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM information_schema.COLUMNS \
         WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'outbox_event' AND COLUMN_NAME = 'dead_at' \
         AND IS_NULLABLE = 'YES' AND DATA_TYPE IN ('timestamp', 'datetime') \
         AND COLUMN_DEFAULT IS NULL AND EXTRA NOT LIKE '%on update%' AND GENERATION_EXPRESSION = ''",
    )
    .fetch_one(connection)
    .await
    .map_err(map_err)?;
    // 失败处理无论是否达到阈值都要访问该列，缺失会让首个永久失败反复阻塞后续事件。
    if columns != 1 {
        return Err(OutboxStoreError::new(
            "outbox requires nullable outbox_event.dead_at (run outbox_dead_lifecycle migration)",
        ));
    }
    Ok(())
}

/// 业务作用：核对 Outbox 表的实际引擎，避免回滚后留下可投递事件或错误的处置凭据。
///
/// 参数说明：
/// - `connection`：已选中 Outbox 事务库的 MySQL 会话。
/// - `table`：由后端选定的事件表或死信处置表。
///
/// 返回：当前库中能确认指定的 InnoDB 基表时成功，表缺失、引擎不符或元数据不可读时拒绝。
async fn verify_outbox_table_engine_on(
    connection: &mut MySqlConnection,
    table: &'static str,
) -> Result<(), OutboxStoreError> {
    let tables: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM information_schema.TABLES \
         WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ? \
         AND TABLE_TYPE = 'BASE TABLE' AND ENGINE = 'InnoDB'",
    )
    .bind(table)
    .fetch_one(connection)
    .await
    .map_err(map_err)?;
    // 不能依赖服务器的默认引擎或建表声明，既有表的真实引擎决定回滚是否生效。
    if tables != 1 {
        let detail = if table == "outbox_dead_disposal" {
            "outbox_dead_disposal must be an InnoDB base table in the selected database (run outbox_dead_disposal.up.sql if missing)"
        } else {
            "outbox_event must be an InnoDB base table in the selected database"
        };
        return Err(OutboxStoreError::new(detail));
    }
    Ok(())
}

/// 业务作用：保证死信处置凭据在同库事务中可写、可逐字复验，并且每个事件只有一条凭据。
///
/// 参数说明：
/// - `connection`：死信清理使用的数据库会话。
///
/// 返回：处置结构可用时成功，缺表、非事务引擎、字段或唯一约束不符时拒绝清理。
async fn verify_dead_disposal_schema_on(
    connection: &mut MySqlConnection,
) -> Result<(), OutboxStoreError> {
    verify_outbox_table_engine_on(connection, "outbox_dead_disposal").await?;
    verify_insert_defaults_on(
        connection,
        "outbox_dead_disposal",
        &["event_id", "approval", "receipt_event_id"],
    )
    .await?;
    let columns: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM information_schema.COLUMNS \
         WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'outbox_dead_disposal' \
           AND IS_NULLABLE = 'NO' AND GENERATION_EXPRESSION = '' \
           AND ((COLUMN_NAME IN ('event_id', 'approval', 'receipt_event_id') \
                 AND DATA_TYPE IN ('char','varchar','tinytext','text','mediumtext','longtext') \
                 AND CHARACTER_SET_NAME <> 'binary' \
                 AND CHARACTER_MAXIMUM_LENGTH >= CASE WHEN COLUMN_NAME = 'approval' THEN 128 ELSE ( \
                     SELECT source.CHARACTER_MAXIMUM_LENGTH FROM information_schema.COLUMNS source \
                     WHERE source.TABLE_SCHEMA = DATABASE() AND source.TABLE_NAME = 'outbox_event' \
                         AND source.COLUMN_NAME = 'event_id') END) \
                OR (COLUMN_NAME = 'disposed_at' AND DATA_TYPE IN ('timestamp','datetime') \
                    AND COLUMN_DEFAULT IS NOT NULL AND EXTRA NOT LIKE '%on update%'))",
    )
    .fetch_one(&mut *connection)
    .await
    .map_err(map_err)?;
    if columns != 4 {
        return Err(OutboxStoreError::new(
            "outbox_dead_disposal requires writable event_id and receipt_event_id as wide as outbox_event.event_id, approval capacity of 128 and a non-null disposition time default",
        ));
    }
    if !has_full_unique_key(connection, "outbox_dead_disposal", "event_id").await? {
        return Err(OutboxStoreError::new(
            "outbox_dead_disposal requires a full single-column unique index on event_id",
        ));
    }
    Ok(())
}

/// 业务作用：确认 INSERT 省略的列有值来源，避免事件或处置凭据写入在运行时被拒。
/// 参数说明：
/// - `connection`：实际写入使用的同库连接。
/// - `table`：事件或死信处置表。
/// - `provided`：INSERT 显式提供的列。
/// 返回：省略列可空、有默认值或由数据库生成时成功，否则报告首个必填列。
async fn verify_insert_defaults_on(
    connection: &mut MySqlConnection,
    table: &str,
    provided: &[&str],
) -> Result<(), OutboxStoreError> {
    let required: Vec<String> = sqlx::query_scalar(
        "SELECT COLUMN_NAME FROM information_schema.COLUMNS \
         WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ? \
         AND IS_NULLABLE = 'NO' AND COLUMN_DEFAULT IS NULL \
         AND GENERATION_EXPRESSION = '' AND EXTRA NOT LIKE '%auto_increment%' \
         ORDER BY ORDINAL_POSITION",
    )
    .bind(table)
    .fetch_all(connection)
    .await
    .map_err(map_err)?;
    if let Some(column) = required.iter().find(|name| {
        // MySQL 列名大小写不敏感，与 SQL 实际找列的方式一致。
        !provided
            .iter()
            .any(|provided| provided.eq_ignore_ascii_case(name))
    }) {
        return Err(OutboxStoreError::new(format!(
            "{table}.{column} requires a default or generated value for outbox INSERT",
        )));
    }
    Ok(())
}

/// 业务作用：确认表的稳定身份受完整单列唯一键仲裁，拒绝前缀、表达式和联合索引。
/// 参数说明：
/// - `connection`：事件及账本所在的 MySQL 会话。
/// - `table`：当前后端要求校验的固定表名。
/// - `column`：必须完整唯一的身份列。
/// 返回：存在完整唯一键时为真，元数据读取失败时返回错误。
async fn has_full_unique_key(
    connection: &mut MySqlConnection,
    table: &'static str,
    column: &'static str,
) -> Result<bool, OutboxStoreError> {
    sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM information_schema.STATISTICS \
         WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ? AND NON_UNIQUE = 0 \
         GROUP BY INDEX_NAME HAVING COUNT(*) = 1 AND COUNT(SUB_PART) = 0 AND MAX(COLUMN_NAME) = ?)",
    )
    .bind(table)
    .bind(column)
    .fetch_one(connection)
    .await
    .map_err(map_err)
}

/// 业务作用：在调用方已经持有的 MySQL 会话上复验 Outbox 通用事件表合同，避免组合验表
/// 为同一启动门禁额外占用连接池槽位。
///
/// 参数说明：
/// - `connection`：Ready 阶段独占持有的数据库会话。
///
/// 返回：InnoDB 事件基表的 tenant、channel 及终态时间列符合写入要求时成功，否则返回脱敏错误。
async fn verify_outbox_event_schema_on(
    connection: &mut MySqlConnection,
) -> Result<(), OutboxStoreError> {
    // 生产库可由外部迁移建表，Ready 必须独立核验，不能假定已走过自举入口。
    verify_outbox_table_engine_on(connection, "outbox_event").await?;
    let (tenant_width, channel_width, dispatched_time, invalid_dead_time): (
        Option<i64>,
        Option<i64>,
        i64,
        i64,
    ) = sqlx::query_as(
        "SELECT MAX(IF(COLUMN_NAME = 'tenant', CHARACTER_MAXIMUM_LENGTH, NULL)), \
                MAX(IF(COLUMN_NAME = 'channel', CHARACTER_MAXIMUM_LENGTH, NULL)), \
                COUNT(IF(COLUMN_NAME = 'dispatched_at' AND IS_NULLABLE = 'YES' \
                    AND DATA_TYPE IN ('timestamp', 'datetime') \
                    AND EXTRA NOT LIKE '%on update%' AND GENERATION_EXPRESSION = '', 1, NULL)), \
                COUNT(IF(COLUMN_NAME = 'dead_at' AND NOT (IS_NULLABLE = 'YES' \
                    AND DATA_TYPE IN ('timestamp', 'datetime') AND COLUMN_DEFAULT IS NULL \
                    AND EXTRA NOT LIKE '%on update%' AND GENERATION_EXPRESSION = ''), 1, NULL)) \
         FROM information_schema.COLUMNS \
         WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'outbox_event' \
         AND COLUMN_NAME IN ('tenant', 'channel', 'dispatched_at', 'dead_at')",
    )
    .fetch_one(&mut *connection)
    .await
    .map_err(map_err)?;
    match tenant_width {
        None => {
            return Err(OutboxStoreError::new(
                "outbox requires the outbox_event.tenant column (run outbox_event_tenant migration)",
            ));
        }
        Some(width) if width < TENANT_COLUMN_MIN_WIDTH => {
            return Err(OutboxStoreError::new(
                "outbox_event.tenant must be at least VARCHAR(256) (run outbox_tenant_width migration)",
            ));
        }
        Some(_) => {}
    }
    // 默认 global 同样显式写入 channel，按 lane 领取的索引则不属于普通写入合同。
    if channel_width.is_none_or(|width| width < 64) {
        return Err(OutboxStoreError::new(
            "outbox requires outbox_event.channel of at least VARCHAR(64) (run outbox_channel_lanes migration)",
        ));
    }
    // 追加已显式将 dispatched_at 写为 NULL；禁止自动更新时间，避免失败回写伪造投递时间。
    if dispatched_time != 1 {
        return Err(OutboxStoreError::new(
            "outbox_event.dispatched_at must be a nullable time column without ON UPDATE",
        ));
    }
    if invalid_dead_time != 0 {
        // 普通 Block 的旧结构可以没有 dead_at，因此兼容追加不引用它；已有列须以 NULL 开始。
        return Err(OutboxStoreError::new(
            "outbox_event.dead_at must be a nullable time column with DEFAULT NULL and without ON UPDATE",
        ));
    }
    verify_outbox_event_storage_on(connection).await
}

/// 业务作用：校验写入所需列和投递读取使用的主键、事件身份仲裁，避免接流后留下无法领取的事件。
///
/// 参数说明：
/// - `connection`：与事件写入和投递绑定同一数据库的会话。
///
/// 返回：主键可生成并按 i64 解码、事件唯一性完整且必要列可用时成功，否则指出不兼容的结构。
async fn verify_outbox_event_storage_on(
    connection: &mut MySqlConnection,
) -> Result<(), OutboxStoreError> {
    let id: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM information_schema.COLUMNS \
         WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'outbox_event' AND COLUMN_NAME = 'id' \
           AND IS_NULLABLE = 'NO' AND EXTRA LIKE '%auto_increment%' \
           AND DATA_TYPE IN ('tinyint', 'smallint', 'mediumint', 'int', 'bigint') \
           AND COLUMN_TYPE NOT LIKE '%unsigned%'",
    )
    .fetch_one(&mut *connection)
    .await
    .map_err(map_err)?;
    if id != 1 {
        return Err(OutboxStoreError::new(
            "outbox_event.id must be a signed AUTO_INCREMENT integer for dispatch",
        ));
    }
    // 追加只写固定事件字段，额外必填列没有值来源时必须在接流前拒绝。
    verify_insert_defaults_on(
        connection,
        "outbox_event",
        &[
            "event_id",
            "aggregate_type",
            "aggregate_id",
            "event_type",
            "payload",
            "traceparent",
            "tenant",
            "channel",
            "dispatched",
            "dead",
            "attempts",
            "dispatched_at",
        ],
    )
    .await?;
    let columns: Vec<String> = sqlx::query_scalar(
        "SELECT COLUMN_NAME FROM information_schema.COLUMNS \
         WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'outbox_event' \
           AND (COLUMN_NAME = 'created_at' AND COLUMN_DEFAULT IS NOT NULL \
             OR COLUMN_NAME <> 'created_at' AND GENERATION_EXPRESSION = '' \
                 AND (COLUMN_NAME NOT IN ('event_id','aggregate_type','aggregate_id','event_type','tenant','channel','traceparent') \
                      OR (DATA_TYPE IN ('char','varchar','tinytext','text','mediumtext','longtext') \
                          AND CHARACTER_SET_NAME <> 'binary' \
                          AND (COLUMN_NAME <> 'event_id' OR CHARACTER_MAXIMUM_LENGTH >= 36) \
                          AND (COLUMN_NAME <> 'traceparent' OR (IS_NULLABLE = 'YES' AND CHARACTER_MAXIMUM_LENGTH >= 64)))) \
                 AND (COLUMN_NAME NOT IN ('attempts','dispatched','dead') \
                      OR DATA_TYPE IN ('tinyint','smallint','mediumint','int','bigint')) \
                 AND (COLUMN_NAME <> 'payload' OR DATA_TYPE IN ('varbinary','tinyblob','blob','mediumblob','longblob')))",
    )
    .fetch_all(&mut *connection)
    .await
    .map_err(map_err)?;
    for column in [
        "event_id",
        "aggregate_type",
        "aggregate_id",
        "event_type",
        "tenant",
        "channel",
        "payload",
        "traceparent",
        "attempts",
        "dispatched",
        "dead",
        "created_at",
    ] {
        if !columns.iter().any(|name| name == column) {
            return Err(OutboxStoreError::new(format!(
                "outbox_event.{column} is missing or incompatible with insert and dispatch",
            )));
        }
    }
    // 唯一前缀、联合唯一键及生成表达式均无法替代完整 event_id 仲裁；索引名可以调整。
    let (primary, unique_event): (i64, i64) = sqlx::query_as(
        "SELECT COUNT(IF(index_name = 'PRIMARY' AND column_name = 'id', 1, NULL)), \
                COUNT(IF(column_name = 'event_id', 1, NULL)) \
         FROM (SELECT INDEX_NAME AS index_name, MAX(COLUMN_NAME) AS column_name \
               FROM information_schema.STATISTICS \
               WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'outbox_event' AND NON_UNIQUE = 0 \
               GROUP BY INDEX_NAME HAVING COUNT(*) = 1 AND COUNT(SUB_PART) = 0) AS full_unique",
    )
    .fetch_one(connection)
    .await
    .map_err(map_err)?;
    if primary != 1 || unique_event == 0 {
        return Err(OutboxStoreError::new(
            "outbox_event requires a single-column id primary key and a full single-column unique index on event_id",
        ));
    }
    Ok(())
}

/// 租户列的最小合同宽度,与 `OutboxWriteContext`/Saga `TenantId` 的公开上界一致。
const TENANT_COLUMN_MIN_WIDTH: i64 = 256;

/// 业务作用：校验启用配额所需的持久结构已就位——把"迁移漏跑"从运行期投递中断
/// 提前成暴露在启动门禁上的失败。
///
/// 只在真正启用配额时有意义:未启用的部署不依赖这些结构,调用本函数直接放行。
///
/// 参数说明: 无。
///
/// 返回：未启用或结构齐备返回 `Ok`;缺列/缺表返回指明缺失项的脱敏错误。
pub async fn verify_outbox_tenant_quota_schema() -> Result<(), OutboxStoreError> {
    verify_outbox_tenant_quota_schema_for(natx::DEFAULT_DATASOURCE).await
}

/// 业务作用：在指定 datasource 上复验 Outbox 租户配额账本与通用事件表。
///
/// 参数说明：
/// - `datasource`：是受管 Outbox 计划绑定的数据源。
///
/// 返回：未启用配额或结构齐备时成功；名称、连接或账本合同缺失时失败。
pub async fn verify_outbox_tenant_quota_schema_for(
    datasource: impl AsRef<str>,
) -> Result<(), OutboxStoreError> {
    if !tenant_quotas_enabled() {
        return Ok(());
    }
    let datasource = natx::DatasourceRef::new(datasource).map_err(map_err)?;
    let mut conn = natx::conn_for(&datasource).await.map_err(map_err)?;
    // 配额校验复用当前会话执行通用合同，合法的单连接池不会因验表内部再次取连接而
    // 自我等待；独立调用本入口时仍完整覆盖 tenant 列存在性与宽度。
    verify_outbox_event_schema_on(conn.as_mut()).await?;
    verify_outbox_quota_engine_on(conn.as_mut()).await?;
    // 账本更新同时写计数和初始化标记，生成列虽然能读取，仍无法作为提交权威。
    let writable: Vec<String> = sqlx::query_scalar(
        "SELECT COLUMN_NAME FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE() \
         AND TABLE_NAME = 'outbox_tenant_quota' AND IS_NULLABLE = 'NO' AND GENERATION_EXPRESSION = '' \
         AND ((COLUMN_NAME = 'in_flight' AND DATA_TYPE = 'bigint' AND COLUMN_TYPE LIKE '%unsigned%') \
           OR (COLUMN_NAME = 'initialized' AND DATA_TYPE = 'tinyint' AND COLUMN_TYPE NOT LIKE '%unsigned%'))",
    )
    .fetch_all(conn.as_mut())
    .await
    .map_err(map_err)?;
    for (column, column_type) in [
        ("in_flight", "BIGINT UNSIGNED"),
        ("initialized", "signed TINYINT"),
    ] {
        if !writable.iter().any(|name| name == column) {
            return Err(OutboxStoreError::new(format!(
                "outbox_tenant_quota.{column} must be a writable non-null {column_type}"
            )));
        }
    }
    let ledger_width: Option<i64> = sqlx::query_scalar(
        "SELECT CHARACTER_MAXIMUM_LENGTH FROM information_schema.COLUMNS \
         WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'outbox_tenant_quota' \
         AND COLUMN_NAME = 'tenant_id'",
    )
    .fetch_one(conn.as_mut())
    .await
    .map_err(map_err)?;
    if ledger_width.is_none_or(|width| width < TENANT_COLUMN_MIN_WIDTH) {
        return Err(OutboxStoreError::new(
            "outbox_tenant_quota.tenant_id must be at least VARCHAR(256) (run outbox_tenant_width migration)",
        ));
    }
    if !has_full_unique_key(conn.as_mut(), "outbox_tenant_quota", "tenant_id").await? {
        return Err(OutboxStoreError::new(
            "outbox_tenant_quota requires a full single-column unique index on tenant_id",
        ));
    }
    // 每个设限租户的账本必须已由对账初始化:存量待投递行未入账时,其投递/死信释放
    // 会扣掉新行名额。Ready 期 fail-fast,不把部署错误拖到首次业务 append。
    if let Some(quotas) = TENANT_QUOTAS.get() {
        for tenant in quotas.keys() {
            if !matches!(
                MySqlOutbox::read_tenant_quota(conn.as_mut(), tenant, false).await?,
                Some((_, 1))
            ) {
                return Err(OutboxStoreError::new(
                    "outbox tenant quota ledger for a capped tenant is not initialized; run reconcile_outbox_tenant_quota after every writer runs the accounting binary",
                ));
            }
        }
    }
    Ok(())
}

/// 业务作用：在同库会话核对配额账本能与业务事件事务一起回滚。
///
/// 参数说明：
/// - `connection`：已选择事件与账本所在数据库的 MySQL 会话。
///
/// 返回：存在对应 InnoDB 基表时成功，缺表、视图、引擎不符或读取失败时返回脱敏错误。
async fn verify_outbox_quota_engine_on(
    connection: &mut MySqlConnection,
) -> Result<(), OutboxStoreError> {
    let tables: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() \
         AND TABLE_NAME = 'outbox_tenant_quota' AND TABLE_TYPE = 'BASE TABLE' AND ENGINE = 'InnoDB'",
    )
    .fetch_one(connection)
    .await
    .map_err(map_err)?;
    // 账本若不可回滚，业务失败也会消耗名额，因此在第一笔账本写入前拒绝。
    if tables != 1 {
        return Err(OutboxStoreError::new(
            "outbox_tenant_quota must be an InnoDB base table in the selected database (run outbox_tenant_quota migration)",
        ));
    }
    Ok(())
}

/// 业务作用：读取当前进程按租户配额拒绝的 append 总数,供低基数观测面导出。
///
/// 参数说明: 无。
///
/// 返回：进程内累计拒绝数。
pub fn outbox_quota_rejections_total() -> u64 {
    QUOTA_REJECTIONS.load(Ordering::Relaxed)
}

/// 配额账本建表语句(部署应由迁移拥有 schema;此处便于演示环境自举)。
const CREATE_QUOTA_TABLE_SQL: &str = "CREATE TABLE IF NOT EXISTS outbox_tenant_quota ( \
     tenant_id VARCHAR(256) NOT NULL, \
     in_flight BIGINT UNSIGNED NOT NULL DEFAULT 0, \
     initialized TINYINT NOT NULL DEFAULT 0, \
     updated_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6), \
     PRIMARY KEY (tenant_id) \
     ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin";

/// 死信处置事实表建表语句:每条被保留清理删除的死信都持久化批准标识与收据身份。
const CREATE_DEAD_DISPOSAL_SQL: &str = "CREATE TABLE IF NOT EXISTS outbox_dead_disposal ( \
     event_id CHAR(36) NOT NULL, \
     approval VARCHAR(128) NOT NULL, \
     receipt_event_id CHAR(36) NOT NULL, \
     disposed_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6), \
     PRIMARY KEY (event_id) \
     ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin";

/// outbox 表建表语句(部署应由迁移拥有 schema;此处便于演示环境自举)。
const CREATE_TABLE_SQL: &str = "CREATE TABLE IF NOT EXISTS outbox_event ( \
     id BIGINT NOT NULL AUTO_INCREMENT, \
     event_id CHAR(36) NOT NULL, \
     aggregate_type VARCHAR(128) NOT NULL, \
     aggregate_id VARCHAR(256) NOT NULL, \
     event_type VARCHAR(128) NOT NULL, \
     payload LONGBLOB NOT NULL, \
     traceparent VARCHAR(64) NULL, \
     tenant VARCHAR(256) NOT NULL DEFAULT 'system', \
     channel VARCHAR(64) NOT NULL DEFAULT 'global', \
     dispatched TINYINT NOT NULL DEFAULT 0, \
     attempts BIGINT NOT NULL DEFAULT 0, \
     dead TINYINT NOT NULL DEFAULT 0, \
     dead_at TIMESTAMP(6) NULL, \
     created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP, \
     dispatched_at TIMESTAMP(6) NULL, \
     PRIMARY KEY (id), \
     UNIQUE KEY uk_event_id (event_id), \
     KEY idx_dispatchable (dispatched, dead, id), \
     KEY idx_channel_dispatchable (channel, dispatched, dead, id), \
     KEY idx_tenant_dispatchable (tenant, dispatched, dead, id), \
     KEY idx_retention_dispatched (dispatched, dead, dispatched_at), \
     KEY idx_retention_dead (dead, dead_at), \
     KEY idx_dead (dead, id) \
     ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4";

/// 一条待投递行(带 DB 主键 id,供投递成功后 `mark_dispatched`)。
#[derive(Debug, Clone)]
struct PendingRow {
    id: i64,
    channel: String,
    /// 成功回写只能保留领取时的失败历史，不能接受触发器或其它写入方改动计数。
    attempts: i64,
    event: OutboxEvent,
}

/// 带租户上下文的追加结果，区分首写、持久重放及无副作用的配额拒绝。
enum ContextAppend {
    Inserted,
    Replayed,
    QuotaExceeded,
}

/// 事务最终应保存的事件。受信追加的租户取自上下文，投递结果的租户和通道取自领取快照。
struct ExpectedEvent<'a> {
    id: i64,
    event: &'a OutboxEvent,
    tenant: &'a str,
    channel: &'a str,
    attempts: i64,
    dispatched_at: Option<&'a str>,
    dead_at: Option<&'a str>,
    /// 仅阻塞策略使用的旧表允许缺少死信时间列。
    has_dead_at: bool,
}

impl ExpectedEvent<'_> {
    /// 业务作用：在最后一条可能触发跨表写入的语句之后，按字节复核事件内容与投递状态。
    ///
    /// 参数说明：
    /// - `connection`：仍持有事件行锁的写入事务连接。
    ///
    /// 返回：完整事件与预期一致时返回真，缺行或漂移返回假，读取失败返回脱敏错误。
    async fn matches(&self, connection: &mut MySqlConnection) -> Result<bool, OutboxStoreError> {
        // 旧字符列与连接编码可能不同，转换到同一编码后按字节比较，避免误判身份或忽略尾空格。
        // 正文直接比较原始字节，避免转换内容或回传大载荷。
        const VERIFY: &str = "SELECT 1 FROM outbox_event WHERE id = ? \
            AND CAST(CONVERT(event_id USING utf8mb4) AS BINARY) = CAST(CONVERT(? USING utf8mb4) AS BINARY) \
            AND CAST(CONVERT(tenant USING utf8mb4) AS BINARY) = CAST(CONVERT(? USING utf8mb4) AS BINARY) \
            AND CAST(CONVERT(channel USING utf8mb4) AS BINARY) = CAST(CONVERT(? USING utf8mb4) AS BINARY) \
            AND CAST(CONVERT(aggregate_type USING utf8mb4) AS BINARY) = CAST(CONVERT(? USING utf8mb4) AS BINARY) \
            AND CAST(CONVERT(aggregate_id USING utf8mb4) AS BINARY) = CAST(CONVERT(? USING utf8mb4) AS BINARY) \
            AND CAST(CONVERT(event_type USING utf8mb4) AS BINARY) = CAST(CONVERT(? USING utf8mb4) AS BINARY) \
            AND CAST(payload AS BINARY) = CAST(? AS BINARY) \
            AND CAST(CONVERT(traceparent USING utf8mb4) AS BINARY) <=> CAST(CONVERT(? USING utf8mb4) AS BINARY) \
            AND attempts = ? AND dispatched = ? AND dispatched_at <=> CAST(? AS DATETIME(6)) AND dead = ?";
        let suffix = if self.has_dead_at {
            " AND dead_at <=> CAST(? AS DATETIME(6))"
        } else {
            ""
        };
        let sql = format!("{VERIFY}{suffix} FOR UPDATE");
        let mut check = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(self.id)
            .bind(&self.event.event_id)
            .bind(self.tenant)
            .bind(self.channel)
            .bind(&self.event.aggregate_type)
            .bind(&self.event.aggregate_id)
            .bind(&self.event.event_type)
            .bind(&self.event.payload)
            .bind(&self.event.traceparent)
            .bind(self.attempts)
            .bind(self.dispatched_at.is_some())
            .bind(self.dispatched_at)
            .bind(self.dead_at.is_some());
        if self.has_dead_at {
            check = check.bind(self.dead_at);
        }
        let matched = check.fetch_optional(connection).await.map_err(map_err)?;
        Ok(matched.is_some())
    }
}

/// 业务作用：在持有 Outbox 权威的专用会话内进入无歧义的 UTC，供终态写入和保留期比较使用。
/// 参数说明：
/// - `connection`：发生错误或取消会被关闭的独占 MySQL 会话。
/// 返回：成功时返回待恢复的原时区，已经是 UTC 时为空；切换失败时由权威守卫弃连。
async fn enter_outbox_utc(
    connection: &mut MySqlConnection,
) -> Result<Option<String>, OutboxStoreError> {
    let prior: String = sqlx::query_scalar("SELECT @@SESSION.time_zone")
        .fetch_one(&mut *connection)
        .await
        .map_err(map_err)?;
    if prior == "+00:00" {
        return Ok(None);
    }
    // UTC 没有重复或不存在的本地时段。设置会话状态后须由原会话恢复，失败或取消则关闭。
    sqlx::query("SET SESSION time_zone = '+00:00'")
        .execute(connection)
        .await
        .map_err(map_err)?;
    Ok(Some(prior))
}

/// 业务作用：将原时区恢复到同一物理会话，防止 Outbox 的 UTC 合同污染其他池中业务。
/// 参数说明：
/// - `connection`：仍由 Outbox 权威守卫独占的 MySQL 会话。
/// - `prior`：本轮切换前捕获的会话时区；没有切换时为空。
/// 返回：确认原时区恢复后才允许释放并回池，失败时保留关闭责任。
async fn restore_outbox_time_zone(
    connection: &mut MySqlConnection,
    prior: Option<String>,
) -> Result<(), sqlx::Error> {
    if let Some(prior) = prior {
        sqlx::query("SET SESSION time_zone = ?")
            .bind(prior)
            .execute(connection)
            .await?;
    }
    Ok(())
}

/// 业务作用：在回写事务中按真实列精度取得同库终态时刻，供写入和最终复验共用。
///
/// 参数说明：
/// - `connection`：持有投递权威并已进入 UTC 的同库写入事务。
/// - `column`：由调用方选定的成功时间或进入死信的时间列。
///
/// 返回：数据库会话给出的可精确写回时刻；缺列、精度不明或查询失败时回滚回写。
async fn terminal_time_on(
    connection: &mut MySqlConnection,
    column: &'static str,
) -> Result<String, OutboxStoreError> {
    // 显式按列精度取时，秒级旧列仍有确定值，且不会由隐式舍入改变保留期起点。
    let time: Option<String> = sqlx::query_scalar(
        "SELECT DATE_FORMAT(CASE DATETIME_PRECISION \
            WHEN 0 THEN CURRENT_TIMESTAMP(0) WHEN 1 THEN CURRENT_TIMESTAMP(1) \
            WHEN 2 THEN CURRENT_TIMESTAMP(2) WHEN 3 THEN CURRENT_TIMESTAMP(3) \
            WHEN 4 THEN CURRENT_TIMESTAMP(4) WHEN 5 THEN CURRENT_TIMESTAMP(5) \
            WHEN 6 THEN CURRENT_TIMESTAMP(6) END, '%Y-%m-%d %H:%i:%s.%f') \
         FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE() \
           AND TABLE_NAME = 'outbox_event' AND COLUMN_NAME = ?",
    )
    .bind(column)
    .fetch_optional(connection)
    .await
    .map_err(map_err)?
    .flatten();
    time.ok_or_else(|| {
        OutboxStoreError::new(format!(
            "outbox_event.{column} cannot store a terminal time"
        ))
    })
}

/// 业务作用：区分普通阻塞策略的旧表与具备死信时间的事件表，避免可选列成为无条件 SQL 依赖。
///
/// 参数说明：
/// - `connection`：实际写入事件的同库事务连接。
///
/// 返回：存在死信时间列时返回真，缺列返回假，元数据不可读时中止回写。
async fn has_dead_time(connection: &mut MySqlConnection) -> Result<bool, OutboxStoreError> {
    let count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM information_schema.COLUMNS \
         WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'outbox_event' AND COLUMN_NAME = 'dead_at'",
    )
    .fetch_one(connection)
    .await
    .map_err(map_err)?;
    Ok(count != 0)
}

/// 绑定 MySQL session advisory lock 的 dispatcher 连接。
///
/// 正常路径必须先调用 [`Self::release`]：确认 `RELEASE_LOCK` 成功后连接才会回到 pool。错误返回、
/// future cancellation 或 panic 会走 [`Drop`]，把 pooled connection 标为 close-on-drop；物理连接关闭
/// 后 MySQL 才能可靠释放该 session 持有的 named lock。不能只把连接普通归还 pool，否则锁会跟着
/// session 留在池中。
struct DispatchClaim {
    connection: Option<PoolConnection<MySql>>,
    /// 回写进入 UTC 前捕获的会话时区。
    restore_time_zone: Option<String>,
    /// lane 名;`None` 表示未分片的全表 dispatcher claim(锁名不带通道后缀)。
    channel: Option<String>,
}

impl DispatchClaim {
    /// 业务作用：在竞争 named lock 前建立保有连接关闭责任的 claim。
    /// 参数说明：
    /// - `connection`：即将竞争锁的独占池连接。
    /// - `channel`：当前通道，缺省时使用全表锁。
    /// 返回：异常或取消时会关闭原会话的 claim 守卫。
    fn new(connection: PoolConnection<MySql>, channel: Option<&str>) -> Self {
        Self {
            connection: Some(connection),
            restore_time_zone: None,
            channel: channel.map(str::to_owned),
        }
    }

    /// 业务作用：借用绑定 named lock 的底层 MySQL session，确保领取、发布标记与释放使用同一会话。
    ///
    /// 参数说明：无。
    ///
    /// 返回：claim guard 独占持有的可变 MySQL 连接。
    fn connection(&mut self) -> &mut MySqlConnection {
        self.connection
            .as_mut()
            .expect("dispatch claim connection must exist until release")
    }

    /// 业务作用：在原物理会话复验当前全表或通道锁，确保只有持权实例能继续发布或写回。
    /// 参数说明: 无。
    /// 返回：确认锁归属时成功，超时、断连或锁已转移时返回错误并保留关闭责任。
    async fn ensure_held(&mut self) -> Result<(), OutboxStoreError> {
        let connection = self
            .connection
            .as_mut()
            .expect("dispatch claim connection must exist until release");
        let owns_lock: Option<bool> = tokio::time::timeout(
            Duration::from_secs(2),
            sqlx::query_scalar(
                "SELECT IS_USED_LOCK(SHA2(CONCAT('nasa-outbox:', DATABASE(), COALESCE(CONCAT(':', ?), '')), 256)) = CONNECTION_ID()",
            )
            .bind(self.channel.as_deref())
            .fetch_one(&mut **connection),
        )
        .await
        .map_err(|_| OutboxStoreError::new("outbox dispatch ownership check timed out"))?
        .map_err(map_err)?;
        if owns_lock != Some(true) {
            return Err(OutboxStoreError::new("outbox dispatch ownership was lost"));
        }
        Ok(())
    }

    /// 业务作用：按已领取顺序逐条发布，在开始新的外部副作用前复验原会话的权威。
    /// 参数说明：
    /// - `rows`：本轮按顺序领取的候选。
    /// - `publisher`：能确认事件接收的下游发布端。
    /// 返回：成功前缀与首个发布错误；锁归属不可确认时整轮返回存储错误，未确认事件保留重投。
    async fn publish_in_order<P>(
        &mut self,
        rows: &[PendingRow],
        publisher: &P,
    ) -> Result<DispatchReport, OutboxStoreError>
    where
        P: OutboxPublisher + ?Sized,
    {
        let mut report = DispatchReport {
            published: 0,
            total: rows.len(),
            first_error: None,
        };
        for row in rows {
            // 前一次网络等待可能长于会话存活时间，原连接失权后不能开始发送下一条。
            self.ensure_held().await?;
            match publisher.publish(&row.event).await {
                Ok(()) => report.published += 1,
                Err(error) => {
                    report.first_error = Some(error);
                    break;
                }
            }
        }
        Ok(report)
    }

    /// 业务作用：在当前 session 明确没有取得 claim 时解除兜底关闭，让健康连接正常回池。
    ///
    /// 参数说明：无。
    ///
    /// 返回：无；本方法消费 guard 并归还连接所有权。
    fn disarm(mut self) {
        let _ = self.connection.take();
    }

    /// 业务作用：复原写入时区并显式释放 named lock，完成后才允许连接回池。
    ///
    /// 参数说明：无。
    ///
    /// 返回：无；释放结果不确定时保留关闭责任，由 `Drop` 关闭物理会话。
    async fn release(mut self) {
        let prior = self.restore_time_zone.take();
        if restore_outbox_time_zone(self.connection(), prior)
            .await
            .is_err()
        {
            return;
        }
        let channel = self.channel.take();
        let released: Result<Option<i64>, _> = sqlx::query_scalar(
            "SELECT RELEASE_LOCK(SHA2(CONCAT('nasa-outbox:', DATABASE(), COALESCE(CONCAT(':', ?), '')), 256))",
        )
        .bind(channel)
        .fetch_one(self.connection())
        .await;
        if matches!(released, Ok(Some(1))) {
            let _ = self.connection.take();
        }
        // 失败/非 owner:保留 connection 给 Drop，关闭 session 兜底释放可能仍持有的锁。
    }
}

impl Drop for DispatchClaim {
    /// 业务作用：未确认 `RELEASE_LOCK` 时关闭物理连接，阻止 named lock 随池连接泄漏。
    ///
    /// 参数说明：无。
    ///
    /// 返回：无；只标记连接在析构时关闭，不执行阻塞 I/O。
    fn drop(&mut self) {
        if let Some(connection) = self.connection.as_mut() {
            connection.close_on_drop();
        }
    }
}

/// MySQL outbox；句柄固定 datasource，避免多库部署隐式落到默认池。
#[derive(Debug, Clone)]
pub struct MySqlOutbox {
    datasource: natx::DatasourceRef,
}

impl Default for MySqlOutbox {
    /// 业务作用：以兼容语义构造绑定默认 datasource 的 Outbox。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：与 [`MySqlOutbox::new`] 相同的轻量句柄。
    fn default() -> Self {
        Self::new()
    }
}

impl MySqlOutbox {
    /// 业务作用：创建绑定默认 datasource 的轻量 Outbox 入口，不提前建连或取得 dispatcher claim。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：可在事务写侧或独立投递侧复用的轻量句柄。
    pub fn new() -> Self {
        Self {
            datasource: natx::DatasourceRef::default(),
        }
    }

    /// 业务作用：创建绑定命名 datasource 的 Outbox 入口。
    ///
    /// 参数说明：
    /// - `datasource`：为启动期已注册的数据源名称。
    ///
    /// 返回：写入、查询与投递操作固定使用该 datasource；名称非法时在 I/O 前失败。
    pub fn with_datasource(datasource: impl AsRef<str>) -> Result<Self, OutboxStoreError> {
        Ok(Self {
            datasource: natx::DatasourceRef::new(datasource)
                .map_err(|_| OutboxStoreError::new("invalid outbox datasource name"))?,
        })
    }

    /// 业务作用：读取该 Outbox 全部持久、claim 与治理操作绑定的 datasource 身份。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：不可变、不含连接信息的 qualifier 引用。
    pub fn datasource_ref(&self) -> &natx::DatasourceRef {
        &self.datasource
    }

    /// 业务作用：在任何事务写 SQL 前复验 ambient transaction 与 Outbox 绑定到同一 datasource。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：事务存在且身份一致时成功；缺少事务或跨 datasource 时返回稳定脱敏分类。
    fn require_ambient_datasource(&self) -> Result<(), OutboxStoreError> {
        match natx::current_datasource() {
            Some(current) if current == self.datasource => Ok(()),
            Some(_) => Err(OutboxStoreError::new(
                "ambient transaction datasource mismatch",
            )),
            None => Err(OutboxStoreError::new("ambient transaction is required")),
        }
    }

    /// 业务作用：为受控自举环境创建 Outbox 表，并把历史演示表补齐稳定身份、死信字段和投递索引。
    ///
    /// 参数说明: 无。
    ///
    /// 连接来自已经初始化的 `natx` 默认池。
    ///
    /// 返回：完成 InnoDB 事件表自举时成功，表引擎不符、建表或历史回填失败时返回脱敏存储错误。
    pub async fn ensure_schema() -> Result<(), OutboxStoreError> {
        Self::ensure_schema_for(natx::DEFAULT_DATASOURCE).await
    }

    /// 业务作用：在指定 datasource 上建立受控自举所需的 Outbox 结构。
    ///
    /// 参数说明：
    /// - `datasource`：是启动期已注册的数据源名称。
    ///
    /// 返回：完成指定库的 InnoDB 事件表自举时成功，名称、连接、表引擎或 DDL 不满足要求时返回脱敏错误。
    pub async fn ensure_schema_for(datasource: impl AsRef<str>) -> Result<(), OutboxStoreError> {
        let datasource = natx::DatasourceRef::new(datasource).map_err(map_err)?;
        let mut conn = natx::conn_for(&datasource).await.map_err(map_err)?;
        Self::ensure_schema_on_connection(&mut conn).await
    }

    /// 业务作用：复用调用方已持有的 MySQL 连接建立当前 Outbox 结构，使外层 schema
    /// 互斥权覆盖历史收敛与索引建立。
    ///
    /// 参数说明：
    /// - `conn`：是调用方已取得 schema 互斥权的连接。
    ///
    /// 返回：完成自举并确认 InnoDB 事件基表、租户列与通道列时成功，结构不符、扩列或回填失败时返回脱敏错误。
    pub async fn ensure_schema_on_connection(
        conn: &mut natx::Conn,
    ) -> Result<(), OutboxStoreError> {
        sqlx::query(CREATE_TABLE_SQL)
            .execute(conn.as_mut())
            .await
            .map_err(map_err)?;
        // IF NOT EXISTS 会保留旧表引擎。先拒绝无法回滚的表，避免后续补列或回填改变历史数据。
        verify_outbox_table_engine_on(conn.as_mut(), "outbox_event").await?;
        // 既有表升级兜底(CREATE IF NOT EXISTS 不改旧表):best-effort 补 DLT 两列,已存在则忽略错误。
        // 部署环境仍应由迁移拥有 schema;这里只服务演示环境自举的平滑升级。
        for statement in [
            "ALTER TABLE outbox_event ADD COLUMN attempts BIGINT NOT NULL DEFAULT 0",
            "ALTER TABLE outbox_event ADD COLUMN dead TINYINT NOT NULL DEFAULT 0",
            "ALTER TABLE outbox_event ADD COLUMN event_id CHAR(36) NULL",
        ] {
            let _ = sqlx::query(statement).execute(conn.as_mut()).await;
        }
        // 旧 demo 表补事件 id；UUID 只在 migration 期生成一次，后续重投始终复用同一 id。
        sqlx::query("UPDATE outbox_event SET event_id = UUID() WHERE event_id IS NULL")
            .execute(conn.as_mut())
            .await
            .map_err(map_err)?;
        let _ = sqlx::query(
            "ALTER TABLE outbox_event MODIFY event_id CHAR(36) NOT NULL, \
             ADD UNIQUE KEY uk_event_id (event_id)",
        )
        .execute(conn.as_mut())
        .await;
        // 指标抓取与 dispatcher 共用控制面数据库；必须先补齐覆盖索引，避免历史表按总行数扫描，
        // 也避免本地死信长期停留在 dispatched=0 区间时拖慢每一轮待投递查询。
        for statement in [
            "ALTER TABLE outbox_event ADD INDEX idx_dispatchable (dispatched, dead, id)",
            "ALTER TABLE outbox_event ADD INDEX idx_dead (dead, id)",
        ] {
            let _ = sqlx::query(statement).execute(conn.as_mut()).await;
        }
        // 通道列与按通道领取索引:历史行由列默认值一次性归入 'global' 默认 lane;
        // 该归属规则一经发布不可更改,否则同一聚合根的历史事件会被拆进两个 lane。
        for statement in [
            "ALTER TABLE outbox_event ADD COLUMN channel VARCHAR(64) NOT NULL DEFAULT 'global'",
            "ALTER TABLE outbox_event ADD INDEX idx_channel_dispatchable (channel, dispatched, dead, id)",
        ] {
            let _ = sqlx::query(statement).execute(conn.as_mut()).await;
        }
        // 死信时刻列:死信保留期必须从"进入死信"起算,而不是从创建起算——长期待投递
        // 后刚标死的行不允许立即成为清理候选。
        let _ = sqlx::query("ALTER TABLE outbox_event ADD COLUMN dead_at TIMESTAMP(6) NULL")
            .execute(conn.as_mut())
            .await;
        // 保留清理的时间过滤与最老候选聚合按生命周期时刻走索引:缺它们时聚合退化为
        // 全表扫描,预算在第一次检查前就被大表吃光。
        for statement in [
            "ALTER TABLE outbox_event ADD INDEX idx_retention_dispatched (dispatched, dead, dispatched_at)",
            "ALTER TABLE outbox_event ADD INDEX idx_retention_dead (dead, dead_at)",
        ] {
            let _ = sqlx::query(statement).execute(conn.as_mut()).await;
        }
        // 租户列:历史行与未携带上下文的 append 固定归入 system 租户;租户身份只能由
        // 受信写入上下文填充,不得从 payload 解析。配额账本表随建。
        for statement in [
            "ALTER TABLE outbox_event ADD COLUMN tenant VARCHAR(256) NOT NULL DEFAULT 'system'",
            "ALTER TABLE outbox_event ADD INDEX idx_tenant_dispatchable (tenant, dispatched, dead, id)",
        ] {
            let _ = sqlx::query(statement).execute(conn.as_mut()).await;
        }
        sqlx::query(CREATE_QUOTA_TABLE_SQL)
            .execute(conn.as_mut())
            .await
            .map_err(map_err)?;
        // MODIFY 会重新继承表默认排序规则。已达标的列必须保留原有宽度和精确身份迁移结果。
        for (table, column, widen) in [
            (
                "outbox_event",
                "tenant",
                "ALTER TABLE outbox_event MODIFY COLUMN tenant VARCHAR(256) NOT NULL DEFAULT 'system'",
            ),
            (
                "outbox_tenant_quota",
                "tenant_id",
                "ALTER TABLE outbox_tenant_quota MODIFY COLUMN tenant_id VARCHAR(256) \
                 CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin NOT NULL",
            ),
        ] {
            let width: i64 = sqlx::query_scalar(
                "SELECT CHARACTER_MAXIMUM_LENGTH FROM information_schema.COLUMNS \
                 WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ? AND COLUMN_NAME = ?",
            )
            .bind(table)
            .bind(column)
            .fetch_one(conn.as_mut())
            .await
            .map_err(map_err)?;
            if width < TENANT_COLUMN_MIN_WIDTH {
                sqlx::query(widen)
                    .execute(conn.as_mut())
                    .await
                    .map_err(map_err)?;
            }
        }
        sqlx::query(CREATE_DEAD_DISPOSAL_SQL)
            .execute(conn.as_mut())
            .await
            .map_err(map_err)?;
        // 旧演示库的配额账本补初始化标记列;生产环境由正式 migration 拥有该变更。
        let _ = sqlx::query(
            "ALTER TABLE outbox_tenant_quota ADD COLUMN initialized TINYINT NOT NULL DEFAULT 0",
        )
        .execute(conn.as_mut())
        .await;
        verify_outbox_event_schema_on(conn.as_mut()).await
    }

    /// 业务作用：追加一条 Outbox 事件，并在数据库明确提交后唤醒当前进程的 dispatcher。
    ///
    /// 参数说明：
    /// - `event`：与业务事实共享事务、携带稳定事件身份的待发布事件。
    ///
    /// 返回：事务内完成 INSERT 并登记提交后唤醒、或事务外完成独立提交时成功；连接与写入失败返回
    /// 脱敏存储错误。事务回滚时不会发送唤醒。
    pub async fn append(&self, event: &OutboxEvent) -> Result<(), OutboxStoreError> {
        let transactional = natx::in_transaction();
        if transactional {
            // 跨 datasource 必须在取连接和执行 INSERT 前拒绝，避免脱敏映射把路由错误混成普通数据库失败。
            self.require_ambient_datasource()?;
        }
        let mut conn = natx::conn_for(&self.datasource).await.map_err(map_err)?;
        Self::append_on(conn.as_mut(), event).await?;
        drop(conn);
        if transactional {
            register_commit_notification(
                self.datasource.as_str(),
                channel_of(&event.aggregate_type),
            )?;
        } else {
            notify_committed_append(self.datasource.as_str(), channel_of(&event.aggregate_type));
        }
        Ok(())
    }

    /// 业务作用：只在当前 ambient MySQL 事务内追加关键事件，并把投递唤醒绑定到最外层提交确认。
    ///
    /// 审计、资金等关键双写应使用此入口。事务上下文缺失时明确失败，绝不回退到 autocommit pool。
    /// 新事件显式写入待投递初值。若数据库可能通过触发器改写记录，调用方应在同一事务提交前
    /// 回读实际身份、路由、载荷和投递状态，发现不一致时连同业务事实一起回滚。
    ///
    /// 参数说明：
    /// - `event`：必须与当前业务事实原子提交的待发布事件。
    ///
    /// 返回：INSERT 成功并已登记提交后唤醒时完成，未逐行回读。缺少同库事务、写入或登记失败时
    /// 返回脱敏存储错误。回滚、rollback-only 与提交失败都不会唤醒 dispatcher。
    pub async fn append_transactional(&self, event: &OutboxEvent) -> Result<(), OutboxStoreError> {
        // 先复验事务身份再获取连接，保证跨库调用没有任何 SQL 或提交后唤醒副作用。
        self.require_ambient_datasource()?;
        let mut conn = natx::mandatory_conn_for(&self.datasource)
            .await
            .map_err(map_err)?;
        Self::append_on(conn.as_mut(), event).await?;
        drop(conn);
        register_commit_notification(self.datasource.as_str(), channel_of(&event.aggregate_type))?;
        Ok(())
    }

    /// 业务作用：在当前事务内追加事件，使用受信上下文确定租户归因及在飞事件上限。
    ///
    /// 设限租户先锁账本并预留，追加后核对事件和账本。业务回滚时预留和事件一起撤销。
    /// 未列出的租户不记账、不设限。投递或死信裁决与名额释放同事务提交。
    ///
    /// 参数说明：
    /// - `context`：已认证租户的受信写入上下文。
    /// - `event`：必须与当前业务事实原子提交的待发布事件。
    ///
    /// 返回：必要的额度预留和 INSERT 都成功时完成。配额耗尽返回
    /// [`TENANT_QUOTA_EXCEEDED_REASON`]，由调用方决定是否继续事务。设限租户在验表、锁定读取、
    /// 预留、回读或追加时出现存储错误，当前事务只可回滚。
    pub async fn append_transactional_with_context(
        &self,
        context: &OutboxWriteContext,
        event: &OutboxEvent,
    ) -> Result<(), OutboxStoreError> {
        self.append_with_context(context, event, false).await
    }

    /// 业务作用：按稳定事件身份受理业务事务重试，既有事件和首次接流使用同一个凭据。
    /// 参数说明：
    /// - `context`：与首次提交相同的受信租户。
    /// - `event`：身份、路由、正文与链路信息必须保持一致的待发布事件。
    /// 返回：首写或匹配已持久化记录时成功；同键内容冲突、配额拒绝或存储错误时返回错误。
    /// 重放不重复扣额或触发提交后唤醒。调用方的其它业务写入也须支持事务重放。
    pub async fn append_idempotent_transactional_with_context(
        &self,
        context: &OutboxWriteContext,
        event: &OutboxEvent,
    ) -> Result<(), OutboxStoreError> {
        self.append_with_context(context, event, true).await
    }

    /// 业务作用：在受信事务内协调事件写入、持久重放和配额预留。
    /// 参数说明：
    /// - `context`：受信租户上下文。
    /// - `event`：与业务事实共同提交的事件。
    /// - `allow_replay`：是否接受已持久化的相同事件。
    /// 返回：首写登记提交后唤醒，重放返回原凭据，配额耗尽或存储错误返回稳定拒绝。
    async fn append_with_context(
        &self,
        context: &OutboxWriteContext,
        event: &OutboxEvent,
        allow_replay: bool,
    ) -> Result<(), OutboxStoreError> {
        // 配额预留和重放确认必须与调用方的业务事务使用同一个数据源。
        self.require_ambient_datasource()?;
        let mut conn = natx::mandatory_conn_for(&self.datasource)
            .await
            .map_err(map_err)?;
        let tenant = context.tenant();
        let cap = outbox_tenant_quota_of(tenant);
        let outcome = if cap.is_some() || allow_replay {
            self.guard_quota_mutation(async {
                verify_outbox_table_engine_on(conn.as_mut(), "outbox_event").await?;
                let quota = if let Some(cap) = cap {
                    verify_outbox_quota_engine_on(conn.as_mut()).await?;
                    let current =
                        Self::lock_initialized_tenant_quota(conn.as_mut(), tenant).await?;
                    if current >= cap {
                        // 已收录的重试无需占用新名额。只接受锁定当前读证明完全一致的事件。
                        if allow_replay
                            && Self::matches_replay(conn.as_mut(), event, tenant).await?
                        {
                            return Ok(ContextAppend::Replayed);
                        }
                        return Ok(ContextAppend::QuotaExceeded);
                    }
                    Some(current + 1)
                } else {
                    None
                };
                // 先预留再追加。若并发首写已提交，撤回本轮保存点，保留已有行和原账本。
                let mut write = conn.as_mut().begin().await.map_err(map_err)?;
                if let Some(expected) = quota {
                    Self::store_tenant_quota(&mut write, tenant, expected).await?;
                }
                let id = match Self::insert_on(&mut write, event, tenant).await {
                    Ok(inserted) => i64::try_from(inserted.last_insert_id()).map_err(map_err)?,
                    Err(sqlx::Error::Database(error))
                        if allow_replay && error.is_unique_violation() =>
                    {
                        write.rollback().await.map_err(map_err)?;
                        // 任意其它唯一键冲突、不同内容及缺行都不能提供首次受理凭据。
                        if Self::matches_replay(conn.as_mut(), event, tenant).await? {
                            return Ok(ContextAppend::Replayed);
                        }
                        return Err(OutboxStoreError::new(
                            "outbox append event does not match durable state",
                        ));
                    }
                    Err(error) => return Err(map_err(error)),
                };
                if id <= 0 {
                    return Err(OutboxStoreError::new(
                        "outbox insert did not generate an event row id",
                    ));
                }
                // INSERT 触发器可能改写账本和事件，释放保存点前必须复核两个持久事实。
                if let Some(expected) = quota {
                    Self::verify_tenant_quota(&mut write, tenant, expected).await?;
                }
                let expected = ExpectedEvent {
                    id,
                    event,
                    tenant,
                    channel: channel_of(&event.aggregate_type),
                    attempts: 0,
                    dispatched_at: None,
                    dead_at: None,
                    has_dead_at: has_dead_time(&mut write).await?,
                };
                if !expected.matches(&mut write).await? {
                    return Err(OutboxStoreError::new(
                        "outbox pending event was not persisted",
                    ));
                }
                write.commit().await.map_err(map_err)?;
                Ok(ContextAppend::Inserted)
            })
            .await?
        } else {
            Self::append_on_with_tenant(conn.as_mut(), event, tenant).await?;
            ContextAppend::Inserted
        };
        drop(conn);
        match outcome {
            ContextAppend::Inserted => register_commit_notification(
                self.datasource.as_str(),
                channel_of(&event.aggregate_type),
            ),
            ContextAppend::Replayed => Ok(()),
            ContextAppend::QuotaExceeded => {
                QUOTA_REJECTIONS.fetch_add(1, Ordering::Relaxed);
                Err(OutboxStoreError::new(TENANT_QUOTA_EXCEEDED_REASON))
            }
        }
    }

    /// 业务作用：以当前锁定读确认同一事件已受理，防止把非事件唯一键冲突或不同请求误认为重试。
    /// 参数说明：
    /// - `connection`：当前业务事务连接。
    /// - `event`：原样重放的事件。
    /// - `tenant`：受信租户身份。
    /// 返回：精确事件和路由一致时返回真，未找到返回假，同键异内容或读取失败返回错误。
    async fn matches_replay(
        connection: &mut MySqlConnection,
        event: &OutboxEvent,
        tenant: &str,
    ) -> Result<bool, OutboxStoreError> {
        let matched: Option<Option<bool>> = sqlx::query_scalar(
            "SELECT CAST(CONVERT(event_id USING utf8mb4) AS BINARY) = CAST(CONVERT(? USING utf8mb4) AS BINARY) \
             AND CAST(CONVERT(tenant USING utf8mb4) AS BINARY) = CAST(CONVERT(? USING utf8mb4) AS BINARY) \
             AND CAST(CONVERT(channel USING utf8mb4) AS BINARY) = CAST(CONVERT(? USING utf8mb4) AS BINARY) \
             AND CAST(CONVERT(aggregate_type USING utf8mb4) AS BINARY) = CAST(CONVERT(? USING utf8mb4) AS BINARY) \
             AND CAST(CONVERT(aggregate_id USING utf8mb4) AS BINARY) = CAST(CONVERT(? USING utf8mb4) AS BINARY) \
             AND CAST(CONVERT(event_type USING utf8mb4) AS BINARY) = CAST(CONVERT(? USING utf8mb4) AS BINARY) \
             AND CAST(payload AS BINARY) = CAST(? AS BINARY) \
             AND CAST(CONVERT(traceparent USING utf8mb4) AS BINARY) <=> CAST(CONVERT(? USING utf8mb4) AS BINARY) \
             FROM outbox_event WHERE event_id = ? FOR SHARE",
        )
        .bind(&event.event_id)
        .bind(tenant)
        .bind(channel_of(&event.aggregate_type))
        .bind(&event.aggregate_type)
        .bind(&event.aggregate_id)
        .bind(&event.event_type)
        .bind(&event.payload)
        .bind(&event.traceparent)
        .bind(&event.event_id)
        .fetch_optional(connection)
        .await
        .map_err(map_err)?;
        match matched {
            Some(Some(true)) => Ok(true),
            None => Ok(false),
            Some(_) => Err(OutboxStoreError::new(
                "outbox append event does not match durable state",
            )),
        }
    }

    /// 业务作用：读取单个租户的精确在飞事件数——只服务受鉴权管理查询,不进指标标签。
    ///
    /// 参数说明：
    /// - `tenant`: 租户身份。
    ///
    /// 返回：账本记录的在飞事件数;无记录返回 0。
    pub async fn outbox_tenant_quota_usage(&self, tenant: &str) -> Result<u64, OutboxStoreError> {
        let mut conn = natx::conn_for(&self.datasource).await.map_err(map_err)?;
        let quota = Self::read_tenant_quota(conn.as_mut(), tenant, false).await?;
        Ok(quota.map_or(0, |(count, _)| count))
    }

    /// 业务作用：在同库事务内将单租户账本收敛到当前待投递事件数。
    ///
    /// 先取得账本行锁，再用当前锁定读核对待投递事件，包括调用事务已经完成的写入。
    /// 受信追加、投递和死信裁决遵循同一锁顺序。对账由运维显式触发。
    ///
    /// 参数说明：
    /// - `tenant`：完整的租户身份。
    ///
    /// 返回：回读确认的在飞事件数，事件状态未决、事务缺失、身份冲突或数据库失败时回滚并返回错误。
    pub async fn reconcile_outbox_tenant_quota(
        &self,
        tenant: &str,
    ) -> Result<u64, OutboxStoreError> {
        let mut conn = natx::mandatory_conn_for(&self.datasource)
            .await
            .map_err(map_err)?;
        Box::pin(self.guard_quota_mutation(async {
            // 只有同库的事务表才能让对账失败时同时撤销账本行和初始化标志。
            verify_outbox_table_engine_on(conn.as_mut(), "outbox_event").await?;
            verify_outbox_quota_engine_on(conn.as_mut()).await?;
            let mut write = conn.as_mut().begin().await.map_err(map_err)?;
            sqlx::query(
                "INSERT IGNORE INTO outbox_tenant_quota (tenant_id, in_flight, initialized) VALUES (?, 0, 0)",
            )
            .bind(tenant)
            .execute(&mut *write)
            .await
            .map_err(map_err)?;
            // 旧主键排序规则可能忽略尾空格。锁不到精确行时禁止更新其它租户的账本。
            if Self::read_tenant_quota(&mut write, tenant, true).await?.is_none() {
                return Err(OutboxStoreError::new(
                    "outbox tenant quota ledger cannot represent the exact tenant identity",
                ));
            }
            let has_dead_at = has_dead_time(&mut write).await?;
            let actual = Self::reconcile_tenant_event_count(&mut write, tenant, has_dead_at).await?;
            // 对账在持有账本锁时写入基线，Ready 只接受经回读确认的初始化状态。
            Self::store_tenant_quota(&mut write, tenant, actual).await?;
            Self::verify_tenant_quota(&mut write, tenant, actual).await?;
            // 账本回写可能触发跨表更新，重新读取同一租户的持久事实才能授权提交。
            if Self::reconcile_tenant_event_count(&mut write, tenant, has_dead_at).await? != actual {
                return Err(OutboxStoreError::new("outbox tenant pending count changed during quota reconciliation"));
            }
            write.commit().await.map_err(map_err)?;
            Ok(actual)
        }))
        .await
    }

    /// 业务作用：在租户账本锁内读取同一组事件状态与在飞数，防止依据旧快照写入配额。
    /// 参数说明：
    /// - `connection`：已取得租户账本锁的事务连接。
    /// - `tenant`：按原始字节匹配的租户身份。
    /// - `has_dead_at`：当前查询是否可读取死信时刻。
    /// 返回：状态均可判定时返回在飞数，NULL、非法标记、矛盾时刻或数据库错误阻止提交。
    async fn reconcile_tenant_event_count(
        connection: &mut MySqlConnection,
        tenant: &str,
        has_dead_at: bool,
    ) -> Result<u64, OutboxStoreError> {
        let state = terminal_time_conflict(has_dead_at);
        // InnoDB 当前读覆盖租户的全部行，无法判定的记录不能因待投递过滤条件而被排除。
        // 原列用于索引定位，统一编码后核对完整租户身份，避免历史字符列漏算在飞事件。
        let sql = format!(
            "SELECT COUNT(CASE WHEN dispatched=0 AND dead=0 THEN 1 END), \
             COUNT(CASE WHEN dispatched IS NULL OR dead IS NULL OR dispatched NOT IN (0,1) \
                 OR dead NOT IN (0,1) OR (dispatched=1 AND dead=1) OR {state} THEN 1 END) \
             FROM outbox_event WHERE tenant = ? AND CAST(CONVERT(tenant USING utf8mb4) AS BINARY) = CAST(CONVERT(? USING utf8mb4) AS BINARY) FOR UPDATE",
        );
        let (count, invalid): (i64, i64) = sqlx::query_as(sqlx::AssertSqlSafe(sql))
            .bind(tenant)
            .bind(tenant)
            .fetch_one(connection)
            .await
            .map_err(map_err)?;
        if invalid != 0 {
            return Err(OutboxStoreError::new("outbox tenant has inconsistent delivery state; reconcile stored events before initializing quota"));
        }
        u64::try_from(count).map_err(map_err)
    }

    /// 业务作用：将配额写入的存储错误传播到同库事务的提交门禁。
    ///
    /// 参数说明：
    /// - `mutation`：使用已借用的 ambient 连接完成配额变更与回读的操作。
    ///
    /// 返回：操作成功时返回结果，要求回滚时保留脱敏存储错误，禁止外层提交。
    async fn guard_quota_mutation<T>(
        &self,
        mutation: impl std::future::Future<Output = Result<T, OutboxStoreError>>,
    ) -> Result<T, OutboxStoreError> {
        use natx::{TxDecision, TxRunError};

        // SQLx 的读写状态只保留一份，避免随嵌套事务逐层扩大调用方的任务栈。
        let mutation = Box::pin(mutation);
        let guarded = natx::run_decided_for(self.datasource.as_str(), async {
            match mutation.await {
                Ok(value) => TxDecision::Commit(value),
                Err(error) => TxDecision::Rollback(error),
            }
        })
        .await;
        match guarded {
            Err(TxRunError::Rollback(error)) => Err(error),
            result => result.map_err(map_err),
        }
    }

    /// 业务作用：订阅当前进程 Outbox 提交代际，使受管 dispatcher 在新事实提交后立即尝试投递。
    ///
    /// 参数说明：
    /// - `channel`：指定 lane 时只订阅该 lane；未指定时订阅当前 datasource 的全局代际。
    ///
    /// 返回：初值为当前代际的接收端；通知只优化本进程延迟，调用方仍须保留数据库轮询兜底。
    pub fn subscribe_committed_appends(&self, channel: Option<&str>) -> watch::Receiver<u64> {
        commit_signal(self.datasource.as_str(), channel.unwrap_or("*")).subscribe()
    }

    /// 业务作用：在调用方提供的连接内写入完整 Outbox 事件，不改变连接的提交所有权。
    ///
    /// 参数说明：
    /// - `connection`：业务事务或独立提交路径持有的 MySQL 连接。
    /// - `event`：已具备稳定事件身份的待发布事件。
    ///
    /// 返回：事件行写入成功时完成；数据库失败返回脱敏错误，由外层决定提交或回滚。
    async fn append_on(
        connection: &mut MySqlConnection,
        event: &OutboxEvent,
    ) -> Result<(), OutboxStoreError> {
        // 未携带受信上下文的历史路径固定映射 system 租户:租户身份只能由已认证
        // 上下文填充,这里不读取 payload 或 header 里的任何自报身份。
        Self::append_on_with_tenant(connection, event, naoutbox_core::SYSTEM_TENANT).await?;
        Ok(())
    }

    /// 业务作用：在调用方提供的连接内写入带租户归因的完整 Outbox 事件行。
    ///
    /// 参数说明：
    /// - `connection`：业务事务或独立提交路径持有的 MySQL 连接。
    /// - `event`：已具备稳定事件身份的待发布事件。
    /// - `tenant`：受信写入上下文解析出的租户，普通追加使用 system。
    ///
    /// 返回：成功时返回本次 INSERT 生成的数据库行号，数据库失败时返回脱敏错误。
    async fn append_on_with_tenant(
        connection: &mut MySqlConnection,
        event: &OutboxEvent,
        tenant: &str,
    ) -> Result<i64, OutboxStoreError> {
        let inserted = Self::insert_on(connection, event, tenant)
            .await
            .map_err(map_err)?;
        i64::try_from(inserted.last_insert_id()).map_err(map_err)
    }

    /// 业务作用：将新事件及其初始投递事实写入当前连接，保留唯一键冲突供可靠重放路径核验。
    /// 参数说明：
    /// - `connection`：当前事务使用的连接。
    /// - `event`：具有稳定身份的待发布事件。
    /// - `tenant`：受信租户身份。
    /// 返回：成功时返回新行的写入信息，失败时保留数据库错误供内部裁决。
    async fn insert_on(
        connection: &mut MySqlConnection,
        event: &OutboxEvent,
        tenant: &str,
    ) -> Result<sqlx::mysql::MySqlQueryResult, sqlx::Error> {
        // 冻结路由按 aggregate_type 确定 lane。新事件还没经过 dispatcher，显式设置初值，
        // 避免旧表默认值导致跳过投递或耗尽重试次数。仅使用 Block 且不清理死信的旧表可能没有 dead_at，
        // 普通追加不引用该列，启用时由迁移提供 NULL 默认值。
        sqlx::query(
            "INSERT INTO outbox_event \
             (event_id, aggregate_type, aggregate_id, event_type, payload, traceparent, tenant, channel, \
              dispatched, dead, attempts, dispatched_at) \
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, 0, 0, 0, NULL)",
        )
        .bind(&event.event_id)
        .bind(&event.aggregate_type)
        .bind(&event.aggregate_id)
        .bind(&event.event_type)
        .bind(&event.payload)
        .bind(&event.traceparent)
        .bind(tenant)
        .bind(channel_of(&event.aggregate_type))
        .execute(connection)
        .await
    }

    /// 业务作用：读取仍可投递的持久事件数量，供积压指标和恢复决策使用。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：基于 `(dispatched, dead, id)` 覆盖索引返回非死信积压；数据库失败返回脱敏错误。
    pub async fn pending_count(&self) -> Result<u64, OutboxStoreError> {
        let mut conn = natx::conn_for(&self.datasource).await.map_err(map_err)?;
        verify_event_flags_on(conn.as_mut(), None).await?;
        let row =
            sqlx::query("SELECT COUNT(*) AS n FROM outbox_event WHERE dispatched = 0 AND dead = 0")
                .fetch_one(conn.as_mut())
                .await
                .map_err(map_err)?;
        let count: i64 = row.try_get("n").map_err(map_err)?;
        Ok(count.max(0) as u64)
    }

    /// 业务作用：在数据库级唯一 claim 下保序发布一个有界批次，并只标记下游已确认的成功前缀。
    ///
    /// 参数说明：
    /// - `publisher`：下游发布端；成功必须表示下游已经确认接收。
    /// - `limit`：单轮最多领取的行数，限制内存与外部 I/O 占用。
    ///
    /// 返回：claim 未取得时返回空报告；否则返回发布总量、成功前缀和首个错误，存储失败返回脱敏错误。
    pub async fn dispatch_batch<P>(
        &self,
        publisher: &P,
        limit: u32,
    ) -> Result<DispatchReport, OutboxStoreError>
    where
        P: OutboxPublisher + ?Sized,
    {
        self.dispatch_inner(publisher, None, limit, None)
            .await
            .map(|report| report.unwrap_or_else(DispatchReport::empty))
    }

    /// 业务作用：在保序投递之上累计首个失败事件的预算，达到阈值后将其移入本地死信集合。
    ///
    /// 给首个失败行记 `attempts`,达到 `max_attempts` 即标死信
    /// (`dead=1`)移出投递流,下一轮从其后继续。返回本轮报告(报告口径与 [`dispatch_batch`](Self::dispatch_batch) 一致)。
    ///
    /// 有序性让步见模块文档:死信行之后的同聚合根事件会先于它落地。`max_attempts` 应 ≥ 1;计数按
    /// 「本方法观察到的失败轮次」累计,与 `dispatch_batch` 混用不会误标(那条路径不动 `attempts`)。
    ///
    /// 参数说明：
    /// - `publisher`：下游发布端。
    /// - `limit`：单轮最多领取的行数。
    /// - `max_attempts`：同一事件累计多少个失败轮次后标记死信。
    ///
    /// 返回：返回本轮发布报告；阈值为零或存储失败时返回脱敏错误。进入死信意味着显式放弃该位置的
    /// 严格顺序，调用方必须事先批准。
    pub async fn dispatch_batch_with_dlt<P>(
        &self,
        publisher: &P,
        limit: u32,
        max_attempts: u32,
    ) -> Result<DispatchReport, OutboxStoreError>
    where
        P: OutboxPublisher + ?Sized,
    {
        self.dispatch_inner(publisher, None, limit, Some(max_attempts))
            .await
            .map(|report| report.unwrap_or_else(DispatchReport::empty))
    }

    /// 业务作用：统一全表与 lane 的 claim、发布及首失败裁决，并保留是否取得权威的证据。
    ///
    /// 参数说明：
    /// - `publisher`：至少一次投递的下游接收端。
    /// - `channel`：独立 lane 名，缺省表示全表投递。
    /// - `limit`：本轮最多领取的事件数。
    /// - `max_attempts`：有值时只对确定性拒绝累计死信预算。
    ///
    /// 返回：未取得 claim 时返回 None，取得 claim 后返回 Some 报告，存储或配置异常返回错误。
    async fn dispatch_inner<P>(
        &self,
        publisher: &P,
        channel: Option<&str>,
        limit: u32,
        max_attempts: Option<u32>,
    ) -> Result<Option<DispatchReport>, OutboxStoreError>
    where
        P: OutboxPublisher + ?Sized,
    {
        if max_attempts == Some(0) {
            return Err(OutboxStoreError::new(
                "max_attempts must be greater than zero",
            ));
        }
        if channel.is_some_and(|channel| !valid_channel_name(channel)) {
            return Err(OutboxStoreError::new("invalid outbox channel name"));
        }
        // 获取全表或 lane 的独占会话后才领取事件，让路的轮次没有恢复投递的证据。
        let Some(mut claim) = self.try_claim_dispatcher(channel).await? else {
            return Ok(None);
        };
        verify_event_flags_on(claim.connection(), channel).await?;
        let pending = Self::poll_pending(claim.connection(), channel, limit).await?;
        let report = claim.publish_in_order(&pending, publisher).await?;
        let failed = report
            .first_error
            .as_ref()
            .and_then(|_| pending.get(report.published));
        let failure_limit = max_attempts.filter(|_| {
            report
                .first_error
                .as_ref()
                .is_some_and(|error| !error.is_transient())
        });
        if report.published > 0 || failed.zip(failure_limit).is_some() {
            // 最后一条发布也可能跨过会话失效，确认事务不得由失权实例启动。
            claim.ensure_held().await?;
            // 采样、写回和最终复验必须使用同一无歧义时区，整个确认事务留在原权威会话。
            claim.restore_time_zone = enter_outbox_utc(claim.connection()).await?;
            Self::persist_delivery(
                claim.connection(),
                &pending[..report.published],
                failed,
                failure_limit,
            )
            .await?;
        }
        claim.release().await;
        Ok(Some(report))
    }

    /// 业务作用：读取本地死信集合数量，供毒丸策略告警和人工恢复决策使用。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：基于 `(dead, id)` 覆盖索引返回死信总数；数据库失败返回脱敏错误。
    pub async fn dead_count(&self) -> Result<u64, OutboxStoreError> {
        let mut conn = natx::conn_for(&self.datasource).await.map_err(map_err)?;
        let row = sqlx::query("SELECT COUNT(*) AS n FROM outbox_event WHERE dead = 1")
            .fetch_one(conn.as_mut())
            .await
            .map_err(map_err)?;
        let count: i64 = row.try_get("n").map_err(map_err)?;
        Ok(count.max(0) as u64)
    }

    /// 业务作用：按 `id` 升序领取全表或单 lane 的候选，并在发布前复验本批没有矛盾的终态时间。
    ///
    /// 参数说明：
    /// - `connection`：持有 dispatcher claim 的 MySQL 会话。
    /// - `channel`：当前 lane，None 使用全表序列。
    /// - `limit`：最多回表读取的事件行数。
    ///
    /// 返回：联合索引定位后回表得到的有序事件集合；终态冲突或解码失败时不发布本批。
    async fn poll_pending(
        connection: &mut MySqlConnection,
        channel: Option<&str>,
        limit: u32,
    ) -> Result<Vec<PendingRow>, OutboxStoreError> {
        let dead_guard = if has_dead_time(connection).await? {
            " AND dead_at IS NULL"
        } else {
            ""
        };
        let lane_guard = if channel.is_some() {
            format!("{EXACT_CHANNEL} AND ")
        } else {
            String::new()
        };
        // 时间参与同一快照的复验，不能当成筛选条件而让矛盾的队头被跳过。
        let sql = format!(
            "SELECT id, event_id, aggregate_type, aggregate_id, event_type, payload, traceparent, \
             tenant, channel, CAST(attempts AS SIGNED) AS attempts, \
             (dispatched_at IS NULL{dead_guard}) AS pending_time_valid \
             FROM outbox_event WHERE {lane_guard}dispatched = 0 AND dead = 0 \
             ORDER BY id ASC LIMIT ?",
        );
        let mut query = sqlx::query(sqlx::AssertSqlSafe(sql));
        if let Some(channel) = channel {
            query = query.bind(channel).bind(channel);
        }
        let rows = query
            .bind(limit)
            .fetch_all(connection)
            .await
            .map_err(map_err)?;
        let pending = Self::parse_pending(rows)?;
        // 领取的通道身份必须覆盖待发布的所有行，避免独立 claim 重复发布同一事件。
        if channel.is_some_and(|channel| pending.iter().any(|row| row.channel != channel)) {
            return Err(OutboxStoreError::new(
                "outbox poll returned a different channel",
            ));
        }
        Ok(pending)
    }

    /// 业务作用：把待投递查询结果解析为带主键的事件批次。
    ///
    /// 参数说明：
    /// - `rows`：待投递查询结果集。
    ///
    /// 返回：按查询顺序的批次；列缺失或类型漂移返回脱敏错误。
    fn parse_pending(
        rows: Vec<sqlx::mysql::MySqlRow>,
    ) -> Result<Vec<PendingRow>, OutboxStoreError> {
        let mut pending = Vec::with_capacity(rows.len());
        for row in rows {
            if !row
                .try_get::<bool, _>("pending_time_valid")
                .map_err(map_err)?
            {
                return Err(OutboxStoreError::new(INCONSISTENT_TERMINAL_TIME));
            }
            let id: i64 = row.try_get("id").map_err(map_err)?;
            let attempts: i64 = row.try_get("attempts").map_err(map_err)?;
            // 已损坏的失败历史不能作为正常待投递事实交给下游。
            if attempts < 0 {
                return Err(OutboxStoreError::new("outbox event has negative attempts"));
            }
            let event = OutboxEvent {
                event_id: row.try_get("event_id").map_err(map_err)?,
                aggregate_type: row.try_get("aggregate_type").map_err(map_err)?,
                aggregate_id: row.try_get("aggregate_id").map_err(map_err)?,
                event_type: row.try_get("event_type").map_err(map_err)?,
                payload: row.try_get("payload").map_err(map_err)?,
                traceparent: row.try_get("traceparent").map_err(map_err)?,
                // 受信租户归因唯一来源是持久列;发布端据此做租户级授权与分类,
                // 不得从 payload 或自报 header 推导。
                tenant: row.try_get("tenant").map_err(map_err)?,
            };
            pending.push(PendingRow {
                id,
                channel: row.try_get("channel").map_err(map_err)?,
                attempts,
                event,
            });
        }
        Ok(pending)
    }

    /// 业务作用：使用本轮 dispatcher 会话原子保存成功前缀与确定性失败裁决。
    /// 参数说明：
    /// - `connection`：持有 dispatcher claim 的 MySQL 会话。
    /// - `confirmed`：下游明确接收的成功前缀。
    /// - `failed`：本轮实际交给发布端的首个失败事件，参与最终复核。
    /// - `failure_limit`：仅确定性失败消耗的死信阈值，无值时保留失败行原状。
    /// 返回：已调用事件与账本全部匹配后提交，身份漂移、额度不足或存储失败时回滚。
    async fn persist_delivery(
        connection: &mut MySqlConnection,
        confirmed: &[PendingRow],
        failed: Option<&PendingRow>,
        failure_limit: Option<u32>,
    ) -> Result<(), OutboxStoreError> {
        // 网络发布已结束，使用持有 claim 的会话执行数据库回写，网络调用期间无写事务。
        let mut tx = connection.begin().await.map_err(map_err)?;
        verify_outbox_table_engine_on(&mut tx, "outbox_event").await?;
        let failed_attempt = failed
            .zip(failure_limit)
            .map(|(row, limit)| {
                let attempts = row
                    .attempts
                    .checked_add(1)
                    .ok_or_else(|| OutboxStoreError::new("outbox attempts exhausted"))?;
                Ok::<_, OutboxStoreError>((attempts, attempts >= i64::from(limit)))
            })
            .transpose()?;
        let mut quotas = BTreeMap::new();
        for (row, released) in confirmed.iter().map(|row| (row, true)).chain(
            failed
                .into_iter()
                .map(|row| (row, failed_attempt.is_some_and(|(_, dead)| dead))),
        ) {
            let tenant = row.event.tenant.as_str();
            if outbox_tenant_quota_of(tenant).is_some() {
                let (required, to_release) = quotas.entry(tenant).or_insert((0_u64, 0_u64));
                *required += 1;
                *to_release += u64::from(released);
            }
        }
        if !quotas.is_empty() {
            verify_outbox_quota_engine_on(&mut tx).await?;
        }
        // 对账和追加也先锁账本，按租户顺序取锁。基线必须覆盖已交给发布端的全部在飞事件。
        for (tenant, (expected, released)) in &mut quotas {
            let before = Self::lock_initialized_tenant_quota(&mut tx, tenant).await?;
            if before < *expected {
                return Err(OutboxStoreError::new(
                    "outbox quota ledger cannot cover delivery",
                ));
            }
            *expected = before - *released;
        }
        let has_dead_at = has_dead_time(&mut tx).await?;
        // 在账本锁之后按领取顺序锁定并复验事件，再采样终态时间，行锁等待不计入保留期。
        for row in confirmed.iter().chain(failed) {
            let pending = ExpectedEvent {
                id: row.id,
                event: &row.event,
                tenant: &row.event.tenant,
                channel: &row.channel,
                attempts: row.attempts,
                dispatched_at: None,
                dead_at: None,
                has_dead_at,
            };
            if !pending.matches(&mut tx).await? {
                return Err(OutboxStoreError::new(
                    "outbox delivery no longer matches pending facts",
                ));
            }
        }
        let dispatched_at = if confirmed.is_empty() {
            None
        } else {
            Some(terminal_time_on(&mut tx, "dispatched_at").await?)
        };
        let dead_at = if failed_attempt.is_some_and(|(_, dead)| dead) {
            Some(terminal_time_on(&mut tx, "dead_at").await?)
        } else {
            None
        };

        // 成功前缀与首失败共用事务，触发器改写同批任何已领取事实都不能留下半次回写。
        for row in confirmed {
            let result = sqlx::query(
                "UPDATE outbox_event SET dispatched = 1, dispatched_at = CAST(? AS DATETIME(6)) \
                 WHERE dispatched = 0 AND dead = 0 AND dispatched_at IS NULL AND id = ? AND attempts = ? \
                 AND CAST(CONVERT(event_id USING utf8mb4) AS BINARY) = CAST(CONVERT(? USING utf8mb4) AS BINARY) \
                 AND CAST(CONVERT(tenant USING utf8mb4) AS BINARY) = CAST(CONVERT(? USING utf8mb4) AS BINARY)",
            )
            .bind(dispatched_at.as_deref())
            .bind(row.id)
            .bind(row.attempts)
            .bind(&row.event.event_id)
            .bind(&row.event.tenant)
            .execute(&mut *tx)
            .await
            .map_err(map_err)?;
            if result.rows_affected() != 1 {
                return Err(OutboxStoreError::new(
                    "outbox dispatched state was not persisted",
                ));
            }
        }
        if let Some((row, (attempts, dead))) = failed.zip(failed_attempt) {
            // 只有确定性拒绝推进预算，并且只能推进实际领取的原事件。
            let result = sqlx::query(
                "UPDATE outbox_event SET attempts = ?, dead = ?, dead_at = CAST(? AS DATETIME(6)) \
                 WHERE id = ? AND CAST(CONVERT(event_id USING utf8mb4) AS BINARY) = CAST(CONVERT(? USING utf8mb4) AS BINARY) \
                 AND CAST(CONVERT(tenant USING utf8mb4) AS BINARY) = CAST(CONVERT(? USING utf8mb4) AS BINARY) AND attempts = ? \
                 AND dispatched = 0 AND dead = 0 AND dispatched_at IS NULL AND dead_at IS NULL",
            )
            .bind(attempts)
            .bind(dead)
            .bind(dead_at.as_deref())
            .bind(row.id)
            .bind(&row.event.event_id)
            .bind(&row.event.tenant)
            .bind(row.attempts)
            .execute(&mut *tx)
            .await
            .map_err(map_err)?;
            if result.rows_affected() != 1 {
                return Err(OutboxStoreError::new(
                    "outbox failure state was not persisted",
                ));
            }
        }

        // 每个租户只写一次净计数。在全部关联写入结束后再核对账本和整轮事件。
        for (tenant, (expected, released)) in &quotas {
            if *released > 0 {
                Self::store_tenant_quota(&mut tx, tenant, *expected).await?;
            }
        }
        for (tenant, (expected, _)) in quotas {
            Self::verify_tenant_quota(&mut tx, tenant, expected).await?;
        }
        for (row, dispatched) in confirmed
            .iter()
            .map(|row| (row, true))
            .chain(failed.into_iter().map(|row| (row, false)))
        {
            let expected = ExpectedEvent {
                id: row.id,
                event: &row.event,
                tenant: &row.event.tenant,
                channel: &row.channel,
                attempts: if dispatched {
                    row.attempts
                } else {
                    failed_attempt.map_or(row.attempts, |(attempts, _)| attempts)
                },
                dispatched_at: dispatched_at.as_deref().filter(|_| dispatched),
                dead_at: dead_at.as_deref().filter(|_| !dispatched),
                has_dead_at,
            };
            // 即使首失败不消耗预算，先前的回写也不能改变它在本轮实际交给下游的身份。
            if !expected.matches(&mut tx).await? {
                tx.rollback().await.map_err(map_err)?;
                let state = if dispatched {
                    "dispatched"
                } else {
                    "failure"
                };
                return Err(OutboxStoreError::new(format!(
                    "outbox {state} state was not persisted"
                )));
            }
        }
        tx.commit().await.map_err(map_err)
    }

    /// 业务作用：按精确租户身份读取唯一账本，写入方可同时取得行锁。
    ///
    /// 参数说明：
    /// - `connection`：已核验账本引擎的同库事务连接。
    /// - `tenant`：完整的租户身份。
    /// - `lock`：是否为接下来的写入锁定账本行。
    ///
    /// 返回：唯一行提供在飞数和初始化标记，缺行为空，重复或数据库失败时返回错误。
    async fn read_tenant_quota(
        connection: &mut MySqlConnection,
        tenant: &str,
        lock: bool,
    ) -> Result<Option<(u64, i8)>, OutboxStoreError> {
        let locking = if lock {
            " FOR UPDATE"
        } else {
            ""
        };
        let sql = format!(
            "SELECT in_flight, initialized FROM outbox_tenant_quota WHERE tenant_id = ? \
             AND CAST(CONVERT(tenant_id USING utf8mb4) AS BINARY) = CAST(CONVERT(? USING utf8mb4) AS BINARY) LIMIT 2{locking}",
        );
        let rows: Vec<(u64, i8)> = sqlx::query_as(sqlx::AssertSqlSafe(sql))
            .bind(tenant)
            .bind(tenant)
            .fetch_all(connection)
            .await
            .map_err(map_err)?;
        match rows.as_slice() {
            [] => Ok(None),
            [row] => Ok(Some(*row)),
            _ => Err(OutboxStoreError::new(
                "outbox tenant quota ledger contains multiple rows for one tenant",
            )),
        }
    }

    /// 业务作用：在预留或退还前锁定已完成对账的租户账本。
    ///
    /// 参数说明：
    /// - `connection`：已核验账本引擎的同库事务连接。
    /// - `tenant`：受到在飞上限约束的完整租户身份。
    ///
    /// 返回：初始化已核实时返回当前在飞数，缺行或未初始化时返回部署错误。
    async fn lock_initialized_tenant_quota(
        connection: &mut MySqlConnection,
        tenant: &str,
    ) -> Result<u64, OutboxStoreError> {
        // 未初始化时不能从当前账本推导剩余额度，缺失基线也不能当成配额耗尽。
        match Self::read_tenant_quota(connection, tenant, true).await? {
            Some((in_flight, 1)) => Ok(in_flight),
            _ => Err(OutboxStoreError::new(
                "outbox tenant quota ledger is not initialized; run reconcile_outbox_tenant_quota after every writer runs the accounting binary",
            )),
        }
    }

    /// 业务作用：写入已锁定账本的预期在飞数，调用方须在所有关联写入完成后复核。
    ///
    /// 参数说明：
    /// - `connection`：已锁定本次账本行的同库事务连接。
    /// - `tenant`：完整的租户身份。
    /// - `in_flight`：根据当前锁定的事实计算出的预期在飞数。
    ///
    /// 返回：更新语句成功时完成，数据库异常时返回脱敏错误。
    async fn store_tenant_quota(
        connection: &mut MySqlConnection,
        tenant: &str,
        in_flight: u64,
    ) -> Result<(), OutboxStoreError> {
        sqlx::query(
            "UPDATE outbox_tenant_quota SET in_flight = ?, initialized = 1 WHERE tenant_id = ? \
             AND CAST(CONVERT(tenant_id USING utf8mb4) AS BINARY) = CAST(CONVERT(? USING utf8mb4) AS BINARY)",
        )
        .bind(in_flight)
        .bind(tenant)
        .bind(tenant)
        .execute(&mut *connection)
        .await
        .map_err(map_err)?;
        Ok(())
    }

    /// 业务作用：核对所有关联写入完成后的账本，防止触发器抵消预留或释放。
    ///
    /// 参数说明：
    /// - `connection`：持有账本行锁的同库事务连接。
    /// - `tenant`：完整的受信租户身份。
    /// - `in_flight`：按事务开始时锁定的账本及本次变更计算的最终在飞数。
    ///
    /// 返回：账本已初始化且计数精确相符时成功，缺行、漂移或读取异常时拒绝提交。
    async fn verify_tenant_quota(
        connection: &mut MySqlConnection,
        tenant: &str,
        in_flight: u64,
    ) -> Result<(), OutboxStoreError> {
        // MySQL 可以报告命中行数，触发器撤销计数或初始化时仍须返回错误并回滚。
        if Self::read_tenant_quota(connection, tenant, true).await? != Some((in_flight, 1)) {
            return Err(OutboxStoreError::new(
                "outbox tenant quota state was not persisted",
            ));
        }
        Ok(())
    }

    /// 业务作用：尝试取得数据库级 dispatcher claim，阻止多个进程同时推进同一表的顺序游标。
    ///
    /// dispatcher 必须运行在业务事务之外：claim、网络 publish 与标记不能占用 ambient transaction，
    /// 否则会把业务事务跨外部 I/O 长时间悬挂。取得的 pooled connection 同时承载 poll/mark，故
    /// `max_connections=1` 也不会发生“持 claim 后再等第二条连接”的自锁。
    ///
    /// 参数说明：
    /// - `channel`：当前通道，缺省时竞争全表投递权。
    /// 返回：取得锁时返回 armed guard，锁已被占用时返回 None，事务上下文或数据库失败返回错误。
    async fn try_claim_dispatcher(
        &self,
        channel: Option<&str>,
    ) -> Result<Option<DispatchClaim>, OutboxStoreError> {
        let conn = natx::conn_for(&self.datasource).await.map_err(map_err)?;
        let natx::Conn::Pool(conn) = conn else {
            return Err(OutboxStoreError::new(
                "dispatcher cannot run inside an ambient transaction",
            ));
        };
        // GET_LOCK 在响应前取消时仍可能已经取得锁，先启用关闭兜底再发请求。
        let mut claim = DispatchClaim::new(conn, channel);
        let claimed: Option<i64> = sqlx::query_scalar(
            "SELECT GET_LOCK(SHA2(CONCAT('nasa-outbox:', DATABASE(), COALESCE(CONCAT(':', ?), '')), 256), 0)",
        )
        .bind(channel)
        .fetch_one(claim.connection())
        .await
        .map_err(map_err)?;
        if claimed == Some(1) {
            Ok(Some(claim))
        } else {
            claim.disarm();
            Ok(None)
        }
    }

    /// 业务作用：在单 lane 独占 claim 下保序发布该 lane 的一个有界批次。
    ///
    /// lane 内不变量与未分片入口完全一致:成功前缀才标记、`Block` 语义不变——改变的只是
    /// 停摆半径(单 lane)而不是投递不变量。**启用分片后同库不得再运行未分片 dispatcher**,
    /// 两种 claim 锁名不同,并行运行会对同一批行双重发布。
    ///
    /// 参数说明：
    /// - `publisher`：下游发布端。
    /// - `channel`：lane 名。
    /// - `limit`：单轮最多领取的行数。
    ///
    /// 返回：claim 未取得时返回空报告；否则返回该 lane 的发布报告；通道名非法或存储
    /// 失败返回脱敏错误。
    pub async fn dispatch_batch_channel<P>(
        &self,
        publisher: &P,
        channel: &str,
        limit: u32,
    ) -> Result<DispatchReport, OutboxStoreError>
    where
        P: OutboxPublisher + ?Sized,
    {
        self.dispatch_inner(publisher, Some(channel), limit, None)
            .await
            .map(|report| report.unwrap_or_else(DispatchReport::empty))
    }

    /// 业务作用：单 lane 的毒丸死信投递变体——首失败行计预算,达到上限移入死信,
    /// 死信策略的作用域同样收窄到本 lane。
    ///
    /// 参数说明：
    /// - `publisher`：下游发布端。
    /// - `channel`：lane 名。
    /// - `limit`：单轮最多领取的行数。
    /// - `max_attempts`：同一事件累计失败轮次上限。
    ///
    /// 返回：该 lane 的发布报告；阈值为零、通道名非法或存储失败返回脱敏错误。
    pub async fn dispatch_batch_channel_with_dlt<P>(
        &self,
        publisher: &P,
        channel: &str,
        limit: u32,
        max_attempts: u32,
    ) -> Result<DispatchReport, OutboxStoreError>
    where
        P: OutboxPublisher + ?Sized,
    {
        self.dispatch_inner(publisher, Some(channel), limit, Some(max_attempts))
            .await
            .map(|report| report.unwrap_or_else(DispatchReport::empty))
    }

    /// 业务作用：读取单个 lane 仍可投递的事件数量，供按 lane 的积压观测。
    ///
    /// 参数说明：
    /// - `channel`：lane 名。
    ///
    /// 返回：基于 `(channel, dispatched, dead, id)` 索引的该 lane 非死信积压；
    /// 通道名非法或数据库失败返回脱敏错误。
    pub async fn pending_count_channel(&self, channel: &str) -> Result<u64, OutboxStoreError> {
        if !valid_channel_name(channel) {
            return Err(OutboxStoreError::new("invalid outbox channel name"));
        }
        let mut conn = natx::conn_for(&self.datasource).await.map_err(map_err)?;
        verify_event_flags_on(conn.as_mut(), Some(channel)).await?;
        let sql = format!(
            "SELECT COUNT(*) AS n FROM outbox_event WHERE {EXACT_CHANNEL} AND dispatched = 0 AND dead = 0"
        );
        let row = sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(channel)
            .bind(channel)
            .fetch_one(conn.as_mut())
            .await
            .map_err(map_err)?;
        let count: i64 = row.try_get("n").map_err(map_err)?;
        Ok(count.max(0) as u64)
    }
}

#[async_trait::async_trait]
impl DurableOutboxAppend for MySqlOutbox {
    /// 业务作用：通过后端中立写侧合同追加事件，并沿用 MySQL 的事务内外提交语义。
    ///
    /// 参数说明：
    /// - `event`：携带稳定身份的待发布事件。
    ///
    /// 返回：持久写入与提交后唤醒登记完成时成功；路由或数据库失败返回错误。
    async fn append(&self, event: &OutboxEvent) -> Result<(), OutboxStoreError> {
        MySqlOutbox::append(self, event).await
    }

    /// 业务作用：通过后端中立合同在同源 MySQL ambient transaction 内追加关键事件。
    ///
    /// 参数说明：
    /// - `event`：必须与业务事实同提交的待发布事件。
    ///
    /// 返回：写入与提交后唤醒登记完成时成功；事务缺失、跨 datasource 或数据库失败时返回错误。
    async fn append_transactional(&self, event: &OutboxEvent) -> Result<(), OutboxStoreError> {
        MySqlOutbox::append_transactional(self, event).await
    }

    /// 业务作用：通过后端中立合同执行受信租户配额预留与事务内事件追加。
    ///
    /// 参数说明：
    /// - `context`：受信租户写入上下文。
    /// - `event`：必须与业务事实同提交的待发布事件。
    ///
    /// 返回：配额预留、事件写入与唤醒登记完成时成功；拒绝或数据库失败返回错误。
    async fn append_transactional_with_context(
        &self,
        context: &OutboxWriteContext,
        event: &OutboxEvent,
    ) -> Result<(), OutboxStoreError> {
        MySqlOutbox::append_transactional_with_context(self, context, event).await
    }
}

#[async_trait::async_trait]
impl DurableOutboxDispatch for MySqlOutbox {
    /// 业务作用：为受管健康观测区分实际投递轮次和未取得独占权威的让路。
    ///
    /// 参数说明：
    /// - `publisher`：下游接收端。
    /// - `channel`：独立 lane，缺省时按全表投递。
    /// - `limit`：本轮最大领取数。
    /// - `max_attempts`：启用死信时的失败预算。
    ///
    /// 返回：未取得权威时返回 None；实际轮次返回 Some 报告；参数非法或存储失败返回错误。
    async fn dispatch_round(
        &self,
        publisher: &(dyn OutboxPublisher + Sync),
        channel: Option<&str>,
        limit: u32,
        max_attempts: Option<u32>,
    ) -> Result<Option<DispatchReport>, OutboxStoreError> {
        self.dispatch_inner(publisher, channel, limit, max_attempts)
            .await
    }

    /// 业务作用：从本数据源已提交事件计算指定合同的最老排队时间。
    ///
    /// 参数说明：
    /// - `event_type`：是待观测的固定事件合同名。
    ///
    /// 返回：非负毫秒数；无待确认事件时为零，数据库失败时返回错误。
    async fn oldest_pending_age_ms(&self, event_type: &str) -> Result<u64, OutboxStoreError> {
        let mut connection = natx::conn_for(&self.datasource).await.map_err(map_err)?;
        // 先逐行读取 TIMESTAMP 的 epoch 再比较最早时刻。会话本地时钟在回拨时会重复，不能用来做时间差。
        let age: i64 = sqlx::query_scalar(
            "SELECT CAST(COALESCE(GREATEST((TIMESTAMPDIFF(MICROSECOND, '1970-01-01', UTC_TIMESTAMP(6)) \
                - MIN(UNIX_TIMESTAMP(created_at)) * 1000000) DIV 1000, 0), 0) AS SIGNED) \
             FROM outbox_event WHERE dispatched = 0 AND dead = 0 AND event_type = ?",
        )
        .bind(event_type)
        .fetch_one(connection.as_mut())
        .await
        .map_err(map_err)?;
        Ok(age.max(0) as u64)
    }

    /// 业务作用：通过后端中立投递合同读取 MySQL 可投递积压。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：非负积压数；数据库失败返回错误。
    async fn pending_count(&self) -> Result<u64, OutboxStoreError> {
        MySqlOutbox::pending_count(self).await
    }

    /// 业务作用：通过后端中立投递合同读取 MySQL 死信数量。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：非负死信数；数据库失败返回错误。
    async fn dead_count(&self) -> Result<u64, OutboxStoreError> {
        MySqlOutbox::dead_count(self).await
    }

    /// 业务作用：通过后端中立合同竞争 MySQL dispatcher claim 并确认成功前缀。
    ///
    /// 参数说明：
    /// - `publisher`：至少一次发布端。
    /// - `limit`：本轮最多领取的事件数。
    ///
    /// 返回：本轮发布报告；存储失败返回错误。
    async fn dispatch_batch(
        &self,
        publisher: &(dyn OutboxPublisher + Sync),
        limit: u32,
    ) -> Result<DispatchReport, OutboxStoreError> {
        MySqlOutbox::dispatch_batch(self, publisher, limit).await
    }

    /// 业务作用：通过后端中立合同执行带确定性死信预算的 MySQL 投递轮次。
    ///
    /// 参数说明：
    /// - `publisher`：至少一次发布端。
    /// - `limit`：本轮最多领取的事件数。
    /// - `max_attempts`：确定性失败进入死信前的轮次上限。
    ///
    /// 返回：本轮发布报告；输入非法或存储失败返回错误。
    async fn dispatch_batch_with_dlt(
        &self,
        publisher: &(dyn OutboxPublisher + Sync),
        limit: u32,
        max_attempts: u32,
    ) -> Result<DispatchReport, OutboxStoreError> {
        MySqlOutbox::dispatch_batch_with_dlt(self, publisher, limit, max_attempts).await
    }

    /// 业务作用：通过后端中立合同投递一个 MySQL lane 并确认其成功前缀。
    ///
    /// 参数说明：
    /// - `publisher`：至少一次发布端。
    /// - `channel`：冻结路由生成的 lane 名称。
    /// - `limit`：本轮最多领取的事件数。
    ///
    /// 返回：本轮 lane 报告；名称非法或存储失败返回错误。
    async fn dispatch_batch_channel(
        &self,
        publisher: &(dyn OutboxPublisher + Sync),
        channel: &str,
        limit: u32,
    ) -> Result<DispatchReport, OutboxStoreError> {
        MySqlOutbox::dispatch_batch_channel(self, publisher, channel, limit).await
    }

    /// 业务作用：通过后端中立合同投递一个 MySQL lane，并对确定性首失败累计死信预算。
    ///
    /// 参数说明：
    /// - `publisher`：至少一次发布端。
    /// - `channel`：冻结路由生成的 lane 名称。
    /// - `limit`：本轮最多领取的事件数。
    /// - `max_attempts`：确定性失败进入死信前的轮次上限。
    ///
    /// 返回：本轮 lane 报告；输入非法或存储失败返回错误。
    async fn dispatch_batch_channel_with_dlt(
        &self,
        publisher: &(dyn OutboxPublisher + Sync),
        channel: &str,
        limit: u32,
        max_attempts: u32,
    ) -> Result<DispatchReport, OutboxStoreError> {
        MySqlOutbox::dispatch_batch_channel_with_dlt(self, publisher, channel, limit, max_attempts)
            .await
    }

    /// 业务作用：通过后端中立投递合同读取 MySQL 单 lane 积压。
    ///
    /// 参数说明：
    /// - `channel`：待观测的 lane 名称。
    ///
    /// 返回：该 lane 的非负积压数；名称非法或数据库失败返回错误。
    async fn pending_count_channel(&self, channel: &str) -> Result<u64, OutboxStoreError> {
        MySqlOutbox::pending_count_channel(self, channel).await
    }
}

#[async_trait::async_trait]
impl DurableOutboxQuota for MySqlOutbox {
    /// 业务作用：通过后端中立配额合同读取 MySQL 租户在飞账本。
    ///
    /// 参数说明：
    /// - `tenant`：受信租户身份。
    ///
    /// 返回：账本不存在时为零；数据库失败返回错误。
    async fn tenant_quota_usage(&self, tenant: &str) -> Result<u64, OutboxStoreError> {
        MySqlOutbox::outbox_tenant_quota_usage(self, tenant).await
    }

    /// 业务作用：通过后端中立配额合同在同源 MySQL 事务内对账租户在飞数。
    ///
    /// 参数说明：
    /// - `tenant`：受信租户身份。
    ///
    /// 返回：对账后的在飞数；事务或数据库失败返回错误。
    async fn reconcile_tenant_quota(&self, tenant: &str) -> Result<u64, OutboxStoreError> {
        MySqlOutbox::reconcile_outbox_tenant_quota(self, tenant).await
    }
}

#[async_trait::async_trait]
impl DurableOutboxRetention for MySqlOutbox {
    /// 业务作用：通过后端中立保留合同执行 MySQL 有界归档与清理轮次。
    ///
    /// 参数说明：
    /// - `policy`：冻结保留策略。
    /// - `archive`：需要归档收据时提供的幂等归档端。
    /// - `now_ms`：统一 epoch 毫秒时钟。
    ///
    /// 返回：只包含已确认提交事实的轮次报告；策略或存储失败返回错误。
    async fn retention_round(
        &self,
        policy: &OutboxRetentionPolicy,
        archive: Option<&(dyn OutboxArchive + Sync)>,
        now_ms: i64,
    ) -> Result<RetentionRoundReport, OutboxStoreError> {
        MySqlOutbox::retention_round(self, policy, archive, now_ms).await
    }

    /// 业务作用：把本后端各批的明确清理事实与最终轮次错误一起传给受管层。
    /// 参数说明：
    /// - `policy`：冻结的保留策略。
    /// - `archive`：清理需要的幂等归档端。
    /// - `now_ms`：轮次的候选时钟。
    /// - `report`：已确认收据和删除的累计目标。
    /// 返回：成功时轮次已结束；失败保留已有进度，结果不明确的删除不进入计数。
    async fn retention_round_with_progress(
        &self,
        policy: &OutboxRetentionPolicy,
        archive: Option<&(dyn OutboxArchive + Sync)>,
        now_ms: i64,
        report: &mut RetentionRoundReport,
    ) -> Result<(), OutboxStoreError> {
        MySqlOutbox::retention_round_with_progress(self, policy, archive, now_ms, report).await
    }
}

impl DurableOutboxWakeup for MySqlOutbox {
    /// 业务作用：通过后端中立唤醒合同订阅 MySQL 已确认提交代际。
    ///
    /// 参数说明：
    /// - `channel`：指定 lane 时隔离唤醒；未指定时订阅当前 datasource 的全局代际。
    ///
    /// 返回：当前进程共享的 watch 接收端；数据库轮询仍承担最终收敛。
    fn subscribe_committed_appends(&self, channel: Option<&str>) -> watch::Receiver<u64> {
        MySqlOutbox::subscribe_committed_appends(self, channel)
    }
}

/// 业务作用：取得指定 datasource 与 lane 的提交代际发布端，供写侧和受管 dispatcher 共享唤醒事实。
///
/// 参数说明：
/// - `datasource`：写侧和 dispatcher 共同使用的 datasource 身份。
/// - `channel`：事件所属 lane，`*` 表示该 datasource 的全局订阅。
///
/// 返回：惰性创建且进程内稳定的 watch 发布端。
fn commit_signal(datasource: &str, channel: &str) -> watch::Sender<u64> {
    let signals = COMMIT_SIGNALS.get_or_init(|| Mutex::new(BTreeMap::new()));
    let mut signals = signals
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    signals
        .entry((datasource.to_owned(), channel.to_owned()))
        .or_insert_with(|| watch::channel(0).0)
        .clone()
}

/// 业务作用：在数据库提交已经确定后推进代际，缩短持久化事件进入 dispatcher 的等待时间。
///
/// 参数说明：
/// - `datasource`：事件实际落库的 datasource 身份。
/// - `channel`：事件持久化时解析出的 lane。
///
/// 返回：无；接收端可合并连续代际，真实待投递集合始终以数据库为准。
fn notify_committed_append(datasource: &str, channel: &str) {
    commit_signal(datasource, channel).send_modify(|generation| {
        *generation = generation.wrapping_add(1);
    });
    if channel != "*" {
        commit_signal(datasource, "*").send_modify(|generation| {
            *generation = generation.wrapping_add(1);
        });
    }
}

/// 业务作用：把 Outbox 唤醒挂到 ambient transaction 的提交确认之后，防止未提交事件提前触发投递。
///
/// 参数说明：
/// - `datasource`：事件实际写入的 datasource 身份。
/// - `channel`：事件持久化时解析出的 lane。
///
/// 返回：成功登记时返回 `Ok`；事务上下文意外丢失时返回脱敏错误并让调用方回滚本次写入。
fn register_commit_notification(datasource: &str, channel: &str) -> Result<(), OutboxStoreError> {
    let datasource = datasource.to_owned();
    let channel = channel.to_owned();
    natx::after_commit(move || async move {
        notify_committed_append(&datasource, &channel);
    })
    .map_err(map_err)
}

/// 业务作用：把任意底层错误映射为脱敏的 [`OutboxStoreError`]，防止 SQL、凭据或 payload 外泄。
///
/// 参数说明：
/// - `_error`：只用于丢弃敏感细节的底层错误。
///
/// 返回：固定数据库失败分类。
pub(crate) fn map_err<E>(_error: E) -> OutboxStoreError {
    OutboxStoreError::new("database error")
}
