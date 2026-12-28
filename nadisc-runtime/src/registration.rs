//! 注册写入串行化与本地资格。远端结果不明时停止相反写入后的重新发布。

use crate::{
    bounded_operation, changed, closed, config::RegistrationPolicy, lock, millis, operation,
    timeout, Connection, Core, Gate, OwnerPhase,
};
use nadisc::managed::{
    DiscoveryError, ErrorCode, RegistrationEvidence, RegistrationPlan, Result, WriteAdmission,
};
use std::{
    collections::BTreeMap,
    future::{poll_fn, Future},
    sync::{
        atomic::{AtomicBool, AtomicU64, AtomicU8, Ordering},
        Arc, Mutex,
    },
    task::Poll,
    time::Duration,
};
use tokio::{sync::watch, time::Instant};

/// 宿主提供的本地业务资格，不应由包含远端注册结果的整体 readiness 反向驱动。
#[derive(Clone)]
pub struct Eligibility {
    inner: Arc<Mutex<EligibilityState>>,
    changes: watch::Sender<u64>,
    check: Option<Arc<dyn Fn() -> bool + Send + Sync>>,
    source: Option<std::sync::Weak<()>>,
    startup: Option<(StartupEligibility, u8)>,
}

type ConfirmEligibility = dyn Fn(u8, &mut dyn FnMut(Option<Instant>)) + Send + Sync;

/// 宿主负责在相关资格锁内统一验证一组内置入口，使启动提交与撤权串行。
#[doc(hidden)]
#[derive(Clone)]
pub struct StartupEligibility(Arc<ConfirmEligibility>);

impl StartupEligibility {
    /// 业务作用：为同一宿主的必需入口建立一个可共同确认的资格边界。
    ///
    /// 参数说明：
    /// - `confirm`：接收待确认入口的位掩码；持有相应资格锁并读到全部有效时，同步执行一次提交动作。
    ///
    /// 返回：可为多个入口绑定同一组确认能力；提交参数是宿主证据的最早绝对截止点，无时间限制时传空值。
    /// 确认过程不得等待网络、重入 owner 或在确认动作返回前释放资格锁。
    pub fn new(
        confirm: impl Fn(u8, &mut dyn FnMut(Option<Instant>)) + Send + Sync + 'static,
    ) -> Self {
        Self(Arc::new(confirm))
    }

    /// 业务作用：区分单项运行期资格检查与一批必需项的启动确认。
    ///
    /// 参数说明：
    /// - `scope`：宿主确认函数能够处理的非零入口掩码。
    /// - `check`：单项运行期资格的同步检查，须遵守 `Eligibility::from_check` 的约束。
    ///
    /// 返回：运行期使用单项读取，启动时由同一宿主边界联合确认的信号。
    pub fn bind(&self, scope: u8, check: impl Fn() -> bool + Send + Sync + 'static) -> Eligibility {
        let mut eligibility = Eligibility::from_check(check);
        eligibility.startup = Some((self.clone(), scope));
        eligibility
    }
}

#[derive(Debug)]
struct EligibilityState {
    ready: bool,
    until: Option<Instant>,
    generation: u64,
}

impl EligibilityState {
    fn ready(&self, now: Instant) -> bool {
        self.ready && self.until.is_some_and(|until| now < until)
    }
}

/// 注册贡献的只读证据，分别保留远端回查的期限和本地手动资格的代次。
#[doc(hidden)]
#[derive(Clone, Debug)]
pub struct ManualEligibility {
    state: Arc<Mutex<EligibilityState>>,
    generation: u64,
    remote_until: Instant,
}

impl ManualEligibility {
    /// 业务作用：复验观测所属的本地资格代次及当前期限，跟踪同代续期但拒绝撤销后重开。
    ///
    /// 参数说明：
    /// - `now`：宿主读取聚合就绪时采样的单调时刻。
    ///
    /// 返回：原代次的手动资格仍在当前有效期内时为 true；远端证据期限由调用方一并核对。
    pub fn is_current(&self, now: Instant) -> bool {
        let state = lock(&self.state);
        state.generation == self.generation && state.ready(now)
    }

    /// 业务作用：提供独立于本地续期的远端截止点，防止续期延长远端回查的权威。
    ///
    /// 参数说明：无。
    ///
    /// 返回：本轮远端证据的原始绝对截止时刻，可能已经到期。
    pub fn remote_valid_until(&self) -> Instant {
        self.remote_until
    }
}

/// 手动宿主的唯一资格发送者；丢弃后读句柄立即失效。
pub struct EligibilityController {
    signal: Eligibility,
    _lifetime: Arc<()>,
}
impl EligibilityController {
    /// 业务作用：发布有期限的本地资格，不让接收者保留永久有效的最后成功值。
    ///
    /// 参数说明：
    /// - `ready`：为本地事实
    /// - `valid_for`：必须在一毫秒到三十秒之间。
    ///
    /// 返回：有效输入同步改变资格；非法期限拒绝且不开放接流。
    pub fn update(&self, ready: bool, valid_for: Duration) -> Result<()> {
        if valid_for < Duration::from_millis(1) || valid_for > Duration::from_secs(30) {
            self.signal.update_manual(false, Duration::ZERO);
            return Err(DiscoveryError::new(
                ErrorCode::InvalidConfig,
                "eligibility validity is out of bounds",
            ));
        }
        self.signal.update_manual(ready, valid_for);
        Ok(())
    }
}
impl Drop for EligibilityController {
    /// 业务作用：发送者退出时立即撤销发布许可并唤醒注册监督。
    ///
    /// 参数说明：无。
    ///
    /// 返回：保留的读句柄不能延续最后一次 true。
    fn drop(&mut self) {
        self.signal.update_manual(false, Duration::ZERO);
    }
}

impl Eligibility {
    /// 业务作用：创建默认不接流的资格源，监听器准备后再显式开放。
    ///
    /// 参数说明：无。
    ///
    /// 返回：可由宿主保留的资格控制句柄。
    pub fn new() -> Self {
        Self {
            inner: Arc::new(Mutex::new(EligibilityState {
                ready: false,
                until: None,
                generation: 0,
            })),
            changes: watch::channel(0).0,
            check: None,
            source: None,
            startup: None,
        }
    }

    /// 业务作用：为手动宿主分离资格更新责任与传入 owner 的只读信号。
    ///
    /// 参数说明：无。
    ///
    /// 返回：唯一发送者和默认不接流的信号，发送者退出或证据过期均撤权。
    pub fn channel() -> (EligibilityController, Self) {
        let lifetime = Arc::new(());
        let mut signal = Self::new();
        signal.source = Some(Arc::downgrade(&lifetime));
        (
            EligibilityController {
                signal: signal.clone(),
                _lifetime: lifetime,
            },
            signal,
        )
    }

    /// 业务作用：同步改变本地发布资格，与注册提交前复验使用同一把锁。
    ///
    /// 参数说明：
    /// - `ready`：表示该注册对应的本地 listener 和业务依赖是否可接流。
    ///
    /// 返回：直接控制的手动许可最长三十秒。通道只读端会忽略写入，需要获知拒绝原因时使用 try_set。
    pub fn set(&self, ready: bool) {
        let _ = self.try_set(ready);
    }

    /// 业务作用：更新本地发布许可并显式报告只读资格源的写入拒绝。
    ///
    /// 参数说明：
    /// - `ready`：允许本地接流时为 true，停止接流时为 false。
    ///
    /// 返回：直接控制的资格更新后通知注册监督，手动许可最长三十秒，同步检查仍须通过。由通道控制的只读信号返回 InvalidConfig，原资格保持不变。
    pub fn try_set(&self, ready: bool) -> Result<()> {
        // 只有通道控制端能授予许可，持有只读信号不能绕过控制端的撤权或失效。
        if self.source.is_some() {
            return Err(DiscoveryError::new(
                ErrorCode::InvalidConfig,
                "manual eligibility requires its controller",
            ));
        }
        self.update_manual(ready, Duration::from_secs(30));
        Ok(())
    }

    fn update_manual(&self, ready: bool, duration: Duration) {
        {
            let mut state = lock(&self.inner);
            let now = Instant::now();
            if !ready || !state.ready(now) {
                state.generation = state.generation.wrapping_add(1);
            }
            state.ready = ready;
            state.until = ready.then(|| now + duration);
        }
        self.changes
            .send_modify(|version| *version = version.wrapping_add(1));
    }

    /// 业务作用：读取本地资格供独立健康端点返回真实状态。
    ///
    /// 参数说明：无。
    ///
    /// 返回：本地事实，不包含注册中心回查结果。
    pub fn is_ready(&self) -> bool {
        self.current(&lock(&self.inner))
    }

    /// 业务作用：绑定宿主可同步读取的本地资格，在实际发布点重新读取而不依赖轮询延迟。
    ///
    /// 参数说明：
    /// - `check`：必须无网络、有限时间返回，且不得重入 discovery 或改变资格对象。
    ///
    /// 返回：按同步采样读取宿主事实的资格源；闭包必须自行包含停机和证据期限门禁。
    /// 多个必需注册可共享同一闭包信号。不同闭包缺少共同确认边界时，使用带期限的
    /// `Eligibility::channel`，使各自的撤权与启动提交串行。
    pub fn from_check(check: impl Fn() -> bool + Send + Sync + 'static) -> Self {
        Self {
            inner: Arc::new(Mutex::new(EligibilityState {
                ready: true,
                until: None,
                generation: 0,
            })),
            changes: watch::channel(0).0,
            check: Some(Arc::new(check)),
            source: None,
            startup: None,
        }
    }

    /// 业务作用：在已持有本地许可锁时复验证据期限或宿主实时状态。
    ///
    /// 参数说明：
    /// - `state`：是持锁读取的本地资格状态。
    ///
    /// 返回：停止或证据到期均为 false。
    fn current(&self, state: &EligibilityState) -> bool {
        state.ready
            && self
                .source
                .as_ref()
                .is_none_or(|source| source.strong_count() > 0)
            && self
                .check
                .as_ref()
                .map_or_else(|| state.ready(Instant::now()), |check| check())
    }

    fn generation(&self) -> u64 {
        lock(&self.inner).generation
    }

    /// 业务作用：提供手动资格的绝对截止点，供回查和监测等待使用。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：保留已到期的截止点供监督器立即撤销资格；闭包资格或无手动期限时返回空值。
    fn deadline(&self) -> Option<Instant> {
        if self.check.is_some() {
            return None;
        }
        lock(&self.inner).until
    }

    /// 业务作用：等待手动资格失效，让挂起的只读健康回查及时让出摘流机会。
    ///
    /// 参数说明：
    /// - `changes`：监督器在读取资格前订阅的变更通知。
    /// - `generation`：开始本轮只读回查时的本地资格代次。
    ///
    /// 返回：手动资格换代、撤销或到期时完成；连续续期沿用本轮回查，闭包资格由调用方复验。
    async fn wait_for_manual_revocation(
        &self,
        changes: &mut watch::Receiver<u64>,
        generation: u64,
    ) {
        if self.check.is_some() {
            std::future::pending::<()>().await;
            return;
        }
        loop {
            let deadline = {
                let state = lock(&self.inner);
                // 通知可能合并先关后开；只保留同一代次且仍有期限的回查，正常续期不换代。
                if state.generation != generation || !state.ready(Instant::now()) {
                    return;
                }
                state
                    .until
                    .expect("ready manual eligibility has a deadline")
            };
            tokio::select! {
                _ = changes.changed() => {},
                _ = tokio::time::sleep_until(deadline) => {},
            }
        }
    }
}

impl Default for Eligibility {
    /// 业务作用：默认关闭发布许可，避免构造组件即对外注册。
    ///
    /// 参数说明：无。
    ///
    /// 返回：未就绪的本地资格源。
    fn default() -> Self {
        Self::new()
    }
}

/// 冻结前的注册计划、目标连接与本地发布资格。
pub struct RegistrationSpec {
    /// 目标连接的 qualifier，必须引用 owner 中已配置的连接。
    pub connection_ref: String,
    /// 冻结后提交给后端的完整注册计划。
    pub plan: RegistrationPlan,
    /// 目标连接或注册的冻结策略。
    pub policy: RegistrationPolicy,
    /// 发布前复验的本地业务资格，不依赖远端注册健康回查。
    pub eligibility: Eligibility,
}

/// 单个注册目标的发布、健康确认与注销状态。
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RegistrationState {
    /// 计划已冻结，尚未写入后端。
    Planned,
    /// 正在提交注册写入。
    Registering,
    /// 远端写入结果不明，需要协调后才能继续发布。
    OutcomeUnknown,
    /// 已提交注册，尚未获得有效健康证据。
    PendingHealth,
    /// 已获得健康证据，仍需按 valid_until 判断时效。
    Active,
    /// 本地资格或后端证据不再允许继续接流。
    Suspended,
    /// 已停止发布，正在注销远端实例。
    Withdrawing,
    /// 注销未能确认完成，可能存在远端残留。
    Residual,
    /// 已确认目标注销完成。
    Removed,
}

/// 注册目标的只读证据摘要；Active 仍需检查证据有效期。
#[derive(Clone, Debug)]
pub struct RegistrationStatus {
    /// 注册目标的本地唯一标识。
    pub id: String,
    /// 承载该注册的连接 qualifier。
    pub connection: String,
    /// 当前注册阶段；远端写入结果不明时不能当作成功。
    pub state: RegistrationState,
    /// 是否曾完成启动所要求的首次注册确认。
    pub startup_confirmed: bool,
    /// 远端注册失去有效健康证据时是否影响宿主整体就绪。
    pub readiness_critical: bool,
    /// 最近一次有效健康证据的本地单调时刻。
    pub observed_at: Option<Instant>,
    /// 当前健康证据的截止时刻；缺失或过期均不代表就绪。
    pub valid_until: Option<Instant>,
    /// 最近的注册或回查错误，不包含凭据原文。
    pub error: Option<DiscoveryError>,
}

impl RegistrationStatus {
    /// 业务作用：读取无需网络访问的当前发布证据。
    ///
    /// 参数说明：无。
    ///
    /// 返回：已确认为 Active 且证据尚未到期才算远端就绪。
    pub fn is_ready(&self) -> bool {
        self.state == RegistrationState::Active
            && self
                .valid_until
                .is_some_and(|deadline| Instant::now() < deadline)
    }
}

pub(crate) struct Record {
    pub spec: RegistrationSpec,
    pub connection: Arc<Connection>,
    pub status: Mutex<RegistrationStatus>,
    pub started: AtomicBool,
    pub confirmed: AtomicBool,
    health_revocation: AtomicU64,
    health_generation: AtomicU64,
    attempted: AtomicBool,
    // 只记录已获许可的注册或续约；删除是否提交由 deletion 单独保存。
    uncertain: AtomicBool,
    unsettled_renewal: AtomicBool,
    deletion: Mutex<DeleteState>,
}

impl Record {
    /// 业务作用：在第一项外部写入前持有完整计划和状态记录。
    ///
    /// 参数说明：
    /// - `spec`：已完成预检
    /// - `connection`：提供真实后端身份。
    ///
    /// 返回：尚未发布的注册记录。
    pub(crate) fn new(spec: RegistrationSpec, connection: Arc<Connection>) -> Self {
        let health_revocation = connection.revocation.load(Ordering::Acquire);
        Self {
            status: Mutex::new(RegistrationStatus {
                id: spec.plan.id.clone(),
                connection: spec.connection_ref.clone(),
                state: RegistrationState::Planned,
                startup_confirmed: false,
                readiness_critical: spec.policy.readiness_critical,
                observed_at: None,
                valid_until: None,
                error: None,
            }),
            spec,
            connection,
            started: AtomicBool::new(false),
            confirmed: AtomicBool::new(false),
            health_revocation: AtomicU64::new(health_revocation),
            health_generation: AtomicU64::new(0),
            attempted: AtomicBool::new(false),
            uncertain: AtomicBool::new(false),
            unsettled_renewal: AtomicBool::new(false),
            deletion: Mutex::new(DeleteState::Idle),
        }
    }

    /// 业务作用：裁决宿主就绪与诊断读取的注册健康资格。
    ///
    /// 参数说明：
    /// - `gate`：是 owner 已持有的状态门禁，与连接撤权及健康证据发布串行。
    ///
    /// 返回：旧身份代次、本地失权或停机的证据不能继续用于就绪；保留注销残留等独立生命周期事实。
    pub(crate) fn current_status(&self, gate: &Gate) -> RegistrationStatus {
        self.observation(gate).0
    }

    /// 业务作用：在 owner 门禁内采样单项必需注册，为启动提交保留原远端期限和资格代次。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：当前连接和本地资格下的健康证据仍有效时，返回其远端截止点和代次。
    fn startup_evidence(&self) -> Option<(Instant, u64)> {
        if self.health_revocation.load(Ordering::Acquire)
            != self.connection.revocation.load(Ordering::Acquire)
        {
            return None;
        }
        let remote_until = {
            let status = lock(&self.status);
            if !status.is_ready() {
                return None;
            }
            status.valid_until?
        };
        let eligibility = &self.spec.eligibility;
        let local = lock(&eligibility.inner);
        if local.generation != self.health_generation.load(Ordering::Acquire)
            || !eligibility.current(&local)
        {
            return None;
        }
        Some((remote_until, local.generation))
    }

    /// 业务作用：为直接查询生成时点快照，并向宿主提供可在以后复验的手动资格证据。
    ///
    /// 参数说明：
    /// - `gate`：owner 已持有的门禁，与停机、连接身份及健康状态发布串行。
    ///
    /// 返回：快照期限受采样时的本地资格限制；手动资格的附带证据保留原远端期限和观测代次。
    pub(crate) fn observation(
        &self,
        gate: &Gate,
    ) -> (RegistrationStatus, Option<ManualEligibility>) {
        let mut status = lock(&self.status).clone();
        // 身份代次只由有效的新回查推进；复制状态不能使被撤销的旧证据重新有效。
        if self.health_revocation.load(Ordering::Acquire)
            != self.connection.revocation.load(Ordering::Acquire)
        {
            status.valid_until = None;
            if matches!(
                status.state,
                RegistrationState::Active | RegistrationState::PendingHealth
            ) {
                status.state = RegistrationState::Suspended;
                status.error = Some(DiscoveryError::new(
                    ErrorCode::Unauthenticated,
                    "registration evidence belongs to a revoked identity",
                ));
            }
        }
        let eligibility = &self.spec.eligibility;
        let local = lock(&eligibility.inner);
        let mut evidence = None;
        if gate.failed
            || gate.close_started
            || gate.registrations_revoked
            || !eligibility.current(&local)
            || self.health_generation.load(Ordering::Acquire) != local.generation
        {
            status.valid_until = None;
        } else if eligibility.check.is_none() {
            if let Some((remote, local_until)) = status.valid_until.zip(local.until) {
                // 直接快照沿用采样时的合并期限；聚合读取需用原远端期限和届时的本地资格。
                status.valid_until = Some(remote.min(local_until));
                evidence = Some(ManualEligibility {
                    state: eligibility.inner.clone(),
                    generation: local.generation,
                    remote_until: remote,
                });
            }
        }
        (status, evidence)
    }
}

/// 业务作用：在开放任何远端写入前验证必需注册能否共同确认宿主资格。
///
/// 参数说明：
/// - `records`：本轮待冻结的注册计划，只有启动必需项参与裁决。
///
/// 返回：手动资格、同一闭包信号或同一宿主确认组可继续启动；独立回调混用时要求改用可同步撤权的信号。
pub(crate) fn validate_startup_eligibility(records: &BTreeMap<String, Arc<Record>>) -> Result<()> {
    let mut first: Option<&Eligibility> = None;
    for record in records
        .values()
        .filter(|record| record.spec.policy.startup_required)
    {
        let source = &record.spec.eligibility;
        if source.check.is_none() {
            continue;
        }
        if source
            .startup
            .as_ref()
            .is_some_and(|(_, scope)| *scope == 0)
        {
            return Err(crate::config::invalid("startup eligibility scope is empty"));
        }
        let Some(previous) = first else {
            first = Some(source);
            continue;
        };
        // 独立布尔读取没有共同的撤权边界，重复采样仍不能证明同时有效。
        let shared = match (&previous.startup, &source.startup) {
            (Some((left, _)), Some((right, _))) => Arc::ptr_eq(&left.0, &right.0),
            (None, None) => Arc::ptr_eq(&previous.inner, &source.inner),
            _ => false,
        };
        if !shared {
            return Err(crate::config::invalid(
                "independent startup eligibility checks require Eligibility::channel or a shared startup authority",
            ));
        }
    }
    Ok(())
}

/// 业务作用：在必需注册项的健康证据共同有效时提交 Serving。
///
/// 参数说明：
/// - `gate`：启动调用方持有的 owner 门禁，保持注册状态和连接身份稳定。
/// - `deadline`：本轮启动的原始绝对截止时间。
///
/// 返回：发布完成时返回 true，证据不足时返回 false，启动期限耗尽时返回超时错误。
pub(crate) fn confirm_startup(gate: &mut Gate, deadline: Instant) -> Result<bool> {
    let mut valid_until = deadline;
    let mut sources = BTreeMap::new();
    let mut authority = None;
    let mut scope = 0;
    for record in gate
        .registrations
        .values()
        .filter(|record| record.spec.policy.startup_required)
    {
        // 闭包只在单项采样时执行，避免持多把资格锁运行宿主代码。
        let Some((remote_until, generation)) = record.startup_evidence() else {
            if Instant::now() >= deadline {
                return Err(timeout());
            }
            return Ok(false);
        };
        valid_until = valid_until.min(remote_until);
        let eligibility = &record.spec.eligibility;
        if let Some((group, required)) = &eligibility.startup {
            authority = Some(group);
            scope |= required;
        }
        if let Some((_, previous)) =
            sources.insert(Arc::as_ptr(&eligibility.inner), (eligibility, generation))
        {
            // 共享信号在采样期间换代时，两个目标的证据已无法共同成立。
            if previous != generation {
                return Ok(false);
            }
        }
    }

    // 无宿主确认组时，预检只允许一个共享的闭包事实。先读它，避免持多把资格锁运行用户代码。
    if let Some((eligibility, _)) = sources
        .values()
        .find(|(source, _)| source.check.is_some() && source.startup.is_none())
    {
        if Instant::now() >= deadline {
            return Err(timeout());
        }
        if !eligibility.is_ready() {
            return Ok(false);
        }
    }
    // 不同 owner 可能共用多个信号，按同一地址顺序加锁且每个信号只锁一次。
    let mut guards = Vec::with_capacity(sources.len());
    for (eligibility, generation) in sources.into_values() {
        let state = lock(&eligibility.inner);
        if !state.ready || state.generation != generation {
            return Ok(false);
        }
        if eligibility.check.is_none() {
            let Some(until) = state.until else {
                return Ok(false);
            };
            valid_until = valid_until.min(until);
        }
        guards.push(state);
    }
    let mut committed = false;
    let phase = &mut gate.phase;
    let mut commit = |host_until: Option<Instant>| {
        // 手动信号与宿主撤权均受当前持有的资格锁约束，所有期限在同一提交点复验。
        let now = Instant::now();
        if now < valid_until && host_until.is_none_or(|until| now < until) {
            *phase = OwnerPhase::Serving;
            committed = true;
        }
    };
    if let Some(authority) = authority {
        (authority.0)(scope, &mut commit);
    } else {
        commit(None);
    }
    drop(guards);
    if !committed && Instant::now() >= deadline {
        return Err(timeout());
    }
    Ok(committed)
}

struct Admission<'a> {
    core: &'a Core,
    record: &'a Record,
    generation: u64,
    deadline: Instant,
    submission: AtomicU8,
}

#[repr(u8)]
enum Submission {
    Pending,
    EligibilityRejected,
    Submitted,
}

impl<'a> Admission<'a> {
    /// 业务作用：为单次写入绑定资格代次和提交事实，区分本地拒绝与远端结果。
    ///
    /// 参数说明：
    /// - `core`：提供 owner 的提交门禁。
    /// - `record`：本次写入所针对的冻结注册记录。
    /// - `generation`：开始本次尝试时的本地资格代次。
    /// - `deadline`：本次请求可以使用的原始绝对期限。
    ///
    /// 返回：尚未尝试交付给传输的写入许可。
    fn new(core: &'a Core, record: &'a Record, generation: u64, deadline: Instant) -> Self {
        Self {
            core,
            record,
            generation,
            deadline,
            submission: AtomicU8::new(Submission::Pending as u8),
        }
    }

    /// 业务作用：识别未交付给传输的资格拒绝，使下一代仍能按原计划保活。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：仅本次未提交且在资格门禁被拒时为 true，与历史未决写入独立。
    fn eligibility_rejected(&self) -> bool {
        self.submission.load(Ordering::Acquire) == Submission::EligibilityRejected as u8
    }
}

impl WriteAdmission for Admission<'_> {
    /// 业务作用：在 adapter 的实际传输提交点检查发布权并保存未知结果事实。
    ///
    /// 参数说明：
    /// - `submit`：是已经完成鉴权准备的同步提交动作。
    ///
    /// 返回：资格和期限均有效时启动写入；失权或超期时不执行动作，也不登记未决写入。
    fn submit(&self, submit: &mut dyn FnMut()) -> Result<()> {
        let (core, record) = (self.core, self.record);
        let gate = lock(&core.gate);
        let eligible = lock(&record.spec.eligibility.inner);
        if Instant::now() >= self.deadline {
            return Err(timeout());
        }
        if gate.failed
            || gate.registrations_revoked
            || gate.close_started
            || !matches!(gate.phase, OwnerPhase::Starting | OwnerPhase::Serving)
            || core.registrations_stop.is_cancelled()
        {
            return Err(closed());
        }
        if eligible.generation != self.generation || !record.spec.eligibility.current(&eligible) {
            // 只为尚未提交的本地拒绝留证，防止丢失已经交付给传输的写入责任。
            let _ = self.submission.compare_exchange(
                Submission::Pending as u8,
                Submission::EligibilityRejected as u8,
                Ordering::AcqRel,
                Ordering::Acquire,
            );
            return Err(closed());
        }
        // 同步资格检查可能消耗剩余预算；提交前按原截止点复验，避免留下超期的远端写入。
        if Instant::now() >= self.deadline {
            return Err(timeout());
        }
        // 写前保留结果不明事实；等待 future 被取消时清理仍知道可能已经写入。
        record.attempted.store(true, Ordering::Release);
        record.uncertain.store(true, Ordering::Release);
        self.submission
            .store(Submission::Submitted as u8, Ordering::Release);
        submit();
        Ok(())
    }
}

/// 业务作用：每个注册目标只运行一个写入与健康监督序列。
///
/// 参数说明：
/// - `core`：管理停止信号
/// - `record`：保存不可变外部身份。
///
/// 返回：关闭后退出；已确认身份的幂等续约可协调重试，管理端禁用、缺失及未解决的相反写入不授予重新注册权限。
pub(crate) async fn run(core: Arc<Core>, record: Arc<Record>) {
    let mut eligibility = record.spec.eligibility.changes.subscribe();
    let mut prepared = record.connection.prepared.subscribe();
    let monitor = millis(record.spec.policy.monitor_interval_ms);
    let interval = record
        .connection
        .provider
        .renewal_interval(&record.spec.plan)
        .unwrap_or(monitor)
        .min(monitor);
    let idempotent_renewal = record
        .connection
        .provider
        .supports_idempotent_renewal(&record.spec.plan);
    let mut registered = false;
    let mut renewal_allowed = false;
    let mut registration_blocked = false;
    let mut backoff = record.connection.policy.initial_backoff_ms;
    let mut attempt = 0u64;
    loop {
        let mut renewal_failed = false;
        if core.registrations_stop.is_cancelled() {
            return;
        }
        if !record.spec.eligibility.is_ready() || !*prepared.borrow() {
            if registered {
                // 本地失权先停止健康发布；只有本 owner 明确完成的删除才允许资格恢复后重建。
                set_state(&core, &record, RegistrationState::Suspended, None);
                withdraw(
                    core.clone(),
                    record.clone(),
                    Instant::now() + millis(record.spec.policy.deregister_timeout_ms),
                    millis(record.spec.policy.deregister_timeout_ms),
                    false,
                )
                .await;
                registered = false;
                registration_blocked |= lock(&record.status).state != RegistrationState::Removed;
                changed(&core);
            }
            tokio::select! {
                _ = core.registrations_stop.cancelled() => return,
                _ = eligibility.changed() => {},
                _ = prepared.changed() => {},
                _ = tokio::time::sleep(interval) => {},
            }
            continue;
        }
        let generation = record.spec.eligibility.generation();
        if !registered && !registration_blocked {
            set_state(&core, &record, RegistrationState::Registering, None);
            let deadline = Instant::now() + millis(record.connection.policy.request_timeout_ms);
            let admission = Admission::new(&core, &record, generation, deadline);
            let result = operation(
                &core,
                deadline,
                record
                    .connection
                    .provider
                    .register(&record.spec.plan, &admission),
            )
            .await;
            let gate = lock(&core.gate);
            if gate.registrations_revoked || gate.failed {
                return;
            }
            match result {
                Ok(()) => {
                    record.uncertain.store(false, Ordering::Release);
                    registered = true;
                    renewal_allowed = true;
                    write_state(&record, RegistrationState::PendingHealth, None);
                }
                Err(error) => {
                    revoke_identity(&core, &gate, &record.connection, &error);
                    if definite_rejection(&error) {
                        record.uncertain.store(false, Ordering::Release);
                    }
                    registration_blocked = record.uncertain.load(Ordering::Acquire)
                        || matches!(
                            error.code,
                            ErrorCode::InvalidConfig | ErrorCode::Unsupported
                        );
                    // 首次占位冲突可能来自旧 owner 的延迟删除；只允许重新核对，不授予覆盖既有记录的权限。
                    write_state(
                        &record,
                        if record.uncertain.load(Ordering::Acquire) {
                            RegistrationState::OutcomeUnknown
                        } else {
                            RegistrationState::Suspended
                        },
                        Some(error),
                    );
                }
            }
            drop(gate);
            changed(&core);
        }
        if registered
            && renewal_allowed
            // 只有已确认身份且 provider 承诺相同 payload 幂等时，才可协调未知续约；不重放首次注册。
            && (!record.uncertain.load(Ordering::Acquire) || idempotent_renewal)
            && record
                .connection
                .provider
                .renewal_interval(&record.spec.plan)
                .is_some()
        {
            let deadline = Instant::now() + millis(record.connection.policy.request_timeout_ms);
            let admission = Admission::new(&core, &record, generation, deadline);
            let result = operation(
                &core,
                deadline,
                record
                    .connection
                    .provider
                    .renew(&record.spec.plan, true, &admission),
            )
            .await;
            let gate = lock(&core.gate);
            if gate.registrations_revoked || gate.failed {
                return;
            }
            match result {
                // 本次续约确认后才恢复健康回查；更早未决续约的清理限制由独立事实保留。
                Ok(()) => record.uncertain.store(false, Ordering::Release),
                Err(error)
                    if admission.eligibility_rejected()
                        && matches!(
                            error.code,
                            ErrorCode::OwnerClosed | ErrorCode::DeadlineExceeded
                        ) =>
                {
                    // 本次未发送，保留续约策略和更早写入的结果不明事实，由下一轮资格重新裁决。
                }
                Err(error) => {
                    renewal_failed = true;
                    revoke_identity(&core, &gate, &record.connection, &error);
                    if definite_rejection(&error) {
                        record.uncertain.store(false, Ordering::Release);
                    }
                    if record.uncertain.load(Ordering::Acquire) {
                        // 新续约成功只能证明当前同向状态；更早请求仍可能迟到，注销及后续重建必须保留此事实。
                        record.unsettled_renewal.store(true, Ordering::Release);
                        renewal_allowed = idempotent_renewal && !error.revokes_evidence();
                        write_state(&record, RegistrationState::OutcomeUnknown, Some(error));
                    } else {
                        renewal_allowed = false;
                        let mut status = lock(&record.status);
                        if error.revokes_evidence() {
                            status.valid_until = None;
                            status.state = RegistrationState::Suspended;
                        }
                        status.error = Some(error);
                    }
                }
            }
            drop(gate);
            changed(&core);
        }
        if registered && !record.uncertain.load(Ordering::Acquire) {
            let revocation = record.connection.revocation.load(Ordering::Acquire);
            let generation = record.spec.eligibility.generation();
            let deadline = Instant::now() + millis(record.connection.policy.request_timeout_ms);
            let mut inspection_eligibility = eligibility.clone();
            let result = tokio::select! {
                biased;
                result = operation(
                    &core,
                    deadline,
                    record.connection.provider.inspect(&record.spec.plan),
                ) => result,
                _ = record.spec.eligibility.wait_for_manual_revocation(&mut inspection_eligibility, generation) => {
                    // 只取消只读回查，已提交写入的责任仍由原监督序列带入摘流。
                    continue;
                }
            };
            'writeback: {
                let gate = lock(&core.gate);
                if gate.registrations_revoked
                    || core.registrations_stop.is_cancelled()
                    || gate.close_started
                {
                    return;
                }
                // 旧连接身份的回查已经失去裁决权，不能撤销新一轮身份的证据。
                if revocation != record.connection.revocation.load(Ordering::Acquire) {
                    break 'writeback;
                }
                if let Err(error) = &result {
                    // 当前连接身份的认证失败仍须全局撤权，注册的保活决定则受本地代次约束。
                    revoke_identity(&core, &gate, &record.connection, error);
                    if revocation != record.connection.revocation.load(Ordering::Acquire) {
                        let eligible = lock(&record.spec.eligibility.inner);
                        if eligible.generation == generation {
                            renewal_allowed = false;
                        }
                        break 'writeback;
                    }
                }
                let mut status = lock(&record.status);
                let eligibility = &record.spec.eligibility;
                let eligible = lock(&eligibility.inner);
                // 资格到期或先关后开都中断本轮观察，旧结果不能改变新一轮状态或保活决定。
                if eligible.generation != generation
                    || (eligibility.check.is_none() && !eligible.ready(Instant::now()))
                {
                    break 'writeback;
                }
                let eligible_now = matches!(result, Ok(RegistrationEvidence::Healthy))
                    && Instant::now() < deadline
                    && eligibility.current(&eligible);
                let observed_at = Instant::now();
                match result {
                    // 资格闭包或取锁可能耗尽该次回查的预算，超期时保留此前证据的原期限。
                    Ok(RegistrationEvidence::Healthy) if observed_at >= deadline => {
                        status.error = Some(timeout());
                    }
                    Ok(RegistrationEvidence::Healthy) if eligible_now => {
                        registration_blocked = false;
                        renewal_allowed = true;
                        status.state = RegistrationState::Active;
                        status.observed_at = Some(observed_at);
                        status.valid_until =
                            Some(observed_at + millis(record.spec.policy.observation_grace_ms));
                        status.error = None;
                        status.startup_confirmed = true;
                        record.confirmed.store(true, Ordering::Release);
                        record
                            .health_generation
                            .store(generation, Ordering::Release);
                        record
                            .health_revocation
                            .store(revocation, Ordering::Release);
                    }
                    Ok(RegistrationEvidence::Disabled | RegistrationEvidence::Missing) => {
                        // 管理端移除和禁用只允许继续观察，不能据此取得重新注册的权限。
                        renewal_allowed = false;
                        registration_blocked = true;
                        status.state = RegistrationState::Suspended;
                        status.valid_until = None;
                        status.error = Some(DiscoveryError::new(
                            ErrorCode::NotReady,
                            "registration was disabled or removed",
                        ));
                    }
                    Ok(_) => {
                        renewal_allowed = true;
                        status.state = RegistrationState::PendingHealth;
                        status.valid_until = None;
                        status.error = None;
                    }
                    Err(error) => {
                        // 不完整回查不产生新的健康事实，保留最后一次 Healthy 的固定期限；明确撤权仍立即关闭注册资格。
                        if error.revokes_evidence() {
                            status.state = RegistrationState::Suspended;
                            status.valid_until = None;
                            renewal_allowed = false;
                        }
                        status.error = Some(error);
                    }
                }
            }
        }
        changed(&core);
        let delay = if registered && !renewal_failed {
            backoff = record.connection.policy.initial_backoff_ms;
            attempt = 0;
            interval
        } else {
            let delay = crate::retry_delay(&core, &record.connection, backoff, attempt);
            attempt = attempt.wrapping_add(1);
            backoff = backoff
                .saturating_mul(2)
                .min(record.connection.policy.max_backoff_ms);
            // 续约响应持续失败也要退避，且不能比正常健康上报周期更频繁地重发。
            delay.max(interval)
        };
        let next_attempt = Instant::now() + delay;
        loop {
            let local_deadline = record.spec.eligibility.deadline();
            // 同步回查可能跨过手动期限才返回，直接进入下一轮裁决可避免再等一个监测周期。
            if local_deadline.is_some_and(|until| Instant::now() >= until)
                && !record.spec.eligibility.is_ready()
            {
                break;
            }
            tokio::select! {
                _ = core.registrations_stop.cancelled() => return,
                _ = eligibility.changed() => {
                    changed(&core);
                    if !record.spec.eligibility.is_ready()
                        || record.spec.eligibility.generation() != generation
                    {
                        break;
                    }
                }
                _ = async {
                    if let Some(until) = local_deadline {
                        tokio::time::sleep_until(until).await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                } => if !record.spec.eligibility.is_ready() { break; },
                _ = tokio::time::sleep_until(next_attempt) => break,
            }
        }
    }
}

/// 业务作用：注册或健康回查的认证撤销必须同时关闭该身份下的全部发现路由。
///
/// 参数说明：
/// - `core`：提供通知
/// - `gate`：是已持有的状态门禁
/// - `connection`：是明确连接
/// - `error`：是后端稳定错误类别。
///
/// 返回：只有身份或权限失败会撤销连接证据，单注册冲突不影响其他服务。
fn revoke_identity(core: &Core, gate: &Gate, connection: &Connection, error: &DiscoveryError) {
    if matches!(
        error.code,
        ErrorCode::Unauthenticated | ErrorCode::PermissionDenied | ErrorCode::PermissionFiltered
    ) {
        crate::revoke_connection(core, gate, connection);
    }
}

/// 业务作用：区分明确拒绝与请求可能已在远端执行的故障。
///
/// 参数说明：
/// - `error`：由 adapter 将服务端拒绝映射为稳定类别。
///
/// 返回：仅明确未执行的拒绝允许清除本次写入的不确定状态。
fn definite_rejection(error: &DiscoveryError) -> bool {
    matches!(
        error.code,
        ErrorCode::InvalidConfig
            | ErrorCode::Unauthenticated
            | ErrorCode::PermissionDenied
            | ErrorCode::Conflict
            | ErrorCode::Unsupported
    )
}

/// 业务作用：发布注册状态变化，不在状态锁内执行后端调用。
///
/// 参数说明：
/// - `core`：提供全局状态变化通知的运行时核心。
/// - `record`：需要更新本地注册状态的记录。
/// - `state`：当前裁决得到的注册状态。
/// - `error`：与本次状态一并发布的可选受控错误。
///
/// 返回：无返回值；锁中更新状态和错误，非 Active 时清空 valid_until，随后解锁并通知变化。Active 时保留已有有效期，不自行续租或调用后端。
fn set_state(
    core: &Core,
    record: &Record,
    state: RegistrationState,
    error: Option<DiscoveryError>,
) {
    let gate = lock(&core.gate);
    if gate.registrations_revoked || gate.failed {
        return;
    }
    write_state(record, state, error);
    drop(gate);
    changed(core);
}

fn write_state(record: &Record, state: RegistrationState, error: Option<DiscoveryError>) {
    let mut status = lock(&record.status);
    status.state = state;
    status.error = error;
    if state != RegistrationState::Active {
        status.valid_until = None;
    }
}

#[derive(Clone, Copy)]
enum DeleteState {
    Idle,
    Submitted,
    Unknown,
}

struct DeleteAdmission<'a> {
    core: &'a Core,
    record: &'a Record,
    shutdown: bool,
    deadline: Instant,
}

impl DeleteAdmission<'_> {
    /// 业务作用：在同一门禁下读取注销阶段和有效截止点，使最终关闭能同步缩短原摘流预算。
    ///
    /// 参数说明：
    /// - `gate`：持锁读取的本轮关闭状态。
    ///
    /// 返回：尝试所属阶段仍有效时返回较早的截止点；阶段切换或摘流已结算时返回空值。
    fn current_deadline(&self, gate: &Gate) -> Option<Instant> {
        if self.shutdown != gate.registrations_revoked
            || (self.shutdown && self.core.withdrawn.get().is_some())
        {
            return None;
        }
        Some(
            self.deadline
                .min(gate.close_deadline.unwrap_or(self.deadline)),
        )
    }

    /// 业务作用：发起或推进注销前核对阶段与期限，避免从已结束的摘流阶段发出请求。
    ///
    /// 参数说明：
    /// - `gate`：持锁读取的本轮关闭状态。
    ///
    /// 返回：阶段和期限均有效时成功；阶段变更或到期时返回对应错误。
    fn check(&self, gate: &Gate) -> Result<()> {
        let deadline = self.current_deadline(gate).ok_or_else(closed)?;
        if Instant::now() >= deadline {
            return Err(timeout());
        }
        Ok(())
    }
}

impl WriteAdmission for DeleteAdmission<'_> {
    /// 业务作用：在传输接手前复验注销权限并记录单次提交责任。
    ///
    /// 参数说明：
    /// - `submit`：同步移交一次删除请求的动作。
    ///
    /// 返回：本次仍在有效期限且尚未提交时执行动作；其余情况不提交。
    fn submit(&self, submit: &mut dyn FnMut()) -> Result<()> {
        let gate = lock(&self.core.gate);
        let mut state = lock(&self.record.deletion);
        if !matches!(*state, DeleteState::Idle) {
            return Err(closed());
        }
        // 归属读取期间最终关闭可能缩短期限；只在实际提交点确认权限后登记未知结果。
        self.check(&gate)?;
        *state = DeleteState::Submitted;
        submit();
        Ok(())
    }
}

/// 业务作用：尝试删除本 owner 曾提交的注册，结果不明时保留残留事实。
///
/// 参数说明：
/// - `core`：管理撤权门禁和摘流结算。
/// - `record`：保存原注册计划、未决写入证据和删除提交状态。
/// - `deadline`：限制本轮操作的绝对期限。
/// - `share`：分配给该目标的最大清理预算。
/// - `shutdown`：标明是否由停机摘流接管。
///
/// 返回：未写入或明确删除且无此前未决写入时标记 Removed；未确认时保留残留和失败原因。
pub(crate) async fn withdraw(
    core: Arc<Core>,
    record: Arc<Record>,
    deadline: Instant,
    share: Duration,
    shutdown: bool,
) {
    let admission = DeleteAdmission {
        core: &core,
        record: &record,
        shutdown,
        deadline: deadline
            .min(Instant::now() + share.min(millis(record.spec.policy.deregister_timeout_ms))),
    };
    let (until, earlier_write_uncertain) = {
        let gate = lock(&core.gate);
        let Some(until) = admission.current_deadline(&gate) else {
            return;
        };
        // 已提交且未确认的旧删除仍可能完成，停机不能发起第二次删除。
        if !matches!(*lock(&record.deletion), DeleteState::Idle) {
            finish_withdrawal(&record);
            return;
        }
        let mut status = lock(&record.status);
        if !record.attempted.load(Ordering::Acquire) {
            status.state = RegistrationState::Removed;
            status.valid_until = None;
            return;
        }
        if status.state == RegistrationState::Removed {
            return;
        }
        status.valid_until = None;
        // 摘流队列取得并发名额后核对当前期限，超期项直接保留残留，不进入 provider。
        if Instant::now() >= until {
            status.state = RegistrationState::Residual;
            status.error = Some(timeout());
            return;
        }
        status.state = RegistrationState::Withdrawing;
        let uncertain = record.uncertain.load(Ordering::Acquire)
            || record.unsettled_renewal.load(Ordering::Acquire);
        (until, uncertain)
    };
    let result = {
        let request = async {
            record
                .connection
                .provider
                .deregister_admitted(&record.spec.plan, &admission)
                .await
        };
        tokio::pin!(request);
        bounded_operation(
            until,
            poll_fn(|context| {
                // 等待期间也可能缩短期限；只在锁内检查，provider 轮询必须在锁外运行。
                let check = admission.check(&lock(&core.gate));
                if let Err(error) = check {
                    return Poll::Ready(Err(error));
                }
                request.as_mut().poll(context)
            }),
        )
        .await
    };
    let gate = lock(&core.gate);
    let Some(deadline) = admission.current_deadline(&gate) else {
        return;
    };
    let mut deletion = lock(&record.deletion);
    let mut status = lock(&record.status);
    // 回复在有效期限内写回才可证明已删除，过期后保留原目标的清理责任。
    let result = if Instant::now() >= deadline {
        Err(timeout())
    } else {
        result
    };
    // 只有交给传输的删除才可能迟到；提交前归属读取失败仍允许停机重新核对归属。
    if result.is_err() && matches!(*deletion, DeleteState::Submitted) {
        *deletion = DeleteState::Unknown;
    } else if result.is_ok() {
        *deletion = DeleteState::Idle;
    }
    status.valid_until = None;
    match result {
        Ok(()) if !earlier_write_uncertain => {
            status.state = RegistrationState::Removed;
            status.error = None;
            record.attempted.store(false, Ordering::Release);
        }
        Ok(()) => {
            status.state = RegistrationState::Residual;
            status.error = Some(DiscoveryError::new(
                ErrorCode::OutcomeUnknown,
                "an earlier write may still complete after cleanup",
            ));
        }
        Err(error) => {
            status.state = RegistrationState::Residual;
            status.error = Some(error);
        }
    }
}

/// 业务作用：摘流终止后保留不能证明已删除的外部记录。
///
/// 参数说明：
/// - `record`：的写入和摘流任务均已结束。
///
/// 返回：未写入的目标为 Removed，其余未完成目标为 Residual。
pub(crate) fn finish_withdrawal(record: &Record) {
    let mut status = lock(&record.status);
    status.valid_until = None;
    if !record.attempted.load(Ordering::Acquire) {
        status.state = RegistrationState::Removed;
    } else if !matches!(
        status.state,
        RegistrationState::Removed | RegistrationState::Residual
    ) {
        status.state = RegistrationState::Residual;
        status.error = Some(DiscoveryError::new(
            ErrorCode::OutcomeUnknown,
            "registration cleanup did not complete",
        ));
    }
}
