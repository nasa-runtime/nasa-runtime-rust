use std::sync::atomic::{AtomicU8, Ordering};

use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

use crate::{ApplicationError, ApplicationPhase, ApplicationResult, ComponentId};

/// 供健康检查和外部观察者读取的公开应用生命周期状态。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum ApplicationState {
    /// 应用正在构造配置、资源和组件。
    Starting = 0,
    /// 应用已完成探针并可接收业务流量。
    Ready = 1,
    /// 应用正在摘流和释放资源。
    Stopping = 2,
    /// 应用已经完成清理。
    Stopped = 3,
    /// 启动或运行阶段发生不可恢复失败。
    Failed = 4,
}

impl ApplicationState {
    /// 业务作用：把原子存储值保守映射为公开状态。
    ///
    /// 参数说明：
    ///
    /// - `value`：StateCell 中读取的原始整数；未知值按 Failed 处理。
    ///
    /// 返回：已知编码对应的状态；其它编码统一返回 Failed，避免误报可用。
    fn from_u8(value: u8) -> Self {
        match value {
            0 => Self::Starting,
            1 => Self::Ready,
            2 => Self::Stopping,
            3 => Self::Stopped,
            _ => Self::Failed,
        }
    }
}

/// preflight 已固定的进程生命周期模式。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ApplicationMode {
    /// 持续运行并等待停机信号的服务进程。
    Service,
    /// 完成有限任务后主动退出的批处理进程。
    Batch,
}

/// 使用原子值发布公开生命周期状态的共享单元。
pub(crate) struct StateCell {
    /// Runner 提交的原始状态，公开 Ready 还受 activation 约束。
    value: AtomicU8,
    /// 发现启动提交与公开生命周期变更共用的短临界区。
    #[cfg(feature = "discovery-runtime")]
    discovery_gate: std::sync::Mutex<()>,
    /// 仅保留最新状态的通知通道，不是完整状态迁移日志。
    changes: watch::Sender<ApplicationState>,
    /// Ready 提交后开放的单次执行许可，停机拒绝由其它生命周期门禁承担。
    activation: CancellationToken,
}

impl StateCell {
    /// 业务作用：创建初始为 Starting 的状态单元，并建立不会丢失最新状态的进程内通知通道。
    ///
    /// 参数说明：
    /// - `activation`：`activation` 为领域准入与受管任务共用的启动许可。
    ///
    /// 返回：状态只允许由 Runner 推进、观察者只能订阅的共享单元。
    pub(crate) fn new(activation: CancellationToken) -> Self {
        let (changes, _receiver) = watch::channel(ApplicationState::Starting);
        Self {
            value: AtomicU8::new(ApplicationState::Starting as u8),
            #[cfg(feature = "discovery-runtime")]
            discovery_gate: std::sync::Mutex::new(()),
            changes,
            activation,
        }
    }

    /// 业务作用：以 Acquire 语义读取生命周期，只在启动许可生效后对外呈现 Ready。
    ///
    /// 参数说明：无。
    ///
    /// 返回：当前公开状态；Ready 已写入但许可尚未发布的短暂区间仍返回 Starting。
    pub(crate) fn load(&self) -> ApplicationState {
        let state = ApplicationState::from_u8(self.value.load(Ordering::Acquire));
        // 公开 Ready 必须同时具备执行许可，观察者不能先看到状态再遭遇未激活拒绝。
        if state == ApplicationState::Ready && !self.activation.is_cancelled() {
            ApplicationState::Starting
        } else {
            state
        }
    }

    /// 业务作用：按调用方的前置状态提交生命周期变化，成功后发布 Ready 许可及状态通知。
    ///
    /// 参数说明：
    /// - `expected`：调用方要求的唯一前置状态。
    /// - `next`：调用方按生命周期规则选定的新状态；本方法不另校验状态转换图。
    ///
    /// 返回：CAS 成功并发布通知后完成；前置状态不匹配时不写状态、不开放许可，返回生命周期错误。
    pub(crate) fn transition(
        &self,
        expected: ApplicationState,
        next: ApplicationState,
    ) -> ApplicationResult<()> {
        #[cfg(feature = "discovery-runtime")]
        let discovery_gate = self
            .discovery_gate
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.value
            .compare_exchange(
                expected as u8,
                next as u8,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .map_err(|actual| {
                ApplicationError::new(
                    ComponentId::Application,
                    ApplicationPhase::Running,
                    format!(
                        "invalid state transition: expected {expected:?}, actual {:?}, next {next:?}",
                        ApplicationState::from_u8(actual)
                    ),
                )
            })?;
        // 生命周期已提交，释放资格锁后再开放单向启动许可并通知观察者。
        #[cfg(feature = "discovery-runtime")]
        drop(discovery_gate);
        if next == ApplicationState::Ready {
            self.activation.cancel();
        }
        self.changes.send_replace(next);
        Ok(())
    }

    /// 业务作用：只在应用处于 Ready 的保护范围内提交发现启动结果。
    ///
    /// 参数说明：
    /// - `confirm`：同步复验其它宿主资格并提交的动作。
    ///
    /// 返回：Ready 时执行动作；其它状态直接拒绝，停机转换与动作串行。
    #[cfg(feature = "discovery-runtime")]
    pub(crate) fn with_discovery_ready(&self, confirm: impl FnOnce()) {
        let _gate = self
            .discovery_gate
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if self.load() == ApplicationState::Ready {
            confirm();
        }
    }

    /// 业务作用：订阅应用状态转换，供受管任务等待 Ready 或立即响应停机，而不是按固定周期猜测。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：初值等于调用时最新状态的接收端，后续转换以 watch 代际通知。
    pub(crate) fn subscribe(&self) -> watch::Receiver<ApplicationState> {
        self.changes.subscribe()
    }

    /// 业务作用：向领域准备阶段提供与 Ready 发布相同的执行许可。
    ///
    /// 参数说明：无。
    ///
    /// 返回：只由宿主状态转换开放的信号。
    #[cfg(feature = "ws-client")]
    pub(crate) fn activation_token(&self) -> CancellationToken {
        self.activation.clone()
    }
}

/// Runner 首次提交的终止意图，后到事件只能进入次要报告。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub(crate) enum TerminalIntent {
    /// 尚无终止事件成功提交。
    Undecided = 0,
    /// 有限任务正常完成。
    BatchCompleted = 1,
    /// 服务收到正常停止请求。
    ServiceStop = 2,
    /// 有限任务未完成便收到停止请求。
    BatchInterrupted = 3,
    /// 启动或运行失败触发终止。
    Failure = 4,
}

/// 保存 first-trigger-wins 终止意图的原子单元。
pub(crate) struct TerminalCell {
    /// 首次成功提交的终止意图编码，后续事件不覆盖。
    value: AtomicU8,
}

impl TerminalCell {
    /// 业务作用：创建尚未提交终止意图的单元。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：初值为 Undecided 的原子单元，供首次终止事件竞争提交。
    pub(crate) fn new() -> Self {
        Self {
            value: AtomicU8::new(TerminalIntent::Undecided as u8),
        }
    }

    /// 业务作用：尝试提交首次终止意图；返回 false 表示已有事件获胜。
    ///
    /// 参数说明：
    ///
    /// - `intent`：Runner 已分类的非 Undecided 意图。
    ///
    /// 返回：尚未决定且本次成功提交时为 true；已有意图时为 false，原意图不变。
    pub(crate) fn try_set(&self, intent: TerminalIntent) -> bool {
        debug_assert_ne!(intent, TerminalIntent::Undecided);
        // 首个终止事件决定主要退出原因；后续清理或信号不能覆盖已提交的意图。
        self.value
            .compare_exchange(
                TerminalIntent::Undecided as u8,
                intent as u8,
                Ordering::Release,
                Ordering::Relaxed,
            )
            .is_ok()
    }

    /// 业务作用：以 Acquire 语义读取已经提交的终止意图。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：当前已提交的意图；初值及未知编码映射为 Undecided，不据此推断清理完成。
    pub(crate) fn load(&self) -> TerminalIntent {
        match self.value.load(Ordering::Acquire) {
            1 => TerminalIntent::BatchCompleted,
            2 => TerminalIntent::ServiceStop,
            3 => TerminalIntent::BatchInterrupted,
            4 => TerminalIntent::Failure,
            _ => TerminalIntent::Undecided,
        }
    }
}
