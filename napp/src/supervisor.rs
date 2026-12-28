use std::{
    collections::{HashMap, HashSet},
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex, Weak},
    task::{Context, Poll},
    time::Duration,
};

use tokio::{
    sync::{mpsc, oneshot},
    task::{Id as TokioTaskId, JoinError, JoinSet},
};
use tokio_util::sync::CancellationToken;

use crate::{
    future::StartupCleanup, ApplicationError, ApplicationPhase, ApplicationResult, ComponentId,
};

/// 受管任务注册通道容量。
///
/// 固定上限为突发注册提供缓冲，同时让发送端在监督器处理不过来时形成背压，避免无界增长。
pub const SUPERVISOR_QUEUE_CAPACITY: usize = 64;

/// 统一交给监督器托管的异步任务。
pub(crate) type ManagedTaskFuture =
    Pin<Box<dyn Future<Output = anyhow::Result<()>> + Send + 'static>>;

/// 任务 future 的共同存活边界；仅监督器与尚未释放的 future 持有强引用。
#[derive(Default)]
struct TaskLifetime {
    /// 最后一个任务存活引用释放后才允许析构的同步清理尾部。
    deferred_cleanup: Mutex<Option<Box<dyn Send>>>,
}

/// 字段顺序保证先释放业务 future，再解除它对后续资源清理的约束。
struct LifetimeBoundTask {
    /// 需要先于依赖存活守卫析构的任务主体。
    future: ManagedTaskFuture,
    /// 保留后续资源清理责任，直到主体及其捕获值释放。
    _lifetime: Arc<TaskLifetime>,
}

impl Future for LifetimeBoundTask {
    type Output = anyhow::Result<()>;

    /// 业务作用：在任务存活守卫内推进业务 future，不把一次 poll 完成等同于所有权已释放。
    ///
    /// 参数说明：
    /// - `context`：`context` 为执行器本次轮询的唤醒上下文。
    ///
    /// 返回：透传业务结果或 Pending；future 析构后才归还存活守卫。
    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        self.future.as_mut().poll(context)
    }
}

/// 业务作用：使已接管任务在完成、未被 poll、取消及展开时都先析构 future，后释放依赖保留权。
///
/// 参数说明：
/// - `future`：监督器将接管的业务任务主体。
/// - `lifetime`：本应用任务组共享的依赖存活边界。
///
/// 返回：保持运行时原有 panic 分类的任务；不执行额外异步清理，也不创建后台清理任务。
fn bind_task_lifetime(future: ManagedTaskFuture, lifetime: Arc<TaskLifetime>) -> ManagedTaskFuture {
    Box::pin(LifetimeBoundTask {
        future,
        _lifetime: lifetime,
    })
}

/// Runner 为受管任务分配的进程内稳定标识。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TaskId(u64);

impl TaskId {
    /// 业务作用：返回任务标识的数值形式，供日志和诊断信息建立关联。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：监督器分配的本地数值，仅用于所属任务组的关联，不证明任务仍在运行。
    pub fn get(self) -> u64 {
        self.0
    }
}

/// 受管任务的业务角色，决定退出事件应如何影响应用生命周期。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TaskKind {
    /// 决定用户启动阶段结果的保留钩子。
    UserHook,
    /// 非预期退出会触发应用失败的任务。
    Critical,
    /// 退出仅记录结果的普通后台任务。
    Background,
}

/// 用户任务组的生命周期状态；Runner 单线程写入并据此分类任务退出。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TaskGroupState {
    /// 按正常运行语义分类任务完成。
    Running,
    /// 取消广播已发出，后续退出按停机语义分类。
    Stopping,
}

/// 一次待确认的任务注册请求。
///
/// 请求只有被 Runner 接收并加入任务集合后才会确认，调用方因此不会把“进入通道”误认为“已经受管”。
pub(crate) struct TaskRegistration {
    /// 当前任务组内用于去重的稳定名称。
    pub(crate) name: Arc<str>,
    /// 控制任务退出如何影响应用的角色。
    pub(crate) kind: TaskKind,
    /// 等待接管的主体，入队不等于已启动。
    pub(crate) future: StartupCleanup<ManagedTaskFuture>,
    /// 向提交方确认实际接管或拒绝的单次通道。
    pub(crate) acknowledged: oneshot::Sender<ApplicationResult<TaskId>>,
}

struct PendingRegistrations {
    open: bool,
    next: u64,
    tasks: HashMap<u64, TaskRegistration>,
}

fn lock_pending(
    state: &Mutex<PendingRegistrations>,
) -> std::sync::MutexGuard<'_, PendingRegistrations> {
    state
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

struct RegistrationTicket {
    queue: Weak<Mutex<PendingRegistrations>>,
    id: u64,
}

impl Drop for RegistrationTicket {
    fn drop(&mut self) {
        if let Some(queue) = self.queue.upgrade() {
            let rejected = lock_pending(&queue).tasks.remove(&self.id);
            drop(rejected);
        }
    }
}

/// 业务侧提交受管任务的轻量句柄。
///
/// 该句柄不持有任务集合，只能通过有界通道请求 Runner 完成注册。
#[derive(Clone)]
pub(crate) struct SupervisorClient {
    /// 有界注册通道，队列满时对提交方施加背压。
    sender: mpsc::Sender<u64>,
    /// 接管方关闭后供发送方提前拒绝的共享标记。
    pending: Weak<Mutex<PendingRegistrations>>,
    /// 由监督器广播、业务任务通过子令牌观察的取消源。
    task_group_token: CancellationToken,
    // Application 可能被延迟清理本身持有；客户端只能持弱引用，避免形成保留环。
    task_lifetime: Weak<TaskLifetime>,
}

impl SupervisorClient {
    #[cfg(feature = "web")]
    pub(crate) fn weak_lifetime(&self) -> Weak<dyn Send + Sync> {
        self.task_lifetime.clone()
    }

    pub(crate) fn hold_lifetime(&self) -> Option<Arc<dyn Send + Sync>> {
        self.task_lifetime
            .upgrade()
            .map(|hold| hold as Arc<dyn Send + Sync>)
    }

    /// 业务作用：注册一个受管任务，并等待 Runner 返回稳定任务标识。
    ///
    /// 参数说明：
    ///
    /// - `name`：应用内唯一的任务名称，用于去重和故障定位。
    /// - `kind`：任务的业务角色，用于决定异常退出策略。
    /// - `future`：由监督器启动、收割和取消的任务主体。
    ///
    /// 返回：成功 ACK 表示已进入监督集合；关闭、拒绝或通道失效时返回错误，已移交主体仍由其所有者释放。
    pub(crate) async fn register(
        &self,
        name: Arc<str>,
        kind: TaskKind,
        future: ManagedTaskFuture,
    ) -> ApplicationResult<TaskId> {
        self.register_factory(name, kind, || future).await
    }

    pub(crate) async fn register_factory<F, Fut>(
        &self,
        name: Arc<str>,
        kind: TaskKind,
        create: F,
    ) -> ApplicationResult<TaskId>
    where
        F: FnOnce() -> Fut + Send,
        Fut: Future<Output = anyhow::Result<()>> + Send + 'static,
    {
        let mut create = StartupCleanup::new(
            create,
            ComponentId::Supervisor,
            ApplicationPhase::UserHook,
            "releasing an uncalled managed task factory",
        );
        let queue = self
            .pending
            .upgrade()
            .ok_or_else(|| supervisor_error("managed task supervisor is unavailable"))?;
        let lifetime = {
            let pending = lock_pending(&queue);
            if !pending.open {
                return Err(supervisor_error("managed task registration is closed"));
            }
            self.task_lifetime
                .upgrade()
                .ok_or_else(|| supervisor_error("managed task supervisor is unavailable"))?
        };
        let future = StartupCleanup::new(
            bind_task_lifetime(Box::pin(create.take()()), lifetime),
            ComponentId::Supervisor,
            ApplicationPhase::UserHook,
            "releasing a managed task before acceptance",
        );
        let permit = self
            .sender
            .reserve()
            .await
            .map_err(|_| supervisor_error("managed task registration is closed"))?;
        let (acknowledged, accepted) = oneshot::channel();
        let mut registration = Some(TaskRegistration {
            name,
            kind,
            future,
            acknowledged,
        });
        let id = {
            let mut pending = lock_pending(&queue);
            if !pending.open {
                return Err(supervisor_error("managed task registration is closed"));
            }
            let id = pending.next;
            pending.next = id
                .checked_add(1)
                .ok_or_else(|| supervisor_error("managed task registration limit reached"))?;
            pending
                .tasks
                .insert(id, registration.take().expect("pending request"));
            id
        };
        let _ticket = RegistrationTicket {
            queue: self.pending.clone(),
            id,
        };
        // Only the sequence number enters the channel. A late permit cannot retain business state.
        drop(queue);
        permit.send(id);
        accepted
            .await
            .map_err(|_| supervisor_error("managed task registration was not acknowledged"))?
    }

    /// 业务作用：为一个新受管任务创建组级取消令牌。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：接收组级停机广播的子令牌，单独取消不影响整组；组已取消时子令牌也处于取消态。
    pub(crate) fn task_token(&self) -> CancellationToken {
        self.task_group_token.child_token()
    }
}

/// 任务主体结束后写回 `JoinSet` 的原始结果。
struct TaskExit {
    /// 任务启动时分配的本地身份。
    id: TaskId,
    /// 主体正常结束时的业务结果，不含 panic 或运行时取消。
    result: anyhow::Result<()>,
}

/// 与运行时任务标识关联的业务元数据。
///
/// 元数据与执行结果分离保存，使 panic 或取消时仍能恢复业务名称和任务角色。
#[derive(Clone)]
struct TaskMeta {
    /// 可与成功结果或异常退出关联的本地身份。
    id: TaskId,
    /// 退出后需要解除占用的任务名。
    name: Arc<str>,
    /// 任务结束时使用的生命周期分类。
    kind: TaskKind,
    /// 强制退场时向对应运行时任务发出取消请求的句柄。
    abort_handle: tokio::task::AbortHandle,
}

/// 监督器归一化后的任务退出结果。
pub(crate) enum TaskOutcome {
    /// 主体正常返回成功。
    Completed,
    /// 主体正常返回业务错误。
    Failed(anyhow::Error),
    /// 运行时报告非取消的异常退出。
    Panicked,
    /// 运行时确认任务被取消。
    Cancelled,
}

/// 一次已完成任务及其业务上下文。
pub(crate) struct TaskCompletion {
    /// 已结束任务的本地身份。
    pub(crate) id: TaskId,
    /// 已解除占用的任务名称。
    pub(crate) name: Arc<str>,
    /// 决定 Runner 后续处理的业务角色。
    pub(crate) kind: TaskKind,
    /// 归一后的完成、失败或取消结果。
    pub(crate) outcome: TaskOutcome,
}

/// Runner 等待监督器时可能收到的事件。
pub(crate) enum SupervisorEvent {
    /// 已处理一次注册请求，是否成功以其 ACK 为准。
    RegistrationAccepted,
    /// 注册通道关闭或收取结果缺少可关联的元数据。
    RegistrationChannelClosed,
    /// 已收取且具有完整业务上下文的完成结果。
    TaskCompleted(TaskCompletion),
}

/// `JoinSet` 只有 Runner 持有；业务侧只持有 bounded sender，并等待接收确认。
pub(crate) struct TaskSupervisor {
    /// Runner 独占的注册请求接收端。
    receiver: mpsc::Receiver<u64>,
    /// 与所有客户端共享的永久登记关闭标记。
    pending: Arc<Mutex<PendingRegistrations>>,
    /// 已启动且等待收取结果的运行时任务集合。
    tasks: JoinSet<TaskExit>,
    /// 在任务 panic 或取消后仍可恢复的业务上下文。
    task_meta: HashMap<TokioTaskId, TaskMeta>,
    /// 尚未收取的任务名称占用集合。
    task_names: HashSet<Arc<str>>,
    /// 本地任务标识分配游标，达到整数上界后饱和。
    next_id: u64,
    /// Runner 用于解释任务退出原因的组状态。
    task_group_state: TaskGroupState,
    /// 统一停机取消源，不等同于任务释放证明。
    task_group_token: CancellationToken,
    // 放在任务集合与接收队列之后；监督器离开时，最后一个业务 future 接续持有清理尾部。
    task_lifetime: Arc<TaskLifetime>,
    /// 组件与 initializer 共用单次放行信号；登记成功不代表可以执行终端副作用。
    activation: CancellationToken,
}

impl TaskSupervisor {
    /// 业务作用：创建业务侧注册句柄与 Runner 独占的监督器。
    ///
    /// 参数说明：无。
    ///
    /// 返回：共享注册开关和取消源的两端；只有监督器与受管 future 持有任务存活强引用。
    pub(crate) fn channel() -> (SupervisorClient, Self) {
        let (sender, receiver) = mpsc::channel(SUPERVISOR_QUEUE_CAPACITY);
        let pending = Arc::new(Mutex::new(PendingRegistrations {
            open: true,
            next: 0,
            tasks: HashMap::new(),
        }));
        let task_group_token = CancellationToken::new();
        let task_lifetime = Arc::new(TaskLifetime::default());
        (
            SupervisorClient {
                sender,
                pending: Arc::downgrade(&pending),
                task_group_token: task_group_token.clone(),
                task_lifetime: Arc::downgrade(&task_lifetime),
            },
            Self {
                receiver,
                pending,
                tasks: JoinSet::new(),
                task_meta: HashMap::new(),
                task_names: HashSet::new(),
                next_id: 1,
                task_group_state: TaskGroupState::Running,
                task_group_token,
                task_lifetime,
                activation: CancellationToken::new(),
            },
        )
    }

    /// 业务作用：等待下一次注册或任务退出事件。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：处理注册请求后返回 RegistrationAccepted，是否接管由请求 ACK 决定；任务结束时归一为完成事件，通道关闭或缺少完成元数据时返回 RegistrationChannelClosed。
    pub(crate) async fn next_event(&mut self) -> SupervisorEvent {
        if self.tasks.is_empty() {
            return match self.receiver.recv().await {
                Some(registration) => {
                    self.accept(registration);
                    SupervisorEvent::RegistrationAccepted
                }
                None => SupervisorEvent::RegistrationChannelClosed,
            };
        }

        /// 同一次公平等待中先到达的内部事件。
        enum Next {
            /// 接收端取得请求或观察到通道关闭。
            Registration(Option<u64>),
            /// 任务集合产生完成结果或已经清空。
            Joined(Option<Result<(TokioTaskId, TaskExit), JoinError>>),
        }
        let next = {
            let receiver = &mut self.receiver;
            let tasks = &mut self.tasks;
            tokio::select! {
                registration = receiver.recv() => Next::Registration(registration),
                joined = tasks.join_next_with_id() => Next::Joined(joined),
            }
        };
        match next {
            Next::Registration(Some(registration)) => {
                self.accept(registration);
                SupervisorEvent::RegistrationAccepted
            }
            Next::Registration(None) => SupervisorEvent::RegistrationChannelClosed,
            Next::Joined(Some(joined)) => match self.complete_joined(joined) {
                Some(completion) => SupervisorEvent::TaskCompleted(completion),
                None => SupervisorEvent::RegistrationChannelClosed,
            },
            Next::Joined(None) => SupervisorEvent::RegistrationChannelClosed,
        }
    }

    /// 业务作用：把用户启动钩子直接纳入监督器，并返回其稳定标识。
    ///
    /// 启动钩子使用保留名称且不走注册通道，保证它在业务注册开放前就已受管。
    ///
    /// 参数说明：
    /// - `future`：用户启动钩子的异步主体。
    ///
    /// 返回：已加入监督集合的任务标识；任务捕获值释放前保留后续资源所有权。
    pub(crate) fn spawn_user_hook(&mut self, future: ManagedTaskFuture) -> TaskId {
        let name: Arc<str> = Arc::from("user-hook");
        let inserted = self.task_names.insert(name.clone());
        debug_assert!(inserted, "the reserved user-hook task must be unique");
        let future = bind_task_lifetime(future, self.task_lifetime.clone());
        self.spawn_task(name, TaskKind::UserHook, future)
    }

    /// 业务作用：在资源清理责任已压栈后登记框架关键任务，主体等待统一启动放行。
    ///
    /// 该入口由 Runner 单线程调用，不经过已经关闭的业务注册通道；任务一旦加入就会参与同一退出分类和强制收割。
    ///
    /// 参数说明：
    /// - `name`：组件关键任务在应用内唯一的稳定名称。
    /// - `future`：拥有终端运行资源并在停止通知后结束的任务主体。
    ///
    /// 返回：名称有效且唯一时接管所有权并返回标识；实际主体等待统一放行，否则拒绝且不启动任务。
    pub(crate) fn spawn_component_critical(
        &mut self,
        name: &'static str,
        future: ManagedTaskFuture,
    ) -> ApplicationResult<TaskId> {
        // 验证也可能拒绝接管；先保护释放责任，重名或部分移交失败仍允许 Runner 执行回滚。
        let future = StartupCleanup::new(
            future,
            ComponentId::Supervisor,
            ApplicationPhase::Ready,
            "releasing unaccepted startup task",
        );

        let name: Arc<str> = Arc::from(name);
        if name.trim().is_empty() {
            return Err(ready_task_error("component task name cannot be empty"));
        }
        if !self.task_names.insert(name.clone()) {
            return Err(ready_task_error(format!(
                "managed task `{name}` is already registered"
            )));
        }
        let future = self.guard_activation(future);
        let future = bind_task_lifetime(future, self.task_lifetime.clone());
        Ok(self.spawn_task(name, TaskKind::Critical, future))
    }

    /// 业务作用：在组件 Ready 完成后接管 initializer 暂存任务，主体等待统一启动许可。
    ///
    /// 参数说明：
    /// - `name`：已限定为 `initializer/{initializer}/{task}` 的全局稳定名称。
    /// - `kind`：后台或关键任务的运行期退出分类。
    /// - `future`：全部组件 Ready 装配完成后构造、尚未 poll 的任务主体。
    ///
    /// 返回：名称唯一时接管所有权并返回真实 `TaskId`，实际主体等待统一放行；重名或非法类型返回错误。
    pub(crate) fn spawn_initializer_task(
        &mut self,
        name: Arc<str>,
        kind: TaskKind,
        future: ManagedTaskFuture,
    ) -> ApplicationResult<TaskId> {
        // 验证也可能拒绝接管；先保护释放责任，重名或部分移交失败仍允许 Runner 执行回滚。
        let future = StartupCleanup::new(
            future,
            ComponentId::Supervisor,
            ApplicationPhase::Ready,
            "releasing unaccepted startup task",
        );

        if kind == TaskKind::UserHook {
            return Err(ready_task_error(
                "initializer task cannot use the reserved user-hook kind",
            ));
        }
        if !self.task_names.insert(name.clone()) {
            return Err(ready_task_error(format!(
                "managed task `{name}` is already registered"
            )));
        }
        let future = self.guard_activation(future);
        let future = bind_task_lifetime(future, self.task_lifetime.clone());
        Ok(self.spawn_task(name, kind, future))
    }

    /// 业务作用：把终端主体隔离在组件与 initializer 共用的启动屏障后，避免逐项登记造成部分执行。
    ///
    /// 参数说明：
    /// - `future`：`future` 为已经构造但尚未 poll 的终端主体。
    ///
    /// 返回：等待统一放行的受管任务；组级取消或 owner 消失时释放主体而不执行它。
    fn guard_activation(&self, mut future: StartupCleanup<ManagedTaskFuture>) -> ManagedTaskFuture {
        let activation = self.activation.clone();
        let stop = self.task_group_token.clone();
        Box::pin(async move {
            let result = async {
                // 停机优先于放行；失败清理释放尚未执行的主体与捕获资源。
                tokio::select! {
                    biased;
                    _ = stop.cancelled() => return Ok(()),
                    _ = activation.cancelled() => {},
                }
                future.value_mut().await
            }
            .await;
            match (result, future.release()) {
                (Ok(()), Some(error)) => Err(anyhow::Error::from(error)),
                (result, release) => {
                    if let Some(error) = release {
                        crate::report::report_shutdown(&error);
                    }
                    result
                }
            }
        })
    }

    /// 业务作用：Batch 完成启动门禁后一次发布受管任务许可，不按任务逐个开放副作用。
    ///
    /// 参数说明：无。
    ///
    /// 返回：唤醒全部等待任务；Service 的同一许可由 Ready 状态转换发布。
    pub(crate) fn release_startup_tasks(&self) {
        self.activation.cancel();
    }

    /// 业务作用：使领域准入与受管任务共用同一次启动许可。
    ///
    /// 参数说明：无。
    ///
    /// 返回：由宿主独占发布权的一次性信号，领域 owner 只能等待。
    pub(crate) fn activation_token(&self) -> CancellationToken {
        self.activation.clone()
    }

    /// 业务作用：接受并确认一个注册请求，或把拒绝原因回传给调用方。
    ///
    /// 参数说明：
    ///
    /// - `registration`：包含名称、角色、任务主体和确认通道的注册请求。
    ///
    /// 返回：入口开放、确认接收方存在且名称唯一时先启动并登记任务再确认；拒绝时释放请求主体，确认发送失败不撤销已接管任务。
    fn accept(&mut self, id: u64) {
        let registration = lock_pending(&self.pending).tasks.remove(&id);
        let Some(mut registration) = registration else {
            return;
        };
        // 等待方已离开时不再启动尚未接管的主体；通过此检查后仍可能发生接收侧取消。
        if registration.acknowledged.is_closed() {
            return;
        }
        if !self.task_names.insert(registration.name.clone()) {
            let _ = registration.acknowledged.send(Err(supervisor_error(format!(
                "managed task `{}` is already registered",
                registration.name
            ))));
            return;
        }

        // 先加入任务集合再确认，这是“注册成功”的线性化点；确认返回后任务必然可被清理路径收割。
        let id = self.spawn_task(
            registration.name,
            registration.kind,
            registration.future.take(),
        );
        let _ = registration.acknowledged.send(Ok(id));
    }

    /// 业务作用：把任务加入运行时集合，并建立运行时标识到业务元数据的映射。
    ///
    /// 参数说明：
    ///
    /// - `name`：应用内唯一的任务名称。
    /// - `kind`：任务的业务角色。
    /// - `future`：需要被启动和收割的任务主体。
    ///
    /// 返回：启动任务、登记运行时标识与元数据后返回本地标识；名称占用与启动许可须由调用方预先处理，不等待主体完成。
    fn spawn_task(&mut self, name: Arc<str>, kind: TaskKind, future: ManagedTaskFuture) -> TaskId {
        let id = TaskId(self.next_id);
        self.next_id = self.next_id.saturating_add(1);
        let abort_handle = self.tasks.spawn(async move {
            TaskExit {
                id,
                result: future.await,
            }
        });
        let meta = TaskMeta {
            id,
            name,
            kind,
            abort_handle: abort_handle.clone(),
        };
        self.task_meta.insert(abort_handle.id(), meta);
        id
    }

    /// 业务作用：等待并归一化下一项任务完成结果。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：收取任务结果并释放其元数据及名称占用后返回完成事件；集合为空或缺少对应元数据时返回 None，不处理待注册请求。
    pub(crate) async fn join_next(&mut self) -> Option<TaskCompletion> {
        let joined = self.tasks.join_next_with_id().await?;
        self.complete_joined(joined)
    }

    /// 业务作用：将运行时完成结果还原为带业务上下文的任务完成事件。
    ///
    /// 参数说明：
    ///
    /// - `joined`：`JoinSet` 返回的成功、失败、取消或 panic 结果。
    ///
    /// 返回：找到元数据时移除映射和名称占用，返回保留业务身份的完成事件；缺少映射时返回 None，不虚构任务身份。
    fn complete_joined(
        &mut self,
        joined: Result<(TokioTaskId, TaskExit), JoinError>,
    ) -> Option<TaskCompletion> {
        match joined {
            Ok((tokio_id, exit)) => {
                let meta = self.task_meta.remove(&tokio_id)?;
                debug_assert_eq!(meta.id, exit.id);
                self.task_names.remove(&meta.name);
                Some(TaskCompletion {
                    id: exit.id,
                    name: meta.name,
                    kind: meta.kind,
                    outcome: match exit.result {
                        Ok(()) => TaskOutcome::Completed,
                        Err(error) => TaskOutcome::Failed(error),
                    },
                })
            }
            Err(error) => {
                let meta = self.task_meta.remove(&error.id())?;
                self.task_names.remove(&meta.name);
                Some(TaskCompletion {
                    id: meta.id,
                    name: meta.name,
                    kind: meta.kind,
                    outcome: if error.is_cancelled() {
                        TaskOutcome::Cancelled
                    } else {
                        TaskOutcome::Panicked
                    },
                })
            }
        }
    }

    /// 业务作用：判断监督器中是否仍有尚未收割的任务。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：JoinSet 非空时为 true，包含已完成但尚未收取的任务；不计注册队列中的主体，不能替代存活守卫检查。
    pub(crate) fn has_tasks(&self) -> bool {
        !self.tasks.is_empty()
    }

    /// 业务作用：判断是否仍有已接管 future 持有业务捕获值，而非仅判断 JoinSet 是否已收割。
    ///
    /// 参数说明：无。
    ///
    /// 返回：存在尚未释放的任务或入队请求时为 true；登记关闭后为 false 即可同步释放依赖。
    pub(crate) fn has_live_futures(&self) -> bool {
        Arc::strong_count(&self.task_lifetime) > 1
    }

    /// 业务作用：直接退场时同步关闭登记、广播取消并请求终止任务，不等待异步主体。
    ///
    /// 参数说明：无。
    ///
    /// 返回：无返回值；关闭通道后晚到请求被拒绝，abort 只发出请求，不证明 future 已析构。
    pub(crate) fn cancel_for_drop(&mut self) {
        self.close_registration();
        self.begin_stopping();
        self.tasks.abort_all();
    }

    /// 业务作用：把任务门之后的同步清理所有权保留到最后一个已接管 future 释放。
    ///
    /// 参数说明：
    /// - `cleanup`：`cleanup` 为不执行异步业务主体的清理尾部。
    ///
    /// 返回：无返回值；不创建清理任务、不等待 join，监督器及任务的最后一个强引用释放时执行析构。
    pub(crate) fn retain_until_tasks_release(&mut self, cleanup: impl Send + 'static) {
        // 登记已关闭且尾部只移交一次；Application 客户端只持弱引用，尾部不会自我保留。
        let mut deferred = self
            .task_lifetime
            .deferred_cleanup
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        debug_assert!(deferred.is_none());
        *deferred = Some(Box::new(cleanup));
    }

    /// 业务作用：将用户任务组切换为停机态并广播取消。
    ///
    /// 状态写入先于令牌取消，这是任务退出分类的线性化点：Runner 在该点之后收割到的退出均属于预期停机。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：首次调用先发布 Stopping 再广播取消，并请求中止 UserHook；重复调用不再动作，不关闭登记也不等待任务退出。
    pub(crate) fn begin_stopping(&mut self) {
        if self.task_group_state == TaskGroupState::Running {
            // 必须先切换退出分类再唤醒任务，后续收取的取消结果才能归入预期停机。
            self.task_group_state = TaskGroupState::Stopping;
            self.task_group_token.cancel();
            // UserHook 没有业务任务令牌；启动中断时必须显式 abort，避免它占满整个清理预算。
            for task in self.task_meta.values() {
                if task.kind == TaskKind::UserHook {
                    task.abort_handle.abort();
                }
            }
        }
    }

    /// 业务作用：返回用户任务组当前的退出分类状态。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：当前 Running 或 Stopping 标记；Stopping 表示已广播停机，不表示任务已经排干。
    pub(crate) fn task_group_state(&self) -> TaskGroupState {
        self.task_group_state
    }

    /// 业务作用：为 Runner 直接激活的 initializer 任务创建组级子取消令牌。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：只接收统一停机广播、不能反向取消整组的子令牌。
    pub(crate) fn task_token(&self) -> CancellationToken {
        self.task_group_token.child_token()
    }

    /// Close admissions and reject all registered requests without waiting on channel permits.
    pub(crate) fn close_registration(&mut self) {
        let rejected = {
            let mut pending = lock_pending(&self.pending);
            pending.open = false;
            std::mem::take(&mut pending.tasks)
        };
        self.receiver.close();
        while self.receiver.try_recv().is_ok() {}
        for (_, registration) in rejected {
            let _ = registration
                .acknowledged
                .send(Err(supervisor_error("managed task registration is closed")));
        }
    }

    /// 业务作用：强制终止剩余任务，并在给定剩余预算内收割运行时结果。
    ///
    /// 返回 `true` 表示 `JoinSet` 已清空；返回 `false` 表示仍有不合作任务，调用方应记录未优雅
    /// 收割并继续退场。不能在全局 deadline 之后无界等待，因为任务取消只能在 future 再次让出时生效。
    ///
    /// 参数说明：
    ///
    /// - `budget`：当前全局停机截止时间尚余的时长。
    ///
    /// 返回：取消请求发出后集合已空，或预算内完成收取且集合为空时为 true；否则为 false，不覆盖注册队列及外部句柄的存活判断。
    pub(crate) async fn abort_and_drain(&mut self, budget: Duration) -> bool {
        // abort 只请求任务取消；必须在剩余预算内继续收取，不能把请求发出当成任务释放。
        self.tasks.abort_all();
        if self.tasks.is_empty() {
            return true;
        }
        let drained = tokio::time::timeout(budget, async {
            // abort 只请求取消；收回 JoinHandle 才能确认任务持有的资源已释放。
            while self.join_next().await.is_some() {}
        })
        .await
        .is_ok();
        drained && self.tasks.is_empty()
    }
}

/// 业务作用：构造任务监督阶段的统一应用错误。
///
/// 参数说明：
///
/// - `message`：不含敏感数据的稳定诊断信息。
///
/// 返回：归属 Supervisor、阶段为 UserHook 的应用错误；不附加任务主体或底层配置。
fn supervisor_error(message: impl Into<String>) -> ApplicationError {
    ApplicationError::new(ComponentId::Supervisor, ApplicationPhase::UserHook, message)
}

fn ready_task_error(message: impl Into<String>) -> ApplicationError {
    ApplicationError::new(ComponentId::Supervisor, ApplicationPhase::Ready, message)
}
