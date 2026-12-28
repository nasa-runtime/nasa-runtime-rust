//! Web 连接驱动与 Hyper 协议任务的准入、取消和依赖保留。

use std::{
    collections::BTreeMap,
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex, Weak},
    task::{Context, Poll},
    time::{Duration, Instant},
};

use tokio::task::{AbortHandle, JoinSet};
use tokio_util::sync::CancellationToken;

#[derive(Default)]
struct State {
    next: u64,
    deadline: Option<Instant>,
    sealed: bool,
    forced: bool,
    tasks: BTreeMap<u64, Option<AbortHandle>>,
}

pub(crate) struct WebTasks {
    state: Mutex<State>,
    lifetime: Weak<dyn Send + Sync>,
    pub(super) stop: CancellationToken,
    pub(super) drained: CancellationToken,
}

impl WebTasks {
    pub(crate) fn new(lifetime: Weak<dyn Send + Sync>) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(State::default()),
            lifetime,
            stop: CancellationToken::new(),
            drained: CancellationToken::new(),
        })
    }

    pub(super) fn begin_drain(&self, deadline: Instant, budget: Option<Duration>) {
        let local_limit = budget.and_then(|budget| Instant::now().checked_add(budget));
        let deadline = local_limit.map_or(deadline, |limit| deadline.min(limit));
        let drained = {
            let mut state = self.state.lock().expect("web task registry");
            state.deadline = Some(
                state
                    .deadline
                    .map_or(deadline, |current| current.min(deadline)),
            );
            state.sealed |= state.tasks.is_empty();
            state.sealed && state.tasks.is_empty()
        };
        self.stop.cancel();
        if drained {
            self.drained.cancel();
        }
    }

    pub(super) fn deadline(&self) -> Instant {
        self.state
            .lock()
            .expect("web task registry")
            .deadline
            .unwrap_or_else(Instant::now)
    }

    /// 业务作用：强制关闭 Web 排空，封住接流许可并取消本轮仍受管的连接和协议任务。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：已登记的任务收到取消请求；仅任务表实际清空时发出排空完成信号。
    pub(crate) fn force_stop(&self) {
        // 先封存任务表，避免取消期间仍有新任务通过准入。
        let (handles, drained) = {
            let mut state = self.state.lock().expect("web task registry");
            state.forced = true;
            state.sealed = true;
            let handles = state
                .tasks
                .values_mut()
                .filter_map(Option::take)
                .collect::<Vec<_>>();
            (handles, state.tasks.is_empty())
        };
        self.stop.cancel();
        for handle in handles {
            handle.abort();
        }
        if drained {
            self.drained.cancel();
        }
    }

    /// 业务作用：在监听器接收连接后派发受宿主排空约束的连接驱动。
    ///
    /// 参数说明：
    /// - `set`：监听器用于收割驱动的任务集合。
    /// - `future`：新连接的协议驱动，交出后由本次凭证保护。
    ///
    /// 返回：无返回值；取得准入才派发，封口后同步释放未派发的驱动。
    pub(super) fn spawn_connection<F>(self: &Arc<Self>, set: &mut JoinSet<()>, future: F)
    where
        F: Future<Output = ()> + Send + 'static,
    {
        // 先占用任务槽和依赖凭证，再派发驱动，避免封口时遗漏尚未取得取消句柄的任务。
        if let Some(permit) = self.admit(false) {
            let id = permit.id;
            let handle = set.spawn(Held {
                inner: Box::pin(future),
                _permit: permit,
            });
            self.record_handle(id, handle);
        }
    }

    /// 业务作用：在任务目录中保留唯一登记槽，绑定应用依赖的存活凭证。
    ///
    /// 参数说明：
    /// - `protocol`：已有连接派生的协议任务为 true，允许正常排空时继续完成已受理连接。
    ///
    /// 返回：开放且依赖仍有效时获得凭证；封口、新连接遇到排空或凭证不可用时拒绝。
    fn admit(self: &Arc<Self>, protocol: bool) -> Option<Permit> {
        let mut state = self.state.lock().expect("web task registry");
        // 排空先拒绝新连接，已接纳连接的协议任务在最终封口前仍可登记。
        if state.sealed || (!protocol && state.deadline.is_some()) {
            return None;
        }
        let id = state.next;
        let next = id.checked_add(1)?;
        let hold = self.lifetime.upgrade()?;
        state.next = next;
        state.tasks.insert(id, None);
        Some(Permit {
            id,
            tasks: Arc::downgrade(self),
            hold: Some(hold),
        })
    }

    /// 业务作用：把派发后的取消句柄回填到仍存活的任务槽，并处理并发强停或任务提前退出。
    ///
    /// 参数说明：
    /// - `id`：派发前取得的唯一任务编号。
    /// - `handle`：可取消本次派发的任务句柄。
    ///
    /// 返回：无返回值；强停后立即取消，任务已退出时丢弃句柄，原槽仍在时才回填。
    fn record_handle(&self, id: u64, handle: AbortHandle) {
        let mut state = self.state.lock().expect("web task registry");
        // 强停可能早于句柄生成，必须在锁外补发取消；已归还的编号不得重新入表。
        if state.forced {
            drop(state);
            handle.abort();
        } else if let Some(entry) = state.tasks.get_mut(&id) {
            *entry = Some(handle);
        }
    }
}

struct Permit {
    id: u64,
    tasks: Weak<WebTasks>,
    hold: Option<Arc<dyn Send + Sync>>,
}

impl Drop for Permit {
    fn drop(&mut self) {
        let result = self.tasks.upgrade().map(|tasks| {
            let mut state = tasks.state.lock().expect("web task registry");
            let handle = state.tasks.remove(&self.id);
            let drained = (state.deadline.is_some() || state.forced) && state.tasks.is_empty();
            state.sealed |= drained;
            drop(state);
            (tasks, handle, drained)
        });
        drop(self.hold.take());
        if let Some((tasks, handle, drained)) = result {
            drop(handle);
            if drained {
                tasks.drained.cancel();
            }
        }
    }
}

struct Held<F> {
    inner: Pin<Box<F>>,
    _permit: Permit,
}

impl<F: Future> Future for Held<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        self.get_mut().inner.as_mut().poll(context)
    }
}

#[derive(Clone)]
pub(super) struct Executor(pub(super) Weak<WebTasks>);

impl<F> hyper::rt::Executor<F> for Executor
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    /// 业务作用：派发已有连接的 Hyper 协议任务，为其保留直到 future 析构的依赖。
    ///
    /// 参数说明：
    /// - `future`：待执行的 Hyper 协议工作单元。
    ///
    /// 返回：无返回值；owner 退出或强制封口后释放未派发的 future。
    fn execute(&self, future: F) {
        // 使用弱 owner 取得同一任务目录，迟到的协议派发不能重建已退出的 listener。
        let Some(tasks) = self.0.upgrade() else {
            return;
        };
        if let Some(permit) = tasks.admit(true) {
            let id = permit.id;
            let handle = tokio::spawn(Held {
                inner: Box::pin(future),
                _permit: permit,
            });
            tasks.record_handle(id, handle.abort_handle());
        }
    }
}

/// Forces cleanup when the listener is canceled or unwinds before draining.
pub(super) struct ListenerGuard(pub(super) Option<Arc<WebTasks>>);

impl Drop for ListenerGuard {
    fn drop(&mut self) {
        if let Some(tasks) = self.0.take() {
            tasks.force_stop();
        }
    }
}
