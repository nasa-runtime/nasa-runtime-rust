use std::{
    sync::{Arc, Mutex, MutexGuard},
    thread::JoinHandle,
    time::{Duration, Instant},
};

use tokio::sync::Notify;

/// 共享线程退出证明，单个停机等待取消后仍可继续收割。
#[derive(Default)]
pub(crate) struct ThreadExit {
    state: Mutex<State>,
    changed: Notify,
}

#[derive(Default)]
enum State {
    #[default]
    Absent,
    Owned(JoinHandle<()>),
    Scheduled(JoinHandle<()>),
    Joining,
    Done(bool),
}

impl ThreadExit {
    /// 业务作用：串行化线程句柄的归属、等待责任和退出结果。
    ///
    /// 参数说明：无。
    ///
    /// 返回：保护退出状态的锁守卫；锁中毒时仍可回收保留的句柄。
    fn state(&self) -> MutexGuard<'_, State> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// 业务作用：在线程创建后移交实际退出证明的唯一句柄。
    ///
    /// 参数说明：
    /// - `thread`：本次创建且尚未接管的受管线程。
    ///
    /// 返回：无返回值；状态保存句柄并通知等待者，调用方只登记一次。
    pub(crate) fn attach(&self, thread: JoinHandle<()>) {
        *self.state() = State::Owned(thread);
        self.changed.notify_waiters();
    }

    /// 业务作用：判断是否可以归还依赖线程退出证明的所有权。
    ///
    /// 参数说明：无。
    ///
    /// 返回：线程未创建或已经完成 join 时为 true，线程展开退出也具有退出证明。
    pub(crate) fn exited(&self) -> bool {
        matches!(*self.state(), State::Absent | State::Done(_))
    }

    /// 业务作用：向等待者提供共享退出结论，区分实际退出与线程是否正常结束。
    ///
    /// 参数说明：无。
    ///
    /// 返回：未创建或正常结束为 `Some(true)`，展开退出为 `Some(false)`，仍待收割为 `None`。
    pub(crate) fn result(&self) -> Option<bool> {
        match *self.state() {
            State::Absent => Some(true),
            State::Done(success) => Some(success),
            _ => None,
        }
    }

    /// 业务作用：把可能等待线程局部析构的 join 派给阻塞执行器。
    ///
    /// 参数说明：无。
    ///
    /// 返回：无返回值；只有已出现结束指示且当前无人收割的线程会被派发。
    fn schedule(self: &Arc<Self>) {
        let mut state = self.state();
        // is_finished 只用于决定何时派发；收割者须完成 join 才能发布退出证明。
        if !matches!(&*state, State::Owned(thread) if thread.is_finished()) {
            return;
        }
        let State::Owned(thread) = std::mem::replace(&mut *state, State::Joining) else {
            unreachable!("owned thread was just checked")
        };
        *state = State::Scheduled(thread);
        drop(state);

        let reservation = JoinReservation(self.clone());
        tokio::task::spawn_blocking(move || reservation.run());
    }

    /// 业务作用：最后一个公开句柄释放后，在独立原生收割线程中等待实际退出。
    ///
    /// 参数说明：无。
    ///
    /// 返回：无返回值；未创建线程或共享状态收到退出证明后返回。
    pub(crate) fn join_blocking(self: &Arc<Self>) {
        loop {
            let mut state = self.state();
            match &*state {
                State::Absent | State::Done(_) => return,
                State::Owned(_) => {
                    let State::Owned(thread) = std::mem::replace(&mut *state, State::Joining)
                    else {
                        unreachable!("owned thread was just checked")
                    };
                    *state = State::Scheduled(thread);
                    drop(state);
                    JoinReservation(self.clone()).run();
                    return;
                }
                State::Scheduled(_) | State::Joining => {
                    // 已有收割者时保留其唯一句柄，让当前线程等待共享结果。
                    drop(state);
                    std::thread::sleep(Duration::from_millis(5));
                }
            }
        }
    }

    /// 业务作用：在调用方的停机预算内观察受管线程的退出结果。
    ///
    /// 参数说明：
    /// - `deadline`：本次等待的绝对截止时间。
    ///
    /// 返回：线程正常结束或未创建时为 `Some(true)`，线程异常结束时为 `Some(false)`；
    /// 到期仍无结果时为 `None`，共享的退出结果仍可由其他等待者获得。
    pub(crate) async fn wait(self: &Arc<Self>, deadline: Instant) -> Option<bool> {
        loop {
            let changed = self.changed.notified();
            if let Some(result) = self.result() {
                return Some(result);
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return None;
            }
            self.schedule();
            tokio::select! {
                _ = changed => {},
                _ = tokio::time::sleep(remaining.min(Duration::from_millis(5))) => {},
            }
        }
    }
}

struct JoinReservation(Arc<ThreadExit>);

impl JoinReservation {
    /// 业务作用：履行已派发的收割责任，在完成 join 后发布退出证明。
    ///
    /// 参数说明：无。
    ///
    /// 返回：无返回值；终态和线程是否正常结束均保留在共享状态中。
    fn run(self) {
        let thread = {
            let mut state = self.0.state();
            let State::Scheduled(thread) = std::mem::replace(&mut *state, State::Joining) else {
                unreachable!("join reservation uniquely owns the scheduled state")
            };
            thread
        };
        // 解开状态锁再 join，报告读取和有预算的等待无需阻塞在目标线程的析构中。
        let result = thread.join();
        *self.0.state() = State::Done(result.is_ok());
        self.0.changed.notify_waiters();
        if let Err(payload) = result {
            if let Err(payload) =
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(payload)))
            {
                std::mem::forget(payload);
            }
        }
    }
}

impl Drop for JoinReservation {
    /// 业务作用：派发的收割闭包未执行时退还退出句柄，保留后续收割机会。
    ///
    /// 参数说明：无。
    ///
    /// 返回：无返回值；尚未开始 join 的句柄重新可用并通知等待者。
    fn drop(&mut self) {
        let mut state = self.0.state();
        // 真正开始 join 后句柄由收割者独占；只有未开始的派发可撤销。
        if matches!(*state, State::Scheduled(_)) {
            let State::Scheduled(thread) = std::mem::replace(&mut *state, State::Joining) else {
                unreachable!("scheduled thread was just checked")
            };
            *state = State::Owned(thread);
            drop(state);
            self.0.changed.notify_waiters();
        }
    }
}
