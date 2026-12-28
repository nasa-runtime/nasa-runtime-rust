//! 本轮应用的回调绑定、准入和在途依赖保留。

use std::sync::{Arc, Mutex, Weak};

use tokio_util::sync::CancellationToken;

use crate::{
    Application, ApplicationError, ApplicationFuture, ApplicationPhase, ApplicationResult,
    ApplicationState, ComponentId, ShutdownAction, ShutdownContext, WeakApplication,
};

struct State<T> {
    service: Option<Weak<T>>,
    active: usize,
    closed: bool,
}

struct Inner<T> {
    application: WeakApplication,
    state: Mutex<State<T>>,
    drained: CancellationToken,
}

/// 将初始化阶段取得的服务绑定到 UserHook 登记的回调。
pub struct CallbackBinding<T>(Arc<Inner<T>>);

impl<T> Clone for CallbackBinding<T> {
    /// 业务作用：共享同一回调入口及其在途计数。
    ///
    /// 参数说明：无。
    ///
    /// 返回：绑定句柄的副本，封口会同时影响所有副本。
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<T: Send + Sync + 'static> CallbackBinding<T> {
    /// 业务作用：为本轮应用预留可由 initializer 绑定服务的回调入口。
    ///
    /// 参数说明：
    /// - `application`：回调可进入的应用身份，仅保留弱引用。
    ///
    /// 返回：尚未绑定服务的句柄；首次绑定和应用 Ready 之前不能交付服务。
    pub fn new(application: &Application) -> Self {
        Self(Arc::new(Inner {
            application: application.downgrade(),
            state: Mutex::new(State {
                service: None,
                active: 0,
                closed: false,
            }),
            drained: CancellationToken::new(),
        }))
    }

    /// 业务作用：在初始化阶段公布回调使用的服务身份，依赖仍由原 owner 管理。
    ///
    /// 参数说明：
    /// - `service`：本轮应用已装配的服务。
    ///
    /// 返回：首次开放绑定时写入弱引用并成功，重复绑定或封口后返回阶段错误。
    pub fn bind(&self, service: &Arc<T>) -> ApplicationResult<()> {
        let mut state = self.0.state.lock().expect("callback binding");
        // 封口后拒绝重新绑定，已发出的凭证继续保护它们进入时取得的服务。
        if state.closed || state.service.is_some() {
            return Err(error(
                ApplicationPhase::Initialization,
                "callback binding is closed or already set",
            ));
        }
        state.service = Some(Arc::downgrade(service));
        Ok(())
    }

    /// 业务作用：为本轮已放行的回调取得服务和在途凭证，使停机等待调用释放依赖。
    ///
    /// 参数说明：无。
    ///
    /// 返回：放行时返回持有依赖的凭证；封口或应用退出时返回空值，由适配器决定确认语义；绑定或服务尚不可用时返回错误。
    pub fn enter(&self) -> ApplicationResult<Option<CallbackCall<T>>> {
        let service =
            {
                let mut state = self.0.state.lock().expect("callback binding");
                if state.closed {
                    return Ok(None);
                }
                let service = state.service.clone().ok_or_else(|| {
                    error(ApplicationPhase::Running, "callback binding is pending")
                })?;
                state.active = state.active.checked_add(1).ok_or_else(|| {
                    error(ApplicationPhase::Running, "callback permits exhausted")
                })?;
                service
            };
        let mut permit = CallbackPermit {
            inner: self.0.clone(),
            _lifetime: None,
        };
        // 用本轮应用的弱引用判定准入，旧回调既不能延长应用寿命，也不能改绑到下一轮。
        let Some(app) = self.0.application.upgrade() else {
            self.close();
            return Ok(None);
        };
        // 服务交给回调前先取得任务生命周期凭证，所有早退分支都会归还在途计数。
        permit._lifetime = app.hold_task_lifetime();
        match app.state() {
            ApplicationState::Ready => {}
            ApplicationState::Starting => {
                return Err(error(
                    ApplicationPhase::Running,
                    "callback entered before application readiness",
                ));
            }
            _ => {
                self.close();
                return Ok(None);
            }
        }
        drop(app);
        if permit._lifetime.is_none() {
            self.close();
            return Ok(None);
        }
        let service = service
            .upgrade()
            .ok_or_else(|| error(ApplicationPhase::Running, "callback service is unavailable"))?;
        Ok(Some(CallbackCall {
            service,
            _permit: permit,
        }))
    }

    /// 业务作用：同步关闭回调准入，已接纳的调用继续持有自身依赖。
    ///
    /// 参数说明：无。
    ///
    /// 返回：无返回值；没有在途调用时立即通知排空，重复关闭安全。
    pub fn close(&self) {
        // 和在途凭证的获取、归还共用状态锁，防止封口与最后一次退出的通知交错丢失。
        let drained = {
            let mut state = self.0.state.lock().expect("callback binding");
            state.closed = true;
            state.active == 0
        };
        if drained {
            self.0.drained.cancel();
        }
    }

    /// 业务作用：给 initializer 的停机栈登记回调封口与排空责任。
    ///
    /// 参数说明：无。
    ///
    /// 返回：使用全局截止时间等待排空的动作；动作直接析构时也会同步封口。
    pub fn shutdown_action(&self) -> Box<dyn ShutdownAction> {
        Box::new(Stop(self.clone()))
    }
}

/// 在回调调用期间保留服务和在途凭证，服务引用先于凭证归还。
pub struct CallbackCall<T> {
    service: Arc<T>,
    _permit: CallbackPermit<T>,
}

impl<T> CallbackCall<T> {
    /// 业务作用：限制回调对服务的借用范围，使借用受在途凭证保护。
    ///
    /// 参数说明：无。
    ///
    /// 返回：与本次回调凭证同寿命的服务引用。
    pub fn service(&self) -> &T {
        &self.service
    }
}

struct CallbackPermit<T> {
    inner: Arc<Inner<T>>,
    _lifetime: Option<Arc<dyn Send + Sync>>,
}

impl<T> Drop for CallbackPermit<T> {
    /// 业务作用：归还在途调用计数，让停机确认最后一个已接纳调用退出。
    ///
    /// 参数说明：无。
    ///
    /// 返回：无返回值；封口后最后一个凭证归还时发出排空通知。
    fn drop(&mut self) {
        let drained = {
            let mut state = self.inner.state.lock().expect("callback binding");
            state.active -= 1;
            state.closed && state.active == 0
        };
        if drained {
            self.inner.drained.cancel();
        }
    }
}

struct Stop<T: Send + Sync + 'static>(CallbackBinding<T>);

impl<T: Send + Sync + 'static> Drop for Stop<T> {
    /// 业务作用：清理动作未获机会异步等待时仍阻止新回调进入。
    ///
    /// 参数说明：无。
    ///
    /// 返回：无返回值；仅同步关闭准入，已接纳的调用自行归还凭证。
    fn drop(&mut self) {
        self.0.close();
    }
}

impl<T: Send + Sync + 'static> ShutdownAction for Stop<T> {
    /// 业务作用：在停机报告中标识回调排空步骤。
    ///
    /// 参数说明：无。
    ///
    /// 返回：与服务实例无关的固定名称。
    fn label(&self) -> &'static str {
        "callback-drain"
    }

    /// 业务作用：用共享停机预算等待回调归还全部在途凭证。
    ///
    /// 参数说明：
    /// - `context`：携带本轮停机的绝对截止点。
    ///
    /// 返回：准入关闭且在途计数归零时成功，超时返回停机错误并保留未退出调用的依赖。
    fn shutdown<'a>(&'a mut self, context: &'a ShutdownContext) -> ApplicationFuture<'a> {
        // 先封口再等待，确保排空条件不会被新调用延后。
        self.0.close();
        Box::pin(async move {
            tokio::time::timeout_at(context.deadline().into(), self.0 .0.drained.cancelled())
                .await
                .map_err(|_| {
                    error(
                        ApplicationPhase::Stopping,
                        "callback drain exceeded its deadline",
                    )
                })
        })
    }
}

/// 业务作用：按当前生命周期阶段归属回调拒绝或排空错误。
///
/// 参数说明：
/// - `phase`：产生错误的生命周期阶段。
/// - `message`：不含服务实例信息的诊断原因。
///
/// 返回：归属于应用组件的结构化错误。
fn error(phase: ApplicationPhase, message: &str) -> ApplicationError {
    ApplicationError::new(ComponentId::Application, phase, message)
}
