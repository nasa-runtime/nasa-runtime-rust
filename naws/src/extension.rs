/// 每个扩展独立持有和释放，避免一个析构展开时再触发另一个扩展的 panic。
/// 构造器可显式移交所有权，集群则持有守卫直到最后一份共享引用释放。
pub(crate) struct ExtensionGuard<T>(Option<T>);

impl<T> ExtensionGuard<T> {
    pub(crate) fn new(extension: T) -> Self {
        Self(Some(extension))
    }

    /// 移交给下一位持有者，或将被拒绝的候选值原样归还调用方。
    pub(crate) fn into_inner(mut self) -> T {
        self.0.take().expect("guard owns extension")
    }
}

impl<T> std::ops::Deref for ExtensionGuard<T> {
    type Target = T;

    fn deref(&self) -> &T {
        self.0.as_ref().expect("guard owns extension")
    }
}

impl<T> Drop for ExtensionGuard<T> {
    fn drop(&mut self) {
        if let Some(extension) = self.0.take() {
            release_extension(extension);
        }
    }
}

/// 构造器先接管新扩展，再隔离释放旧值，避免旧值的析构异常中断后续定制。
pub(crate) fn replace_unpublished_extension<T>(slot: &mut Option<T>, next: T) {
    if let Some(previous) = slot.replace(next) {
        release_extension(previous);
    }
}

/// 业务作用：隔离单个扩展的析构，不让它替换服务拒绝原因或中断其它扩展清理。
///
/// 参数说明：
/// - `extension`：准备归还的独立扩展，在登记锁外释放。
///
/// 返回：正常释放时无副作用；析构展开时记录固定告警，不公开业务异常内容。
pub(crate) fn release_extension<T>(extension: T) {
    if let Err(payload) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(extension)))
    {
        if let Err(payload) =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(payload)))
        {
            std::mem::forget(payload);
        }
        tracing::error!("WebSocket extension panicked during release");
    }
}
