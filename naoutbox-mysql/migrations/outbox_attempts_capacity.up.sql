-- 业务作用：让存量事件表的失败次数覆盖公开死信阈值的完整 u32 范围，保留已有计数。
ALTER TABLE outbox_event MODIFY COLUMN attempts BIGINT NOT NULL DEFAULT 0;
