-- 业务作用：让成功投递时间保留微秒精度，供毫秒保留期计算使用。已有投递时间原样保留。
ALTER TABLE outbox_event MODIFY COLUMN dispatched_at TIMESTAMP(6) NULL DEFAULT NULL;
