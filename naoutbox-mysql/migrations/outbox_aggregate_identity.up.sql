-- 业务作用：扩展标准表的聚合身份容量，使 SagaId 全量进入持久事件。
ALTER TABLE outbox_event
    MODIFY COLUMN aggregate_id VARCHAR(256) CHARACTER SET utf8mb4 NOT NULL;
