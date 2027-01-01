-- 业务作用：扩展标准表的聚合身份字节上限，保留已有身份和聚合投递索引。
ALTER TABLE outbox_event
    DROP CONSTRAINT outbox_event_aggregate_id_check,
    ADD CONSTRAINT outbox_event_aggregate_id_check CHECK (octet_length(aggregate_id) BETWEEN 1 AND 256);
