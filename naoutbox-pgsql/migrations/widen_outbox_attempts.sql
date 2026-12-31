-- 存量 INTEGER 计数在大死信阈值下会先溢出。停写并暂停投递后扩列，保留既有计数、默认值和非负约束。
ALTER TABLE outbox_event ALTER COLUMN attempts TYPE BIGINT;
