-- 业务作用：为新部署建立当前 Outbox 结构；既有部署使用索引迁移补齐相同查询合同。
CREATE TABLE IF NOT EXISTS outbox_event (
    id BIGINT NOT NULL AUTO_INCREMENT,
    event_id CHAR(36) NOT NULL,
    aggregate_type VARCHAR(128) NOT NULL,
    aggregate_id VARCHAR(256) NOT NULL,
    event_type VARCHAR(128) NOT NULL,
    payload LONGBLOB NOT NULL,
    traceparent VARCHAR(64) NULL,
    tenant VARCHAR(256) NOT NULL DEFAULT 'system',
    channel VARCHAR(64) NOT NULL DEFAULT 'global',
    dispatched TINYINT NOT NULL DEFAULT 0,
    attempts BIGINT NOT NULL DEFAULT 0,
    dead TINYINT NOT NULL DEFAULT 0,
    dead_at TIMESTAMP(6) NULL,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    dispatched_at TIMESTAMP(6) NULL,
    PRIMARY KEY (id),
    UNIQUE KEY uk_event_id (event_id),
    KEY idx_dispatchable (dispatched, dead, id),
    KEY idx_channel_dispatchable (channel, dispatched, dead, id),
    KEY idx_tenant_dispatchable (tenant, dispatched, dead, id),
    KEY idx_retention_dispatched (dispatched, dead, dispatched_at),
    KEY idx_retention_dead (dead, dead_at),
    KEY idx_dead (dead, id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- 死信达到保留期限并取得归档收据后，删除源行与写入凭据必须一起提交。
CREATE TABLE IF NOT EXISTS outbox_dead_disposal (
    event_id CHAR(36) NOT NULL,
    approval VARCHAR(128) NOT NULL,
    receipt_event_id CHAR(36) NOT NULL,
    disposed_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    PRIMARY KEY (event_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
