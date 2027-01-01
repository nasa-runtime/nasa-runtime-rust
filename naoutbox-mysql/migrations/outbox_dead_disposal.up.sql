-- 已有死信时刻的数据库可独立建立处置账目。凭据与源行删除共用 InnoDB 事务。
CREATE TABLE IF NOT EXISTS outbox_dead_disposal (
    event_id CHAR(36) NOT NULL,
    approval VARCHAR(128) NOT NULL,
    receipt_event_id CHAR(36) NOT NULL,
    disposed_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    PRIMARY KEY (event_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
