-- 业务作用：让账本主键区分尾空格，租户名称的完整性与受信写入上下文保持一致。
ALTER TABLE outbox_tenant_quota
    MODIFY COLUMN tenant_id VARCHAR(256) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin NOT NULL;
