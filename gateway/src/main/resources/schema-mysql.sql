CREATE TABLE IF NOT EXISTS usage_log (
    id                BIGINT AUTO_INCREMENT PRIMARY KEY,
    request_id        VARCHAR(64)  NOT NULL,
    ts                BIGINT       NOT NULL,
    tenant_id         VARCHAR(64)  NOT NULL,
    model_alias       VARCHAR(128) NOT NULL,
    provider_id       VARCHAR(64),
    upstream_model    VARCHAR(128),
    prompt_tokens     BIGINT       NOT NULL,
    completion_tokens BIGINT       NOT NULL,
    ttft_ms           BIGINT,
    latency_ms        BIGINT,
    status            VARCHAR(16)  NOT NULL,
    cache_status      VARCHAR(16),
    estimated         BOOLEAN      NOT NULL,
    INDEX idx_usage_ts_tenant (ts, tenant_id)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4;
