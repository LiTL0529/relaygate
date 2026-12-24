CREATE TABLE IF NOT EXISTS usage_log (
    id                BIGINT AUTO_INCREMENT PRIMARY KEY,
    event_id          VARCHAR(64)  NOT NULL,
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
    CONSTRAINT uk_usage_event_id UNIQUE (event_id)
);
CREATE INDEX IF NOT EXISTS idx_usage_ts_tenant ON usage_log (ts, tenant_id);
CREATE INDEX IF NOT EXISTS idx_usage_request_id ON usage_log (request_id);
