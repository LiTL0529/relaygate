-- One-time manual DDL migration for pre-event_id MySQL usage_log tables.
-- NOTE: Unlike the automatic startup UsageSchemaMigrator (which inspects metadata and is safe to run repeatedly),
-- these raw ALTER/CREATE statements are intended for a single manual DBA upgrade on a legacy table lacking event_id.
-- No existing rows are dropped or overwritten.

-- 1. Add nullable event_id column so existing rows remain valid.
ALTER TABLE usage_log ADD COLUMN event_id VARCHAR(64) NULL AFTER id;

-- 2. Deterministically backfill legacy rows from their unique primary key.
UPDATE usage_log SET event_id = CONCAT('legacy-', id) WHERE event_id IS NULL OR event_id = '';

-- 3. Enforce NOT NULL and add unique idempotency constraint plus tracing index on request_id.
ALTER TABLE usage_log MODIFY COLUMN event_id VARCHAR(64) NOT NULL;
CREATE UNIQUE INDEX uk_usage_event_id ON usage_log (event_id);
CREATE INDEX idx_usage_request_id ON usage_log (request_id);
