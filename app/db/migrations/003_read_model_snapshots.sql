-- 003_read_model_snapshots.sql
-- Checkpointed read-model snapshots at a contiguous processed raw_events.id cutoff
-- for snapshot-accelerated deterministic rebuilds and SHA-256 verification.

CREATE TABLE IF NOT EXISTS read_model_snapshots (
    id BIGSERIAL PRIMARY KEY,
    last_raw_event_id BIGINT NOT NULL CHECK (last_raw_event_id >= 0),
    daily_summary_hash CHAR(64) NOT NULL,
    loyalty_hash CHAR(64) NOT NULL,
    daily_summary_rows JSONB NOT NULL,
    loyalty_account_rows JSONB NOT NULL,
    loyalty_op_rows JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_read_model_snapshots_latest
    ON read_model_snapshots (id DESC);
