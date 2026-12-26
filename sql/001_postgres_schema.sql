-- PostgreSQL 18 schema for AI Lakehouse Feature Platform
-- Idempotent migration script.

CREATE SCHEMA IF NOT EXISTS fs;

CREATE TABLE IF NOT EXISTS fs.feature_snapshots (
    snapshot_id TEXT PRIMARY KEY,
    mode TEXT NOT NULL,
    parent_snapshot_id TEXT,
    batch_id TEXT NOT NULL,
    manifest_sha256 TEXT NOT NULL,
    rule_version TEXT NOT NULL,
    event_start_ts TIMESTAMPTZ,
    event_end_ts TIMESTAMPTZ,
    coverage_zone_hours BIGINT NOT NULL DEFAULT 0,
    status TEXT NOT NULL,
    published_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    metadata JSONB NOT NULL DEFAULT '{}'::jsonb
);

CREATE INDEX IF NOT EXISTS idx_feature_snapshots_published
    ON fs.feature_snapshots (published_at DESC, snapshot_id DESC);

CREATE TABLE IF NOT EXISTS fs.zone_online_features (
    pu_location_id INTEGER NOT NULL CHECK (pu_location_id BETWEEN 1 AND 265),
    feature_hour TIMESTAMPTZ NOT NULL,

    -- 1h window (5 features)
    demand_1h BIGINT NOT NULL,
    mean_fare_1h DOUBLE PRECISION,
    mean_tip_rate_1h DOUBLE PRECISION,
    anomaly_ratio_1h DOUBLE PRECISION,
    heat_percentile_1h DOUBLE PRECISION NOT NULL,

    -- 24h window (5 features)
    demand_24h BIGINT NOT NULL,
    mean_fare_24h DOUBLE PRECISION,
    mean_tip_rate_24h DOUBLE PRECISION,
    anomaly_ratio_24h DOUBLE PRECISION,
    heat_percentile_24h DOUBLE PRECISION NOT NULL,

    -- 7d window (5 features)
    demand_7d BIGINT NOT NULL,
    mean_fare_7d DOUBLE PRECISION,
    mean_tip_rate_7d DOUBLE PRECISION,
    anomaly_ratio_7d DOUBLE PRECISION,
    heat_percentile_7d DOUBLE PRECISION NOT NULL,

    -- Coverage & version metadata
    partial_window_1h BOOLEAN NOT NULL,
    partial_window_24h BOOLEAN NOT NULL,
    partial_window_7d BOOLEAN NOT NULL,
    data_origin_ts TIMESTAMPTZ NOT NULL,
    snapshot_id TEXT NOT NULL REFERENCES fs.feature_snapshots (snapshot_id),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    PRIMARY KEY (pu_location_id, feature_hour)
);

CREATE INDEX IF NOT EXISTS idx_zone_online_features_snapshot
    ON fs.zone_online_features (snapshot_id);

CREATE INDEX IF NOT EXISTS idx_zone_online_features_hour
    ON fs.zone_online_features (feature_hour);

CREATE TABLE IF NOT EXISTS fs.lineage_runs (
    run_id TEXT NOT NULL,
    node_name TEXT NOT NULL,
    attempt INTEGER NOT NULL CHECK (attempt >= 1),
    batch_id TEXT NOT NULL,
    snapshot_id TEXT,
    status TEXT NOT NULL,
    started_at TIMESTAMPTZ NOT NULL,
    ended_at TIMESTAMPTZ,
    input_digest TEXT,
    output_digest TEXT,
    error_code TEXT,
    source_tables JSONB NOT NULL DEFAULT '[]'::jsonb,
    target_tables JSONB NOT NULL DEFAULT '[]'::jsonb,
    column_lineage JSONB NOT NULL DEFAULT '[]'::jsonb,
    UNIQUE (run_id, node_name, attempt)
);

CREATE INDEX IF NOT EXISTS idx_lineage_runs_snapshot
    ON fs.lineage_runs (snapshot_id);

CREATE INDEX IF NOT EXISTS idx_lineage_runs_batch
    ON fs.lineage_runs (batch_id);

CREATE TABLE IF NOT EXISTS fs.dq_audit_log (
    audit_id BIGSERIAL PRIMARY KEY,
    run_id TEXT NOT NULL,
    batch_id TEXT NOT NULL,
    snapshot_id TEXT,
    rule_id TEXT NOT NULL,
    rule_version TEXT NOT NULL,
    measured_value DOUBLE PRECISION,
    threshold DOUBLE PRECISION,
    passed BOOLEAN NOT NULL,
    status TEXT NOT NULL,
    evidence JSONB NOT NULL DEFAULT '{}'::jsonb,
    rollback_from_snapshot_id TEXT,
    rollback_to_snapshot_id TEXT,
    reason TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_dq_audit_log_run
    ON fs.dq_audit_log (run_id);

CREATE INDEX IF NOT EXISTS idx_dq_audit_log_snapshot
    ON fs.dq_audit_log (snapshot_id);

-- Singleton head pointer table for O(1) atomic snapshot switching
CREATE TABLE IF NOT EXISTS fs.release_head (
    singleton_id SMALLINT PRIMARY KEY DEFAULT 1 CHECK (singleton_id = 1),
    mode TEXT NOT NULL,
    current_snapshot TEXT NOT NULL REFERENCES fs.feature_snapshots (snapshot_id),
    generation BIGINT NOT NULL DEFAULT 1 CHECK (generation >= 1),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
