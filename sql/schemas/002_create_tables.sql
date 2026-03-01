-- sql/schemas/002_create_tables.sql

-- High-water marks: tracks last synced saved_timestamp per table
CREATE TABLE IF NOT EXISTS pipeline.watermarks (
    table_name TEXT PRIMARY KEY,
    high_water_mark TIMESTAMPTZ NOT NULL DEFAULT '1970-01-01',
    last_sync_at TIMESTAMPTZ,
    rows_synced BIGINT DEFAULT 0,
    total_rows_synced BIGINT DEFAULT 0
);

-- Column registry for drift detection
CREATE TABLE IF NOT EXISTS pipeline.column_registry (
    id SERIAL PRIMARY KEY,
    table_name TEXT NOT NULL,
    column_name TEXT NOT NULL,
    data_type TEXT NOT NULL,
    ordinal_position INT NOT NULL,
    is_nullable BOOLEAN DEFAULT true,
    snapshot_at TIMESTAMPTZ DEFAULT now(),
    UNIQUE (table_name, column_name)
);

-- Sync run log
CREATE TABLE IF NOT EXISTS pipeline.sync_log (
    id BIGSERIAL PRIMARY KEY,
    started_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at TIMESTAMPTZ,
    table_name TEXT NOT NULL,
    rows_synced BIGINT DEFAULT 0,
    high_water_before TIMESTAMPTZ,
    high_water_after TIMESTAMPTZ,
    status TEXT NOT NULL DEFAULT 'running',
    error_message TEXT
);
CREATE INDEX IF NOT EXISTS idx_sync_log_time ON pipeline.sync_log (started_at DESC);

-- Partition registry
CREATE TABLE IF NOT EXISTS pipeline.partition_registry (
    parent_table TEXT PRIMARY KEY,
    partition_column TEXT NOT NULL DEFAULT 'reported',
    earliest_date DATE NOT NULL DEFAULT '2020-01-01',
    months_ahead INT NOT NULL DEFAULT 3
);

-- Migration tracking
CREATE TABLE IF NOT EXISTS pipeline.migrations (
    filename TEXT PRIMARY KEY,
    applied_at TIMESTAMPTZ DEFAULT now()
);
