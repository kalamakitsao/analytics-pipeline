-- sql/schemas/001_create_schemas.sql
-- Run on the TARGET database only. Source is never modified.

CREATE SCHEMA IF NOT EXISTS pipeline;
COMMENT ON SCHEMA pipeline IS 'Sync management: watermarks, drift detection, monitoring';

-- Target schema created dynamically by deploy script (from TARGET_SCHEMA env var)

DO $$ BEGIN CREATE EXTENSION IF NOT EXISTS pg_cron;
EXCEPTION WHEN OTHERS THEN RAISE NOTICE 'pg_cron not available'; END $$;
