-- sql/functions/001_pipeline_functions.sql

-- ============================================================
-- PARTITION MANAGEMENT
-- ============================================================
CREATE OR REPLACE FUNCTION pipeline.ensure_partitions(
    p_parent_table TEXT,
    p_months_ahead INT DEFAULT 3,
    p_earliest_date DATE DEFAULT '2020-01-01',
    p_partition_column TEXT DEFAULT 'reported'
)
RETURNS INT AS $$
DECLARE
    _start DATE; _end DATE; _partition_name TEXT;
    _schema TEXT; _table TEXT; _created INT := 0;
BEGIN
    _schema := split_part(p_parent_table, '.', 1);
    _table := split_part(p_parent_table, '.', 2);
    _start := date_trunc('month', p_earliest_date)::date;
    _end := (date_trunc('month', current_date) + (p_months_ahead || ' months')::interval)::date;

    WHILE _start < _end LOOP
        _partition_name := format('%s_%s', _table, to_char(_start, 'YYYY_MM'));
        IF NOT EXISTS (
            SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = _schema AND c.relname = _partition_name
        ) THEN
            EXECUTE format(
                'CREATE TABLE %I.%I PARTITION OF %s FOR VALUES FROM (%L) TO (%L)',
                _schema, _partition_name, p_parent_table,
                _start::timestamptz, ((_start + interval '1 month')::date)::timestamptz);
            EXECUTE format('CREATE INDEX ON %I.%I (%I)', _schema, _partition_name, p_partition_column);
            EXECUTE format('CREATE INDEX ON %I.%I (uuid)', _schema, _partition_name);
            _created := _created + 1;
        END IF;
        _start := (_start + interval '1 month')::date;
    END LOOP;
    RETURN _created;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE FUNCTION pipeline.maintain_all_partitions()
RETURNS void AS $$
DECLARE _rec RECORD;
BEGIN
    FOR _rec IN SELECT * FROM pipeline.partition_registry LOOP
        PERFORM pipeline.ensure_partitions(
            _rec.parent_table, _rec.months_ahead, _rec.earliest_date, _rec.partition_column);
    END LOOP;
END;
$$ LANGUAGE plpgsql;

-- ============================================================
-- MONITORING
-- ============================================================
CREATE OR REPLACE FUNCTION pipeline.check_sync_freshness()
RETURNS TABLE (table_name TEXT, last_sync TIMESTAMPTZ, age_minutes NUMERIC,
               rows_last_sync BIGINT, status TEXT) AS $$
BEGIN
    RETURN QUERY
    SELECT w.table_name, w.last_sync_at,
        ROUND(EXTRACT(EPOCH FROM (now() - w.last_sync_at)) / 60, 1),
        w.rows_synced,
        CASE
            WHEN w.last_sync_at IS NULL THEN 'critical'
            WHEN EXTRACT(EPOCH FROM (now() - w.last_sync_at)) > 7200 THEN 'critical'
            WHEN EXTRACT(EPOCH FROM (now() - w.last_sync_at)) > 3600 THEN 'warning'
            ELSE 'ok'
        END
    FROM pipeline.watermarks w
    ORDER BY w.last_sync_at NULLS FIRST;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE FUNCTION pipeline.check_data_freshness()
RETURNS TABLE (table_name TEXT, latest_saved TIMESTAMPTZ, age_seconds NUMERIC, status TEXT) AS $$
DECLARE _rec RECORD; _latest TIMESTAMPTZ; _target_schema TEXT;
BEGIN
    SELECT current_setting('pipeline.target_schema', true) INTO _target_schema;
    _target_schema := COALESCE(_target_schema, 'afyabi');

    FOR _rec IN SELECT w.table_name FROM pipeline.watermarks w LOOP
        BEGIN
            EXECUTE format('SELECT MAX(saved_timestamp)::timestamptz FROM %I.%I',
                _target_schema, _rec.table_name) INTO _latest;
        EXCEPTION WHEN OTHERS THEN _latest := NULL; END;

        table_name := _rec.table_name; latest_saved := _latest;
        age_seconds := ROUND(EXTRACT(EPOCH FROM (now() - COALESCE(_latest, '1970-01-01'::TIMESTAMPTZ))), 1);
        status := CASE
            WHEN _latest IS NULL THEN 'critical'
            WHEN age_seconds > 7200 THEN 'critical'
            WHEN age_seconds > 3600 THEN 'warning' ELSE 'ok' END;
        RETURN NEXT;
    END LOOP;
END;
$$ LANGUAGE plpgsql;
