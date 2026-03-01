#!/usr/bin/env bash
# scripts/incremental_sync.sh
#
# Incrementally syncs new rows from source → target using saved_timestamp
# as a high-water mark. Rows land in partitioned tables by 'reported'.
#
# How it works:
#   1. Read high-water mark (last saved_timestamp we synced) from pipeline.watermarks
#   2. SELECT rows from source WHERE saved_timestamp > high_water_mark
#   3. COPY into target (Postgres routes to correct partition by 'reported')
#   4. Update high-water mark
#
# For entity tables (patient_f_client, household, contact):
#   Uses upsert (INSERT ... ON CONFLICT) since these are updated in place.
#
# For service/record tables:
#   Append-only INSERT (these are form submissions, never updated).
#
# Usage:
#   ./scripts/incremental_sync.sh                    # sync all tables
#   ./scripts/incremental_sync.sh --table immunization  # sync one table
#   ./scripts/incremental_sync.sh --full-reload       # ignore watermarks, reload everything
#
# Source schema is NEVER modified. Read-only SELECT only.

set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$SCRIPT_DIR/_common.sh"
load_env

SINGLE_TABLE=""
FULL_RELOAD=false

while [[ $# -gt 0 ]]; do
    case $1 in
        --table)       SINGLE_TABLE="$2"; shift 2 ;;
        --full-reload) FULL_RELOAD=true; shift ;;
        *) echo "Unknown: $1"; exit 1 ;;
    esac
done

# ============================================================
# Sync a single table
# ============================================================
sync_table() {
    local name="$1"
    local category="$2"
    local start_time=$(date +%s)

    # Get current high-water mark
    local hwm
    if $FULL_RELOAD; then
        hwm="1970-01-01 00:00:00+00"
    else
        hwm=$(tgt_sql -tAc "
            SELECT COALESCE(high_water_mark, '1970-01-01')::TEXT
            FROM pipeline.watermarks WHERE table_name = '${name}'
        " 2>/dev/null || echo "1970-01-01 00:00:00+00")
        hwm="${hwm:-1970-01-01 00:00:00+00}"
    fi

    # Count new rows on source
    local new_rows
    new_rows=$(src_sql -tAc "
        SELECT COUNT(*) FROM ${SOURCE_SCHEMA}.${name}
        WHERE saved_timestamp > '${hwm}'::timestamptz
    " 2>/dev/null || echo "0")
    new_rows="${new_rows:-0}"

    if [[ "$new_rows" -eq 0 ]] && ! $FULL_RELOAD; then
        log_info "  ${name}: no new rows (hwm: ${hwm})"
        return 0
    fi

    log_info "  ${name}: ${new_rows} new rows since ${hwm}"

    # Log sync start
    local log_id
    log_id=$(tgt_sql -tAc "
        INSERT INTO pipeline.sync_log (table_name, high_water_before)
        VALUES ('${name}', '${hwm}'::timestamptz) RETURNING id
    " 2>/dev/null || echo "0")

    # Get column list from target table
    local columns
    columns=$(tgt_sql -tAc "
        SELECT string_agg(column_name, ', ' ORDER BY ordinal_position)
        FROM information_schema.columns
        WHERE table_schema = '${TARGET_SCHEMA}' AND table_name = '${name}'
    " 2>/dev/null)

    if [[ -z "$columns" ]]; then
        log_error "  ${name}: no columns found in ${TARGET_SCHEMA}.${name}"
        tgt_sql -c "UPDATE pipeline.sync_log SET status='error', error_message='no columns', finished_at=now() WHERE id=${log_id};" 2>/dev/null || true
        return 1
    fi

    local sync_ok=true

    if [[ "$category" == "entity" ]]; then
        # ENTITY TABLES: upsert via staging table
        # These have uuid as PK and get updated in place.
        if $FULL_RELOAD; then
            tgt_sql -c "TRUNCATE ${TARGET_SCHEMA}.${name};" 2>/dev/null
        fi

        local tmpfile
        tmpfile=$(mktemp /tmp/sync_${name}_XXXX.csv)

        src_sql -c "\\COPY (SELECT ${columns} FROM ${SOURCE_SCHEMA}.${name} WHERE saved_timestamp > '${hwm}'::timestamptz ORDER BY saved_timestamp) TO STDOUT WITH (FORMAT csv, HEADER true)" \
            > "$tmpfile" 2>/dev/null

        if [[ -s "$tmpfile" ]]; then
            local update_cols
            update_cols=$(tgt_sql -tAc "
                SELECT string_agg(column_name || '=EXCLUDED.' || column_name, ', ' ORDER BY ordinal_position)
                FROM information_schema.columns
                WHERE table_schema = '${TARGET_SCHEMA}' AND table_name = '${name}'
                  AND column_name != 'uuid'
            " 2>/dev/null)

            # Use a persistent staging table (not temp) so it survives across psql calls
            tgt_sql -c "DROP TABLE IF EXISTS pipeline._staging_${name};" 2>/dev/null
            tgt_sql -c "CREATE TABLE pipeline._staging_${name} (LIKE ${TARGET_SCHEMA}.${name} INCLUDING DEFAULTS);" 2>/dev/null
            tgt_sql -c "\\COPY pipeline._staging_${name} (${columns}) FROM '${tmpfile}' WITH (FORMAT csv, HEADER true)" 2>/dev/null

            tgt_sql -c "
                INSERT INTO ${TARGET_SCHEMA}.${name} (${columns})
                SELECT ${columns} FROM pipeline._staging_${name}
                ON CONFLICT (uuid) DO UPDATE SET ${update_cols};
            " 2>/dev/null || sync_ok=false

            tgt_sql -c "DROP TABLE IF EXISTS pipeline._staging_${name};" 2>/dev/null
        fi

        rm -f "$tmpfile"
    else
        # SERVICE/RECORD TABLES: append-only INSERT via COPY
        # These are form submissions — never updated, only new rows
        if $FULL_RELOAD; then
            tgt_sql -c "TRUNCATE ${TARGET_SCHEMA}.${name};" 2>/dev/null
        fi

        local tmpfile
        tmpfile=$(mktemp /tmp/sync_${name}_XXXX.csv)

        src_sql -c "\\COPY (SELECT ${columns} FROM ${SOURCE_SCHEMA}.${name} WHERE saved_timestamp > '${hwm}'::timestamptz ORDER BY saved_timestamp) TO STDOUT WITH (FORMAT csv, HEADER true)" \
            > "$tmpfile" 2>/dev/null

        if [[ -s "$tmpfile" ]]; then
            tgt_sql -c "\\COPY ${TARGET_SCHEMA}.${name} (${columns}) FROM '${tmpfile}' WITH (FORMAT csv, HEADER true)" 2>/dev/null \
            || sync_ok=false
        fi

        rm -f "$tmpfile"
    fi

    if $sync_ok; then
        # Update high-water mark to MAX(saved_timestamp) from source for rows we just loaded
        local new_hwm
        new_hwm=$(src_sql -tAc "
            SELECT COALESCE(MAX(saved_timestamp), '${hwm}')::TEXT
            FROM ${SOURCE_SCHEMA}.${name}
            WHERE saved_timestamp > '${hwm}'::timestamptz
        " 2>/dev/null || echo "$hwm")

        tgt_sql -c "
            INSERT INTO pipeline.watermarks (table_name, high_water_mark, last_sync_at, rows_synced, total_rows_synced)
            VALUES ('${name}', '${new_hwm}'::timestamptz, now(), ${new_rows}, ${new_rows})
            ON CONFLICT (table_name) DO UPDATE SET
                high_water_mark = '${new_hwm}'::timestamptz,
                last_sync_at = now(),
                rows_synced = ${new_rows},
                total_rows_synced = pipeline.watermarks.total_rows_synced + ${new_rows};
        " 2>/dev/null

        local elapsed=$(( $(date +%s) - start_time ))
        log_ok "  ${name}: ${new_rows} rows in ${elapsed}s (hwm → ${new_hwm})"

        tgt_sql -c "UPDATE pipeline.sync_log SET status='success', rows_synced=${new_rows}, high_water_after='${new_hwm}'::timestamptz, finished_at=now() WHERE id=${log_id};" 2>/dev/null || true
    else
        log_error "  ${name}: sync failed"
        tgt_sql -c "UPDATE pipeline.sync_log SET status='error', error_message='copy failed', finished_at=now() WHERE id=${log_id};" 2>/dev/null || true
        return 1
    fi
}

# ============================================================
# Main
# ============================================================
log_info "============================================"
log_info " Incremental Sync: ${SOURCE_SCHEMA} → ${TARGET_SCHEMA}"
log_info " $(date -u +%Y-%m-%dT%H:%M:%SZ)"
log_info "============================================"

# Ensure partitions are up to date
log_info "Maintaining partitions..."
tgt_sql -c "SELECT pipeline.maintain_all_partitions();" > /dev/null 2>&1 || true

TOTAL_START=$(date +%s)
ERRORS=0

if [[ -n "$SINGLE_TABLE" ]]; then
    # Sync one table
    CATEGORY=$(parse_tables_config | grep "^${SINGLE_TABLE}|" | cut -d'|' -f2)
    CATEGORY="${CATEGORY:-service}"
    sync_table "$SINGLE_TABLE" "$CATEGORY" || ERRORS=$((ERRORS + 1))
else
    # Sync all tables: entities first, then service/record
    log_info ""
    log_info "Phase 1: Entity tables..."
    while IFS='|' read -r name category _ _ _ _; do
        [[ "$category" == "entity" ]] && { sync_table "$name" "$category" || ERRORS=$((ERRORS + 1)); }
    done < <(parse_tables_config)

    log_info ""
    log_info "Phase 2: Service/record tables..."
    while IFS='|' read -r name category _ _ _ _; do
        [[ "$category" != "entity" ]] && { sync_table "$name" "$category" || ERRORS=$((ERRORS + 1)); }
    done < <(parse_tables_config)
fi

TOTAL_ELAPSED=$(( $(date +%s) - TOTAL_START ))
log_info ""
log_info "============================================"
if [[ $ERRORS -eq 0 ]]; then
    log_ok " Sync complete in ${TOTAL_ELAPSED}s"
else
    log_error " Sync complete with ${ERRORS} errors in ${TOTAL_ELAPSED}s"
fi
log_info "============================================"

exit $ERRORS
