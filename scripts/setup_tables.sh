#!/usr/bin/env bash
# scripts/setup_tables.sh
#
# Creates target tables by reading column definitions from the source.
# Source is READ-ONLY — no publications, no replica identity, no modifications.
#
# Usage:
#   ./scripts/setup_tables.sh                    # create all tables
#   ./scripts/setup_tables.sh --table immunization  # create one table

set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$SCRIPT_DIR/_common.sh"
load_env

SINGLE_TABLE=""
while [[ $# -gt 0 ]]; do
    case $1 in --table) SINGLE_TABLE="$2"; shift 2 ;; *) echo "Unknown: $1"; exit 1 ;; esac
done

log_info "Setting up target tables in ${TARGET_SCHEMA}..."

tgt_sql -c "CREATE SCHEMA IF NOT EXISTS ${TARGET_SCHEMA};" 2>/dev/null

setup_table() {
    local name="$1"
    local category="$2"
    local partitioned="$3"
    local part_col="$4"
    local earliest="$5"

    # Get column definitions from source
    local col_defs
    col_defs=$(src_sql -tA -F'|' -c "
        SELECT column_name, data_type, character_maximum_length, is_nullable, udt_name
        FROM information_schema.columns
        WHERE table_schema = '${SOURCE_SCHEMA}' AND table_name = '${name}'
        ORDER BY ordinal_position
    " 2>/dev/null)

    if [[ -z "$col_defs" ]]; then
        log_error "  ${name}: not found in ${SOURCE_SCHEMA}"
        return 1
    fi

    # Build CREATE TABLE column list
    local create_cols=""
    while IFS='|' read -r col_name data_type max_len is_nullable udt_name; do
        local col_type
        case "$udt_name" in
            varchar)     [[ -n "$max_len" ]] && col_type="varchar(${max_len})" || col_type="varchar" ;;
            timestamptz) col_type="timestamp with time zone" ;;
            timestamp)   col_type="timestamp without time zone" ;;
            bool)        col_type="boolean" ;;
            int4)        col_type="integer" ;;
            int8)        col_type="bigint" ;;
            float8)      col_type="double precision" ;;
            *)           col_type="$data_type" ;;
        esac
        local nullable=""
        [[ "$is_nullable" == "NO" ]] && nullable=" NOT NULL"
        [[ -n "$create_cols" ]] && create_cols="${create_cols}, "
        create_cols="${create_cols}${col_name} ${col_type}${nullable}"
    done <<< "$col_defs"

    # Check if table exists and what kind
    local existing
    existing=$(tgt_sql -tAc "
        SELECT relkind FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = '${TARGET_SCHEMA}' AND c.relname = '${name}'
    " 2>/dev/null || echo "")

    if [[ "$partitioned" == "true" ]]; then
        if [[ "$existing" == "r" ]]; then
            log_info "  ${name}: dropping plain table to recreate as partitioned"
            tgt_sql -c "DROP TABLE ${TARGET_SCHEMA}.${name} CASCADE;" 2>/dev/null
            existing=""
        fi

        if [[ "$existing" != "p" ]]; then
            tgt_sql -c "CREATE TABLE ${TARGET_SCHEMA}.${name} (${create_cols}) PARTITION BY RANGE (${part_col});"
            log_info "  ${name}: created (partitioned by ${part_col})"
        else
            log_info "  ${name}: already partitioned"
        fi

        # Create partitions
        local created
        created=$(tgt_sql -tAc "SELECT pipeline.ensure_partitions('${TARGET_SCHEMA}.${name}', 3, '${earliest}'::date, '${part_col}');" 2>/dev/null)
        [[ "${created:-0}" -gt 0 ]] && log_info "  ${name}: ${created} partitions created"

        # Register in partition registry
        tgt_sql -c "INSERT INTO pipeline.partition_registry (parent_table, partition_column, earliest_date, months_ahead)
            VALUES ('${TARGET_SCHEMA}.${name}', '${part_col}', '${earliest}'::date, 3)
            ON CONFLICT (parent_table) DO NOTHING;" 2>/dev/null

    else
        if [[ -z "$existing" ]]; then
            # Entity tables get a PK on uuid for upsert support
            tgt_sql -c "CREATE TABLE ${TARGET_SCHEMA}.${name} (${create_cols}, PRIMARY KEY (uuid));" 2>/dev/null \
            || tgt_sql -c "CREATE TABLE ${TARGET_SCHEMA}.${name} (${create_cols});" 2>/dev/null
            log_info "  ${name}: created (plain)"
        else
            log_info "  ${name}: already exists"
        fi
    fi

    # Snapshot columns for drift detection
    src_sql -tA -F'|' -c "
        SELECT column_name, data_type, ordinal_position, is_nullable
        FROM information_schema.columns
        WHERE table_schema = '${SOURCE_SCHEMA}' AND table_name = '${name}'
        ORDER BY ordinal_position
    " 2>/dev/null | while IFS='|' read -r col dt pos nullable; do
        tgt_sql -c "INSERT INTO pipeline.column_registry (table_name, column_name, data_type, ordinal_position, is_nullable)
            VALUES ('${name}', '${col}', '${dt}', ${pos}, $([ "$nullable" = "YES" ] && echo "true" || echo "false"))
            ON CONFLICT (table_name, column_name) DO UPDATE SET data_type = EXCLUDED.data_type, snapshot_at = now();" 2>/dev/null
    done

    # Initialize watermark
    tgt_sql -c "INSERT INTO pipeline.watermarks (table_name) VALUES ('${name}') ON CONFLICT DO NOTHING;" 2>/dev/null
}

if [[ -n "$SINGLE_TABLE" ]]; then
    LINE=$(parse_tables_config | grep "^${SINGLE_TABLE}|")
    IFS='|' read -r name category partitioned part_col earliest priority <<< "$LINE"
    setup_table "$name" "$category" "$partitioned" "$part_col" "$earliest"
else
    while IFS='|' read -r name category partitioned part_col earliest priority; do
        setup_table "$name" "$category" "$partitioned" "$part_col" "$earliest"
    done < <(parse_tables_config)
fi

log_ok "Target tables ready in ${TARGET_SCHEMA}"
