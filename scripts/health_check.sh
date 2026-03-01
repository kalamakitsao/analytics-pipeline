#!/usr/bin/env bash
# scripts/health_check.sh — Exit: 0=healthy, 1=warning, 2=critical

set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$SCRIPT_DIR/_common.sh"
load_env

EXIT_CODE=0
echo "============================================"
echo " Pipeline Health Check"
echo " $(date -u +%H:%M:%S)"
echo "============================================"

echo ""
echo "── Sync Freshness ──"
tgt_sql -c "SET pipeline.target_schema = '${TARGET_SCHEMA}';" 2>/dev/null || true
R=$(tgt_sql -tA --csv -c "SELECT table_name, age_minutes, rows_last_sync, status FROM pipeline.check_sync_freshness();" 2>/dev/null) || true
if [[ -n "${R:-}" ]]; then
    while IFS=',' read -r tbl age rows st; do
        case "$st" in
            ok)       echo "  ✓ ${tbl}: synced ${age}m ago (${rows} rows)" ;;
            warning)  echo "  ⚠ ${tbl}: synced ${age}m ago"; [[ $EXIT_CODE -lt 1 ]] && EXIT_CODE=1 ;;
            critical) echo "  ✗ ${tbl}: synced ${age}m ago"; EXIT_CODE=2 ;;
        esac
    done <<< "$R"
else echo "  ⚠ No watermarks found — run initial sync first"; EXIT_CODE=1; fi

echo ""
echo "── Target Table Counts ──"
tgt_sql -c "
    SELECT t.table_name,
           COALESCE(s.n_live_tup, 0) AS rows,
           pg_size_pretty(pg_total_relation_size('${TARGET_SCHEMA}.' || t.table_name)) AS size
    FROM pipeline.watermarks t
    LEFT JOIN pg_stat_user_tables s ON s.schemaname = '${TARGET_SCHEMA}' AND s.relname = t.table_name
    ORDER BY t.table_name;
" 2>/dev/null || echo "  ⚠ Could not query"

echo ""
echo "── Recent Sync Log ──"
tgt_sql -c "
    SELECT table_name, status, rows_synced,
           to_char(started_at, 'HH24:MI:SS') AS started,
           ROUND(EXTRACT(EPOCH FROM (finished_at - started_at)), 1) AS seconds
    FROM pipeline.sync_log
    ORDER BY started_at DESC LIMIT 10;
" 2>/dev/null || echo "  ⚠ No sync history"

echo ""
echo "── Disk Usage ──"
tgt_sql -c "
    SELECT schemaname,
           pg_size_pretty(SUM(pg_total_relation_size(schemaname||'.'||tablename))) AS total_size,
           COUNT(*) AS tables
    FROM pg_tables WHERE schemaname IN ('${TARGET_SCHEMA}','pipeline')
    GROUP BY schemaname ORDER BY 1;
" 2>/dev/null || echo "  ⚠ Could not query"

echo ""
echo "============================================"
case $EXIT_CODE in 0) echo " ✓ HEALTHY" ;; 1) echo " ⚠ WARNINGS" ;; 2) echo " ✗ CRITICAL" ;; esac
echo "============================================"
exit $EXIT_CODE
