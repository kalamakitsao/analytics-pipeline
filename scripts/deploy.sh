#!/usr/bin/env bash
# scripts/deploy.sh
# Usage: ./scripts/deploy.sh [--init] [--skip-sync]

set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(dirname "$SCRIPT_DIR")"
source "$SCRIPT_DIR/_common.sh"
load_env

INIT=false
SKIP_SYNC=false
while [[ $# -gt 0 ]]; do
    case $1 in --init) INIT=true; shift ;; --skip-sync) SKIP_SYNC=true; shift ;; *) echo "Unknown: $1"; exit 1 ;; esac
done

echo "============================================"
echo " AfyaBi Analytics Pipeline (Incremental Sync)"
echo " Source: ${SOURCE_HOST}/${SOURCE_DB}.${SOURCE_SCHEMA}"
echo " Target: ${TARGET_HOST}/${TARGET_DB}.${TARGET_SCHEMA}"
echo " $(date -u +%Y-%m-%dT%H:%M:%SZ)"
echo "============================================"

# Pre-flight
echo ""; echo "[1/5] Pre-flight..."
tgt_sql -c "SELECT 1" > /dev/null 2>&1 || { echo "ERROR: target DB"; exit 1; }
echo "  ✓ Target DB OK"
src_sql -c "SELECT 1" > /dev/null 2>&1 || { echo "ERROR: source DB"; exit 1; }
echo "  ✓ Source DB OK"

# Schemas
echo ""; echo "[2/5] Schemas..."
tgt_sql -c "CREATE SCHEMA IF NOT EXISTS ${TARGET_SCHEMA};" 2>/dev/null
for f in "$PROJECT_ROOT"/sql/schemas/*.sql; do
    [[ ! -f "$f" ]] && continue; echo "  → $(basename "$f")"
    tgt_sql -f "$f" 2>&1 | sed 's/^/    /'
done; echo "  ✓ Done"

# Functions
echo ""; echo "[3/5] Functions..."
for f in "$PROJECT_ROOT"/sql/functions/*.sql; do
    [[ ! -f "$f" ]] && continue; echo "  → $(basename "$f")"
    tgt_sql -f "$f" 2>&1 | sed 's/^/    /'
done; echo "  ✓ Done"

# Migrations
echo ""; echo "[4/5] Migrations..."
for f in "$PROJECT_ROOT"/sql/migrations/*.sql; do
    [[ ! -f "$f" ]] && continue; fname=$(basename "$f")
    [[ "$fname" == ".gitkeep" ]] && continue
    applied=$(tgt_sql -tAc "SELECT 1 FROM pipeline.migrations WHERE filename = '$fname'" 2>/dev/null || echo "")
    if [[ "$applied" == "1" ]]; then echo "  ⊘ $fname"
    else echo "  → $fname"; tgt_sql -f "$f" 2>&1 | sed 's/^/    /'
        tgt_sql -c "INSERT INTO pipeline.migrations (filename) VALUES ('$fname');" > /dev/null
    fi
done; echo "  ✓ Done"

# Init
if $INIT; then
    echo ""; echo "[5/5] Initial setup..."

    echo "  → Creating target tables..."
    "$SCRIPT_DIR/setup_tables.sh"

    if ! $SKIP_SYNC; then
        echo ""
        echo "  → Running initial full load..."
        "$SCRIPT_DIR/incremental_sync.sh" --full-reload
    fi

    # Cron
    PG_CRON=$(tgt_sql -tAc "SELECT 1 FROM pg_extension WHERE extname = 'pg_cron'" 2>/dev/null || echo "")
    if [[ "$PG_CRON" == "1" ]]; then
        tgt_sql -c "SELECT cron.schedule('incremental-sync', '0 * * * *', 'SELECT 1');" 2>/dev/null || true
        echo "  ⚠ pg_cron available but sync must run as a shell script."
        echo "    Use system crontab instead: crontab scripts/crontab.example"
    else
        echo "  → Install crontab: crontab scripts/crontab.example"
    fi

    echo "  ✓ Init complete"
else
    echo ""; echo "[5/5] Skipping init"
fi

echo ""
echo "============================================"
echo " Deploy complete"
echo " Next: crontab scripts/crontab.example"
echo "============================================"
