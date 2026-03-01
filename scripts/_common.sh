#!/usr/bin/env bash
# scripts/_common.sh

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(dirname "$SCRIPT_DIR")"

if [[ -f "$PROJECT_ROOT/.env" ]]; then
    set -a; source "$PROJECT_ROOT/.env"; set +a
fi

load_env() {
    SOURCE_CONNSTR="postgresql://${SOURCE_USER}:${SOURCE_PASSWORD}@${SOURCE_HOST}:${SOURCE_PORT:-5432}/${SOURCE_DB}"
    TARGET_CONNSTR="postgresql://${TARGET_USER}:${TARGET_PASSWORD}@${TARGET_HOST}:${TARGET_PORT:-5432}/${TARGET_DB}"
    export SOURCE_CONNSTR TARGET_CONNSTR
    export SOURCE_SCHEMA="${SOURCE_SCHEMA:-afyabi}"
    export TARGET_SCHEMA="${TARGET_SCHEMA:-afyabi}"
}

src_sql() { psql "$SOURCE_CONNSTR" "$@"; }
tgt_sql() { psql "$TARGET_CONNSTR" "$@"; }

# Parse tables.yml
# Returns: name|category|partitioned|partition_column|earliest_date|priority
parse_tables_config() {
    local config_file="$PROJECT_ROOT/config/tables.yml"
    local name="" category="" partitioned="" part_col="" earliest="" priority=""

    while IFS= read -r line; do
        if [[ "$line" =~ ^[[:space:]]*-[[:space:]]*name: ]]; then
            if [[ -n "$name" ]]; then
                echo "${name}|${category:-service}|${partitioned:-false}|${part_col:-reported}|${earliest:-2020-01-01}|${priority:-medium}"
            fi
            name=$(echo "$line" | sed 's/.*name:[[:space:]]*//')
            category="" partitioned="" part_col="" earliest="" priority=""
            continue
        fi
        case "$line" in
            *category:*)         category=$(echo "$line" | sed 's/.*category:[[:space:]]*//' | tr -d '"') ;;
            *partitioned:*)      partitioned=$(echo "$line" | sed 's/.*partitioned:[[:space:]]*//' | tr -d '"') ;;
            *partition_column:*) part_col=$(echo "$line" | sed 's/.*partition_column:[[:space:]]*//' | tr -d '"') ;;
            *earliest_date:*)    earliest=$(echo "$line" | sed 's/.*earliest_date:[[:space:]]*//' | tr -d '"') ;;
            *"priority:"*)       priority=$(echo "$line" | sed 's/.*priority:[[:space:]]*//' | tr -d '"') ;;
        esac
    done < "$config_file"
    if [[ -n "$name" ]]; then
        echo "${name}|${category:-service}|${partitioned:-false}|${part_col:-reported}|${earliest:-2020-01-01}|${priority:-medium}"
    fi
}

log_info()  { echo "[INFO]  $(date +%H:%M:%S) $*"; }
log_warn()  { echo "[WARN]  $(date +%H:%M:%S) $*" >&2; }
log_error() { echo "[ERROR] $(date +%H:%M:%S) $*" >&2; }
log_ok()    { echo "[OK]    $(date +%H:%M:%S) $*"; }
