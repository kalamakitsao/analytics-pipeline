#!/usr/bin/env bash
# =============================================================================
# sync_script_v5.sh — warehouse (v1) → analytics (afyabi) incremental sync
#
# ARCHITECTURE
# ─────────────────────────────────────────────────────────────────────────────
# Every warehouse table has a saved_timestamp column whose value = the time
# cht-sync (importer.js) last wrote the underlying CouchDB document to
# Postgres.  importer.js sets saved_timestamp = now() on every INSERT and
# UPDATE (ON CONFLICT ... DO UPDATE SET saved_timestamp = EXCLUDED.saved_timestamp).
# dbt inherits this value through all incremental models via the
# data_record_join / max_existing_timestamp macros.
#
# This means:
#   • saved_timestamp is a reliable "last changed" signal for every row in
#     every warehouse table, form-based or not.
#   • Scanning a warehouse table directly by its own saved_timestamp is
#     equivalent to — and simpler and faster than — joining through
#     data_record to find changed UUIDs first.
#   • There is no need to know the CHT form name that backs a table.
#     sha_registration (backed by form 'sha_insurance'), immunization_status
#     (backed by two form types), and every other table all work identically.
#
# SYNC METHODS
# ─────────────────────────────────────────────────────────────────────────────
# window    — COPY WHERE saved_timestamp IN [start, end) directly from the
#             warehouse table.  Used for all small-to-medium tables.
#             One table touch, one index range scan.
#
# chunked   — Same as window but the range is split into N-minute chunks.
#             Used for large tables to bound staging table size and lock
#             duration per transaction.
#
# full_refresh — TRUNCATE + full COPY.  Used only for chp_hierarchy, which
#               is a multi-table hierarchy join with no reliable watermark.
#
# CHANGES FROM v4
# ─────────────────────────────────────────────────────────────────────────────
#  • sync_form_model_by_changed_uuid removed entirely.  It was scanning the
#    107 M-row data_record table to find changed UUIDs, then probing the form
#    table — two touches instead of one, and broken for sha_registration
#    (form='sha_insurance' ≠ table name) and immunization_status (multi-form).
#  • LIGHT_FORM_MODELS / MEDIUM_FORM_MODELS / NON_FORM_INCREMENTAL_MODELS
#    collapsed into one flat WINDOW_MODELS list.
#  • FORM_NAME_MAP and get_form_name() removed — not needed.
#  • All window-synced tables now use sync_model_by_saved_timestamp_window.
#  • mode_frequent_forms syncs all window tables in parallel, then the three
#    small full-refresh tables.
#  • Heavy tables each have their own dedicated mode and cron slot.
#  • Nightly repair simply re-runs all modes with a wider lookback window.
# =============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$SCRIPT_DIR/.env"

mkdir -p "$SCRIPT_DIR/logs" "$SCRIPT_DIR/metrics"
RUN_ID="$(date +%Y%m%d_%H%M%S)"
LOG_FILE="$SCRIPT_DIR/logs/sync_v5_${RUN_ID}.log"
METRICS_FILE="$SCRIPT_DIR/metrics/sync_metrics_v5.csv"

# ---------------------------------------------------------------------------
# Tunables  (all overridable via .env or inline env vars on the cron line)
# ---------------------------------------------------------------------------
SYNC_MODE="${SYNC_MODE:-incremental}"
RUN_MODE="${1:-${SYNC_RUN_MODE:-frequent_forms}}"

# Parallelism for window-synced tables in frequent_forms
PARALLEL_JOBS=${PARALLEL_JOBS:-4}

# Incremental window: overlap buffer subtracted from watermark to avoid
# missing rows written near the boundary of the previous run.
OVERLAP_MINUTES=${OVERLAP_MINUTES:-10}

# Fallback lookback when no watermark exists yet (e.g. first run after
# the initial CSV import before sync_state is seeded).
SYNC_LOOKBACK_HOURS=${SYNC_LOOKBACK_HOURS:-2}

# Repair lookback: used when SYNC_MODE=repair.
REPAIR_LOOKBACK_HOURS=${REPAIR_LOOKBACK_HOURS:-26}

# End of window lags behind now() to avoid racing dbt writes.
WINDOW_LAG_MINUTES=${WINDOW_LAG_MINUTES:-5}

# Chunk sizes for heavy tables (minutes per chunk).
CHUNK_MINUTES_IMMUNIZATION=${CHUNK_MINUTES_IMMUNIZATION:-60}
CHUNK_MINUTES_PATIENT_F_CLIENT=${CHUNK_MINUTES_PATIENT_F_CLIENT:-60}
CHUNK_MINUTES_CONTACT=${CHUNK_MINUTES_CONTACT:-60}
CHUNK_MINUTES_DATA_RECORD=${CHUNK_MINUTES_DATA_RECORD:-60}
CHUNK_MINUTES_HOUSEHOLD_VISIT=${CHUNK_MINUTES_HOUSEHOLD_VISIT:-60}

ANALYZE_AFTER_SYNC=${ANALYZE_AFTER_SYNC:-true}
ENABLE_FORM_DELETES=${ENABLE_FORM_DELETES:-true}
RUN_DBT=${RUN_DBT:-false}

MAX_ACTIVE_CONNECTIONS=${MAX_ACTIVE_CONNECTIONS:-0}
MAX_ACTIVE_SOURCE_CONNECTIONS=${MAX_ACTIVE_SOURCE_CONNECTIONS:-0}
RETRY_ATTEMPTS=${RETRY_ATTEMPTS:-8}
RETRY_SLEEP_SECONDS=${RETRY_SLEEP_SECONDS:-15}

# Auto-widen window when watermark is this many hours behind the warehouse.
AUTO_REPAIR_THRESHOLD_HOURS=${AUTO_REPAIR_THRESHOLD_HOURS:-3}

# ---------------------------------------------------------------------------
# Table lists
# ---------------------------------------------------------------------------

# All tables synced by saved_timestamp window (single-pass, no chunking).
# This includes form tables, non-form entity tables, and multi-form unions —
# they all work identically because saved_timestamp is always reliable.
WINDOW_MODELS=(
  ${WINDOW_MODELS:-
    community_event
    death_report
    death_review
    defaulter_follow_up
    family_planning
    household
    immunization_service
    immunization_status
    over_five_assessment
    postnatal_care_service
    postnatal_care_service_newborn
    pregnancy_home_visit
    referral_follow_up
    sha_registration
    u5_assessment
    wash
  }
)

# Tables synced in time-chunked passes due to size.
# Same saved_timestamp window logic — chunking is only for memory/lock management.
CHUNKED_MODELS=(
  ${CHUNKED_MODELS:-
    immunization
    patient_f_client
    contact
    data_record
    household_visit
  }
)

# Tables that receive a full COPY + TRUNCATE on every run.
FULL_REFRESH_MODELS=(
  ${FULL_REFRESH_MODELS:-chp_hierarchy}
)

# Form models for _deleted propagation (CHT form name = table name for all
# except sha_registration which is handled separately in handle_form_deletes).
FORM_MODELS=(
  ${FORM_MODELS:-
    community_event death_report death_review defaulter_follow_up
    family_planning household_visit immunization immunization_service
    immunization_status over_five_assessment postnatal_care_service
    postnatal_care_service_newborn pregnancy_home_visit referral_follow_up
    sha_registration u5_assessment wash
  }
)

# ---------------------------------------------------------------------------
# Logging & metrics
# ---------------------------------------------------------------------------
log() { echo "[$(date '+%F %T')] $*" | tee -a "$LOG_FILE"; }

prepare_metrics_file() {
  if [[ ! -f "$METRICS_FILE" ]]; then
    echo "timestamp,run_mode,table_name,sync_mode,window_start,window_end,rows_in_staging,rows_deleted,rows_inserted,duration_sec,status" \
      > "$METRICS_FILE"
  fi
}

record_metrics() {
  local model=$1 start_ts=$2 end_ts=$3 \
        staging=$4 deleted=$5 inserted=$6 duration=$7 status=$8
  echo "$(date '+%F %T'),${RUN_MODE},${model},${SYNC_MODE},${start_ts},${end_ts},${staging},${deleted},${inserted},${duration},${status}" \
    >> "$METRICS_FILE"
}

# ---------------------------------------------------------------------------
# psql helpers with retry on connection exhaustion
# ---------------------------------------------------------------------------
analytics_psql_raw() {
  PGPASSWORD="$ANALYTICS_PASSWORD" psql -v ON_ERROR_STOP=1 \
    -h "$ANALYTICS_HOST" -p "$ANALYTICS_PORT" \
    -U "$ANALYTICS_USER" -d "$ANALYTICS_DB" "$@"
}

source_psql_raw() {
  local host=$1 port=$2 user=$3 db=$4 pass=$5; shift 5
  PGPASSWORD="$pass" psql -v ON_ERROR_STOP=1 \
    -h "$host" -p "$port" -U "$user" -d "$db" "$@"
}

analytics_psql() {
  local attempt=1 rc=0 tmp; tmp=$(mktemp)
  while true; do
    if analytics_psql_raw "$@" 2>"$tmp"; then rm -f "$tmp"; return 0; fi
    rc=$?
    if grep -qi "too many clients already" "$tmp" && [[ $attempt -lt $RETRY_ATTEMPTS ]]; then
      log "[analytics] too many clients — retry $attempt/$RETRY_ATTEMPTS in ${RETRY_SLEEP_SECONDS}s"
      sleep "$RETRY_SLEEP_SECONDS"; attempt=$((attempt+1)); continue
    fi
    cat "$tmp" >&2; rm -f "$tmp"; return $rc
  done
}

source_psql() {
  local host=$1 port=$2 user=$3 db=$4 pass=$5; shift 5
  local attempt=1 rc=0 tmp; tmp=$(mktemp)
  while true; do
    if source_psql_raw "$host" "$port" "$user" "$db" "$pass" "$@" 2>"$tmp"; then
      rm -f "$tmp"; return 0
    fi
    rc=$?
    if grep -qi "too many clients already" "$tmp" && [[ $attempt -lt $RETRY_ATTEMPTS ]]; then
      log "[source] too many clients — retry $attempt/$RETRY_ATTEMPTS in ${RETRY_SLEEP_SECONDS}s"
      sleep "$RETRY_SLEEP_SECONDS"; attempt=$((attempt+1)); continue
    fi
    cat "$tmp" >&2; rm -f "$tmp"; return $rc
  done
}

# ---------------------------------------------------------------------------
# Connection budget
# ---------------------------------------------------------------------------
wait_for_connection_budget() {
  while true; do
    local ok=1
    if [[ "$MAX_ACTIVE_CONNECTIONS" != "0" ]]; then
      local a; a=$(analytics_psql -qtAX -c "SELECT count(*) FROM pg_stat_activity;" | xargs || echo 0)
      [[ "$a" -lt "$MAX_ACTIVE_CONNECTIONS" ]] || ok=0
    fi
    if [[ "$MAX_ACTIVE_SOURCE_CONNECTIONS" != "0" ]]; then
      local s; s=$(source_psql "$WAREHOUSE_HOST" "$WAREHOUSE_PORT" "$WAREHOUSE_USER" \
        "$WAREHOUSE_DB" "$WAREHOUSE_PASSWORD" \
        -qtAX -c "SELECT count(*) FROM pg_stat_activity;" | xargs || echo 0)
      [[ "$s" -lt "$MAX_ACTIVE_SOURCE_CONNECTIONS" ]] || ok=0
    fi
    [[ $ok -eq 1 ]] && break
    log "Waiting for connection budget…"
    sleep "$RETRY_SLEEP_SECONDS"
  done
}

# ---------------------------------------------------------------------------
# sync_state
# ---------------------------------------------------------------------------
ensure_sync_state_table() {
  analytics_psql -c "
    CREATE TABLE IF NOT EXISTS ${ANALYTICS_SCHEMA}.sync_state (
      table_name                      text PRIMARY KEY,
      last_successful_saved_timestamp timestamp without time zone,
      last_started_at                 timestamp without time zone,
      last_completed_at               timestamp without time zone,
      last_status                     text,
      last_row_count                  bigint,
      last_mode                       text,
      updated_at                      timestamp without time zone DEFAULT now()
    );
  " >/dev/null
}

# Seed watermark from MIN(saved_timestamp) already in the analytics table
# so the first incremental run covers the gap from the initial load onwards.
seed_watermark_if_missing() {
  local model=$1
  analytics_psql -c "
    INSERT INTO ${ANALYTICS_SCHEMA}.sync_state
      (table_name, last_successful_saved_timestamp, last_status, last_mode, updated_at)
    SELECT
      '${model}',
      MIN(saved_timestamp),
      'seeded',
      'bootstrap',
      now()
    FROM ${ANALYTICS_SCHEMA}.\"${model}\"
    WHERE NOT EXISTS (
      SELECT 1 FROM ${ANALYTICS_SCHEMA}.sync_state
      WHERE table_name = '${model}'
    )
    HAVING MIN(saved_timestamp) IS NOT NULL;
  " >/dev/null
}

mark_sync_started() {
  local model=$1
  analytics_psql -c "
    INSERT INTO ${ANALYTICS_SCHEMA}.sync_state
      (table_name, last_started_at, last_status, last_mode, updated_at)
    VALUES ('${model}', now(), 'running', '${SYNC_MODE}', now())
    ON CONFLICT (table_name) DO UPDATE
      SET last_started_at = EXCLUDED.last_started_at,
          last_status     = EXCLUDED.last_status,
          last_mode       = EXCLUDED.last_mode,
          updated_at      = now();
  " >/dev/null
}

# Only advance the watermark when the sync actually moved rows.
mark_sync_complete() {
  local model=$1 row_count=${2:-0} max_saved=${3:-} status=${4:-ok}
  local max_saved_sql="NULL"
  if [[ -n "$max_saved" && "$max_saved" != "NULL" && "$row_count" -gt 0 ]]; then
    max_saved_sql="TIMESTAMP '${max_saved}'"
  fi
  analytics_psql -c "
    INSERT INTO ${ANALYTICS_SCHEMA}.sync_state (
      table_name, last_successful_saved_timestamp, last_completed_at,
      last_status, last_row_count, last_mode, updated_at
    ) VALUES (
      '${model}', ${max_saved_sql}, now(), '${status}', ${row_count}, '${SYNC_MODE}', now()
    )
    ON CONFLICT (table_name) DO UPDATE
      SET last_successful_saved_timestamp = EXCLUDED.last_successful_saved_timestamp,
          last_completed_at               = EXCLUDED.last_completed_at,
          last_status                     = EXCLUDED.last_status,
          last_row_count                  = EXCLUDED.last_row_count,
          last_mode                       = EXCLUDED.last_mode,
          updated_at                      = now();
  " >/dev/null
}

# ---------------------------------------------------------------------------
# Window calculation
# ---------------------------------------------------------------------------
get_window_start() {
  local model=$1

  # Explicit date range override — bypasses all watermark and lookback logic.
  # Usage: SYNC_WINDOW_START="2026-03-12" SYNC_WINDOW_END="2026-03-15" ./sync.sh ...
  if [[ -n "${SYNC_WINDOW_START:-}" ]]; then
    echo "${SYNC_WINDOW_START}"
    return
  fi



  if [[ "$SYNC_MODE" == "repair" ]]; then
    analytics_psql -qtAX -c \
      "SELECT (now() - INTERVAL '${REPAIR_LOOKBACK_HOURS} hours')::timestamp;" | xargs
    return
  fi

  # Derive watermark directly from the analytics table — self-healing.
  # No sync_state reads. Whatever is committed in the target is the truth.
  local wm
  wm=$(analytics_psql -qtAX -c "
    SELECT COALESCE(
      MAX(saved_timestamp) - INTERVAL '${OVERLAP_MINUTES} minutes',
      now() - INTERVAL '${SYNC_LOOKBACK_HOURS} hours'
    )::timestamp
    FROM ${ANALYTICS_SCHEMA}.\"${model}\";
  " | xargs)

  if [[ -z "$wm" ]]; then
    analytics_psql -qtAX -c \
      "SELECT (now() - INTERVAL '${SYNC_LOOKBACK_HOURS} hours')::timestamp;" | xargs
    return
  fi

  # Auto-repair: widen window if analytics lags warehouse by more than threshold.
  local wh_max hours_behind
  wh_max=$(source_psql "$WAREHOUSE_HOST" "$WAREHOUSE_PORT" "$WAREHOUSE_USER" \
    "$WAREHOUSE_DB" "$WAREHOUSE_PASSWORD" -qtAX -c "
      SELECT COALESCE(MAX(saved_timestamp), now())::text
      FROM ${WAREHOUSE_SCHEMA}.\"${model}\";
    " 2>/dev/null | xargs || echo "")

  if [[ -n "$wh_max" ]]; then
    hours_behind=$(analytics_psql -qtAX -c "
      SELECT GREATEST(0, ROUND(
        EXTRACT(EPOCH FROM (
          TIMESTAMP '${wh_max}' - TIMESTAMP '${wm}'
        )) / 3600
      ))::int;
    " | xargs || echo 0)

    if [[ "$hours_behind" -gt "${AUTO_REPAIR_THRESHOLD_HOURS:-3}" ]]; then
      local capped=$(( hours_behind > ${MAX_REPAIR_LOOKBACK_HOURS:-168}
                       ? ${MAX_REPAIR_LOOKBACK_HOURS:-168}
                       : hours_behind ))
      log "[auto-repair] ${model}: ${hours_behind}h behind — widening to ${capped}h"
      analytics_psql -qtAX -c \
        "SELECT (now() - INTERVAL '${capped} hours')::timestamp;" | xargs
      return
    fi
  fi

  echo "$wm"
}

get_window_end() {
  if [[ -n "${SYNC_WINDOW_END:-}" ]]; then
    echo "${SYNC_WINDOW_END}"
    return
  fi
  analytics_psql -qtAX -c \
    "SELECT (now() - INTERVAL '${WINDOW_LAG_MINUTES} minutes')::timestamp;" | xargs
}

# ---------------------------------------------------------------------------
# Analytics-side index helpers
# ---------------------------------------------------------------------------
ensure_analytics_indexes() {
  local model=$1
  analytics_psql -c "
    CREATE INDEX IF NOT EXISTS idx_${model}_uuid
      ON ${ANALYTICS_SCHEMA}.\"${model}\" (uuid);
    CREATE INDEX IF NOT EXISTS idx_${model}_saved_timestamp
      ON ${ANALYTICS_SCHEMA}.\"${model}\" (saved_timestamp);
  " >/dev/null || true
}

# ---------------------------------------------------------------------------
# Staging table lifecycle
#
# Tables are created ONCE per sync_model call via init_staging_tables(),
# TRUNCATED between chunks via reset_staging(), and DROPPED at the end
# via drop_staging_tables().
#
# This avoids repeated CREATE/DROP DDL which takes catalog locks and can
# leave partial state on interruption.  TRUNCATE is fast and atomic.
# ---------------------------------------------------------------------------

init_staging_tables() {
  local model=$1
  local staging_exists dedup_exists

  # Check each table independently — both must exist for a clean resume.
  staging_exists=$(analytics_psql -qtAX -c "
    SELECT COUNT(*) FROM pg_class c
    JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE n.nspname = '${ANALYTICS_SCHEMA}'
      AND c.relname = '${model}_staging';
  " | xargs || echo 0)

  dedup_exists=$(analytics_psql -qtAX -c "
    SELECT COUNT(*) FROM pg_class c
    JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE n.nspname = '${ANALYTICS_SCHEMA}'
      AND c.relname = '${model}_stage_dedup';
  " | xargs || echo 0)

  # Drop any partial state from a previous interrupted run
  if [[ "$staging_exists" -gt 0 || "$dedup_exists" -gt 0 ]]; then
    analytics_psql -c "
      DROP TABLE IF EXISTS ${ANALYTICS_SCHEMA}.\"${model}_stage_dedup\";
      DROP TABLE IF EXISTS ${ANALYTICS_SCHEMA}.\"${model}_staging\";
    " >/dev/null 2>&1 || true
  fi

  # Create both tables fresh in separate statements so a failure on either
  # is caught individually and does not leave partial state.
  analytics_psql -c "
    CREATE UNLOGGED TABLE ${ANALYTICS_SCHEMA}.\"${model}_staging\"
      AS TABLE ${ANALYTICS_SCHEMA}.\"${model}\" WITH NO DATA;
    CREATE INDEX ${model}_staging_uuid_idx
      ON ${ANALYTICS_SCHEMA}.\"${model}_staging\" (uuid);
  " >/dev/null || return 1

  analytics_psql -c "
    CREATE UNLOGGED TABLE ${ANALYTICS_SCHEMA}.\"${model}_stage_dedup\"
      AS TABLE ${ANALYTICS_SCHEMA}.\"${model}\" WITH NO DATA;
    CREATE INDEX ${model}_stage_dedup_uuid_idx
      ON ${ANALYTICS_SCHEMA}.\"${model}_stage_dedup\" (uuid);
  " >/dev/null || return 1

  return 0
}

reset_staging() {
  local model=$1
  analytics_psql -c "
    TRUNCATE ${ANALYTICS_SCHEMA}.\"${model}_staging\";
    TRUNCATE ${ANALYTICS_SCHEMA}.\"${model}_stage_dedup\";
  " >/dev/null || return 1
  return 0
}

dedupe_staging() {
  local model=$1
  local dedup_count staging_count

  analytics_psql -c "
    TRUNCATE ${ANALYTICS_SCHEMA}.\"${model}_stage_dedup\";
    INSERT INTO ${ANALYTICS_SCHEMA}.\"${model}_stage_dedup\"
    SELECT DISTINCT ON (uuid) *
    FROM ${ANALYTICS_SCHEMA}.\"${model}_staging\"
    WHERE uuid IS NOT NULL
    ORDER BY uuid, saved_timestamp DESC NULLS LAST;
  " >/dev/null || return 1

  dedup_count=$(analytics_psql -qtAX -c "
    SELECT COUNT(*) FROM ${ANALYTICS_SCHEMA}.\"${model}_stage_dedup\";
  " | xargs || echo 0)
  staging_count=$(analytics_psql -qtAX -c "
    SELECT COUNT(*) FROM ${ANALYTICS_SCHEMA}.\"${model}_staging\"
    WHERE uuid IS NOT NULL;
  " | xargs || echo 1)

  if [[ "$dedup_count" == "0" && "$staging_count" != "0" ]]; then
    log "[${model}] ERROR: dedupe produced 0 rows from ${staging_count} staging rows"
    return 1
  fi
  return 0
}

drop_staging_tables() {
  local model=$1
  analytics_psql -c "
    DROP TABLE IF EXISTS ${ANALYTICS_SCHEMA}.\"${model}_staging\";
    DROP TABLE IF EXISTS ${ANALYTICS_SCHEMA}.\"${model}_stage_dedup\";
  " >/dev/null 2>&1 || true
}

cleanup_staging() { drop_staging_tables "$1"; }


# ---------------------------------------------------------------------------
# COPY: warehouse → analytics staging
# Uses CSV format (no SET pollution in the pipe).
# ---------------------------------------------------------------------------
copy_window_to_staging() {
  local model=$1 start_ts=$2 end_ts=$3
  wait_for_connection_budget
  # Use a temp file to capture source output so pipe exit codes are independent.
  # A plain pipe masks source_psql failure — if source_psql fails, the pipe
  # still exits 0 because analytics_psql (reading empty stdin) succeeds.
  local tmp_csv
  tmp_csv=$(mktemp)
  if ! source_psql "$WAREHOUSE_HOST" "$WAREHOUSE_PORT" "$WAREHOUSE_USER" \
    "$WAREHOUSE_DB" "$WAREHOUSE_PASSWORD" \
    -c "COPY (
      SELECT *
      FROM ${WAREHOUSE_SCHEMA}.\"${model}\"
      WHERE saved_timestamp >= TIMESTAMP '${start_ts}'
        AND saved_timestamp <  TIMESTAMP '${end_ts}'
    ) TO STDOUT WITH CSV" > "$tmp_csv"; then
    rm -f "$tmp_csv"
    return 1
  fi
  if ! analytics_psql \
    -c "COPY ${ANALYTICS_SCHEMA}.\"${model}_staging\" FROM STDIN WITH CSV" \
    < "$tmp_csv" >/dev/null; then
    rm -f "$tmp_csv"
    return 1
  fi
  rm -f "$tmp_csv"
  return 0
}

# ---------------------------------------------------------------------------
# Apply staging → target (delete old versions, insert new)
# DELETE and INSERT run inside a single transaction so a failure on INSERT
# does not leave the target table with rows permanently deleted.
# Returns: "rows_deleted|rows_inserted|max_saved_timestamp"
# ---------------------------------------------------------------------------
apply_staging() {
  local model=$1
  local result_row rows_deleted=0 rows_inserted=0 max_saved=""

  result_row=$(analytics_psql -qtAX -c "
    BEGIN;

    -- Lock the target table to prevent concurrent modifications
    LOCK TABLE ${ANALYTICS_SCHEMA}.\"${model}\" IN ROW EXCLUSIVE MODE;

    -- Delete stale versions and count them
    WITH d AS (
      DELETE FROM ${ANALYTICS_SCHEMA}.\"${model}\" t
      USING ${ANALYTICS_SCHEMA}.\"${model}_stage_dedup\" s
      WHERE t.uuid = s.uuid
      RETURNING 1
    )
    SELECT COUNT(*) INTO TEMPORARY _del_count FROM d;

    -- Insert new versions and count them
    WITH i AS (
      INSERT INTO ${ANALYTICS_SCHEMA}.\"${model}\"
      SELECT * FROM ${ANALYTICS_SCHEMA}.\"${model}_stage_dedup\"
      RETURNING 1
    )
    SELECT COUNT(*) INTO TEMPORARY _ins_count FROM i;

    -- Return both counts and max saved_timestamp in one row
    SELECT
      (SELECT * FROM _del_count),
      (SELECT * FROM _ins_count),
      MAX(saved_timestamp)::text
    FROM ${ANALYTICS_SCHEMA}.\"${model}_stage_dedup\";

    DROP TABLE IF EXISTS _del_count, _ins_count;
    COMMIT;
  " 2>/dev/null | xargs || echo "")

  if [[ -z "$result_row" ]]; then
    # Transaction failed — attempt rollback (belt and suspenders)
    analytics_psql -c "ROLLBACK;" >/dev/null 2>&1 || true
    return 1
  fi

  # result_row is "deleted  inserted  max_saved" (tab/space separated by psql)
  rows_deleted=$(echo "$result_row" | awk '{print $1}')
  rows_inserted=$(echo "$result_row" | awk '{print $2}')
  max_saved=$(echo "$result_row" | awk '{print $3}')

  rows_deleted="${rows_deleted:-0}"
  rows_inserted="${rows_inserted:-0}"

  printf '%s|%s|%s' "$rows_deleted" "$rows_inserted" "$max_saved"
}

analyze_table() {
  local model=$1
  [[ "$ANALYZE_AFTER_SYNC" != "true" ]] && return 0
  analytics_psql -c "ANALYZE ${ANALYTICS_SCHEMA}.\"${model}\";" >/dev/null
}

# ---------------------------------------------------------------------------
# sync_model_by_saved_timestamp_window
#
# The single sync function used for ALL non-chunked tables.
# Copies rows WHERE saved_timestamp IN [window_start, window_end) directly
# from the warehouse table.  No data_record intermediary, no form name
# lookup — works identically for form tables, entity tables, and multi-form
# union tables.
# ---------------------------------------------------------------------------
sync_model_by_saved_timestamp_window() {
  local model=$1
  local start_ts=""
  local end_ts=""
  local duration=0
  local started_at=""
  local result=""
  local rows_in_staging=0
  local rows_deleted=0
  local rows_inserted=0
  local max_saved=""

  started_at=$(date +%s)
  seed_watermark_if_missing "$model"
  ensure_analytics_indexes "$model"
  mark_sync_started "$model"

  start_ts="$(get_window_start "$model")"
  end_ts="$(get_window_end)"

  log "[WAREHOUSE] [${model}] window sync start=${start_ts} end=${end_ts}"

  if ! init_staging_tables "$model"; then
    log "[WAREHOUSE] [${model}] ERROR: init_staging_tables failed — aborting"
    drop_staging_tables "$model"
    duration=$(( $(date +%s) - started_at ))
    record_metrics "$model" "$start_ts" "$end_ts" 0 0 0 "$duration" "error"
    return 1
  fi

  if ! copy_window_to_staging "$model" "$start_ts" "$end_ts"; then
    log "[WAREHOUSE] [${model}] ERROR: copy failed — aborting"
    drop_staging_tables "$model"
    duration=$(( $(date +%s) - started_at ))
    record_metrics "$model" "$start_ts" "$end_ts" 0 0 0 "$duration" "error"
    return 1
  fi

  rows_in_staging=$(analytics_psql -qtAX -c \
    "SELECT COUNT(*) FROM ${ANALYTICS_SCHEMA}.\"${model}_staging\";" | xargs || echo 0)

  if [[ "$rows_in_staging" != "0" ]]; then
    if dedupe_staging "$model"; then
      if result=$(apply_staging "$model"); then
        IFS='|' read -r rows_deleted rows_inserted max_saved <<< "$result"
        rows_deleted="${rows_deleted:-0}"
        rows_inserted="${rows_inserted:-0}"
      else
        log "[WAREHOUSE] [${model}] ERROR: apply_staging failed — transaction rolled back, no data lost"
      fi
    else
      log "[WAREHOUSE] [${model}] ERROR: dedupe_staging failed — skipping apply, rows not synced"
    fi
  fi

  drop_staging_tables "$model"
  analyze_table "$model"
  duration=$(( $(date +%s) - started_at ))
  mark_sync_complete "$model" "$rows_inserted" "$max_saved"
  record_metrics "$model" "$start_ts" "$end_ts" \
    "$rows_in_staging" "$rows_deleted" "$rows_inserted" "$duration" "ok"
  log "[WAREHOUSE] [${model}] staging=${rows_in_staging}, deleted=${rows_deleted}, inserted=${rows_inserted}, duration=${duration}s"
}

# ---------------------------------------------------------------------------
# sync_model_chunked
#
# Same logic as sync_model_by_saved_timestamp_window but splits the window
# into chunk_minutes-sized pieces.  Used for tables too large to stage in
# one pass.
# ---------------------------------------------------------------------------
sync_model_chunked() {
  local model=$1
  local chunk_minutes=$2
  local global_start=""
  local global_end=""
  local chunk_start=""
  local chunk_end=""
  local rows_in_staging=0
  local rows_deleted=0
  local rows_inserted=0
  local result=""
  local total_staging=0
  local total_deleted=0
  local total_inserted=0
  local max_saved=""
  local started_at=""
  local duration=0

  started_at=$(date +%s)
  seed_watermark_if_missing "$model"
  ensure_analytics_indexes "$model"
  mark_sync_started "$model"

  global_start="$(get_window_start "$model")"
  global_end="$(get_window_end)"
  chunk_start="$global_start"

  log "[WAREHOUSE] [${model}] chunked sync start=${global_start} end=${global_end} chunk=${chunk_minutes}m"

  if ! init_staging_tables "$model"; then
    log "[WAREHOUSE] [${model}] ERROR: init_staging_tables failed — aborting"
    drop_staging_tables "$model"
    return 1
  fi

  while :; do
    chunk_end=$(analytics_psql -qtAX -c "
      SELECT LEAST(
        TIMESTAMP '${global_end}',
        TIMESTAMP '${chunk_start}' + INTERVAL '${chunk_minutes} minutes'
      )::timestamp;
    " | xargs)

    [[ "$chunk_start" == "$chunk_end" ]] && break

    # Explicit error checking — do not rely on set -e inside background subshells.
    if ! reset_staging "$model"; then
      log "[WAREHOUSE] [${model}] ERROR: reset_staging failed on chunk ${chunk_start} → ${chunk_end} — skipping"
      chunk_start="$chunk_end"
      [[ "$chunk_end" == "$global_end" ]] && break || continue
    fi

    if ! copy_window_to_staging "$model" "$chunk_start" "$chunk_end"; then
      log "[WAREHOUSE] [${model}] ERROR: copy failed on chunk ${chunk_start} → ${chunk_end} — skipping"
      cleanup_staging "$model"
      chunk_start="$chunk_end"
      [[ "$chunk_end" == "$global_end" ]] && break || continue
    fi

    rows_in_staging=$(analytics_psql -qtAX -c \
      "SELECT COUNT(*) FROM ${ANALYTICS_SCHEMA}.\"${model}_staging\";" | xargs || echo 0)
    total_staging=$((total_staging + rows_in_staging))
    rows_deleted=0; rows_inserted=0

    if [[ "$rows_in_staging" != "0" ]]; then
      if dedupe_staging "$model"; then
        if result=$(apply_staging "$model"); then
          IFS='|' read -r rows_deleted rows_inserted max_saved <<< "$result"
          rows_deleted="${rows_deleted:-0}"
          rows_inserted="${rows_inserted:-0}"
          total_deleted=$((total_deleted + rows_deleted))
          total_inserted=$((total_inserted + rows_inserted))
        else
          log "[WAREHOUSE] [${model}] ERROR: apply_staging failed on chunk ${chunk_start} → ${chunk_end} — transaction rolled back, no data lost"
        fi
      else
        log "[WAREHOUSE] [${model}] ERROR: dedupe_staging failed on chunk ${chunk_start} → ${chunk_end} — skipping apply"
      fi
    fi

    log "[WAREHOUSE] [${model}] chunk ${chunk_start} → ${chunk_end}: staging=${rows_in_staging}, deleted=${rows_deleted}, inserted=${rows_inserted}"

    [[ "$chunk_end" == "$global_end" ]] && break
    chunk_start="$chunk_end"
  done

  drop_staging_tables "$model"
  analyze_table "$model"
  duration=$(( $(date +%s) - started_at ))
  mark_sync_complete "$model" "$total_inserted" "$max_saved"
  record_metrics "$model" "$global_start" "$global_end" \
    "$total_staging" "$total_deleted" "$total_inserted" "$duration" "ok"
  log "[WAREHOUSE] [${model}] TOTAL staging=${total_staging}, deleted=${total_deleted}, inserted=${total_inserted}, duration=${duration}s"
}

# ---------------------------------------------------------------------------
# sync_full_refresh
#
# Truncates the analytics table and reloads from the warehouse.
# Used only for chp_hierarchy — a multi-table hierarchy join with no
# reliable saved_timestamp on the assembled result.
# ---------------------------------------------------------------------------
sync_full_refresh() {
  local model=$1
  local started_at duration rows_inserted=0 rows_deleted=0 rows_in_staging=0 max_saved=""

  started_at=$(date +%s)
  ensure_analytics_indexes "$model"
  log "[WAREHOUSE] [${model}] full refresh"

  init_staging_tables "$model" || { log "[WAREHOUSE] [${model}] ERROR: init_staging_tables failed"; return 1; }

  wait_for_connection_budget
  source_psql "$WAREHOUSE_HOST" "$WAREHOUSE_PORT" "$WAREHOUSE_USER" \
    "$WAREHOUSE_DB" "$WAREHOUSE_PASSWORD" \
    -c "COPY (SELECT * FROM ${WAREHOUSE_SCHEMA}.\"${model}\") TO STDOUT WITH CSV" \
  | analytics_psql \
    -c "COPY ${ANALYTICS_SCHEMA}.\"${model}_staging\" FROM STDIN WITH CSV" \
    >/dev/null

  rows_in_staging=$(analytics_psql -qtAX -c \
    "SELECT COUNT(*) FROM ${ANALYTICS_SCHEMA}.\"${model}_staging\";" | xargs)

  rows_deleted=$(analytics_psql -qtAX -c "
    WITH d AS (DELETE FROM ${ANALYTICS_SCHEMA}.\"${model}\" RETURNING 1)
    SELECT COUNT(*) FROM d;
  " | xargs)

  rows_inserted=$(analytics_psql -qtAX -c "
    WITH i AS (
      INSERT INTO ${ANALYTICS_SCHEMA}.\"${model}\"
      SELECT * FROM ${ANALYTICS_SCHEMA}.\"${model}_staging\"
      RETURNING saved_timestamp
    )
    SELECT COUNT(*) FROM i;
  " | xargs)

  max_saved=$(analytics_psql -qtAX -c \
    "SELECT MAX(saved_timestamp)::text FROM ${ANALYTICS_SCHEMA}.\"${model}_staging\";" | xargs)

  drop_staging_tables "$model"
  analyze_table "$model"
  duration=$(( $(date +%s) - started_at ))
  mark_sync_complete "$model" "$rows_inserted" "$max_saved"
  record_metrics "$model" "full" "full" \
    "$rows_in_staging" "$rows_deleted" "$rows_inserted" "$duration" "ok"
  log "[WAREHOUSE] [${model}] rows=${rows_inserted}, duration=${duration}s"
}

# ---------------------------------------------------------------------------
# _deleted propagation
#
# Reads data_record for docs flagged _deleted=true in the sync window and
# removes the corresponding rows from all form tables.
# Note: sha_registration is backed by form='sha_insurance' in data_record.
# ---------------------------------------------------------------------------
handle_form_deletes() {
  [[ "$ENABLE_FORM_DELETES" != "true" ]] && return 0

  local start_ts end_ts forms_csv model deleted_count
  start_ts="$(analytics_psql -qtAX -c "
    SELECT COALESCE(
      MAX(last_successful_saved_timestamp) - INTERVAL '${OVERLAP_MINUTES} minutes',
      now() - INTERVAL '${SYNC_LOOKBACK_HOURS} hours'
    )::timestamp
    FROM ${ANALYTICS_SCHEMA}.sync_state
    WHERE table_name = 'data_record';
  " | xargs)"
  end_ts="$(get_window_end)"

  # Build form list for the IN clause.
  # sha_registration rows in data_record have form='sha_insurance'.
  local delete_forms=()
  for m in "${FORM_MODELS[@]}"; do
    if [[ "$m" == "sha_registration" ]]; then
      delete_forms+=("sha_insurance")
    else
      delete_forms+=("$m")
    fi
  done
  forms_csv=$(printf "'%s'," "${delete_forms[@]}"); forms_csv="${forms_csv%,}"

  log "[WAREHOUSE] Applying _deleted records start=${start_ts} end=${end_ts}"

  analytics_psql -c "
    DROP TABLE IF EXISTS ${ANALYTICS_SCHEMA}.deleted_forms_staging;
    CREATE UNLOGGED TABLE ${ANALYTICS_SCHEMA}.deleted_forms_staging (
      uuid text,
      form text
    );
    CREATE INDEX deleted_forms_staging_uuid_idx
      ON ${ANALYTICS_SCHEMA}.deleted_forms_staging (uuid);
  " >/dev/null

  source_psql "$WAREHOUSE_HOST" "$WAREHOUSE_PORT" "$WAREHOUSE_USER" \
    "$WAREHOUSE_DB" "$WAREHOUSE_PASSWORD" \
    -c "COPY (
      SELECT uuid, form
      FROM ${WAREHOUSE_SCHEMA}.data_record
      WHERE saved_timestamp >= TIMESTAMP '${start_ts}'
        AND saved_timestamp <  TIMESTAMP '${end_ts}'
        AND COALESCE(_deleted, false) = true
        AND form = ANY(ARRAY[${forms_csv}])
    ) TO STDOUT WITH CSV" \
  | analytics_psql \
    -c "COPY ${ANALYTICS_SCHEMA}.deleted_forms_staging FROM STDIN WITH CSV" \
    >/dev/null

  for model in "${FORM_MODELS[@]}"; do
    # Map sha_registration back to its data_record form name for the join.
    local dr_form="$model"
    [[ "$model" == "sha_registration" ]] && dr_form="sha_insurance"

    deleted_count=$(analytics_psql -qtAX -c "
      WITH d AS (
        DELETE FROM ${ANALYTICS_SCHEMA}.\"${model}\" t
        USING ${ANALYTICS_SCHEMA}.deleted_forms_staging s
        WHERE s.form = '${dr_form}'
          AND t.uuid = s.uuid
        RETURNING 1
      )
      SELECT COUNT(*) FROM d;
    " | xargs)
    [[ "$deleted_count" != "0" ]] && \
      log "[WAREHOUSE] [${model}] _deleted removed=${deleted_count}"
  done

  analytics_psql -c \
    "DROP TABLE IF EXISTS ${ANALYTICS_SCHEMA}.deleted_forms_staging;" \
    >/dev/null || true
}

# ---------------------------------------------------------------------------
# Run modes
# ---------------------------------------------------------------------------

# Sync all window-sized tables in parallel, then full-refresh tables.
mode_frequent_forms() {
  log "=== MODE frequent_forms (${#WINDOW_MODELS[@]} window tables, parallel=${PARALLEL_JOBS}) ==="
  local _skip="${START_FROM_TABLE:-}"

  for model in "${WINDOW_MODELS[@]}"; do
    if [[ -n "$_skip" ]]; then
      if [[ "$model" == "$_skip" ]]; then
        _skip=""; log "[resume] Resuming from ${model}"
      else
        log "[resume] Skipping ${model}"; continue
      fi
    fi
    while [[ $(jobs -r | wc -l) -ge $PARALLEL_JOBS ]]; do sleep 1; done
    sync_model_by_saved_timestamp_window "$model" &
  done
  wait

  for model in "${FULL_REFRESH_MODELS[@]}"; do
    if [[ -n "$_skip" ]]; then
      [[ "$model" == "$_skip" ]] && _skip="" || { log "[resume] Skipping ${model}"; continue; }
    fi
    sync_full_refresh "$model"
  done

  log "=== frequent_forms complete ==="
}

# Each heavy table has its own mode so cron slots and locks are independent.
mode_heavy_immunization() {
  log "=== MODE heavy_immunization ==="
  local prev="$SYNC_MODE"; SYNC_MODE="${SYNC_MODE:-repair}"
  sync_model_chunked "immunization" "$CHUNK_MINUTES_IMMUNIZATION"
  SYNC_MODE="$prev"
}

mode_heavy_patient_f_client() {
  log "=== MODE heavy_patient_f_client ==="
  local prev="$SYNC_MODE"; SYNC_MODE="${SYNC_MODE:-repair}"
  sync_model_chunked "patient_f_client" "$CHUNK_MINUTES_PATIENT_F_CLIENT"
  SYNC_MODE="$prev"
}

mode_heavy_contact() {
  log "=== MODE heavy_contact ==="
  local prev="$SYNC_MODE"; SYNC_MODE="${SYNC_MODE:-repair}"
  sync_model_chunked "contact" "$CHUNK_MINUTES_CONTACT"
  SYNC_MODE="$prev"
}

mode_heavy_data_record() {
  log "=== MODE heavy_data_record ==="
  sync_model_chunked "data_record" "$CHUNK_MINUTES_DATA_RECORD"
}

mode_heavy_household_visit() {
  log "=== MODE heavy_household_visit ==="
  local prev="$SYNC_MODE"; SYNC_MODE="${SYNC_MODE:-repair}"
  sync_model_chunked "household_visit" "$CHUNK_MINUTES_HOUSEHOLD_VISIT"
  SYNC_MODE="$prev"
}

# Nightly repair: all tables, wider lookback window.
# Runs in repair mode for every table — just a wider window, same queries.
mode_nightly_repair() {
  log "=== MODE nightly_repair (REPAIR_LOOKBACK_HOURS=${REPAIR_LOOKBACK_HOURS}) ==="
  local prev="$SYNC_MODE"; SYNC_MODE=repair
  local _skip="${START_FROM_TABLE:-}"

  # All window tables in parallel
  for model in "${WINDOW_MODELS[@]}"; do
    if [[ -n "$_skip" ]]; then
      if [[ "$model" == "$_skip" ]]; then
        _skip=""; log "[resume] Resuming from ${model}"
      else
        log "[resume] Skipping ${model}"; continue
      fi
    fi
    while [[ $(jobs -r | wc -l) -ge $PARALLEL_JOBS ]]; do sleep 1; done
    sync_model_by_saved_timestamp_window "$model" &
  done
  wait

  # Full refresh tables
  for model in "${FULL_REFRESH_MODELS[@]}"; do
    if [[ -n "$_skip" ]]; then
      [[ "$model" == "$_skip" ]] && _skip="" || { log "[resume] Skipping ${model}"; continue; }
    fi
    sync_full_refresh "$model"
  done

  # Heavy tables sequentially — each checks _skip
  for model in immunization patient_f_client contact data_record household_visit; do
    if [[ -n "$_skip" ]]; then
      if [[ "$model" == "$_skip" ]]; then
        _skip=""; log "[resume] Resuming from ${model}"
      else
        log "[resume] Skipping ${model}"; continue
      fi
    fi
    case "$model" in
      immunization)      sync_model_chunked "$model" "$CHUNK_MINUTES_IMMUNIZATION" ;;
      patient_f_client)  sync_model_chunked "$model" "$CHUNK_MINUTES_PATIENT_F_CLIENT" ;;
      contact)           sync_model_chunked "$model" "$CHUNK_MINUTES_CONTACT" ;;
      data_record)       sync_model_chunked "$model" "$CHUNK_MINUTES_DATA_RECORD" ;;
      household_visit)   sync_model_chunked "$model" "$CHUNK_MINUTES_HOUSEHOLD_VISIT" ;;
    esac
  done

  SYNC_MODE="$prev"
  log "=== nightly_repair complete ==="
}

# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
main() {
  local script_start script_end total_duration lock_key=87234199 lock_acquired

  # Per-mode advisory lock keys — different modes don't block each other.
  case "$RUN_MODE" in
    frequent_forms)        lock_key=87234101 ;;
    heavy_immunization)    lock_key=87234102 ;;
    heavy_patient_f_client) lock_key=87234103 ;;
    heavy_contact)         lock_key=87234104 ;;
    heavy_data_record)     lock_key=87234105 ;;
    heavy_household_visit) lock_key=87234106 ;;
    nightly_repair)        lock_key=87234107 ;;
    *)                     lock_key=87234199 ;;
  esac

  script_start=$(date +%s)
  prepare_metrics_file
  ensure_sync_state_table

  wait_for_connection_budget

  lock_acquired=$(analytics_psql -qtAX -c \
    "SELECT pg_try_advisory_lock(${lock_key});" | xargs)
  if [[ "$lock_acquired" != "t" ]]; then
    log "${RUN_MODE} already running (lock=${lock_key}). Exiting."
    exit 0
  fi
  trap 'analytics_psql -c "SELECT pg_advisory_unlock(${lock_key});" \
    >/dev/null 2>&1 || true' EXIT

  # Resume: set START_FROM_TABLE=<table> to skip all tables before it.
  START_FROM_TABLE="${START_FROM_TABLE:-}"
  if [[ -n "$START_FROM_TABLE" ]]; then
    log "=== RESUME MODE: skipping tables until '${START_FROM_TABLE}' ==="
  fi

  log "=== sync v5 start: run_mode=${RUN_MODE} sync_mode=${SYNC_MODE} ==="

  case "$RUN_MODE" in
    frequent_forms)        mode_frequent_forms ;;
    heavy_immunization)    mode_heavy_immunization ;;
    heavy_patient_f_client) mode_heavy_patient_f_client ;;
    heavy_contact)         mode_heavy_contact ;;
    heavy_data_record)     mode_heavy_data_record ;;
    heavy_household_visit) mode_heavy_household_visit ;;
    nightly_repair)        mode_nightly_repair ;;
    all)
      mode_frequent_forms
      mode_heavy_immunization
      mode_heavy_patient_f_client
      mode_heavy_contact
      mode_heavy_data_record
      mode_heavy_household_visit
      ;;
    *)
      echo "Unknown run_mode: ${RUN_MODE}" >&2
      echo "Valid: frequent_forms | heavy_immunization | heavy_patient_f_client |" >&2
      echo "       heavy_contact | heavy_data_record | heavy_household_visit |" >&2
      echo "       nightly_repair | all" >&2
      exit 2 ;;
  esac

  # Propagate _deleted flags after any run that touches form tables.
  if [[ "$RUN_MODE" != "heavy_data_record" ]]; then
    handle_form_deletes
  fi

  if [[ "$RUN_DBT" == "true" ]]; then
    log "Running dbt"
    cd "$DBT_PROJECT_DIR"
    ${DBT_COMMAND:-dbt run} >> "$LOG_FILE" 2>&1
  fi

  script_end=$(date +%s)
  total_duration=$((script_end - script_start))
  log "=== sync v5 complete: ${total_duration}s ($((total_duration/60))m) ==="
}

main "$@"
