# AfyaBi Analytics Pipeline

Incremental sync pipeline for community health data. Copies new rows from the source
warehouse into partitioned analytics tables every hour, using `saved_timestamp` as a
high-water mark and partitioning by `reported` date.

**Source schema is NEVER modified.** Read-only SELECT only.

## Architecture

```
SOURCE DATABASE                      TARGET DATABASE
┌─────────────────┐   COPY (hourly)  ┌──────────────────────────┐
│ v1.* / afyabi.* │ ───────────────▶ │ afyabi.*                 │
│ (21 tables)     │  SELECT WHERE    │  ├── immunization         │
│                 │  saved_timestamp │  │   ├── _2024_01         │
│ dbt manages     │  > high_water    │  │   ├── _2024_02         │
│ these tables    │                  │  │   └── ...              │
│                 │                  │  ├── u5_assessment        │
│ NEVER MODIFIED  │                  │  │   ├── _2024_01         │
│ by this pipeline│                  │  │   └── ...              │
└─────────────────┘                  │  └── patient_f_client     │
                                     │      (upsert by uuid)     │
                                     │                           │
                                     │ pipeline.*                │
                                     │  ├── watermarks           │
                                     │  ├── sync_log             │
                                     │  └── partition_registry   │
                                     └──────────────────────────┘
```

## Quick Start

```bash
cp .env.example .env
nano .env                            # set source + target credentials
source .env
./scripts/deploy.sh --init           # creates tables + runs initial full load
crontab scripts/crontab.example      # schedule hourly sync
```

## How Sync Works

1. Read high-water mark from `pipeline.watermarks` (last `saved_timestamp` synced)
2. `SELECT * FROM source WHERE saved_timestamp > high_water_mark`
3. COPY into target (Postgres routes to partition by `reported`)
4. Update high-water mark

**Entity tables** (patient, household, contact): upsert via `ON CONFLICT (uuid) DO UPDATE`
**Service tables** (immunization, assessments, etc.): append-only INSERT

## Commands

```bash
./scripts/incremental_sync.sh                     # sync all tables (incremental)
./scripts/incremental_sync.sh --table immunization # sync one table
./scripts/incremental_sync.sh --full-reload        # reload everything from scratch
./scripts/health_check.sh                          # check pipeline health
./scripts/setup_tables.sh                          # recreate target tables
./scripts/setup_tables.sh --table new_table        # add a new table
```

## Tables (21)

| Category | Tables | Sync Strategy | Partitioned |
|----------|--------|---------------|-------------|
| entity | patient_f_client, household, contact | Upsert by uuid | No |
| record | data_record | Append-only | By reported |
| service | 17 clinical form tables | Append-only | By reported |

## Monitoring

```sql
-- Sync freshness
SELECT * FROM pipeline.check_sync_freshness();

-- Recent syncs
SELECT * FROM pipeline.sync_log ORDER BY started_at DESC LIMIT 20;

-- Watermarks
SELECT * FROM pipeline.watermarks;

-- Data in partitions
SELECT tableoid::regclass, COUNT(*) FROM afyabi.immunization GROUP BY 1 ORDER BY 1;
```
