# Fivetran → Iceberg/Polaris Migration Pipeline

## Purpose

Replace all active Fivetran-managed Snowflake tables with VIEWs of the same name pointing to Apache Iceberg tables in S3 managed by Apache Polaris. **Fivetran deprecates 2026-04-28.** Downstream consumers (dbt, BI, APIs) see zero schema change.

New ETL replacing Fivetran:
- **Supermetal** → prod DB tables (MySQL/Postgres sources)
- **DLT Hub** → third-party tools (HubSpot, Salesforce)

---

## Accounts & Polaris Catalogs

| Snowflake Account | Polaris Catalog |
|---|---|
| CSPL | `DP_POLARIS_CSPL` |
| CFSPL | `DP_POLARIS_CFSPL` |

Inventory table lives in **CSPL** account:
`SNOWFLAKE_MANAGER.DATA_ENGG_JOBS.snowflake_migrated_tables_final_mapping`

Filter: `source='FIVETRAN' AND status='ACTIVE' AND primary_refresh_strategy != 'NO MODIFICATIONS' AND REFRESH_PATTERN != 'NO MODIFICATIONS (30 DAYS)'`

---

## Metadata Column Translation (NEVER SKIP)

| Fivetran (Snowflake) | Iceberg (Polaris) |
|---|---|
| `_fivetran_deleted BOOLEAN` | `_sm_deleted TINYINT` |
| `_fivetran_synced TIMESTAMP_TZ` | `_sm_version BIGINT` (epoch ms) |

**Fivetran → Iceberg** (gap fill INSERT/MERGE):
```sql
CASE WHEN _fivetran_deleted THEN 1 ELSE 0 END AS _sm_deleted
DATE_PART('epoch_millisecond', _fivetran_synced) AS _sm_version
```

**Iceberg → Fivetran** (VIEW DDL — must appear in every view):
```sql
CASE WHEN _sm_deleted = 1 THEN TRUE ELSE FALSE END AS _fivetran_deleted
TO_TIMESTAMP_TZ(_sm_version / 1000.0) AS _fivetran_synced
```

**Every view MUST expose `_fivetran_deleted` and `_fivetran_synced` under those exact names.** Removing these aliases will break dbt models and BI dashboards immediately.

---

## Data Gap Fill Strategies

| ETL Source | Data Gap | Strategy |
|---|---|---|
| **DLT Hub** (HubSpot, Salesforce) | No historical data before sync start | `INSERT` Snowflake rows whose PK is absent from Iceberg |
| **Supermetal** (prod DBs) | Soft-deleted rows (`_fivetran_deleted=TRUE`) + CDC rows | `MERGE` on `primary_key`; source = soft-deleted rows from Snowflake |

`primary_key` column in the mapping table may be comma-separated for composite PKs.

---

## Per-Table Pipeline

1. Check Iceberg table exists in Polaris (SKIP if missing — ETL hasn't synced yet)
2. `CREATE TABLE {table}_backup_fivetran CLONE {table}` (zero-copy, instant)
3. Schema diff: compare Snowflake vs Iceberg columns, build cast mapping
4. Gap fill: INSERT (DLT Hub) or MERGE (Supermetal) missing rows into Iceberg
5. Row count validation: alert if Iceberg < 95% of Snowflake backup
6. `CREATE OR REPLACE VIEW {table} AS SELECT ... FROM {polaris_catalog}.{ns}.{table}`
7. Smoke test: verify `_fivetran_deleted`, `_fivetran_synced` columns work correctly

---

## Running the Pipeline

```bash
# Install dependencies
pip install -e ".[dev]"

# Dry run (schema analysis only, no writes)
python scripts/run_migration.py --dry-run

# Full run (resumes from checkpoint automatically)
python scripts/run_migration.py --concurrency 8

# One account only
python scripts/run_migration.py --account CFSPL --concurrency 4

# Single table
python scripts/run_migration.py --table "CSPL|MYDB|PUBLIC|ORDERS"

# Force DuckDB fallback (if Polaris is read-only from Snowflake)
python scripts/run_migration.py --force-duckdb

# View creation only (gap fill already done separately)
python scripts/run_migration.py --skip-data-gap

# Generate report
python scripts/generate_report.py --output reports/
```

---

## Rollback

```bash
# Single table
python scripts/rollback.py --table "CSPL|MYDB|PUBLIC|ORDERS"

# All tables for one account
python scripts/rollback.py --account CSPL

# Only failed tables
python scripts/rollback.py --status FAILED

# Dry run (preview only)
python scripts/rollback.py --all --dry-run
```

Rollback: `DROP VIEW {table}` → `CREATE TABLE {table} CLONE {table}_backup_fivetran`

---

## Checkpoint / Resume

State is in `checkpoints/checkpoint.db` (SQLite, WAL mode).
- Re-run `run_migration.py` any time — SUCCESS tables are skipped automatically.
- Single table retry: `--table "ACCT|DB|SCHEMA|TABLE"`
- Full restart: `--reset` (deletes checkpoint — use with caution)

---

## Critical Constraints

- **Do NOT drop `_backup_fivetran` clones for 30 days post-migration.** They are the rollback path.
- **Do NOT remove `_fivetran_deleted` / `_fivetran_synced` aliases from any view.** Downstream consumers depend on them.
- **Do NOT run `--reset` while a migration is in progress.** Concurrent writers will corrupt the checkpoint.
- **Concurrency > 16** requires verifying Snowflake warehouse credit burn rate first.

---

## Day-1 Checklist (Must Complete Before Running Automation)

- [ ] Run `sql/00_get_inventory.sql` → confirm mapping table column names, update `config/settings.yaml` `inventory:` section
- [ ] Run U2 DML test in `sql/01_day1_unknowns.sql` → if read-only error, set `force_duckdb_fallback: true` in `config/settings.yaml`
- [ ] Run `SHOW SCHEMAS IN DATABASE DP_POLARIS_CSPL` → confirm namespace format matches mapping table
- [ ] Confirm ETL source classifier (Supermetal vs DLT Hub) — column name or pattern rule
- [ ] Run `--dry-run` on 5 pilot tables and verify output

---

## Required Environment Variables

```
CSPL_SNOWFLAKE_ACCOUNT    e.g. dg38387.ap-south-1.aws
CSPL_SNOWFLAKE_USER
CSPL_SNOWFLAKE_PASSWORD
CFSPL_SNOWFLAKE_ACCOUNT   e.g. qh82848.ap-south-1.aws
CFSPL_SNOWFLAKE_USER
CFSPL_SNOWFLAKE_PASSWORD
POLARIS_REST_URI           e.g. https://polaris.example.com/api/catalog
POLARIS_CREDENTIAL         client_id:client_secret
POLARIS_WAREHOUSE          warehouse name in Polaris
AWS_ACCESS_KEY_ID          (for DuckDB fallback S3 reads)
AWS_SECRET_ACCESS_KEY
AWS_REGION                 default: ap-south-1
```

---

## Key Files

| File | Purpose |
|---|---|
| `src/pipeline.py` | Main orchestrator with `ThreadPoolExecutor` |
| `src/schema_analyzer.py` | Column diff + cast builder |
| `src/data_gap_filler.py` | INSERT/MERGE + DuckDB/pyiceberg fallback |
| `src/view_creator.py` | View DDL builder + executor |
| `src/checkpoint.py` | SQLite WAL-mode state store |
| `sql/06_create_view.sql` | View DDL template (reference) |
| `sql/01_day1_unknowns.sql` | Day-1 verification queries |
| `scripts/rollback.py` | Per-table and bulk rollback |
| `config/settings.yaml` | All tunable parameters |

---

## Known Gaps / Edge Cases to Watch

1. **Tables where Iceberg doesn't exist yet** — pipeline SKIPs them and logs. Retry daily until ETL catches up.
2. **Composite PKs** — `primary_key` column may be `"col1,col2"`. `SchemaAnalyzer` splits on comma.
3. **Boolean vs TINYINT in Iceberg** — `_sm_deleted` may be BOOLEAN in some writers. `SchemaAnalyzer` handles both.
4. **Large tables** — run `sql/01_day1_unknowns.sql` large-table query and schedule top-20 first.
5. **Fivetran still writing during migration** — the gap between backup time and Fivetran cutoff may leave a small window of duplicate rows. A final incremental delta merge just before Day-7 cutover eliminates this.
6. **`_backup_fivetran` name collision** — `pipeline.py` checks for existing backup before cloning.
