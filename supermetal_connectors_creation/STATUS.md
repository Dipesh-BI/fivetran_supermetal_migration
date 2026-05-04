# Supermetal Connector Creation — Status

Tracks runs of `create_connectors.py`.

## Session: 2026-04-30

### What Was Done
- Discovered and fixed all Supermetal API field names (all snake_case — camelCase silently ignored)
- Fixed MongoDB source payload: `address` (not `host`), `mongodb+srv://` prefix, `replication_type.change_streams.replication_mode.schema_mode`
- Fixed Iceberg sink payload: `spec_version: V3`, `write_mode: {merge_on_read: {}}`, `truncate_table_if_exists`, `target_namespace` as array, `auth.oauth2` structure with scope
- Fixed flush interval placement: `limits.cdc.flush_interval_ms: 1800000`
- Fixed S3 snapshot buffer: `buffer.object_store.url: s3://supermetal-mongo-snapshots` with region via options array
- Fixed parquet settings: Zstd / level 3 / 512MB / V1
- Discovered and implemented Delete → Create → ReInitialize flow via `/api/v1/connector/command/{id}` (singular path)
- Script now fully autonomous — no manual UI deletion needed
- Cloudflare Access: confirmed CF service token must be whitelisted in Zero Trust policy (was getting 302 until SRE fixed)
- Raised S3 bucket "None" UI display issue with Supermetal team (data stored correctly, UI rendering bug)

### Current State of CSV
- 14 Mongo connector records total
- 1 row with `create_now=TRUE`: `cf-collections-core-service` → `mongo-prod-cf-collections-core-service`
- Connector successfully created with all correct settings
- 13 rows still `create_now=FALSE` — pending namespace and sm_connector_name population

### Connector Created This Session
| Connector ID | Database | Namespace | Status |
|---|---|---|---|
| `mongo-prod-cf-collections-core-service` | `cf_collection_core_db` | `nbfc, prod_mongo` | Created ✅ |

### Open Items
1. **S3 bucket UI display bug**: Supermetal UI shows bucket as "None" even though `buffer.object_store.url = s3://supermetal-mongo-snapshots` is stored correctly. Message drafted for Supermetal team.
2. **Remaining 13 connectors**: Need `sm_connector_name` and `namespace` filled in CSV, then set `create_now=TRUE` and run the script.
3. **Run history persistence**: Cannot be cleared via API — Supermetal does not expose a history reset endpoint.

### Next Steps
1. Get Supermetal team response on S3 bucket field format
2. Populate `sm_connector_name` and `namespace` for remaining 13 rows in CSV
3. Set `create_now=TRUE` for next batch and run `python3 create_connectors.py`

## Session: 2026-05-01 (continued — multi-type + multi-catalog support)

### What Was Done
- Added MySQL connector support to `create_connectors.py`:
  - Script branches on `Type` column: `build_mongo_payload()` vs `build_mysql_payload()`
  - MySQL: uses `https://supermetal-mysql.cars24.team`, plain `host` field, no buffer/snapshot block
  - Mongo: unchanged — `mongodb+srv://` prefix, `change_streams` replication, S3 buffer retained
- Added `polaris_catalog` column to `connectors.csv` (column 11):
  - All Mongo rows: `cfspl`; MySQL `catalog_prod` row: `vi`
- Restructured `.env` for multi-catalog Polaris:
  - Per-type Supermetal URLs: `SUPERMETAL_URL_MONGO`, `SUPERMETAL_URL_MYSQL`, `SUPERMETAL_URL_POSTGRES`
  - Per-catalog Polaris creds: `POLARIS_CFSPL_*` (existing) and `POLARIS_VI_*` (new, for Vi entity MySQL)
- `get_polaris_cfg(catalog_key, env)` and `get_supermetal_url(type, env)` added
- CLAUDE.md restructured with per-connector-type rules

### Current CSV State
| Row | Type | create_now | sm_connector_name | polaris_catalog | Ready? |
|---|---|---|---|---|---|
| cf-collections-core-service | Mongo | TRUE | mongo-prod-cf-collections-core-service | cfspl | Already created ✅ |
| catalog_prod | mysql | TRUE | (empty) | vi | No — needs sm_connector_name, namespace |
| 13 other Mongo rows | Mongo | FALSE | (empty) | cfspl | No — needs sm_connector_name, namespace |

### Open Items
1. **MySQL payload verification**: `replication_type.binlog: {}` is a best guess — validate via `POST /api/v1/validate/source` before first run
2. **Vi warehouse name**: assumed `vi` — confirm it matches actual Polaris warehouse name
3. **MySQL sm_connector_name + namespace**: fill in CSV when ready
4. **13 Mongo connectors**: need sm_connector_name and namespace populated

### Next Steps
1. Confirm MySQL payload fields via Supermetal validate/source API
2. Fill `sm_connector_name` and `namespace` for MySQL row, set `create_now=TRUE`
3. Continue populating remaining 13 Mongo rows in batches

<!-- Script-generated run summaries are appended below -->

## Run: 2026-05-01 14:06:04

- Total processed: 1
- Succeeded: 0
- Failed: 0
- Dry-run: 1

  - [DRY-RUN] `mongo-prod-cf-collections-core-service` — None

## Run: 2026-05-01 16:59:52

- Total processed: 1
- Succeeded: 0
- Failed: 0
- Dry-run: 1

  - [DRY-RUN] `mongo-prod-cf-collections-core-service` — None

## Run: 2026-05-01 17:08:49

- Total processed: 2
- Succeeded: 0
- Failed: 0
- Dry-run: 2

  - [DRY-RUN] `mongo-prod-cf-collections-core-service` — None
  - [DRY-RUN] `mysql-prod-service` — None

## Run: 2026-05-01 17:12:59

- Total processed: 2
- Succeeded: 0
- Failed: 0
- Dry-run: 2

  - [DRY-RUN] `mongo-prod-cf-collections-core-service` — None
  - [DRY-RUN] `mysql-prod-service` — None

## Run: 2026-05-01 17:18:20

- Total processed: 2
- Succeeded: 0
- Failed: 0
- Dry-run: 2

  - [DRY-RUN] `mongo-prod-cf-collections-core-service` — None
  - [DRY-RUN] `mysql-prod-service` — None

## Run: 2026-05-01 17:21:04

- Total processed: 1
- Succeeded: 1
- Failed: 0
- Dry-run: 0

  - [OK] `mysql-prod-service` — 200

## Run: 2026-05-01 19:10:17

- Total processed: 1
- Succeeded: 0
- Failed: 0
- Dry-run: 1

  - [DRY-RUN] `mysql-prod-fin-lead-service` — None

## Run: 2026-05-01 19:10:54

- Total processed: 1
- Succeeded: 1
- Failed: 0
- Dry-run: 0

  - [OK] `mysql-prod-fin-lead-service` — 200

## Run: 2026-05-04 11:53:56

- Total processed: 0
- Succeeded: 0
- Failed: 0
- Dry-run: 0


## Run: 2026-05-04 11:54:20

- Total processed: 1
- Succeeded: 0
- Failed: 0
- Dry-run: 1

  - [DRY-RUN] `mysql-prod-fin-lead-service` — None

## Run: 2026-05-04 12:20:57

- Total processed: 1
- Succeeded: 0
- Failed: 0
- Dry-run: 1

  - [DRY-RUN] `mysql-prod-fin-lead-service` — None

## Run: 2026-05-04 13:18:18

- Total processed: 0
- Succeeded: 0
- Failed: 0
- Dry-run: 0


## Run: 2026-05-04 13:20:20

- Total processed: 1
- Succeeded: 1
- Failed: 0
- Dry-run: 0

  - [OK] `mongo-prod-cf-credit` — 200
