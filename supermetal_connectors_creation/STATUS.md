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

<!-- Script-generated run summaries are appended below -->

## Run: 2026-05-01 14:06:04

- Total processed: 1
- Succeeded: 0
- Failed: 0
- Dry-run: 1

  - [DRY-RUN] `mongo-prod-cf-collections-core-service` — None
