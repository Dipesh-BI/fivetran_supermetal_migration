# CLAUDE.md - Pipeline 2 Instructions

## Overall Goal
Create multiple new connectors in Supermetal using its API based on the data in the provided CSV file.

## Scope of This Pipeline
- Read `connectors.csv`
- Filter records where `create_now` flag is TRUE
- For each qualifying record, create a connector via API
- Connector types supported: MongoDB, PostgreSQL, MySQL (current CSV is all Mongo)
- Credentials (hostname, username, password, database, etc.) are in the CSV

## Script
Main script: `create_connectors.py`

Usage:
```bash
python3 create_connectors.py --dry-run   # preview payloads, no API calls
python3 create_connectors.py             # delete existing + create fresh + reinitialize
```

The script automatically: **Delete → Create → ReInitialize** for every connector, so no manual deletion from UI is needed.

Management script: `manage_connectors.py` — read/edit existing connectors across all 3 APIs.

```bash
python3 manage_connectors.py status                                  # ping mongo/postgres/mysql APIs
python3 manage_connectors.py status <connector_id> [--api ...] [--raw]   # current state of one connector
python3 manage_connectors.py list  [--api mongo|postgres|mysql]      # list connectors on one API
python3 manage_connectors.py info  <connector_id> [--api ...]        # full config for one connector
python3 manage_connectors.py restart      <connector_id> [--api ...]  # POST command=Restart
python3 manage_connectors.py reinitialize <connector_id> [--api ...]  # POST command=ReIntialize
python3 manage_connectors.py edit  <connector_id> --set path=value \
        --apply restart|reinitialize [--api ...] [--dry-run]         # GET → mutate → PATCH → command
```
Edit flow always GETs the current config first so PATCH preserves unrelated fields. Values after `=` parse as JSON (booleans/numbers/arrays) with string fallback.

Only `info` writes a CSV — every call appends one flattened row to `output/connector_info.csv` (gitignored). Cols: `timestamp,api,id,name,source_kind,source_address,source_user,source_database,source_replication,skip_snapshot,sink_kind,sink_namespace,spec_version,write_mode,truncate,parquet_compression,parquet_target_size_mb,buffer_url,cdc_flush_interval_ms,disabled,state,status,run_id,created_at`. Other commands (`status`, `list`, `restart`, `reinitialize`, `edit`) only print to stdout — no CSV side effect.

## CSV Columns Required
`Service_name, Database Name, Host_name, Type, Port, Data Team user, Data Team Password, create_now, namespace, sm_connector_name`

- `create_now`: set to TRUE to include a row in the run
- `namespace`: two comma-separated words (e.g. `cfspl,cc_lead_capture_service`) — sent as array to API
- `sm_connector_name`: exact connector name to use (e.g. `mongo-prod-cf-collections-core-service`) — also used (slugified) as connector ID

## API Reference

Auth headers (from `supermetal.env`):
- `CF-Access-Client-Id`
- `CF-Access-Client-Secret`
- `Authorization: Bearer <PASSPHRASE>`

Key endpoints — **note: plural vs singular path matters**:
- `POST  /api/v1/connectors/{id}` — create connector (plural)
- `GET   /api/v1/connectors/{id}` — get connector (plural)
- `PATCH /api/v1/connectors/{id}` — update connector (plural)
- `POST  /api/v1/connector/command/{id}` — send command (singular): `Delete`, `Start`, `Stop`, `Restart`, `ReIntialize`
- `POST  /api/v1/validate/buffer` — validate buffer config
- `POST  /api/v1/validate/source` — validate source config
- `POST  /api/v1/validate/sink` — validate sink config

Source types: `mongo | postgres | mysql | sqlserver | oracle | file_source`
Sink types: `iceberg | postgres | clickhouse | snowflake | materialize | kafka | databricks | webhook`

## Rules for Making Connectors
- Flush interval: always > 1200000 ms — stored in `limits.cdc.flush_interval_ms` (script uses 1800000)
- For MySQL/Postgres: host must be read replica (hostname should suggest it)
- Connector name = value from `sm_connector_name` column in CSV
- Connector ID = slugified `sm_connector_name`
- Namespace = from `namespace` CSV column, split by comma into array
- Iceberg spec version: `V3` (field: `sink.iceberg.spec_version`)
- Polaris (Iceberg catalog) creds in `polaris.env` — include `scope: PRINCIPAL_ROLE:ALL`
- S3 snapshot bucket for Mongo: `supermetal-mongo-snapshots`, region `ap-south-1`
- Supermetal API creds in `supermetal.env`
- `truncate_table_if_exists: true`
- Write mode: `{"merge_on_read": {}}` (field: `sink.iceberg.write_mode`)
- Mongo address prefix: `mongodb+srv://`
- Replication mode for Mongo: `schema_mode` (API enum value) = "Schema Mode" in UI
- Type conversions: omit — API defaults are fine
- Parquet: `compression: Zstd`, `compression_level: 3`, `target_file_size_mb: 512`, `version: V1`

## Known API Field Names (all snake_case)
All Supermetal API fields are snake_case. camelCase is silently ignored. Key learnings:

| Correct field | Wrong (silently ignored) |
|---|---|
| `sink.iceberg.spec_version` | `writeOptions.specVersion` |
| `limits.cdc.flush_interval_ms` | `flushInterval` in iceberg |
| `truncate_table_if_exists` | `truncate_if_exists` |
| `type_conversion` (singular) | `type_conversions` |
| `sink.iceberg.catalog.rest.auth.oauth2` | `authentication.oauth2` |
| `auth.oauth2.token_endpoint` | `tokenEndpoint` |
| `auth.oauth2.client_id` | `clientId` |
| `auth.oauth2.client_secret` | `clientSecret` |
| `buffer.object_store.url` | `snapshotStorage` |
| `source.mongo.connection.address` | `host` |
| `sink.iceberg.target_namespace` (array) | `targetNamespace` (string) |

## Known UI vs API Quirks
- **Replication mode**: API `schema_mode` = UI "Schema Mode", API `schemaless_mode` = UI "Schemaless Mode"
- **S3 bucket**: UI shows "None" for bucket name even when `buffer.object_store.url = s3://bucket` is set correctly — this is a Supermetal UI rendering bug, data is stored correctly
- **Run history**: Ties to connector ID. Script now uses Delete command before Create to get a fresh `run_id`
- **POST vs PATCH**: POST to same connector ID without deleting first updates the run but UI shows old config — always delete first
- **Parquet defaults**: Send `parquet: {}` to get API defaults; omitting leaves it null in UI

## Important Rules
- Never hardcode passwords — read only from CSV at runtime
- Log every attempt with row details (without exposing full password)
- Save successful responses and errors in `output/` folder as `{connector_id}_success.json` / `{connector_id}_error.json`
- Always update `STATUS.md` at the end of a session
- Update CLAUDE.md after every prompt

## Before Starting Work, Always Read
- This file (CLAUDE.md)
- `STATUS.md`
- The input CSV

## Style
- Clean, well-commented, production-ready Python
- Modular: separate CSV reader, config builder, API client, logger functions
- Proper error handling and retries (3 attempts, backoff on 5xx)

You are now working inside the Supermetal connector creation pipeline.
