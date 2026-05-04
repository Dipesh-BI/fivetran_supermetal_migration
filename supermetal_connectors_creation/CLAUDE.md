# CLAUDE.md - Pipeline 1: Supermetal Connector Creation

## Overall Goal
Create Supermetal connectors from `connectors.csv` that replicate source databases into Apache Iceberg tables via Polaris Catalog.

## Script
Main script: `create_connectors.py`

```bash
python3 create_connectors.py --dry-run              # preview payloads, no API calls
python3 create_connectors.py                        # delete existing + create fresh + reinitialize
python3 create_connectors.py --test-connection mongo   # test auth for Mongo endpoint
python3 create_connectors.py --test-connection mysql   # test auth for MySQL endpoint
```

The script automatically runs **Delete → Create → ReInitialize** for every connector. No manual deletion from UI needed.

## CSV Columns
`Service_name, Database Name, Host_name, Type, Port, Data Team user, Data Team Password, create_now, namespace, sm_connector_name, polaris_catalog`

| Column | Purpose |
|---|---|
| `Type` | `Mongo` or `mysql` (case-insensitive) — drives URL and payload shape |
| `create_now` | Set to `TRUE` to include in the run |
| `namespace` | Comma-separated Iceberg namespace array (e.g. `nbfc, prod_mongo`) |
| `sm_connector_name` | Exact connector name → also slugified as connector ID |
| `polaris_catalog` | Which Polaris catalog to use (e.g. `cfspl`, `vi`) — drives which creds are picked from `.env` |

## Config in `.env`
- **Supermetal URLs**: `SUPERMETAL_URL_MONGO`, `SUPERMETAL_URL_MYSQL`, `SUPERMETAL_URL_POSTGRES`
- **Cloudflare Access**: `CLOUDFLARE_CLIENT_ID`, `CLOUDFARE_SECRET`
- **Auth token**: `PASSPHRASE` (Bearer token)
- **Polaris shared**: `POLARIS_URI`, `POLARIS_TOKEN_ENDPOINT`
- **Polaris per-catalog**: `POLARIS_{CATALOG}_WAREHOUSE`, `POLARIS_{CATALOG}_CLIENT_ID`, `POLARIS_{CATALOG}_CLIENT_SECRET`, `POLARIS_{CATALOG}_SCOPE`
  - Catalog `cfspl` → CFSPL warehouse (Mongo connectors, CF entity)
  - Catalog `vi` → Vi warehouse (MySQL connectors, Vi entity)

## API Reference

Auth headers (all requests):
- `CF-Access-Client-Id` + `CF-Access-Client-Secret`
- `Authorization: Bearer <PASSPHRASE>`

Key endpoints — **plural vs singular path matters**:
- `POST  /api/v1/connectors/{id}` — create connector (plural)
- `GET   /api/v1/connectors/{id}` — get connector (plural)
- `PATCH /api/v1/connectors/{id}` — update connector (plural)
- `POST  /api/v1/connector/command/{id}` — send command (singular): `Delete`, `Start`, `Stop`, `Restart`, `ReIntialize`
- `POST  /api/v1/validate/source` — validate source config
- `POST  /api/v1/validate/sink` — validate sink config
- `POST  /api/v1/validate/buffer` — validate buffer config

---

## Rules: Common to All Connector Types

- Flush interval: always > 1200000 ms → `limits.cdc.flush_interval_ms: 1800000`
- Connector name = `sm_connector_name` column; connector ID = slugified name
- Namespace = `namespace` column split by comma into array
- Polaris credentials selected by `polaris_catalog` column value
- All API fields are **snake_case** — camelCase is silently ignored
- `truncate_table_if_exists: true`
- Iceberg write mode: `{"merge_on_read": {}}`
- Migration strategy (Schema Evolution → Add): `{"allowed": ["Add"]}` — required for all connector types
- Iceberg spec version: `V2`
- Parquet: `compression: Zstd`, `compression_level: 3`, `target_file_size_mb: 512`, `version: V1`
- Polaris scope: `PRINCIPAL_ROLE:ALL`

---

## Rules: MongoDB Connectors

- **Supermetal endpoint**: `https://supermetal-mongo.cars24.team` (`SUPERMETAL_URL_MONGO`)
- **Polaris catalog**: `cfspl`
- **Source address**: prefix hostname with `mongodb+srv://`
- **Source field**: `connection.address` (not `host`)
- **Replication**: `replication_type.change_streams.replication_mode.schema_mode: {}` → "Schema Mode" in UI
- **Snapshot/S3**: object_store is nested inside `schema_mode` (not a top-level `buffer` field)
- Options format: `[{"name": "region", "value": "ap-south-1"}]` (object array, not nested arrays)
- `flatten_body: true` required in mongo source
- AWS credentials NOT passed — Supermetal's IAM role accesses the bucket directly

Source payload shape:
```json
{
  "mongo": {
    "connection": {
      "address": "mongodb+srv://<hostname>",
      "port": 27017,
      "user": "...",
      "password": "...",
      "database": "..."
    },
    "flatten_body": true,
    "replication_type": {
      "change_streams": {
        "replication_mode": {
          "schema_mode": {
            "object_store": {
              "url": "s3://supermetal-mongo-snapshots",
              "options": [{"name": "region", "value": "ap-south-1"}]
            }
          }
        }
      }
    }
  }
}
```

---

## Rules: MySQL Connectors

- **Supermetal endpoint**: `https://supermetal-mysql.cars24.team` (`SUPERMETAL_URL_MYSQL`)
- **Polaris catalog**: `vi`
- **Source address**: plain `host` field (no protocol prefix)
- **Host must be a read replica** (verify hostname convention)
- **Replication**: `replication_type.binlog: {}` — verify exact field name via `POST /api/v1/validate/source` before first run
- **No buffer block** — MySQL uses binlog CDC, no object store snapshot needed

Source payload shape (TBD — validate via API before first run):
```json
{
  "mysql": {
    "connection": {
      "host": "<hostname>",
      "port": 3306,
      "user": "...",
      "password": "...",
      "database": "..."
    },
    "replication_type": {"binlog": {}}
  }
}
```

---

## Known API Field Names (all snake_case)

| Correct field | Wrong (silently ignored) |
|---|---|
| `sink.iceberg.spec_version` | `writeOptions.specVersion` |
| `limits.cdc.flush_interval_ms` | `flushInterval` in iceberg block |
| `truncate_table_if_exists` | `truncate_if_exists` |
| `type_conversion` (singular) | `type_conversions` |
| `sink.iceberg.catalog.rest.auth.oauth2` | `authentication.oauth2` |
| `auth.oauth2.token_endpoint` | `tokenEndpoint` |
| `auth.oauth2.client_id` | `clientId` |
| `auth.oauth2.client_secret` | `clientSecret` |
| `source.mongo.replication_type.change_streams.replication_mode.schema_mode.object_store` | top-level `buffer.object_store` |
| `source.mongo.connection.address` | `host` (for Mongo) |
| `sink.iceberg.target_namespace` (array) | `targetNamespace` (string) |

## Known UI vs API Quirks
- **Replication mode**: API `schema_mode` = UI "Schema Mode"; API `schemaless_mode` = UI "Schemaless Mode"
- **S3 bucket**: UI shows "None" even when `buffer.object_store.url = s3://bucket` is set correctly — Supermetal UI rendering bug, data stored correctly
- **Run history**: Tied to connector ID. Script uses Delete before Create for fresh `run_id`
- **POST vs PATCH**: POST to same ID without deleting first updates config but UI may show stale state — always delete first
- **Parquet defaults**: Send `parquet: {}` to get API defaults; omitting leaves fields null in UI
- **ReInitialize spelling**: Must be `"ReIntialize"` (Supermetal's typo — capital I, one i missing)

## Important Rules
- Never hardcode passwords — read only from CSV at runtime
- Log every attempt with row details (without exposing full password)
- Save responses to `output/{connector_id}_success.json` or `output/{connector_id}_error.json`
- Always update `STATUS.md` at end of session
- Update this CLAUDE.md after every session

## Before Starting Work
Always read: this file → `STATUS.md` → `connectors.csv`
