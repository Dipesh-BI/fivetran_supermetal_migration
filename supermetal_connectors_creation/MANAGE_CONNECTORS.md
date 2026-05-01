# manage_connectors.py

Read and modify existing Supermetal connectors across the three API endpoints (mongo, postgres, mysql). Companion to `create_connectors.py` — that one creates from CSV, this one inspects and edits what's already running.

## Prerequisites

- Root `../.env` with `SUPERMETAL_URL`, `PASSPHRASE`, `CLOUDFLARE_CLIENT_ID`, `CLOUDFARE_SECRET` (typo preserved). Same auth works for all 3 product endpoints — URLs are hardcoded in the script.
- Run from this directory (`supermetal_connectors_creation/`) so the `from create_connectors import ...` works.
- `python3` with `requests` + `urllib3` (already used by `create_connectors.py`).

## Subcommands

| Command | Purpose | API call |
|---|---|---|
| `status` | Ping all 3 APIs | `GET /api/v1/connectors` ×3 |
| `status <id\|name>` | Current state of one connector | `GET /api/v1/connectors` (filter client-side) |
| `list` | Compact table of all connectors on one API | `GET /api/v1/connectors` |
| `info <id>` | Full structured config + status | `GET /api/v1/connectors/{id}` |
| `restart <id>` | Bounce process, keep run history | `POST /api/v1/connector/command/{id}` body `{"command":"Restart"}` |
| `reinitialize <id>` | Fresh `run_id`, re-snapshot | `POST /api/v1/connector/command/{id}` body `{"command":"ReIntialize"}` |
| `edit <id>` | PATCH fields then restart or reinitialize | `GET → PATCH → POST command` |

Common flags: `--api {mongo,postgres,mysql}` (default `mongo`), `--raw` (dump full JSON instead of structured view; supported by `status <id>`, `list`, `info`).

## Examples

### `status` — health of all three APIs

```bash
python3 manage_connectors.py status
```

```
API        Result       Connectors   Latency
------------------------------------------------
mongo      HTTP 200     3            307 ms
postgres   HTTP 200     0            284 ms
mysql      HTTP 200     0            288 ms
```

### `status <key>` — one connector's current state

Accepts either the immutable `id` or the editable `name`.

```bash
python3 manage_connectors.py status sm3c2drtqzmp --api mongo
python3 manage_connectors.py status prod_mongo_cf_credit --api mongo
```

```
  id           : sm3c2drtqzmp
  name         : prod_mongo_cf_credit
  database     : cf_credit
  state        : snapshot
  status       : start
  run_id       : 019de20d-1362-76e2-9f8f-2a7d6ddfa9bb
  created_at   : 2026-04-29T12:42:42.234Z
  disabled     : False
```

If the connector is failed, the first 10 lines of the failure reason are printed below the block. `--raw` dumps the full envelope.

### `list` — compact table

```bash
python3 manage_connectors.py list --api mongo
```

```
ID                                      NAME                                         DATABASE               STATE     STATUS  DISABLED
--------------------------------------------------------------------------------------------------------------------------------------
mongo-prod-cf-collections-core-service  mongo-prod-cf-collections-core-service-test  cf_collection_core_db  complete  failed  False
sm3c2drtqzmp                            prod_mongo_cf_credit                         cf_credit              snapshot  start   False
smh4vt9z8ss6                            prod_mongo_risk_db                           risk_db                realtime  start   False
```

### `info <id>` — structured deep view + CSV append

```bash
python3 manage_connectors.py info mongo-prod-cf-collections-core-service --api mongo
```

Sections printed: `Identity`, `Status` (with failure reason if any), `Source`, `Sink`, `Buffer`, `Limits`. Use `--raw` to dump full JSON.

**Side effect:** appends one flattened row to `output/connector_info.csv`. Header written on first call; subsequent calls append. This is the only subcommand that writes a CSV.

CSV columns:
```
timestamp, api, id, name, source_kind, source_address, source_user, source_database,
source_replication, skip_snapshot, sink_kind, sink_namespace, spec_version, write_mode,
truncate, parquet_compression, parquet_target_size_mb, buffer_url, cdc_flush_interval_ms,
disabled, state, status, run_id, created_at
```

### `restart <id>` and `reinitialize <id>`

```bash
python3 manage_connectors.py restart      sm3c2drtqzmp --api mongo
python3 manage_connectors.py reinitialize mongo-prod-cf-collections-core-service --api mongo
```

- `restart` → bounces the process. Same `run_id`, same snapshot state, run history preserved. Use after a transient failure.
- `reinitialize` → fresh `run_id`, re-snapshots from scratch. Use after schema/source changes (target namespace, replication mode, source connection, write mode, spec version) or when run history is in a bad state.

### `edit <id>` — PATCH fields, then restart or reinitialize

Shape:
```
edit <connector_id> --set <path>=<value> [--set ...] --apply restart|reinitialize [--dry-run]
```

The flow is:
1. `GET /api/v1/connectors/{id}` to get current config (so PATCH preserves untouched fields).
2. Unwrap the `connector` block from the response envelope (PATCH takes the inner shape, same as create).
3. Apply each `--set path=value` mutation. Paths are dot-separated; values parse as JSON (booleans, numbers, arrays) and fall back to string.
4. `PATCH /api/v1/connectors/{id}` with the mutated config.
5. `POST /api/v1/connector/command/{id}` with `Restart` or `ReIntialize` (per `--apply`).

**Always preview first:**
```bash
python3 manage_connectors.py edit mongo-prod-cf-collections-core-service \
    --set limits.cdc.flush_interval_ms=1800000 \
    --apply reinitialize --dry-run
```

**Real examples:**

Bump flush interval:
```bash
python3 manage_connectors.py edit mongo-prod-cf-collections-core-service \
    --set limits.cdc.flush_interval_ms=1800000 \
    --apply reinitialize
```

Disable a connector (boolean):
```bash
python3 manage_connectors.py edit sm3c2drtqzmp --set disabled=true --apply restart
```

Change target namespace (array):
```bash
python3 manage_connectors.py edit sm3c2drtqzmp \
    --set 'sink.iceberg.target_namespace=["nbfc","prod_mongo"]' \
    --apply reinitialize
```

Change replication mode (enum union — pass `{tag: {}}`):
```bash
python3 manage_connectors.py edit sm3c2drtqzmp \
    --set 'source.mongo.replication_type.change_streams.replication_mode={"schemaless_mode":{}}' \
    --apply reinitialize
```

Multiple fields at once:
```bash
python3 manage_connectors.py edit mongo-prod-cf-collections-core-service \
    --set limits.cdc.flush_interval_ms=1800000 \
    --set sink.iceberg.truncate_table_if_exists=false \
    --apply reinitialize
```

**Useful field paths:**

| Path | Example value |
|---|---|
| `disabled` | `true` / `false` |
| `name` | `"new-display-name"` |
| `limits.cdc.flush_interval_ms` | `1800000` |
| `sink.iceberg.truncate_table_if_exists` | `true` / `false` |
| `sink.iceberg.target_namespace` | `["nbfc","prod_mongo"]` |
| `sink.iceberg.spec_version` | `"V3"` |
| `sink.iceberg.write_mode` | `{"merge_on_read":{"delete_mode":"Soft"}}` |
| `sink.iceberg.parquet.target_file_size_mb` | `512` |
| `source.mongo.connection.user` | `"new-user"` |
| `source.mongo.connection.database` | `"cf_credit"` |
| `source.mongo.replication_type.change_streams.skip_snapshot` | `true` / `false` |
| `buffer.object_store.url` | `"s3://supermetal-mongo-snapshots"` |

After editing, verify with `info <id>`.

## Quirks the script handles for you

- **`id` vs `name`** — `connector.id` is immutable and used in all `/connectors/{id}` paths. `connector.name` is editable. `status <key>` accepts either, falling back to name lookup if the id doesn't match.
- **Enum-union encoding** — Supermetal encodes enums as single-key dicts. `{"start": {}}` means `state = start`. The `unwrap_enum()` helper extracts the key for display. To set one, you pass the same shape: `{"schemaless_mode": {}}`.
- **Plural vs singular API paths** — CRUD lives at `/connectors/{id}` (plural), commands at `/connector/command/{id}` (singular). The script uses both correctly.
- **`ReIntialize` spelling** — typo in the Supermetal API itself. Preserved in `COMMAND_MAP` so the API accepts it.
- **PATCH unwrap** — `GET /connectors/{id}` returns `{connector, status, run_id, created_at}` but PATCH expects only the inner `connector` block. The script unwraps before mutating, so your `--set` paths are relative to that block (`limits.cdc.flush_interval_ms`, not `connector.limits.cdc.flush_interval_ms`).
- **`status` is from the LIST endpoint, not `/history`** — `/api/v1/connector/history/{id}` returns *config-change history*, not current run state. The list response carries the live `status: {state, status}` block per connector; `status <id>` reads from there.

## Common failures

- **`Connector '<key>' not found on api=mongo`** — wrong id/name or wrong `--api`. The script prints all available `id`/`name` pairs to choose from.
- **HTTP 302 / Cloudflare login HTML** — CF Access service token isn't whitelisted or has expired. Fix in Cloudflare Zero Trust → Access → Service Auth.
- **PATCH 400 with cryptic error** — likely a typed-value mismatch. Use `--dry-run` and compare the printed payload against `info <id>` for that connector. Note Supermetal silently ignores unknown camelCase fields — see `CLAUDE.md` field-name table.

## Related

- `create_connectors.py` — creates new connectors from `connectors.csv` (Delete → Create → ReIntialize flow).
- `CLAUDE.md` — pipeline instructions and full API reference for this folder.
- `STATUS.md` — run history for `create_connectors.py`.
