# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Context

CARS24 is migrating data infrastructure from **Snowflake + Fivetran** to **Apache Iceberg + Supermetal**. This repo validates that data in Iceberg (queried via StarRocks/CelerData) matches the Snowflake source for row counts, schema correctness, and table completeness.

```
Fivetran  →  Snowflake                      (legacy, batch-based sync)
Supermetal → Iceberg via StarRocks/CelerData  (new, real-time sync)
```

## Running the Validator

```bash
# Install dependencies
pip install -r requirements.txt

# Run all checks across all mappings
python main.py

# Only one account
python main.py --account CFSPL

# Only specific checks
python main.py --checks existence,rowcount

# Only specific tables
python main.py --tables application,lead

# Adjust thresholds (% of SF row count)
python main.py --warn-pct 2 --error-pct 10
```

Output is a self-contained HTML report: `report_YYYYMMDD_HHMMSS.html`

## Codebase Architecture

```
main.py                  CLI entry point (argparse → validate_mapping → generate_html)
config.py                Reads mapping.xlsx → list[MappingEntry]
connectors/
  snowflake_conn.py      RSA key-pair connection factory (3 accounts: CSPL, CFSPL, CAPL)
  starrocks_conn.py      mysql-connector-python factory for StarRocks/CelerData
validators/
  table_existence.py     Finds tables missing in StarRocks or extra vs Snowflake
  row_count.py           Compares row counts; classifies delta as OK/WARNING/ERROR
  schema_compare.py      Column-level schema diff with type normalisation
report/
  generator.py           Builds self-contained HTML from ValidationResult objects
```

**Data flow**: `main.py` calls each validator module, collects `ValidationResult` objects, then passes them to `report/generator.py` for HTML output.

## Connections and Credentials

| System | File | Notes |
|--------|------|-------|
| Snowflake CSPL  | `cspl_admin_creds.json`  | Account `dg38387.ap-south-1.aws` |
| Snowflake CFSPL | `cfspl_admin_creds.json` | Account `qh82848.ap-south-1.aws` |
| Snowflake CAPL  | `capl_admin_creds.json`  | Account `fm38436.ap-south-1.aws` |
| StarRocks       | `starrocks_creds.json`   | `stag-celerdata.cars24.team:9030` |

Snowflake uses RSA key-pair auth. The connection function is in `connectors/snowflake_conn.py:get_connection()`. The `database` and `schema` params override the defaults in the creds JSON (important for CSPL where those fields are blank).

## Mapping Configuration

The mapping is maintained in **`mapping.xlsx`**. Columns:

| Column | Description |
|--------|-------------|
| `snowflake_account` | `CSPL` / `CFSPL` / `CAPL` |
| `schema` | Snowflake `DB.SCHEMA` (e.g. `CFSPL_NBFC_DB.PROD_MONGO_RISK_DB`) |
| `Catalog` / `catalog` | StarRocks catalog name (Iceberg external catalog) |
| `namespace` | StarRocks namespace / database within the catalog |

Current mapping: `CFSPL → CFSPL_NBFC_DB.PROD_MONGO_RISK_DB` (StarRocks side not yet filled).

## Metadata Column Differences

| Concept | Fivetran (Snowflake) | Supermetal (StarRocks) |
|---------|----------------------|------------------------|
| Sync timestamp | `_fivetran_synced` | `_sm_version` |
| Soft-delete flag | `_fivetran_deleted` | `_sm_deleted` |

`schema_compare.py` normalises Snowflake column names to their StarRocks equivalents before diffing, so these renames do not appear as false mismatches.

## Row Count Logic

- **Positive delta** (StarRocks > Snowflake): expected — real-time sync is ahead of batch. Treated as OK.
- **Negative delta** (StarRocks < Snowflake): may indicate missing data. Flagged as WARNING/ERROR based on `--warn-pct` / `--error-pct` thresholds.
- Rows where `_fivetran_deleted = TRUE` / `_sm_deleted = TRUE` are excluded from counts automatically, if the column exists.

## Source Schema Reference

`export.csv` contains the Snowflake column definitions for one source table (`CFSPL_NBFC_DB.PROD_MONGO_RISK_DB`). Most columns are `VARCHAR(1073741824)` (JSON blobs from MongoDB); scalar exceptions are `DECIMAL(38,0)` and `BOOLEAN`.