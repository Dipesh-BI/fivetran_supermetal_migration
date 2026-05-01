

# Cars24 Data Platform Migration: Snowflake + Fivetran → Data Lake (Iceberg) + Supermetal

## Objective
Replace Fivetran ingestion from PROD databases (MongoDB, MySQL, PostgreSQL) with **Supermetal** and move the data into **Apache Iceberg** tables in the Data Lake.  
Snowflake tables will be replaced with **views** over external Iceberg tables using **Polaris Catalog** integration.

### Phase 1 Scope
- Create connectors in Supermetal via API (in batches)
- Ingest data into Iceberg tables
- Handle deleted records (`_fivetran_deleted = TRUE`) that Supermetal does not bring by default
- Validate schema + row counts between Snowflake and Iceberg tables
- These tables are not directly resolvable by snowflke on read so we recreate another tables on top of these tables incrementally inside iceberg only ( that pipline is externnally maintained - the details of that iceberg to iceberg mapping can be found using the iceberg table ' '  - iceberg1-> iceberg2)
- Replace Snowflake tables with views pointing to Iceberg2 tables via Polaris

## Input Files
- `connector_mapping.csv` → Contains all current Fivetran connectors and their corresponding Snowflake tables.

## Supermetal Infrastructure
- **MongoDB** connectors → `https://supermetal-mongo.cars24.team`
- **PostgreSQL** connectors → `https://supermetal-postgres.cars24.team`
- **MySQL** connectors → `https://supermetal-mysql.cars24.team`

## Pipeline Overview

| Pipeline | Folder                            | Purpose |
|----------|-----------------------------------|-------|
| 1        | `supermetal_connectors_creation/` | Create connectors in batches of 20 using Supermetal API + monitor status + maintain creation report |
| 2        | `historical_data_append/`         | Append deleted records (`_fivetran_deleted = TRUE`) from Snowflake to corresponding Iceberg tables |
| 3        | `supermetal_snowflake_validation/`|Validation: Compare schema + row counts between Snowflake tables and Iceberg tables |
| 4        | `Create_views/`                   |  Create views in Snowflake over Iceberg tables (via Polaris external integration) and replace old tables |

## Project Structure

cars24-supermetal-migration/
├── README.md
├── CLAUDE.md
├── PIPELINE-OVERVIEW.md
├── connector_mapping.csv
├── .env
├── shared/
│   ├── handoff-template.md
│   ├── common-utils/
│   └── schemas/
├── pipeline-1/          # supermetal_connectors_creation/
├── pipeline-2/          # historical_data_append
├── pipeline-3/          # upermetal_snowflake_validation
├── pipeline-4/          # Create_views
├── memory/
└── reports/
text