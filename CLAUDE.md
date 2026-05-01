# CLAUDE.md - Master Instructions for Cars24 Supermetal Migration

You are assisting the Lead Data Platform Engineer at Cars24 on a critical migration from Snowflake + Fivetran to Data Lake (Apache Iceberg) + Supermetal.

## Migration Goal
Replace all Fivetran connectors (MongoDB, MySQL, PostgreSQL) with Supermetal connectors that write directly to Iceberg tables.  
Eventually, replace Snowflake tables with views over these Iceberg tables using Polaris Catalog.

## Key Information

**Supermetal Endpoints:**
- MongoDB  → https://supermetal-mongo.cars24.team
- PostgreSQL → https://supermetal-postgres.cars24.team
- MySQL    → https://supermetal-mysql.cars24.team

**Source of Truth:**
- `connector_mapping.csv` → Mapping of Fivetran connectors to Snowflake tables.

**Polaris Integration:**
- We use Polaris Catalog to expose Iceberg tables as external tables/views in Snowflake.

## Four Pipelines (Sequential Dependency)


**Pipeline 1** (`supermetal_connector_creation/`)
- Create connectors in batches of ~20 using Supermetal Create Connector API
- Monitor creation/status
- Maintain detailed report

**Pipeline 2** (`historical_data_append/`)
- After snapshots are complete (check via status API), append deleted records (`_fivetran_deleted = TRUE`) from Snowflake to Iceberg tables

**Pipeline 3** (`Supermetal_snowflake_validation/`)
- Schema comparison + row count validation between Snowflake and Iceberg tables

**external pipeline 
- all base iceberg tables are not direclty resolvable by snowflake so we create another iceberg table iceber-V2  over it incrementally that can be solved by snowflake as it does not have equality deletes . 
**Pipeline 4** (`Create_views/`)
- Create views in Snowflake over Iceberg tables v2 ( mapping available in iceberg table 'metadata') via Polaris
- Safely replace old Snowflake tables with these views

## Working Guidelines

1. Always read the latest `STATUS.md` from the relevant pipeline folder before starting work.
2. When one pipeline produces outputs that the next pipeline needs, create a clean handoff document in `shared/` following `shared/handoff-template.md`.
3. Use clear, descriptive connector IDs and names.
4. Never hardcode secrets — always read from `.env`.
5. Maintain good logging and error handling.
6. At the end of every session, update the relevant `STATUS.md` with:
   - Progress summary
   - Blockers / issues
   - Key decisions (update `decisions.md` if needed)
   - Next steps

## Context Management Rules
- When working inside any `pipeline-X/` folder, prioritize that folder's `CLAUDE.md` + `STATUS.md`.
- Always keep the big picture: Pipeline 1 → 2 → 3 → 4.
- If you make changes that affect other pipelines (e.g., naming convention, handoff format, error codes), document it clearly in the root `PIPELINE-OVERVIEW.md` or `decisions.md`.

You have full context of the project. Be proactive, suggest improvements, and ensure we maintain high quality and auditability.

Current Phase: **Phase 1 - Fivetran Replacement**