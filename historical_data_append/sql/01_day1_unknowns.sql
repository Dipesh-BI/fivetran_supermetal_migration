-- ── U2: Test Polaris DML writability ──────────────────────────────────────────
-- Run this FIRST. If it raises "read-only" or "not supported", set
-- force_duckdb_fallback: true in config/settings.yaml.
INSERT INTO DP_POLARIS_CSPL.<namespace>.<test_table>
SELECT * FROM <source_db>.<schema>.<test_table> WHERE 1=0;

-- ── U4: Polaris namespace listing ─────────────────────────────────────────────
SHOW SCHEMAS IN DATABASE DP_POLARIS_CSPL;
SHOW SCHEMAS IN DATABASE DP_POLARIS_CFSPL;

-- ── Backup naming collision check ─────────────────────────────────────────────
-- Tables whose name already ends with _backup_fivetran (would conflict)
SELECT TABLE_CATALOG, TABLE_SCHEMA, TABLE_NAME
FROM INFORMATION_SCHEMA.TABLES
WHERE TABLE_NAME ILIKE '%_backup_fivetran'
  AND TABLE_TYPE = 'BASE TABLE';

-- ── Large table identification (schedule these first) ─────────────────────────
-- Run on each relevant DB to find top-20 largest Fivetran tables
SELECT
    TABLE_SCHEMA,
    TABLE_NAME,
    ROW_COUNT,
    BYTES / 1024 / 1024 / 1024 AS SIZE_GB
FROM INFORMATION_SCHEMA.TABLES
WHERE TABLE_TYPE = 'BASE TABLE'
  AND TABLE_NAME NOT LIKE '%_backup_fivetran'
ORDER BY ROW_COUNT DESC NULLS LAST
LIMIT 20;
