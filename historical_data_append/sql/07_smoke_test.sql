-- Post-view-creation smoke test.

-- 1. Basic row count (should match or exceed Snowflake backup)
SELECT COUNT(*) AS view_count
FROM {source_db}.{source_schema}.{source_table};

-- 2. Confirm metadata columns exist and return valid data
SELECT
    _fivetran_deleted,
    _fivetran_synced
FROM {source_db}.{source_schema}.{source_table}
LIMIT 5;

-- 3. Sample rows
SELECT TOP 10 *
FROM {source_db}.{source_schema}.{source_table};

-- 4. Soft-delete filter works (must not raise error)
SELECT COUNT(*) AS live_rows
FROM {source_db}.{source_schema}.{source_table}
WHERE _fivetran_deleted = FALSE;

-- 5. Rollback readiness check: backup still exists
SELECT COUNT(*) AS backup_rows
FROM {source_db}.{source_schema}.{source_table}_backup_fivetran;
