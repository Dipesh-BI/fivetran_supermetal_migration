-- Compare row counts: Snowflake backup vs Iceberg table (before and after gap fill).

SELECT
    'SNOWFLAKE_BACKUP' AS source,
    COUNT(*) AS row_count
FROM {source_db}.{source_schema}.{source_table}_backup_fivetran

UNION ALL

SELECT
    'ICEBERG_PRE'  AS source,
    COUNT(*) AS row_count
FROM {polaris_catalog}.{iceberg_namespace}.{iceberg_table}

UNION ALL

-- Run after gap fill:
SELECT
    'ICEBERG_POST' AS source,
    COUNT(*) AS row_count
FROM {polaris_catalog}.{iceberg_namespace}.{iceberg_table};

-- Coverage calculation
SELECT
    sf.row_count AS sf_rows,
    ice.row_count AS ice_rows,
    ROUND(ice.row_count * 100.0 / NULLIF(sf.row_count, 0), 2) AS coverage_pct,
    CASE
        WHEN ice.row_count * 100.0 / NULLIF(sf.row_count, 0) >= 95 THEN 'OK'
        WHEN ice.row_count * 100.0 / NULLIF(sf.row_count, 0) >= 90 THEN 'WARNING'
        ELSE 'ERROR'
    END AS status
FROM
    (SELECT COUNT(*) AS row_count FROM {source_db}.{source_schema}.{source_table}_backup_fivetran) sf,
    (SELECT COUNT(*) AS row_count FROM {polaris_catalog}.{iceberg_namespace}.{iceberg_table}) ice;
