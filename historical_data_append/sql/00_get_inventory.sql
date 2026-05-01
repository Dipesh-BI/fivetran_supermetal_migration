-- Run on CSPL account.
-- Resolves U1: inspect all column names in the mapping table.

SHOW COLUMNS IN TABLE SNOWFLAKE_MANAGER.DATA_ENGG_JOBS.snowflake_migrated_tables_final_mapping;

-- Full inventory of in-scope Fivetran tables
SELECT *
FROM SNOWFLAKE_MANAGER.DATA_ENGG_JOBS.snowflake_migrated_tables_final_mapping
WHERE source = 'FIVETRAN'
  AND primary_refresh_strategy != 'NO MODIFICATIONS'
  AND REFRESH_PATTERN != 'NO MODIFICATIONS (30 DAYS)'
  AND status = 'ACTIVE'
ORDER BY ACCOUNT, 1, 2, 3;

-- U3: table count by account and strategy
SELECT
    ACCOUNT,
    PRIMARY_REFRESH_STRATEGY,
    COUNT(*) AS cnt
FROM SNOWFLAKE_MANAGER.DATA_ENGG_JOBS.snowflake_migrated_tables_final_mapping
WHERE source = 'FIVETRAN'
  AND primary_refresh_strategy != 'NO MODIFICATIONS'
  AND REFRESH_PATTERN != 'NO MODIFICATIONS (30 DAYS)'
  AND status = 'ACTIVE'
GROUP BY 1, 2
ORDER BY 1, 2;
