-- Compare column schemas between Fivetran table (Snowflake) and Iceberg table (Polaris).

-- Fivetran side
SELECT
    COLUMN_NAME,
    DATA_TYPE,
    CHARACTER_MAXIMUM_LENGTH,
    NUMERIC_PRECISION,
    NUMERIC_SCALE,
    IS_NULLABLE,
    ORDINAL_POSITION
FROM {source_db}.INFORMATION_SCHEMA.COLUMNS
WHERE TABLE_SCHEMA = '{source_schema}'
  AND TABLE_NAME   = '{source_table}'
ORDER BY ORDINAL_POSITION;

-- Iceberg side (via Polaris catalog)
SELECT
    COLUMN_NAME,
    DATA_TYPE,
    CHARACTER_MAXIMUM_LENGTH,
    NUMERIC_PRECISION,
    NUMERIC_SCALE,
    IS_NULLABLE,
    ORDINAL_POSITION
FROM {polaris_catalog}.INFORMATION_SCHEMA.COLUMNS
WHERE TABLE_SCHEMA = '{iceberg_namespace}'
  AND TABLE_NAME   = '{iceberg_table}'
ORDER BY ORDINAL_POSITION;

-- Diff: columns in Snowflake but not in Iceberg
SELECT sf.COLUMN_NAME, sf.DATA_TYPE AS sf_type, 'SF_ONLY' AS status
FROM (SELECT COLUMN_NAME, DATA_TYPE
      FROM {source_db}.INFORMATION_SCHEMA.COLUMNS
      WHERE TABLE_SCHEMA = '{source_schema}' AND TABLE_NAME = '{source_table}') sf
LEFT JOIN
     (SELECT COLUMN_NAME
      FROM {polaris_catalog}.INFORMATION_SCHEMA.COLUMNS
      WHERE TABLE_SCHEMA = '{iceberg_namespace}' AND TABLE_NAME = '{iceberg_table}') ice
ON UPPER(sf.COLUMN_NAME) = UPPER(ice.COLUMN_NAME)
WHERE ice.COLUMN_NAME IS NULL;
