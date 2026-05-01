-- Replace the Fivetran Snowflake table with a VIEW of the same name.
-- CRITICAL: Must expose _fivetran_deleted and _fivetran_synced under original names.
-- Downstream dbt models and BI tools depend on these column names.

CREATE OR REPLACE VIEW {source_db}.{source_schema}.{source_table} AS
SELECT
    {source_columns_with_casts},
    -- Translate Iceberg metadata back to Fivetran column names:
    CASE WHEN _sm_deleted = 1 THEN TRUE ELSE FALSE END AS _fivetran_deleted,
    TO_TIMESTAMP_TZ(_sm_version / 1000.0) AS _fivetran_synced
FROM {polaris_catalog}.{iceberg_namespace}.{iceberg_table};

-- Verify the view was created and columns are correct:
DESCRIBE VIEW {source_db}.{source_schema}.{source_table};
SELECT TOP 1 _fivetran_deleted, _fivetran_synced FROM {source_db}.{source_schema}.{source_table};
