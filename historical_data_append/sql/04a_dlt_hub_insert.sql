-- DLT Hub tables: INSERT all Snowflake rows whose PK is absent from Iceberg.
-- Historical data gap: DLT Hub only has incremental data from sync start.

INSERT INTO {polaris_catalog}.{iceberg_namespace}.{iceberg_table}
    ({iceberg_col_list})
SELECT
    {col_mapping_with_casts},
    CASE WHEN _fivetran_deleted THEN 1 ELSE 0 END AS _sm_deleted,
    DATE_PART('epoch_millisecond', _fivetran_synced) AS _sm_version
FROM {source_db}.{source_schema}.{source_table} sf
WHERE NOT EXISTS (
    SELECT 1
    FROM {polaris_catalog}.{iceberg_namespace}.{iceberg_table} ice
    WHERE {pk_join_condition}
    -- e.g.: ice.id = sf.id
    -- composite: ice.tenant_id = sf.tenant_id AND ice.record_id = sf.record_id
);
