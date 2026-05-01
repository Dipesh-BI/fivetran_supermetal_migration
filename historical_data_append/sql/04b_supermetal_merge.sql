-- Supermetal tables: MERGE soft-deleted rows and CDC rows into Iceberg.
-- Supermetal lacks: (1) rows where _fivetran_deleted=TRUE, (2) changelog rows.

MERGE INTO {polaris_catalog}.{iceberg_namespace}.{iceberg_table} AS ice
USING (
    SELECT
        {col_mapping_with_casts},
        CASE WHEN _fivetran_deleted THEN 1 ELSE 0 END AS _sm_deleted,
        DATE_PART('epoch_millisecond', _fivetran_synced) AS _sm_version
    FROM {source_db}.{source_schema}.{source_table}
    WHERE _fivetran_deleted = TRUE   -- rows Supermetal won't have
) AS sf
ON {pk_join_condition}
WHEN MATCHED AND sf._sm_version > ice._sm_version THEN
    UPDATE SET {update_set_clause}
WHEN NOT MATCHED THEN
    INSERT ({iceberg_col_list})
    VALUES ({sf_col_list});

-- Note: {update_set_clause} covers all non-PK columns including _sm_deleted, _sm_version.
-- Note: {pk_join_condition} example: ice.id = sf.id
