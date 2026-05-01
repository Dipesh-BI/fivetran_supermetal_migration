-- Zero-copy clone. Instant in Snowflake regardless of table size.
-- Run per table. The Python pipeline generates this per TableSpec.

CREATE TABLE IF NOT EXISTS {db}.{schema}.{table}_backup_fivetran
    CLONE {db}.{schema}.{table};
