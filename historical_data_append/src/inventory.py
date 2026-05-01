from __future__ import annotations

from dataclasses import dataclass, field
from typing import Literal

from .config import MigrationConfig, InventoryColumnConfig
from .connections import run_query

INVENTORY_SQL = """
SELECT *
FROM {inventory_table}
WHERE source = 'FIVETRAN'
  AND primary_refresh_strategy != 'NO MODIFICATIONS'
  AND REFRESH_PATTERN != 'NO MODIFICATIONS (30 DAYS)'
  AND status = 'ACTIVE'
ORDER BY ACCOUNT, {source_db_col}, {source_schema_col}, {source_table_col}
"""


@dataclass
class TableSpec:
    account: str                           # CSPL, CFSPL, or CAPL
    source_db: str
    source_schema: str
    source_table: str
    iceberg_namespace: str
    iceberg_table: str
    polaris_catalog: str                   # resolved Polaris catalog integration name
    polaris_rest_uri: str                  # Polaris REST API URI (from POLARIS_CATALOG_URI column)
    primary_keys: list[str]                # split from comma-separated, always lowercase
    refresh_strategy: str
    etl_source: str                        # kept for logging/reporting
    gap_fill_strategy: Literal["MERGE_ALL", "MERGE_DELETED"] = "MERGE_DELETED"
    raw: dict = field(default_factory=dict, repr=False)

    @property
    def key(self) -> str:
        return f"{self.account}|{self.source_db}|{self.source_schema}|{self.source_table}"

    @property
    def polaris_fqn(self) -> str:
        # Namespace contains dots (e.g. "prod.nbfc.schema") so must be double-quoted
        # as a single schema identifier in Snowflake SQL.
        return f'"{self.iceberg_namespace}".{self.iceberg_table}'

    @property
    def snowflake_fqn(self) -> str:
        return f"{self.source_db}.{self.source_schema}.{self.source_table}"

    @property
    def backup_fqn(self) -> str:
        return f"{self.source_db}.{self.source_schema}.{self.source_table}_backup_fivetran"


def load_inventory(conn, config: MigrationConfig, account_filter: str | None = None) -> list[TableSpec]:
    cols = config.inventory
    history_prefixes = [p.upper() for p in config.gap_fill.history_mode_schema_prefixes]

    sql = INVENTORY_SQL.format(
        inventory_table=cols.inventory_table,
        source_db_col=cols.source_db_col,
        source_schema_col=cols.source_schema_col,
        source_table_col=cols.source_table_col,
    )
    if account_filter:
        sql += f" AND ACCOUNT = '{account_filter.upper()}'"

    rows = run_query(conn, sql)
    specs = []
    for row in rows:
        row_upper = {k.upper(): v for k, v in row.items()}
        pk_raw = row_upper.get(cols.primary_key_col.upper(), "") or ""
        pks = [p.strip().lower() for p in pk_raw.split(",") if p.strip()]

        iceberg_table = row_upper.get(cols.iceberg_table_col.upper()) or row_upper.get(cols.source_table_col.upper(), "")
        schema = row_upper.get(cols.source_schema_col.upper(), "")
        strategy: Literal["MERGE_ALL", "MERGE_DELETED"] = (
            "MERGE_ALL" if any(schema.upper().startswith(p) for p in history_prefixes) else "MERGE_DELETED"
        )

        # Use POLARIS_CATALOG_INTEGRATION column as the actual Snowflake catalog integration name
        polaris_catalog = row_upper.get(cols.polaris_catalog_integration_col.upper()) or ""
        polaris_rest_uri = row_upper.get(cols.polaris_catalog_uri_col.upper()) or ""

        specs.append(TableSpec(
            account=row_upper.get(cols.account_col.upper(), "CSPL"),
            source_db=row_upper.get(cols.source_db_col.upper(), ""),
            source_schema=schema,
            source_table=row_upper.get(cols.source_table_col.upper(), ""),
            iceberg_namespace=row_upper.get(cols.iceberg_namespace_col.upper(), ""),
            iceberg_table=iceberg_table,
            polaris_catalog=polaris_catalog,
            polaris_rest_uri=polaris_rest_uri,
            primary_keys=pks,
            refresh_strategy=row_upper.get(cols.refresh_strategy_col.upper(), "MERGE"),
            etl_source=row_upper.get(cols.etl_source_col.upper(), "SUPERMETAL"),
            gap_fill_strategy=strategy,
            raw=row,
        ))
    return specs
