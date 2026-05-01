from __future__ import annotations

import logging

from .connections import run_statement, run_query
from .inventory import TableSpec
from .schema_analyzer import ColumnMapping

log = logging.getLogger(__name__)

_VIEW_TEMPLATE = """
CREATE OR REPLACE VIEW {db}.{schema}.{table} AS
SELECT
{column_list}
FROM {catalog}."{namespace}".{iceberg_table}
""".strip()


class ViewCreator:
    def build_ddl(self, spec: TableSpec, mapping: ColumnMapping, catalog: str) -> str:
        col_list = mapping.view_select_list()
        return _VIEW_TEMPLATE.format(
            db=spec.source_db,
            schema=spec.source_schema,
            table=spec.source_table,
            column_list=col_list,
            catalog=catalog,
            namespace=spec.iceberg_namespace,
            iceberg_table=spec.iceberg_table,
        )

    def create(self, conn, spec: TableSpec, mapping: ColumnMapping, catalog: str, dry_run: bool = False) -> str:
        ddl = self.build_ddl(spec, mapping, catalog)
        if dry_run:
            log.info(f"[{spec.key}] DRY RUN — view DDL:\n{ddl}")
        else:
            renamed = self._rename_table_if_exists(conn, spec)
            try:
                run_statement(conn, ddl)
            except Exception:
                if renamed:
                    # VIEW creation failed — restore the original table so nothing is lost
                    run_statement(
                        conn,
                        f"ALTER TABLE {spec.snowflake_fqn}_orig RENAME TO {spec.snowflake_fqn}",
                    )
                    log.error(f"[{spec.key}] VIEW creation failed; restored original table")
                raise
            if renamed:
                # View created successfully — now it is safe to drop the renamed original
                run_statement(conn, f"DROP TABLE {spec.snowflake_fqn}_orig")
                log.info(f"[{spec.key}] Dropped renamed original table after successful view creation")
            log.info(f"[{spec.key}] View created: {spec.snowflake_fqn}")
        return ddl

    def _rename_table_if_exists(self, conn, spec: TableSpec) -> bool:
        """Rename the source TABLE to {name}_orig so CREATE VIEW can take its name.
        Returns True if a rename happened (caller must handle rollback on failure)."""
        rows = run_query(
            conn,
            f"""
            SELECT TABLE_TYPE FROM {spec.source_db}.INFORMATION_SCHEMA.TABLES
            WHERE TABLE_SCHEMA = %s AND TABLE_NAME = %s
            """,
            (spec.source_schema.upper(), spec.source_table.upper()),
        )
        if not rows:
            return False
        if rows[0].get("TABLE_TYPE", "") == "BASE TABLE":
            run_statement(
                conn,
                f"ALTER TABLE {spec.snowflake_fqn} RENAME TO {spec.snowflake_fqn}_orig",
            )
            log.info(f"[{spec.key}] Renamed source table to {spec.snowflake_fqn}_orig before view creation")
            return True
        return False
