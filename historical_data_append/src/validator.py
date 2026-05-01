from __future__ import annotations

import logging
from dataclasses import dataclass

from .connections import run_query
from .inventory import TableSpec

log = logging.getLogger(__name__)


@dataclass
class CountResult:
    sf_count: int
    ice_count: int

    @property
    def coverage_pct(self) -> float:
        if self.sf_count == 0:
            return 100.0
        return (self.ice_count / self.sf_count) * 100


@dataclass
class SmokeTestResult:
    view_count: int
    has_fivetran_deleted: bool
    has_fivetran_synced: bool
    sample_rows: int

    @property
    def passed(self) -> bool:
        return self.has_fivetran_deleted and self.has_fivetran_synced


class Validator:
    def row_counts(self, conn, spec: TableSpec, catalog: str, use_backup: bool = True) -> CountResult:
        """Count rows in Snowflake and Iceberg.

        use_backup=True  → count from backup clone (after Step 2, for post-gap-fill counts)
        use_backup=False → count from live table (for pre-migration snapshot)
        """
        sf_fqn = spec.backup_fqn if use_backup else spec.snowflake_fqn
        sf_sql = f"SELECT COUNT(*) AS cnt FROM {sf_fqn}"
        ice_sql = f"SELECT COUNT(*) AS cnt FROM {catalog}.{spec.polaris_fqn}"

        sf_rows = run_query(conn, sf_sql)
        ice_rows = run_query(conn, ice_sql)

        sf_count = sf_rows[0]["CNT"] if sf_rows else 0
        ice_count = ice_rows[0]["CNT"] if ice_rows else 0
        return CountResult(sf_count=sf_count, ice_count=ice_count)

    def smoke_test(self, conn, spec: TableSpec, min_rows: int = 1) -> SmokeTestResult:
        view_fqn = spec.snowflake_fqn

        count_rows = run_query(conn, f"SELECT COUNT(*) AS cnt FROM {view_fqn}")
        view_count = count_rows[0]["CNT"] if count_rows else 0

        # Check metadata columns exist by querying INFORMATION_SCHEMA
        col_rows = run_query(
            conn,
            f"""
            SELECT COLUMN_NAME FROM {spec.source_db}.INFORMATION_SCHEMA.COLUMNS
            WHERE TABLE_SCHEMA = %s AND TABLE_NAME = %s
              AND COLUMN_NAME IN ('_FIVETRAN_DELETED', '_FIVETRAN_SYNCED')
            """,
            (spec.source_schema.upper(), spec.source_table.upper()),
        )
        col_names = {r["COLUMN_NAME"].upper() for r in col_rows}
        has_deleted = "_FIVETRAN_DELETED" in col_names
        has_synced = "_FIVETRAN_SYNCED" in col_names

        sample_rows = run_query(conn, f"SELECT TOP 1 * FROM {view_fqn}")

        result = SmokeTestResult(
            view_count=view_count,
            has_fivetran_deleted=has_deleted,
            has_fivetran_synced=has_synced,
            sample_rows=len(sample_rows),
        )

        if view_count < min_rows:
            log.warning(f"[{spec.key}] Smoke test: view has {view_count} rows (min={min_rows})")
        if not result.passed:
            log.error(f"[{spec.key}] Smoke test FAILED: missing metadata columns {col_names}")
        return result
