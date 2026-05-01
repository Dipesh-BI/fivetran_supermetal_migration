from __future__ import annotations

import logging
import threading
from dataclasses import dataclass

from .config import MigrationConfig
from .connections import run_statement, run_query
from .inventory import TableSpec
from .schema_analyzer import ColumnMapping

log = logging.getLogger(__name__)


@dataclass
class GapFillResult:
    rows_inserted: int = 0
    used_duckdb: bool = False
    error: str | None = None


class DataGapFiller:
    """
    Fills the data gap between Fivetran/Snowflake and Iceberg.

    MERGE_DELETED (all tables):
        INSERTs rows where _fivetran_deleted=TRUE from Snowflake into Iceberg.
        These rows are never written by Supermetal (it reads live source DBs),
        so they can't already be in Iceberg — a simple INSERT/append is sufficient.

    MERGE_ALL (MONGO_DEALER_SALES* history-mode tables):
        MERGEs ALL rows from Snowflake into Iceberg — no filter.
        History-mode tables are small; full MERGE ensures no CDC rows are missed.

    Falls back to DuckDB + pyiceberg REST catalog if Snowflake DML is blocked
    (e.g. Iceberg table has equality-delete files that Snowflake can't read).
    """

    _fallback_detected: bool | None = None
    _fallback_lock = threading.Lock()

    def __init__(self, config: MigrationConfig, conn, duckdb_fallback: bool = False, row_limit=None):
        self.config = config
        self.conn = conn
        self._force_fallback = duckdb_fallback
        self.row_limit = row_limit  # None = no limit; set for testing

    def fill(self, spec: TableSpec, mapping: ColumnMapping, catalog: str) -> GapFillResult:
        if self._should_use_duckdb():
            return self._fill_duckdb(spec, mapping, catalog)

        try:
            return self._fill_snowflake(spec, mapping, catalog)
        except Exception as exc:
            msg = str(exc).lower()
            if "read-only" in msg or "not supported" in msg or "external catalog" in msg or "equality delete" in msg:
                log.warning(
                    f"[{spec.key}] Polaris DML blocked ({exc}); switching to DuckDB fallback"
                )
                with DataGapFiller._fallback_lock:
                    DataGapFiller._fallback_detected = True
                return self._fill_duckdb(spec, mapping, catalog)
            raise

    def _should_use_duckdb(self) -> bool:
        if self._force_fallback:
            return True
        with DataGapFiller._fallback_lock:
            return DataGapFiller._fallback_detected is True

    # ── Snowflake-native path ──────────────────────────────────────────────

    def _fill_snowflake(self, spec: TableSpec, mapping: ColumnMapping, catalog: str) -> GapFillResult:
        if spec.gap_fill_strategy == "MERGE_DELETED":
            sql = self._build_insert_deleted_sql(spec, mapping, catalog)
            log.info(f"[{spec.key}] Running gap fill INSERT — _fivetran_deleted rows only")
        else:
            pk_join = self._pk_join(spec, "ice", "sf")
            sql = self._build_merge_sql(spec, mapping, catalog, pk_join)
            log.info(f"[{spec.key}] Running gap fill MERGE — all rows (history mode)")

        run_statement(self.conn, sql)

        post = run_query(
            self.conn,
            f"SELECT COUNT(*) AS cnt FROM {catalog}.{spec.polaris_fqn}"
        )
        return GapFillResult(rows_inserted=post[0]["CNT"] if post else 0)

    def _build_insert_deleted_sql(
        self,
        spec: TableSpec,
        mapping: ColumnMapping,
        catalog: str,
    ) -> str:
        """Simple append of soft-deleted rows from the backup table.
        Always reads from backup_fqn so this is safe even on re-runs after the view is created."""
        limit_clause = f"LIMIT {self.row_limit}" if self.row_limit else ""
        return f"""
INSERT INTO {catalog}.{spec.polaris_fqn} ({mapping.iceberg_insert_cols()})
SELECT
{mapping.snowflake_select_for_insert()}
FROM {spec.backup_fqn}
WHERE _fivetran_deleted = TRUE
{limit_clause}
"""

    def _build_merge_sql(
        self,
        spec: TableSpec,
        mapping: ColumnMapping,
        catalog: str,
        pk_join: str,
    ) -> str:
        """Full MERGE for history-mode tables (MERGE_ALL). Reads from backup_fqn — safe on re-runs."""
        update_set = ",\n    ".join(
            f"ice.{c.name} = sf.{c.name}" for c in mapping.matched
        ) + ",\n    ice._sm_deleted = sf._sm_deleted,\n    ice._sm_version = sf._sm_version"

        sf_cols = ", ".join(f"sf.{c.name}" for c in mapping.matched)

        return f"""
MERGE INTO {catalog}.{spec.polaris_fqn} AS ice
USING (
    SELECT
{mapping.snowflake_select_for_insert()}
    FROM {spec.backup_fqn}
) AS sf
ON {pk_join}
WHEN MATCHED AND sf._sm_version > ice._sm_version THEN UPDATE SET
    {update_set}
WHEN NOT MATCHED THEN INSERT ({mapping.iceberg_insert_cols()})
    VALUES ({sf_cols}, sf._sm_deleted, sf._sm_version)
"""

    # ── DuckDB + pyiceberg fallback path ──────────────────────────────────

    def _fill_duckdb(self, spec: TableSpec, mapping: ColumnMapping, catalog: str) -> GapFillResult:
        try:
            import duckdb
            from pyiceberg.catalog.rest import RestCatalog
        except ImportError as exc:
            raise RuntimeError(
                "DuckDB fallback requires 'duckdb' and 'pyiceberg[rest,s3fs]' to be installed"
            ) from exc

        cfg = self.config
        polaris_cfg = cfg.polaris

        # Env var (POLARIS_REST_URI) overrides the per-table URI from the mapping table
        # so port-forwarding and local testing work without touching the mapping table
        rest_uri = polaris_cfg.rest_uri or spec.polaris_rest_uri
        credential = polaris_cfg.credential

        if not rest_uri or not credential:
            log.warning(
                f"[{spec.key}] Polaris REST credentials not configured "
                f"(POLARIS_REST_URI/POLARIS_CREDENTIAL placeholders) — skipping DuckDB fallback"
            )
            return GapFillResult(
                rows_inserted=0,
                used_duckdb=True,
                error="Polaris credentials not configured — set POLARIS_CREDENTIAL env var",
            )

        try:
            ice_catalog = RestCatalog(
                name="polaris",
                uri=rest_uri,
                credential=credential,
                warehouse=polaris_cfg.warehouse,
                **{"scope": "PRINCIPAL_ROLE:ALL"},
            )
            ice_table = ice_catalog.load_table(f"{spec.iceberg_namespace}.{spec.iceberg_table}")
        except Exception as exc:
            msg = str(exc)
            if "nodename nor servname" in msg or "Name or service not known" in msg or "ConnectionError" in msg.__class__.__name__:
                log.warning(
                    f"[{spec.key}] Cannot reach Polaris at {rest_uri} — run from inside the VPN/internal network. ({exc})"
                )
            else:
                log.warning(f"[{spec.key}] Polaris catalog connection failed: {exc}")
            return GapFillResult(
                rows_inserted=0,
                used_duckdb=True,
                error=f"Polaris unreachable from this machine — run from internal network: {exc}",
            )

        con = duckdb.connect()
        con.execute("INSTALL httpfs; LOAD httpfs;")
        con.execute(f"""
            SET s3_region='{cfg.aws_region}';
            SET s3_access_key_id='{cfg.aws_access_key_id}';
            SET s3_secret_access_key='{cfg.aws_secret_access_key}';
        """)

        deleted_only = (spec.gap_fill_strategy == "MERGE_DELETED")
        where = "WHERE _fivetran_deleted = TRUE" if deleted_only else ""
        limit_clause = f"LIMIT {self.row_limit}" if self.row_limit else ""
        sf_sql = f"""
SELECT
{mapping.snowflake_select_for_insert()}
FROM {spec.backup_fqn}
{where}
{limit_clause}
"""

        import pandas as pd
        with self.conn.cursor() as cur:
            cur.execute(sf_sql)
            df = pd.DataFrame(cur.fetchall(), columns=[d[0].lower() for d in cur.description])

        if df.empty:
            log.info(f"[{spec.key}] No gap rows found via DuckDB path")
            return GapFillResult(rows_inserted=0, used_duckdb=True)

        import pyarrow as pa
        if deleted_only:
            # Deleted rows can't already be in Iceberg (Supermetal never writes them)
            # so skip the PK dedup scan and just append directly
            pass
        else:
            # MERGE_ALL: scan existing PKs to avoid duplicate inserts
            existing = ice_table.scan(selected_fields=spec.primary_keys).to_arrow()
            existing_df = existing.to_pandas()
            if not existing_df.empty:
                pk = spec.primary_keys[0] if len(spec.primary_keys) == 1 else spec.primary_keys
                if isinstance(pk, list):
                    merged = df.merge(existing_df[pk], on=pk, how="left", indicator=True)
                    df = df[merged["_merge"] == "left_only"]
                else:
                    df = df[~df[pk].isin(existing_df[pk])]

        if df.empty:
            log.info(f"[{spec.key}] All gap rows already in Iceberg")
            return GapFillResult(rows_inserted=0, used_duckdb=True)

        import pandas as pd
        ice_arrow_schema = ice_table.schema().as_arrow()
        # Fill NULLs in required (non-nullable) fields with type-safe defaults
        # so pyiceberg's schema compatibility check passes
        for field in ice_arrow_schema:
            if not field.nullable and field.name in df.columns:
                if pa.types.is_integer(field.type) or pa.types.is_floating(field.type):
                    df[field.name] = df[field.name].fillna(0)
                elif pa.types.is_large_string(field.type) or pa.types.is_string(field.type):
                    df[field.name] = df[field.name].fillna("")
                elif pa.types.is_boolean(field.type):
                    df[field.name] = df[field.name].fillna(False)
                elif pa.types.is_timestamp(field.type):
                    df[field.name] = df[field.name].fillna(pd.Timestamp(0, tz="UTC"))
        arrow_table = pa.Table.from_pandas(df, schema=ice_arrow_schema)
        ice_table.append(arrow_table)
        log.info(f"[{spec.key}] DuckDB fallback: appended {len(df)} rows")
        return GapFillResult(rows_inserted=len(df), used_duckdb=True)

    # ── Helpers ───────────────────────────────────────────────────────────

    def _pk_join(self, spec: TableSpec, left: str, right: str) -> str:
        return " AND ".join(f"{left}.{pk} = {right}.{pk}" for pk in spec.primary_keys)
