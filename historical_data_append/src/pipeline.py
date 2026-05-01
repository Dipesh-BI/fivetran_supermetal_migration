from __future__ import annotations

import concurrent.futures
import logging
import threading
from dataclasses import dataclass

from .checkpoint import CheckpointStore, StepStatus
from .config import MigrationConfig
from .connections import build_snowflake_conn, run_query, run_statement
from .data_gap_filler import DataGapFiller
from .inventory import TableSpec, load_inventory
from .reporter import generate_report
from .schema_analyzer import SchemaAnalyzer
from .validator import Validator
from .view_creator import ViewCreator

log = logging.getLogger(__name__)


@dataclass
class MigrationResult:
    status: str
    pre_sf: int = 0
    pre_ice: int = 0
    post_ice: int = 0
    error: str | None = None


class MigrationPipeline:
    def __init__(self, config: MigrationConfig, account_filter: str | None = None, table_filter: str | None = None):
        self.config = config
        self.account_filter = account_filter
        self.table_filter = table_filter
        self.checkpoint = CheckpointStore(config.pipeline.checkpoint_path)
        self._conns: dict[str, object] = {}
        self._conn_lock = threading.Lock()
        self._analyzer = SchemaAnalyzer()
        self._view_creator = ViewCreator()
        self._validator = Validator()

    def _conn(self, account: str):
        key = account.upper()
        with self._conn_lock:
            if key not in self._conns:
                self._conns[key] = build_snowflake_conn(self.config, key)
        return self._conns[key]

    def run(self) -> None:
        # Inventory always loaded from CSPL account
        inventory_conn = self._conn("CSPL")
        specs = load_inventory(inventory_conn, self.config, self.account_filter)

        if self.table_filter:
            specs = [s for s in specs if s.key == self.table_filter]

        self.checkpoint.seed(specs)
        pending = self.checkpoint.get_pending()

        # Rebuild TableSpec objects from pending checkpoint rows for resume
        spec_map = {s.key: s for s in specs}
        pending_specs = [spec_map[r["table_key"]] for r in pending if r["table_key"] in spec_map]

        log.info(f"Migration starting: {len(pending_specs)} tables to process")

        with concurrent.futures.ThreadPoolExecutor(
            max_workers=self.config.pipeline.concurrency,
            thread_name_prefix="migrator",
        ) as pool:
            futures = {pool.submit(self._migrate_one, spec): spec for spec in pending_specs}
            for future in concurrent.futures.as_completed(futures):
                spec = futures[future]
                try:
                    result = future.result()
                    log.info(f"[{spec.key}] {result.status}")
                except Exception as exc:
                    log.error(f"[{spec.key}] UNHANDLED ERROR: {exc}", exc_info=True)
                    self.checkpoint.update_step(spec.key, "overall", StepStatus.FAILED, str(exc))

        summary = self.checkpoint.summary()
        log.info(f"Migration complete: {summary}")
        paths = generate_report(self.checkpoint)
        log.info(f"Report written: {paths}")

    def _migrate_one(self, spec: TableSpec) -> MigrationResult:
        conn = self._conn(spec.account)
        catalog = spec.polaris_catalog
        dry_run = self.config.pipeline.dry_run
        cfg = self.config

        self.checkpoint.mark_started(spec.key)

        # Skip tables with no Polaris catalog assigned in the mapping table
        if not catalog:
            log.warning(f"[{spec.key}] No Polaris catalog assigned (POLARIS_CATALOG_INTEGRATION is null) — SKIPPED")
            self.checkpoint.update_step(spec.key, "overall", StepStatus.SKIPPED,
                                        "POLARIS_CATALOG_INTEGRATION not set in mapping table")
            return MigrationResult(status="SKIPPED")

        # Step 1: Iceberg existence check
        if not self._iceberg_exists(conn, spec, catalog):
            log.warning(f"[{spec.key}] Iceberg table not found in {catalog} — SKIPPED")
            self.checkpoint.update_step(spec.key, "overall", StepStatus.SKIPPED,
                                        "Iceberg table not found in Polaris")
            return MigrationResult(status="SKIPPED")

        # Step 2: Backup clone
        if not dry_run:
            _create_backup(conn, spec)
        self.checkpoint.update_step(spec.key, "step_backup", StepStatus.SUCCESS)

        # Step 3: Schema diff
        sf_cols = self._analyzer.get_sf_columns(conn, spec.source_db, spec.source_schema, spec.source_table)
        ice_cols = self._analyzer.get_ice_columns(conn, catalog, spec.iceberg_namespace, spec.iceberg_table)
        mapping = self._analyzer.compare(sf_cols, ice_cols)

        if mapping.type_conflicts:
            log.warning(f"[{spec.key}] Type conflicts: {mapping.type_conflicts}")
        self.checkpoint.update_step(spec.key, "step_schema_diff", StepStatus.SUCCESS)

        # Step 4: Pre-counts (live table — backup may not reflect latest writes yet)
        pre = self._validator.row_counts(conn, spec, catalog, use_backup=False)

        # Step 5: Data gap fill
        if not cfg.pipeline.skip_data_gap and not dry_run:
            filler = DataGapFiller(
                config=cfg,
                conn=conn,
                duckdb_fallback=cfg.pipeline.force_duckdb_fallback,
            )
            filler.fill(spec, mapping, catalog)
        self.checkpoint.update_step(spec.key, "step_data_gap", StepStatus.SUCCESS)

        # Post-counts (backup gives a stable snapshot of Snowflake at backup time)
        post = self._validator.row_counts(conn, spec, catalog, use_backup=True)
        self.checkpoint.update_counts(spec.key, pre.sf_count, pre.ice_count, post.ice_count)

        if post.coverage_pct < cfg.thresholds.min_iceberg_coverage_pct:
            log.warning(
                f"[{spec.key}] Coverage {post.coverage_pct:.1f}% < threshold "
                f"{cfg.thresholds.min_iceberg_coverage_pct}%"
            )

        # Step 6: View creation
        self._view_creator.create(conn, spec, mapping, catalog, dry_run=dry_run)
        self.checkpoint.update_step(spec.key, "step_view", StepStatus.SUCCESS)

        # Step 7: Smoke test
        smoke = self._validator.smoke_test(conn, spec, cfg.thresholds.smoke_test_min_rows)
        if not smoke.passed and not dry_run:
            raise RuntimeError(
                f"Smoke test failed: missing columns. "
                f"_fivetran_deleted={smoke.has_fivetran_deleted}, "
                f"_fivetran_synced={smoke.has_fivetran_synced}"
            )
        self.checkpoint.update_step(spec.key, "step_smoke_test", StepStatus.SUCCESS)
        self.checkpoint.update_step(spec.key, "overall", StepStatus.SUCCESS)

        return MigrationResult(
            status="SUCCESS",
            pre_sf=pre.sf_count,
            pre_ice=pre.ice_count,
            post_ice=post.ice_count,
        )

    def _iceberg_exists(self, conn, spec: TableSpec, catalog: str) -> bool:
        try:
            rows = run_query(
                conn,
                f'SHOW TABLES LIKE %s IN {catalog}."{spec.iceberg_namespace}"',
                (spec.iceberg_table,),
            )
            return len(rows) > 0
        except Exception:
            return False


def _create_backup(conn, spec: TableSpec) -> None:
    # Check for naming collision
    existing = run_query(
        conn,
        f"""
        SELECT COUNT(*) AS cnt FROM {spec.source_db}.INFORMATION_SCHEMA.TABLES
        WHERE TABLE_SCHEMA = %s AND TABLE_NAME = %s
        """,
        (spec.source_schema.upper(), f"{spec.source_table}_BACKUP_FIVETRAN"),
    )
    if existing[0]["CNT"] > 0:
        log.info(f"[{spec.backup_fqn}] Backup already exists, skipping clone")
        return

    run_statement(
        conn,
        f"CREATE TABLE {spec.backup_fqn} CLONE {spec.snowflake_fqn}",
    )
    log.info(f"Created backup: {spec.backup_fqn}")
