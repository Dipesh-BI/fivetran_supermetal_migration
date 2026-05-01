#!/usr/bin/env python3
"""
Step-by-step pipeline test runner. Runs each migration step individually
and prints the SQL and result at every stage. Safe: uses dry_run=True for
destructive steps (backup, view creation) unless --execute is passed.
"""
import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

from src.config import load_config
from src.connections import build_snowflake_conn, run_query, run_statement
from src.inventory import load_inventory
from src.schema_analyzer import SchemaAnalyzer
from src.data_gap_filler import DataGapFiller
from src.view_creator import ViewCreator
from src.validator import Validator


SEP = "─" * 70


def step(n, title):
    print(f"\n{'='*70}")
    print(f"  STEP {n}: {title}")
    print(f"{'='*70}")


def run_test(inventory_table: str, execute: bool, limit=None):
    cfg = load_config(
        "config/settings.yaml",
        overrides={"inventory": {"inventory_table": inventory_table}}
    )

    print(f"\n{'='*70}")
    print("  PIPELINE TEST — STEP BY STEP")
    print(f"  Inventory table : {inventory_table}")
    print(f"  Mode            : {'EXECUTE (writes enabled)' if execute else 'DRY RUN (no writes)'}")
    print(f"{'='*70}")

    # ── Load inventory ────────────────────────────────────────────────────
    step(0, "Load inventory from mapping table")
    inv_conn = build_snowflake_conn(cfg, "CSPL")
    specs = load_inventory(inv_conn, cfg)
    print(f"  Tables found: {len(specs)}")
    if not specs:
        print("  ERROR: No rows returned. Check filters in inventory SQL.")
        return

    spec = specs[0]
    print(f"\n  Source table  : {spec.snowflake_fqn}")
    print(f"  Iceberg table : {spec.polaris_catalog}.{spec.polaris_fqn}")
    print(f"  Primary keys  : {spec.primary_keys}")
    print(f"  Gap fill      : {spec.gap_fill_strategy}")
    print(f"  Refresh strat : {spec.refresh_strategy}")

    # Connect to the source account
    conn = build_snowflake_conn(cfg, spec.account)
    catalog = spec.polaris_catalog

    # ── Step 1: Iceberg existence check ──────────────────────────────────
    step(1, "Check Iceberg table exists in Polaris")
    exists_sql = f'SHOW TABLES LIKE \'{spec.iceberg_table}\' IN {catalog}."{spec.iceberg_namespace}"'
    print(f"  SQL: {exists_sql}")
    try:
        rows = run_query(conn, exists_sql)
        exists = len(rows) > 0
        print(f"  Result: {'EXISTS ✓' if exists else 'NOT FOUND — pipeline would SKIP this table'}")
        if not exists:
            print(f"\n  Iceberg table does not exist yet. ETL hasn't synced it. Stopping here.")
            return
    except Exception as e:
        print(f"  ERROR: {e}")
        print("  Pipeline would SKIP this table.")
        return

    # ── Step 2: Backup clone ──────────────────────────────────────────────
    step(2, "Backup clone (zero-copy)")
    backup_sql = f"CREATE TABLE {spec.backup_fqn} CLONE {spec.snowflake_fqn}"
    print(f"  SQL: {backup_sql}")

    # Check if backup already exists
    check = run_query(conn, f"""
        SELECT COUNT(*) AS CNT FROM {spec.source_db}.INFORMATION_SCHEMA.TABLES
        WHERE TABLE_SCHEMA = '{spec.source_schema.upper()}'
          AND TABLE_NAME = '{spec.source_table.upper()}_BACKUP_FIVETRAN'
    """)
    already_exists = check[0]["CNT"] > 0
    if already_exists:
        print(f"  Backup already exists at {spec.backup_fqn} — skipping clone.")
    elif execute:
        run_statement(conn, backup_sql)
        print(f"  ✓ Backup created: {spec.backup_fqn}")
    else:
        print(f"  DRY RUN — would execute above SQL")

    # ── Step 3: Schema diff ───────────────────────────────────────────────
    step(3, "Schema diff: Snowflake vs Iceberg columns")
    analyzer = SchemaAnalyzer()
    sf_cols = analyzer.get_sf_columns(conn, spec.source_db, spec.source_schema, spec.source_table)
    ice_cols = analyzer.get_ice_columns(conn, catalog, spec.iceberg_namespace, spec.iceberg_table)
    mapping = analyzer.compare(sf_cols, ice_cols)

    print(f"  Snowflake columns  : {len(sf_cols)}")
    print(f"  Iceberg columns    : {len(ice_cols)}")
    print(f"  Matched columns    : {len(mapping.matched)}")
    print(f"  Snowflake-only     : {[c.name for c in mapping.sf_only]}")
    print(f"  Iceberg-only       : {[c.name for c in mapping.ice_only]}")
    if mapping.type_conflicts:
        print(f"  ⚠ Type conflicts   : {mapping.type_conflicts}")
    else:
        print(f"  Type conflicts     : none")

    # ── Step 4: Row counts (pre) ──────────────────────────────────────────
    step(4, "Pre-migration row counts")
    validator = Validator()
    pre = validator.row_counts(conn, spec, catalog, use_backup=False)
    print(f"  Snowflake rows     : {pre.sf_count:,}")
    print(f"  Iceberg rows (pre) : {pre.ice_count:,}")
    print(f"  Coverage           : {pre.coverage_pct:.1f}%")

    # ── Step 5: Gap fill ──────────────────────────────────────────────────
    step(5, f"Data gap fill (strategy: {spec.gap_fill_strategy})")
    filler = DataGapFiller(config=cfg, conn=conn, row_limit=limit)
    if limit:
        print(f"  (TEST MODE: capped at {limit:,} rows)")
    if spec.gap_fill_strategy == "MERGE_DELETED":
        print("  Strategy: MERGE_DELETED — INSERT _fivetran_deleted=TRUE rows (Supermetal never writes these)")
        gap_sql = filler._build_insert_deleted_sql(spec, mapping, catalog)
        label = "INSERT SQL"
    else:
        print("  Strategy: MERGE_ALL — full MERGE, all rows (history mode schema)")
        gap_sql = filler._build_merge_sql(spec, mapping, catalog, filler._pk_join(spec, "ice", "sf"))
        label = "MERGE SQL"
    print(f"  {label}:\n{gap_sql}")
    if execute:
        result = filler.fill(spec, mapping, catalog)
        if result.error:
            print(f"  ⚠ Gap fill SKIPPED: {result.error}")
        else:
            print(f"  ✓ Gap fill done. Rows inserted: {result.rows_inserted:,} (used_duckdb={result.used_duckdb})")
    else:
        print("  DRY RUN — would execute above SQL")

    # ── Step 6: View DDL ──────────────────────────────────────────────────
    step(6, "View DDL")
    vc = ViewCreator()
    ddl = vc.build_ddl(spec, mapping, catalog)
    print(f"  DDL:\n{ddl}")
    if execute:
        vc.create(conn, spec, mapping, catalog)  # handles DROP TABLE before CREATE VIEW
        print(f"\n  ✓ View created: {spec.snowflake_fqn}")
    else:
        print("\n  DRY RUN — would execute above DDL")

    # ── Step 7: Post counts + smoke test ─────────────────────────────────
    step(7, "Post-migration row counts + smoke test")
    # In dry run, backup doesn't exist — count from live table
    post = validator.row_counts(conn, spec, catalog, use_backup=execute)
    print(f"  Iceberg rows (post): {post.ice_count:,}")
    print(f"  Coverage           : {post.coverage_pct:.1f}%")
    if post.coverage_pct < cfg.thresholds.min_iceberg_coverage_pct:
        print(f"  ⚠ WARNING: below {cfg.thresholds.min_iceberg_coverage_pct}% threshold")

    if execute:
        smoke = validator.smoke_test(conn, spec, cfg.thresholds.smoke_test_min_rows)
        print(f"  _fivetran_deleted  : {'✓' if smoke.has_fivetran_deleted else '✗ MISSING'}")
        print(f"  _fivetran_synced   : {'✓' if smoke.has_fivetran_synced else '✗ MISSING'}")
        print(f"  Smoke test         : {'PASSED ✓' if smoke.passed else 'FAILED ✗'}")
    else:
        print("  DRY RUN — skipping smoke test (view not created yet)")

    print(f"\n{'='*70}")
    print("  DONE")
    print(f"{'='*70}\n")

    conn.close()
    inv_conn.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--table", default="SNOWFLAKE_MANAGER.DATA_ENGG_JOBS.snowflake_migrated_tables_final_mapping_test_pipeline_dipesh")
    parser.add_argument("--execute", action="store_true", help="Actually run writes (backup, gap fill, view creation)")
    parser.add_argument("--limit", type=int, default=None, help="Cap gap fill to N rows (for testing)")
    args = parser.parse_args()
    run_test(args.table, args.execute, args.limit)
