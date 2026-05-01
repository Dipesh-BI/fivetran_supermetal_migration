"""
main.py — CLI entry point for the Supermetal migration validation tool.

Usage examples:
    # Validate all mappings in mapping.xlsx
    python main.py

    # Only validate a specific Snowflake account
    python main.py --account CFSPL

    # Run only specific checks
    python main.py --checks existence,rowcount

    # Limit row-count checks to specific tables
    python main.py --tables application,lead

    # Adjust warning/error thresholds (as % of Snowflake row count)
    python main.py --warn-pct 2 --error-pct 10

    # Custom output file
    python main.py --output /tmp/my_report.html
"""

from __future__ import annotations

import argparse
import sys
from datetime import datetime
from pathlib import Path

import config as cfg
from connectors import snowflake_conn, starrocks_conn
from report.generator import ValidationResult, generate_html
from validators import row_count as rc_validator
from validators import schema_compare as schema_validator
from validators import table_existence as te_validator


# ── CLI ───────────────────────────────────────────────────────────────────────

def parse_args(argv=None) -> argparse.Namespace:
    p = argparse.ArgumentParser(
        description="Validate Snowflake→Iceberg (Supermetal) migration data."
    )
    p.add_argument(
        "--account",
        help="Limit to a single Snowflake account (CSPL | CFSPL | CAPL).",
    )
    p.add_argument(
        "--tables",
        help="Comma-separated table names to check. Default: all common tables.",
    )
    p.add_argument(
        "--checks",
        default="existence,rowcount,schema",
        help="Comma-separated checks to run: existence, rowcount, schema. Default: all.",
    )
    p.add_argument(
        "--warn-pct",
        type=float,
        default=1.0,
        help="Row-count delta %% that triggers a WARNING. Default: 1.0",
    )
    p.add_argument(
        "--error-pct",
        type=float,
        default=5.0,
        help="Row-count delta %% that triggers an ERROR. Default: 5.0",
    )
    p.add_argument(
        "--output",
        help="Output HTML file path. Default: report_YYYYMMDD_HHMMSS.html",
    )
    p.add_argument(
        "--mapping",
        help="Path to mapping.xlsx. Default: ./mapping.xlsx",
    )
    return p.parse_args(argv)


# ── Per-mapping validation ────────────────────────────────────────────────────

def validate_mapping(
    mapping: cfg.MappingEntry,
    checks: set[str],
    table_filter: list[str] | None,
    warn_pct: float,
    error_pct: float,
) -> ValidationResult:
    result = ValidationResult(
        mapping_label=str(mapping),
        snowflake_account=mapping.snowflake_account,
        snowflake_db=mapping.snowflake_db,
        snowflake_schema=mapping.snowflake_schema_name,
        starrocks_namespace=mapping.starrocks_namespace or "N/A",
    )

    # ── Connect ───────────────────────────────────────────────────────────
    print(f"\n[{mapping.snowflake_account}] Connecting to Snowflake …", flush=True)
    try:
        sf_conn = snowflake_conn.get_connection(
            account_name=mapping.snowflake_account,
            database=mapping.snowflake_db,
            schema=mapping.snowflake_schema_name,
        )
        print(f"[{mapping.snowflake_account}] Snowflake connected.", flush=True)
    except Exception as exc:
        result.errors.append(f"Snowflake connection failed: {exc}")
        print(f"[{mapping.snowflake_account}] Snowflake connection FAILED: {exc}", flush=True)
        sf_conn = None

    print(f"[{mapping.snowflake_account}] Connecting to StarRocks …", flush=True)
    try:
        sr_conn = starrocks_conn.get_connection(
            catalog=mapping.starrocks_catalog,
            namespace=mapping.starrocks_namespace,
        )
        print(f"[{mapping.snowflake_account}] StarRocks connected.", flush=True)
    except Exception as exc:
        result.errors.append(f"StarRocks connection failed: {exc}")
        print(f"[{mapping.snowflake_account}] StarRocks connection FAILED: {exc}", flush=True)
        sr_conn = None

    if sf_conn is None or sr_conn is None:
        return result

    # Ensure we have a namespace to query StarRocks against
    sr_namespace = mapping.starrocks_namespace
    if not sr_namespace:
        result.errors.append(
            "StarRocks namespace not configured in mapping.xlsx — "
            "fill in the 'namespace' column to enable StarRocks queries."
        )
        return result

    # ── Table existence ───────────────────────────────────────────────────
    if "existence" in checks:
        print(f"[{mapping.snowflake_account}] Checking table existence …", flush=True)
        te_result = te_validator.run(
            sf_conn, sr_conn,
            database=mapping.snowflake_db,
            schema=mapping.snowflake_schema_name,
            namespace=sr_namespace,
        )
        result.table_existence = te_result
        print(
            f"[{mapping.snowflake_account}] Tables — SF:{len(te_result.snowflake_tables)} "
            f"SR:{len(te_result.starrocks_tables)} "
            f"missing_in_SR:{len(te_result.missing_in_starrocks)}",
            flush=True,
        )

    # ── Determine tables to validate ──────────────────────────────────────
    if table_filter:
        tables_to_check = [t.upper() for t in table_filter]
    elif result.table_existence:
        tables_to_check = sorted(result.table_existence.common_tables)
    else:
        tables_to_check = []

    # ── Row counts ────────────────────────────────────────────────────────
    if "rowcount" in checks and tables_to_check:
        print(
            f"[{mapping.snowflake_account}] Checking row counts for {len(tables_to_check)} tables …",
            flush=True,
        )
        rc_results = rc_validator.run(
            sf_conn, sr_conn,
            database=mapping.snowflake_db,
            schema=mapping.snowflake_schema_name,
            namespace=sr_namespace,
            tables=tables_to_check,
            warn_pct=warn_pct,
            error_pct=error_pct,
        )
        result.row_counts = rc_results
        ok = sum(1 for r in rc_results if r.status == "OK")
        print(
            f"[{mapping.snowflake_account}] Row counts — {ok}/{len(rc_results)} OK",
            flush=True,
        )

    # ── Schema comparison ─────────────────────────────────────────────────
    if "schema" in checks and tables_to_check:
        print(
            f"[{mapping.snowflake_account}] Comparing schemas for {len(tables_to_check)} tables …",
            flush=True,
        )
        sc_results = schema_validator.run(
            sf_conn, sr_conn,
            database=mapping.snowflake_db,
            schema=mapping.snowflake_schema_name,
            namespace=sr_namespace,
            tables=tables_to_check,
        )
        result.schema_comparisons = sc_results
        ok = sum(1 for s in sc_results if s.status == "OK")
        print(
            f"[{mapping.snowflake_account}] Schemas — {ok}/{len(sc_results)} OK",
            flush=True,
        )

    # ── Close connections ─────────────────────────────────────────────────
    try:
        sf_conn.close()
    except Exception:
        pass
    try:
        sr_conn.close()
    except Exception:
        pass

    return result


# ── Main ──────────────────────────────────────────────────────────────────────

def main(argv=None):
    args = parse_args(argv)

    checks = {c.strip().lower() for c in args.checks.split(",")}
    table_filter = [t.strip() for t in args.tables.split(",")] if args.tables else None
    output_path = args.output or f"report_{datetime.now().strftime('%Y%m%d_%H%M%S')}.html"

    # Load mapping
    try:
        mappings = cfg.load_mapping(args.mapping)
    except Exception as exc:
        print(f"ERROR: Could not load mapping.xlsx — {exc}")
        sys.exit(1)

    if not mappings:
        print("ERROR: No valid rows found in mapping.xlsx")
        sys.exit(1)

    # Filter by account if requested
    if args.account:
        mappings = [m for m in mappings if m.snowflake_account.upper() == args.account.upper()]
        if not mappings:
            print(f"ERROR: No mapping entries for account '{args.account}'")
            sys.exit(1)

    print(f"\nSupermetal Migration Validator")
    print(f"Mappings to validate : {len(mappings)}")
    print(f"Checks               : {', '.join(sorted(checks))}")
    print(f"Table filter         : {', '.join(table_filter) if table_filter else 'all common tables'}")
    print(f"Row count thresholds : warn={args.warn_pct}%  error={args.error_pct}%")
    print(f"Output               : {output_path}")

    all_results: list[ValidationResult] = []
    for mapping in mappings:
        print(f"\n{'='*60}")
        print(f"Validating: {mapping}")
        print("="*60)
        vr = validate_mapping(
            mapping=mapping,
            checks=checks,
            table_filter=table_filter,
            warn_pct=args.warn_pct,
            error_pct=args.error_pct,
        )
        all_results.append(vr)

    # Generate report
    generate_html(all_results, output_path)
    print(f"\n✓ Report written to: {Path(output_path).resolve()}")

    # Print console summary
    print("\n── Summary ─────────────────────────────────────────────")
    for vr in all_results:
        print(f"  {vr.overall_status:8}  {vr.mapping_label}")
    print()


if __name__ == "__main__":
    main()
