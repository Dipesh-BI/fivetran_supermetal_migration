#!/usr/bin/env python3
"""
Fivetran → Iceberg/Polaris migration runner.

Usage:
    python scripts/run_migration.py [OPTIONS]

Options:
    --config PATH         Path to settings.yaml (default: config/settings.yaml)
    --dry-run             Schema analysis and counts only; no writes
    --skip-data-gap       Create views only; assume gap fill already done
    --concurrency N       Parallel workers (default: from config)
    --account CSPL|CFSPL  Migrate only one account
    --table KEY           Migrate a single table: "ACCT|DB|SCHEMA|TABLE"
    --force-duckdb        Always use DuckDB/pyiceberg fallback for gap fill
    --reset               Drop checkpoint and restart from scratch (caution!)

Resume behavior: re-running without --reset resumes from the last checkpoint.
Tables with status=SUCCESS are automatically skipped.

Examples:
    python scripts/run_migration.py --dry-run
    python scripts/run_migration.py --concurrency 8
    python scripts/run_migration.py --account CFSPL --concurrency 4
    python scripts/run_migration.py --table "CSPL|MYDB|PUBLIC|ORDERS"
    python scripts/run_migration.py --skip-data-gap  # view creation only
"""

import argparse
import logging
import os
import sqlite3
import sys
from pathlib import Path

# Allow running from repo root
sys.path.insert(0, str(Path(__file__).parent.parent))

from src.config import load_config
from src.pipeline import MigrationPipeline


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Fivetran → Iceberg migration")
    parser.add_argument("--config", default="config/settings.yaml")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--skip-data-gap", action="store_true")
    parser.add_argument("--concurrency", type=int)
    parser.add_argument("--account", choices=["CSPL", "CFSPL", "CAPL", "cspl", "cfspl", "capl"])
    parser.add_argument("--table", help="Single table key: ACCOUNT|DB|SCHEMA|TABLE")
    parser.add_argument("--force-duckdb", action="store_true")
    parser.add_argument("--reset", action="store_true")
    return parser.parse_args()


def setup_logging() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(threadName)s — %(message)s",
        handlers=[
            logging.StreamHandler(sys.stdout),
            logging.FileHandler("migration.log", encoding="utf-8"),
        ],
    )


def main() -> None:
    args = parse_args()
    setup_logging()
    log = logging.getLogger(__name__)

    overrides: dict = {}
    if args.dry_run:
        overrides.setdefault("pipeline", {})["dry_run"] = True
    if args.skip_data_gap:
        overrides.setdefault("pipeline", {})["skip_data_gap"] = True
    if args.concurrency:
        overrides.setdefault("pipeline", {})["concurrency"] = args.concurrency
    if args.force_duckdb:
        overrides.setdefault("pipeline", {})["force_duckdb_fallback"] = True

    config = load_config(args.config, overrides)

    if args.reset:
        cp = config.pipeline.checkpoint_path
        if Path(cp).exists():
            log.warning(f"Deleting checkpoint: {cp}")
            Path(cp).unlink()

    log.info(
        f"Starting migration | dry_run={config.pipeline.dry_run} "
        f"skip_data_gap={config.pipeline.skip_data_gap} "
        f"concurrency={config.pipeline.concurrency}"
    )

    pipeline = MigrationPipeline(
        config=config,
        account_filter=args.account.upper() if args.account else None,
        table_filter=args.table,
    )
    pipeline.run()


if __name__ == "__main__":
    main()
