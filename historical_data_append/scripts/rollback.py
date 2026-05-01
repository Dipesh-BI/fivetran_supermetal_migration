#!/usr/bin/env python3
"""
Rollback: replace migrated VIEWs back with the original Fivetran table from backup clone.
Safe to run multiple times (idempotent).

Usage:
    python scripts/rollback.py --table "CSPL|MYDB|PUBLIC|ORDERS"
    python scripts/rollback.py --account CSPL
    python scripts/rollback.py --status FAILED
    python scripts/rollback.py --all  (DANGER: rolls back all SUCCESS tables too)

Each rollback:
  1. DROPs the VIEW
  2. Creates TABLE from the _backup_fivetran clone
  3. Verifies row counts match
"""

import argparse
import logging
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

from src.checkpoint import CheckpointStore
from src.config import load_config
from src.connections import build_snowflake_conn, run_query, run_statement

log = logging.getLogger(__name__)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Rollback migrated views to Fivetran tables")
    parser.add_argument("--config", default="config/settings.yaml")
    parser.add_argument("--table", help="Rollback a single table: ACCOUNT|DB|SCHEMA|TABLE")
    parser.add_argument("--account", choices=["CSPL", "CFSPL"])
    parser.add_argument("--status", choices=["FAILED", "SKIPPED", "SUCCESS"],
                        help="Rollback all tables with this status")
    parser.add_argument("--all", action="store_true", help="Rollback ALL migrated tables")
    parser.add_argument("--dry-run", action="store_true")
    return parser.parse_args()


def rollback_table(conn, record: dict, dry_run: bool) -> bool:
    db = record["source_database"]
    schema = record["source_schema"]
    table = record["source_table"]
    backup = f"{db}.{schema}.{table}_backup_fivetran"
    view = f"{db}.{schema}.{table}"

    # Confirm backup exists
    rows = run_query(
        conn,
        f"""
        SELECT COUNT(*) AS cnt FROM {db}.INFORMATION_SCHEMA.TABLES
        WHERE TABLE_SCHEMA = %s AND TABLE_NAME = %s AND TABLE_TYPE = 'BASE TABLE'
        """,
        (schema.upper(), f"{table}_BACKUP_FIVETRAN"),
    )
    if not rows or rows[0]["CNT"] == 0:
        log.error(f"Backup not found: {backup} — cannot rollback {view}")
        return False

    log.info(f"Rolling back {view} from {backup}")
    if dry_run:
        log.info("  DRY RUN: would DROP VIEW and CLONE backup")
        return True

    run_statement(conn, f"DROP VIEW IF EXISTS {view}")
    run_statement(conn, f"CREATE TABLE {view} CLONE {backup}")

    # Verify counts match
    orig = run_query(conn, f"SELECT COUNT(*) AS cnt FROM {backup}")
    restored = run_query(conn, f"SELECT COUNT(*) AS cnt FROM {view}")
    orig_cnt = orig[0]["CNT"] if orig else -1
    rest_cnt = restored[0]["CNT"] if restored else -1

    if orig_cnt != rest_cnt:
        log.warning(f"  Count mismatch after rollback: backup={orig_cnt}, restored={rest_cnt}")
    else:
        log.info(f"  Rollback complete: {view} ({rest_cnt} rows)")
    return True


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
    args = parse_args()
    config = load_config(args.config)

    checkpoint = CheckpointStore(config.pipeline.checkpoint_path)
    all_records = checkpoint.get_all()

    # Select records to rollback
    if args.table:
        records = [r for r in all_records if r["table_key"] == args.table]
    elif args.account:
        records = [r for r in all_records if r["account"].upper() == args.account.upper()]
    elif args.status:
        records = [r for r in all_records if r["overall_status"] == args.status]
    elif args.all:
        records = all_records
    else:
        print("Specify --table, --account, --status, or --all")
        sys.exit(1)

    if not records:
        log.info("No matching tables found in checkpoint")
        return

    log.info(f"Rolling back {len(records)} table(s) | dry_run={args.dry_run}")

    conns = {
        "CSPL": build_snowflake_conn(config, "CSPL"),
        "CFSPL": build_snowflake_conn(config, "CFSPL"),
    }

    success = failed = 0
    for r in records:
        conn = conns[r["account"].upper()]
        if rollback_table(conn, r, args.dry_run):
            success += 1
        else:
            failed += 1

    log.info(f"Rollback done: {success} succeeded, {failed} failed")


if __name__ == "__main__":
    main()
