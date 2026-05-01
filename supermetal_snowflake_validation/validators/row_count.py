"""
validators/row_count.py — Row count comparison between Snowflake and StarRocks.

Fivetran (Snowflake) is batch-based; Supermetal (StarRocks) is real-time.
This means StarRocks may have *more* rows than Snowflake (it's ahead), which
is expected.  The validator flags only when StarRocks is significantly *behind*.

Metadata column mapping:
    Snowflake  _fivetran_deleted  →  StarRocks  _sm_deleted
    Snowflake  _fivetran_synced   →  StarRocks  _sm_version
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Optional


# Threshold: percentage difference that triggers a WARNING vs OK
DEFAULT_WARN_PCT = 1.0   # warn if delta > 1 %
DEFAULT_ERROR_PCT = 5.0  # error if delta > 5 %


@dataclass
class RowCountResult:
    table_name: str
    snowflake_count: Optional[int]
    starrocks_count: Optional[int]
    delta: Optional[int]            # starrocks - snowflake (positive = SR ahead)
    delta_pct: Optional[float]      # relative to snowflake count
    status: str                     # "OK" | "WARNING" | "ERROR" | "SKIP"
    note: str = ""


def _count_rows(cursor, full_table_ref: str, deleted_col: Optional[str]) -> int:
    """
    Count non-deleted rows in *full_table_ref*.
    If *deleted_col* is None, counts all rows.
    """
    where = f"WHERE COALESCE({deleted_col}, FALSE) = FALSE" if deleted_col else ""
    cursor.execute(f"SELECT COUNT(*) FROM {full_table_ref} {where}")
    return cursor.fetchone()[0]


def _has_column(cursor, table_ref: str, column: str, system: str) -> bool:
    """Quick check whether *column* exists in *table_ref*."""
    try:
        cursor.execute(f"SELECT {column} FROM {table_ref} LIMIT 0")
        cursor.fetchall()  # must consume result to avoid "Unread result" on MySQL connector
        return True
    except Exception:
        return False


def _classify(delta: int, sf_count: int, warn_pct: float, error_pct: float) -> tuple[str, str]:
    """
    Return (status, note) for a row-count pair.

    If StarRocks is *ahead* (delta > 0), that is expected (real-time vs batch).
    If StarRocks is *behind* (delta < 0), that is suspicious.
    """
    if sf_count == 0:
        return ("OK", "Snowflake table is empty")

    pct = abs(delta / sf_count) * 100

    if delta > 0:
        note = f"StarRocks is ahead by {delta:,} rows ({pct:.2f}%) — expected for real-time sync"
        return ("OK", note)

    # StarRocks is behind
    if pct <= warn_pct:
        return ("OK", f"Delta {abs(delta):,} rows ({pct:.2f}%) — within tolerance")
    if pct <= error_pct:
        return ("WARNING", f"StarRocks behind by {abs(delta):,} rows ({pct:.2f}%)")
    return ("ERROR", f"StarRocks behind by {abs(delta):,} rows ({pct:.2f}%) — exceeds {error_pct}% threshold")


def run(
    sf_conn,
    sr_conn,
    database: str,
    schema: str,
    namespace: str,
    tables: list[str],
    warn_pct: float = DEFAULT_WARN_PCT,
    error_pct: float = DEFAULT_ERROR_PCT,
) -> list[RowCountResult]:
    """
    For each table in *tables*, compare the Snowflake and StarRocks row counts.
    Returns one RowCountResult per table.
    """
    results: list[RowCountResult] = []
    sf_cur = sf_conn.cursor()
    sr_cur = sr_conn.cursor()

    for table in sorted(tables):
        sf_ref = f"{database}.{schema}.{table}"
        # Backtick the namespace — dotted names like supermetal.risk_db.risk_db
        # must be quoted as a single identifier, not parsed as nested paths.
        sr_ref = f"`{namespace}`.`{table}`"

        try:
            # Determine whether the soft-delete column exists on each side
            sf_del_col = "_fivetran_deleted" if _has_column(sf_cur, sf_ref, "_fivetran_deleted", "snowflake") else None
            sr_del_col = "_sm_deleted" if _has_column(sr_cur, sr_ref, "_sm_deleted", "starrocks") else None

            sf_count = _count_rows(sf_cur, sf_ref, sf_del_col)
            sr_count = _count_rows(sr_cur, sr_ref, sr_del_col)

            delta = sr_count - sf_count
            delta_pct = (delta / sf_count * 100) if sf_count else None
            status, note = _classify(delta, sf_count, warn_pct, error_pct)

            if not sf_del_col:
                note += " [no _fivetran_deleted on SF side — raw count used]"
            if not sr_del_col:
                note += " [no _sm_deleted on SR side — raw count used]"

            results.append(RowCountResult(
                table_name=table,
                snowflake_count=sf_count,
                starrocks_count=sr_count,
                delta=delta,
                delta_pct=round(delta_pct, 4) if delta_pct is not None else None,
                status=status,
                note=note,
            ))

        except Exception as exc:
            results.append(RowCountResult(
                table_name=table,
                snowflake_count=None,
                starrocks_count=None,
                delta=None,
                delta_pct=None,
                status="SKIP",
                note=f"Query error: {exc}",
            ))

    sf_cur.close()
    sr_cur.close()
    return results
