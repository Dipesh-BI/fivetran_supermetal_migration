"""
validators/schema_compare.py — Column-level schema comparison.

Handles the metadata column rename between systems:
    Snowflake  _fivetran_synced   →  StarRocks  _sm_version
    Snowflake  _fivetran_deleted  →  StarRocks  _sm_deleted

Type comparison is intentionally loose (base type only, no size/precision),
because Snowflake and Iceberg/StarRocks use different type vocabularies.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field


# ── Metadata column mapping ───────────────────────────────────────────────────
# Keys = Snowflake names, values = StarRocks equivalents
FIVETRAN_TO_SUPERMETAL: dict[str, str] = {
    "_fivetran_synced": "_sm_version",
    "_fivetran_deleted": "_sm_deleted",
}
SUPERMETAL_TO_FIVETRAN = {v: k for k, v in FIVETRAN_TO_SUPERMETAL.items()}

# Supermetal infrastructure columns — always present in StarRocks, never in
# Snowflake. Exclude from "missing in Snowflake" drift reporting.
SUPERMETAL_ONLY_COLS = {"_sm_deleted", "_sm_version"}

# These metadata columns have known intentional type differences between systems:
#   _sm_version  : Fivetran stores TIMESTAMP_TZ, Supermetal uses BIGINT (version seq)
#   _sm_deleted  : Fivetran stores BOOLEAN, Supermetal uses TINYINT
# Skip type comparison for them — their presence/absence matters, not their type.
SKIP_TYPE_CHECK_COLS = {"_sm_version", "_sm_deleted"}

# ── Type families ─────────────────────────────────────────────────────────────
# Columns are type-compatible when both sides map to the same family.
# This avoids false drift between e.g. Snowflake NUMBER(38,0) and StarRocks BIGINT.
_TYPE_FAMILY: dict[str, str] = {
    # Numeric — any numeric-to-numeric is not drift
    "INT":       "NUMERIC", "INTEGER":  "NUMERIC", "BIGINT":   "NUMERIC",
    "SMALLINT":  "NUMERIC", "TINYINT":  "NUMERIC", "INT64":    "NUMERIC",
    "FLOAT":     "NUMERIC", "FLOAT32":  "NUMERIC", "FLOAT64":  "NUMERIC",
    "DOUBLE":    "NUMERIC", "REAL":     "NUMERIC",
    "DECIMAL":   "NUMERIC", "NUMERIC":  "NUMERIC", "NUMBER":   "NUMERIC",
    # String
    "VARCHAR":   "STRING",  "TEXT":     "STRING",  "STRING":   "STRING",
    "CHAR":      "STRING",  "CHARACTER VARYING": "STRING",
    # Boolean
    "BOOLEAN":   "BOOLEAN", "BOOL":     "BOOLEAN",
    # Timestamp
    "TIMESTAMP":     "TIMESTAMP", "DATETIME":      "TIMESTAMP",
    "TIMESTAMP_NTZ": "TIMESTAMP", "TIMESTAMP_TZ":  "TIMESTAMP",
    "TIMESTAMP_LTZ": "TIMESTAMP",
}


def _type_family(raw: str) -> str:
    """Return the type family for cross-system compatibility comparison."""
    base = re.sub(r"\(.*\)", "", raw or "").strip().upper()
    return _TYPE_FAMILY.get(base, base)  # unknown types compared as-is


def _normalize_type(raw: str) -> str:
    """Strip size/precision — used for display only, not for drift comparison."""
    return re.sub(r"\(.*\)", "", raw or "").strip().upper()


def _normalize_col(name: str, direction: str = "sf_to_sr") -> str:
    """
    Translate metadata column names between systems.
    direction='sf_to_sr': translate Snowflake names → StarRocks names
    direction='sr_to_sf': translate StarRocks names → Snowflake names
    """
    n = name.lower()
    if direction == "sf_to_sr":
        return FIVETRAN_TO_SUPERMETAL.get(n, n)
    return SUPERMETAL_TO_FIVETRAN.get(n, n)


# ── Data classes ──────────────────────────────────────────────────────────────

@dataclass
class ColumnInfo:
    name: str
    raw_type: str
    normalized_type: str


@dataclass
class SchemaComparisonResult:
    table_name: str
    snowflake_columns: dict[str, ColumnInfo]       # keyed by normalised column name
    starrocks_columns: dict[str, ColumnInfo]       # keyed by normalised column name
    missing_in_starrocks: list[str]                # SF cols absent from SR
    missing_in_snowflake: list[str]                # SR cols absent from SF
    type_mismatches: dict[str, tuple[str, str]]    # col → (sf_type, sr_type)
    status: str = "OK"
    error: str = ""

    def __post_init__(self):
        if self.error:
            self.status = "ERROR"
        elif self.missing_in_starrocks or self.missing_in_snowflake or self.type_mismatches:
            self.status = "MISMATCH"
        else:
            self.status = "OK"


# ── Fetchers ─────────────────────────────────────────────────────────────────

def _get_sf_columns(cursor, database: str, schema: str, table: str) -> dict[str, ColumnInfo]:
    query = f"""
        SELECT COLUMN_NAME, DATA_TYPE
        FROM {database}.INFORMATION_SCHEMA.COLUMNS
        WHERE TABLE_SCHEMA = '{schema.upper()}'
          AND TABLE_NAME   = '{table.upper()}'
        ORDER BY ORDINAL_POSITION
    """
    cursor.execute(query)
    cols: dict[str, ColumnInfo] = {}
    for col_name, data_type in cursor.fetchall():
        normalised_name = _normalize_col(col_name.lower(), "sf_to_sr")
        cols[normalised_name] = ColumnInfo(
            name=col_name,
            raw_type=data_type,
            normalized_type=_normalize_type(data_type),
        )
    return cols


def _get_sr_columns(cursor, namespace: str, table: str) -> dict[str, ColumnInfo]:
    query = f"""
        SELECT COLUMN_NAME, DATA_TYPE
        FROM INFORMATION_SCHEMA.COLUMNS
        WHERE TABLE_SCHEMA = '{namespace}'
          AND TABLE_NAME   = '{table}'
        ORDER BY ORDINAL_POSITION
    """
    cursor.execute(query)
    cols: dict[str, ColumnInfo] = {}
    for col_name, data_type in cursor.fetchall():
        normalised_name = col_name.lower()
        cols[normalised_name] = ColumnInfo(
            name=col_name,
            raw_type=data_type,
            normalized_type=_normalize_type(data_type),
        )
    return cols


# ── Main entry point ──────────────────────────────────────────────────────────

def run(
    sf_conn,
    sr_conn,
    database: str,
    schema: str,
    namespace: str,
    tables: list[str],
) -> list[SchemaComparisonResult]:
    """
    For each table in *tables*, compare column definitions between Snowflake
    and StarRocks.  Returns one SchemaComparisonResult per table.
    """
    results: list[SchemaComparisonResult] = []
    sf_cur = sf_conn.cursor()
    sr_cur = sr_conn.cursor()

    for table in sorted(tables):
        try:
            sf_cols = _get_sf_columns(sf_cur, database, schema, table)
        except Exception as exc:
            results.append(SchemaComparisonResult(
                table_name=table,
                snowflake_columns={},
                starrocks_columns={},
                missing_in_starrocks=[],
                missing_in_snowflake=[],
                type_mismatches={},
                error=f"Snowflake schema query failed: {exc}",
            ))
            continue

        try:
            sr_cols = _get_sr_columns(sr_cur, namespace, table)
        except Exception as exc:
            results.append(SchemaComparisonResult(
                table_name=table,
                snowflake_columns=sf_cols,
                starrocks_columns={},
                missing_in_starrocks=list(sf_cols.keys()),
                missing_in_snowflake=[],
                type_mismatches={},
                error=f"StarRocks schema query failed: {exc}",
            ))
            continue

        sf_names = set(sf_cols.keys())
        sr_names = set(sr_cols.keys())

        missing_in_sr = sorted(sf_names - sr_names)
        # Exclude Supermetal infrastructure columns — they exist only on the
        # StarRocks side by design and are never in Snowflake.
        missing_in_sf = sorted((sr_names - sf_names) - SUPERMETAL_ONLY_COLS)

        type_mismatches: dict[str, tuple[str, str]] = {}
        for col in sf_names & sr_names:
            if col in SKIP_TYPE_CHECK_COLS:
                continue  # metadata cols have known intentional type differences
            sf_family = _type_family(sf_cols[col].raw_type)
            sr_family = _type_family(sr_cols[col].raw_type)
            # Same family = compatible (e.g. NUMBER vs BIGINT are both NUMERIC)
            if sf_family != sr_family:
                type_mismatches[col] = (sf_cols[col].raw_type, sr_cols[col].raw_type)

        results.append(SchemaComparisonResult(
            table_name=table,
            snowflake_columns=sf_cols,
            starrocks_columns=sr_cols,
            missing_in_starrocks=missing_in_sr,
            missing_in_snowflake=missing_in_sf,
            type_mismatches=type_mismatches,
        ))

    sf_cur.close()
    sr_cur.close()
    return results
