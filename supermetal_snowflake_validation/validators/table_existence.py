"""
validators/table_existence.py — Check which tables exist in each system.

Compares the table list in a Snowflake schema against the table list in a
StarRocks namespace and reports what is missing on either side.
"""

from __future__ import annotations

from dataclasses import dataclass, field

# Tables whose names match any of these prefixes are pipeline-internal
# (Fivetran metadata) and should be excluded from all validation checks.
SKIP_PREFIXES = ("fivetran_", "_fivetran_")

# Exact table names that are pipeline/system tables on the Supermetal side
# (analogous to fivetran_metadata on the Fivetran side).
SKIP_EXACT = {"risk_db"}


def _is_skipped(table_name: str) -> bool:
    return (
        any(table_name.startswith(p) for p in SKIP_PREFIXES)
        or table_name in SKIP_EXACT
    )


@dataclass
class TableExistenceResult:
    snowflake_tables: set[str]
    starrocks_tables: set[str]
    missing_in_starrocks: set[str]   # in Snowflake, not in StarRocks
    missing_in_snowflake: set[str]   # in StarRocks, not in Snowflake
    common_tables: set[str]
    error: str = ""

    @property
    def status(self) -> str:
        if self.error:
            return "ERROR"
        if self.missing_in_starrocks or self.missing_in_snowflake:
            return "MISMATCH"
        return "OK"


def get_snowflake_tables(conn, database: str, schema: str) -> set[str]:
    """Return the set of base-table names in *database*.*schema* as lowercase.

    Snowflake is case-insensitive and stores names in uppercase internally,
    but we normalise to lowercase for consistent cross-system comparison.
    """
    query = f"""
        SELECT TABLE_NAME
        FROM {database}.INFORMATION_SCHEMA.TABLES
        WHERE TABLE_SCHEMA = '{schema.upper()}'
          AND TABLE_TYPE = 'BASE TABLE'
        ORDER BY TABLE_NAME
    """
    cur = conn.cursor()
    try:
        cur.execute(query)
        return {row[0].lower() for row in cur.fetchall() if not _is_skipped(row[0].lower())}
    finally:
        cur.close()


def get_starrocks_tables(conn, namespace: str) -> set[str]:
    """Return the set of table names in the StarRocks *namespace* as lowercase.

    Uses SHOW TABLES FROM because multi-level dotted namespaces
    (e.g. 'supermetal.risk_db.risk_db') are not compatible with USE.
    Iceberg table names are lowercase and case-sensitive — preserve that.
    """
    cur = conn.cursor()
    try:
        cur.execute(f"SHOW TABLES FROM `{namespace}`")
        return {row[0].lower() for row in cur.fetchall() if not _is_skipped(row[0].lower())}
    finally:
        cur.close()


def run(
    sf_conn,
    sr_conn,
    database: str,
    schema: str,
    namespace: str,
) -> TableExistenceResult:
    """
    Compare tables in Snowflake *database*.*schema* against StarRocks *namespace*.
    Returns a TableExistenceResult with full diff details.
    """
    try:
        sf_tables = get_snowflake_tables(sf_conn, database, schema)
    except Exception as exc:
        return TableExistenceResult(
            snowflake_tables=set(),
            starrocks_tables=set(),
            missing_in_starrocks=set(),
            missing_in_snowflake=set(),
            common_tables=set(),
            error=f"Snowflake query failed: {exc}",
        )

    try:
        sr_tables = get_starrocks_tables(sr_conn, namespace)
    except Exception as exc:
        return TableExistenceResult(
            snowflake_tables=sf_tables,
            starrocks_tables=set(),
            missing_in_starrocks=sf_tables,
            missing_in_snowflake=set(),
            common_tables=set(),
            error=f"StarRocks query failed: {exc}",
        )

    missing_in_sr = sf_tables - sr_tables
    missing_in_sf = sr_tables - sf_tables
    common = sf_tables & sr_tables

    return TableExistenceResult(
        snowflake_tables=sf_tables,
        starrocks_tables=sr_tables,
        missing_in_starrocks=missing_in_sr,
        missing_in_snowflake=missing_in_sf,
        common_tables=common,
    )
