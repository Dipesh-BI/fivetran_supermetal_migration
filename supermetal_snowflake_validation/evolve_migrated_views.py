"""
evolve_migrated_views.py — schema-evolution sync for Iceberg-backed Snowflake views.

For every view registered in SNOWFLAKE_MANAGER.DATA_ENGG_JOBS.SUPERMETAL_MIGRATED_VIEWS:
  1. Read the view's current column list from GET_DDL (live).
  2. Read the underlying Iceberg table's current column list via StarRocks DESCRIBE (live).
  3. Any Iceberg column not already referenced in the view (excluding Supermetal metadata
     columns) is a schema-evolution addition — append it to the view definition, unchanged
     otherwise (existing column expressions/order are preserved verbatim).
  4. Re-create the view with COPY GRANTS (preserves grants) and re-apply any masking
     policies that existed on it beforehand (checked live via POLICY_REFERENCES, not cached).

Never removes or retypes an existing column — additive only, per the "Add" migration
strategy used everywhere else in this project.

Usage:
  python3 evolve_migrated_views.py                  # scan + apply for every registered view
  python3 evolve_migrated_views.py --dry-run         # show what would change, apply nothing
  python3 evolve_migrated_views.py --view APP_BID    # limit to one view (by VIEW_NAME)
"""

from __future__ import annotations

import argparse
import re
import sys
from dataclasses import dataclass
from typing import Optional

from connectors import snowflake_conn

# Supermetal / Iceberg system columns — never treated as a "new" business column.
# Matches CLAUDE.md's "Extra-in-SR columns (always ignore in schema diff)".
METADATA_COLUMNS = {
    "_sm_deleted",
    "_sm_version",
    "_sm_synced_at",
    "ctid_fivetran_id",  # Postgres
    "xmin",              # Postgres
}

# Control table location — fixed, per project convention (same DB/schema as
# MYSQL_VALIDATION_TABLES / SUPERMETAL_VALIDATION_TABLES).
CONTROL_ACCOUNT = "CSPL"
CONTROL_DB = "SNOWFLAKE_MANAGER"
CONTROL_SCHEMA = "DATA_ENGG_JOBS"
CONTROL_TABLE = "SUPERMETAL_MIGRATED_VIEWS"

ROLE = "SYSADMIN"


@dataclass
class MigratedView:
    snf_account: str
    snowflake_db: str
    snowflake_schema: str
    view_name: str
    iceberg_catalog: str
    iceberg_namespace: str
    iceberg_table: str

    @property
    def full_name(self) -> str:
        return f"{self.snowflake_db}.{self.snowflake_schema}.{self.view_name}"


def load_migrated_views(view_filter: Optional[str] = None) -> list[MigratedView]:
    conn = snowflake_conn.get_connection(CONTROL_ACCOUNT, CONTROL_DB, CONTROL_SCHEMA)
    cur = conn.cursor()
    try:
        cur.execute(f"USE ROLE {ROLE}")
        sql = (
            f"SELECT SNF_ACCOUNT, SNOWFLAKE_DB, SNOWFLAKE_SCHEMA, VIEW_NAME, "
            f"ICEBERG_CATALOG, ICEBERG_NAMESPACE, ICEBERG_TABLE "
            f"FROM {CONTROL_DB}.{CONTROL_SCHEMA}.{CONTROL_TABLE}"
        )
        if view_filter:
            sql += " WHERE VIEW_NAME = %s"
            cur.execute(sql, (view_filter.upper(),))
        else:
            cur.execute(sql)
        rows = cur.fetchall()
    finally:
        cur.close()
        conn.close()
    return [MigratedView(*row) for row in rows]


def get_view_ddl(mv: MigratedView) -> str:
    conn = snowflake_conn.get_connection(mv.snf_account, mv.snowflake_db, mv.snowflake_schema)
    cur = conn.cursor()
    try:
        cur.execute(f"USE ROLE {ROLE}")
        cur.execute(f"SELECT GET_DDL('VIEW', '{mv.full_name}')")
        ddl = cur.fetchone()[0]
    finally:
        cur.close()
        conn.close()
    return ddl


def get_masking_policies(mv: MigratedView) -> dict[str, str]:
    """column_name -> fully_qualified_policy_name, live via POLICY_REFERENCES."""
    conn = snowflake_conn.get_connection(mv.snf_account, mv.snowflake_db, mv.snowflake_schema)
    cur = conn.cursor()
    try:
        cur.execute(f"USE ROLE {ROLE}")
        cur.execute(
            "SELECT POLICY_DB, POLICY_SCHEMA, POLICY_NAME, COLUMN_NAME "
            "FROM TABLE(INFORMATION_SCHEMA.POLICY_REFERENCES("
            f"REF_ENTITY_NAME => '{mv.full_name}', REF_ENTITY_DOMAIN => 'VIEW'))"
        )
        rows = cur.fetchall()
    finally:
        cur.close()
        conn.close()
    return {
        col: f"{pdb}.{psch}.{pname}"
        for pdb, psch, pname, col in rows
        if col is not None
    }


def get_iceberg_columns(mv: MigratedView, from_clause: str) -> list[str]:
    """Live column list of the underlying Iceberg table, read through Snowflake via
    the Polaris catalog integration — no StarRocks connection. The Iceberg table is
    exactly what the view's own FROM clause points at (e.g.
    CSPL."mongo_b2c_uae_crm.c2b_oms"."cron_job"), so we DESCRIBE that reference on
    the same Snowflake connection used for the view.
    """
    conn = snowflake_conn.get_connection(mv.snf_account, mv.snowflake_db, mv.snowflake_schema)
    cur = conn.cursor()
    try:
        cur.execute(f"USE ROLE {ROLE}")
        cur.execute(f"DESCRIBE TABLE {from_clause}")
        rows = cur.fetchall()
    finally:
        cur.close()
        conn.close()
    # Snowflake DESCRIBE TABLE output: (name, type, kind, ...) — column name is index 0
    return [row[0] for row in rows]


_HEADER_RE = re.compile(r"create or replace view\s+\S+\s*\((.*?)\)\s*as\s*select\s*(.*?)\s*from\s+(.*?);?\s*$",
                         re.IGNORECASE | re.DOTALL)


def _split_top_level(text: str) -> list[str]:
    """Split on commas that are at paren-depth 0 and outside string literals.
    Needed because SELECT expressions like CONVERT_TIMEZONE('UTC', col) contain
    commas inside function calls that must not be treated as list separators.
    """
    parts, buf, depth = [], [], 0
    in_str = False
    quote = ""
    for ch in text:
        if in_str:
            buf.append(ch)
            if ch == quote:
                in_str = False
            continue
        if ch in ("'", '"'):
            in_str = True
            quote = ch
            buf.append(ch)
        elif ch in "([":
            depth += 1
            buf.append(ch)
        elif ch in ")]":
            depth -= 1
            buf.append(ch)
        elif ch == "," and depth == 0:
            parts.append("".join(buf))
            buf = []
        else:
            buf.append(ch)
    if buf:
        parts.append("".join(buf))
    return parts


def parse_ddl(ddl: str) -> tuple[list[str], list[str], str]:
    """
    Returns (header_columns, select_expressions, from_clause).
    header_columns: bare column names as declared in the view's column list (masking
        clauses stripped — those are re-applied separately via ALTER VIEW).
    select_expressions: the exact SELECT-list expressions, unchanged, in the same order.
    from_clause: the FROM ... source, unchanged.
    """
    m = _HEADER_RE.match(ddl.strip())
    if not m:
        raise ValueError(f"Could not parse view DDL — unexpected shape:\n{ddl[:500]}")
    header_raw, select_raw, from_clause = m.groups()

    header_columns = []
    for part in _split_top_level(header_raw):
        part = part.strip()
        if not part:
            continue
        # Strip "WITH MASKING POLICY ..." suffix if present — masking is re-applied
        # separately via ALTER VIEW after CREATE OR REPLACE, not embedded here.
        name = re.split(r"\s+WITH\s+MASKING\s+POLICY", part, flags=re.IGNORECASE)[0].strip()
        header_columns.append(name)

    select_expressions = [p.strip() for p in _split_top_level(select_raw) if p.strip()]

    if len(header_columns) != len(select_expressions):
        raise ValueError(
            f"Header column count ({len(header_columns)}) != SELECT expression count "
            f"({len(select_expressions)}) — refusing to guess, view DDL shape unexpected."
        )

    return header_columns, select_expressions, from_clause.strip()


def find_new_columns(mv: MigratedView, select_expressions: list[str], iceberg_columns: list[str]) -> list[str]:
    """
    Any live Iceberg column (excluding metadata columns) not already referenced anywhere
    in the current SELECT clause is a schema-evolution addition.
    """
    select_text = " ".join(select_expressions).lower()
    new_cols = []
    for col in iceberg_columns:
        if col.lower() in METADATA_COLUMNS:
            continue
        if re.search(rf"\b{re.escape(col.lower())}\b", select_text):
            continue
        new_cols.append(col)
    return new_cols


def build_new_ddl(mv: MigratedView, header_columns: list[str], select_expressions: list[str],
                   from_clause: str, new_columns: list[str]) -> str:
    # Quote appended identifiers so reserved words (ORDER, SELECT, ...), names with
    # spaces/special chars, or case-sensitive names can't break the generated DDL.
    # Source column referenced verbatim as "<name>"; exposed as "<NAME>" to match the
    # uppercase convention of the sibling columns. No value transform is inferred.
    new_header = list(header_columns) + [f'"{c.upper()}"' for c in new_columns]
    new_select = list(select_expressions) + [f'"{c}" AS "{c.upper()}"' for c in new_columns]

    header_block = ",\n\t".join(new_header)
    select_block = ",\n  ".join(new_select)

    return (
        f"CREATE OR REPLACE VIEW {mv.full_name}(\n\t{header_block}\n) COPY GRANTS AS\n"
        f"SELECT\n  {select_block}\nFROM {from_clause};"
    )


def apply_view(mv: MigratedView, new_ddl: str, masking_before: dict[str, str]) -> None:
    conn = snowflake_conn.get_connection(mv.snf_account, mv.snowflake_db, mv.snowflake_schema)
    cur = conn.cursor()
    try:
        cur.execute(f"USE ROLE {ROLE}")
        cur.execute(new_ddl)

        # Re-apply masking policies that existed before the recreate — the CREATE OR
        # REPLACE above does not carry masking policies forward (COPY GRANTS only
        # copies grants), so every previously-masked column must be re-set explicitly.
        for col, policy in masking_before.items():
            cur.execute(
                f"ALTER VIEW {mv.full_name} MODIFY COLUMN {col} SET MASKING POLICY {policy}"
            )

        # Verify masking survived — if anything is missing post-recreate, that's a bug
        # in this script, not something to silently ignore.
        cur.execute(
            "SELECT COLUMN_NAME, POLICY_NAME FROM TABLE(INFORMATION_SCHEMA.POLICY_REFERENCES("
            f"REF_ENTITY_NAME => '{mv.full_name}', REF_ENTITY_DOMAIN => 'VIEW'))"
        )
        after_cols = {row[0] for row in cur.fetchall()}
        missing = set(masking_before.keys()) - after_cols
        if missing:
            raise RuntimeError(f"Masking policy lost after recreate on columns: {missing}")
    finally:
        cur.close()
        conn.close()


def bump_updated_at(mv: MigratedView) -> None:
    conn = snowflake_conn.get_connection(CONTROL_ACCOUNT, CONTROL_DB, CONTROL_SCHEMA)
    cur = conn.cursor()
    try:
        cur.execute(f"USE ROLE {ROLE}")
        cur.execute(
            f"UPDATE {CONTROL_DB}.{CONTROL_SCHEMA}.{CONTROL_TABLE} "
            "SET UPDATED_AT = CURRENT_TIMESTAMP() "
            "WHERE SNF_ACCOUNT = %s AND SNOWFLAKE_DB = %s AND SNOWFLAKE_SCHEMA = %s AND VIEW_NAME = %s",
            (mv.snf_account, mv.snowflake_db, mv.snowflake_schema, mv.view_name),
        )
    finally:
        cur.close()
        conn.close()


def main() -> int:
    ap = argparse.ArgumentParser(description="Evolve Iceberg-backed Snowflake views to pick up new source columns")
    ap.add_argument("--dry-run", action="store_true", help="Show what would change, apply nothing")
    ap.add_argument("--view", help="Limit to a single VIEW_NAME (as registered in the control table)")
    args = ap.parse_args()

    views = load_migrated_views(args.view)
    if not views:
        print("No registered views found (check SUPERMETAL_MIGRATED_VIEWS control table).")
        return 0

    print(f"Scanning {len(views)} migrated view(s)...\n")
    changed, unchanged, errors = 0, 0, 0

    for mv in views:
        try:
            ddl = get_view_ddl(mv)
            header_columns, select_expressions, from_clause = parse_ddl(ddl)
            iceberg_columns = get_iceberg_columns(mv, from_clause)
            new_columns = find_new_columns(mv, select_expressions, iceberg_columns)

            if not new_columns:
                print(f"[OK]      {mv.full_name} — no new columns")
                unchanged += 1
                continue

            print(f"[EVOLVE]  {mv.full_name} — new column(s): {', '.join(new_columns)}")

            if args.dry_run:
                new_ddl = build_new_ddl(mv, header_columns, select_expressions, from_clause, new_columns)
                print(f"  [DRY-RUN] would run:\n{new_ddl}\n")
                changed += 1
                continue

            masking_before = get_masking_policies(mv)
            new_ddl = build_new_ddl(mv, header_columns, select_expressions, from_clause, new_columns)
            apply_view(mv, new_ddl, masking_before)
            bump_updated_at(mv)
            print(f"  applied. masking policies preserved: {list(masking_before.keys()) or 'none'}")
            changed += 1

        except Exception as e:
            print(f"[ERROR]   {mv.full_name} — {e}")
            errors += 1

    print(f"\nDone. {changed} evolved, {unchanged} unchanged, {errors} errors.")
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
