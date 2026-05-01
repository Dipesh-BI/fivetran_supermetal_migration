"""
config.py — loads and represents the mapping.xlsx configuration.

Each row in mapping.xlsx maps one Snowflake DB.SCHEMA to the
corresponding StarRocks catalog + namespace in Iceberg.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Optional

import openpyxl

BASE_DIR = Path(__file__).parent


@dataclass
class MappingEntry:
    snowflake_account: str          # e.g. "CFSPL"
    snowflake_schema: str           # e.g. "CFSPL_NBFC_DB.PROD_MONGO_RISK_DB"
    starrocks_catalog: Optional[str]  # e.g. "iceberg_catalog"
    starrocks_namespace: Optional[str]  # e.g. "prod_mongo_risk_db"

    @property
    def snowflake_db(self) -> str:
        """The Snowflake database part of db.schema."""
        return self.snowflake_schema.split(".")[0]

    @property
    def snowflake_schema_name(self) -> str:
        """The Snowflake schema part of db.schema."""
        parts = self.snowflake_schema.split(".")
        return parts[1] if len(parts) > 1 else parts[0]

    def __str__(self) -> str:
        sr_side = f"{self.starrocks_catalog}.{self.starrocks_namespace}" if self.starrocks_catalog else (self.starrocks_namespace or "NOT_CONFIGURED")
        return f"{self.snowflake_account}:{self.snowflake_schema} → StarRocks:{sr_side}"


def load_mapping(path: Optional[str] = None) -> list[MappingEntry]:
    """
    Read mapping.xlsx and return a list of MappingEntry objects.
    Skips rows where snowflake_account or snowflake_schema is empty.
    """
    xlsx_path = Path(path) if path else BASE_DIR / "mapping.xlsx"
    wb = openpyxl.load_workbook(xlsx_path)
    ws = wb.active

    header_row = next(ws.iter_rows(min_row=1, max_row=1, values_only=True))
    headers = [str(c).strip() if c else "" for c in header_row]

    entries: list[MappingEntry] = []
    for row in ws.iter_rows(min_row=2, values_only=True):
        if not any(row):
            continue
        row_dict = dict(zip(headers, row))

        account = str(row_dict.get("snowflake_account") or "").strip()
        schema = str(row_dict.get("schema") or "").strip()
        if not account or not schema:
            continue

        # The xlsx has both 'Catalog' and 'catalog' columns — use whichever is filled
        catalog = row_dict.get("Catalog") or row_dict.get("catalog")
        namespace = row_dict.get("namespace")

        entries.append(MappingEntry(
            snowflake_account=account,
            snowflake_schema=schema,
            starrocks_catalog=str(catalog).strip() if catalog else None,
            starrocks_namespace=str(namespace).strip() if namespace else None,
        ))

    return entries
