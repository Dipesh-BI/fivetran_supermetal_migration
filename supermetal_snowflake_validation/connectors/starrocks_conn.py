"""
connectors/starrocks_conn.py — StarRocks (CelerData) MySQL-protocol connection factory.

Reads host/user/password/port from starrocks_creds.json.
Optionally sets the Iceberg catalog and namespace on the connection.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Optional

import mysql.connector

# Credentials live in credentials/ at the repo root (gitignored)
BASE_DIR = Path(__file__).resolve().parent.parent.parent / "credentials"


def get_connection(
    catalog: Optional[str] = None,
    namespace: Optional[str] = None,
):
    """
    Return an open StarRocks connection.

    If *catalog* is given, executes SET CATALOG before returning.
    If *namespace* is given, executes USE <namespace> after the catalog switch.
    """
    creds_path = BASE_DIR / "starrocks_creds.json"
    with open(creds_path) as f:
        creds = json.load(f)

    conn = mysql.connector.connect(
        host=creds["host"],
        user=creds["user"],
        password=creds["password"],
        port=creds.get("port", 9030),
        connection_timeout=30,
    )

    cursor = conn.cursor()
    try:
        if catalog:
            cursor.execute(f"SET CATALOG `{catalog}`")
        # NOTE: USE does not work for multi-level dotted Iceberg namespaces
        # (e.g. "supermetal.risk_db.risk_db"). Use fully qualified table refs
        # in queries instead: `namespace`.`table`
    finally:
        cursor.close()

    return conn
