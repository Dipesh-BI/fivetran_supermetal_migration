"""
connectors/snowflake_conn.py — Snowflake RSA key-pair connection factory.

Supports three accounts: CSPL, CFSPL, CAPL.
Credentials are read from the corresponding *_admin_creds.json files.
The database and schema from the mapping override the defaults in the creds file.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Optional

from cryptography.hazmat.backends import default_backend
from cryptography.hazmat.primitives import serialization
from snowflake import connector

# Credentials live in credentials/ at the repo root (gitignored)
BASE_DIR = Path(__file__).resolve().parent.parent.parent / "credentials"

ACCOUNT_CREDS = {
    "CSPL": "cspl_admin_creds.json",
    "CFSPL": "cfspl_admin_creds.json",
    "CAPL": "capl_admin_creds.json",
}


def get_connection(
    account_name: str,
    database: Optional[str] = None,
    schema: Optional[str] = None,
):
    """
    Return an open Snowflake connection for *account_name*.

    database / schema override whatever is set in the creds JSON,
    which is necessary for accounts like CSPL where those fields are blank.
    """
    key = account_name.upper()
    if key not in ACCOUNT_CREDS:
        raise ValueError(
            f"Unknown Snowflake account '{account_name}'. "
            f"Known accounts: {list(ACCOUNT_CREDS.keys())}"
        )

    creds_path = BASE_DIR / ACCOUNT_CREDS[key]
    with open(creds_path) as f:
        creds = json.load(f)

    # Deserialise RSA private key
    p_key = serialization.load_pem_private_key(
        str.encode(creds["rsa_key"]),
        password=None,
        backend=default_backend(),
    )
    pkb = p_key.private_bytes(
        encoding=serialization.Encoding.DER,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    )

    conn = connector.connect(
        user=creds["SF_USER"],
        account=creds["SF_ACCOUNT"],
        private_key=pkb,
        database=database or creds.get("DB") or None,
        schema=schema or creds.get("SCHEMA") or None,
        warehouse=creds["BI_WH"],
        role=creds["ROLE"],
    )
    return conn
