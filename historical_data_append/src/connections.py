from __future__ import annotations

import json
from pathlib import Path

import snowflake.connector
from cryptography.hazmat.primitives.serialization import (
    Encoding,
    NoEncryption,
    PrivateFormat,
    load_pem_private_key,
)
from snowflake.connector import SnowflakeConnection

from .config import MigrationConfig


_REPO_ROOT = Path(__file__).resolve().parent.parent.parent


def _load_creds(creds_dir: str, account_key: str) -> dict:
    # Resolve relative paths from repo root so the script works regardless of CWD
    path = Path(creds_dir)
    if not path.is_absolute():
        path = _REPO_ROOT / creds_dir
    path = path / f"{account_key.lower()}_admin_creds.json"
    with open(path) as f:
        return json.load(f)


def _pem_to_der(pem_str: str) -> bytes:
    private_key = load_pem_private_key(pem_str.encode(), password=None)
    return private_key.private_bytes(Encoding.DER, PrivateFormat.PKCS8, NoEncryption())


def build_snowflake_conn(config: MigrationConfig, account_key: str) -> SnowflakeConnection:
    creds = _load_creds(config.creds_dir, account_key)
    sf_cfg = config.snowflake_cfg_for(account_key)

    return snowflake.connector.connect(
        account=creds["SF_ACCOUNT"],
        user=creds["SF_USER"],
        private_key=_pem_to_der(creds["rsa_key"]),
        warehouse=sf_cfg.warehouse,
        role=sf_cfg.role,
        session_parameters={"QUERY_TAG": "fivetran_migration"},
        network_timeout=sf_cfg.query_timeout_seconds,
    )


def run_query(conn: SnowflakeConnection, sql: str, params: tuple = ()) -> list[dict]:
    with conn.cursor(snowflake.connector.DictCursor) as cur:
        cur.execute(sql, params)
        return cur.fetchall()


def run_statement(conn: SnowflakeConnection, sql: str, params: tuple = ()) -> None:
    with conn.cursor() as cur:
        cur.execute(sql, params)
