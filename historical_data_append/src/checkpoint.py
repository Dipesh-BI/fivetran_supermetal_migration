from __future__ import annotations

import sqlite3
import threading
from datetime import datetime, timezone
from enum import Enum
from pathlib import Path
from typing import Optional

from .inventory import TableSpec


class StepStatus(str, Enum):
    PENDING = "PENDING"
    RUNNING = "RUNNING"
    SUCCESS = "SUCCESS"
    FAILED = "FAILED"
    SKIPPED = "SKIPPED"


STEPS = ["step_backup", "step_schema_diff", "step_data_gap", "step_view", "step_smoke_test"]

_SCHEMA = """
CREATE TABLE IF NOT EXISTS migration_state (
    table_key           TEXT PRIMARY KEY,
    account             TEXT,
    source_database     TEXT,
    source_schema       TEXT,
    source_table        TEXT,
    iceberg_namespace   TEXT,
    iceberg_table       TEXT,
    etl_source          TEXT,
    gap_fill_strategy   TEXT,
    step_backup         TEXT DEFAULT 'PENDING',
    step_schema_diff    TEXT DEFAULT 'PENDING',
    step_data_gap       TEXT DEFAULT 'PENDING',
    step_view           TEXT DEFAULT 'PENDING',
    step_smoke_test     TEXT DEFAULT 'PENDING',
    overall_status      TEXT DEFAULT 'PENDING',
    pre_count_sf        INTEGER,
    pre_count_ice       INTEGER,
    post_count_ice      INTEGER,
    error_message       TEXT,
    started_at          TEXT,
    completed_at        TEXT
);

CREATE TABLE IF NOT EXISTS run_log (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    table_key   TEXT,
    step        TEXT,
    status      TEXT,
    message     TEXT,
    ts          TEXT DEFAULT (datetime('now'))
);

CREATE INDEX IF NOT EXISTS idx_state_status ON migration_state(overall_status);
CREATE INDEX IF NOT EXISTS idx_log_key ON run_log(table_key);
"""


class CheckpointStore:
    def __init__(self, path: str | Path):
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        self._path = str(path)
        self._local = threading.local()
        self._init_schema()

    def _conn(self) -> sqlite3.Connection:
        if not hasattr(self._local, "conn"):
            conn = sqlite3.connect(self._path, check_same_thread=False)
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA synchronous=NORMAL")
            self._local.conn = conn
        return self._local.conn

    def _init_schema(self):
        conn = sqlite3.connect(self._path)
        conn.executescript(_SCHEMA)
        conn.commit()
        conn.close()

    def seed(self, specs: list[TableSpec]) -> None:
        conn = self._conn()
        for spec in specs:
            conn.execute(
                """
                INSERT OR IGNORE INTO migration_state
                    (table_key, account, source_database, source_schema, source_table,
                     iceberg_namespace, iceberg_table, etl_source, gap_fill_strategy)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (spec.key, spec.account, spec.source_db, spec.source_schema,
                 spec.source_table, spec.iceberg_namespace, spec.iceberg_table,
                 spec.etl_source, spec.gap_fill_strategy),
            )
        conn.commit()

    def get_pending(self) -> list[dict]:
        conn = self._conn()
        rows = conn.execute(
            "SELECT * FROM migration_state WHERE overall_status IN ('PENDING', 'FAILED')"
        ).fetchall()
        return [dict(r) for r in rows]

    def get_all(self) -> list[dict]:
        rows = self._conn().execute("SELECT * FROM migration_state ORDER BY account, source_database, source_table").fetchall()
        return [dict(r) for r in rows]

    def update_step(self, table_key: str, step: str, status: StepStatus, error: str | None = None) -> None:
        conn = self._conn()
        if step == "overall":
            conn.execute(
                "UPDATE migration_state SET overall_status=?, error_message=?, completed_at=? WHERE table_key=?",
                (status.value, error, _now(), table_key),
            )
        else:
            conn.execute(
                f"UPDATE migration_state SET {step}=? WHERE table_key=?",
                (status.value, table_key),
            )
        self._log(conn, table_key, step, status, error or "")
        conn.commit()

    def mark_started(self, table_key: str) -> None:
        conn = self._conn()
        conn.execute(
            "UPDATE migration_state SET overall_status='RUNNING', started_at=? WHERE table_key=?",
            (_now(), table_key),
        )
        conn.commit()

    def update_counts(self, table_key: str, pre_sf: int, pre_ice: int, post_ice: int) -> None:
        conn = self._conn()
        conn.execute(
            "UPDATE migration_state SET pre_count_sf=?, pre_count_ice=?, post_count_ice=? WHERE table_key=?",
            (pre_sf, pre_ice, post_ice, table_key),
        )
        conn.commit()

    def summary(self) -> dict:
        conn = self._conn()
        rows = conn.execute(
            "SELECT overall_status, COUNT(*) as cnt FROM migration_state GROUP BY overall_status"
        ).fetchall()
        return {r["overall_status"]: r["cnt"] for r in rows}

    def _log(self, conn: sqlite3.Connection, table_key: str, step: str, status: StepStatus, message: str) -> None:
        conn.execute(
            "INSERT INTO run_log (table_key, step, status, message) VALUES (?, ?, ?, ?)",
            (table_key, step, status.value, message[:2000]),
        )


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()
