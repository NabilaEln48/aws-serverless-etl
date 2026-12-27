"""Local store (SQLite, stdlib only).

Locally this stands in for the deployed pieces: pipeline_runs ~ DynamoDB run
table, output_records ~ partitioned S3 output, dead_letter ~ SQS DLQ,
processed_files ~ the idempotency ledger. Swapping in boto3 later only
touches this module and app/lambdas.py.
"""

from __future__ import annotations

import json
import sqlite3
import threading
from datetime import datetime, timezone
from typing import Any

SCHEMA = """
CREATE TABLE IF NOT EXISTS pipeline_runs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    source TEXT NOT NULL,
    content_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    total_records INTEGER NOT NULL DEFAULT 0,
    loaded_records INTEGER NOT NULL DEFAULT 0,
    duplicate_records INTEGER NOT NULL DEFAULT 0,
    dead_letter_records INTEGER NOT NULL DEFAULT 0,
    error TEXT,
    created_at TEXT NOT NULL,
    finished_at TEXT
);
CREATE TABLE IF NOT EXISTS processed_files (
    content_hash TEXT PRIMARY KEY,
    run_id INTEGER NOT NULL REFERENCES pipeline_runs(id),
    source TEXT NOT NULL,
    processed_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS output_records (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id INTEGER NOT NULL REFERENCES pipeline_runs(id),
    order_id TEXT NOT NULL UNIQUE,
    customer_email TEXT NOT NULL,
    amount REAL NOT NULL,
    currency TEXT NOT NULL,
    category TEXT NOT NULL,
    status TEXT NOT NULL,
    quantity INTEGER NOT NULL,
    event_date TEXT NOT NULL,
    partition TEXT NOT NULL,
    payload TEXT NOT NULL,
    created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_output_partition ON output_records(partition);
CREATE INDEX IF NOT EXISTS idx_output_status ON output_records(status);
CREATE TABLE IF NOT EXISTS dead_letter (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id INTEGER REFERENCES pipeline_runs(id),
    record TEXT NOT NULL,
    errors TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending',
    attempts INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    replayed_at TEXT
);
"""


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


class Store:
    def __init__(self, path: str = ":memory:"):
        self._conn = sqlite3.connect(path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._lock = threading.Lock()
        with self._lock:
            self._conn.executescript(SCHEMA)
            self._conn.commit()

    # -- runs ------------------------------------------------------------
    def create_run(self, source: str, content_hash: str, total: int) -> int:
        with self._lock:
            cur = self._conn.execute(
                "INSERT INTO pipeline_runs (source, content_hash, status,"
                " total_records, created_at) VALUES (?, ?, 'running', ?, ?)",
                (source, content_hash, total, _now()),
            )
            self._conn.commit()
            return int(cur.lastrowid)

    def finish_run(
        self,
        run_id: int,
        status: str,
        *,
        loaded: int = 0,
        duplicates: int = 0,
        dead_letter: int = 0,
        error: str | None = None,
    ) -> None:
        with self._lock:
            self._conn.execute(
                "UPDATE pipeline_runs SET status=?, loaded_records=?,"
                " duplicate_records=?, dead_letter_records=?, error=?,"
                " finished_at=? WHERE id=?",
                (status, loaded, duplicates, dead_letter, error, _now(), run_id),
            )
            self._conn.commit()

    def get_run(self, run_id: int) -> dict[str, Any] | None:
        row = self._conn.execute(
            "SELECT * FROM pipeline_runs WHERE id=?", (run_id,)
        ).fetchone()
        return dict(row) if row else None

    def list_runs(self, limit: int = 50, offset: int = 0) -> list[dict[str, Any]]:
        rows = self._conn.execute(
            "SELECT * FROM pipeline_runs ORDER BY id DESC LIMIT ? OFFSET ?",
            (limit, offset),
        ).fetchall()
        return [dict(r) for r in rows]

    # -- idempotency -------------------------------------------------------
    def find_processed(self, content_hash: str) -> dict[str, Any] | None:
        row = self._conn.execute(
            "SELECT * FROM processed_files WHERE content_hash=?", (content_hash,)
        ).fetchone()
        return dict(row) if row else None

    def mark_processed(self, content_hash: str, run_id: int, source: str) -> None:
        with self._lock:
            self._conn.execute(
                "INSERT OR IGNORE INTO processed_files"
                " (content_hash, run_id, source, processed_at) VALUES (?, ?, ?, ?)",
                (content_hash, run_id, source, _now()),
            )
            self._conn.commit()

    # -- output --------------------------------------------------------------
    def insert_output(self, run_id: int, record: dict[str, Any]) -> bool:
        """Insert one transformed record. False if order_id already loaded."""
        with self._lock:
            cur = self._conn.execute(
                "INSERT OR IGNORE INTO output_records (run_id, order_id,"
                " customer_email, amount, currency, category, status, quantity,"
                " event_date, partition, payload, created_at)"
                " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    run_id,
                    record["order_id"],
                    record["customer_email"],
                    record["amount"],
                    record["currency"],
                    record["category"],
                    record["status"],
                    record["quantity"],
                    record["event_date"],
                    record["partition"],
                    json.dumps(record, sort_keys=True),
                    _now(),
                ),
            )
            self._conn.commit()
            return cur.rowcount == 1

    def list_output(
        self,
        *,
        status: str | None = None,
        category: str | None = None,
        partition: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[list[dict[str, Any]], int]:
        clauses, params = [], []
        for column, value in (
            ("status", status),
            ("category", category),
            ("partition", partition),
        ):
            if value:
                clauses.append(f"{column}=?")
                params.append(value)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        total = self._conn.execute(
            f"SELECT COUNT(*) FROM output_records {where}", params
        ).fetchone()[0]
        rows = self._conn.execute(
            f"SELECT payload FROM output_records {where}"
            " ORDER BY event_date, order_id LIMIT ? OFFSET ?",
            [*params, limit, offset],
        ).fetchall()
        return [json.loads(r["payload"]) for r in rows], int(total)

    # -- dead letter -----------------------------------------------------------
    def add_dead_letter(
        self, run_id: int | None, record: Any, errors: list[str]
    ) -> int:
        with self._lock:
            cur = self._conn.execute(
                "INSERT INTO dead_letter (run_id, record, errors, created_at)"
                " VALUES (?, ?, ?, ?)",
                (run_id, json.dumps(record, default=str), json.dumps(errors), _now()),
            )
            self._conn.commit()
            return int(cur.lastrowid)

    def list_dead_letter(
        self, status: str | None = None, limit: int = 50, offset: int = 0
    ) -> list[dict[str, Any]]:
        if status:
            rows = self._conn.execute(
                "SELECT * FROM dead_letter WHERE status=? ORDER BY id DESC"
                " LIMIT ? OFFSET ?",
                (status, limit, offset),
            ).fetchall()
        else:
            rows = self._conn.execute(
                "SELECT * FROM dead_letter ORDER BY id DESC LIMIT ? OFFSET ?",
                (limit, offset),
            ).fetchall()
        return [self._dead_letter_row(r) for r in rows]

    def get_dead_letter(self, dlq_id: int) -> dict[str, Any] | None:
        row = self._conn.execute(
            "SELECT * FROM dead_letter WHERE id=?", (dlq_id,)
        ).fetchone()
        return self._dead_letter_row(row) if row else None

    @staticmethod
    def _dead_letter_row(row: sqlite3.Row) -> dict[str, Any]:
        data = dict(row)
        data["record"] = json.loads(data["record"])
        data["errors"] = json.loads(data["errors"])
        return data

    def mark_dead_letter_replayed(self, dlq_id: int) -> None:
        with self._lock:
            self._conn.execute(
                "UPDATE dead_letter SET status='replayed', attempts=attempts+1,"
                " replayed_at=? WHERE id=?",
                (_now(), dlq_id),
            )
            self._conn.commit()

    def record_dead_letter_attempt(
        self, dlq_id: int, errors: list[str]
    ) -> None:
        with self._lock:
            self._conn.execute(
                "UPDATE dead_letter SET attempts=attempts+1, errors=? WHERE id=?",
                (json.dumps(errors), dlq_id),
            )
            self._conn.commit()

    # -- stats -------------------------------------------------------------------
    def stats(self) -> dict[str, Any]:
        def count(sql: str) -> int:
            return int(self._conn.execute(sql).fetchone()[0])

        by_status = {
            r["status"]: r["n"]
            for r in self._conn.execute(
                "SELECT status, COUNT(*) AS n FROM output_records GROUP BY status"
            ).fetchall()
        }
        by_partition = {
            r["partition"]: r["n"]
            for r in self._conn.execute(
                "SELECT partition, COUNT(*) AS n FROM output_records"
                " GROUP BY partition ORDER BY partition"
            ).fetchall()
        }
        total_amount = self._conn.execute(
            "SELECT COALESCE(SUM(amount), 0) FROM output_records"
        ).fetchone()[0]
        return {
            "runs": count("SELECT COUNT(*) FROM pipeline_runs"),
            "output_records": count("SELECT COUNT(*) FROM output_records"),
            "dead_letter_pending": count(
                "SELECT COUNT(*) FROM dead_letter WHERE status='pending'"
            ),
            "dead_letter_replayed": count(
                "SELECT COUNT(*) FROM dead_letter WHERE status='replayed'"
            ),
            "processed_files": count("SELECT COUNT(*) FROM processed_files"),
            "output_by_status": by_status,
            "output_by_partition": by_partition,
            "total_amount": round(float(total_amount), 2),
        }
