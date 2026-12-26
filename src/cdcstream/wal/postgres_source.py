from __future__ import annotations

import contextlib
import json
import sqlite3
import time
from pathlib import Path
from typing import Any

from cdcstream.domain.events import DebeziumEnvelope, DebeziumOp, DebeziumSource, compute_row_hash


class LocalWALSourceDB:
    """Transactional SQLite WAL source database that captures INSERT/UPDATE/DELETE changes
    into an append-only WAL outbox with monotonic LSNs and emits Debezium JSON envelopes.
    """

    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_schema()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL;")
        return conn

    def _init_schema(self) -> None:
        with contextlib.closing(self._connect()) as conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS orders (
                    order_id TEXT PRIMARY KEY,
                    customer TEXT NOT NULL,
                    status TEXT NOT NULL,
                    amount_cents INTEGER NOT NULL
                );
                CREATE TABLE IF NOT EXISTS wal_outbox (
                    lsn INTEGER PRIMARY KEY AUTOINCREMENT,
                    tx_id INTEGER NOT NULL,
                    op TEXT NOT NULL,
                    before_json TEXT,
                    after_json TEXT,
                    ts_ms INTEGER NOT NULL
                );
                """
            )
            conn.commit()

    def insert_order(self, order_id: str, customer: str, status: str, amount_cents: int, tx_id: int) -> DebeziumEnvelope:
        ts_ms = int(time.time() * 1000)
        after = {"order_id": order_id, "customer": customer, "status": status, "amount_cents": amount_cents}
        with contextlib.closing(self._connect()) as conn:
            conn.execute(
                "INSERT INTO orders(order_id, customer, status, amount_cents) VALUES (?, ?, ?, ?)",
                (order_id, customer, status, amount_cents),
            )
            cur = conn.execute(
                "INSERT INTO wal_outbox(tx_id, op, before_json, after_json, ts_ms) VALUES (?, ?, ?, ?, ?)",
                (tx_id, DebeziumOp.CREATE.value, None, json.dumps(after), ts_ms),
            )
            lsn = int(cur.lastrowid)
            conn.commit()
        return self._make_env(lsn, tx_id, DebeziumOp.CREATE, None, after, ts_ms)

    def update_order(self, order_id: str, status: str, amount_cents: int, tx_id: int) -> DebeziumEnvelope:
        ts_ms = int(time.time() * 1000)
        with contextlib.closing(self._connect()) as conn:
            row = conn.execute("SELECT * FROM orders WHERE order_id = ?", (order_id,)).fetchone()
            if row is None:
                raise KeyError(f"Order {order_id} not found")
            before = dict(row)
            after = {
                "order_id": order_id,
                "customer": before["customer"],
                "status": status,
                "amount_cents": amount_cents,
            }
            conn.execute(
                "UPDATE orders SET status = ?, amount_cents = ? WHERE order_id = ?",
                (status, amount_cents, order_id),
            )
            cur = conn.execute(
                "INSERT INTO wal_outbox(tx_id, op, before_json, after_json, ts_ms) VALUES (?, ?, ?, ?, ?)",
                (tx_id, DebeziumOp.UPDATE.value, json.dumps(before), json.dumps(after), ts_ms),
            )
            lsn = int(cur.lastrowid)
            conn.commit()
        return self._make_env(lsn, tx_id, DebeziumOp.UPDATE, before, after, ts_ms)

    def delete_order(self, order_id: str, tx_id: int) -> DebeziumEnvelope:
        ts_ms = int(time.time() * 1000)
        with contextlib.closing(self._connect()) as conn:
            row = conn.execute("SELECT * FROM orders WHERE order_id = ?", (order_id,)).fetchone()
            if row is None:
                raise KeyError(f"Order {order_id} not found")
            before = dict(row)
            conn.execute("DELETE FROM orders WHERE order_id = ?", (order_id,))
            cur = conn.execute(
                "INSERT INTO wal_outbox(tx_id, op, before_json, after_json, ts_ms) VALUES (?, ?, ?, ?, ?)",
                (tx_id, DebeziumOp.DELETE.value, json.dumps(before), None, ts_ms),
            )
            lsn = int(cur.lastrowid)
            conn.commit()
        return self._make_env(lsn, tx_id, DebeziumOp.DELETE, before, None, ts_ms)

    def snapshot_hashes(self) -> dict[str, str]:
        with contextlib.closing(self._connect()) as conn:
            rows = conn.execute("SELECT order_id, customer, status, amount_cents FROM orders").fetchall()
        return {str(r["order_id"]): compute_row_hash(dict(r)) for r in rows}

    def row_count(self) -> int:
        with contextlib.closing(self._connect()) as conn:
            return int(conn.execute("SELECT COUNT(*) FROM orders").fetchone()[0])

    def next_tx_id(self) -> int:
        with contextlib.closing(self._connect()) as conn:
            val = conn.execute("SELECT COALESCE(MAX(tx_id), 0) FROM wal_outbox").fetchone()[0]
        return int(val) + 1

    @staticmethod
    def _make_env(
        lsn: int,
        tx_id: int,
        op: DebeziumOp,
        before: dict[str, Any] | None,
        after: dict[str, Any] | None,
        ts_ms: int,
    ) -> DebeziumEnvelope:
        return DebeziumEnvelope(
            op=op,
            before=before,
            after=after,
            source=DebeziumSource(table="orders", lsn=lsn, txId=tx_id, ts_ms=ts_ms),
            ts_ms=ts_ms,
        )
