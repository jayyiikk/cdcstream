from __future__ import annotations

import contextlib
import json
import sqlite3
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from pydantic import ValidationError

from cdcstream.broker.kafka_adapter import BrokerMessage, InMemoryPartitionedBroker
from cdcstream.domain.events import DebeziumEnvelope, DebeziumOp, compute_row_hash


@dataclass
class ConsistencyReport:
    source_rows: int
    replica_rows: int
    missing_in_replica: int
    extra_in_replica: int
    hash_mismatches: int
    consistent: bool


class IdempotentCDCProcessor:
    """At-least-once safe CDC consumer with LSN deduplication, materialized replica state,
    Dead-Letter Topic (DLT) routing, and SHA-256 row-level consistency verification.
    """

    def __init__(self, replica_db_path: Path, broker: InMemoryPartitionedBroker, dlt_topic: str = "cdc.orders.dlt") -> None:
        self.replica_db_path = replica_db_path
        self.replica_db_path.parent.mkdir(parents=True, exist_ok=True)
        self.broker = broker
        self.dlt_topic = dlt_topic
        self.processed_count = 0
        self.deduplicated_count = 0
        self.dlt_count = 0
        self.lag_ms_samples: list[float] = []
        self._init_schema()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.replica_db_path)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL;")
        return conn

    def _init_schema(self) -> None:
        with contextlib.closing(self._connect()) as conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS replica_orders (
                    order_id TEXT PRIMARY KEY,
                    customer TEXT NOT NULL,
                    status TEXT NOT NULL,
                    amount_cents INTEGER NOT NULL,
                    last_lsn INTEGER NOT NULL
                );
                CREATE TABLE IF NOT EXISTS seen_events (
                    idem_key TEXT PRIMARY KEY
                );
                """
            )
            conn.commit()

    def process_batch(self, messages: list[BrokerMessage]) -> list[DebeziumEnvelope]:
        """Apply a batch of broker messages idempotently; route malformed envelopes to DLT."""
        applied: list[DebeziumEnvelope] = []
        with contextlib.closing(self._connect()) as conn:
            for msg in messages:
                try:
                    raw = json.loads(msg.value.decode("utf-8"))
                    env = DebeziumEnvelope.model_validate(raw)
                    pk = env.primary_key()
                except (UnicodeDecodeError, json.JSONDecodeError, ValidationError, ValueError) as exc:
                    self.dlt_count += 1
                    self.broker.produce(
                        self.dlt_topic,
                        key=msg.key,
                        value=json.dumps({"error": str(exc), "raw_b64_len": len(msg.value)}).encode("utf-8"),
                        ts_ms=int(time.time() * 1000),
                    )
                    continue

                idem_key = env.idempotency_key()
                exists = conn.execute("SELECT 1 FROM seen_events WHERE idem_key = ?", (idem_key,)).fetchone()
                if exists is not None:
                    self.deduplicated_count += 1
                    continue

                if env.op in (DebeziumOp.CREATE, DebeziumOp.UPDATE, DebeziumOp.READ) and env.after is not None:
                    a = env.after
                    conn.execute(
                        """
                        INSERT INTO replica_orders(order_id, customer, status, amount_cents, last_lsn)
                        VALUES (?, ?, ?, ?, ?)
                        ON CONFLICT(order_id) DO UPDATE SET
                            customer = excluded.customer,
                            status = excluded.status,
                            amount_cents = excluded.amount_cents,
                            last_lsn = excluded.last_lsn
                        WHERE excluded.last_lsn >= replica_orders.last_lsn
                        """,
                        (pk, a["customer"], a["status"], int(a["amount_cents"]), env.source.lsn),
                    )
                elif env.op == DebeziumOp.DELETE:
                    conn.execute("DELETE FROM replica_orders WHERE order_id = ?", (pk,))

                conn.execute("INSERT INTO seen_events(idem_key) VALUES (?)", (idem_key,))
                self.processed_count += 1
                lag = max(0.0, (time.time() * 1000.0) - env.source.ts_ms)
                self.lag_ms_samples.append(lag)
                applied.append(env)
            conn.commit()
        return applied

    def replica_row_count(self) -> int:
        with contextlib.closing(self._connect()) as conn:
            return int(conn.execute("SELECT COUNT(*) FROM replica_orders").fetchone()[0])

    def replica_hashes(self) -> dict[str, str]:
        with contextlib.closing(self._connect()) as conn:
            rows = conn.execute("SELECT order_id, customer, status, amount_cents FROM replica_orders").fetchall()
        return {str(r["order_id"]): compute_row_hash(dict(r)) for r in rows}

    def verify_consistency(self, source_hashes: dict[str, str]) -> ConsistencyReport:
        rep_hashes = self.replica_hashes()
        src_keys = set(source_hashes)
        rep_keys = set(rep_hashes)
        missing = len(src_keys - rep_keys)
        extra = len(rep_keys - src_keys)
        mismatches = sum(1 for k in (src_keys & rep_keys) if source_hashes[k] != rep_hashes[k])
        return ConsistencyReport(
            source_rows=len(source_hashes),
            replica_rows=len(rep_hashes),
            missing_in_replica=missing,
            extra_in_replica=extra,
            hash_mismatches=mismatches,
            consistent=(missing == 0 and extra == 0 and mismatches == 0),
        )
