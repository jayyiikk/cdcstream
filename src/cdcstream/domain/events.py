from __future__ import annotations

import hashlib
import json
from enum import Enum
from typing import Any

from pydantic import BaseModel, Field


class DebeziumOp(str, Enum):
    CREATE = "c"
    UPDATE = "u"
    DELETE = "d"
    READ = "r"


class DebeziumSource(BaseModel):
    connector: str = "postgresql"
    db: str = "orders_db"
    schema_name: str = Field(default="public", alias="schema")
    table: str
    lsn: int = Field(ge=1)
    tx_id: int = Field(ge=1, alias="txId")
    ts_ms: int = Field(ge=0)

    model_config = {"populate_by_name": True}


class DebeziumEnvelope(BaseModel):
    """Authentic Debezium-compatible CDC change envelope."""

    op: DebeziumOp
    before: dict[str, Any] | None = None
    after: dict[str, Any] | None = None
    source: DebeziumSource
    ts_ms: int = Field(ge=0)

    def primary_key(self) -> str:
        payload = self.after if self.after is not None else self.before
        if not payload or "order_id" not in payload:
            raise ValueError("CDC envelope missing primary key 'order_id'")
        return str(payload["order_id"])

    def idempotency_key(self) -> str:
        return f"{self.source.table}:{self.source.lsn}:{self.source.tx_id}"


def compute_row_hash(row: dict[str, Any]) -> str:
    """Deterministic SHA-256 checksum over canonicalized row fields for consistency verification."""
    canonical = json.dumps(
        {
            "order_id": str(row["order_id"]),
            "customer": str(row["customer"]),
            "status": str(row["status"]),
            "amount_cents": int(row["amount_cents"]),
        },
        sort_keys=True,
        separators=(",", ":"),
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:16]
