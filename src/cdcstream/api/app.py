from __future__ import annotations

import asyncio
import json
import random
import sqlite3
import time
from collections import deque
from dataclasses import asdict
from pathlib import Path
from typing import Any

import numpy as np
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import FileResponse, HTMLResponse, JSONResponse, PlainTextResponse
from starlette.routing import Mount, Route, WebSocketRoute
from starlette.staticfiles import StaticFiles
from starlette.websockets import WebSocket, WebSocketDisconnect

from cdcstream.api.hub import WebSocketFanOutHub
from cdcstream.broker.kafka_adapter import InMemoryPartitionedBroker
from cdcstream.consumer.processor import IdempotentCDCProcessor
from cdcstream.wal.postgres_source import LocalWALSourceDB

CUSTOMERS = [
    "Northwind Logistics",
    "Meridian Health",
    "Kestrel Robotics",
    "Solstice Energy",
    "Harbor Freight Co",
    "Vanguard Labs",
    "Redwood Retail",
    "Apex Cloud Systems",
]
STATUSES = ["created", "paid", "packed", "shipped", "delivered"]


def _resolve_frontend_dist() -> Path:
    return Path(__file__).resolve().parents[3] / "frontend" / "dist"


def create_app(data_dir: Path = Path("data/runtime"), seed_initial: bool = True) -> Starlette:
    source_db = LocalWALSourceDB(data_dir / "source_orders.db")
    broker = InMemoryPartitionedBroker(num_partitions=4)
    processor = IdempotentCDCProcessor(data_dir / "replica_orders.db", broker=broker)
    hub = WebSocketFanOutHub(max_queue_size=256)
    recent_events: deque[dict[str, Any]] = deque(maxlen=400)
    dlt_records: deque[dict[str, Any]] = deque(maxlen=200)
    state_lock = asyncio.Lock()
    state: dict[str, Any] = {"tx": source_db.next_tx_id(), "last_payload": None, "last_key": None}

    def _apply_and_record(topic: str = "cdc.orders") -> list[dict[str, Any]]:
        msgs = broker.poll(topic, group_id="cdcstream-ws-consumer", max_records=256)
        if not msgs:
            return []
        applied = processor.process_batch(msgs)
        out: list[dict[str, Any]] = []
        for item in applied:
            d = item.model_dump(by_alias=True)
            pk = item.primary_key()
            d["partition"] = broker.partition_for_key(pk)
            d["idempotency_key"] = item.idempotency_key()
            d["lag_ms"] = round(max(0.0, (time.time() * 1000.0) - item.source.ts_ms), 2)
            recent_events.appendleft(d)
            hub.broadcast(d)
            out.append(d)
        # Drain any newly quarantined DLT messages into observable ring buffer
        dlt_msgs = broker.poll("cdc.orders.dlt", group_id="cdcstream-dlt-inspector", max_records=128)
        for dm in dlt_msgs:
            try:
                parsed = json.loads(dm.value.decode("utf-8"))
            except Exception:
                parsed = {"error": "unparseable_dlt_payload"}
            dlt_records.appendleft(
                {
                    "partition": dm.partition,
                    "offset": dm.offset,
                    "key": dm.key,
                    "ts_ms": dm.produced_ts_ms,
                    "error": parsed.get("error", "validation_error"),
                    "raw_bytes": parsed.get("raw_b64_len", len(dm.value)),
                }
            )
        return out

    # Seed realistic initial rows on fresh DB so the workbench opens with live data
    if seed_initial and source_db.row_count() == 0:
        rng = random.Random(42)
        for i in range(1, 9):
            oid = f"ORD-{1000 + i}"
            env = source_db.insert_order(
                oid,
                CUSTOMERS[i % len(CUSTOMERS)],
                STATUSES[i % 3],
                rng.randint(1200, 48500),
                tx_id=state["tx"],
            )
            state["tx"] += 1
            raw = env.model_dump_json(by_alias=True).encode("utf-8")
            state["last_payload"] = raw
            state["last_key"] = oid
            broker.produce("cdc.orders", key=oid, value=raw, ts_ms=env.ts_ms)
        _apply_and_record()

    async def health(_: Request) -> JSONResponse:
        return JSONResponse({"status": "ok", "active_ws_clients": hub.active_clients})

    async def status(_: Request) -> JSONResponse:
        lats = processor.lag_ms_samples[-1000:]
        return JSONResponse(
            {
                "source_rows": source_db.row_count(),
                "replica_rows": processor.replica_row_count(),
                "processed_count": processor.processed_count,
                "deduplicated_count": processor.deduplicated_count,
                "dlt_count": processor.dlt_count,
                "active_ws_clients": hub.active_clients,
                "ws_backpressure_drops": hub.backpressure_drops,
                "partition_counts": broker.partition_counts("cdc.orders"),
                "lag_p50_ms": round(float(np.percentile(lats, 50)), 2) if lats else 0.0,
                "lag_p95_ms": round(float(np.percentile(lats, 95)), 2) if lats else 0.0,
                "lag_p99_ms": round(float(np.percentile(lats, 99)), 2) if lats else 0.0,
            }
        )

    async def list_events(request: Request) -> JSONResponse:
        try:
            raw_limit = int(request.query_params.get("limit", "100"))
        except ValueError:
            return JSONResponse({"error": "limit must be an integer"}, status_code=400)
        limit = max(1, min(raw_limit, 400))
        op_filter = request.query_params.get("op", "").strip()
        q = request.query_params.get("q", "").strip().lower()
        items = list(recent_events)
        if op_filter in ("c", "u", "d"):
            items = [e for e in items if e.get("op") == op_filter]
        if q:
            items = [
                e
                for e in items
                if q in str(e.get("after", {}).get("order_id", "")).lower()
                or q in str(e.get("before", {}).get("order_id", "")).lower()
                or q in str(e.get("after", {}).get("customer", "")).lower()
                or q in str(e.get("source", {}).get("lsn", ""))
            ]
        return JSONResponse({"events": items[:limit], "total_buffered": len(recent_events)})

    async def list_orders(_: Request) -> JSONResponse:
        import contextlib
        import sqlite3

        with contextlib.closing(sqlite3.connect(source_db.db_path)) as conn:
            conn.row_factory = sqlite3.Row
            rows = [dict(r) for r in conn.execute("SELECT * FROM orders ORDER BY order_id DESC LIMIT 100").fetchall()]
        return JSONResponse({"orders": rows})

    async def list_dlt(_: Request) -> JSONResponse:
        return JSONResponse({"records": list(dlt_records), "total": processor.dlt_count})

    async def mutate(request: Request) -> JSONResponse:
        try:
            body: dict[str, Any] = await request.json()
        except Exception:
            return JSONResponse({"error": "Invalid JSON body"}, status_code=400)

        op = str(body.get("op", "c"))
        oid = str(body.get("order_id", "")).strip()
        if not oid or len(oid) > 64:
            return JSONResponse({"error": "order_id is required (max 64 chars)"}, status_code=400)

        async with state_lock:
            tx = state["tx"]
            state["tx"] += 1
            try:
                if op in ("c", "u"):
                    try:
                        amount = int(body.get("amount_cents", 1000))
                    except (TypeError, ValueError):
                        return JSONResponse({"error": "amount_cents must be an integer"}, status_code=400)
                    if amount < 0:
                        return JSONResponse({"error": "amount_cents must be >= 0"}, status_code=400)
                if op == "c":
                    env = source_db.insert_order(
                        oid,
                        str(body.get("customer", "Guest"))[:80],
                        str(body.get("status", "created"))[:32],
                        amount,
                        tx,
                    )
                elif op == "u":
                    env = source_db.update_order(oid, str(body.get("status", "shipped"))[:32], amount, tx)
                elif op == "d":
                    env = source_db.delete_order(oid, tx)
                else:
                    return JSONResponse({"error": f"Unsupported op: {op}"}, status_code=400)
            except KeyError as exc:
                return JSONResponse({"error": str(exc)}, status_code=404)
            except sqlite3.IntegrityError:
                return JSONResponse({"error": f"Order '{oid}' already exists. Choose UPDATE or a new ID."}, status_code=409)
            except Exception:
                return JSONResponse({"error": "Failed to commit SQL mutation"}, status_code=500)

            raw = env.model_dump_json(by_alias=True).encode("utf-8")
            state["last_payload"] = raw
            state["last_key"] = oid
            broker.produce("cdc.orders", key=oid, value=raw, ts_ms=env.ts_ms)
            applied = _apply_and_record()

        return JSONResponse({"applied": len(applied), "lsn": env.source.lsn, "order_id": oid})

    async def burst(request: Request) -> JSONResponse:
        try:
            body = await request.json()
        except Exception:
            body = {}
        try:
            raw_count = int(body.get("count", 25))
        except (TypeError, ValueError):
            return JSONResponse({"error": "count must be an integer"}, status_code=400)
        count = max(1, min(raw_count, 100))
        include_replay = bool(body.get("include_replay", True))
        include_malformed = bool(body.get("include_malformed", True))

        async with state_lock:
            rng = random.Random()
            existing = list(source_db.snapshot_hashes().keys())
            for _ in range(count):
                r = rng.random()
                tx = state["tx"]
                state["tx"] += 1
                if not existing or r < 0.55:
                    oid = f"ORD-{rng.randint(10000, 99999)}"
                    while oid in existing:
                        oid = f"ORD-{rng.randint(10000, 99999)}"
                    env = source_db.insert_order(
                        oid, rng.choice(CUSTOMERS), rng.choice(STATUSES), rng.randint(800, 65000), tx
                    )
                    existing.append(oid)
                elif r < 0.85:
                    oid = rng.choice(existing)
                    env = source_db.update_order(oid, rng.choice(STATUSES), rng.randint(800, 65000), tx)
                else:
                    oid = existing.pop(rng.randrange(len(existing)))
                    env = source_db.delete_order(oid, tx)

                raw = env.model_dump_json(by_alias=True).encode("utf-8")
                state["last_payload"] = raw
                state["last_key"] = oid
                broker.produce("cdc.orders", key=oid, value=raw, ts_ms=env.ts_ms)

            if include_replay and state["last_payload"] is not None:
                broker.produce("cdc.orders", key=str(state["last_key"]), value=state["last_payload"], ts_ms=int(time.time() * 1000))
            if include_malformed:
                broker.produce("cdc.orders", key="ORD-CORRUPT", value=b'{"op":"INVALID","missing_source":true}', ts_ms=int(time.time() * 1000))

            applied = _apply_and_record()
        return JSONResponse({"burst_applied": len(applied), "deduplicated_total": processor.deduplicated_count, "dlt_total": processor.dlt_count})

    async def replay_last(_: Request) -> JSONResponse:
        async with state_lock:
            if state["last_payload"] is None:
                return JSONResponse({"error": "No previous event to replay"}, status_code=400)
            broker.produce("cdc.orders", key=str(state["last_key"]), value=state["last_payload"], ts_ms=int(time.time() * 1000))
            before = processor.deduplicated_count
            _apply_and_record()
            return JSONResponse({"replayed_key": state["last_key"], "deduplicated": processor.deduplicated_count > before, "deduplicated_total": processor.deduplicated_count})

    async def inject_malformed(_: Request) -> JSONResponse:
        async with state_lock:
            broker.produce("cdc.orders", key=f"BAD-{int(time.time())%10000}", value=b'{"op":"BROKEN_ENVELOPE"}', ts_ms=int(time.time() * 1000))
            _apply_and_record()
            return JSONResponse({"dlt_total": processor.dlt_count})

    async def verify(_: Request) -> JSONResponse:
        async with state_lock:
            report = processor.verify_consistency(source_db.snapshot_hashes())
        return JSONResponse(asdict(report))

    async def metrics(_: Request) -> PlainTextResponse:
        lines = [
            "# HELP cdcstream_events_processed_total Total CDC events applied idempotently",
            "# TYPE cdcstream_events_processed_total counter",
            f"cdcstream_events_processed_total {processor.processed_count}",
            "# HELP cdcstream_events_deduplicated_total Duplicate replays dropped by LSN watermark",
            "# TYPE cdcstream_events_deduplicated_total counter",
            f"cdcstream_events_deduplicated_total {processor.deduplicated_count}",
            "# HELP cdcstream_dlt_events_total Malformed events routed to Dead-Letter Topic",
            "# TYPE cdcstream_dlt_events_total counter",
            f"cdcstream_dlt_events_total {processor.dlt_count}",
            "# HELP cdcstream_ws_clients_active Active WebSocket fan-out subscribers",
            "# TYPE cdcstream_ws_clients_active gauge",
            f"cdcstream_ws_clients_active {hub.active_clients}",
            "# HELP cdcstream_ws_backpressure_drops_total Messages dropped due to slow WS consumers",
            "# TYPE cdcstream_ws_backpressure_drops_total counter",
            f"cdcstream_ws_backpressure_drops_total {hub.backpressure_drops}",
        ]
        return PlainTextResponse("\n".join(lines) + "\n", media_type="text/plain; version=0.0.4")

    async def ws_cdc(websocket: WebSocket) -> None:
        await websocket.accept()
        table_filter = websocket.query_params.get("table")
        sub = hub.subscribe(table_filter=table_filter)
        try:
            while True:
                event = await sub.queue.get()
                await websocket.send_text(json.dumps(event))
        except (WebSocketDisconnect, asyncio.CancelledError):
            pass
        finally:
            hub.unsubscribe(sub)

    dist_dir = _resolve_frontend_dist()

    async def serve_spa(_: Request) -> HTMLResponse | FileResponse:
        index_html = dist_dir / "index.html"
        if index_html.exists():
            return FileResponse(index_html)
        return HTMLResponse("<h1>CDCStream UI not built yet. Run npm run build in frontend/</h1>", status_code=200)

    routes: list[Any] = [
        Route("/api/health", health),
        Route("/api/status", status),
        Route("/api/events", list_events),
        Route("/api/orders", list_orders),
        Route("/api/dlt", list_dlt),
        Route("/api/mutate", mutate, methods=["POST"]),
        Route("/api/burst", burst, methods=["POST"]),
        Route("/api/replay-last", replay_last, methods=["POST"]),
        Route("/api/inject-malformed", inject_malformed, methods=["POST"]),
        Route("/api/verify", verify, methods=["POST"]),
        Route("/metrics", metrics),
        WebSocketRoute("/ws/cdc", ws_cdc),
    ]
    if (dist_dir / "assets").exists():
        routes.append(Mount("/assets", app=StaticFiles(directory=dist_dir / "assets"), name="assets"))
    routes.append(Route("/", serve_spa))
    routes.append(Route("/{path:path}", serve_spa))

    return Starlette(routes=routes)
