from __future__ import annotations

import asyncio
import json
from dataclasses import asdict
from pathlib import Path
from typing import Any

import numpy as np
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import HTMLResponse, JSONResponse, PlainTextResponse
from starlette.routing import Route, WebSocketRoute
from starlette.websockets import WebSocket, WebSocketDisconnect

from cdcstream.api.hub import WebSocketFanOutHub
from cdcstream.broker.kafka_adapter import InMemoryPartitionedBroker
from cdcstream.consumer.processor import IdempotentCDCProcessor
from cdcstream.wal.postgres_source import LocalWALSourceDB

CONTROL_PLANE_HTML = """<!DOCTYPE html>
<html lang="en"><head><meta charset="UTF-8"><title>CDCStream Control Plane</title>
<style>
  body { font-family: "Segoe UI", system-ui, sans-serif; background: #FAF8F4; color: #1D242B; margin: 0; padding: 28px; }
  .wrap { max-width: 980px; margin: 0 auto; }
  h1 { font-family: Georgia, serif; margin: 0 0 6px 0; }
  .sub { color: #5C6670; margin-bottom: 18px; }
  .grid { display: grid; grid-template-columns: repeat(4, 1fr); gap: 12px; margin-bottom: 18px; }
  .card { background: #FFF; border: 1px solid #E6E0D6; border-top: 3px solid #1B6B4F; border-radius: 6px; padding: 12px; }
  .val { font-size: 20px; font-weight: 700; }
  .lbl { font-size: 12px; color: #5C6670; }
  button { background: #1B6B4F; color: #FFF; border: none; padding: 8px 14px; border-radius: 5px; cursor: pointer; margin-right: 8px; }
  button.sec { background: #C86442; }
  pre { background: #FFF; border: 1px solid #E6E0D6; border-radius: 6px; padding: 12px; max-height: 360px; overflow: auto; font-size: 12px; }
</style></head>
<body><div class="wrap">
  <h1>CDCStream Control Plane</h1>
  <div class="sub">Real-time WAL Change Data Capture · Partitioned Broker · Idempotent Consumer · WebSocket Fan-Out</div>
  <div class="grid">
    <div class="card"><div class="val" id="m-proc">0</div><div class="lbl">Events Processed</div></div>
    <div class="card"><div class="val" id="m-dedup">0</div><div class="lbl">Replays Deduplicated</div></div>
    <div class="card"><div class="val" id="m-dlt">0</div><div class="lbl">DLT Quarantined</div></div>
    <div class="card"><div class="val" id="m-cons">-</div><div class="lbl">SHA-256 Consistency</div></div>
  </div>
  <div style="margin-bottom:14px">
    <button onclick="mutate('c')">Simulate INSERT</button>
    <button class="sec" onclick="verify()">Run SHA-256 Consistency Check</button>
  </div>
  <pre id="feed">Connecting to ws/cdc...</pre>
</div>
<script>
const feed = document.getElementById('feed');
const proto = location.protocol === 'https:' ? 'wss' : 'ws';
const ws = new WebSocket(`${proto}://${location.host}/ws/cdc?table=orders`);
ws.onopen = () => { feed.textContent = 'Connected to /ws/cdc?table=orders\\n'; refresh(); };
ws.onmessage = (e) => { feed.textContent = e.data + '\\n' + feed.textContent.slice(0, 6000); refresh(); };
async function refresh() {
  const s = await (await fetch('/api/status')).json();
  document.getElementById('m-proc').textContent = s.processed_count;
  document.getElementById('m-dedup').textContent = s.deduplicated_count;
  document.getElementById('m-dlt').textContent = s.dlt_count;
}
async function mutate(op) {
  const id = 'ORD-' + Math.floor(10000 + Math.random() * 90000);
  await fetch('/api/mutate', { method: 'POST', headers: {'Content-Type':'application/json'},
    body: JSON.stringify({ op, order_id: id, customer: 'Acme Corp', status: 'paid', amount_cents: 4900 }) });
}
async function verify() {
  const r = await (await fetch('/api/verify', { method: 'POST' })).json();
  document.getElementById('m-cons').textContent = r.consistent ? '100% MATCH' : 'DRIFT';
}
</script></body></html>"""


def create_app(data_dir: Path = Path("data/runtime")) -> Starlette:
    source_db = LocalWALSourceDB(data_dir / "source_orders.db")
    broker = InMemoryPartitionedBroker(num_partitions=4)
    processor = IdempotentCDCProcessor(data_dir / "replica_orders.db", broker=broker)
    hub = WebSocketFanOutHub(max_queue_size=256)
    tx_counter = {"n": 1}

    async def index(_: Request) -> HTMLResponse:
        return HTMLResponse(CONTROL_PLANE_HTML)

    async def health(_: Request) -> JSONResponse:
        return JSONResponse({"status": "ok", "active_ws_clients": hub.active_clients})

    async def status(_: Request) -> JSONResponse:
        lats = processor.lag_ms_samples[-1000:]
        return JSONResponse(
            {
                "source_rows": source_db.row_count(),
                "processed_count": processor.processed_count,
                "deduplicated_count": processor.deduplicated_count,
                "dlt_count": processor.dlt_count,
                "active_ws_clients": hub.active_clients,
                "ws_backpressure_drops": hub.backpressure_drops,
                "partition_counts": broker.partition_counts("cdc.orders"),
                "lag_p50_ms": round(float(np.percentile(lats, 50)), 2) if lats else 0.0,
                "lag_p95_ms": round(float(np.percentile(lats, 95)), 2) if lats else 0.0,
            }
        )

    async def mutate(request: Request) -> JSONResponse:
        body: dict[str, Any] = await request.json()
        op = body.get("op", "c")
        oid = str(body["order_id"])
        tx = tx_counter["n"]
        tx_counter["n"] += 1

        if op == "c":
            env = source_db.insert_order(
                oid, str(body.get("customer", "Guest")), str(body.get("status", "created")), int(body.get("amount_cents", 1000)), tx
            )
        elif op == "u":
            env = source_db.update_order(oid, str(body.get("status", "shipped")), int(body.get("amount_cents", 1000)), tx)
        elif op == "d":
            env = source_db.delete_order(oid, tx)
        else:
            return JSONResponse({"error": f"Unsupported op: {op}"}, status_code=400)

        broker.produce("cdc.orders", key=oid, value=env.model_dump_json(by_alias=True).encode("utf-8"), ts_ms=env.ts_ms)
        msgs = broker.poll("cdc.orders", group_id="cdcstream-ws-consumer", max_records=64)
        applied = processor.process_batch(msgs)
        for item in applied:
            hub.broadcast(item.model_dump(by_alias=True))

        return JSONResponse({"applied": len(applied), "lsn": env.source.lsn, "order_id": oid})

    async def verify(_: Request) -> JSONResponse:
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

    return Starlette(
        routes=[
            Route("/", index),
            Route("/api/health", health),
            Route("/api/status", status),
            Route("/api/mutate", mutate, methods=["POST"]),
            Route("/api/verify", verify, methods=["POST"]),
            Route("/metrics", metrics),
            WebSocketRoute("/ws/cdc", ws_cdc),
        ]
    )
