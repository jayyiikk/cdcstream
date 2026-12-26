from __future__ import annotations

import json
from pathlib import Path

from starlette.testclient import TestClient

from cdcstream.api.app import create_app
from cdcstream.api.hub import WebSocketFanOutHub
from cdcstream.broker.kafka_adapter import InMemoryPartitionedBroker
from cdcstream.consumer.processor import IdempotentCDCProcessor
from cdcstream.wal.postgres_source import LocalWALSourceDB


def test_wal_capture_idempotent_replay_dlt_and_sha256_consistency(tmp_path: Path):
    source = LocalWALSourceDB(tmp_path / "src.db")
    broker = InMemoryPartitionedBroker(num_partitions=4)
    processor = IdempotentCDCProcessor(tmp_path / "rep.db", broker=broker)

    e1 = source.insert_order("ORD-1", "Alice", "created", 1500, tx_id=1)
    e2 = source.update_order("ORD-1", "paid", 1500, tx_id=2)
    e3 = source.insert_order("ORD-2", "Bob", "created", 2500, tx_id=3)
    e4 = source.delete_order("ORD-2", tx_id=4)

    for env in (e1, e2, e3, e4):
        payload = env.model_dump_json(by_alias=True).encode("utf-8")
        broker.produce("cdc.orders", key=env.primary_key(), value=payload, ts_ms=env.ts_ms)

    # Inject duplicate replay of e2 + malformed DLT envelope
    broker.produce("cdc.orders", key="ORD-1", value=e2.model_dump_json(by_alias=True).encode("utf-8"), ts_ms=e2.ts_ms)
    broker.produce("cdc.orders", key="ORD-BAD", value=b'{"op":"INVALID"}', ts_ms=e2.ts_ms)

    msgs = broker.poll("cdc.orders", group_id="test-group", max_records=100)
    applied = processor.process_batch(msgs)

    assert len(applied) == 4
    assert processor.processed_count == 4
    assert processor.deduplicated_count == 1
    assert processor.dlt_count == 1
    assert broker.topic_count("cdc.orders.dlt") == 1

    # Verify exact SHA-256 consistency between source DB and materialized replica
    report = processor.verify_consistency(source.snapshot_hashes())
    assert report.consistent
    assert report.source_rows == 1
    assert report.replica_rows == 1
    assert report.hash_mismatches == 0


def test_websocket_fanout_backpressure_protection():
    hub = WebSocketFanOutHub(max_queue_size=2)
    sub = hub.subscribe(table_filter="orders")
    for i in range(5):
        hub.broadcast({"source": {"table": "orders"}, "seq": i})
    assert hub.backpressure_drops == 3
    assert sub.queue.qsize() == 2


def test_control_plane_websocket_e2e_and_prometheus_metrics(tmp_path: Path):
    app = create_app(data_dir=tmp_path / "rt", seed_initial=False)
    with TestClient(app) as client:
        assert client.get("/").status_code == 200
        assert client.get("/api/health").json()["status"] == "ok"

        with client.websocket_connect("/ws/cdc?table=orders") as ws:
            r = client.post(
                "/api/mutate",
                json={"op": "c", "order_id": "ORD-900", "customer": "Zara", "status": "paid", "amount_cents": 9900},
            )
            assert r.status_code == 200
            msg = json.loads(ws.receive_text())
            assert msg["op"] == "c"
            assert msg["after"]["order_id"] == "ORD-900"

        ver = client.post("/api/verify").json()
        assert ver["consistent"] is True
        assert ver["replica_rows"] == 1

        prom = client.get("/metrics")
        assert prom.status_code == 200
        assert "cdcstream_events_processed_total 1" in prom.text

        # Burst, replay-last, inject-malformed, and input validation checks
        burst = client.post("/api/burst", json={"count": 5, "include_replay": True, "include_malformed": True})
        assert burst.status_code == 200
        assert burst.json()["burst_applied"] == 5
        assert burst.json()["deduplicated_total"] >= 1
        assert burst.json()["dlt_total"] >= 1

        rep = client.post("/api/replay-last")
        assert rep.status_code == 200
        assert rep.json()["deduplicated"] is True

        dlt = client.get("/api/dlt").json()
        assert len(dlt["records"]) >= 1

        assert client.get("/api/events?limit=invalid").status_code == 400
        assert client.post("/api/mutate", json={"op": "c", "order_id": "ORD-NEG", "amount_cents": -5}).status_code == 400
