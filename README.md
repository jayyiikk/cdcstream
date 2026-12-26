# cdcstream

[![CDCStream CI](https://github.com/jayyiikk/cdcstream/actions/workflows/ci.yml/badge.svg)](https://github.com/jayyiikk/cdcstream/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

A Change Data Capture (CDC) system that streams database `INSERT / UPDATE / DELETE` events in Debezium envelope format through a key-partitioned Kafka-compatible broker into an idempotent consumer, SHA-256 consistency verifier, Prometheus metrics endpoint, and live WebSocket fan-out Control Plane.

Ships with both:
1. A full **PostgreSQL 16 (`wal_level=logical`) + Apache Kafka 3.8 (KRaft, no ZooKeeper) + Debezium 2.7 Connect** Docker Compose stack (`docker-compose.yml` + `infra/debezium/register-postgres-connector.json`), and
2. A **local SQLite WAL + partitioned in-memory broker E2E engine** so every delivery guarantee (idempotency, DLT isolation, SHA-256 source-to-replica verification, and WebSocket backpressure) is deterministically testable in CI without requiring a running Docker daemon.

---

## Architecture

```mermaid
flowchart LR
    PG["PostgreSQL 16 WAL\n(wal_level=logical) / Local SQLite WAL"] --> DBZ["Debezium Envelope\n(op: c/u/d, lsn, txId, before/after)"]
    DBZ --> K["Key-Partitioned Broker\n(Kafka KRaft / Local 4-Partition Log)"]
    K --> PROC["Idempotent Consumer\n(LSN Watermark Dedup)"]
    PROC -- "Malformed Envelope" --> DLT["Dead-Letter Topic\n(cdc.orders.dlt)"]
    PROC -- "Valid Upsert/Delete" --> REP["Materialized Replica DB"]
    PROC --> WS["WebSocket Fan-Out Hub\n(/ws/cdc + Bounded Queue Backpressure)"]
    PG -. "SHA-256 Row Hash Audit" .-> VER["Consistency Verifier\n(POST /api/verify)"]
    REP -. "SHA-256 Row Hash Audit" .-> VER
```

---

## Local 10,000-Event E2E Benchmark (`python -m cdcstream.cli benchmark`)

> **Benchmark Scope Note:** Executed locally against the transactional SQLite WAL source and 4-partition in-memory broker (not a live Docker Kafka cluster) using 500-event consumer micro-batches and per-mutation SQLite commits.

| Metric | Measured Result | Notes |
| :--- | ---: | :--- |
| **Source DB Mutations** | `10,000` | `5,610` INSERT · `2,999` UPDATE · `1,391` DELETE |
| **Total Broker Messages** | `10,599` | Includes `496` injected replays + `103` malformed envelopes |
| **Key-Hashed Partition Balance** | `2,660 / 2,733 / 2,624 / 2,582` | `blake2b(order_id) % 4` preserves per-row ordering |
| **Idempotent Deduplication** | **`496 / 496` (`100.0%`)** | All duplicate replays dropped via `(table, lsn, txId)` watermark |
| **Dead-Letter Topic Isolation** | **`103 / 103` (`100.0%`)** | All malformed envelopes routed to `cdc.orders.dlt` with 0 crashes |
| **SHA-256 Source-to-Replica Match** | **`4,219 / 4,219` (`100.0%`)** | `0` missing rows · `0` extra rows · `0` row hash mismatches |
| **Throughput & Batch Lag** | `174.5 events/s` (`60.75s`) | `p50 = 1,513 ms` · `p95 = 2,867 ms` · `p99 = 3,020 ms` (500-event batch window) |

![CDC End-to-End Lag Distribution and Percentiles](docs/figures/01_cdc_throughput_and_latency.png)

![Key-Hashed Partition Balance and Correctness Verification](docs/figures/02_correctness_and_partition_balance.png)

---

## Quick Start

### Local CLI, E2E Tests & WebSocket Control Plane

```bash
pip install -e ".[dev]"
pytest -v

# Run the 10,000-event local WAL -> Broker -> Replica benchmark
python -m cdcstream.cli benchmark

# Start the live Control Plane + WebSocket server (/ws/cdc and /metrics)
python -m cdcstream.cli serve --port 8050
```

Open **http://127.0.0.1:8050** for the live WebSocket Control Plane or **http://127.0.0.1:8050/metrics** for Prometheus metrics.

### Docker Compose Stack (PostgreSQL 16 + Kafka 3.8 KRaft + Debezium 2.7)

```bash
docker compose up --build -d

# Register the Debezium PostgreSQL logical-replication connector
curl -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  --data @infra/debezium/register-postgres-connector.json
```

## License

MIT
