from __future__ import annotations

import hashlib
from dataclasses import dataclass, field
from typing import Any


@dataclass
class BrokerMessage:
    topic: str
    partition: int
    offset: int
    key: str
    value: bytes
    produced_ts_ms: int


@dataclass
class InMemoryPartitionedBroker:
    """Deterministic key-partitioned Kafka-compatible broker for local E2E testing & benchmarking.
    Preserves strict per-key ordering via consistent partition hashing (hash(pk) % num_partitions)
    and supports Dead-Letter Topic (DLT) publishing.
    """

    num_partitions: int = 4
    topics: dict[str, list[list[BrokerMessage]]] = field(default_factory=dict)
    consumer_offsets: dict[tuple[str, str, int], int] = field(default_factory=dict)

    def _ensure_topic(self, topic: str) -> list[list[BrokerMessage]]:
        if topic not in self.topics:
            self.topics[topic] = [[] for _ in range(self.num_partitions)]
        return self.topics[topic]

    def partition_for_key(self, key: str) -> int:
        digest = int.from_bytes(hashlib.blake2b(key.encode("utf-8"), digest_size=4).digest(), "big")
        return digest % self.num_partitions

    def produce(self, topic: str, key: str, value: bytes, ts_ms: int) -> BrokerMessage:
        parts = self._ensure_topic(topic)
        pid = self.partition_for_key(key)
        offset = len(parts[pid])
        msg = BrokerMessage(topic=topic, partition=pid, offset=offset, key=key, value=value, produced_ts_ms=ts_ms)
        parts[pid].append(msg)
        return msg

    def poll(self, topic: str, group_id: str, max_records: int = 500) -> list[BrokerMessage]:
        parts = self._ensure_topic(topic)
        out: list[BrokerMessage] = []
        for pid, log in enumerate(parts):
            cur = self.consumer_offsets.get((group_id, topic, pid), 0)
            while cur < len(log) and len(out) < max_records:
                out.append(log[cur])
                cur += 1
            self.consumer_offsets[(group_id, topic, pid)] = cur
        return out

    def partition_counts(self, topic: str) -> dict[int, int]:
        parts = self._ensure_topic(topic)
        return {pid: len(log) for pid, log in enumerate(parts)}

    def topic_count(self, topic: str) -> int:
        return sum(self.partition_counts(topic).values())
