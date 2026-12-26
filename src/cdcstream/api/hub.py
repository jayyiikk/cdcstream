from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import Any


@dataclass(eq=False)
class Subscriber:
    queue: asyncio.Queue[dict[str, Any]]
    table_filter: str | None = None


class WebSocketFanOutHub:
    """Async WebSocket broadcast hub with bounded per-client queues (backpressure protection)."""

    def __init__(self, max_queue_size: int = 256) -> None:
        self.max_queue_size = max_queue_size
        self._subs: set[Subscriber] = set()
        self.messages_published = 0
        self.backpressure_drops = 0

    def subscribe(self, table_filter: str | None = None) -> Subscriber:
        sub = Subscriber(queue=asyncio.Queue(maxsize=self.max_queue_size), table_filter=table_filter)
        self._subs.add(sub)
        return sub

    def unsubscribe(self, sub: Subscriber) -> None:
        self._subs.discard(sub)

    @property
    def active_clients(self) -> int:
        return len(self._subs)

    def broadcast(self, event_dict: dict[str, Any]) -> int:
        table = event_dict.get("source", {}).get("table")
        delivered = 0
        for sub in list(self._subs):
            if sub.table_filter and sub.table_filter != table:
                continue
            try:
                sub.queue.put_nowait(event_dict)
                delivered += 1
            except asyncio.QueueFull:
                self.backpressure_drops += 1
        self.messages_published += 1
        return delivered
