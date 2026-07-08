"""In-process publish/subscribe hub.

This is the glue that makes the app *integrated*: a chat message arriving on
ANY transport (WebSocket, raw TCP, REST) is published here once, and every
live subscriber (browser WebSocket clients, TCP clients) receives it. Each
subscriber gets its own bounded asyncio.Queue.
"""
from __future__ import annotations

import asyncio
import contextlib
from typing import AsyncIterator


class Hub:
    def __init__(self, queue_size: int = 100) -> None:
        self._subscribers: set[asyncio.Queue] = set()
        self._queue_size = queue_size

    @property
    def subscriber_count(self) -> int:
        return len(self._subscribers)

    async def publish(self, event: dict) -> None:
        """Fan out an event to all subscribers. Slow subscribers drop events
        rather than blocking the whole hub."""
        for q in list(self._subscribers):
            try:
                q.put_nowait(event)
            except asyncio.QueueFull:
                pass  # backpressure: drop for this slow consumer

    @contextlib.asynccontextmanager
    async def subscribe(self) -> AsyncIterator[asyncio.Queue]:
        q: asyncio.Queue = asyncio.Queue(maxsize=self._queue_size)
        self._subscribers.add(q)
        try:
            yield q
        finally:
            self._subscribers.discard(q)
