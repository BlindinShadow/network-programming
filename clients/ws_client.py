"""WebSocket client using the `websockets` library.

Connects to the gateway's /ws endpoint, prints incoming chat in real time,
and lets you send messages from stdin.

Usage:
    python -m clients.ws_client [nick] [ws_url]
"""
from __future__ import annotations

import asyncio
import json
import sys

import websockets

DEFAULT_URL = "ws://127.0.0.1:8000/ws"


async def receive(ws) -> None:
    async for raw in ws:
        m = json.loads(raw)
        print(f"[{m['source']}] {m['author']}: {m['text']}")


async def send_loop(ws, author: str) -> None:
    loop = asyncio.get_running_loop()
    while True:
        # Read stdin without blocking the event loop.
        line = await loop.run_in_executor(None, sys.stdin.readline)
        if not line:
            return
        line = line.strip()
        if line:
            await ws.send(json.dumps({"author": author, "text": line}))


async def main() -> None:
    nick = sys.argv[1] if len(sys.argv) > 1 else "ws-user"
    url = sys.argv[2] if len(sys.argv) > 2 else DEFAULT_URL
    async with websockets.connect(f"{url}?nick={nick}") as ws:
        print(f"Connected to {url} as {nick}. Type messages, Ctrl-C to quit.")
        await asyncio.gather(receive(ws), send_loop(ws, nick))


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
