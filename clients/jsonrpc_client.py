"""JSON-RPC 2.0 admin client for the gateway's /rpc endpoint (uses httpx).

Demonstrates single calls, a batch call, and a notification (no "id",
so the server returns no response for it).

Usage:
    python -m clients.jsonrpc_client
"""
from __future__ import annotations

import asyncio
import itertools

import httpx

RPC_URL = "http://127.0.0.1:8000/rpc"
_ids = itertools.count(1)


def call(method: str, params=None, notify: bool = False) -> dict:
    req = {"jsonrpc": "2.0", "method": method}
    if params is not None:
        req["params"] = params
    if not notify:
        req["id"] = next(_ids)
    return req


async def main() -> None:
    async with httpx.AsyncClient() as http:
        # 1) single call
        r = await http.post(RPC_URL, json=call("stats"))
        print("stats ->", r.json())

        # 2) call with params
        r = await http.post(RPC_URL, json=call("broadcast", {"text": "server maintenance in 5 min"}))
        print("broadcast ->", r.json())

        # 3) batch: history + an unknown method (returns a per-item error)
        batch = [call("history", {"limit": 3}), call("does_not_exist")]
        r = await http.post(RPC_URL, json=batch)
        print("batch ->", r.json())

        # 4) notification (no id) — server replies 204 with empty body
        r = await http.post(RPC_URL, json=call("broadcast", {"text": "silent ping"}, notify=True))
        print("notification -> HTTP", r.status_code, "(no body)")


if __name__ == "__main__":
    asyncio.run(main())
