"""End-to-end smoke test: boots the real gRPC backend + FastAPI gateway in
this process, then exercises every transport (REST, WebSocket, JSON-RPC, gRPC)
and asserts they all share one message hub/store.

Run:  python -m tests.test_smoke
(no pytest required)
"""
from __future__ import annotations

import asyncio

import grpc
import httpx
import uvicorn
import websockets

from services.message_service.server import serve as serve_grpc
from services.message_service import nethub_pb2 as pb
from services.message_service import nethub_pb2_grpc as pb_grpc

BASE = "http://127.0.0.1:8000"


async def _wait_port(host: str, port: int, timeout: float = 10.0) -> None:
    deadline = asyncio.get_event_loop().time() + timeout
    while asyncio.get_event_loop().time() < deadline:
        try:
            r, w = await asyncio.open_connection(host, port)
            w.close()
            await w.wait_closed()
            return
        except OSError:
            await asyncio.sleep(0.1)
    raise TimeoutError(f"{host}:{port} never came up")


async def run() -> int:
    grpc_task = asyncio.create_task(serve_grpc())
    await _wait_port("127.0.0.1", 50051)

    config = uvicorn.Config("gateway.main:app", host="127.0.0.1", port=8000, log_level="warning")
    server = uvicorn.Server(config)
    http_task = asyncio.create_task(server.serve())
    await _wait_port("127.0.0.1", 8000)
    await _wait_port("127.0.0.1", 9099)  # raw TCP bridge

    failures: list[str] = []

    def check(name: str, ok: bool) -> None:
        print(f"  {'PASS' if ok else 'FAIL'}  {name}")
        if not ok:
            failures.append(name)

    async with httpx.AsyncClient(base_url=BASE) as http:
        # REST health + post
        r = await http.get("/healthz")
        check("REST  /healthz", r.status_code == 200 and r.json()["status"] == "ok")

        r = await http.post("/api/messages", json={"author": "rest", "text": "hi via REST"})
        check("REST  POST /api/messages", r.status_code == 200 and r.json()["source"] == "rest")

        # WebSocket round-trip: connect, send, confirm we receive our own msg
        got_ws = False
        async with websockets.connect("ws://127.0.0.1:8000/ws?nick=tester") as ws:
            # drain history first
            await asyncio.sleep(0.2)
            while True:
                try:
                    await asyncio.wait_for(ws.recv(), timeout=0.2)
                except asyncio.TimeoutError:
                    break
            import json
            await ws.send(json.dumps({"author": "wsuser", "text": "hi via WS"}))
            for _ in range(10):
                msg = json.loads(await asyncio.wait_for(ws.recv(), timeout=2))
                if msg["text"] == "hi via WS" and msg["source"] == "websocket":
                    got_ws = True
                    break
        check("WS    send/receive round-trip", got_ws)

        # raw TCP bridge: NICK + MSG, then verify it lands in history
        reader, writer = await asyncio.open_connection("127.0.0.1", 9099)
        await reader.readline()  # welcome banner
        writer.write(b"NICK tcpbot\n")
        writer.write(b"MSG hi via TCP\n")
        await writer.drain()
        await asyncio.sleep(0.4)
        writer.close()
        await writer.wait_closed()

        # JSON-RPC: stats + broadcast + batch with an error
        r = await http.post("/rpc", json={"jsonrpc": "2.0", "id": 1, "method": "stats"})
        check("RPC   stats", r.status_code == 200 and "stored_messages" in r.json()["result"])

        r = await http.post("/rpc", json={"jsonrpc": "2.0", "id": 2, "method": "broadcast",
                                          "params": {"text": "system up"}})
        check("RPC   broadcast", r.json()["result"]["id"] is not None)

        r = await http.post("/rpc", json=[
            {"jsonrpc": "2.0", "id": 3, "method": "history", "params": {"limit": 50}},
            {"jsonrpc": "2.0", "id": 4, "method": "nope"},
        ])
        batch = r.json()
        has_error = any("error" in item and item["error"]["code"] == -32601 for item in batch)
        history_item = next((i for i in batch if i["id"] == 3), {})
        texts = [m["text"] for m in history_item.get("result", [])]
        check("RPC   batch (result + method-not-found)", has_error)

        # Cross-transport integration: all sources landed in the shared store
        check("INTEGRATION  REST msg in history", "hi via REST" in texts)
        check("INTEGRATION  WS msg in history", "hi via WS" in texts)
        check("INTEGRATION  TCP msg in history", "hi via TCP" in texts)

    # Direct gRPC client hit
    async with grpc.aio.insecure_channel("localhost:50051") as ch:
        stub = pb_grpc.MessageServiceStub(ch)
        u = await stub.RegisterUser(pb.RegisterUserRequest(name="grpc-tester"))
        check("gRPC  RegisterUser", bool(u.id))

    # shutdown
    server.should_exit = True
    await http_task
    grpc_task.cancel()
    try:
        await grpc_task
    except asyncio.CancelledError:
        pass

    print()
    if failures:
        print(f"RESULT: {len(failures)} FAILED -> {failures}")
        return 1
    print("RESULT: all checks passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(run()))
