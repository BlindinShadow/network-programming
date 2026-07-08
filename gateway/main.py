"""FastAPI gateway — the front door of NetHub.

Exposes, in one process, four of the five networking styles in this project:
  * REST/HTTP   ..... GET /api/history, POST /api/messages, GET /healthz
  * WebSocket   ..... /ws  (real-time browser chat)
  * JSON-RPC 2.0 .... POST /rpc  (admin control API)
  * raw TCP     ..... started as a background asyncio server (tcp_server.py)

It is also a gRPC *client* of the backend MessageService for persistence.
A shared in-process Hub fans messages out across all live transports.

Run:  uvicorn gateway.main:app --reload
(or use run.py to launch the backend + gateway together)
"""
from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from .grpc_client import BackendClient
from .hub import Hub
from .jsonrpc import JsonRpcDispatcher, RpcError, INVALID_PARAMS
from .tcp_server import TcpBridge

STATIC_DIR = Path(__file__).parent / "static"

hub = Hub()
backend = BackendClient()
rpc = JsonRpcDispatcher()
tcp_bridge = TcpBridge(hub, backend)


# --------------------------------------------------------------------------- #
# Lifespan: wire up gRPC connection + raw TCP server on startup.
# --------------------------------------------------------------------------- #
@asynccontextmanager
async def lifespan(app: FastAPI):
    await backend.connect()
    await tcp_bridge.start()
    print("[http] FastAPI gateway ready")
    yield
    await tcp_bridge.stop()
    await backend.close()


app = FastAPI(title="NetHub Gateway", lifespan=lifespan)


# --------------------------------------------------------------------------- #
# REST / HTTP API
# --------------------------------------------------------------------------- #
class MessageIn(BaseModel):
    author: str = Field(default="anonymous", max_length=64)
    text: str = Field(min_length=1, max_length=2000)


@app.get("/healthz")
async def healthz():
    return {"status": "ok", "subscribers": hub.subscriber_count}


@app.get("/api/history")
async def get_history(limit: int = 50):
    msgs = await backend.get_history(limit=limit)
    return {"messages": [_msg_to_dict(m) for m in msgs]}


@app.post("/api/messages")
async def post_message(body: MessageIn):
    stored = await backend.store_message(body.author, body.text, source="rest")
    event = _stored_to_event(stored)
    await hub.publish(event)
    return event


# --------------------------------------------------------------------------- #
# WebSocket real-time chat
# --------------------------------------------------------------------------- #
@app.websocket("/ws")
async def websocket_endpoint(ws: WebSocket):
    await ws.accept()
    nick = ws.query_params.get("nick", "web-user")
    await backend.register_user(nick)

    # Send recent history to the newcomer.
    for m in await backend.get_history(limit=30):
        await ws.send_json(_msg_to_dict(m))

    async def pump_out():
        """Forward hub events to this browser."""
        async with hub.subscribe() as q:
            while True:
                await ws.send_json(await q.get())

    out_task = asyncio.create_task(pump_out())
    try:
        while True:
            data = await ws.receive_json()
            text = (data.get("text") or "").strip()
            if not text:
                continue
            author = data.get("author") or nick
            stored = await backend.store_message(author, text, source="websocket")
            await hub.publish(_stored_to_event(stored))
    except WebSocketDisconnect:
        pass
    finally:
        out_task.cancel()


# --------------------------------------------------------------------------- #
# JSON-RPC 2.0 admin API
# --------------------------------------------------------------------------- #
@rpc.method("stats")
async def rpc_stats():
    msgs = await backend.get_history(limit=1000)
    return {"subscribers": hub.subscriber_count, "stored_messages": len(msgs)}


@rpc.method("broadcast")
async def rpc_broadcast(text: str, author: str = "system"):
    if not text.strip():
        raise RpcError(INVALID_PARAMS, "text is required")
    stored = await backend.store_message(author, text, source="system")
    await hub.publish(_stored_to_event(stored))
    return {"delivered_to": hub.subscriber_count, "id": stored.id}


@rpc.method("history")
async def rpc_history(limit: int = 10):
    msgs = await backend.get_history(limit=limit)
    return [_msg_to_dict(m) for m in msgs]


@app.post("/rpc")
async def jsonrpc_endpoint(request: Request):
    try:
        payload = await request.json()
    except Exception:
        return JSONResponse(
            {"jsonrpc": "2.0", "id": None, "error": {"code": -32700, "message": "Parse error"}}
        )
    result = await rpc.handle(payload)
    if result is None:  # notification(s) only
        return JSONResponse(content=None, status_code=204)
    return JSONResponse(result)


# --------------------------------------------------------------------------- #
# Static browser UI
# --------------------------------------------------------------------------- #
@app.get("/", response_class=HTMLResponse)
async def index():
    return (STATIC_DIR / "index.html").read_text(encoding="utf-8")


app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")


# --------------------------------------------------------------------------- #
# Helpers
# --------------------------------------------------------------------------- #
def _msg_to_dict(m) -> dict:
    return {
        "type": "message",
        "id": m.id,
        "author": m.author,
        "text": m.text,
        "source": m.source,
        "ts": m.ts,
    }


def _stored_to_event(stored) -> dict:
    return _msg_to_dict(stored)
