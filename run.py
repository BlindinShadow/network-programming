"""One-command launcher: starts the gRPC backend, then the FastAPI gateway
(which also opens the raw TCP server). Ctrl-C stops both.

    python run.py
"""
from __future__ import annotations

import asyncio
import contextlib

import uvicorn

from services.message_service.server import serve as serve_grpc


async def main() -> None:
    grpc_task = asyncio.create_task(serve_grpc())
    # Give the backend a moment to bind before the gateway connects.
    await asyncio.sleep(0.5)

    config = uvicorn.Config("gateway.main:app", host="0.0.0.0", port=8000, log_level="info")
    server = uvicorn.Server(config)

    print("\n  NetHub is starting:")
    print("    HTTP + WebSocket + JSON-RPC : http://127.0.0.1:8000")
    print("    raw TCP line protocol       : 127.0.0.1:9099")
    print("    gRPC backend                : 127.0.0.1:50051\n")

    try:
        await server.serve()
    finally:
        grpc_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await grpc_task


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
