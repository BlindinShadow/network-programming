"""gRPC backend: owns users and message history.

This is a standalone microservice. The FastAPI gateway is a gRPC *client*
of this service. Storage is in-memory (a real system would use a database),
which keeps the demo self-contained.

Run standalone:  python -m services.message_service.server
"""
from __future__ import annotations

import asyncio
import time
import uuid
from collections import deque

import grpc

from . import nethub_pb2 as pb
from . import nethub_pb2_grpc as pb_grpc

GRPC_PORT = 50051
HISTORY_MAX = 500


def _now_ms() -> int:
    return int(time.time() * 1000)


class MessageService(pb_grpc.MessageServiceServicer):
    """In-memory implementation of the MessageService contract."""

    def __init__(self) -> None:
        self._users: dict[str, pb.User] = {}          # name -> User
        self._messages: deque[pb.Message] = deque(maxlen=HISTORY_MAX)
        self._lock = asyncio.Lock()

    async def RegisterUser(self, request: pb.RegisterUserRequest, context) -> pb.User:
        name = request.name.strip()
        if not name:
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, "name is required")
        async with self._lock:
            user = self._users.get(name)
            if user is None:
                user = pb.User(id=str(uuid.uuid4()), name=name, joined_ts=_now_ms())
                self._users[name] = user
        return user

    async def StoreMessage(self, request: pb.StoreMessageRequest, context) -> pb.Message:
        if not request.text.strip():
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, "text is required")
        msg = pb.Message(
            id=str(uuid.uuid4()),
            author=request.author or "anonymous",
            text=request.text,
            source=request.source or "unknown",
            ts=_now_ms(),
        )
        async with self._lock:
            self._messages.append(msg)
        return msg

    async def GetHistory(self, request: pb.GetHistoryRequest, context) -> pb.History:
        limit = request.limit if request.limit > 0 else 50
        async with self._lock:
            recent = list(self._messages)[-limit:]
        return pb.History(messages=recent)

    async def WatchStats(self, request: pb.WatchStatsRequest, context):
        interval = (request.interval_ms or 1000) / 1000.0
        try:
            while True:
                yield pb.Stats(
                    total_users=len(self._users),
                    total_messages=len(self._messages),
                    ts=_now_ms(),
                )
                await asyncio.sleep(interval)
        except asyncio.CancelledError:  # client disconnected
            return


async def serve() -> None:
    server = grpc.aio.server()
    pb_grpc.add_MessageServiceServicer_to_server(MessageService(), server)
    server.add_insecure_port(f"[::]:{GRPC_PORT}")
    await server.start()
    print(f"[grpc] MessageService listening on :{GRPC_PORT}")
    try:
        await server.wait_for_termination()
    except (KeyboardInterrupt, asyncio.CancelledError):
        await server.stop(grace=1.0)


if __name__ == "__main__":
    try:
        asyncio.run(serve())
    except KeyboardInterrupt:
        pass
