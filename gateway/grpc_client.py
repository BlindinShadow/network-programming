"""Thin async gRPC client the gateway uses to reach the backend MessageService."""
from __future__ import annotations

import grpc

from services.message_service import nethub_pb2 as pb
from services.message_service import nethub_pb2_grpc as pb_grpc

DEFAULT_TARGET = "localhost:50051"


class BackendClient:
    def __init__(self, target: str = DEFAULT_TARGET) -> None:
        self._target = target
        self._channel: grpc.aio.Channel | None = None
        self._stub: pb_grpc.MessageServiceStub | None = None

    async def connect(self) -> None:
        self._channel = grpc.aio.insecure_channel(self._target)
        self._stub = pb_grpc.MessageServiceStub(self._channel)

    async def close(self) -> None:
        if self._channel is not None:
            await self._channel.close()

    async def register_user(self, name: str) -> pb.User:
        return await self._stub.RegisterUser(pb.RegisterUserRequest(name=name))

    async def store_message(self, author: str, text: str, source: str) -> pb.Message:
        return await self._stub.StoreMessage(
            pb.StoreMessageRequest(author=author, text=text, source=source)
        )

    async def get_history(self, limit: int = 50) -> list[pb.Message]:
        history = await self._stub.GetHistory(pb.GetHistoryRequest(limit=limit))
        return list(history.messages)
