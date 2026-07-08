"""Direct gRPC client of the backend MessageService.

Talks to the backend WITHOUT going through the FastAPI gateway, showing that
gRPC is a first-class transport. Registers a user, stores a couple of
messages, reads history back, and tails the WatchStats server-stream.

Usage:
    python -m clients.grpc_client_demo
"""
from __future__ import annotations

import asyncio

import grpc

from services.message_service import nethub_pb2 as pb
from services.message_service import nethub_pb2_grpc as pb_grpc

TARGET = "localhost:50051"


async def main() -> None:
    async with grpc.aio.insecure_channel(TARGET) as channel:
        stub = pb_grpc.MessageServiceStub(channel)

        user = await stub.RegisterUser(pb.RegisterUserRequest(name="grpc-demo"))
        print(f"registered user id={user.id} name={user.name}")

        for text in ("hello over gRPC", "protobuf is compact"):
            msg = await stub.StoreMessage(
                pb.StoreMessageRequest(author=user.name, text=text, source="grpc")
            )
            print(f"stored id={msg.id[:8]} ts={msg.ts}")

        history = await stub.GetHistory(pb.GetHistoryRequest(limit=5))
        print(f"\nlast {len(history.messages)} messages:")
        for m in history.messages:
            print(f"  [{m.source}] {m.author}: {m.text}")

        print("\nstreaming stats (3 ticks)…")
        count = 0
        async for stats in stub.WatchStats(pb.WatchStatsRequest(interval_ms=500)):
            print(f"  users={stats.total_users} messages={stats.total_messages}")
            count += 1
            if count >= 3:
                break


if __name__ == "__main__":
    asyncio.run(main())
