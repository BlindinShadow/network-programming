"""Raw TCP socket server (asyncio streams) with a simple newline-delimited
line protocol. Lets lightweight, dependency-free clients (sensors, bots,
`nc`/telnet) participate in the same chat as browser WebSocket users.

Line protocol (one command per line, terminated by \\n):
    NICK <name>          set your display name
    MSG <text...>        send a chat message
    QUIT                 disconnect

Every MSG is persisted via gRPC and published to the shared Hub, so browser
clients see TCP messages live and vice-versa.
"""
from __future__ import annotations

import asyncio

from .grpc_client import BackendClient
from .hub import Hub

TCP_HOST = "0.0.0.0"
TCP_PORT = 9099


class TcpBridge:
    def __init__(self, hub: Hub, backend: BackendClient) -> None:
        self._hub = hub
        self._backend = backend
        self._server: asyncio.AbstractServer | None = None
        self._peers: set[asyncio.StreamWriter] = set()

    async def start(self) -> None:
        self._server = await asyncio.start_server(self._handle_client, TCP_HOST, TCP_PORT)
        print(f"[tcp]  line-protocol server listening on {TCP_HOST}:{TCP_PORT}")
        # Relay hub events to connected TCP peers.
        asyncio.create_task(self._relay_to_peers())

    async def stop(self) -> None:
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()

    async def _relay_to_peers(self) -> None:
        async with self._hub.subscribe() as q:
            while True:
                event = await q.get()
                if event.get("type") != "message":
                    continue
                line = f"[{event['source']}] {event['author']}: {event['text']}\n".encode()
                for w in list(self._peers):
                    try:
                        w.write(line)
                        await w.drain()
                    except (ConnectionError, OSError):
                        self._peers.discard(w)

    async def _handle_client(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        peer = writer.get_extra_info("peername")
        nick = f"tcp:{peer[1]}" if peer else "tcp-client"
        self._peers.add(writer)
        writer.write(b"Welcome to NetHub TCP bridge. Commands: NICK <name> | MSG <text> | QUIT\n")
        await writer.drain()
        try:
            while True:
                raw = await reader.readline()
                if not raw:  # EOF / disconnect
                    break
                line = raw.decode(errors="replace").strip()
                if not line:
                    continue
                cmd, _, arg = line.partition(" ")
                cmd = cmd.upper()

                if cmd == "NICK" and arg.strip():
                    nick = arg.strip()
                    writer.write(f"OK nick set to {nick}\n".encode())
                    await writer.drain()
                elif cmd == "MSG" and arg.strip():
                    stored = await self._backend.store_message(nick, arg.strip(), source="tcp")
                    await self._hub.publish({
                        "type": "message",
                        "id": stored.id,
                        "author": stored.author,
                        "text": stored.text,
                        "source": stored.source,
                        "ts": stored.ts,
                    })
                elif cmd == "QUIT":
                    writer.write(b"Bye\n")
                    await writer.drain()
                    break
                else:
                    writer.write(b"ERR unknown command\n")
                    await writer.drain()
        except (ConnectionError, OSError):
            pass
        finally:
            self._peers.discard(writer)
            writer.close()
            try:
                await writer.wait_closed()
            except (ConnectionError, OSError):
                pass
