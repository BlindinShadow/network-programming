# 🛰️ NetHub — a multi-protocol real-time message hub

One integrated Python application that wires together **five networking styles**
around a single shared chat/message stream. A message sent over *any* transport
is persisted once and fanned out live to *all* the others.

| Transport | Where | Role |
|-----------|-------|------|
| **gRPC** (protobuf, streaming) | `services/message_service/` | Standalone backend that owns users + message history |
| **FastAPI / REST** | `gateway/main.py` | HTTP API + serves the web UI; a gRPC *client* of the backend |
| **WebSocket** | `gateway/main.py` (`/ws`) | Real-time push to browser chat clients |
| **Raw TCP socket** | `gateway/tcp_server.py` | asyncio line-protocol server for dependency-free bots/sensors |
| **JSON-RPC 2.0** | `gateway/jsonrpc.py` (`/rpc`) | Admin control API (stats, broadcast, history) |

The **glue** is an in-process pub/sub `Hub` (`gateway/hub.py`) that unifies the
live transports, plus the gRPC channel that connects the gateway to the backend.

```
 browser ──WebSocket──┐
 curl ────REST────────┤        ┌──────────────┐   gRPC    ┌────────────────────┐
 nc/bot ──raw TCP─────┼──────▶ │ FastAPI      │◀────────▶ │ gRPC MessageService │
 admin ───JSON-RPC────┘        │ gateway+Hub  │  (proto)  │ (users + history)   │
                               └──────────────┘           └────────────────────┘
```

## Quick start

> Verified on Linux (WSL2, Python 3.14): `pip install -r requirements.txt` then
> `python -m tests.test_smoke` boots the real backend + gateway and exercises
> every transport end-to-end — no code changes needed versus Windows.

```bash
pip install -r requirements.txt

# 1) generate gRPC stubs (already committed, but to regenerate):
python -m grpc_tools.protoc -I protos \
    --python_out=services/message_service \
    --grpc_python_out=services/message_service protos/nethub.proto

# 2) run the whole thing (gRPC backend + gateway + TCP server):
python run.py
```

Then open **http://127.0.0.1:8000** in a browser and start chatting.

### Try each protocol against the running app

```bash
# raw TCP socket client (stdlib only) — type messages, see them in the browser
python -m clients.tcp_client alice
#   ...or with no client at all:  nc 127.0.0.1 9099   then type: MSG hello

# WebSocket client
python -m clients.ws_client bob

# direct gRPC client (bypasses the gateway; hits the backend directly)
python -m clients.grpc_client_demo

# JSON-RPC admin client (single call, batch, notification)
python -m clients.jsonrpc_client

# REST with curl
curl -X POST http://127.0.0.1:8000/api/messages \
     -H 'content-type: application/json' \
     -d '{"author":"curl","text":"hello via REST"}'
curl http://127.0.0.1:8000/api/history
```

Messages from `tcp_client`, `ws_client`, curl, and JSON-RPC `broadcast` all show
up live in the browser and in each other's terminals — that's the integration.

## Protocol reference

### REST (HTTP)
- `GET  /healthz` → `{status, subscribers}`
- `GET  /api/history?limit=50`
- `POST /api/messages` body `{author, text}`

### WebSocket — `/ws?nick=<name>`
Sends recent history on connect, then streams every new message as JSON.
Send `{"author": "...", "text": "..."}` to post.

### Raw TCP — port `9099`, newline-delimited
```
NICK <name>       set display name
MSG <text...>     post a message
QUIT              disconnect
```

### JSON-RPC 2.0 — `POST /rpc`
Methods: `stats`, `broadcast(text, author="system")`, `history(limit=10)`.
Supports single calls, batch arrays, and notifications (omit `id`).

### gRPC — port `50051`
See `protos/nethub.proto`. `MessageService`: `RegisterUser`, `StoreMessage`,
`GetHistory`, and `WatchStats` (server-streaming).

## Test

```bash
python -m tests.test_smoke
```
Boots the real backend + gateway in-process and exercises all five transports,
asserting that REST/WS/TCP messages all land in the one shared store.

## Layout

```
protos/nethub.proto              gRPC/protobuf contract
services/message_service/        gRPC backend (server + generated stubs)
gateway/
  main.py                        FastAPI: REST + WebSocket + JSON-RPC + gRPC client
  hub.py                         in-process pub/sub fan-out
  grpc_client.py                 async gRPC client wrapper
  jsonrpc.py                     dependency-free JSON-RPC 2.0 dispatcher
  tcp_server.py                  raw asyncio TCP line-protocol server
  static/index.html              browser chat UI
clients/                         one example client per protocol
tests/test_smoke.py             end-to-end integration test
run.py                           one-command launcher
```

## Notes
- Storage is in-memory (backend keeps the last 500 messages) to stay
  self-contained — swap `MessageService` for a DB-backed impl for persistence.
- Ports: HTTP `8000`, TCP `9099`, gRPC `50051`.
- Tested on Python 3.14 (works on 3.10+).
