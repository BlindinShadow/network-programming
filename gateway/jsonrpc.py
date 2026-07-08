"""A minimal, spec-compliant JSON-RPC 2.0 dispatcher (no extra dependencies).

Supports single calls, batch calls, and notifications (requests with no "id").
Used by the gateway to expose an admin/control API at POST /rpc.
"""
from __future__ import annotations

import inspect
from typing import Any, Awaitable, Callable

# JSON-RPC 2.0 standard error codes
PARSE_ERROR = -32700
INVALID_REQUEST = -32600
METHOD_NOT_FOUND = -32601
INVALID_PARAMS = -32602
INTERNAL_ERROR = -32603

Handler = Callable[..., Awaitable[Any]]


class RpcError(Exception):
    def __init__(self, code: int, message: str, data: Any = None) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.data = data


class JsonRpcDispatcher:
    def __init__(self) -> None:
        self._methods: dict[str, Handler] = {}

    def method(self, name: str | None = None):
        def decorator(fn: Handler) -> Handler:
            self._methods[name or fn.__name__] = fn
            return fn
        return decorator

    async def _invoke(self, req: Any) -> dict | None:
        if not isinstance(req, dict):
            return _error(None, INVALID_REQUEST, "Request must be an object")

        rpc_id = req.get("id")
        is_notification = "id" not in req

        if req.get("jsonrpc") != "2.0" or not isinstance(req.get("method"), str):
            return None if is_notification else _error(rpc_id, INVALID_REQUEST, "Invalid Request")

        handler = self._methods.get(req["method"])
        if handler is None:
            return None if is_notification else _error(rpc_id, METHOD_NOT_FOUND, "Method not found")

        params = req.get("params", {})
        try:
            if isinstance(params, list):
                result = await handler(*params)
            elif isinstance(params, dict):
                result = await handler(**params)
            else:
                raise RpcError(INVALID_PARAMS, "params must be array or object")
        except RpcError as e:
            return None if is_notification else _error(rpc_id, e.code, e.message, e.data)
        except TypeError as e:
            return None if is_notification else _error(rpc_id, INVALID_PARAMS, str(e))
        except Exception as e:  # noqa: BLE001 - surface as JSON-RPC internal error
            return None if is_notification else _error(rpc_id, INTERNAL_ERROR, str(e))

        return None if is_notification else {"jsonrpc": "2.0", "id": rpc_id, "result": result}

    async def handle(self, payload: Any) -> Any:
        """Handle a parsed JSON payload (dict for single, list for batch)."""
        if isinstance(payload, list):
            if not payload:
                return _error(None, INVALID_REQUEST, "Empty batch")
            responses = [r for r in [await self._invoke(item) for item in payload] if r is not None]
            return responses or None  # all-notification batch -> no response body
        return await self._invoke(payload)


def _error(rpc_id: Any, code: int, message: str, data: Any = None) -> dict:
    err: dict[str, Any] = {"code": code, "message": message}
    if data is not None:
        err["data"] = data
    return {"jsonrpc": "2.0", "id": rpc_id, "error": err}
