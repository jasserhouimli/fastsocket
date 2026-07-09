"""
FastSocket Authentication

Resolves auth=... callback passed to Hub initialization during WebSocket connection handshake.
Extracts query parameters (`?token=...`), bearer tokens (`Authorization: Bearer ...`), or cookies.
Attaches resolved user identification to `connection.user_id` and `ctx.user`.
"""

import asyncio
import inspect
from typing import Any, Callable, Optional
from fastapi import WebSocket
from fastsocket.dependency import resolve_dependency


async def resolve_authentication(
    websocket: WebSocket,
    auth_callable: Callable[..., Any]
) -> Any:
    """
    Execute the auth callback during the WebSocket connection handshake.
    Inspects callback signature to inject websocket, token, headers, or cookies.
    """
    sig = inspect.signature(auth_callable)
    bound_args = {}

    # Extract common authentication inputs from WebSocket
    token = websocket.query_params.get("token")
    auth_header = websocket.headers.get("authorization", "")
    if not token and auth_header.lower().startswith("bearer "):
        token = auth_header[7:].strip()

    for name, param in sig.parameters.items():
        if name in ("websocket", "ws") or (hasattr(param.annotation, "__name__") and param.annotation.__name__ == "WebSocket"):
            bound_args[name] = websocket
        elif name == "token":
            bound_args[name] = token
        elif name == "headers":
            bound_args[name] = websocket.headers
        elif name == "cookies":
            bound_args[name] = websocket.cookies
        elif name == "query_params":
            bound_args[name] = websocket.query_params
        elif param.default != inspect.Parameter.empty:
            bound_args[name] = param.default

    if inspect.iscoroutinefunction(auth_callable):
        user = await auth_callable(**bound_args)
    else:
        user = auth_callable(**bound_args)

    return user


def extract_user_id(user_obj: Any) -> Optional[str]:
    """
    Extract string user ID from a resolved user object or string/integer ID.
    """
    if user_obj is None:
        return None
    if isinstance(user_obj, (str, int)):
        return str(user_obj)
    if hasattr(user_obj, "id"):
        return str(user_obj.id)
    if isinstance(user_obj, dict) and "id" in user_obj:
        return str(user_obj["id"])
    return str(user_obj)
