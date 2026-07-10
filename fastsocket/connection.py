"""
FastSocket Connection

Represents an active WebSocket connection with associated state (user_id, groups, claims, timestamps).
"""

import time
from typing import Any, Dict, List, Optional, Set

from fastapi import WebSocket

from fastsocket import protocol, serializer


class Connection:
    def __init__(
        self, id: str, websocket: WebSocket, user_id: Optional[str] = None
    ) -> None:
        self.id: str = id
        self.user_id: Optional[str] = user_id
        self.websocket: WebSocket = websocket
        self.groups: Set[str] = set()
        self.items: Dict[str, Any] = {}
        self.claims: Dict[str, Any] = {}
        self.connected_at: float = time.time()
        self.last_seen: float = self.connected_at
        self._closed: bool = False

    def touch(self) -> None:
        """Update the last_seen timestamp when any message is received from client."""
        self.last_seen = time.time()

    async def send_json(self, data: Any) -> bool:
        """
        Serialize data and send as a WebSocket text frame.
        Returns True if successful, False if connection is closed or fails.
        """
        if self._closed:
            return False
        try:
            payload = serializer.dumps(data)
            await self.websocket.send_text(payload)
            return True
        except Exception:
            self._closed = True
            return False

    async def send(self, target: str, *args: Any) -> bool:
        """
        Send an Invocation message to this connection (server-to-client push).
        Uses SignalR Invocation (type 1) with the given target and arguments.
        """
        arguments = list(args) if args else []
        payload = protocol.create_invocation(target, arguments)
        return await self.send_json(payload)

    async def close(self, code: int = 1000, reason: str = "") -> None:
        """Gracefully close the underlying WebSocket connection."""
        if not self._closed:
            self._closed = True
            try:
                await self.websocket.close(code=code, reason=reason)
            except Exception:
                pass

    def __hash__(self) -> int:
        return hash(self.id)

    def __eq__(self, other: Any) -> bool:
        if isinstance(other, Connection):
            return self.id == other.id
        return False

    def __repr__(self) -> str:
        return f"<Connection id={self.id!r} user_id={self.user_id!r} groups={self.groups!r}>"
