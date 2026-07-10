"""
FastSocket Heartbeat

Handles keep-alive ping messages. Aligned with SignalR's Ping (type 6) which is
one-way — no pong response. The server sends pings to keep the connection alive;
the client sends pings to signal liveness.
"""

from typing import Any, Dict
from fastsocket.connection import Connection
from fastsocket import protocol


class HeartbeatManager:
    async def handle_heartbeat(self, connection: Connection, message: Dict[str, Any]) -> bool:
        """
        Check if a message is a Ping (type 6). Updates last_seen on every message.
        Returns True if the message was a ping and was handled, False otherwise.
        """
        connection.touch()
        msg_type = message.get("type")
        if msg_type == protocol.MessageType.PING:
            return True
        return False
