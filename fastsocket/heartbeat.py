"""
FastSocket Heartbeat Management

Handles automatic ping/pong heartbeats and disconnection of timed-out clients.
"""

import asyncio
import time
from typing import Any, Dict, Iterable, List
from fastsocket.connection import Connection
from fastsocket import protocol


class HeartbeatManager:
    def __init__(self, ping_interval: float = 15.0, ping_timeout: float = 30.0) -> None:
        self.ping_interval: float = ping_interval
        self.ping_timeout: float = ping_timeout
        self._running_task: Any = None

    async def handle_heartbeat(self, connection: Connection, message: Dict[str, Any]) -> bool:
        """
        Check if message is a ping or pong. Update last_seen timestamp.
        Returns True if message was heartbeat and handled, False otherwise.
        """
        connection.touch()
        msg_type = message.get("type")
        if msg_type == protocol.ProtocolType.PING:
            await connection.send_json(protocol.create_pong())
            return True
        elif msg_type == protocol.ProtocolType.PONG:
            return True
        return False

    async def check_connection(self, connection: Connection) -> bool:
        """
        Check connection health.
        If last_seen exceeded timeout, close connection and return False (dead).
        If last_seen exceeded interval, send ping.
        Returns True if connection is alive.
        """
        now = time.time()
        elapsed = now - connection.last_seen
        if elapsed > self.ping_timeout:
            await connection.close(code=1001, reason="Heartbeat timeout")
            return False
        if elapsed > self.ping_interval:
            await connection.send_json(protocol.create_ping())
        return True

    async def check_all(self, connections: Iterable[Connection]) -> List[Connection]:
        """Check all active connections and return list of timed out connections."""
        timed_out: List[Connection] = []
        for conn in list(connections):
            alive = await self.check_connection(conn)
            if not alive:
                timed_out.append(conn)
        return timed_out
