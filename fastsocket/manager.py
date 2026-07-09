"""
FastSocket Connection Manager

Responsible for active connections O(1), coordination with users and groups,
and managing disconnect/reconnect state without business logic.
"""

from typing import Any, Dict, Iterable, List, Optional
from fastapi import WebSocket
from fastsocket.connection import Connection
from fastsocket.groups import GroupManager
from fastsocket.users import UserManager
from fastsocket.heartbeat import HeartbeatManager


class ConnectionManager:
    def __init__(
        self,
        users: Optional[UserManager] = None,
        groups: Optional[GroupManager] = None,
        heartbeat: Optional[HeartbeatManager] = None
    ) -> None:
        self._connections: Dict[str, Connection] = {}
        self.users: UserManager = users or UserManager()
        self.groups: GroupManager = groups or GroupManager(self.get)
        if not self.groups._connection_lookup:
            self.groups.set_connection_lookup(self.get)
        self.heartbeat: HeartbeatManager = heartbeat or HeartbeatManager()
        self.backplane: Optional[Any] = None

    def set_backplane(self, backplane: Any) -> None:
        """Attach scaling backplane (e.g. RedisBackplane)."""
        self.backplane = backplane
        if backplane and hasattr(backplane, "set_manager"):
            backplane.set_manager(self)

    def connect(
        self,
        websocket: WebSocket,
        connection_id: str,
        user_id: Optional[str] = None
    ) -> Connection:
        """
        Register a new active connection O(1).
        Tracks in UserManager if user_id is provided.
        """
        conn = Connection(id=connection_id, websocket=websocket, user_id=user_id)
        self._connections[connection_id] = conn
        if user_id:
            self.users.add_connection(conn)
        return conn

    def disconnect(self, connection: Connection) -> None:
        """
        Remove a connection from active connections, groups, and users O(1).
        """
        self._connections.pop(connection.id, None)
        self.users.remove_connection(connection)
        self.groups.remove_connection(connection)

    def disconnect_by_id(self, connection_id: str) -> Optional[Connection]:
        """Disconnect and cleanup connection by ID."""
        conn = self._connections.get(connection_id)
        if conn:
            self.disconnect(conn)
        return conn

    def get(self, connection_id: str) -> Optional[Connection]:
        """O(1) connection lookup."""
        return self._connections.get(connection_id)

    def get_all(self) -> List[Connection]:
        """Return all active connections."""
        return list(self._connections.values())

    async def restore_session(self, connection: Connection, previous_groups: Iterable[str]) -> None:
        """
        Restore group membership when a client reconnects (reconnect groups feature).
        """
        for group_name in previous_groups:
            self.groups.add(connection, group_name)
