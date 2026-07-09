"""
FastSocket User Management

Provides O(1) user lookup and tracks multiple active connections (browser tabs/devices) per user.
"""

from typing import Dict, Iterable, Optional, Set
from fastsocket.connection import Connection


class User:
    def __init__(self, id: str) -> None:
        self.id: str = str(id)
        self.connections: Set[Connection] = set()

    def __repr__(self) -> str:
        return f"<User id={self.id!r} connections={len(self.connections)}>"


class UserManager:
    def __init__(self) -> None:
        self._users: Dict[str, User] = {}

    def add_connection(self, connection: Connection) -> None:
        """Add a connection to the user's active connections set O(1)."""
        if not connection.user_id:
            return
        user_id = str(connection.user_id)
        if user_id not in self._users:
            self._users[user_id] = User(user_id)
        self._users[user_id].connections.add(connection)

    def remove_connection(self, connection: Connection) -> None:
        """Remove a connection from the user's active connections set O(1)."""
        if not connection.user_id:
            return
        user_id = str(connection.user_id)
        user = self._users.get(user_id)
        if user:
            user.connections.discard(connection)
            if not user.connections:
                self._users.pop(user_id, None)

    def get_user(self, user_id: str) -> Optional[User]:
        """O(1) user lookup."""
        return self._users.get(str(user_id))

    def get_connections(self, user_id: str) -> Set[Connection]:
        """O(1) lookup of all connections belonging to a user."""
        user = self.get_user(user_id)
        return set(user.connections) if user else set()

    def get_multi_connections(self, user_ids: Iterable[str]) -> Set[Connection]:
        """Get all active connections for multiple users."""
        connections: Set[Connection] = set()
        for uid in user_ids:
            user = self._users.get(str(uid))
            if user:
                connections.update(user.connections)
        return connections

    def clear(self) -> None:
        """Clear all users."""
        self._users.clear()
