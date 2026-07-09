"""
FastSocket Group Management

Provides O(1) group lookup and async group membership operations.
"""

from typing import Callable, Dict, Iterable, Optional, Set
from fastsocket.connection import Connection


class Group:
    def __init__(self, name: str) -> None:
        self.name: str = name
        self.connections: Set[Connection] = set()

    def __repr__(self) -> str:
        return f"<Group name={self.name!r} connections={len(self.connections)}>"


class GroupManager:
    def __init__(self, connection_lookup: Optional[Callable[[str], Optional[Connection]]] = None) -> None:
        self._groups: Dict[str, Group] = {}
        self._connection_lookup: Optional[Callable[[str], Optional[Connection]]] = connection_lookup

    def set_connection_lookup(self, lookup_fn: Callable[[str], Optional[Connection]]) -> None:
        self._connection_lookup = lookup_fn

    def add(self, connection: Connection, group_name: str) -> None:
        """Add a connection to a group O(1)."""
        if not group_name:
            return
        if group_name not in self._groups:
            self._groups[group_name] = Group(group_name)
        self._groups[group_name].connections.add(connection)
        connection.groups.add(group_name)

    def remove(self, connection: Connection, group_name: str) -> None:
        """Remove a connection from a group O(1)."""
        if not group_name:
            return
        group = self._groups.get(group_name)
        if group:
            group.connections.discard(connection)
            if not group.connections:
                self._groups.pop(group_name, None)
        connection.groups.discard(group_name)

    def remove_connection(self, connection: Connection) -> None:
        """Remove a connection from all groups it currently belongs to."""
        for group_name in list(connection.groups):
            self.remove(connection, group_name)

    async def add_to_group_async(self, connection_id: str, group_name: str) -> bool:
        """
        Add a connection by ID to a group asynchronously (SignalR style API).
        Returns True if connection was found and added, False otherwise.
        """
        if not self._connection_lookup:
            return False
        conn = self._connection_lookup(connection_id)
        if conn:
            self.add(conn, group_name)
            return True
        return False

    async def remove_from_group_async(self, connection_id: str, group_name: str) -> bool:
        """
        Remove a connection by ID from a group asynchronously (SignalR style API).
        Returns True if connection was found and removed, False otherwise.
        """
        if not self._connection_lookup:
            return False
        conn = self._connection_lookup(connection_id)
        if conn:
            self.remove(conn, group_name)
            return True
        return False

    def get_group(self, group_name: str) -> Optional[Group]:
        """O(1) group lookup."""
        return self._groups.get(group_name)

    def get_connections(self, group_name: str) -> Set[Connection]:
        """O(1) lookup of all connections belonging to a group."""
        group = self.get_group(group_name)
        return set(group.connections) if group else set()

    def get_multi_connections(self, group_names: Iterable[str]) -> Set[Connection]:
        """Get all active connections across multiple groups."""
        connections: Set[Connection] = set()
        for gname in group_names:
            group = self._groups.get(gname)
            if group:
                connections.update(group.connections)
        return connections

    def clear(self) -> None:
        """Clear all groups."""
        self._groups.clear()
