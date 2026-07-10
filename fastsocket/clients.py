"""
FastSocket Clients API

Provides SignalR-like targeting (.all, .group, .user, .caller, .others) for sending events.
Supports local broadcasting O(n) and distributed Redis broadcasting when backplane is enabled.
"""

import asyncio
from typing import Any, Iterable, List, Optional, Set, Union
from fastsocket.connection import Connection


class TargetProxy:
    """
    Proxy object returned when targeting specific clients (e.g. hub.clients.group('general')).
    Provides async send(target, *args) method.
    """
    def __init__(
        self,
        target_type: str,
        target_ids: Optional[Union[str, Iterable[str]]],
        connection_manager: Any,
        caller_connection: Optional[Connection] = None,
        exclude_ids: Optional[List[str]] = None
    ) -> None:
        self.target_type: str = target_type
        self.target_ids: Optional[Union[str, Iterable[str]]] = target_ids
        self.connection_manager: Any = connection_manager
        self.caller_connection: Optional[Connection] = caller_connection
        self.exclude_ids: Optional[List[str]] = exclude_ids

    async def send(self, target: str, *args: Any) -> None:
        """
        Send an Invocation to all connections matching this target.
        Broadcasts locally and across Redis backplane if enabled.
        """
        # Always dispatch locally on the sender node first
        await self._send_local(target, *args)

        # If backplane is configured, publish via backplane for remote nodes
        backplane = getattr(self.connection_manager, "backplane", None)
        if backplane and self.target_type not in ("caller", "connection", "connections"):
            exclude_id = None
            if self.target_type == "others" and self.caller_connection:
                exclude_id = self.caller_connection.id
            elif self.target_type == "others_in_group" and self.caller_connection:
                exclude_id = self.caller_connection.id
            await backplane.publish_event(
                target_type=self.target_type,
                target_ids=self.target_ids,
                target=target,
                arguments=list(args),
                exclude_connection_id=exclude_id,
                exclude_ids=self.exclude_ids
            )

    async def _send_local(self, target: str, *args: Any) -> None:
        """Dispatch event directly to matching local connections."""
        connections = self._resolve_local_connections()
        if not connections:
            return
        
        # O(n) broadcast locally
        tasks = [conn.send(target, *args) for conn in connections]
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

    def _resolve_local_connections(self) -> Set[Connection]:
        """Resolve target to concrete set of local Connection instances."""
        mgr = self.connection_manager
        connections: Set[Connection] = set()

        if self.target_type == "all":
            connections = set(mgr.get_all())
        elif self.target_type == "user":
            connections = mgr.users.get_connections(str(self.target_ids))
        elif self.target_type == "users":
            connections = mgr.users.get_multi_connections(self.target_ids)
        elif self.target_type == "group":
            connections = mgr.groups.get_connections(str(self.target_ids))
        elif self.target_type == "groups":
            connections = mgr.groups.get_multi_connections(self.target_ids)
        elif self.target_type == "connection":
            conn = mgr.get(str(self.target_ids))
            if conn:
                connections = {conn}
        elif self.target_type == "connections":
            for cid in self.target_ids:
                c = mgr.get(str(cid))
                if c:
                    connections.add(c)
        elif self.target_type == "caller":
            if self.caller_connection:
                connections = {self.caller_connection}
        elif self.target_type == "others":
            connections = set(mgr.get_all())
            if self.caller_connection:
                connections.discard(self.caller_connection)
        elif self.target_type == "others_in_group":
            connections = mgr.groups.get_connections(str(self.target_ids))
            if self.caller_connection:
                connections.discard(self.caller_connection)

        # Apply exclude_ids filter (for all_except, group_except)
        if self.exclude_ids:
            exclude_set = set(self.exclude_ids)
            connections = {c for c in connections if c.id not in exclude_set}

        return connections


class HubClients:
    """
    SignalR-style targeting API:
    - .all                      — all connected clients
    - .caller                   — the invoking connection
    - .others                   — all except the caller
    - .user(id)                 — all connections for a user
    - .users(ids)               — all connections for multiple users
    - .group(name)              — all connections in a group
    - .groups(names)            — all connections in multiple groups
    - .others_in_group(name)    — all in group except the caller
    - .group_except(name, ids)  — all in group except specified connections
    - .connection(id)           — a specific connection
    - .connections(ids)         — multiple specific connections
    - .all_except(ids)          — all connections except specified ones
    """
    def __init__(self, connection_manager: Any, caller_connection: Optional[Connection] = None) -> None:
        self.connection_manager: Any = connection_manager
        self.caller_connection: Optional[Connection] = caller_connection

    def bind(self, caller_connection: Connection) -> "HubClients":
        """Return a new HubClients bound to a specific caller (e.g. inside ctx)."""
        return HubClients(self.connection_manager, caller_connection)

    @property
    def all(self) -> TargetProxy:
        return TargetProxy("all", None, self.connection_manager, self.caller_connection)

    def user(self, user_id: Any) -> TargetProxy:
        return TargetProxy("user", str(user_id), self.connection_manager, self.caller_connection)

    def users(self, user_ids: Iterable[Any]) -> TargetProxy:
        return TargetProxy("users", [str(u) for u in user_ids], self.connection_manager, self.caller_connection)

    def group(self, group_name: str) -> TargetProxy:
        return TargetProxy("group", str(group_name), self.connection_manager, self.caller_connection)

    def groups(self, group_names: Iterable[str]) -> TargetProxy:
        return TargetProxy("groups", list(group_names), self.connection_manager, self.caller_connection)

    def others_in_group(self, group_name: str) -> TargetProxy:
        """All connections in a group except the caller."""
        return TargetProxy("others_in_group", str(group_name), self.connection_manager, self.caller_connection)

    def group_except(self, group_name: str, excluded_connection_ids: Iterable[str]) -> TargetProxy:
        """All connections in a group except the specified connection IDs."""
        return TargetProxy(
            "group", str(group_name), self.connection_manager,
            self.caller_connection, exclude_ids=list(excluded_connection_ids)
        )

    def all_except(self, excluded_connection_ids: Iterable[str]) -> TargetProxy:
        """All connections except the specified connection IDs."""
        return TargetProxy(
            "all", None, self.connection_manager,
            self.caller_connection, exclude_ids=list(excluded_connection_ids)
        )

    def connection(self, connection_id: str) -> TargetProxy:
        return TargetProxy("connection", str(connection_id), self.connection_manager, self.caller_connection)

    def connections(self, connection_ids: Iterable[str]) -> TargetProxy:
        return TargetProxy("connections", list(connection_ids), self.connection_manager, self.caller_connection)

    @property
    def caller(self) -> TargetProxy:
        return TargetProxy("caller", None, self.connection_manager, self.caller_connection)

    @property
    def others(self) -> TargetProxy:
        return TargetProxy("others", None, self.connection_manager, self.caller_connection)
