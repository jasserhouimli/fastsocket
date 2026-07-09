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
    Proxy object returned when targeting specific clients (e.g. chat.clients.group('general')).
    Provides async send_async(event_name, *args) method.
    """
    def __init__(
        self,
        target_type: str,
        target_ids: Optional[Union[str, Iterable[str]]],
        connection_manager: Any,
        caller_connection: Optional[Connection] = None
    ) -> None:
        self.target_type: str = target_type
        self.target_ids: Optional[Union[str, Iterable[str]]] = target_ids
        self.connection_manager: Any = connection_manager
        self.caller_connection: Optional[Connection] = caller_connection

    async def send_async(self, event_name: str, *args: Any) -> None:
        """
        Send an event to all connections matching this target.
        Sends across local node and across Redis backplane if enabled.
        """
        # Always dispatch locally on the sender node first
        await self._send_local(event_name, *args)

        # If backplane is configured, publish via backplane for remote nodes
        backplane = getattr(self.connection_manager, "backplane", None)
        if backplane and self.target_type not in ("caller", "connection", "connections"):
            exclude_id = self.caller_connection.id if self.target_type == "others" and self.caller_connection else None
            await backplane.publish_event(
                target_type=self.target_type,
                target_ids=self.target_ids,
                event_name=event_name,
                arguments=list(args),
                exclude_connection_id=exclude_id
            )

    async def _send_local(self, event_name: str, *args: Any) -> None:
        """Dispatch event directly to matching local connections."""
        connections = self._resolve_local_connections()
        if not connections:
            return
        
        # O(n) broadcast locally
        tasks = [conn.send_async(event_name, *args) for conn in connections]
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

    def _resolve_local_connections(self) -> Set[Connection]:
        """Resolve target to concrete set of local Connection instances."""
        mgr = self.connection_manager
        if self.target_type == "all":
            return set(mgr.get_all())
        elif self.target_type == "user":
            return mgr.users.get_connections(str(self.target_ids))
        elif self.target_type == "users":
            return mgr.users.get_multi_connections(self.target_ids)
        elif self.target_type == "group":
            return mgr.groups.get_connections(str(self.target_ids))
        elif self.target_type == "groups":
            return mgr.groups.get_multi_connections(self.target_ids)
        elif self.target_type == "connection":
            conn = mgr.get(str(self.target_ids))
            return {conn} if conn else set()
        elif self.target_type == "connections":
            conns = set()
            for cid in self.target_ids:
                c = mgr.get(str(cid))
                if c:
                    conns.add(c)
            return conns
        elif self.target_type == "caller":
            if self.caller_connection:
                return {self.caller_connection}
            return set()
        elif self.target_type == "others":
            all_conns = set(mgr.get_all())
            if self.caller_connection:
                all_conns.discard(self.caller_connection)
            return all_conns
        return set()


class HubClients:
    """
    Exposes targeting methods:
    - .all
    - .user(id), .users(ids)
    - .group(name), .groups(names)
    - .connection(id), .connections(ids)
    - .caller
    - .others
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
