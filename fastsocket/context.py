"""
FastSocket Context

Provides execution context (ctx) for every Hub method invocation.
Allows access to connection, user, claims, items, services, group management, and targeting.
"""

from typing import Any, Dict, List, Optional
from fastsocket.connection import Connection


class AbortInvocation(Exception):
    """Exception raised when ctx.abort() is called inside a Hub method."""
    def __init__(self, reason: str = "") -> None:
        super().__init__(reason)
        self.reason = reason


class Context:
    def __init__(
        self,
        connection: Connection,
        hub: Any,
        items: Optional[Dict[str, Any]] = None,
        services: Optional[Dict[str, Any]] = None
    ) -> None:
        self.connection: Connection = connection
        self.hub: Any = hub
        self.items: Dict[str, Any] = items if items is not None else getattr(connection, "items", {})
        self.services: Dict[str, Any] = services if services is not None else {}

    @property
    def connection_id(self) -> str:
        """Shortcut for the connection's unique identifier."""
        return self.connection.id

    @property
    def user_id(self) -> Optional[str]:
        """Shortcut for the connection's user_id (from JWT 'sub' or custom auth)."""
        return self.connection.user_id

    @property
    def claims(self) -> Dict[str, Any]:
        """Return decoded JWT claims dict, or empty dict if no JWT auth."""
        return getattr(self.connection, "claims", {})

    @property
    def user(self) -> Any:
        """Return User object if user_id is set on the connection."""
        if not self.connection.user_id:
            return None
        return self.hub.manager.users.get_user(self.connection.user_id)

    @property
    def clients(self) -> Any:
        """Return HubClients bound to the current caller connection."""
        return self.hub.clients.bind(self.connection)

    def abort(self, reason: str = "") -> None:
        """Abort the current method invocation and optionally close the connection."""
        raise AbortInvocation(reason)

    async def join(self, group_name: str) -> None:
        """Add the current connection to a group O(1)."""
        self.hub.manager.groups.add(self.connection, group_name)

    async def leave(self, group_name: str) -> None:
        """Remove the current connection from a group O(1)."""
        self.hub.manager.groups.remove(self.connection, group_name)

    async def send(self, target: str, *args: Any) -> bool:
        """Send an Invocation message directly to the caller connection."""
        return await self.connection.send(target, *args)

    async def call(self, method_name: str, *args: Any) -> Any:
        """Invoke another Hub method internally from within a handler."""
        return await self.hub.dispatcher.invoke_method(self, method_name, list(args))
