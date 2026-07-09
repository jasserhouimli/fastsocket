"""
FastSocket Hub

SignalR-inspired Hub orchestrating WebSocket endpoints, method registration,
targeting API access, and connection lifecycle management.
"""

import asyncio
import uuid
from typing import Any, Callable, Dict, Optional, Union
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastsocket import auth, protocol
from fastsocket.clients import HubClients
from fastsocket.context import Context
from fastsocket.dispatcher import Dispatcher
from fastsocket.groups import GroupManager
from fastsocket.manager import ConnectionManager
from fastsocket.middleware import MiddlewarePipeline
from fastsocket.users import UserManager


class Hub:
    def __init__(
        self,
        path: str,
        auth: Optional[Callable[..., Any]] = None,
        backplane: Optional[Any] = None
    ) -> None:
        self.path: str = path if path.startswith("/") else f"/{path}"
        self.auth: Optional[Callable[..., Any]] = auth
        self.manager: ConnectionManager = ConnectionManager()
        self.dispatcher: Dispatcher = Dispatcher()
        self.middleware_pipeline: MiddlewarePipeline = MiddlewarePipeline()
        self.clients: HubClients = HubClients(self.manager)
        
        if backplane:
            self.set_backplane(backplane)

    @property
    def groups(self) -> GroupManager:
        return self.manager.groups

    @property
    def users(self) -> UserManager:
        return self.manager.users

    def set_backplane(self, backplane: Any) -> None:
        """Attach horizontal scaling backplane to this Hub."""
        self.manager.set_backplane(backplane)

    def method(self, name_or_func: Optional[Union[str, Callable[..., Any]]] = None) -> Any:
        """
        Decorator to register a Hub method.
        Usage:
            @chat.method("SendMessage")
            async def send_message(ctx, room, text): ...
            
            or
            
            @chat.method
            async def SendMessage(ctx, room, text): ...
        """
        def decorator(func: Callable[..., Any]) -> Callable[..., Any]:
            method_name = name_or_func if isinstance(name_or_func, str) else func.__name__
            self.dispatcher.register(method_name, func)
            return func

        if callable(name_or_func):
            return decorator(name_or_func)
        return decorator

    def use(self, middleware_fn: Callable[..., Any]) -> None:
        """Register middleware into the Hub pipeline."""
        self.middleware_pipeline.use(middleware_fn)

    async def _handle_websocket(self, websocket: WebSocket) -> None:
        """Internal WebSocket route handler managing client lifecycle and message dispatching."""
        await websocket.accept()

        # 1. Resolve Authentication
        resolved_user = None
        user_id = None
        if self.auth:
            try:
                resolved_user = await auth.resolve_authentication(websocket, self.auth)
                user_id = auth.extract_user_id(resolved_user)
            except Exception:
                await websocket.close(code=1008, reason="Unauthorized")
                return

        # 2. Connection ID and Reconnect Session Recovery
        connection_id = websocket.query_params.get("connection_id") or str(uuid.uuid4())
        conn = self.manager.connect(websocket, connection_id=connection_id, user_id=user_id)
        if resolved_user is not None:
            setattr(conn, "_auth_user", resolved_user)

        # Reconnect group session recovery if client passes previous groups
        recover_groups = websocket.query_params.get("reconnect_groups")
        if recover_groups:
            group_list = [g.strip() for g in recover_groups.split(",") if g.strip()]
            await self.manager.restore_session(conn, group_list)

        # Send handshake with connection ID right after accepting connection
        await conn.send_json({"type": "handshake", "connection_id": conn.id})

        # 3. Message Loop
        try:
            while True:
                raw_message = await websocket.receive_text()
                try:
                    message = protocol.parse_message(raw_message)
                except ValueError as e:
                    await conn.send_json(protocol.create_error(str(e)))
                    continue

                # Check Heartbeat ping/pong
                is_heartbeat = await self.manager.heartbeat.handle_heartbeat(conn, message)
                if is_heartbeat:
                    continue

                # Handle method invocation
                if message.get("type") == protocol.ProtocolType.INVOKE:
                    ctx = Context(connection=conn, hub=self)
                    asyncio.create_task(self._safe_dispatch(ctx, message))
        except (WebSocketDisconnect, Exception):
            pass
        finally:
            self.manager.disconnect(conn)

    async def _safe_dispatch(self, ctx: Context, message: Dict[str, Any]) -> None:
        """Execute dispatcher within a task to prevent blocking the message loop."""
        try:
            await self.dispatcher.dispatch(ctx, message)
        except Exception:
            pass

    def register(self, app: FastAPI) -> None:
        """Register the Hub WebSocket route with a FastAPI application instance."""
        app.add_api_websocket_route(self.path, self._handle_websocket)

        # Hook backplane start/stop into FastAPI app events if backplane is configured
        if self.manager.backplane:
            @app.on_event("startup")
            async def _start_backplane() -> None:
                if self.manager.backplane:
                    await self.manager.backplane.start()

            @app.on_event("shutdown")
            async def _stop_backplane() -> None:
                if self.manager.backplane:
                    await self.manager.backplane.stop()
