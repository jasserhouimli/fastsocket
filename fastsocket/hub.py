"""
FastSocket Hub

SignalR-inspired Hub orchestrating WebSocket endpoints, method registration,
targeting API access, connection lifecycle management, and authentication.
"""

import asyncio
import inspect
import logging
import uuid
from contextlib import asynccontextmanager
from typing import Any, Callable, Dict, Optional, Union
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import JSONResponse
from starlette.routing import Route
from fastsocket import auth, protocol
from fastsocket.clients import HubClients
from fastsocket.context import Context
from fastsocket.dispatcher import Dispatcher
from fastsocket.groups import GroupManager
from fastsocket.manager import ConnectionManager
from fastsocket.middleware import MiddlewarePipeline
from fastsocket.users import UserManager

logger = logging.getLogger("fastsocket.hub")


class Hub:
    def __init__(
        self,
        path: str,
        auth: Optional[Any] = None,
        backplane: Optional[Any] = None
    ) -> None:
        self.path: str = path if path.startswith("/") else f"/{path}"
        self.auth: Optional[Any] = auth
        self.manager: ConnectionManager = ConnectionManager()
        self.dispatcher: Dispatcher = Dispatcher()
        self.middleware_pipeline: MiddlewarePipeline = MiddlewarePipeline()
        self.clients: HubClients = HubClients(self.manager)
        self._on_connected: Optional[Callable[..., Any]] = None
        self._on_disconnected: Optional[Callable[..., Any]] = None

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

    # --- Method Registration ---

    def method(self, name_or_func: Optional[Union[str, Callable[..., Any]]] = None) -> Any:
        """
        Decorator to register a Hub method.
        Usage:
            @hub.method("SendMessage")
            async def send_message(ctx, room, text): ...

            or

            @hub.method
            async def SendMessage(ctx, room, text): ...
        """
        def decorator(func: Callable[..., Any]) -> Callable[..., Any]:
            method_name = name_or_func if isinstance(name_or_func, str) else func.__name__
            self.dispatcher.register(method_name, func)
            return func

        if callable(name_or_func):
            return decorator(name_or_func)
        return decorator

    # --- Lifecycle Hooks ---

    def on_connected(self, func: Callable[..., Any]) -> Callable[..., Any]:
        """
        Decorator to register a handler called when a client connects (after handshake).

        Usage:
            @hub.on_connected
            async def connected(ctx: Context):
                await ctx.clients.all.send("UserJoined", ctx.user_id)
        """
        self._on_connected = func
        return func

    def on_disconnected(self, func: Callable[..., Any]) -> Callable[..., Any]:
        """
        Decorator to register a handler called when a client disconnects.

        Usage:
            @hub.on_disconnected
            async def disconnected(ctx: Context):
                await ctx.clients.all.send("UserLeft", ctx.user_id)
        """
        self._on_disconnected = func
        return func

    # --- Middleware ---

    def use(self, middleware_fn: Callable[..., Any]) -> None:
        """Register middleware into the Hub pipeline."""
        self.middleware_pipeline.use(middleware_fn)

    # --- WebSocket Handler ---

    async def _handle_websocket(self, websocket: WebSocket) -> None:
        """Internal WebSocket route handler managing client lifecycle and message dispatching."""
        await websocket.accept()

        # 1. Resolve Authentication
        user_id = None
        claims: Dict[str, Any] = {}
        if self.auth:
            try:
                auth_result = await auth.resolve_authentication(websocket, self.auth)
                user_id = auth_result.get("user_id")
                claims = auth_result.get("claims", {})
            except Exception as e:
                logger.debug(f"Authentication failed: {e}")
                # Send Close message before disconnecting
                try:
                    await websocket.send_text(
                        __import__("fastsocket.serializer", fromlist=["dumps"]).dumps(
                            protocol.create_close(error=str(e))
                        )
                    )
                except Exception:
                    pass
                await websocket.close(code=1008, reason="Unauthorized")
                return

        # 2. Connection ID
        connection_id = str(uuid.uuid4())
        conn = self.manager.connect(websocket, connection_id=connection_id, user_id=user_id)
        conn.claims = claims

        # 3. Reconnect group session recovery if client passes previous groups
        recover_groups = websocket.query_params.get("reconnect_groups")
        if recover_groups:
            group_list = [g.strip() for g in recover_groups.split(",") if g.strip()]
            await self.manager.restore_session(conn, group_list)

        # 4. Wait for SignalR handshake: client sends {"protocol":"json","version":1}
        try:
            raw_handshake = await websocket.receive_text()
            handshake_msg = __import__("fastsocket.serializer", fromlist=["loads"]).loads(raw_handshake)

            if not isinstance(handshake_msg, dict):
                await conn.send_json({"error": "Invalid handshake format"})
                await conn.close(code=1002, reason="Invalid handshake")
                self.manager.disconnect(conn)
                return

            req_protocol = handshake_msg.get("protocol", "").lower()
            if req_protocol != "json":
                await conn.send_json({"error": f"Requested protocol '{req_protocol}' is not available."})
                await conn.close(code=1002, reason="Unsupported protocol")
                self.manager.disconnect(conn)
                return

            # Send handshake response: {} means success
            await conn.send_json({})

        except (WebSocketDisconnect, Exception) as e:
            logger.debug(f"Handshake failed for connection {connection_id}: {e}")
            self.manager.disconnect(conn)
            return

        # 5. Fire on_connected lifecycle hook
        ctx = Context(connection=conn, hub=self)
        if self._on_connected:
            try:
                if inspect.iscoroutinefunction(self._on_connected):
                    await self._on_connected(ctx)
                else:
                    self._on_connected(ctx)
            except Exception as e:
                logger.exception(f"Error in on_connected handler: {e}")

        # 6. Message Loop
        try:
            while True:
                raw_message = await websocket.receive_text()
                try:
                    message = protocol.parse_message(raw_message)
                except ValueError as e:
                    await conn.send_json(protocol.create_completion("0", error=str(e)))
                    continue

                # Check Heartbeat ping
                is_heartbeat = await self.manager.heartbeat.handle_heartbeat(conn, message)
                if is_heartbeat:
                    continue

                # Handle method invocation
                if message.get("type") == protocol.MessageType.INVOCATION:
                    dispatch_ctx = Context(connection=conn, hub=self)
                    asyncio.create_task(self._safe_dispatch(dispatch_ctx, message))
        except WebSocketDisconnect:
            pass
        except Exception as e:
            logger.warning(f"Connection {connection_id} error: {e}")
        finally:
            # 7. Fire on_disconnected lifecycle hook
            disconnect_ctx = Context(connection=conn, hub=self)
            if self._on_disconnected:
                try:
                    if inspect.iscoroutinefunction(self._on_disconnected):
                        await self._on_disconnected(disconnect_ctx)
                    else:
                        self._on_disconnected(disconnect_ctx)
                except Exception as e:
                    logger.exception(f"Error in on_disconnected handler: {e}")

            self.manager.disconnect(conn)

    async def _safe_dispatch(self, ctx: Context, message: Dict[str, Any]) -> None:
        """Execute dispatcher within a task to prevent blocking the message loop."""
        try:
            await self.dispatcher.dispatch(ctx, message)
        except Exception as e:
            logger.exception(f"Unhandled error in dispatch: {e}")

    # --- Negotiate Endpoint ---

    async def _negotiate(self, websocket: Any = None) -> JSONResponse:
        """POST negotiate endpoint returning connection info."""
        connection_id = str(uuid.uuid4())
        return JSONResponse({
            "connectionId": connection_id,
            "negotiateVersion": 0,
            "availableTransports": [
                {"transport": "WebSockets", "transferFormats": ["Text"]}
            ]
        })

    # --- App Registration ---

    def register(self, app: FastAPI) -> None:
        """Register the Hub WebSocket route and negotiate endpoint with a FastAPI application."""
        app.add_api_websocket_route(self.path, self._handle_websocket)

        # Add negotiate HTTP endpoint
        negotiate_path = self.path.rstrip("/") + "/negotiate"
        app.routes.append(
            Route(negotiate_path, self._negotiate, methods=["POST"])
        )

        # Hook backplane start/stop into FastAPI lifespan if backplane is configured
        if self.manager.backplane:
            original_lifespan = getattr(app, "_lifespan", None) or getattr(app.router, "lifespan_context", None)

            @asynccontextmanager
            async def lifespan_with_backplane(app_instance: FastAPI):
                # Start backplane
                if self.manager.backplane:
                    await self.manager.backplane.start()
                try:
                    if original_lifespan:
                        async with original_lifespan(app_instance) as state:
                            yield state
                    else:
                        yield
                finally:
                    # Stop backplane
                    if self.manager.backplane:
                        await self.manager.backplane.stop()

            app.router.lifespan_context = lifespan_with_backplane


def mount_hub(app: FastAPI, hub: Hub) -> None:
    """Mount a FastSocket Hub onto a FastAPI application instance."""
    hub.register(app)
