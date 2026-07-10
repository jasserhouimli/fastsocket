"""
FastSocket Redis Pub/Sub Backplane

Enables horizontal scaling across multiple FastSocket servers via Redis Pub/Sub.
Broadcasting via `clients.all`, `group()`, `user()` publishes across nodes.
Also includes an in-memory mock pub/sub mode (`memory://`) for local testing.
"""

import asyncio
import logging
import uuid
from typing import Any, Dict, List, Optional, Set
from fastsocket.connection import Connection
from fastsocket import serializer

try:
    import redis.asyncio as redis
    HAS_REDIS = True
except ImportError:  # pragma: no cover
    HAS_REDIS = False

logger = logging.getLogger("fastsocket.scaling")


class InMemoryBus:
    """In-process pub/sub mock for local testing when redis_url='memory://'."""

    def __init__(self) -> None:
        self._subscribers: Dict[str, Set["RedisBackplane"]] = {}

    def subscribe(self, channel: str, backplane: "RedisBackplane") -> None:
        if channel not in self._subscribers:
            self._subscribers[channel] = set()
        self._subscribers[channel].add(backplane)

    def unsubscribe(self, channel: str, backplane: "RedisBackplane") -> None:
        if channel in self._subscribers:
            self._subscribers[channel].discard(backplane)

    async def publish(self, channel: str, message: str) -> None:
        if channel in self._subscribers:
            for backplane in list(self._subscribers[channel]):
                await backplane._handle_raw_message(message)


# Global default bus for memory:// mode (shared across hubs in the same process)
_default_memory_bus = InMemoryBus()


class RedisBackplane:
    def __init__(
        self,
        redis_url: str = "redis://localhost:6379/0",
        channel: str = "fastsocket:pubsub",
        memory_bus: Optional[InMemoryBus] = None
    ) -> None:
        self.redis_url: str = redis_url
        self.channel: str = channel
        self.node_id: str = str(uuid.uuid4())
        self.manager: Optional[Any] = None
        self._redis_client: Optional[Any] = None
        self._pubsub: Optional[Any] = None
        self._listener_task: Optional[asyncio.Task[Any]] = None
        self._is_memory: bool = redis_url.startswith("memory://")
        self._memory_bus: InMemoryBus = memory_bus or _default_memory_bus

    def set_manager(self, manager: Any) -> None:
        self.manager = manager

    async def start(self) -> None:
        """Start the subscriber listening loop."""
        if self._is_memory or not HAS_REDIS:
            self._memory_bus.subscribe(self.channel, self)
            return

        try:
            self._redis_client = redis.from_url(self.redis_url)
            self._pubsub = self._redis_client.pubsub()
            await self._pubsub.subscribe(self.channel)
            self._listener_task = asyncio.create_task(self._listen_redis())
        except Exception as e:
            logger.warning(f"Redis connection failed, falling back to memory bus: {e}")
            self._is_memory = True
            self._memory_bus.subscribe(self.channel, self)

    async def stop(self) -> None:
        """Stop listening and disconnect from Redis."""
        if self._listener_task:
            self._listener_task.cancel()
            try:
                await self._listener_task
            except asyncio.CancelledError:
                pass
            self._listener_task = None

        if self._pubsub:
            try:
                await self._pubsub.unsubscribe(self.channel)
                await self._pubsub.close()
            except Exception:
                pass
            self._pubsub = None

        if self._redis_client:
            try:
                await self._redis_client.close()
            except Exception:
                pass
            self._redis_client = None

        if self._is_memory:
            self._memory_bus.unsubscribe(self.channel, self)

    async def publish_event(
        self,
        target_type: str,
        target_ids: Any,
        target: str,
        arguments: List[Any],
        exclude_connection_id: Optional[str] = None,
        exclude_ids: Optional[List[str]] = None
    ) -> None:
        """Publish an event across all nodes via Redis channel."""
        payload = {
            "sender_node_id": self.node_id,
            "target_type": target_type,
            "target_ids": target_ids,
            "target": target,
            "arguments": arguments,
            "exclude_connection_id": exclude_connection_id,
            "exclude_ids": exclude_ids
        }
        msg_str = serializer.dumps(payload)

        if self._is_memory or not self._redis_client:
            await self._memory_bus.publish(self.channel, msg_str)
        else:
            try:
                await self._redis_client.publish(self.channel, msg_str)
            except Exception:
                await self._memory_bus.publish(self.channel, msg_str)

    async def _listen_redis(self) -> None:
        """Loop reading messages from Redis pubsub."""
        try:
            while self._pubsub:
                message = await self._pubsub.get_message(ignore_subscribe_messages=True, timeout=1.0)
                if message and message.get("type") == "message":
                    data = message.get("data")
                    if isinstance(data, bytes):
                        data = data.decode("utf-8")
                    if data:
                        await self._handle_raw_message(data)
                await asyncio.sleep(0.01)
        except asyncio.CancelledError:
            pass
        except Exception as e:
            logger.exception(f"Redis listener error: {e}")

    async def _handle_raw_message(self, raw_message: str) -> None:
        """Handle incoming pubsub JSON payload from any node."""
        if not self.manager:
            return
        try:
            payload = serializer.loads(raw_message)
        except Exception:
            return

        if not isinstance(payload, dict):
            return

        # Do not process messages originated from our own node
        if payload.get("sender_node_id") == self.node_id:
            return

        target_type = payload.get("target_type")
        target_ids = payload.get("target_ids")
        target = payload.get("target", "")
        arguments = payload.get("arguments", [])
        exclude_id = payload.get("exclude_connection_id")
        exclude_ids = payload.get("exclude_ids")

        connections = self._resolve_local_targets(target_type, target_ids, exclude_id, exclude_ids)
        if not connections:
            return

        tasks = [conn.send(target, *arguments) for conn in connections]
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

    def _resolve_local_targets(
        self,
        target_type: Optional[str],
        target_ids: Any,
        exclude_id: Optional[str],
        exclude_ids: Optional[List[str]] = None
    ) -> Set[Connection]:
        """Resolve distributed target to matching local Connection objects on this node."""
        mgr = self.manager
        if not mgr:
            return set()

        connections: Set[Connection] = set()
        if target_type == "all":
            connections = set(mgr.get_all())
        elif target_type == "user":
            connections = mgr.users.get_connections(str(target_ids))
        elif target_type == "users" and isinstance(target_ids, (list, set)):
            connections = mgr.users.get_multi_connections(target_ids)
        elif target_type == "group":
            connections = mgr.groups.get_connections(str(target_ids))
        elif target_type == "groups" and isinstance(target_ids, (list, set)):
            connections = mgr.groups.get_multi_connections(target_ids)
        elif target_type == "others_in_group":
            connections = mgr.groups.get_connections(str(target_ids))
        elif target_type == "connection":
            conn = mgr.get(str(target_ids))
            if conn:
                connections = {conn}
        elif target_type == "connections" and isinstance(target_ids, (list, set)):
            for cid in target_ids:
                c = mgr.get(str(cid))
                if c:
                    connections.add(c)
        elif target_type == "others":
            connections = set(mgr.get_all())

        if exclude_id:
            connections = {c for c in connections if c.id != exclude_id}
        if exclude_ids:
            exclude_set = set(exclude_ids)
            connections = {c for c in connections if c.id not in exclude_set}

        return connections
