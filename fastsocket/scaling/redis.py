"""
FastSocket Redis Pub/Sub Backplane

Enables horizontal scaling across multiple FastSocket servers via Redis Pub/Sub.
Broadcasting via `clients.all`, `group()`, `user()` Publishes across nodes.
Also includes an in-memory mock pub/sub mode (`memory://`) for local testing.
"""

import asyncio
import json
import uuid
from typing import Any, Dict, Iterable, List, Optional, Set
from fastsocket.connection import Connection
from fastsocket import serializer, protocol

try:
    import redis.asyncio as redis
    HAS_REDIS = True
except ImportError:  # pragma: no cover
    HAS_REDIS = False


class InMemoryBus:
    """Class variable shared pub/sub mock for local testing when redis_url='memory://'."""
    _subscribers: Dict[str, Set["RedisBackplane"]] = {}

    @classmethod
    def subscribe(cls, channel: str, backplane: "RedisBackplane") -> None:
        if channel not in cls._subscribers:
            cls._subscribers[channel] = set()
        cls._subscribers[channel].add(backplane)

    @classmethod
    def unsubscribe(cls, channel: str, backplane: "RedisBackplane") -> None:
        if channel in cls._subscribers:
            cls._subscribers[channel].discard(backplane)

    @classmethod
    async def publish(cls, channel: str, message: str) -> None:
        if channel in cls._subscribers:
            for backplane in list(cls._subscribers[channel]):
                await backplane._handle_raw_message(message)


class RedisBackplane:
    def __init__(self, redis_url: str = "redis://localhost:6379/0", channel: str = "fastsocket:pubsub") -> None:
        self.redis_url: str = redis_url
        self.channel: str = channel
        self.node_id: str = str(uuid.uuid4())
        self.manager: Optional[Any] = None
        self._redis_client: Optional[Any] = None
        self._pubsub: Optional[Any] = None
        self._listener_task: Optional[asyncio.Task[Any]] = None
        self._is_memory: bool = redis_url.startswith("memory://")

    def set_manager(self, manager: Any) -> None:
        self.manager = manager

    async def start(self) -> None:
        """Start the subscriber listening loop."""
        if self._is_memory or not HAS_REDIS:
            InMemoryBus.subscribe(self.channel, self)
            return

        try:
            self._redis_client = redis.from_url(self.redis_url)
            self._pubsub = self._redis_client.pubsub()
            await self._pubsub.subscribe(self.channel)
            self._listener_task = asyncio.create_task(self._listen_redis())
        except Exception as e:
            # Fallback to memory bus if redis is not running
            self._is_memory = True
            InMemoryBus.subscribe(self.channel, self)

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
            InMemoryBus.unsubscribe(self.channel, self)

    async def publish_event(
        self,
        target_type: str,
        target_ids: Any,
        event_name: str,
        arguments: List[Any],
        exclude_connection_id: Optional[str] = None
    ) -> None:
        """Publish an event across all nodes via Redis channel."""
        payload = {
            "sender_node_id": self.node_id,
            "target_type": target_type,
            "target_ids": target_ids,
            "event_name": event_name,
            "arguments": arguments,
            "exclude_connection_id": exclude_connection_id
        }
        msg_str = serializer.dumps(payload)

        if self._is_memory or not self._redis_client:
            await InMemoryBus.publish(self.channel, msg_str)
        else:
            try:
                await self._redis_client.publish(self.channel, msg_str)
            except Exception:
                # If publish fails, fallback try memory
                await InMemoryBus.publish(self.channel, msg_str)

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
        except Exception:
            pass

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

        # Do not process messages originated from our own node (since TargetProxy already dispatched locally)
        if payload.get("sender_node_id") == self.node_id:
            return

        target_type = payload.get("target_type")
        target_ids = payload.get("target_ids")
        event_name = payload.get("event_name", "")
        arguments = payload.get("arguments", [])
        exclude_id = payload.get("exclude_connection_id")

        connections = self._resolve_local_targets(target_type, target_ids, exclude_id)
        if not connections:
            return

        tasks = [conn.send_async(event_name, *arguments) for conn in connections]
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

    def _resolve_local_targets(
        self,
        target_type: Optional[str],
        target_ids: Any,
        exclude_id: Optional[str]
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

        return connections
