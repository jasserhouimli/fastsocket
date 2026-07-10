import pytest
import asyncio
from fastsocket import Hub, Connection
from fastsocket.scaling.redis import RedisBackplane, InMemoryBus
from fastsocket import serializer
from fastsocket.protocol import MessageType


class MockWS:
    def __init__(self):
        self.messages = []

    async def send_text(self, data: str):
        self.messages.append(serializer.loads(data))


@pytest.mark.asyncio
async def test_redis_backplane_distributed_broadcast():
    # Node A setup
    hub_a = Hub("/chat", backplane=RedisBackplane("memory://test_bus", channel="test_channel"))
    await hub_a.manager.backplane.start()
    ws_a = MockWS()
    conn_a = hub_a.manager.connect(ws_a, connection_id="a1", user_id="user_a")

    # Node B setup
    hub_b = Hub("/chat", backplane=RedisBackplane("memory://test_bus", channel="test_channel"))
    await hub_b.manager.backplane.start()
    ws_b = MockWS()
    conn_b = hub_b.manager.connect(ws_b, connection_id="b1", user_id="user_b")
    hub_b.groups.add(conn_b, "global")

    try:
        # 1. Broadcast to all from Node A
        await hub_a.clients.all.send("BroadcastMsg", "Hello world from Node A")
        # Allow async memory bus tasks to run
        await asyncio.sleep(0.05)

        assert len(ws_a.messages) == 1
        assert ws_a.messages[0]["target"] == "BroadcastMsg"
        assert len(ws_b.messages) == 1
        assert ws_b.messages[0]["target"] == "BroadcastMsg"

        # 2. Target specific group on Node B from Node A
        await hub_a.clients.group("global").send("GroupAlert", "Attention global")
        await asyncio.sleep(0.05)

        # Only conn_b is in 'global'
        assert len(ws_a.messages) == 1  # No new message on Node A
        assert len(ws_b.messages) == 2
        assert ws_b.messages[1]["target"] == "GroupAlert"

        # 3. Target specific user on Node B from Node A
        await hub_a.clients.user("user_b").send("UserDM", "Secret message for user B")
        await asyncio.sleep(0.05)

        assert len(ws_b.messages) == 3
        assert ws_b.messages[2]["target"] == "UserDM"
    finally:
        await hub_a.manager.backplane.stop()
        await hub_b.manager.backplane.stop()
