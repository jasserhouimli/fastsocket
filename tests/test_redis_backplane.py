import pytest
import asyncio
from fastsocket import Hub, Connection
from fastsocket.scaling.redis import RedisBackplane, InMemoryBus


class MockWS:
    def __init__(self):
        self.messages = []

    async def send_text(self, data: str):
        self.messages.append(data)


@pytest.mark.asyncio
async def test_redis_backplane_distributed_broadcast():
    # Clear in-memory bus state
    InMemoryBus._subscribers.clear()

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
        await hub_a.clients.all.send_async("BroadcastMsg", "Hello world from Node A")
        # Allow async memory bus tasks to run
        await asyncio.sleep(0.05)

        assert len(ws_a.messages) == 1
        assert "BroadcastMsg" in ws_a.messages[0]
        assert len(ws_b.messages) == 1
        assert "BroadcastMsg" in ws_b.messages[0]

        # 2. Target specific group on Node B from Node A
        await hub_a.clients.group("global").send_async("GroupAlert", "Attention global")
        await asyncio.sleep(0.05)

        # Only conn_b is in 'global'
        assert len(ws_a.messages) == 1  # No new message on Node A
        assert len(ws_b.messages) == 2
        assert "GroupAlert" in ws_b.messages[1]

        # 3. Target specific user on Node B from Node A
        await hub_a.clients.user("user_b").send_async("UserDM", "Secret message for user B")
        await asyncio.sleep(0.05)

        assert len(ws_b.messages) == 3
        assert "UserDM" in ws_b.messages[2]
    finally:
        await hub_a.manager.backplane.stop()
        await hub_b.manager.backplane.stop()
