import pytest
import asyncio
from fastsocket.connection import Connection
from fastsocket.manager import ConnectionManager
from fastsocket.clients import HubClients
from fastsocket import serializer
from fastsocket.protocol import MessageType


class MockWebSocket:
    def __init__(self):
        self.sent_messages = []

    async def send_text(self, data: str) -> None:
        self.sent_messages.append(serializer.loads(data))

    async def close(self, code: int = 1000, reason: str = "") -> None:
        pass


@pytest.fixture
def manager():
    return ConnectionManager()


@pytest.mark.asyncio
async def test_users_multi_connection(manager):
    ws1 = MockWebSocket()
    ws2 = MockWebSocket()
    conn1 = manager.connect(ws1, connection_id="c1", user_id="user123")
    conn2 = manager.connect(ws2, connection_id="c2", user_id="user123")

    user_conns = manager.users.get_connections("user123")
    assert len(user_conns) == 2
    assert conn1 in user_conns and conn2 in user_conns

    manager.disconnect(conn1)
    assert len(manager.users.get_connections("user123")) == 1
    manager.disconnect(conn2)
    assert len(manager.users.get_connections("user123")) == 0
    assert manager.users.get_user("user123") is None


@pytest.mark.asyncio
async def test_groups_add_remove(manager):
    ws1 = MockWebSocket()
    conn1 = manager.connect(ws1, connection_id="c1")

    assert await manager.groups.add_to_group_async("c1", "admins") is True
    assert "admins" in conn1.groups
    assert conn1 in manager.groups.get_connections("admins")

    assert await manager.groups.remove_from_group_async("c1", "admins") is True
    assert "admins" not in conn1.groups
    assert len(manager.groups.get_connections("admins")) == 0


@pytest.mark.asyncio
async def test_clients_targeting(manager):
    ws1 = MockWebSocket()
    ws2 = MockWebSocket()
    ws3 = MockWebSocket()

    c1 = manager.connect(ws1, connection_id="c1", user_id="u1")
    c2 = manager.connect(ws2, connection_id="c2", user_id="u2")
    c3 = manager.connect(ws3, connection_id="c3", user_id="u3")

    manager.groups.add(c1, "general")
    manager.groups.add(c2, "general")

    clients = HubClients(manager)

    # Test .all.send(target, *args)
    await clients.all.send("Broadcast", "Hello All")
    assert ws1.sent_messages[-1]["type"] == MessageType.INVOCATION
    assert ws1.sent_messages[-1]["target"] == "Broadcast"
    assert ws2.sent_messages[-1]["target"] == "Broadcast"
    assert ws3.sent_messages[-1]["target"] == "Broadcast"

    # Test .group("general").send(target, *args)
    await clients.group("general").send("GroupMsg", "Hello Group")
    assert ws1.sent_messages[-1]["target"] == "GroupMsg"
    assert ws2.sent_messages[-1]["target"] == "GroupMsg"
    assert ws3.sent_messages[-1]["target"] != "GroupMsg"

    # Test .user("u3").send(target, *args)
    await clients.user("u3").send("UserMsg", "Hello u3")
    assert ws3.sent_messages[-1]["target"] == "UserMsg"

    # Test .caller and .others when bound
    bound_clients = clients.bind(c1)
    await bound_clients.caller.send("CallerMsg", "Secret")
    assert ws1.sent_messages[-1]["target"] == "CallerMsg"
    assert ws2.sent_messages[-1]["target"] != "CallerMsg"

    await bound_clients.others.send("OthersMsg", "Hey Others")
    assert ws1.sent_messages[-1]["target"] != "OthersMsg"
    assert ws2.sent_messages[-1]["target"] == "OthersMsg"
    assert ws3.sent_messages[-1]["target"] == "OthersMsg"

    # Test new targeting methods: .others_in_group and .group_except
    await bound_clients.others_in_group("general").send("GroupOthers", "Hey group mates")
    assert ws1.sent_messages[-1]["target"] != "GroupOthers"  # c1 is caller
    assert ws2.sent_messages[-1]["target"] == "GroupOthers"  # c2 is in general
    assert ws3.sent_messages[-1]["target"] != "GroupOthers"  # c3 is not in general
