import pytest
import time
import asyncio
from fastsocket.connection import Connection
from fastsocket.manager import ConnectionManager
from fastsocket.heartbeat import HeartbeatManager
from fastsocket import protocol
from fastsocket.protocol import MessageType


class MockWS:
    def __init__(self):
        self.sent = []
        self.closed = False
        self.close_code = None

    async def send_text(self, data: str):
        self.sent.append(data)

    async def close(self, code: int = 1000, reason: str = ""):
        self.closed = True
        self.close_code = code


@pytest.mark.asyncio
async def test_heartbeat_ping():
    hm = HeartbeatManager()
    ws = MockWS()
    conn = Connection("c1", ws)

    initial_time = conn.last_seen
    await asyncio.sleep(0.01)

    # Handle incoming ping from client (type 6)
    handled = await hm.handle_heartbeat(conn, {"type": MessageType.PING})
    assert handled is True
    # last_seen should be touched/updated
    assert conn.last_seen > initial_time

    # Handle non-heartbeat message (e.g., Invocation type 1)
    handled_non_hb = await hm.handle_heartbeat(conn, {"type": MessageType.INVOCATION})
    assert handled_non_hb is False


@pytest.mark.asyncio
async def test_reconnect_session_restore():
    mgr = ConnectionManager()
    ws = MockWS()
    conn = mgr.connect(ws, connection_id="c_reconnected", user_id="user1")

    # Client re-connects passing reconnect_groups="admins,general"
    await mgr.restore_session(conn, ["admins", "general"])

    assert "admins" in conn.groups
    assert "general" in conn.groups
    assert conn in mgr.groups.get_connections("admins")
    assert conn in mgr.groups.get_connections("general")
