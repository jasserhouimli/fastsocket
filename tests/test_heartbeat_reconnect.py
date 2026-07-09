import pytest
import time
import asyncio
from fastsocket.connection import Connection
from fastsocket.manager import ConnectionManager
from fastsocket.heartbeat import HeartbeatManager
from fastsocket import protocol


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
async def test_heartbeat_ping_pong():
    hm = HeartbeatManager(ping_interval=1.0, ping_timeout=2.0)
    ws = MockWS()
    conn = Connection("c1", ws)

    # Handle incoming ping from client
    handled = await hm.handle_heartbeat(conn, {"type": "ping"})
    assert handled is True
    assert "pong" in ws.sent[-1]

    # Handle incoming pong from client
    handled_pong = await hm.handle_heartbeat(conn, {"type": "pong"})
    assert handled_pong is True


@pytest.mark.asyncio
async def test_heartbeat_timeout_disconnect():
    hm = HeartbeatManager(ping_interval=0.1, ping_timeout=0.2)
    ws = MockWS()
    conn = Connection("c1", ws)

    # Simulate connection being idle for 0.3s (> ping_timeout)
    conn.last_seen = time.time() - 0.3
    alive = await hm.check_connection(conn)
    assert alive is False
    assert ws.closed is True
    assert ws.close_code == 1001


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
