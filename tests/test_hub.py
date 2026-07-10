import pytest
import asyncio
from fastapi import FastAPI, WebSocketDisconnect
from fastsocket import Hub, Context, mount_hub
from fastsocket import serializer


class FakeQuery:
    def __init__(self, data=None):
        self.data = data or {}
    def get(self, k):
        return self.data.get(k)


class MockWebSocket:
    def __init__(self, messages=None, query=None, headers=None):
        self.messages = messages or []
        self.sent = []
        self.accepted = False
        self.closed = False
        self.query_params = FakeQuery(query)
        self.headers = headers or {}
        self.cookies = {}

    async def accept(self):
        self.accepted = True

    async def receive_text(self) -> str:
        if self.messages:
            return self.messages.pop(0)
        raise WebSocketDisconnect()

    async def send_text(self, data: str):
        self.sent.append(data)

    async def close(self, code: int = 1000, reason: str = ""):
        self.closed = True


@pytest.mark.asyncio
async def test_hub_lifecycle_and_methods():
    hub = Hub("/chat")

    @hub.method("Echo")
    async def echo(ctx, text: str):
        await ctx.send("OnEcho", text)
        return text

    # Simulate client: handshake then invocation
    ws = MockWebSocket([
        '{"protocol":"json","version":1}',
        '{"type": 1, "target": "Echo", "arguments": ["Hello FastSocket"], "invocationId": "42"}'
    ])

    await hub._handle_websocket(ws)
    await asyncio.sleep(0.05)

    assert ws.accepted is True
    # Three messages: handshake response ({}), OnEcho Invocation, Completion for invocationId="42"
    assert len(ws.sent) == 3

    # Handshake response is {}
    handshake = serializer.loads(ws.sent[0])
    assert handshake == {}

    # OnEcho event (Invocation type 1)
    echo_msg = serializer.loads(ws.sent[1])
    assert echo_msg["type"] == 1
    assert echo_msg["target"] == "OnEcho"
    assert "Hello FastSocket" in echo_msg["arguments"]

    # Completion (type 3) for invocationId "42"
    completion = serializer.loads(ws.sent[2])
    assert completion["type"] == 3
    assert completion["invocationId"] == "42"
    assert completion["result"] == "Hello FastSocket"


def test_mount_hub():
    app = FastAPI()
    hub = Hub("/notifications")

    @hub.method("Ping")
    async def ping(ctx):
        return "Pong"

    mount_hub(app, hub)

    # Verify route was added to FastAPI router
    routes = [r.path for r in app.routes]
    assert "/notifications" in routes
    assert "/notifications/negotiate" in routes


@pytest.mark.asyncio
async def test_hub_auth_rejection():
    def require_token(token: str = None):
        if token != "secret":
            raise ValueError("Unauthorized")
        return "user_valid"

    hub = Hub("/secure", auth=require_token)

    # Connection without valid token — should be rejected before handshake
    ws_invalid = MockWebSocket(query={"token": "wrong"})
    await hub._handle_websocket(ws_invalid)
    assert ws_invalid.closed is True
    assert len(hub.manager.get_all()) == 0


@pytest.mark.asyncio
async def test_hub_lifecycle_hooks():
    hub = Hub("/hooks")
    events = []

    @hub.on_connected
    async def on_connect(ctx: Context):
        events.append("connected")

    @hub.on_disconnected
    async def on_disconnect(ctx: Context):
        events.append("disconnected")

    @hub.method("Noop")
    async def noop(ctx):
        pass

    ws = MockWebSocket([
        '{"protocol":"json","version":1}',
    ])
    await hub._handle_websocket(ws)

    assert "connected" in events
    assert "disconnected" in events
