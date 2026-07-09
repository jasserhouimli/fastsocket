import pytest
import asyncio
from fastapi import FastAPI, WebSocketDisconnect
from fastsocket import Hub, Context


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

    # Simulate client connection and invocation
    ws = MockWebSocket([
        '{"type": "invoke", "method": "Echo", "arguments": ["Hello FastSocket"], "invocation_id": "42"}'
    ])

    await hub._handle_websocket(ws)
    await asyncio.sleep(0.05)

    assert ws.accepted is True
    # Three messages sent: handshake frame, the OnEcho event from ctx.send, and the result payload for invocation_id="42"
    assert len(ws.sent) == 3
    assert '"type":"handshake"' in ws.sent[0] or '"type": "handshake"' in ws.sent[0]
    assert "OnEcho" in ws.sent[1]
    assert "Hello FastSocket" in ws.sent[1]
    assert '"invocation_id":"42"' in ws.sent[2] or '"invocation_id": "42"' in ws.sent[2]
    assert "Hello FastSocket" in ws.sent[2]


def test_fastapi_include_hub():
    app = FastAPI()
    hub = Hub("/notifications")

    @hub.method("Ping")
    async def ping(ctx):
        return "Pong"

    app.include_hub(hub)

    # Verify route was added to FastAPI router
    routes = [r.path for r in app.routes]
    assert "/notifications" in routes


@pytest.mark.asyncio
async def test_hub_auth_rejection():
    def require_token(token: str = None):
        if token != "secret":
            raise ValueError("Unauthorized")
        return "user_valid"

    hub = Hub("/secure", auth=require_token)

    # Connection without valid token
    ws_invalid = MockWebSocket(query={"token": "wrong"})
    await hub._handle_websocket(ws_invalid)
    assert ws_invalid.closed is True
    assert len(hub.manager.get_all()) == 0

    # Connection with valid token
    ws_valid = MockWebSocket(query={"token": "secret"})
    await hub._handle_websocket(ws_valid)
    assert ws_valid.accepted is True
    assert ws_valid.closed is False
