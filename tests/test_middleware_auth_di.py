import pytest
import time
from fastsocket import Hub, Context, Depends, AbortInvocation, JwtAuth
from fastsocket.connection import Connection
from fastsocket.serializer import HAS_PYDANTIC, BaseModel
from fastsocket.auth import resolve_authentication
from fastsocket.protocol import MessageType


class BookRequest(BaseModel):
    title: str
    author: str


class BookService:
    def __init__(self, db_connection: str = "sqlite://memory"):
        self.db = db_connection

    def create_book(self, req: BookRequest):
        return f"Created '{req.title}' by {req.author} in {self.db}"


def get_book_service():
    return BookService("postgres://prod")


@pytest.mark.asyncio
async def test_dependency_injection():
    hub = Hub("/books")

    @hub.method("CreateBook")
    async def create_book(ctx, req: BookRequest, service: BookService = Depends(get_book_service)):
        return service.create_book(req)

    class MockWS:
        async def send_text(self, data): pass
        async def close(self, code=1000, reason=""): pass

    conn = Connection("c1", MockWS())
    ctx = Context(conn, hub)

    res = await hub.dispatcher.invoke_method(
        ctx,
        "CreateBook",
        {"title": "1984", "author": "George Orwell"}
    )
    assert res == "Created '1984' by George Orwell in postgres://prod"


@pytest.mark.asyncio
async def test_middleware_chain():
    hub = Hub("/test")
    log_order = []

    async def mw1(ctx, next_handler):
        log_order.append("mw1_before")
        ctx.items["user_role"] = "admin"
        res = await next_handler(ctx)
        log_order.append("mw1_after")
        return res

    def mw2(ctx, next_handler):
        log_order.append("mw2_before")
        return next_handler(ctx)

    hub.use(mw1)
    hub.use(mw2)

    @hub.method("Action")
    async def action(ctx):
        log_order.append("handler")
        return ctx.items.get("user_role")

    class MockWS:
        async def send_text(self, data): pass

    conn = Connection("c1", MockWS())
    ctx = Context(conn, hub)

    res = await hub.dispatcher.dispatch(ctx, {"type": MessageType.INVOCATION, "target": "Action", "invocationId": "1"})
    assert res == "admin"
    assert log_order == ["mw1_before", "mw2_before", "handler", "mw1_after"]


@pytest.mark.asyncio
async def test_middleware_abort():
    hub = Hub("/secure")

    async def auth_check(ctx, next_handler):
        if not ctx.user_id:
            ctx.abort("Not logged in")
        return await next_handler(ctx)

    hub.use(auth_check)

    @hub.method("SecretData")
    async def secret(ctx):
        return "super secret"

    class MockWS:
        def __init__(self): self.messages = []
        async def send_text(self, data): self.messages.append(data)
        async def close(self, code=1000, reason=""): pass

    ws = MockWS()
    conn = Connection("c1", ws, user_id=None)
    ctx = Context(conn, hub)

    res = await hub.dispatcher.dispatch(ctx, {"type": MessageType.INVOCATION, "target": "SecretData", "invocationId": "99"})
    assert res is None
    assert "Not logged in" in ws.messages[0]


class FakeQuery:
    def __init__(self, data=None): self.data = data or {}
    def get(self, k): return self.data.get(k)


class MockWebSocketForAuth:
    def __init__(self, query=None, headers=None, cookies=None):
        self.query_params = FakeQuery(query)
        self.headers = headers or {}
        self.cookies = cookies or {}


@pytest.mark.asyncio
async def test_jwt_auth():
    import jwt as pyjwt
    secret = "my-secret-key-12345-with-at-least-32-bytes-long"
    jwt_auth = JwtAuth(secret=secret, cookie_name="session_token", claims_key="sub")

    # 1. Test token from query param
    payload = {"sub": "user_query_123", "role": "editor", "exp": int(time.time()) + 3600}
    token_query = pyjwt.encode(payload, secret, algorithm="HS256")
    ws_query = MockWebSocketForAuth(query={"token": token_query})

    auth_res = await resolve_authentication(ws_query, jwt_auth)
    assert auth_res["user_id"] == "user_query_123"
    assert auth_res["claims"]["role"] == "editor"

    # 2. Test token from Authorization Bearer header
    token_header = pyjwt.encode({"sub": "user_header_456"}, secret, algorithm="HS256")
    ws_header = MockWebSocketForAuth(headers={"authorization": f"Bearer {token_header}"})

    auth_res_header = await resolve_authentication(ws_header, jwt_auth)
    assert auth_res_header["user_id"] == "user_header_456"

    # 3. Test token from cookies
    token_cookie = pyjwt.encode({"sub": "user_cookie_789", "email": "test@example.com"}, secret, algorithm="HS256")
    ws_cookie = MockWebSocketForAuth(cookies={"session_token": token_cookie})

    auth_res_cookie = await resolve_authentication(ws_cookie, jwt_auth)
    assert auth_res_cookie["user_id"] == "user_cookie_789"
    assert auth_res_cookie["claims"]["email"] == "test@example.com"

    # 4. Test expired token
    token_expired = pyjwt.encode({"sub": "old_user", "exp": int(time.time()) - 10}, secret, algorithm="HS256")
    ws_expired = MockWebSocketForAuth(query={"token": token_expired})

    with pytest.raises(ValueError, match="Token has expired"):
        await resolve_authentication(ws_expired, jwt_auth)
