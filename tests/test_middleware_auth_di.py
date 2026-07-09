import pytest
import asyncio
from fastsocket import Hub, Context, Depends, AbortInvocation
from fastsocket.connection import Connection
from fastsocket.serializer import HAS_PYDANTIC, BaseModel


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

    res = await hub.dispatcher.dispatch(ctx, {"type": "invoke", "method": "Action", "invocation_id": "1"})
    assert res == "admin"
    assert log_order == ["mw1_before", "mw2_before", "handler", "mw1_after"]


@pytest.mark.asyncio
async def test_middleware_abort():
    hub = Hub("/secure")

    async def auth_check(ctx, next_handler):
        if not ctx.user:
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

    res = await hub.dispatcher.dispatch(ctx, {"type": "invoke", "method": "SecretData", "invocation_id": "99"})
    assert res is None
    assert "Not logged in" in ws.messages[0]
