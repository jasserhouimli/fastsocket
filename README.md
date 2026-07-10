# FastSocket

[![CI/CD Build & Test](https://github.com/fastsocket/fastsocket/actions/workflows/build.yml/badge.svg)](https://github.com/fastsocket/fastsocket/actions/workflows/build.yml)
[![Documentation](https://github.com/fastsocket/fastsocket/actions/workflows/docs.yml/badge.svg)](https://fastsocket.github.io/fastsocket/)
[![Python Versions](https://img.shields.io/badge/Python-3.10%20%7C%203.11%20%7C%203.12-blue)](https://www.python.org/)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](https://opensource.org/licenses/MIT)

FastSocket is a high-performance, real-time web communication framework designed specifically for Python and **FastAPI**. It introduces the developer-friendly **SignalR Hub programming model** to the asynchronous Python ecosystem, replacing repetitive, boilerplate-heavy WebSocket management with deterministic, `O(1)` targeted messaging.

---

## High-Level Comparison

| Capability | Raw FastAPI WebSockets | FastSocket Hub Architecture |
| :--- | :--- | :--- |
| **Programming Model** | Manual string check inside `while True:` loop | Clean method decorators (`@chat.method("SendMessage")`) |
| **State Lookup Complexity** | `O(N)` list or set iterations | **Deterministic `O(1)` hash map lookups** across all managers |
| **Targeting API** | Manual socket loops | SignalR proxies: `.all`, `.user(id)`, `.group(name)`, `.caller` |
| **Multi-Device Support** | Manual index synchronization required | Built-in `UserManager` maps `user_id` -> active sessions (`O(1)`) |
| **Data Validation** | Manual `json.loads` & `try/except` | Automatic **Pydantic** model validation & type coercion |
| **Dependency Injection** | Unsupported inside socket loops | Full **FastAPI `Depends()`** support per real-time method |
| **Horizontal Scaling** | Complex custom Pub/Sub wiring | Drop-in **`RedisBackplane`** synchronization across workers |
| **Heartbeat & Recovery** | Manual ping frames & pruning | Automatic `HeartbeatManager` with session state restoration |

---

## Core Architecture

```
                      +--------------------------------------------------+
                      |                 FastSocket Hub                   |
                      |  +--------------------+  +--------------------+  |
                      |  |     Dispatcher     |  | ConnectionManager  |  |
                      |  | - Method Map O(1)  |  | - Sockets Index    |  |
                      |  | - Pydantic Binder  |  | - UserManager O(1) |  |
                      |  | - Middleware Chain |  | - GroupManagerO(1) |  |
                      |  +--------------------+  +--------------------+  |
                      +--------------------------------------------------+
                                               |
                                   +-----------------------+
                                   |    RedisBackplane     |
                                   |  (Pub/Sub Scale-Out)  |
                                   +-----------------------+
```

1. **`ConnectionManager` (`O(1)` Lookups)**: Maps unique connection IDs (`connection.id`) directly to live socket instances without iterative searching.
2. **`UserManager` (`O(1)` Multi-Device Index)**: Maps authenticated user IDs directly to sets of active browser tabs and devices (`user_id -> Set[Connection]`).
3. **`GroupManager` (`O(1)` Room Enrollments)**: Tracks bidirectional room enrollments in memory, allowing instant joins, leaves, and room broadcasts.
4. **`Dispatcher` (`O(1)` Procedure Resolution)**: Routes incoming JSON frames (`{"method": "JoinRoom", ...}`) directly to registered async Python functions with Pydantic parameter binding.

---

## Quickstart Guide

### 1. Server Setup (`app.py`)

Mount a FastSocket `Hub` directly onto your `FastAPI` application using `app.include_hub()`:

```python
import uvicorn
from fastapi import FastAPI, Depends
from pydantic import BaseModel
from fastsocket import Hub, Context

app = FastAPI(title="FastSocket Application")
chat = Hub("/chat")
app.include_hub(chat)


class MessageRequest(BaseModel):
    room: str
    text: str


@chat.method("JoinRoom")
async def join_room(ctx: Context, room: str, username: str):
    # Persist session state across future invocations
    ctx.items["room"] = room
    ctx.items["username"] = username
    await ctx.join(room)

    # Notify all members inside the target group
    await chat.clients.group(room).send_async("UserJoined", {
        "username": username,
        "room": room
    })
    return {"status": "joined", "room": room}


@chat.method("SendMessage")
async def send_message(ctx: Context, payload: MessageRequest):
    sender = ctx.items.get("username", "Anonymous")
    await chat.clients.group(payload.room).send_async("ReceiveMessage", {
        "sender": sender,
        "text": payload.text,
        "room": payload.room
    })
    return {"status": "sent"}


if __name__ == "__main__":
    uvicorn.run("app:app", host="127.0.0.1", port=8000, reload=True)
```

### 2. Browser Client Setup (`index.html`)

Include the zero-dependency JavaScript client (`fastsocket.js`) and connect via `HubConnection`:

```html
<script src="/fastsocket.js"></script>
<script>
    const connection = new HubConnection("/chat");

    // Listen for real-time events triggered by the server
    connection.on("ReceiveMessage", (data) => {
        console.log(`[#${data.room}] ${data.sender}: ${data.text}`);
    });

    connection.on("UserJoined", (data) => {
        console.log(`${data.username} entered #${data.room}`);
    });

    async function startApplication() {
        // Await connection negotiation and ID synchronization
        await connection.start();
        console.log("Connected to FastSocket Hub. ID:", connection.connectionId);

        // Invoke server methods and inspect return values
        const res = await connection.invoke("JoinRoom", "general", "Ahmed");
        console.log("Join result:", res);

        // Send a message
        await connection.invoke("SendMessage", {
            room: "general",
            text: "Hello everyone!"
        });
    }

    startApplication();
</script>
```

---

## Client Targeting API Matrix

Every target returns an asynchronous `TargetProxy` exposing `.send_async(event_name, payload)`:

| Target Proxy | Scope | Complexity | Example Use Case |
| :--- | :--- | :--- | :--- |
| `clients.all` | All active connections globally | `O(N)` local + Redis | System-wide maintenance alerts or announcements. |
| `clients.user(user_id)` | All tabs/devices of a specific user ID | **`O(1)` index lookup** | Direct order notifications or account status sync across devices. |
| `clients.users(user_ids)` | Multiple specific user IDs | `O(K)` index lookups | Group chat notifications sent to selected participant IDs. |
| `clients.group(name)` | All connections inside room `name` | **`O(1)` group index** | Room chat messages, live telemetry, or multiplayer game state. |
| `ctx.clients.caller` | Only the invoking connection ID | **`O(1)` socket check** | Single-tab action acknowledgments or immediate error responses. |
| `ctx.clients.others` | All connections except the caller | `O(N)` filtered | Broadcasting typing status without echoing back to the sender. |

---

## Advanced Capabilities

### Authentication & User ID Tracking
Pass an `auth` callback during `Hub` initialization to intercept and validate credentials (JWT headers, query tokens) before `101 Switching Protocols` completes:

```python
from fastapi import HTTPException
import jwt

async def verify_jwt(token: str = None):
    if not token:
        raise HTTPException(status_code=401, detail="Token required")
    claims = jwt.decode(token, "secret_key", algorithms=["HS256"])
    return claims  # FastSocket extracts claims["id"] or claims["sub"] automatically in O(1)

chat = Hub("/chat", auth=verify_jwt)
```

### Horizontal Scaling via Redis
Deploy across multiple server nodes, Gunicorn workers, or Kubernetes pods by attaching `RedisBackplane`:

```python
from fastsocket import Hub
from fastsocket.scaling.redis import RedisBackplane

backplane = RedisBackplane("redis://localhost:6379/0")
chat = Hub("/chat", backplane=backplane)
```

When any node calls `chat.clients.group("general").send_async(...)`, the payload is published via high-speed Redis Pub/Sub (`asyncio`), and every worker node dispatches locally in constant time.

---

## Included Reference Applications

FastSocket includes four production-grade example applications inside the `examples/` directory:

1. **SignalR JWT & Cookie Authentication Hub (`examples/jwt_chat/`)**: The flagship example showcasing built-in declarative `JwtAuth` (`cookie_name`, `header_name`, `query_param`), SignalR handshake wire protocol inspector, `@hub.on_connected` / `@hub.on_disconnected` hooks, role checks (`ctx.claims.get("role")`), and a stunning dark-mode SPA with multi-room chat & RPC completion diagnostics.
   - Run: `python -m uvicorn examples.jwt_chat.app:app --port 8000 --reload`
2. **Multi-Room Chat Application (`examples/chat/`)**: Demonstrates basic room switching (`ctx.leave` and `ctx.join`), live typing indicators (`clients.others`), online member counts, and persistent display names (`ctx.items`).
   - Run: `python -m uvicorn examples.chat.app:app --port 8001 --reload`
3. **Enterprise Control Center & Notifications (`examples/notifications/`)**: Demonstrates SignalR-style targeting (`clients.all` vs `clients.user(id)`), severity-based UI theming (`info`, `success`, `warning`, `error`), and live user list synchronization.
   - Run: `python -m uvicorn examples.notifications.app:app --port 8002 --reload`
4. **Multiplayer Typing Race Game (`examples/typing_race/`)**: Demonstrates custom game rooms (`#championship-final`), synchronized server-side countdown timers (`asyncio.create_task`), live WPM progress bar calculations, and rematch reset loops.
   - Run: `python -m uvicorn examples.typing_race.app:app --port 8003 --reload`

---

## Documentation Website

Full documentation is available online and can be built or served locally using **Material for MkDocs**:

- **Online Documentation**: [https://fastsocket.github.io/fastsocket/](https://fastsocket.github.io/fastsocket/)
- **Local Preview Command**:
  ```bash
  pip install -e .[docs]
  mkdocs serve
  ```

---

## Running the Test Suite

FastSocket includes 20 automated unit and integration tests verifying serialization, targeting lookups, heartbeat lifecycles, and Redis backplane synchronization:

```bash
pip install -e .[test,redis]
pytest -v tests/
```

---

## License

This project is licensed under the MIT License. See `LICENSE` for details.
