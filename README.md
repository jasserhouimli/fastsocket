# FastSocket

FastSocket is a high-performance, real-time web communication framework designed specifically for Python and FastAPI. It introduces the developer-friendly SignalR Hub programming model to the Python asynchronous ecosystem, replacing repetitive, boilerplate-heavy WebSocket management with an intuitive, O(1) targeted messaging architecture.

---

## Why FastSocket?

When building real-time applications using raw WebSockets in FastAPI, developers typically spend significant time reimplementing infrastructure: tracking active sockets, managing room and group memberships, writing ping/pong heartbeats, handling disconnection and state recovery, parsing JSON payloads, and scaling across multiple server instances.

FastSocket solves these problems out of the box while maintaining strict architectural disciplines:

1. SignalR Hub Programming Model: Register server-side real-time methods using clean decorators (`@chat.method("SendMessage")`). Clients invoke server procedures asynchronously (`await connection.invoke(...)`), and the server triggers client-side event handlers directly (`await clients.group("general").send_async(...)`).
2. Guaranteed O(1) Lookups and Targeting: Built on custom-indexed hash maps (`ConnectionManager`, `UserManager`, and `GroupManager`), ensuring constant-time O(1) connection, user, group, and method lookups regardless of whether you have 10 or 100,000 active sockets.
3. Deep FastAPI and Pydantic Integration: Mount directly onto any FastAPI application (`app.include_hub(chat)`). Enjoy automatic Pydantic data validation, type coercion, and full compatibility with FastAPI dependency injection (`Depends(get_current_user)`).
4. SignalR-Style Client Targeting API:
   - `clients.all`: Broadcast messages to every connected client across the system.
   - `clients.user(user_id)`: Send messages to all active connections or tabs belonging to a specific authenticated user in O(1) time.
   - `clients.group(group_name)`: Broadcast to all members of a group or room.
   - `clients.caller` and `clients.others`: Target the initiator of the current procedure or everyone except the initiator.
5. Horizontal Scaling via Redis Pub/Sub: Scale seamlessly across multiple workers or servers by dropping in `RedisBackplane` without modifying your application logic.
6. Handshake Synchronization and Session State: Client and server perform an immediate connection handshake upon connection establishment. A unique `connection_id` is verified across both ends before processing begins, ensuring reliable session identification and state inheritance.

---

## Installation

You can install FastSocket directly from source or via pip once published:

```bash
pip install fastsocket
```

For distributed horizontal scaling across multiple servers, install with Redis support:

```bash
pip install "fastsocket[redis]"
```

---

## Quickstart Guide

Here is a complete, production-ready example demonstrating how to build a real-time chat room using FastSocket and FastAPI.

### Server Implementation (`app.py`)

```python
import uvicorn
from fastapi import FastAPI, Depends
from pydantic import BaseModel
from fastsocket import Hub, Context

app = FastAPI(title="FastSocket Hub Application")
chat = Hub("/chat")
app.include_hub(chat)


class ChatMessage(BaseModel):
    room: str
    message: str


@chat.method("JoinRoom")
async def join_room(ctx: Context, room: str, username: str):
    # Leave any previous room
    current_room = ctx.items.get("room")
    if current_room:
        await ctx.leave(current_room)
        await chat.clients.group(current_room).send_async("UserLeft", {
            "username": ctx.items.get("username", "Anonymous"),
            "room": current_room
        })

    # Save state in connection context items (persists across method invocations)
    ctx.items["room"] = room
    ctx.items["username"] = username
    await ctx.join(room)

    # Notify all users currently inside the target room
    await chat.clients.group(room).send_async("UserJoined", {
        "username": username,
        "room": room
    })
    return {"status": "joined", "room": room}


@chat.method("SendMessage")
async def send_message(ctx: Context, payload: ChatMessage):
    username = ctx.items.get("username", "Anonymous")
    await chat.clients.group(payload.room).send_async("ReceiveMessage", {
        "user": username,
        "message": payload.message,
        "room": payload.room
    })
    return {"status": "sent"}


if __name__ == "__main__":
    uvicorn.run("app:app", host="0.0.0.0", port=8000, reload=True)
```

### Client Implementation (`index.html` + JavaScript)

Include our standalone, zero-dependency JavaScript client (`fastsocket.js`) on your frontend:

```html
<!DOCTYPE html>
<html>
<head>
    <title>FastSocket Client</title>
</head>
<body>
    <div id="messages"></div>
    <input type="text" id="msgInput" placeholder="Enter message..." />
    <button onclick="sendMsg()">Send</button>

    <script src="/fastsocket.js"></script>
    <script>
        const connection = new HubConnection("/chat");

        // Listen for events sent from the server
        connection.on("ReceiveMessage", (data) => {
            const div = document.createElement("div");
            div.textContent = `[${data.user}]: ${data.message}`;
            document.getElementById("messages").appendChild(div);
        });

        connection.on("UserJoined", (data) => {
            const div = document.createElement("div");
            div.textContent = `[System]: ${data.username} joined #${data.room}`;
            document.getElementById("messages").appendChild(div);
        });

        async function startApp() {
            // Await connection start to guarantee handshake completion and ID synchronization
            await connection.start();
            console.log("Connected with Unique ID:", connection.connectionId);

            await connection.invoke("JoinRoom", "general", "Alice");
        }

        async function sendMsg() {
            const input = document.getElementById("msgInput");
            if (!input.value.trim()) return;

            await connection.invoke("SendMessage", {
                room: "general",
                message: input.value.trim()
            });
            input.value = "";
        }

        startApp();
    </script>
</body>
</html>
```

---

## Architectural Deep Dive

### 1. Constant-Time O(1) Lookups
Unlike systems that iterate through arrays or sets to locate specific users or sockets (`O(N)` complexity), FastSocket manages every active resource using dedicated hash table structures:
- `ConnectionManager`: Maps connection IDs (`connection.id`) directly to live socket instances (`O(1)`).
- `UserManager`: Maps user IDs to sets of connection IDs (`O(1)`), allowing single users with multiple active devices or browser tabs to be targeted instantly.
- `GroupManager`: Maps room names to sets of connection IDs (`O(1)`), enabling ultra-low latency group broadcasting.

### 2. Handshake and Session Synchronization
When a client instantiates `new HubConnection(url, { connectionId: "custom_id" })`, the connection ID is negotiated immediately during the initial WebSocket handshake query parameter (`?connection_id=...`).
The server accepts the socket, verifies or registers the ID, and immediately dispatches a JSON acknowledgment:
```json
{
  "type": "handshake",
  "connection_id": "fs_8a99d21e_abc123"
}
```
Client calls to `await connection.start()` resolve only after this acknowledgment frame arrives, eliminating race conditions where code attempts to log or display `connection.connectionId` before the server has registered the socket.

### 3. Context Persistence Across Invocations
Each incoming WebSocket message triggers a procedure invocation on the server. FastSocket passes a rich `Context` object into every method (`ctx: Context`).
`Context.items` inherits directly from the underlying `Connection.items` dictionary (`O(1)` reference). Any authentication tokens, user IDs, or active room names saved inside `ctx.items["username"] = "Alice"` are persisted for the entire lifetime of that WebSocket connection across all future client method invocations.

### 4. Dependency Injection & Middleware
FastSocket integrates seamlessly with FastAPI dependency injection (`Depends`). You can validate JWT headers, fetch database sessions from SQLAlchemy or SQLModel, and apply global middleware before methods execute:

```python
from fastapi import Header, HTTPException

async def verify_auth_token(authorization: str = Header(None)):
    if not authorization or not authorization.startswith("Bearer "):
        raise HTTPException(status_code=401, detail="Missing or invalid token")
    return authorization.split(" ")[1]

@chat.method("SecureAction")
async def secure_action(ctx: Context, token: str = Depends(verify_auth_token)):
    return {"status": "authorized", "token": token}
```

### 5. Automatic Heartbeat and Connection Pruning
Every `Hub` runs an asynchronous background `HeartbeatManager` task. The server periodically transmits ping frames (`{"type": "ping"}`) to clients and expects pong acknowledgments (`{"type": "pong"}`).
If a client suffers an ungraceful network disconnection or stops responding within `timeout_seconds`, the server closes the socket (`1001 Going Away`), removes all associated user and group memberships from memory (`O(1)` clean up), and prevents memory leaks.
On the client side, `HubConnection` detects dropouts and implements exponential backoff reconnection, automatically rejoining active groups once connectivity is restored.

### 6. Horizontal Scaling with Redis Backplane
When deploying your application across multiple worker processes or physical nodes (such as with Gunicorn or Kubernetes pods), memory structures are isolated per process.
FastSocket provides a zero-config `RedisBackplane` that synchronizes broadcasts across nodes via Redis Pub/Sub:

```python
from fastsocket import Hub
from fastsocket.scaling.redis import RedisBackplane

backplane = RedisBackplane("redis://localhost:6379/0")
chat = Hub("/chat", backplane=backplane)
```

When an instance calls `await chat.clients.group("general").send_async("ReceiveMessage", payload)`, the message is published to the Redis channel `fastsocket:backplane:channel`. Every active server node receives the event instantly and routes it in `O(1)` time to local connections belonging to that group.

---

## Included Examples

We provide three complete, beautifully designed reference applications inside the `examples/` directory:

1. Real-Time Chat Room (`examples/chat/`)
   - Features: Multi-room switching (`#general`, `#tech-talk`, `#random-lounge`), live typing indicators, online member counts, user join/leave announcements, and persistent display names.
   - Run command: `python -m uvicorn examples.chat.app:app --port 8000 --reload`

2. Live Control Center & Notifications (`examples/notifications/`)
   - Features: SignalR-style targeting panel. Dispatch real-time notifications with configurable severity levels (`info`, `success`, `warning`, `error`) either broadcast to all users or directly targeted to specific connection IDs (`O(1)` user targeting).
   - Run command: `python -m uvicorn examples.notifications.app:app --port 8001 --reload`

3. Multiplayer Typing Race (`examples/typing_race/`)
   - Features: Create custom race tracks (`#championship-final`), synchronized server-side countdown timers, live WPM/progress tracking bar charts, and instant rematch controls.
   - Run command: `python -m uvicorn examples.typing_race.app:app --port 8002 --reload`

---

## Running the Test Suite

FastSocket includes a comprehensive, automated test suite covering serialization, connection lifecycles, authentication rejection, dependency injection chains, group targeting, heartbeats, and distributed Redis broadcasting.

Run the test suite using `pytest`:

```bash
python -m pytest -v tests/
```

---

## License

This project is licensed under the MIT License. See the `LICENSE` file for details.
