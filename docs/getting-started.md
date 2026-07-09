# Getting Started with FastSocket

This guide walks you through building your first real-time application using FastSocket and FastAPI.

---

## 1. Backend Setup (`app.py`)

Create a `Hub` instance, register methods using `@hub.method()`, and mount it on your `FastAPI` application using `app.include_hub()`.

```python
from fastapi import FastAPI, Depends
from fastsocket import Hub, Context
from pydantic import BaseModel

app = FastAPI()

# 1. Create a Hub at route /chat
chat = Hub("/chat")
app.include_hub(chat)

class MessageRequest(BaseModel):
    user: str
    text: str

# 2. Register real-time methods callable from the browser
@chat.method("JoinRoom")
async def join_room(ctx: Context, room: str):
    await ctx.join(room)
    await chat.clients.group(room).send_async("UserJoined", {"user": ctx.user or "Guest", "room": room})
    return {"status": "joined", "room": room}

@chat.method("SendMessage")
async def send_message(ctx: Context, room: str, req: MessageRequest):
    # Broadcast to all users inside the group
    await chat.clients.group(room).send_async("ReceiveMessage", {
        "sender": req.user,
        "text": req.text,
        "room": room
    })
    return {"status": "sent"}
```

---

## 2. Frontend Setup (`index.html`)

Include `fastsocket.js` and connect via `HubConnection`. The API mirrors SignalR exactly:

```html
<script src="/fastsocket.js"></script>
<script>
    const connection = new HubConnection("/chat");

    // Listen for events from the server
    connection.on("ReceiveMessage", data => {
        console.log(`[#${data.room}] ${data.sender}: ${data.text}`);
    });

    connection.on("UserJoined", data => {
        console.log(`${data.user} joined #${data.room}`);
    });

    // Start connection and invoke methods
    async function start() {
        await connection.start();
        console.log("Connected to FastSocket Hub!");

        // Join room and check return value
        const res = await connection.invoke("JoinRoom", "general");
        console.log("Join result:", res);

        // Send a message
        await connection.invoke("SendMessage", "general", {
            user: "Ahmed",
            text: "Hello everyone!"
        });
    }

    start();
</script>
```

---

## 3. Advanced Capabilities

### Authentication & User ID Tracking

Pass an `auth` function to `Hub` to resolve the user identity (`user_id`) during the initial WebSocket handshake:

```python
def verify_token(token: str = None):
    if not token or token != "secret-api-key":
        raise ValueError("Invalid auth token")
    return "user_12345"

secure_hub = Hub("/secure", auth=verify_token)
```

Target all active tabs of a specific user in `O(1)` time:
```python
await secure_hub.clients.user("user_12345").send_async("Alert", "Security check passed")
```

### FastAPI Dependency Injection

Use standard FastAPI `Depends()` inside your Hub methods:
```python
def get_db():
    return DatabaseConnection("sqlite://memory")

@chat.method("SaveLog")
async def save_log(ctx: Context, text: str, db = Depends(get_db)):
    db.execute("INSERT INTO logs (text) VALUES (?)", (text,))
```
