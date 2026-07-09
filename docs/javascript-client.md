# JavaScript Client API (`HubConnection`)

FastSocket provides a lightweight, zero-dependency JavaScript client (`fastsocket.js`) designed to mirror the standard SignalR Hub programming model on the browser.

---

## Including the Client Script

You can include `fastsocket.js` directly in your HTML or bundle it with your modern JavaScript build tool:

```html
<script src="/fastsocket.js"></script>
```

---

## 1. Initializing `HubConnection`

Create a new connection instance pointing to your server Hub route (`/chat`, `/notifications`, or `/racing`):

```javascript
// Connect with default settings
const connection = new HubConnection("/chat");

// Or pass query parameters such as JWT tokens
const userToken = localStorage.getItem("jwt_token");
const secureConnection = new HubConnection(`/chat?token=${encodeURIComponent(userToken)}`);
```

---

## 2. Registering Event Listeners (`connection.on`)

Register callbacks to handle events triggered from the server (`await chat.clients.*.send_async("EventName", payload)`):

```javascript
connection.on("ReceiveMessage", (data) => {
    console.log(`[#${data.room}] ${data.sender}: ${data.text}`);
    appendMessageToDOM(data);
});

connection.on("UserJoined", (data) => {
    console.log(`${data.username} joined room #${data.room}`);
});

connection.on("SystemAnnouncement", (data) => {
    alert(`System Alert: ${data.text}`);
});
```

---

## 3. Starting the Connection (`await connection.start()`)

Start the connection asynchronously. `await connection.start()` connects the underlying WebSocket, negotiates protocol parameters, and resolves only after the initial **handshake confirmation (`{"type": "handshake", "connection_id": "..."}`)** arrives from the server:

```javascript
async function startApplication() {
    try {
        await connection.start();
        console.log("Connected successfully with Unique ID:", connection.connectionId);
    } catch (err) {
        console.error("Failed to connect to FastSocket Hub:", err);
    }
}

startApplication();
```

---

## 4. Invoking Server Methods (`await connection.invoke(...)`)

Invoke server procedures registered via `@chat.method("MethodName")` asynchronously and await their return values:

```javascript
async function joinChatRoom(roomName, displayUser) {
    try {
        // Pass arguments directly; FastSocket binds them to Pydantic models/Python types
        const result = await connection.invoke("JoinRoom", roomName, displayUser);
        console.log("Join procedure result:", result);
    } catch (err) {
        console.error("Error during invocation:", err.message);
    }
}

async function sendTextMessage(roomName, messageText) {
    await connection.invoke("SendMessage", roomName, {
        user: "Alice",
        text: messageText
    });
}
```

---

## 5. Automatic Heartbeats & Reconnection

The `HubConnection` client automatically manages connection health and network interruptions:

1. **Ping/Pong Acknowledgments**: When the server transmits heartbeat frames (`{"type": "ping"}`), the client automatically responds with pong frames (`{"type": "pong"}`) without triggering application event listeners.
2. **Exponential Backoff Reconnection**: If the underlying WebSocket closes abruptly due to network dropouts or server restart, `HubConnection` automatically enters a reconnection loop with exponential backoff ($1.5^k \text{ seconds}$).
3. **Automatic Group Restoration**: Upon reconnection, the client automatically passes its previous `connection_id` and active `reconnect_groups` query parameter across the handshake, allowing the server (`ConnectionManager.restore_session(...)`) to re-enroll the socket into all previous rooms instantly without data loss.
