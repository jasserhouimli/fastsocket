# FastSocket Documentation

**FastSocket** is a high-performance, real-time framework designed specifically for **FastAPI**, inspired by the developer-friendly **SignalR** Hub programming model.

---

## Why FastSocket?

While raw WebSockets in FastAPI require repetitive boilerplate for connection management, heartbeats, authentication, group tracking, and message serialization, FastSocket removes the friction and introduces an intuitive, `O(1)` SignalR-style architecture.

### Key Features

1. **SignalR Hub Programming Model**: Register real-time methods via clean decorators (`@chat.method("SendMessage")`). Clients invoke server methods (`await connection.invoke(...)`) and servers trigger client events (`await clients.group("general").send_async(...)`).
2. **True O(1) Lookups & Targeting**: Built on indexed hash maps (`UserManager`, `GroupManager`, `ConnectionManager`), ensuring `O(1)` connection, user, group, and method lookups -- regardless of whether you have 10 or 100,000 active connections.
3. **Deep FastAPI & Pydantic Integration**: Mount directly via `app.include_hub(chat)`. Enjoy automatic Pydantic model validation, parameter binding, and full support for FastAPI dependency injection (`Depends(get_db)`).
4. **SignalR-Like Client Targeting API**:
   - `clients.all`: Broadcast to all connected clients.
   - `clients.user(user_id)`: Send to all active browser tabs/connections belonging to a specific authenticated user (`O(1)`).
   - `clients.group(group_name)`: Send to all members of a group (`O(1)` lookup).
   - `clients.caller` & `clients.others`: Target the caller of the current method or everyone else.
5. **Horizontal Scaling via Redis Pub/Sub**: Drop in `RedisBackplane` to scale across multiple server instances effortlessly without changing a single line of your application code.
6. **Robust Heartbeat & Reconnection**: Automatic ping/pong heartbeats (`HeartbeatManager`) keep connections alive and prune dead sockets (`1001 Going Away`). The JavaScript client (`HubConnection`) automatically reconnects and restores session/group memberships.

---

## Quick Navigation

- [Getting Started](getting-started.md): Installation, first Hub, and browser client setup.
- [Architecture & Performance](architecture.md): Deep dive into `O(1)` managers, connection state, and the Redis backplane.
