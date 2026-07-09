# Context & State Management (`ctx`)

Every procedure invocation registered via `@hub.method(...)` receives a rich execution context object `ctx: Context` as its first argument. The `Context` object acts as the primary gateway to connection metadata, session dictionary items, group membership management, and targeting proxies.

---

## The `Context` Object Structure

```python
class Context:
    connection: Connection   # The active WebSocket Connection instance
    hub: Hub                 # Reference to the parent Hub instance
    items: Dict[str, Any]    # Persistent per-connection state dictionary
    services: Dict[str, Any] # Injected external services or dependencies
```

---

## 1. Per-Connection Session Persistence (`ctx.items`)

Unlike stateless HTTP requests where each request starts with a blank memory slate, a single WebSocket `Connection` stays alive across dozens or hundreds of procedure invocations.

`ctx.items` references the underlying `connection.items` dictionary (`O(1)` memory reference). Any key/value pair stored in `ctx.items` during one procedure call is **instantly available** in all subsequent procedure calls from that same connection:

```python
@chat.method("JoinRoom")
async def join_room(ctx: Context, room: str, username: str):
    # Leave previous room if stored in connection memory
    previous_room = ctx.items.get("room")
    if previous_room:
        await ctx.leave(previous_room)

    # Persist room and username onto connection state
    ctx.items["room"] = room
    ctx.items["username"] = username
    await ctx.join(room)
    return {"status": "joined", "room": room}

@chat.method("SendMessage")
async def send_message(ctx: Context, text: str):
    # Retrieve persisted session metadata without needing client retransmission
    username = ctx.items.get("username", "Anonymous")
    room = ctx.items.get("room", "general")

    await chat.clients.group(room).send_async("ReceiveMessage", {
        "sender": username,
        "text": text,
        "room": room
    })
    return {"status": "sent"}
```

---

## 2. Group Management (`ctx.join` & `ctx.leave`)

The `Context` object exposes asynchronous helper methods for managing room and group memberships:

- `await ctx.join(group_name: str)`: Enrolls `ctx.connection` into `GroupManager._groups[group_name]`. Adds `group_name` to `connection.groups`. (`O(1)` time complexity).
- `await ctx.leave(group_name: str)`: Removes `ctx.connection` from the target group (`O(1)` time complexity).

Group enrollments are automatically tracked and restored upon reconnection if the client passes `reconnect_groups=...` in the handshake query parameters.

---

## 3. Aborting Invocations (`ctx.abort`)

If a method invocation violates a business rule, rate limit, or security constraint, you can abort the procedure immediately by raising `AbortInvocation` or calling `ctx.abort(...)`:

```python
import time
from fastsocket.context import AbortInvocation

@chat.method("SendUrgentAlert")
async def send_urgent_alert(ctx: Context, message: str):
    # Rate limit check: 2 seconds cooldown per socket
    last_alert = ctx.items.get("last_alert_time", 0)
    if time.time() - last_alert < 2.0:
        # Abort the procedure immediately
        raise AbortInvocation("You are sending alerts too quickly. Please wait.")

    ctx.items["last_alert_time"] = time.time()
    await chat.clients.all.send_async("UrgentAlert", {"message": message})
```

---

## 4. Accessing Resolved User Profiles (`ctx.user`)

If authentication was configured during Hub initialization (`Hub(..., auth=verify_fn)`), the resolved user claims or object can be accessed directly inside `ctx`:

- `ctx.connection.user_id`: Returns the extracted string user ID (`Optional[str]`).
- `ctx.user`: Returns the complete object or dictionary resolved by your `auth` function (`_auth_user`).

```python
@chat.method("GetAccountBalance")
async def get_balance(ctx: Context):
    if not ctx.connection.user_id:
        raise AbortInvocation("User not authenticated")

    # Access resolved JWT claims dict (`{"id": "user_991", "tier": "gold"}`)
    claims = getattr(ctx.connection, "_auth_user", {})
    
    return {
        "user_id": ctx.connection.user_id,
        "tier": claims.get("tier", "standard"),
        "balance": 150.00
    }
```
