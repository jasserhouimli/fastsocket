# Client Targeting API

FastSocket provides a comprehensive, SignalR-inspired targeting API (`clients.*`) that allows you to dispatch real-time events to specific connections, users, or rooms in deterministic `O(1)` time complexity.

---

## Overview of Targeting Proxies

Whether accessed via the global `Hub.clients` instance or the method execution `ctx.clients`, every target returns a `TargetProxy` object exposing asynchronous `.send_async(event_name, *args)` execution.

| Target Proxy | Description | Complexity |
| :--- | :--- | :--- |
| `clients.all` | Broadcasts the event payload to every active connection connected to the Hub. | `O(N)` local + Redis |
| `clients.user(user_id)` | Broadcasts to all active browser tabs and devices logged in as `user_id`. | `O(1)` index lookup |
| `clients.users(user_ids)` | Broadcasts to multiple specific `user_id` accounts simultaneously. | `O(K)` index lookups |
| `clients.group(name)` | Broadcasts to every connection currently enrolled in room/group `name`. | `O(1)` group index |
| `clients.groups(names)` | Broadcasts across multiple group names simultaneously. | `O(K)` group indices |
| `clients.connection(id)`| Sends directly to a single, specific WebSocket `connection_id`. | `O(1)` direct lookup |
| `ctx.clients.caller` | Sends directly to the exact connection (`connection_id`) that invoked the current method. | `O(1)` direct lookup |
| `ctx.clients.others` | Broadcasts to every active connection **except** the invoking caller. | `O(N)` filtered |

---

## Usage Examples

### 1. Broadcasting to All Connected Clients (`clients.all`)

Used for global system announcements, maintenance alerts, or sitewide counter updates:

```python
@chat.method("SystemBroadcast")
async def system_broadcast(ctx: Context, message: str):
    await chat.clients.all.send_async("SystemAnnouncement", {
        "text": message,
        "timestamp": time.time()
    })
```

---

### 2. Single-Socket Caller vs. User Multi-Device Targeting

Understanding the difference between `.caller` and `.user(id)` is critical for building multi-device web applications:

```python
@chat.method("MarkNotificationRead")
async def mark_read(ctx: Context, notif_id: str):
    # Option A: Reply ONLY to the exact tab/socket that clicked the button
    await ctx.clients.caller.send_async("NotifReadAck", {"id": notif_id})

    # Option B: Broadcast to ALL active tabs across the user's laptop and phone
    if ctx.connection.user_id:
        await ctx.clients.user(ctx.connection.user_id).send_async("NotifReadSync", {"id": notif_id})
```

---

### 3. Room & Group Management (`clients.group`)

Connections can join or leave named groups dynamically using `ctx.join(room)` and `ctx.leave(room)`. Group membership is tracked in memory in `O(1)` time:

```python
@chat.method("JoinRoom")
async def join_room(ctx: Context, room_name: str):
    # Enroll the active connection into the target room
    await ctx.join(room_name)

    # Notify all other members currently in that room
    await chat.clients.group(room_name).send_async("UserEntered", {
        "username": ctx.items.get("username", "Anonymous"),
        "room": room_name
    })

@chat.method("LeaveRoom")
async def leave_room(ctx: Context, room_name: str):
    await ctx.leave(room_name)
    await chat.clients.group(room_name).send_async("UserLeft", {
        "username": ctx.items.get("username", "Anonymous")
    })
```

---

### 4. Triggering Real-Time Events from REST Routes (`clients.user`)

Because FastSocket indexes user connections directly in `ConnectionManager.users`, you can trigger real-time WebSocket pushes right inside your standard FastAPI REST HTTP endpoints (`POST /api/...`):

```python
from fastapi import APIRouter, HTTPException
from pydantic import BaseModel

router = APIRouter()

class OrderPaidRequest(BaseModel):
    order_id: str
    user_id: str
    amount: float

@router.post("/api/webhooks/payment")
async def payment_webhook(payload: OrderPaidRequest):
    # Instantly push payment confirmation to all active browser tabs belonging to user_id
    await chat.clients.user(payload.user_id).send_async("PaymentConfirmed", {
        "order_id": payload.order_id,
        "amount": payload.amount
    })
    return {"status": "ok", "targeted_user": payload.user_id}
```
