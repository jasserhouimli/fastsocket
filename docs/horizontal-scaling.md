# Horizontal Scaling with Redis Backplane

When deploying a real-time web application to production across multiple server processes (such as Gunicorn multiple workers, Uvicorn clusters, or Kubernetes pod replicas), memory structures (`ConnectionManager`, `UserManager`, `GroupManager`) are isolated to each individual server instance.

To synchronize real-time broadcasts seamlessly across all server instances without changing your application code, FastSocket includes a drop-in **Redis Backplane (`RedisBackplane`)** built on high-throughput asynchronous Redis Pub/Sub (`redis-py` / `asyncio`).

---

## How Distributed Broadcasting Works

```
                        [ Redis Pub/Sub Cluster ]
                     (Channel: fastsocket:backplane)
                              /           \
                             /             \
             PUBLISH event  /               \ SUBSCRIBE & Dispatch
                           /                 \
                  +---------------+   +---------------+
                  | Server Node A |   | Server Node B |
                  | (Uvicorn #1)  |   | (Uvicorn #2)  |
                  +---------------+   +---------------+
                     |         |         |         |
                  [User 1]  [User 2]  [User 1]  [User 3]
                   (Tab 1)  (Tab 1)    (Tab 2)  (Tab 1)
```

When any server instance executes a distributed target (`await chat.clients.group("general").send_async("ReceiveMessage", payload)`):
1. **Local Dispatch**: The initiating server node (`Node A`) routes the message instantly to all matching local connections in memory (`O(N_local)`).
2. **Backplane Publish**: Simultaneously, `Node A` serializes the payload and publishes an envelope (`{"target_type": "group", "target_ids": "general", "event_name": "ReceiveMessage", ...}`) to the Redis channel `fastsocket:backplane:channel`.
3. **Cluster Subscribe & Route**: Every other active server node (`Node B`, `Node C`) receives the Redis Pub/Sub frame within milliseconds. Each node inspects `target_type` and routes the event directly to its own local `ConnectionManager` indices (`O(1)` local index resolution).

---

## Configuration & Deployment Guide

### 1. Installing Redis Dependencies

Ensure `fastsocket` is installed with Redis backplane support:

```bash
pip install "fastsocket[redis]"
```

---

### 2. Attaching `RedisBackplane` to Your Hub

Attach the `RedisBackplane` directly to your `Hub` during startup:

```python
import os
import uvicorn
from fastapi import FastAPI
from fastsocket import Hub
from fastsocket.scaling.redis import RedisBackplane

app = FastAPI(title="Distributed FastSocket Cluster")

# Retrieve Redis URL from environment variables (defaults to local Redis)
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")

# 1. Initialize RedisBackplane with optional channel name
backplane = RedisBackplane(
    url=REDIS_URL,
    channel="fastsocket:backplane:channel"
)

# 2. Attach backplane to Hub initialization
chat = Hub("/chat", backplane=backplane)
app.include_hub(chat)

@chat.method("SendMessage")
async def send_message(ctx, room: str, text: str):
    # This single call now routes across all Uvicorn workers automatically!
    await chat.clients.group(room).send_async("ReceiveMessage", {
        "user": ctx.items.get("username", "Anonymous"),
        "text": text,
        "room": room
    })
    return {"status": "broadcasted"}
```

---

### 3. Running Multi-Worker Clusters Locally

You can test distributed scaling immediately on your local machine using multiple Uvicorn ports or multi-worker mode:

#### Option A: Running Two Independent Server Instances
Run two terminals simultaneously connected to the same local Redis instance:
```bash
# Terminal 1: Port 8001
python -m uvicorn app:app --host 127.0.0.1 --port 8001

# Terminal 2: Port 8002
python -m uvicorn app:app --host 127.0.0.1 --port 8002
```
When a browser client connected to Port `8001` calls `SendMessage` in group `#general`, browser clients connected to Port `8002` inside `#general` receive the exact same `ReceiveMessage` event instantly!

---

## Automatic Lifecycle Management (`startup` & `shutdown`)

When you mount your `Hub` onto a FastAPI application using `app.include_hub(chat)`, FastSocket automatically registers `startup` and `shutdown` event handlers (`app.on_event("startup")` and `app.on_event("shutdown")`) on your FastAPI application:
- On **`startup`**: `RedisBackplane.start()` establishes asynchronous connections to Redis and spawns the background listener loop (`asyncio.create_task`).
- On **`shutdown`**: `RedisBackplane.stop()` cancels the listener loop gracefully and closes all Redis socket pools (`redis.close()`), preventing connection leaks during redeployments.
