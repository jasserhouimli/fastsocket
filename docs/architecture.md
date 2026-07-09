# FastSocket Architecture & Performance

FastSocket is architected to guarantee deterministic `O(1)` performance for state and routing operations, making it suitable for high-concurrency production deployments.

---

## Core Components & Complexity

```
       +-------------------------------------------------------------+
       |                         FastSocket Hub                      |
       |  +---------------------+           +---------------------+  |
       |  |     Dispatcher      |           |  ConnectionManager  |  |
       |  | - Method Map (O(1)) |           | - Connections (O(1))|  |
       |  | - Pydantic Binder   |           | - UserManager (O(1))|  |
       |  | - Middleware Chain  |           | - GroupManager(O(1))|  |
       |  +---------------------+           +---------------------+  |
       +-------------------------------------------------------------+
                                      |
                         +-------------------------+
                         |     RedisBackplane      |
                         |  (Pub/Sub Scale-Out)    |
                         +-------------------------+
```

### 1. `ConnectionManager` (`O(1)` Lookup)
Stores active `Connection` objects in `self._connections: Dict[str, Connection]`.
- Adding/removing/looking up a connection by ID (`conn_id`): **`O(1)` time complexity**.

### 2. `UserManager` (`O(1)` Multi-Connection Lookup)
A single authenticated user can connect from multiple devices or browser tabs simultaneously (`user_id -> Set[Connection]`).
- `self._users: Dict[str, User]` stores multi-connection `User` models (`user.connections`).
- Looking up all active connections for `user_12345` via `manager.users.get_connections("user_12345")`: **`O(1)` time complexity**.

### 3. `GroupManager` (`O(1)` Group Membership)
Maintains bidirectional mappings between groups and connections:
- `self._groups: Dict[str, Group]` (`group.connections: Set[Connection]`).
- `Connection.groups: Set[str]` tracks the groups a specific connection belongs to.
- Checking membership, joining, leaving, or retrieving all connections inside `#general`: **`O(1)` time complexity**.

### 4. `Dispatcher` (`O(1)` Method Lookup)
Methods registered via `@hub.method("SendMessage")` are stored in `self._methods: Dict[str, MethodSignature]`.
- When an `invoke` message arrives (`{"method": "SendMessage"}`), handler resolution takes **`O(1)` time complexity**.

### 5. `TargetProxy` (`O(n)` Local & Distributed Broadcast)
When `.send_async(...)` is invoked on `.all`, `.group()`, or `.user()`:
- Local connections matching the target receive the event concurrently via `asyncio.gather(*tasks)`. Broadcasting to $N$ targets takes **`O(N)` time complexity**.
- If `RedisBackplane` is configured, the event payload is serialized once and published via Redis Pub/Sub to all remote server instances, where each node dispatches locally in `O(N_node)` time.

---

## Heartbeat & Automatic Reconnect Protocol

1. **Ping/Pong Heartbeats**: The `HeartbeatManager` runs an async background task checking connection timestamps against `ping_timeout`. If a client becomes unresponsive or drops off the network, the server sends close code `1001 (Going Away)` and immediately reclaims `O(1)` state memory.
2. **Client-Side Exponential Backoff**: The JavaScript client (`HubConnection`) detects abrupt disconnection (`readyState !== 1`) and automatically retries connection (`start()`) with exponential backoff ($1.5^k \text{ seconds}$).
3. **Session Restoration**: When reconnecting, `HubConnection` passes `?connection_id=...&reconnect_groups=...` across the handshake query parameters, allowing `ConnectionManager.restore_session(...)` to re-enroll the connection into its previous groups instantly without data loss.
