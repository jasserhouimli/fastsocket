# Authentication & JWT Integration

FastSocket provides a secure, flexible authentication pipeline that validates credentials directly during the initial WebSocket handshake (`101 Switching Protocols`), ensuring unauthorized clients are rejected before consuming server resources or entering your procedure dispatcher.

---

## The Handshake Authentication Pipeline

When a client initiates a WebSocket connection (`new HubConnection("/chat?token=...")`), FastSocket intercepts the connection in `_handle_websocket` before reading any real-time JSON frames:

1. **Invoke `auth` Callback**: FastSocket executes your registered callback function (`auth=verify_jwt`).
2. **Signature Inspection**: The parameter names of your callback are inspected (`token`, `websocket`, `headers`, `cookies`, `query_params`) and injected automatically.
3. **Rejection or Acceptance**:
   - If the callback raises an exception (`HTTPException`, `ValueError`, `PyJWTError`), FastSocket closes the connection immediately (`1008 Policy Violation` / `Unauthorized`).
   - If successful, the returned user object or dictionary is inspected by `extract_user_id(resolved_user)` (`O(1)` extraction).
4. **UserManager Enrollment**: The connection ID (`connection.id`) is enrolled into `UserManager._users[user_id]`.

---

## Complete JWT Authentication Guide

Here is a complete, production-ready implementation using `PyJWT` and `FastAPI` dependency injection:

### 1. Server Configuration (`app.py`)

```python
import jwt
from typing import Dict, Any, Optional
from fastapi import FastAPI, HTTPException, Depends
from fastsocket import Hub, Context

JWT_SECRET_KEY = "your-secure-256-bit-secret"
JWT_ALGORITHM = "HS256"

app = FastAPI(title="Secure FastSocket Application")

# --- 1. Define the WebSocket Handshake Auth Callback ---
async def verify_websocket_jwt(token: Optional[str] = None) -> Dict[str, Any]:
    """
    Executed once during initial WebSocket connection establishment.
    Inspects ?token=... query parameter or Authorization: Bearer header.
    """
    if not token:
        raise HTTPException(status_code=401, detail="Authentication token required")
    
    try:
        # Decode token and verify expiration
        claims = jwt.decode(token, JWT_SECRET_KEY, algorithms=[JWT_ALGORITHM])
        return claims  # Returned claims must contain an 'id' or 'sub' key
    except jwt.ExpiredSignatureError:
        raise HTTPException(status_code=401, detail="Token expired")
    except jwt.InvalidTokenError:
        raise HTTPException(status_code=401, detail="Invalid token signature")

# --- 2. Initialize Hub with Auth Callback ---
chat = Hub("/chat", auth=verify_websocket_jwt)
app.include_hub(chat)

# --- 3. Access Authenticated Claims inside Hub Methods ---
@chat.method("GetMyProfile")
async def get_my_profile(ctx: Context):
    # Access extracted string ID directly (O(1))
    user_id = ctx.connection.user_id
    
    # Access full decoded JWT claims dictionary (O(1) from connection memory)
    claims = getattr(ctx.connection, "_auth_user", {})
    
    return {
        "status": "authenticated",
        "user_id": user_id,
        "username": claims.get("username", "Unknown"),
        "role": claims.get("role", "member")
    }

# --- 4. Restrict Sensitive Methods by Role ---
@chat.method("AdminBanUser")
async def admin_ban_user(ctx: Context, target_user_id: str):
    claims = getattr(ctx.connection, "_auth_user", {})
    if claims.get("role") != "admin":
        return {"error": "Unauthorized: Admin privileges required"}
    
    # Disconnect all active tabs/devices belonging to target_user_id
    target_connections = chat.users.get_connections(target_user_id)
    for conn in target_connections:
        await conn.send_json({"type": "error", "error": "You have been banned."})
        await conn.websocket.close(code=1008, reason="Banned by administrator")
        chat.manager.disconnect(conn)
        
    return {"status": "banned", "target": target_user_id}
```

---

### 2. Client-Side JWT Connection (`fastsocket.js`)

On the frontend, pass the retrieved JWT token inside the URL connection string or configuration options:

```html
<script src="/fastsocket.js"></script>
<script>
    // Retrieve stored JWT from localStorage after user login
    const userToken = localStorage.getItem("jwt_token");

    // Pass token directly into the query parameters during handshake
    const connection = new HubConnection(`/chat?token=${encodeURIComponent(userToken)}`);

    async function connectToHub() {
        try {
            await connection.start();
            console.log("Authenticated successfully with Connection ID:", connection.connectionId);

            // Invoke protected method
            const profile = await connection.invoke("GetMyProfile");
            console.log("User Profile:", profile);
        } catch (error) {
            console.error("Handshake failed:", error);
        }
    }

    connectToHub();
</script>
```

---

## Automatic User ID Extraction Rules

When `verify_websocket_jwt` returns your object (`resolved_user`), `fastsocket.auth.extract_user_id(resolved_user)` automatically determines the `user_id` string using the following priority order:

1. **Pydantic / SQLAlchemy Models (`user.id`)**: If `hasattr(resolved_user, "id")`, returns `str(resolved_user.id)`.
2. **Dictionary Key (`resolved_user["id"]`)**: If `isinstance(resolved_user, dict)` and `"id"` is present (`{"id": "user_991"}`), returns `str(resolved_user["id"])`.
3. **Dictionary Subject Key (`resolved_user["sub"]`)**: Standard OAuth/JWT subject claims (`{"sub": "user_991"}`).
4. **Direct String / Integer**: If the callback returns `"user_991"` directly, returns `"user_991"`.

Once extracted, all open connections sharing that string ID are accessible via `chat.clients.user(user_id)`.
