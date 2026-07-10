"""
FastSocket SignalR & JWT Authentication Example Application

Demonstrates:
- Built-in JwtAuth with multi-source token resolution (Cookie, Header, Query Param)
- SignalR handshake & numeric wire protocol (Invocation type 1, Completion type 3, Ping type 6)
- @chat.on_connected & @chat.on_disconnected lifecycle hooks
- SignalR targeting API (.send, .group, .others_in_group, .caller)
- RPC method completions returning structured results to the client Promise
- Standalone mount_hub() integration with FastAPI

Run with:
    python -m uvicorn examples.jwt_chat.app:app --port 8000 --reload
"""

import os
import time
from typing import Dict, List, Optional
from fastapi import FastAPI, HTTPException, Response
from fastapi.responses import FileResponse
from pydantic import BaseModel
import jwt as pyjwt

from fastsocket import Hub, Context, JwtAuth, mount_hub, Depends

# --- Configuration & Auth Setup ---

JWT_SECRET = "fastsocket-demo-secret-key-at-least-32-bytes"
JWT_ALGORITHM = "HS256"
COOKIE_NAME = "fastsocket_token"

# Declarative JwtAuth instance supporting cookies, Authorization header, and ?token= query param
jwt_auth = JwtAuth(
    secret=JWT_SECRET,
    algorithms=[JWT_ALGORITHM],
    cookie_name=COOKIE_NAME,
    claims_key="sub"
)

app = FastAPI(title="FastSocket SignalR & JWT Auth Demo")
chat = Hub("/chat", auth=jwt_auth)
mount_hub(app, chat)

# In-memory tracking of active sessions and chat history for the demo
ONLINE_SESSIONS: Dict[str, Dict[str, str]] = {}
CHAT_HISTORY: List[Dict[str, str]] = []


# --- Pydantic Models & HTTP Endpoints ---

class LoginRequest(BaseModel):
    username: str
    role: str = "user"
    avatar: str = "🦊"


class LoginResponse(BaseModel):
    token: str
    username: str
    role: str
    avatar: str


@app.post("/api/login", response_model=LoginResponse)
async def login(req: LoginRequest, response: Response):
    """
    Authenticate user and generate a JWT token.
    Sets the token inside an HTTP-only/SameSite cookie AND returns it in JSON for Bearer auth testing.
    """
    if not req.username.strip():
        raise HTTPException(status_code=400, detail="Username cannot be empty")

    payload = {
        "sub": req.username,
        "role": req.role,
        "avatar": req.avatar,
        "exp": int(time.time()) + 86400  # 24 hours
    }
    token = pyjwt.encode(payload, JWT_SECRET, algorithm=JWT_ALGORITHM)

    # Set cookie for cookie-based authentication (withCredentials = true)
    response.set_cookie(
        key=COOKIE_NAME,
        value=token,
        httponly=False,  # Allow JS demo inspect for learning purposes
        samesite="lax",
        max_age=86400
    )

    return LoginResponse(
        token=token,
        username=req.username,
        role=req.role,
        avatar=req.avatar
    )


@app.post("/api/logout")
async def logout(response: Response):
    """Clear the authentication cookie."""
    response.delete_cookie(key=COOKIE_NAME)
    return {"status": "logged_out"}


# --- SignalR Hub Lifecycle Hooks ---

@chat.on_connected
async def handle_connected(ctx: Context):
    """
    Triggered after successful WebSocket connection & SignalR handshake.
    Claims from JwtAuth are automatically accessible via ctx.claims and ctx.user_id.
    """
    username = ctx.user_id or "Anonymous"
    role = ctx.claims.get("role", "user")
    avatar = ctx.claims.get("avatar", "👤")

    ONLINE_SESSIONS[ctx.connection.id] = {
        "username": username,
        "role": role,
        "avatar": avatar,
        "room": "general"
    }

    # Automatically join default room
    await ctx.join("general")

    # Broadcast connection notification to all other clients
    await chat.clients.group("general").send("SystemAlert", {
        "type": "connected",
        "username": username,
        "role": role,
        "avatar": avatar,
        "message": f"{avatar} {username} ({role}) connected to real-time hub."
    })

    # Send current online list to the caller
    users_in_general = [
        s for s in ONLINE_SESSIONS.values() if s.get("room") == "general"
    ]
    await ctx.clients.caller.send("SyncUsers", {"room": "general", "users": users_in_general})


@chat.on_disconnected
async def handle_disconnected(ctx: Context):
    """Triggered when a client closes the connection or times out."""
    session = ONLINE_SESSIONS.pop(ctx.connection.id, None)
    if session:
        room = session.get("room", "general")
        await chat.clients.group(room).send("SystemAlert", {
            "type": "disconnected",
            "username": session["username"],
            "avatar": session["avatar"],
            "message": f"{session['avatar']} {session['username']} disconnected."
        })


# --- SignalR Hub Methods ---

def get_current_session(ctx: Context) -> Dict[str, str]:
    """Dependency injection helper to retrieve session metadata."""
    return ONLINE_SESSIONS.get(ctx.connection.id, {
        "username": ctx.user_id or "Anonymous",
        "role": ctx.claims.get("role", "user"),
        "avatar": ctx.claims.get("avatar", "👤"),
        "room": "general"
    })


@chat.method("JoinRoom")
async def join_room(ctx: Context, room: str, session: Dict[str, str] = Depends(get_current_session)):
    """Switch active room and broadcast membership updates."""
    old_room = session.get("room", "general")
    if old_room == room:
        return {"status": "already_in_room", "room": room}

    # Leave old room
    await ctx.leave(old_room)
    await chat.clients.group(old_room).send("UserLeft", {
        "username": session["username"],
        "avatar": session["avatar"],
        "room": old_room
    })

    # Join new room
    session["room"] = room
    ONLINE_SESSIONS[ctx.connection.id] = session
    await ctx.join(room)

    # Notify new room
    await chat.clients.group(room).send("UserJoined", {
        "username": session["username"],
        "role": session["role"],
        "avatar": session["avatar"],
        "room": room
    })

    # Sync room user list back to caller
    room_users = [s for s in ONLINE_SESSIONS.values() if s.get("room") == room]
    await ctx.clients.caller.send("SyncUsers", {"room": room, "users": room_users})

    return {"status": "joined", "room": room}


@chat.method("SendMessage")
async def send_message(ctx: Context, text: str, room: Optional[str] = None, session: Dict[str, str] = Depends(get_current_session)):
    """Broadcast a chat message to all members of the target room."""
    target_room = room or session.get("room", "general")
    if not text.strip():
        return {"status": "error", "reason": "Message text cannot be empty"}

    msg_payload = {
        "id": str(time.time()),
        "username": session["username"],
        "role": session["role"],
        "avatar": session["avatar"],
        "room": target_room,
        "text": text,
        "timestamp": time.strftime("%H:%M:%S")
    }
    CHAT_HISTORY.append(msg_payload)
    if len(CHAT_HISTORY) > 100:
        CHAT_HISTORY.pop(0)

    # Push Invocation (type 1) to all connections inside target_room
    await chat.clients.group(target_room).send("ReceiveMessage", msg_payload)
    return {"status": "sent", "timestamp": msg_payload["timestamp"]}


@chat.method("SendTyping")
async def send_typing(ctx: Context, is_typing: bool, session: Dict[str, str] = Depends(get_current_session)):
    """Broadcast typing indicator to others inside the room (not echoing to self)."""
    room = session.get("room", "general")
    await ctx.clients.others_in_group(room).send("UserTyping", {
        "username": session["username"],
        "avatar": session["avatar"],
        "is_typing": is_typing,
        "room": room
    })


@chat.method("AdminCommand")
async def admin_command(ctx: Context, command: str, session: Dict[str, str] = Depends(get_current_session)):
    """Demonstrates role checking via JWT claims inside Hub methods."""
    if session.get("role") != "admin":
        # Abort the invocation if not an admin
        ctx.abort("Permission Denied: Only Admins can run system commands.")

    if command == "clear_history":
        CHAT_HISTORY.clear()
        await chat.clients.all.send("SystemAlert", {
            "type": "warning",
            "message": f"🚨 Admin {session['username']} cleared the global chat history."
        })
        return {"status": "success", "detail": "History cleared"}
    else:
        return {"status": "unknown_command", "command": command}


@chat.method("GetServerDiagnostics")
async def get_server_diagnostics(ctx: Context, session: Dict[str, str] = Depends(get_current_session)):
    """RPC method returning structured diagnostics directly via SignalR Completion (type 3)."""
    return {
        "serverTime": time.strftime("%Y-%m-%d %H:%M:%S UTC", time.gmtime()),
        "activeConnections": len(ONLINE_SESSIONS),
        "callerClaims": ctx.claims,
        "protocolVersion": "SignalR Hub Protocol v1 (JSON)",
        "roomMembership": session.get("room", "general")
    }


# --- Static & SPA Asset Routes ---

@app.get("/")
async def serve_index():
    index_path = os.path.join(os.path.dirname(__file__), "index.html")
    return FileResponse(index_path)


@app.get("/fastsocket.js")
async def serve_client_js():
    js_path = os.path.join(os.path.dirname(__file__), "..", "..", "fastsocket", "js", "fastsocket.js")
    return FileResponse(js_path, media_type="application/javascript")


if __name__ == "__main__":
    import uvicorn
    uvicorn.run("examples.jwt_chat.app:app", host="0.0.0.0", port=8000, reload=True)
