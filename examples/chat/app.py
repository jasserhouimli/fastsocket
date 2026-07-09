"""
FastSocket Chat Example

Run with: uvicorn examples.chat.app:app --reload --port 8000
"""

import os
from fastapi import FastAPI, Depends
from fastapi.responses import FileResponse
from fastsocket import Hub, Context

app = FastAPI(title="FastSocket Real-Time Chat")
chat = Hub("/chat")
app.include_hub(chat)

# Track online users in memory for the demo
ONLINE_USERS = {}


def get_user_info(ctx: Context) -> tuple[str, str]:
    """Helper to retrieve (username, room) from ctx.items or fallback to ONLINE_USERS map."""
    username = ctx.items.get("username")
    room = ctx.items.get("room")
    if not username or not room:
        if ctx.connection.id in ONLINE_USERS:
            info = ONLINE_USERS[ctx.connection.id]
            username = username or info["username"]
            room = room or info["room"]
            ctx.items["username"] = username
            ctx.items["room"] = room
    return (username or "Anonymous", room or "General")


@chat.method("JoinRoom")
async def join_room(ctx: Context, room: str, username: str):
    # Leave previous room if needed
    current_room = ctx.items.get("room")
    if current_room:
        await ctx.leave(current_room)
        await chat.clients.group(current_room).send_async("UserLeft", {
            "username": ctx.items.get("username", "Anonymous"),
            "room": current_room
        })

    # Join new room
    ctx.items["room"] = room
    ctx.items["username"] = username
    ONLINE_USERS[ctx.connection.id] = {"username": username, "room": room}

    await ctx.join(room)

    # Notify others in the room
    await chat.clients.group(room).send_async("UserJoined", {
        "username": username,
        "room": room
    })

    # Send room user list back to caller
    room_users = [u["username"] for u in ONLINE_USERS.values() if u["room"] == room]
    await ctx.send("RoomUsers", {"room": room, "users": room_users})
    return {"status": "joined", "room": room}


@chat.method("SendMessage")
async def send_message(ctx: Context, room: str, message: str):
    username, active_room = get_user_info(ctx)
    target_room = room or active_room
    await chat.clients.group(target_room).send_async("ReceiveMessage", {
        "user": username,
        "message": message,
        "room": target_room
    })
    return {"status": "sent"}


@chat.method("SendTyping")
async def send_typing(ctx: Context, room: str, is_typing: bool):
    username, active_room = get_user_info(ctx)
    target_room = room or active_room
    # Notify others in the room (exclude caller)
    await ctx.clients.others.send_async("UserTyping", {
        "username": username,
        "is_typing": is_typing,
        "room": target_room
    })


@app.get("/")
async def get_index():
    index_path = os.path.join(os.path.dirname(__file__), "index.html")
    return FileResponse(index_path)


@app.get("/fastsocket.js")
async def get_client_js():
    js_path = os.path.join(os.path.dirname(__file__), "..", "..", "fastsocket", "js", "fastsocket.js")
    return FileResponse(js_path, media_type="application/javascript")


if __name__ == "__main__":
    import uvicorn
    uvicorn.run("examples.chat.app:app", host="0.0.0.0", port=8000, reload=True)
