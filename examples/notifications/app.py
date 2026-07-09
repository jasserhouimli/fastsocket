"""
FastSocket Notifications Example

Run with: uvicorn examples.notifications.app:app --reload --port 8001
"""

import os
from fastapi import FastAPI
from fastapi.responses import FileResponse
from fastsocket import Hub, Context

app = FastAPI(title="FastSocket Notifications Hub")
notifications = Hub("/notifications")
app.include_hub(notifications)

# Track connected users
ACTIVE_USERS = set()


@notifications.method("RegisterUser")
async def register_user(ctx: Context, user_id: str):
    # Bind user ID to connection for targeting
    ctx.connection.user_id = user_id
    notifications.manager.users.add(ctx.connection, user_id)
    ACTIVE_USERS.add(user_id)

    # Broadcast updated user list to admins/all
    await notifications.clients.all.send_async("ActiveUsersList", list(ACTIVE_USERS))
    return {"status": "registered", "user_id": user_id}


@notifications.method("BroadcastNotification")
async def broadcast_notification(ctx: Context, title: str, body: str, severity: str = "info"):
    await notifications.clients.all.send_async("ReceiveNotification", {
        "title": title,
        "body": body,
        "severity": severity,
        "target": "ALL USERS"
    })
    return {"status": "broadcasted"}


@notifications.method("SendTargetedNotification")
async def send_targeted_notification(ctx: Context, target_user_id: str, title: str, body: str, severity: str = "warning"):
    await notifications.clients.user(target_user_id).send_async("ReceiveNotification", {
        "title": title,
        "body": body,
        "severity": severity,
        "target": f"USER: {target_user_id}"
    })
    return {"status": "sent to user"}


@app.get("/")
async def get_index():
    return FileResponse(os.path.join(os.path.dirname(__file__), "index.html"))


@app.get("/fastsocket.js")
async def get_client_js():
    js_path = os.path.join(os.path.dirname(__file__), "..", "..", "fastsocket", "js", "fastsocket.js")
    return FileResponse(js_path, media_type="application/javascript")


if __name__ == "__main__":
    import uvicorn
    uvicorn.run("examples.notifications.app:app", host="0.0.0.0", port=8001, reload=True)
