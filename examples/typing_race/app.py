"""
FastSocket Advanced Multiplayer Typing Race Example

Features:
- Multi-room lobby with room creation and selection
- Ready/Unready player states
- Server-controlled synchronized countdown (5... 4... 3... 2... 1... GO!)
- Real-time O(1) progress and WPM leaderboard updates
"""

import asyncio
import os
import random
from typing import Any, Dict

from fastapi import FastAPI
from fastapi.responses import FileResponse

from fastsocket import Context, Hub

app = FastAPI(title="FastSocket Advanced Typing Race Hub")
race = Hub("/race")
app.include_hub(race)

# Global room state dictionary
ROOMS: Dict[str, Dict[str, Any]] = {
    "rookie-track": {
        "name": "rookie-track",
        "status": "waiting",  # waiting | countdown | racing | finished
        "prompt": "FastSocket makes real-time web applications simple and fast.",
        "racers": {},  # { conn_id: { "name": player_name, "ready": False, "progress": 0, "wpm": 0 } }
    },
    "pro-circuit": {
        "name": "pro-circuit",
        "status": "waiting",
        "prompt": "Concurrent WebSocket connections require efficient O(1) state lookup structures and reliable ping-pong heartbeats to maintain stability under heavy loads.",
        "racers": {},
    },
    "speed-demons": {
        "name": "speed-demons",
        "status": "waiting",
        "prompt": "The quick brown fox jumps over the lazy dog while SignalR and FastAPI coordinate seamless asynchronous bidirectional events across distributed server backplanes.",
        "racers": {},
    },
}

PROMPT_POOL = [
    "Building real-time applications with FastSocket is enjoyable because of its SignalR-inspired Hub architecture and O(1) targeting.",
    "When multiple developers pair program together using agentic workflows, complex systems evolve rapidly with high code quality and precision.",
    "Distributed Redis backplanes enable WebSockets to scale out horizontally across countless server nodes without losing a single event or state.",
]


def get_rooms_summary():
    """Return a list summarizing all active rooms and their player counts."""
    return [
        {"name": r["name"], "status": r["status"], "racers_count": len(r["racers"])}
        for r in ROOMS.values()
    ]


@race.method("GetRoomList")
async def get_room_list(ctx: Context):
    await ctx.send("RoomListUpdated", get_rooms_summary())
    print(ctx.connection.id, "requested room list")
    return get_rooms_summary()


@race.method("JoinRoom")
async def join_room(ctx: Context, room_name: str, player_name: str):
    # If room doesn't exist, create it dynamically
    if room_name not in ROOMS:
        ROOMS[room_name] = {
            "name": room_name,
            "status": "waiting",
            "prompt": random.choice(PROMPT_POOL),
            "racers": {},
        }

    # Leave existing room if any
    old_room = ctx.items.get("room")
    if old_room and old_room in ROOMS:
        await ctx.leave(old_room)
        ROOMS[old_room]["racers"].pop(ctx.connection.id, None)
        await race.clients.group(old_room).send_async(
            "RoomStateUpdated",
            {
                "room": old_room,
                "status": ROOMS[old_room]["status"],
                "racers": list(ROOMS[old_room]["racers"].values()),
            },
        )

    # Join new room
    room = ROOMS[room_name]
    await ctx.join(room_name)
    ctx.items["room"] = room_name
    ctx.items["player_name"] = player_name

    # Add racer to room
    room["racers"][ctx.connection.id] = {
        "name": player_name,
        "ready": False,
        "progress": 0,
        "wpm": 0,
    }

    # Notify caller of full room state
    await ctx.send(
        "RoomJoined",
        {
            "room": room_name,
            "status": room["status"],
            "prompt": room["prompt"],
            "racers": list(room["racers"].values()),
            "my_id": ctx.connection.id,
        },
    )

    # Broadcast updated room state to all players in the room
    await race.clients.group(room_name).send_async(
        "RoomStateUpdated",
        {
            "room": room_name,
            "status": room["status"],
            "racers": list(room["racers"].values()),
        },
    )

    # Broadcast updated room lobby summary to all connected clients
    await race.clients.all.send_async("RoomListUpdated", get_rooms_summary())
    return {"status": "joined", "room": room_name}


def get_racer_room(ctx: Context) -> Optional[str]:
    """Helper to find the active room for a connection either via ctx.items or fallback scan."""
    room_name = ctx.items.get("room")
    if (
        room_name
        and room_name in ROOMS
        and ctx.connection.id in ROOMS[room_name]["racers"]
    ):
        return room_name
    for r_name, r_data in ROOMS.items():
        if ctx.connection.id in r_data["racers"]:
            ctx.items["room"] = r_name
            return r_name
    return None


@race.method("ToggleReady")
async def toggle_ready(ctx: Context, is_ready: bool):
    room_name = get_racer_room(ctx)
    if not room_name or room_name not in ROOMS:
        return {"status": "error", "message": "Not in a room"}

    room = ROOMS[room_name]
    if ctx.connection.id in room["racers"]:
        room["racers"][ctx.connection.id]["ready"] = is_ready

        await race.clients.group(room_name).send_async(
            "RoomStateUpdated",
            {
                "room": room_name,
                "status": room["status"],
                "racers": list(room["racers"].values()),
            },
        )

        # Check if all players in the room are ready (at least 1 player required)
        racers = list(room["racers"].values())
        if (
            len(racers) >= 1
            and all(r["ready"] for r in racers)
            and room["status"] == "waiting"
        ):
            asyncio.create_task(run_countdown_and_start(room_name))

    return {"status": "ready toggled", "is_ready": is_ready}


async def run_countdown_and_start(room_name: str):
    """Server-controlled countdown loop that starts the race synchronously for all players."""
    room = ROOMS.get(room_name)
    if not room or room["status"] != "waiting":
        return

    room["status"] = "countdown"
    await race.clients.group(room_name).send_async(
        "RoomStateUpdated",
        {
            "room": room_name,
            "status": "countdown",
            "racers": list(room["racers"].values()),
        },
    )

    # 5 second countdown tick
    for count in range(5, 0, -1):
        if room["status"] != "countdown":
            return
        await race.clients.group(room_name).send_async(
            "CountdownTick", {"count": count}
        )
        await asyncio.sleep(1.0)

    # Start race!
    if room["status"] == "countdown":
        room["status"] = "racing"
        await race.clients.group(room_name).send_async(
            "CountdownTick", {"count": "GO!"}
        )
        await race.clients.group(room_name).send_async(
            "RaceStarted", {"room": room_name, "prompt": room["prompt"]}
        )
        await race.clients.all.send_async("RoomListUpdated", get_rooms_summary())


@race.method("UpdateProgress")
async def update_progress(ctx: Context, progress: int, wpm: int):
    room_name = get_racer_room(ctx)
    if not room_name or room_name not in ROOMS:
        return {"status": "error"}

    room = ROOMS[room_name]
    if room["status"] == "racing" and ctx.connection.id in room["racers"]:
        racer = room["racers"][ctx.connection.id]
        racer["progress"] = progress
        racer["wpm"] = wpm

        await race.clients.group(room_name).send_async(
            "RoomStateUpdated",
            {
                "room": room_name,
                "status": room["status"],
                "racers": list(room["racers"].values()),
            },
        )

        if progress >= 100:
            room["status"] = "finished"
            winner_name = racer["name"]
            await race.clients.group(room_name).send_async(
                "RaceFinished", {"winner": winner_name, "wpm": wpm}
            )
            await race.clients.all.send_async("RoomListUpdated", get_rooms_summary())

    return {"status": "progress updated"}


@race.method("ResetRoom")
async def reset_room(ctx: Context):
    room_name = get_racer_room(ctx)
    if not room_name or room_name not in ROOMS:
        return {"status": "error"}

    room = ROOMS[room_name]
    room["status"] = "waiting"
    for r in room["racers"].values():
        r["ready"] = False
        r["progress"] = 0
        r["wpm"] = 0

    await race.clients.group(room_name).send_async(
        "RoomStateUpdated",
        {
            "room": room_name,
            "status": "waiting",
            "racers": list(room["racers"].values()),
        },
    )
    await race.clients.group(room_name).send_async("RoomReset", {})
    await race.clients.all.send_async("RoomListUpdated", get_rooms_summary())
    return {"status": "reset"}


@app.get("/")
async def get_index():
    return FileResponse(os.path.join(os.path.dirname(__file__), "index.html"))


@app.get("/fastsocket.js")
async def get_client_js():
    js_path = os.path.join(
        os.path.dirname(__file__), "..", "..", "fastsocket", "js", "fastsocket.js"
    )
    return FileResponse(js_path, media_type="application/javascript")


if __name__ == "__main__":
    import uvicorn

    uvicorn.run("examples.typing_race.app:app", host="0.0.0.0", port=8002, reload=True)
