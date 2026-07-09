# Included Examples Walkthrough

FastSocket comes packaged with three complete, beautifully designed reference applications located in the `examples/` directory. Each example demonstrates a distinct real-time architecture pattern: multi-room broadcasting, targeted severity-level notifications, and synchronized multiplayer gaming.

---

## 1. Real-Time Chat Room (`examples/chat/`)

A multi-room, multi-channel chat interface demonstrating group membership transitions, typing indicators, user join/leave alerts, and persistent connection session items.

### Running the Example
```bash
python -m uvicorn examples.chat.app:app --host 127.0.0.1 --port 8000 --reload
```
Open your browser to `http://127.0.0.1:8000`.

### Key Code Highlights (`examples/chat/app.py`)
- **Dynamic Group Transitions**: Uses `ctx.items` to record the active room. When switching from `#general` to `#tech-talk`, `ctx.leave(old_room)` is called cleanly before `ctx.join(new_room)`.
- **Live Typing Indicators**: Broadcasts typing state (`SendTyping`) using `chat.clients.group(room).send_async("UserTyping", ...)` to update DOM status indicators across all room members in real time.
- **Online Member Counter**: Maintains an active connection count per room using `chat.groups.get_connections(room)`.

---

## 2. Control Center & Notifications (`examples/notifications/`)

An enterprise-style real-time notification dispatch panel demonstrating granular SignalR targeting (`clients.all` vs `clients.user(id)` vs `clients.connection(id)`), severity-based color theming (`info`, `success`, `warning`, `error`), and live target selector pills.

### Running the Example
```bash
python -m uvicorn examples.notifications.app:app --host 127.0.0.1 --port 8001 --reload
```
Open your browser to `http://127.0.0.1:8001`.

### Key Code Highlights (`examples/notifications/app.py`)
- **Broadcast vs. `O(1)` Direct Targeting**: When the `target` parameter is set to `"ALL"`, the server dispatches `notif.clients.all.send_async("ReceiveNotification", ...)`. When a specific user is selected (`user_991`), it dispatches `notif.clients.user(target).send_async(...)` (`O(1)` direct delivery).
- **Client List Synchronization**: New connections announce their presence (`RegisterUser`), allowing the server to broadcast `UserListUpdated` to keep all open admin panels synchronized.

---

## 3. Multiplayer Typing Race (`examples/typing_race/`)

A high-speed, synchronized racing game where multiple players type prompts concurrently inside custom rooms (`#championship-final`). Demonstrates server-orchestrated countdown timers, live WPM progress bar tracking, and state reset rematch loops.

### Running the Example
```bash
python -m uvicorn examples.typing_race.app:app --host 127.0.0.1 --port 8002 --reload
```
Open your browser to `http://127.0.0.1:8002`.

### Key Code Highlights (`examples/typing_race/app.py`)
- **Synchronized Countdown Timers**: When all racers click "I am Ready!", the server runs `asyncio.create_task(_run_countdown(room_name))`. The task loops through 3, 2, 1 seconds, broadcasting `CountdownUpdate` at each step before firing `RaceStarted`.
- **Live WPM & Progress Updates**: As players type (`UpdateProgress`), the server recalculates words-per-minute (`WPM`) and completion percentage (`progress`), broadcasting `ProgressUpdated` across the room (`clients.group`) to update visual leaderboards instantly.
- **Rematch Reset (`ResetRoom`)**: Clears ready flags and progress state for all participants, returning the room status cleanly from `finished` back to `waiting`.
