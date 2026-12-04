"""CSEN 503 in-memory chat server: WebSocket transport with JSON frames."""

from __future__ import annotations

import asyncio
import json
import re
import time
from collections import defaultdict, deque
from dataclasses import dataclass, field
from typing import Any

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse

app = FastAPI(title="CSEN 503 Chat Server")

MAX_FRAME_BYTES = 16_384
MAX_TEXT_LENGTH = 2_000
MAX_USERNAME_LENGTH = 32
MAX_ROOM_LENGTH = 48
MAX_MESSAGE_ID_LENGTH = 128
USERNAME_PATTERN = re.compile(r"^[\w.-]+$", re.UNICODE)


@dataclass
class Client:
    """One active socket for a username, with serialized writes."""

    websocket: WebSocket
    send_lock: asyncio.Lock = field(default_factory=asyncio.Lock)


clients: dict[str, Client] = {}
clients_lock = asyncio.Lock()

# All queues and IDs are in memory. They survive socket disconnects, but not a
# server restart; persistent history belongs in the database layer.
messages: list[dict[str, Any]] = []
messages_by_id: dict[tuple[str, str], dict[str, Any]] = {}
history_by_user: dict[str, list[dict[str, Any]]] = defaultdict(list)

# Membership is remembered while a user is offline so sync can return room
# messages after reconnect. A leave_room frame removes that membership.
rooms: dict[str, set[str]] = defaultdict(set)
user_rooms: dict[str, set[str]] = defaultdict(set)

started_at = time.time()
metrics: dict[str, int] = {
    "frames_received": 0,
    "frames_sent": 0,
    "bytes_received": 0,
    "bytes_sent": 0,
}
recent_frames: deque[float] = deque()
recent_processing_ms: deque[float] = deque(maxlen=1_000)


def valid_label(value: object, limit: int) -> bool:
    return (
        isinstance(value, str)
        and 1 <= len(value) <= limit
        and value == value.strip()
        and USERNAME_PATTERN.fullmatch(value) is not None
    )


def valid_message_id(value: object) -> bool:
    return (
        isinstance(value, str)
        and 1 <= len(value) <= MAX_MESSAGE_ID_LENGTH
        and value == value.strip()
    )


async def send(client: Client, payload: dict[str, Any]) -> bool:
    """Send a JSON frame safely; a dead client never breaks other clients."""
    encoded = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
    try:
        async with client.send_lock:
            await client.websocket.send_text(encoded)
    except Exception:
        return False
    metrics["frames_sent"] += 1
    metrics["bytes_sent"] += len(encoded.encode("utf-8"))
    return True


async def send_user(username: str, payload: dict[str, Any]) -> bool:
    client = clients.get(username)
    return await send(client, payload) if client else False


async def broadcast_users() -> None:
    """Send the online list concurrently so one slow socket cannot block all."""
    online = sorted(clients)
    payload = {"type": "users", "online": online}
    await asyncio.gather(*(send(client, payload) for client in list(clients.values())))


async def fan_out_room(room: str, message: dict[str, Any]) -> None:
    """Deliver a stored group message to each connected member of its room."""
    payload = {"type": "group_chat", "message": message}
    targets = [clients[name] for name in sorted(rooms[room]) if name in clients]
    await asyncio.gather(*(send(client, payload) for client in targets))


def history_for(username: str, after: int) -> list[dict[str, Any]]:
    """Return this user's queued direct and room messages after a sequence."""
    return [item for item in history_by_user[username] if item["seq"] > after]


def store_message(message: dict[str, Any], recipients: set[str]) -> None:
    messages.append(message)
    messages_by_id[(message["from"], message["id"])] = message
    for username in recipients:
        history_by_user[username].append(message)


async def fail(client: Client, reason: str) -> None:
    await send(client, {"type": "error", "reason": reason})


async def handle_frame(username: str, client: Client, raw: str) -> None:
    started = time.perf_counter()
    metrics["frames_received"] += 1
    metrics["bytes_received"] += len(raw.encode("utf-8"))
    recent_frames.append(time.time())

    if len(raw.encode("utf-8")) > MAX_FRAME_BYTES:
        await fail(client, "frame exceeds the 16 KB limit")
        return
    try:
        data = json.loads(raw)
    except json.JSONDecodeError:
        await fail(client, "frame must contain valid JSON")
        return
    if not isinstance(data, dict) or not isinstance(data.get("type"), str):
        await fail(client, "frame must be a JSON object with a string type")
        return

    kind = data["type"]
    if kind == "sync":
        after = data.get("after", 0)
        if isinstance(after, bool) or not isinstance(after, int) or after < 0:
            await fail(client, "sync after must be a non-negative integer")
        else:
            await send(client, {"type": "history", "messages": history_for(username, after)})

    elif kind in ("join_room", "leave_room"):
        room = data.get("room")
        if not valid_label(room, MAX_ROOM_LENGTH):
            await fail(client, "room must use 1-48 letters, digits, dots, underscores, or hyphens")
        elif kind == "join_room":
            rooms[room].add(username)
            user_rooms[username].add(room)
            await send(client, {"type": "room_joined", "room": room,
                                "members": sorted(rooms[room])})
        else:
            rooms[room].discard(username)
            user_rooms[username].discard(room)
            await send(client, {"type": "room_left", "room": room})

    elif kind == "chat":
        message_id, recipient, text = data.get("id"), data.get("to"), data.get("text")
        if not valid_message_id(message_id):
            await fail(client, "chat id must be a non-empty string of at most 128 characters")
        elif not valid_label(recipient, MAX_USERNAME_LENGTH):
            await fail(client, "chat recipient has an invalid username")
        elif not isinstance(text, str) or not text.strip() or len(text) > MAX_TEXT_LENGTH:
            await fail(client, "chat text must contain 1-2000 characters")
        else:
            stored = messages_by_id.get((username, message_id))
            if stored is not None:
                await send(client, {"type": "ack", "message": stored})
            else:
                message = {"id": message_id, "seq": len(messages) + 1,
                           "from": username, "to": recipient, "text": text,
                           "ts": time.time(), "kind": "direct"}
                store_message(message, {username, recipient})
                await send(client, {"type": "ack", "message": message})
                if recipient != username:
                    await send_user(recipient, {"type": "chat", "message": message})

    elif kind == "group_chat":
        message_id, room, text = data.get("id"), data.get("room"), data.get("text")
        if not valid_message_id(message_id):
            await fail(client, "group_chat id must be a non-empty string of at most 128 characters")
        elif not valid_label(room, MAX_ROOM_LENGTH):
            await fail(client, "group_chat room has an invalid name")
        elif not isinstance(text, str) or not text.strip() or len(text) > MAX_TEXT_LENGTH:
            await fail(client, "group_chat text must contain 1-2000 characters")
        elif room not in user_rooms[username]:
            await fail(client, "join the room before sending a group message")
        else:
            stored = messages_by_id.get((username, message_id))
            if stored is not None:
                await send(client, {"type": "ack", "message": stored})
            else:
                message = {"id": message_id, "seq": len(messages) + 1,
                           "from": username, "to": room, "room": room,
                           "text": text, "ts": time.time(), "kind": "group"}
                store_message(message, set(rooms[room]))
                await send(client, {"type": "ack", "message": message})
                await fan_out_room(room, message)

    elif kind == "ping":
        await send(client, {"type": "pong", "ts": time.time()})
    else:
        await fail(client, f"unknown message type: {kind[:64]}")

    recent_processing_ms.append((time.perf_counter() - started) * 1_000)


@app.get("/health")
async def health() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/stats")
async def get_stats() -> dict[str, Any]:
    now = time.time()
    while recent_frames and now - recent_frames[0] > 10:
        recent_frames.popleft()
    samples = list(recent_processing_ms)
    return {
        "active_connections": len(clients),
        "online_users": sorted(clients),
        "stored_messages": len(messages),
        "rooms": {room: sorted(members) for room, members in sorted(rooms.items()) if members},
        "frames_received": metrics["frames_received"],
        "frames_sent": metrics["frames_sent"],
        "bytes_received": metrics["bytes_received"],
        "bytes_sent": metrics["bytes_sent"],
        "frames_per_second_last_10s": round(len(recent_frames) / 10, 2),
        "average_server_processing_ms": round(sum(samples) / len(samples), 3) if samples else 0,
        "uptime_seconds": round(now - started_at, 1),
        "storage": "in-memory; messages clear when the server restarts",
    }


@app.get("/", response_class=HTMLResponse)
async def index() -> str:
    return """<!doctype html><html><head><meta charset='utf-8'><title>Chat server</title></head>
    <body><h1>CSEN 503 chat server</h1><p>Transport server is running.</p>
    <p>Health: <a href='/health'>/health</a> · Metrics: <a href='/stats'>/stats</a></p>
    <p>The mobile chat UI is provided by the client layer.</p></body></html>"""


@app.websocket("/ws/{username}")
async def chat_socket(websocket: WebSocket, username: str) -> None:
    if not valid_label(username, MAX_USERNAME_LENGTH):
        await websocket.close(code=1008, reason="invalid username")
        return

    await websocket.accept()
    client = Client(websocket)
    async with clients_lock:
        previous = clients.get(username)
        clients[username] = client

    if previous is not None:
        try:
            await previous.websocket.close(code=4000, reason="replaced by a newer connection")
        except Exception:
            pass

    await send(client, {"type": "connected", "user": username,
                        "rooms": sorted(user_rooms[username])})
    await broadcast_users()
    print(f"[+] {username} connected ({len(clients)} online)")

    try:
        while True:
            raw = await websocket.receive_text()
            await handle_frame(username, client, raw)
    except WebSocketDisconnect:
        pass
    except Exception as error:
        # A single malformed or abruptly closed connection must not stop others.
        print(f"[!] {username}: {error}")
    finally:
        async with clients_lock:
            if clients.get(username) is client:
                del clients[username]
                removed = True
            else:
                removed = False
        if removed:
            print(f"[-] {username} disconnected ({len(clients)} online)")
            await broadcast_users()
