"""CSEN 503 chat server.

Layers (see README.md for the full design):
  * Network/link:  uvicorn listens on 0.0.0.0:8000, so every phone on the
                   same Wi-Fi reaches the laptop at http://<laptop-ip>:8000.
  * Transport:     one WebSocket (= one TCP connection) per phone. On top of
                   it: ACKs, de-duplication by message id, sync after
                   reconnect, heartbeat, and a send timeout for dead sockets.
  * Application:   two protocols, JSON and our custom CSP/1 (protocols.py),
                   chosen per socket with ?proto=json|csp.
  * Extra features: registration + SQLite persistence (storage.py), group chat.

Run from the project folder:
    uvicorn server.main:app --host 0.0.0.0 --port 8000
or  python -m server.main
"""

from __future__ import annotations

import asyncio
import hmac
import os
import re
import time
from collections import defaultdict, deque
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse

try:   # works both as a package (uvicorn server.main:app) and as a plain script
    from .protocols import CODECS, ProtocolError
    from .storage import Storage, hash_password
except ImportError:
    from protocols import CODECS, ProtocolError
    from storage import Storage, hash_password


app = FastAPI(title="CSEN 503 Chat Server")

ROOT = Path(__file__).resolve().parent.parent
CLIENT_PAGE = ROOT / "client" / "index.html"
DB_PATH = os.environ.get("CHAT_DB", str(ROOT / "data" / "chat.db"))   # ":memory:" = no persistence

MAX_FRAME_BYTES = 16_384
MAX_TEXT_LENGTH = 2_000
MAX_USERNAME_LENGTH = 32
MAX_ROOM_LENGTH = 48
MAX_MESSAGE_ID_LENGTH = 128
USERNAME_PATTERN = re.compile(r"^[\w.-]+$", re.UNICODE)
AUTH_TIMEOUT_SECONDS = 15
# A send that takes longer than this means the phone is gone or stuck (e.g. it
# left the Wi-Fi without closing). We drop that socket instead of letting it
# block the sender; the phone gets everything back through "sync" on reconnect.
SEND_TIMEOUT_SECONDS = 5


@dataclass
class Client:
    """One active socket for a username, with serialized writes."""

    websocket: WebSocket
    codec: Any                      # protocols.JsonCodec or protocols.CspCodec
    send_lock: asyncio.Lock = field(default_factory=asyncio.Lock)


clients: dict[str, Client] = {}
clients_lock = asyncio.Lock()

# Working copy in memory (fast sync and de-duplication). storage.py keeps the
# same data in SQLite, and it is loaded back here when the server starts.
messages: list[dict[str, Any]] = []
messages_by_id: dict[tuple[str, str], dict[str, Any]] = {}
history_by_user: dict[str, list[dict[str, Any]]] = defaultdict(list)

# Membership is remembered while a user is offline so sync can return room
# messages after reconnect. A leave_room frame removes that membership.
rooms: dict[str, set[str]] = defaultdict(set)
user_rooms: dict[str, set[str]] = defaultdict(set)

storage = Storage(DB_PATH)
for _message, _recipients in storage.load_messages():
    messages.append(_message)
    messages_by_id[(_message["from"], _message["id"])] = _message
    for _name in _recipients:
        history_by_user[_name].append(_message)
for _room, _name in storage.load_rooms():
    rooms[_room].add(_name)
    user_rooms[_name].add(_room)

started_at = time.time()
metrics: dict[str, int] = {
    "frames_received": 0,
    "frames_sent": 0,
    "bytes_received": 0,
    "bytes_sent": 0,
    "duplicates_dropped": 0,   # re-sent ids recognised and only re-ACKed
    "resynced_messages": 0,    # messages delivered through sync after reconnect
    "dropped_slow_sockets": 0, # sockets closed because a send timed out/failed
    "failed_logins": 0,
}
# Per-protocol counters, used to compare JSON and CSP on the same traffic.
protocol_metrics: dict[str, dict[str, int]] = {
    name: {"frames_received": 0, "frames_sent": 0, "bytes_received": 0, "bytes_sent": 0}
    for name in CODECS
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
    """Encode with the socket's protocol and send; a dead client never breaks others."""
    frames = client.codec.encode(payload)
    try:
        async with client.send_lock:   # a multi-frame reply (CSP history) stays contiguous
            for frame in frames:
                await asyncio.wait_for(client.websocket.send_text(frame), SEND_TIMEOUT_SECONDS)
    except Exception:
        # Close the broken/stuck socket so its receive loop ends and the user is
        # removed from `clients`. Nothing is lost: the message is already stored
        # and the phone will fetch it with "sync" when it reconnects.
        metrics["dropped_slow_sockets"] += 1
        try:
            await client.websocket.close(code=1011)
        except Exception:
            pass
        return False
    size = sum(len(frame.encode("utf-8")) for frame in frames)
    metrics["frames_sent"] += len(frames)
    metrics["bytes_sent"] += size
    protocol_metrics[client.codec.name]["frames_sent"] += len(frames)
    protocol_metrics[client.codec.name]["bytes_sent"] += size
    return True


async def send_user(username: str, payload: dict[str, Any]) -> bool:
    client = clients.get(username)
    return await send(client, payload) if client else False


async def broadcast_users() -> None:
    """Send the online list concurrently so one slow socket cannot block all."""
    payload = {"type": "users", "online": sorted(clients), "all": storage.all_users()}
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
    # Database first: if the disk write fails, nothing is ACKed and the client
    # keeps the message in its outbox and retries.
    storage.save_message(message, recipients)
    messages.append(message)
    messages_by_id[(message["from"], message["id"])] = message
    for username in recipients:
        history_by_user[username].append(message)


async def fail(client: Client, reason: str) -> None:
    await send(client, {"type": "error", "reason": reason})


# ---------------------------------------------------------------- login
async def authenticate(username: str, frame: dict[str, Any]) -> tuple[str | None, str]:
    """Check the first frame of a socket. Returns (token, "") or (None, reason)."""
    if frame.get("type") != "auth":
        return None, "first frame must be auth"
    mode = frame.get("mode")
    if mode == "token":
        token = frame.get("token")
        if isinstance(token, str) and storage.user_for_token(token) == username:
            return token, ""
        return None, "session expired, please log in again"

    password = frame.get("password")
    if not isinstance(password, str) or not password:
        return None, "password required"
    if mode == "register":
        if len(password) < 4:
            return None, "password must have at least 4 characters"
        if storage.password_record(username) is not None:
            return None, "username already taken"
        salt = os.urandom(16)
        pw_hash = await asyncio.to_thread(hash_password, password, salt)  # slow on purpose
        if not storage.create_user(username, salt, pw_hash):
            return None, "username already taken"
        return storage.new_token(username), ""
    if mode == "login":
        record = storage.password_record(username)
        if record is None:
            return None, "unknown username (register first)"
        salt, stored = record
        candidate = await asyncio.to_thread(hash_password, password, salt)
        if not hmac.compare_digest(candidate, stored):
            return None, "wrong password"
        return storage.new_token(username), ""
    return None, "auth mode must be login, register or token"


# ---------------------------------------------------------------- frames
async def handle_frame(username: str, client: Client, raw: str) -> None:
    started = time.perf_counter()
    size = len(raw.encode("utf-8"))
    metrics["frames_received"] += 1
    metrics["bytes_received"] += size
    protocol_metrics[client.codec.name]["frames_received"] += 1
    protocol_metrics[client.codec.name]["bytes_received"] += size
    recent_frames.append(time.time())

    if size > MAX_FRAME_BYTES:
        await fail(client, "frame exceeds the 16 KB limit")
        return
    try:
        data = client.codec.decode(raw)
    except ProtocolError as error:
        await fail(client, str(error))
        return

    kind = data["type"]
    if kind == "sync":
        after = data.get("after", 0)
        if isinstance(after, bool) or not isinstance(after, int) or after < 0:
            await fail(client, "sync after must be a non-negative integer")
        else:
            # "upto" is the newest seq that exists right now. Every message up
            # to it is either in this reply or was already sent to the user,
            # so the client can safely ask for "after: upto" next time.
            # (The client must NOT use the highest seq it saw live: two
            # messages can arrive out of seq order, and then a missed one
            # with a smaller seq would never be synced.)
            history = history_for(username, after)
            metrics["resynced_messages"] += len(history)
            await send(client, {"type": "history", "messages": history,
                                "upto": len(messages)})

    elif kind in ("join_room", "leave_room"):
        room = data.get("room")
        if not valid_label(room, MAX_ROOM_LENGTH):
            await fail(client, "room must use 1-48 letters, digits, dots, underscores, or hyphens")
        elif kind == "join_room":
            storage.join_room(room, username)
            rooms[room].add(username)
            user_rooms[username].add(room)
            await send(client, {"type": "room_joined", "room": room,
                                "members": sorted(rooms[room])})
        else:
            storage.leave_room(room, username)
            rooms[room].discard(username)
            user_rooms[username].discard(room)
            await send(client, {"type": "room_left", "room": room})

    elif kind == "chat":
        message_id, recipient, text = data.get("id"), data.get("to"), data.get("text")
        if not valid_message_id(message_id):
            await fail(client, "chat id must be a non-empty string of at most 128 characters")
        elif not valid_label(recipient, MAX_USERNAME_LENGTH):
            await fail(client, "chat recipient has an invalid username")
        elif not storage.user_exists(recipient):
            await fail(client, f"no registered user called {recipient}")
        elif not isinstance(text, str) or not text.strip() or len(text) > MAX_TEXT_LENGTH:
            await fail(client, "chat text must contain 1-2000 characters")
        else:
            stored = messages_by_id.get((username, message_id))
            if stored is not None:
                metrics["duplicates_dropped"] += 1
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
                metrics["duplicates_dropped"] += 1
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
    elif kind == "auth":
        await fail(client, "already logged in")
    else:
        await fail(client, f"unknown message type: {kind[:64]}")

    recent_processing_ms.append((time.perf_counter() - started) * 1_000)


# ---------------------------------------------------------------- HTTP
@app.get("/health")
async def health() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/stats")
async def get_stats() -> dict[str, Any]:
    now = time.time()
    while recent_frames and now - recent_frames[0] > 10:
        recent_frames.popleft()
    samples = list(recent_processing_ms)
    by_protocol = {name: sum(1 for c in clients.values() if c.codec.name == name)
                   for name in CODECS}
    return {
        "active_connections": len(clients),
        "connections_by_protocol": by_protocol,
        "online_users": sorted(clients),
        "registered_users": len(storage.all_users()),
        "stored_messages": len(messages),
        "rooms": {room: sorted(members) for room, members in sorted(rooms.items()) if members},
        **metrics,
        "protocols": protocol_metrics,
        "frames_per_second_last_10s": round(len(recent_frames) / 10, 2),
        "average_server_processing_ms": round(sum(samples) / len(samples), 3) if samples else 0,
        "average_db_write_ms": storage.avg_write_ms(),
        "uptime_seconds": round(now - started_at, 1),
        "storage": "in-memory only" if DB_PATH == ":memory:" else f"SQLite ({DB_PATH})",
    }


@app.get("/", response_class=HTMLResponse)
async def index() -> str:
    """The phones open http://<laptop-ip>:8000 and get the chat page."""
    return CLIENT_PAGE.read_text(encoding="utf-8")


# ---------------------------------------------------------------- WebSocket
@app.websocket("/ws/{username}")
async def chat_socket(websocket: WebSocket, username: str) -> None:
    codec = CODECS.get(websocket.query_params.get("proto", "json"))
    if codec is None or not valid_label(username, MAX_USERNAME_LENGTH):
        await websocket.close(code=1008, reason="invalid username or protocol")
        return

    await websocket.accept()
    client = Client(websocket, codec)

    # Step 1: the first frame must log in (password or saved token).
    try:
        raw = await asyncio.wait_for(websocket.receive_text(), AUTH_TIMEOUT_SECONDS)
        token, reason = await authenticate(username, codec.decode(raw))
    except (asyncio.TimeoutError, WebSocketDisconnect):
        return
    except ProtocolError as error:
        token, reason = None, str(error)
    except Exception as error:   # closed socket etc.
        print(f"[!] {username} auth: {error}")
        return
    if token is None:
        metrics["failed_logins"] += 1
        await send(client, {"type": "auth_error", "reason": reason})
        try:
            await websocket.close(code=4001, reason="auth failed")
        except Exception:
            pass
        return
    await send(client, {"type": "auth_ok", "user": username, "token": token})

    # Step 2: register the socket (a newer socket replaces an older one).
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
    print(f"[+] {username} connected via {codec.name} ({len(clients)} online)")

    # Step 3: serve frames until the socket closes.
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


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=int(os.environ.get("PORT", "8000")))
