<<<<<<< HEAD
# csen503-realtime-chat

Real-time client-server messaging system for CSEN 503 (Winter 2026).
One laptop runs the server; each team member's phone opens the chat in its browser over the same Wi-Fi.

## Run

```bash
=======
# CSEN 503 real-time chat

Python server for the CSEN 503 real-time messaging project. This repository is being rebuilt from a clean start. The server transport uses WebSocket over TCP and JSON frames; the mobile client and additional application protocol are separate team tasks.

## Run the server

From the project root on Windows:

```powershell
py -m venv .venv
.venv\Scripts\Activate.ps1
>>>>>>> a44953811694d24d108428ad0caced013d073949
py -m pip install -r requirements.txt
py -m uvicorn server.main:app --host 0.0.0.0 --port 8000
```

<<<<<<< HEAD
1. Find the laptop's IP: run `ipconfig` and copy the **IPv4 Address** (e.g. `192.168.1.5`).
2. On each phone (same Wi-Fi) open `http://192.168.1.5:8000`, type a name, and join.
3. Live server metrics: `http://192.168.1.5:8000/stats`

If phones can't connect, allow Python through Windows Firewall on **Private** networks.

## Structure

```
server/main.py     FastAPI server: WebSocket chat + /stats metrics
client/index.html  Mobile web client (HTML + JS)
requirements.txt   Python dependencies
```

## Protocol 1: WebSocket + JSON

Every frame is one JSON object with a `type` field (full list at the top of `server/main.py`).

- **No loss:** the client keeps every message in an outbox until the server sends `ack`; on reconnect it resends them.
- **No duplication:** each message carries a unique `id`; the server ignores an `id` it has already stored and just re-acks it.
- **Sync after reconnect:** the client remembers the highest `seq` it has and sends `{"type":"sync","after":seq}` on every reconnect; the server replies with everything it missed.
- **Closed sockets:** a disconnect only removes that user; other connections keep running.

## Team

| Member | Part |
|---|---|
| | |
=======
- `http://127.0.0.1:8000/health` returns server health.
- `http://127.0.0.1:8000/stats` returns connection, message, byte, room, and processing counters as JSON.
- WebSocket clients connect to `ws://<server-ip>:8000/ws/<username>`.
- The project is currently server-only; the mobile UI will be added separately.

For phone testing, connect the laptop and phones to the same Wi-Fi. Find the laptop IPv4 address with `ipconfig`, allow Python on the Windows Firewall's Private network if needed, then use that address in the WebSocket URL. Do not use `localhost` from a phone; it refers to that phone itself.

## Server and transport

- One active WebSocket is kept per username. A newer connection replaces an older socket for the same username. A disconnect only removes the socket if it is still the current one.
- Every chat has a client-generated `id`; the server assigns a monotonically increasing `seq` and timestamp. A resend from the same sender with the same ID gets the original ACK and is not stored or delivered twice.
- Direct messages are stored for both participants. If the recipient is offline, the message remains in the in-memory history and is returned by `sync` after reconnect.
- Rooms are server-managed. Membership remains in memory while a user is disconnected. Room messages are stored for all current members and fanned out to connected members.
- The message queue and room state are in memory only; restarting the server clears them. Permanent cross-device history is a separate database task.
- All outbound sends use a per-socket lock. A failed send is contained to that socket, and a single disconnect does not stop other clients.
- Frame, username, room, message ID, and text sizes are checked before data is stored. Malformed frames receive an `error` response.

## WebSocket JSON frame contract

Each WebSocket text frame contains exactly one JSON object.

| Direction | Type | Fields | Meaning |
|---|---|---|---|
| Client to server | `sync` | `after` (non-negative sequence) | Return this user's direct and room messages with a greater `seq`. |
| Client to server | `chat` | `id`, `to`, `text` | Store and deliver a direct message. |
| Client to server | `join_room` | `room` | Add the user to a room and return its online membership. |
| Client to server | `leave_room` | `room` | Remove the user from the room. |
| Client to server | `group_chat` | `id`, `room`, `text` | Store and fan out a message to room members. |
| Client to server | `ping` | none | Request a `pong` response. |
| Server to client | `connected` | `user`, `rooms` | Confirm the username and remembered room memberships. |
| Server to client | `users` | `online` | Current online usernames. |
| Server to client | `history` | `messages` | Response to `sync`. |
| Server to client | `ack` | `message` | Server accepted/stored a chat frame; safe for the sender to remove it from its outbox. |
| Server to client | `chat` | `message` | New direct message. |
| Server to client | `group_chat` | `message` | New room message. |
| Server to client | `room_joined` | `room`, `members` | Room join confirmation. |
| Server to client | `room_left` | `room` | Room leave confirmation. |
| Server to client | `error` | `reason` | Invalid frame or operation. |

Stored message fields are `id`, `seq`, `from`, `to`, `text`, `ts`, and `kind`; group messages also contain `room`. A direct-message example is `{"type":"chat","id":"device-123","to":"Mona","text":"Hello"}`. A group example is `{"type":"group_chat","id":"device-124","room":"team","text":"Hello everyone"}`.

## Transport checks

Start the server in one terminal, then run these from a second terminal at the project root:

```powershell
py scripts/transport_checks.py
py scripts/scalability.py --clients 10
py scripts/scalability.py --clients 20
```

`transport_checks.py` checks online direct delivery, ACKs, duplicate suppression, room membership and fan-out, offline direct and group sync, and continued service after one socket closes. `scalability.py` connects N clients concurrently, sends a message to each recipient, and reports connection time, average ACK-and-delivery latency, and delivery rate. Run it on localhost for a repeatable load check and again against the laptop's Wi-Fi address for network measurements. Record the client count and network conditions with each result.

The wider project rubric also calls for testing all team phones together, an end-to-end UI latency run, and a live-updating metrics display. Those need coordination with the client and infrastructure members; `/stats` is the server data endpoint for the metrics display.

## Team responsibilities

| Member | Responsibility |
|---|---|
| Habiba Abdou | Server and transport |
>>>>>>> a44953811694d24d108428ad0caced013d073949
