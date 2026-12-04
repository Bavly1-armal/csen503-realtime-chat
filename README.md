# CSEN 503: Real-Time Client-Server Messaging System

The server runs on one laptop. Each team member's phone is a client: a mobile web page served by the laptop over the same Wi-Fi.

## Run

```bash
pip install -r requirements.txt
uvicorn server.main:app --host 0.0.0.0 --port 8000     # or: python -m server.main
```

- **Phones:** open `http://<laptop-ip>:8000`, register, then pick **JSON** or **CSP/1**.
  - Find the laptop IP with `ipconfig` (IPv4 of the Wi-Fi adapter).
  - Allow Python through the Windows firewall on Private networks.
- **Metrics:** `http://<laptop-ip>:8000/stats`
- **Checks:** `py scripts/transport_checks.py`
- **Performance:** `py scripts/benchmark.py`

```
server/main.py       FastAPI app: login, routing, ACK/sync/dedup, metrics
server/protocols.py  the two application-layer protocols (JSON, CSP/1)
server/storage.py    SQLite: users, sessions, messages, room members
client/index.html    mobile web client (UI + transport + both protocols)
scripts/             transport_checks.py, benchmark.py, scalability.py, wsclient.py
data/chat.db         created at runtime (git-ignored)
```

## 1. Network / Link layer

- **Topology:** all devices join the same Wi-Fi (or the laptop's hotspot), so they share one LAN.
- **Addressing:** uvicorn binds `0.0.0.0:8000`, which means every interface of the laptop. The phones reach it by its LAN IP. There is no DNS and no internet dependency.
- **Discovery:** the server prints the URL. The page then builds its WebSocket address from `location.host`, so a phone only needs that one URL. `?server=ip:port` overrides it.
- **Common blockers:**
  - the Windows firewall
  - routers with "AP/client isolation" (use a phone hotspot instead)

## 2. Transport layer

- **Socket:** one WebSocket per phone, which is one long-lived TCP connection.
  - TCP gives ordered, reliable bytes while that connection lives.
  - asyncio serves many sockets concurrently on one thread.
  - Every socket has its own send lock, so one phone's frames never interleave.
- **Login handshake:** the first frame on every socket must be `auth`.
  - It carries a password (login/register) or a saved token (reconnect).
  - Failure closes the socket with code 4001. A newer socket for the same user replaces the older one (code 4000).
- **No message loss:**
  - The client saves each message in an outbox in `localStorage` **before** sending it.
  - The server commits it to SQLite, **then** ACKs.
  - Un-ACKed messages are re-sent on every reconnect, even after a page reload.
- **No duplication:**
  - **Server:** remembers `(sender, id)`. A re-send is only re-ACKed, never stored or delivered twice.
  - **Client:** keeps a `Map` by message id, so a message that arrives both live and in a sync is shown once.
- **Instant sync after offline:**
  - On (re)connect the client sends `sync {after}`, and the server returns every missed direct and room message, then `upto` (the newest seq).
  - Next time the client asks for `after = upto`. It does **not** use the highest seq it saw live, because two messages can arrive out of order, and a missed one with a smaller seq would then never be synced.
- **Fast reconnect:**
  - Back-off goes 0.5 s, 1 s, 2 s, 4 s, then stays at 5 s.
  - The client reconnects immediately on the browser `online` and `visibilitychange` events.
- **Dead links:**
  - **Client:** sends a `ping` every 10 s. If the previous one got no `pong`, it closes and reconnects. Browsers can keep a dead socket "open" for minutes.
  - **Server:** every send has a 5 s timeout. A stuck socket is closed and its user resyncs later.
- **Isolation:**
  - Each socket's errors are caught in its own loop, and fan-out uses `asyncio.gather`.
  - A closed or slow phone never blocks the others.

## 3. Application layer: two protocols

Both protocols carry the same logical frames (`auth`, `sync`, `chat`, `group_chat`, `join_room`, `leave_room`, `ping`, and on the server side `ack`, `history`, `users`, `error`). The socket picks one with `?proto=json|csp`. Only the encoding differs, so both get every transport guarantee above.

- **Protocol 1: JSON over WebSocket**
  - One JSON object per frame, for example `{"type":"chat","id":"k3x-9f","to":"bob","text":"hi"}`.
  - It is self-describing and easy to debug, but every frame repeats all field names, quotes and braces.
- **Protocol 2: CSP/1 (CSEN Simple Protocol), designed by us in the style of HTTP/STOMP headers:**
  ```
  CHAT            <- command line
  id:k3x-9f       <- headers, key:value
  to:bob
                  <- blank line ends the headers
  hi              <- body = message text, raw
  ```
  - The message text travels in the body, so newlines and colons need no escaping.
  - Header values escape only `\` and newline.
  - Lists are comma-separated.
  - A sync reply is one `MSG` frame per missed message plus a final `HISTORY upto:N count:K`. A large backlog never needs one giant frame.
  - Malformed frames are rejected with an `ERROR` frame: no command, a bad header line, or a missing blank line.
- **Server metrics** (`/stats`):
  - active connections per protocol
  - frames and bytes in/out, in total and per protocol
  - frames per second over the last 10 s
  - average processing time and average SQLite write time
  - duplicates dropped, resynced messages, dropped sockets, failed logins

## 4. Additional functionality

- **Registration + persistent database (SQLite, `server/storage.py`):**
  - Accounts store a PBKDF2-SHA256 hash (200k iterations, random salt), never the password. Hashing runs in a worker thread so the event loop stays responsive.
  - Login returns a random token (stored hashed). Reconnects use the token, so the password crosses the network once.
  - Messages, recipients and room membership are written in one transaction before the ACK.
  - On restart the server reloads everything. Logging in on another phone gets the full history.
- **Group chat:**
  - `+ Room` joins or creates a room.
  - A room message is stored once with all members as recipients, then fanned out concurrently to the members who are online.
  - Offline members get it through `sync`.
  - Membership persists until `Leave room`.

## 5. Performance evaluation

Run `py scripts/benchmark.py` on the laptop (server running), and paste the printed tables here. For the Wi-Fi test, run it from a second laptop with `--host <server-ip>`, or read the **RTT** shown in the phone header (ping-pong every 10 s).

| Metric | JSON | CSP/1 |
|---|---|---|
| Avg latency A→B (ms) | _fill_ | _fill_ |
| p95 latency (ms) | _fill_ | _fill_ |
| Bytes sent per message | _fill_ | _fill_ |
| Bytes received per message | _fill_ | _fill_ |

| Room members | 2 | 5 | 10 | 25 | 50 |
|---|---|---|---|---|---|
| Avg time to last member (ms) | | | | | |
| Deliveries / s | | | | | |

| Phone position | Avg RTT (ms) |
|---|---|
| Near the access point | _fill_ |
| Far (other room) | _fill_ |

- **Protocol comparison:** in our trial on localhost, CSP/1 frames were about 30% smaller than JSON. Both protocols had similar latency, because on a LAN the time is dominated by the network and not by parsing.
- **Additional functionality:**
  - compare direct vs group latency
  - report the average SQLite write cost per message from `/stats`
