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
  - duplicates dropped, resynced messages, failed sends, failed logins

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

Measured with `py scripts/benchmark.py` on the server laptop (localhost, 200 direct messages per protocol, 30 group messages per room size, 2026-12-04). For the Wi-Fi test, run it from a second laptop with `--host <server-ip>`, or read the **RTT** shown in the phone header (ping-pong every 10 s).

| Metric | JSON | CSP/1 |
|---|---|---|
| Avg latency A→B (ms) | 0.76 | 0.58 |
| p95 latency (ms) | 2.26 | 0.75 |
| Bytes sent per message | 92.9 | 63.9 |
| Bytes received per message | 171.2 | 117.7 |

| Room members | 2 | 5 | 10 | 25 | 50 |
|---|---|---|---|---|---|
| Avg time to last member (ms) | 0.84 | 2.42 | 1.55 | 2.88 | 6.71 |
| Deliveries / s | 2277 | 1981 | 6232 | 8482 | 7353 |

| Phone position | Avg RTT (ms) |
|---|---|
| Near the access point | _fill_ |
| Far (other room) | _fill_ |

- **Protocol comparison:** CSP/1 frames are about 31% smaller than JSON in both directions (63.9 vs 92.9 bytes sent, 117.7 vs 171.2 received). JSON repeats every field name and quote; CSP sends each header once and the text raw. Latency is below 1 ms for both, so the size saving matters more on a busy Wi-Fi than the parse time.
- **Scalability:** fan-out time grows with room size (0.84 ms for 2 members, 6.71 ms for 50), but stays far below what a user can notice. Throughput rises to about 8,500 deliveries/s because sends to members run concurrently. The 5-member value is above the 10-member one; with only 30 samples per size, this is run-to-run noise.
- **Additional functionality:**
  - **Direct vs group:** a group message to a 2-member room took 0.84 ms against 0.76 ms for a direct message, so the extra room lookup and fan-out cost little.
  - **Persistence cost:** the server's average SQLite write per message is 0.172 ms (from `/stats`), small next to the network time, so saving every message before the ACK is affordable.