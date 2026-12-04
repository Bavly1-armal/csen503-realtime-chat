"""
Minimal WebSocket (RFC 6455) client used by the benchmark (standard library only,
so the benchmark runs without installing anything).

It counts bytes_in / bytes_out at the WebSocket level (frame headers
included), which the benchmark uses to compare the two protocols' overhead.
"""

import asyncio
import base64
import hashlib
import os
import struct
import time

# Fixed GUID from RFC 6455 section 1.3, used to compute Sec-WebSocket-Accept.
_WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

# Frame opcodes (RFC 6455 section 5.2)
OP_CONT, OP_TEXT, OP_BINARY = 0x0, 0x1, 0x2
OP_CLOSE, OP_PING, OP_PONG = 0x8, 0x9, 0xA

MAX_MESSAGE_SIZE = 1 << 20  # 1 MiB: refuse anything bigger (protects server memory)


class ConnectionClosed(Exception):
    """Raised when the peer closes the socket or the stream breaks."""


# --------------------------------------------------------------------------
# HTTP request parsing (only what we need for the handshake + static files)
# --------------------------------------------------------------------------
class HttpRequest:
    def __init__(self, method, path, headers):
        self.method = method
        self.path = path
        self.headers = headers  # keys are lower-case

    @property
    def is_websocket(self):
        return (self.headers.get("upgrade", "").lower() == "websocket"
                and "sec-websocket-key" in self.headers)


async def read_http_request(reader, timeout=10):
    """Read one HTTP request head (request line + headers) from the stream."""
    raw = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), timeout)
    lines = raw.decode("latin-1").split("\r\n")
    method, path, _version = lines[0].split(" ", 2)
    headers = {}
    for line in lines[1:]:
        if ":" in line:
            k, v = line.split(":", 1)
            headers[k.strip().lower()] = v.strip()
    return HttpRequest(method, path, headers)


def _accept_key(client_key: str) -> str:
    digest = hashlib.sha1((client_key + _WS_GUID).encode()).digest()
    return base64.b64encode(digest).decode()


async def server_handshake(req, reader, writer):
    """Answer the HTTP Upgrade request; afterwards the TCP stream speaks WebSocket."""
    response = (
        "HTTP/1.1 101 Switching Protocols\r\n"
        "Upgrade: websocket\r\n"
        "Connection: Upgrade\r\n"
        f"Sec-WebSocket-Accept: {_accept_key(req.headers['sec-websocket-key'])}\r\n"
        "\r\n"
    )
    writer.write(response.encode())
    await writer.drain()
    return WebSocket(reader, writer, is_client=False)


async def connect(host, port, path="/ws"):
    """Client side handshake (used by the Python test client / CLI client)."""
    reader, writer = await asyncio.open_connection(host, port)
    key = base64.b64encode(os.urandom(16)).decode()
    writer.write((
        f"GET {path} HTTP/1.1\r\nHost: {host}:{port}\r\n"
        "Upgrade: websocket\r\nConnection: Upgrade\r\n"
        f"Sec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\n\r\n"
    ).encode())
    await writer.drain()
    head = await reader.readuntil(b"\r\n\r\n")
    if b" 101 " not in head.split(b"\r\n", 1)[0]:
        writer.close()
        raise ConnectionError(f"handshake refused: {head[:80]!r}")
    if _accept_key(key).encode() not in head:
        writer.close()
        raise ConnectionError("bad Sec-WebSocket-Accept")
    return WebSocket(reader, writer, is_client=True)


# --------------------------------------------------------------------------
# WebSocket connection: framing, control frames, close
# --------------------------------------------------------------------------
class WebSocket:
    def __init__(self, reader, writer, is_client):
        self.reader = reader
        self.writer = writer
        self.is_client = is_client          # clients MUST mask frames, servers MUST NOT
        self.closed = False
        self.last_seen = time.monotonic()   # updated on every frame received (liveness)
        self.bytes_in = 0
        self.bytes_out = 0
        self._write_lock = asyncio.Lock()   # recv() may send pongs while another task sends data

    # ---- sending -------------------------------------------------------
    async def _send_frame(self, opcode, payload: bytes):
        if self.closed:
            raise ConnectionClosed()
        header = bytearray([0x80 | opcode])  # FIN=1: we never fragment our own messages
        mask_bit = 0x80 if self.is_client else 0
        n = len(payload)
        if n < 126:
            header.append(mask_bit | n)
        elif n < 65536:
            header.append(mask_bit | 126)
            header += struct.pack("!H", n)
        else:
            header.append(mask_bit | 127)
            header += struct.pack("!Q", n)
        if self.is_client:
            mask = os.urandom(4)
            header += mask
            payload = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
        async with self._write_lock:
            try:
                self.writer.write(bytes(header) + payload)
                await self.writer.drain()   # back-pressure: wait if the TCP send buffer is full
            except (ConnectionError, OSError) as e:
                self._abort()
                raise ConnectionClosed() from e
        self.bytes_out += len(header) + len(payload)

    async def send(self, text: str):
        await self._send_frame(OP_TEXT, text.encode("utf-8"))

    async def ping(self):
        await self._send_frame(OP_PING, b"")

    # ---- receiving -----------------------------------------------------
    async def _read_frame(self):
        try:
            b1, b2 = await self.reader.readexactly(2)
            fin, opcode = b1 & 0x80, b1 & 0x0F
            masked, n = b2 & 0x80, b2 & 0x7F
            if n == 126:
                (n,) = struct.unpack("!H", await self.reader.readexactly(2))
            elif n == 127:
                (n,) = struct.unpack("!Q", await self.reader.readexactly(8))
            if n > MAX_MESSAGE_SIZE:
                raise ConnectionClosed("frame too large")
            mask = await self.reader.readexactly(4) if masked else None
            payload = await self.reader.readexactly(n)
        except (asyncio.IncompleteReadError, ConnectionError, OSError) as e:
            # EOF or reset: the TCP connection is gone (phone left Wi-Fi, tab closed, ...)
            self._abort()
            raise ConnectionClosed() from e
        if mask:
            payload = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
        self.last_seen = time.monotonic()
        self.bytes_in += 2 + n
        return bool(fin), opcode, payload

    async def recv(self) -> str:
        """Return the next complete text message. Handles ping/pong/close internally."""
        parts, msg_opcode = [], None
        while True:
            fin, opcode, payload = await self._read_frame()
            if opcode == OP_PING:
                await self._send_frame(OP_PONG, payload)
                continue
            if opcode == OP_PONG:
                continue
            if opcode == OP_CLOSE:
                try:
                    await self._send_frame(OP_CLOSE, payload[:2])
                except ConnectionClosed:
                    pass
                self._abort()
                raise ConnectionClosed("peer closed")
            if opcode in (OP_TEXT, OP_BINARY):
                msg_opcode, parts = opcode, [payload]
            elif opcode == OP_CONT and msg_opcode is not None:
                parts.append(payload)
            else:
                continue  # unknown/unexpected opcode: ignore
            if sum(map(len, parts)) > MAX_MESSAGE_SIZE:
                self._abort()
                raise ConnectionClosed("message too large")
            if fin:
                return b"".join(parts).decode("utf-8", errors="replace")

    # ---- closing -------------------------------------------------------
    async def close(self, code=1000):
        if self.closed:
            return
        try:
            await asyncio.wait_for(self._send_frame(OP_CLOSE, struct.pack("!H", code)), 2)
        except (ConnectionClosed, asyncio.TimeoutError):
            pass
        self._abort()

    def _abort(self):
        if not self.closed:
            self.closed = True
            try:
                self.writer.close()
            except Exception:
                pass
