"""Application-layer protocols.

The server logic in main.py only works with Python dicts such as
    {"type": "chat", "id": "...", "to": "bob", "text": "hi"}
A *codec* turns those dicts into the bytes that travel inside WebSocket text
frames and back. Each socket picks its codec once, with ?proto=json or
?proto=csp in the WebSocket URL, so both protocols share the same transport
guarantees (ACK, de-duplication, sync).

Protocol 1: JSON
    One JSON object per WebSocket frame. Self-describing and easy to debug,
    but every frame repeats every field name.

Protocol 2: CSP/1 (CSEN Simple Protocol), custom text protocol
    Designed by us, in the style of HTTP/STOMP headers:

        COMMAND\\n
        key:value\\n        (zero or more header lines)
        \\n                 (blank line = end of headers)
        body               (raw text, may contain anything, including newlines)

    * The command says what the frame is (CHAT, ACK, SYNC, ...).
    * Header values are escaped: "\\\\" -> "\\\\\\\\", newline -> "\\\\n".
    * The message text always travels in the body, so it never needs escaping.
    * Lists (online users, rooms) are comma-separated; usernames and room names
      cannot contain commas.
    * A sync reply is sent as one MSG frame per missed message followed by one
      HISTORY frame (upto, count), so a big backlog never has to fit in one frame.
"""

from __future__ import annotations

import json
from typing import Any


class ProtocolError(ValueError):
    """The frame does not follow the protocol's syntax."""


# ---------------------------------------------------------------- JSON
class JsonCodec:
    name = "json"

    def decode(self, raw: str) -> dict[str, Any]:
        try:
            data = json.loads(raw)
        except json.JSONDecodeError as error:
            raise ProtocolError("frame must contain valid JSON") from error
        if not isinstance(data, dict) or not isinstance(data.get("type"), str):
            raise ProtocolError("frame must be a JSON object with a string type")
        return data

    def encode(self, payload: dict[str, Any]) -> list[str]:
        return [json.dumps(payload, ensure_ascii=False, separators=(",", ":"))]


# ---------------------------------------------------------------- CSP/1
def _escape(value: Any) -> str:
    return str(value).replace("\\", "\\\\").replace("\n", "\\n")


def _unescape(value: str) -> str:
    out, i = [], 0
    while i < len(value):
        if value[i] == "\\" and i + 1 < len(value):
            out.append("\n" if value[i + 1] == "n" else value[i + 1])
            i += 2
        else:
            out.append(value[i])
            i += 1
    return "".join(out)


def build_frame(command: str, headers: dict[str, Any] | None = None, body: str = "") -> str:
    lines = [command]
    for key, value in (headers or {}).items():
        if value is not None:
            lines.append(f"{key}:{_escape(value)}")
    return "\n".join(lines) + "\n\n" + body


def parse_frame(raw: str) -> tuple[str, dict[str, str], str]:
    head, separator, body = raw.partition("\n\n")
    if not separator:
        raise ProtocolError("CSP frame needs a blank line after the headers")
    lines = head.split("\n")
    command = lines[0].strip()
    if not command.isupper():
        raise ProtocolError("CSP frame must start with an upper-case COMMAND line")
    headers: dict[str, str] = {}
    for line in lines[1:]:
        key, colon, value = line.partition(":")
        if not colon or not key:
            raise ProtocolError(f"bad CSP header line: {line[:40]!r}")
        headers[key.strip()] = _unescape(value)
    return command, headers, body


def _int(headers: dict[str, str], key: str) -> int:
    try:
        return int(headers.get(key, "0"))
    except ValueError as error:
        raise ProtocolError(f"header {key} must be an integer") from error


def _message_headers(m: dict[str, Any]) -> dict[str, Any]:
    return {"id": m["id"], "seq": m["seq"], "from": m["from"], "to": m["to"],
            "room": m.get("room"), "ts": m["ts"], "kind": m["kind"]}


class CspCodec:
    name = "csp"

    # client -> server
    def decode(self, raw: str) -> dict[str, Any]:
        command, h, body = parse_frame(raw)
        if command == "AUTH":       # body = password (any characters allowed)
            return {"type": "auth", "mode": h.get("mode", "login"),
                    "token": h.get("token"), "password": body}
        if command == "SYNC":
            return {"type": "sync", "after": _int(h, "after")}
        if command == "CHAT":
            return {"type": "chat", "id": h.get("id"), "to": h.get("to"), "text": body}
        if command == "GROUP":
            return {"type": "group_chat", "id": h.get("id"), "room": h.get("room"), "text": body}
        if command == "JOIN":
            return {"type": "join_room", "room": h.get("room")}
        if command == "LEAVE":
            return {"type": "leave_room", "room": h.get("room")}
        if command == "PING":
            return {"type": "ping"}
        return {"type": command.lower()}   # main.py answers "unknown message type"

    # server -> client
    def encode(self, p: dict[str, Any]) -> list[str]:
        kind = p["type"]
        if kind in ("ack", "chat", "group_chat"):
            m = p["message"]
            return [build_frame(kind.upper(), _message_headers(m), m["text"])]
        if kind == "history":
            frames = [build_frame("MSG", _message_headers(m), m["text"]) for m in p["messages"]]
            frames.append(build_frame("HISTORY", {"upto": p["upto"], "count": len(p["messages"])}))
            return frames
        if kind == "users":
            return [build_frame("USERS", {"online": ",".join(p["online"]),
                                          "all": ",".join(p.get("all", []))})]
        if kind == "connected":
            return [build_frame("CONNECTED", {"user": p["user"], "rooms": ",".join(p["rooms"])})]
        if kind == "auth_ok":
            return [build_frame("AUTH_OK", {"user": p["user"], "token": p["token"]})]
        if kind == "auth_error":
            return [build_frame("AUTH_ERROR", {}, p["reason"])]
        if kind == "room_joined":
            return [build_frame("ROOM_JOINED", {"room": p["room"],
                                                "members": ",".join(p["members"])})]
        if kind == "room_left":
            return [build_frame("ROOM_LEFT", {"room": p["room"]})]
        if kind == "pong":
            return [build_frame("PONG", {"ts": p["ts"]})]
        if kind == "error":
            return [build_frame("ERROR", {}, p["reason"])]
        raise ValueError(f"CSP has no encoding for {kind}")


CODECS = {"json": JsonCodec(), "csp": CspCodec()}
