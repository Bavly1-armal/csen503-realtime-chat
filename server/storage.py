"""Persistent storage: user registration and message history in SQLite.

SQLite ships with Python (no extra install) and keeps everything in one file,
data/chat.db. The server still keeps its working copy in memory (fast lookups
for sync and de-duplication); this module makes that copy survive restarts and
lets a user log in from another phone and get the full history.

Tables
    users(username, salt, pw_hash, created)
    sessions(token_hash, username, created)   login tokens, stored hashed
    messages(seq, id, sender, recipient, room, text, ts, kind)
    message_recipients(seq, username)        who may see each message
    room_members(room, username)

Passwords are never stored: we store PBKDF2-HMAC-SHA256(password, random salt).
Every write is committed before the server ACKs the message.
"""

from __future__ import annotations

import hashlib
import secrets
import sqlite3
import time
from pathlib import Path
from typing import Any

PBKDF2_ITERATIONS = 200_000
MIN_PASSWORD_LENGTH = 4

SCHEMA = """
CREATE TABLE IF NOT EXISTS users (
    username TEXT PRIMARY KEY, salt BLOB NOT NULL, pw_hash BLOB NOT NULL, created REAL NOT NULL);
CREATE TABLE IF NOT EXISTS sessions (
    token_hash TEXT PRIMARY KEY, username TEXT NOT NULL, created REAL NOT NULL);
CREATE TABLE IF NOT EXISTS messages (
    seq INTEGER PRIMARY KEY, id TEXT NOT NULL, sender TEXT NOT NULL, recipient TEXT NOT NULL,
    room TEXT, text TEXT NOT NULL, ts REAL NOT NULL, kind TEXT NOT NULL,
    UNIQUE (sender, id));
CREATE TABLE IF NOT EXISTS message_recipients (
    seq INTEGER NOT NULL, username TEXT NOT NULL, PRIMARY KEY (seq, username));
CREATE TABLE IF NOT EXISTS room_members (
    room TEXT NOT NULL, username TEXT NOT NULL, PRIMARY KEY (room, username));
"""


def hash_password(password: str, salt: bytes) -> bytes:
    return hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt, PBKDF2_ITERATIONS)


def _hash_token(token: str) -> str:
    return hashlib.sha256(token.encode()).hexdigest()


class Storage:
    def __init__(self, path: str):
        if path != ":memory:":
            Path(path).parent.mkdir(parents=True, exist_ok=True)
        self.path = path
        self.db = sqlite3.connect(path)
        # WAL lets reads continue during writes; NORMAL sync is safe against
        # app crashes and much faster than FULL on a laptop disk.
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=NORMAL")
        self.db.executescript(SCHEMA)
        self.db.commit()
        self.write_count = 0
        self.write_ms_total = 0.0

    # ------------------------------------------------------------ users
    def user_exists(self, username: str) -> bool:
        row = self.db.execute("SELECT 1 FROM users WHERE username = ?", (username,)).fetchone()
        return row is not None

    def all_users(self) -> list[str]:
        return [r[0] for r in self.db.execute("SELECT username FROM users ORDER BY username")]

    # Hashing a password takes ~0.1 s on purpose (it slows down guessing), so
    # main.py runs hash_password() in a worker thread and only the quick
    # database reads/writes below run on the event loop.
    def password_record(self, username: str) -> tuple[bytes, bytes] | None:
        row = self.db.execute("SELECT salt, pw_hash FROM users WHERE username = ?",
                              (username,)).fetchone()
        return (row[0], row[1]) if row else None

    def create_user(self, username: str, salt: bytes, pw_hash: bytes) -> bool:
        try:
            with self.db:
                self.db.execute("INSERT INTO users VALUES (?, ?, ?, ?)",
                                (username, salt, pw_hash, time.time()))
            return True
        except sqlite3.IntegrityError:   # someone registered the same name meanwhile
            return False

    def new_token(self, username: str) -> str:
        """Random login token, so a reconnecting phone never re-sends the password."""
        token = secrets.token_urlsafe(32)
        self.db.execute("INSERT INTO sessions VALUES (?, ?, ?)",
                        (_hash_token(token), username, time.time()))
        self.db.commit()
        return token

    def user_for_token(self, token: str) -> str | None:
        row = self.db.execute("SELECT username FROM sessions WHERE token_hash = ?",
                              (_hash_token(token),)).fetchone()
        return row[0] if row else None

    # ------------------------------------------------------------ messages
    def save_message(self, m: dict[str, Any], recipients: set[str]) -> None:
        started = time.perf_counter()
        with self.db:   # one transaction: message + recipients, committed together
            self.db.execute(
                "INSERT INTO messages VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (m["seq"], m["id"], m["from"], m["to"], m.get("room"), m["text"], m["ts"], m["kind"]))
            self.db.executemany("INSERT INTO message_recipients VALUES (?, ?)",
                                [(m["seq"], name) for name in recipients])
        self.write_count += 1
        self.write_ms_total += (time.perf_counter() - started) * 1000

    def load_messages(self) -> list[tuple[dict[str, Any], set[str]]]:
        recipients: dict[int, set[str]] = {}
        for seq, name in self.db.execute("SELECT seq, username FROM message_recipients"):
            recipients.setdefault(seq, set()).add(name)
        out = []
        for seq, mid, sender, to, room, text, ts, kind in self.db.execute(
                "SELECT seq, id, sender, recipient, room, text, ts, kind FROM messages ORDER BY seq"):
            m = {"id": mid, "seq": seq, "from": sender, "to": to, "text": text, "ts": ts, "kind": kind}
            if room is not None:
                m["room"] = room
            out.append((m, recipients.get(seq, set())))
        return out

    # ------------------------------------------------------------ rooms
    def join_room(self, room: str, username: str) -> None:
        with self.db:
            self.db.execute("INSERT OR IGNORE INTO room_members VALUES (?, ?)", (room, username))

    def leave_room(self, room: str, username: str) -> None:
        with self.db:
            self.db.execute("DELETE FROM room_members WHERE room = ? AND username = ?",
                            (room, username))

    def load_rooms(self) -> list[tuple[str, str]]:
        return list(self.db.execute("SELECT room, username FROM room_members"))

    def avg_write_ms(self) -> float:
        return round(self.write_ms_total / self.write_count, 3) if self.write_count else 0.0
