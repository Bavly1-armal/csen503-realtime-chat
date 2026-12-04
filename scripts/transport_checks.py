"""End-to-end checks for the Member A WebSocket transport.

Run the server first, then:
    py scripts/transport_checks.py
    py scripts/transport_checks.py --url ws://192.168.1.5:8000
"""

from __future__ import annotations

import argparse
import asyncio
import json
import uuid

import websockets


async def receive_until(socket, kind: str, message_id: str | None = None, timeout: float = 5):
    async def find():
        async for raw in socket:
            frame = json.loads(raw)
            message = frame.get("message", {})
            if frame.get("type") == kind and (
                message_id is None or message.get("id") == message_id
            ):
                return frame
        raise RuntimeError(f"socket closed before receiving {kind}")

    return await asyncio.wait_for(find(), timeout)


PASSWORD = "check-pass"


async def connect(base_url: str, username: str, mode: str = "register"):
    """Open a socket and log in (the server's first frame must be auth)."""
    socket = await websockets.connect(f"{base_url}/ws/{username}", max_size=16_384)
    await send_frame(socket, {"type": "auth", "mode": mode, "password": PASSWORD})
    reply = json.loads(await socket.recv())
    if reply.get("type") != "auth_ok":
        raise RuntimeError(f"login failed for {username}: {reply}")
    return socket


async def send_frame(socket, frame: dict) -> None:
    await socket.send(json.dumps(frame, ensure_ascii=False))


async def run(base_url: str) -> None:
    run_id = uuid.uuid4().hex[:8]
    alice_name, bob_name, cara_name = (f"{name}{run_id}" for name in ("alice", "bob", "cara"))
    alice = bob = cara = bob_reconnected = None
    checks = []
    try:
        alice, bob, cara = await asyncio.gather(
            connect(base_url, alice_name),
            connect(base_url, bob_name),
            connect(base_url, cara_name),
        )
        checks.append("three simultaneous clients connected")

        # ACK plus one recipient delivery.
        direct_id = f"direct-{run_id}"
        await send_frame(alice, {"type": "chat", "id": direct_id,
                                 "to": bob_name, "text": "online direct message"})
        await receive_until(alice, "ack", direct_id)
        await receive_until(bob, "chat", direct_id)
        checks.append("direct message ACK and delivery")

        # A duplicate ID must be re-ACKed without a second delivery.
        await send_frame(alice, {"type": "chat", "id": direct_id,
                                 "to": bob_name, "text": "online direct message"})
        await receive_until(alice, "ack", direct_id)
        try:
            await asyncio.wait_for(bob.recv(), 0.25)
            raise AssertionError("duplicate message was delivered twice")
        except TimeoutError:
            pass
        checks.append("duplicate message re-ACKed without duplicate delivery")

        room = f"team-{run_id}"
        for username, socket in ((alice_name, alice), (bob_name, bob), (cara_name, cara)):
            await send_frame(socket, {"type": "join_room", "room": room})
            reply = await receive_until(socket, "room_joined")
            assert reply["room"] == room and username in reply["members"]
        checks.append("room join and member list")

        group_id = f"group-{run_id}"
        await send_frame(alice, {"type": "group_chat", "id": group_id,
                                 "room": room, "text": "room fan-out"})
        await receive_until(alice, "ack", group_id)
        for socket in (alice, bob, cara):
            await receive_until(socket, "group_chat", group_id)
        checks.append("group message ACK and fan-out to all room members")

        await bob.close()
        bob = None
        offline_direct_id = f"offline-direct-{run_id}"
        offline_group_id = f"offline-group-{run_id}"
        await send_frame(alice, {"type": "chat", "id": offline_direct_id,
                                 "to": bob_name, "text": "queued while offline"})
        await receive_until(alice, "ack", offline_direct_id)
        await send_frame(alice, {"type": "group_chat", "id": offline_group_id,
                                 "room": room, "text": "room message while offline"})
        await receive_until(alice, "ack", offline_group_id)
        await receive_until(cara, "group_chat", offline_group_id)

        bob_reconnected = await connect(base_url, bob_name, mode="login")
        await send_frame(bob_reconnected, {"type": "sync", "after": 0})
        history = await receive_until(bob_reconnected, "history")
        history_ids = {message["id"] for message in history["messages"]}
        assert offline_direct_id in history_ids
        assert offline_group_id in history_ids
        checks.append("sync restored missed direct and room messages after reconnect")

        # Closing one socket must leave the other clients usable.
        await alice.close()
        alice = None
        after_close_id = f"after-close-{run_id}"
        await send_frame(cara, {"type": "chat", "id": after_close_id,
                                "to": bob_name, "text": "other sockets still work"})
        await receive_until(cara, "ack", after_close_id)
        await receive_until(bob_reconnected, "chat", after_close_id)
        checks.append("remaining clients continued after another socket closed")

        print(json.dumps({"result": "PASS", "checks": checks}, indent=2))
    finally:
        for socket in (alice, bob, cara, bob_reconnected):
            if socket is not None:
                await socket.close()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default="ws://127.0.0.1:8000", help="server base URL")
    args = parser.parse_args()
    asyncio.run(run(args.url.rstrip("/")))


if __name__ == "__main__":
    main()
