"""Connect N clients simultaneously and measure direct-message fan-out.

Start the server first, then run from the project root:
    py scripts/scalability.py --clients 20
    py scripts/scalability.py --url ws://192.168.1.5:8000 --clients 20
"""

from __future__ import annotations

import argparse
import asyncio
import json
import statistics
import time
import uuid
from collections import defaultdict, deque
from dataclasses import dataclass

import websockets
from websockets.exceptions import ConnectionClosed


@dataclass
class SimulatedClient:
    username: str
    socket: websockets.ClientConnection
    inbox: "FrameInbox"
    reader: asyncio.Task


class FrameInbox:
    """Route concurrent frame waiters by type and message ID."""

    def __init__(self) -> None:
        self.pending: dict[tuple[str, str], asyncio.Future] = {}
        self.queued: dict[tuple[str, str], deque] = defaultdict(deque)
        self.condition = asyncio.Condition()

    async def publish(self, frame: dict) -> None:
        message_id = frame.get("message", {}).get("id")
        if not isinstance(message_id, str):
            return
        key = (frame.get("type", ""), message_id)
        arrived_at = time.perf_counter()
        async with self.condition:
            future = self.pending.pop(key, None)
            if future is not None and not future.done():
                future.set_result((arrived_at, frame))
            else:
                self.queued[key].append((arrived_at, frame))

    async def wait_for(self, kind: str, message_id: str, timeout: float = 10):
        key = (kind, message_id)
        async with self.condition:
            if self.queued[key]:
                return self.queued[key].popleft()
            future = asyncio.get_running_loop().create_future()
            self.pending[key] = future
        try:
            return await asyncio.wait_for(future, timeout)
        finally:
            self.pending.pop(key, None)


async def read_frames(socket: websockets.ClientConnection, inbox: FrameInbox) -> None:
    try:
        async for raw in socket:
            await inbox.publish(json.loads(raw))
    except ConnectionClosed:
        return


async def connect_client(base_url: str, username: str) -> SimulatedClient:
    socket = await websockets.connect(
        f"{base_url}/ws/{username}",
        open_timeout=10,
        close_timeout=2,
        max_size=16_384,
    )
    inbox = FrameInbox()
    reader = asyncio.create_task(read_frames(socket, inbox))
    return SimulatedClient(username, socket, inbox, reader)


async def run(base_url: str, count: int) -> dict:
    run_id = uuid.uuid4().hex[:8]
    prefix = f"load{run_id}"
    users = [f"{prefix}{index}" for index in range(count)]
    started = time.perf_counter()
    clients = await asyncio.gather(*(connect_client(base_url, user) for user in users))
    connect_seconds = time.perf_counter() - started

    try:
        waiting = []
        samples = []
        send_started = time.perf_counter()
        for index in range(1, count):
            message_id = f"{run_id}-{index}"
            started_at = time.perf_counter()
            waiting.append((
                started_at,
                asyncio.create_task(clients[0].inbox.wait_for("ack", message_id)),
                asyncio.create_task(clients[index].inbox.wait_for("chat", message_id)),
            ))
            await clients[0].socket.send(json.dumps({
                "type": "chat",
                "id": message_id,
                "to": users[index],
                "text": "N-client scalability check",
            }))

        for started_at, ack_task, delivery_task in waiting:
            ack_at, _ = await ack_task
            delivery_at, _ = await delivery_task
            samples.append(max(ack_at, delivery_at) - started_at)
        elapsed = time.perf_counter() - send_started

        return {
            "clients_connected": count,
            "connect_seconds": round(connect_seconds, 4),
            "messages_sent": len(samples),
            "messages_delivered": len(samples),
            "average_ack_and_delivery_ms": round(statistics.mean(samples) * 1_000, 3),
            "delivery_rate_messages_per_second": round(len(samples) / elapsed, 2) if elapsed else 0,
            "measurement": "localhost or specified network; record the test location",
        }
    finally:
        await asyncio.gather(*(client.socket.close() for client in clients), return_exceptions=True)
        for client in clients:
            client.reader.cancel()
        await asyncio.gather(*(client.reader for client in clients), return_exceptions=True)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default="ws://127.0.0.1:8000", help="server base URL")
    parser.add_argument("--clients", type=int, default=20, help="simultaneous clients (2-500)")
    args = parser.parse_args()
    if not 2 <= args.clients <= 500:
        parser.error("--clients must be between 2 and 500")
    print(json.dumps(asyncio.run(run(args.url.rstrip("/"), args.clients)), indent=2))


if __name__ == "__main__":
    main()
