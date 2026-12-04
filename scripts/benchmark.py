"""Performance evaluation for the PDF report (standard library only).

Start the server, then from the project folder:
    py scripts/benchmark.py                         # server on this laptop
    py scripts/benchmark.py --host 192.168.1.5      # server on another machine (Wi-Fi test)

It measures:
  1. Latency      - time from A sending a message until B receives it (per protocol).
  2. Protocols    - JSON vs CSP/1: latency and bytes on the wire per message.
  3. Scalability  - group fan-out time with 2, 5, 10, 25, 50 connected members.
  4. Extra feature- direct vs group message latency, and SQLite write cost (/stats).

Results are printed as Markdown tables (paste them into README.md) and saved to
benchmark_results.json.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import statistics
import sys
import time
import urllib.request
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "server"))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from protocols import build_frame, parse_frame  # noqa: E402
from wsclient import ConnectionClosed, connect  # noqa: E402

PASSWORD = "bench-pass"


# ---------------------------------------------------------------- client side of both protocols
def encode(proto: str, frame: dict) -> str:
    if proto == "json":
        return json.dumps(frame, separators=(",", ":"))
    t = frame["type"]
    if t == "auth":
        return build_frame("AUTH", {"mode": frame["mode"]}, frame["password"])
    if t == "chat":
        return build_frame("CHAT", {"id": frame["id"], "to": frame["to"]}, frame["text"])
    if t == "group_chat":
        return build_frame("GROUP", {"id": frame["id"], "room": frame["room"]}, frame["text"])
    if t == "join_room":
        return build_frame("JOIN", {"room": frame["room"]})
    raise ValueError(t)


def decode(proto: str, raw: str) -> dict:
    if proto == "json":
        return json.loads(raw)
    command, h, body = parse_frame(raw)
    if command in ("ACK", "CHAT", "GROUP_CHAT"):
        return {"type": command.lower(), "message": {"id": h["id"], "text": body}}
    if command == "AUTH_ERROR":
        return {"type": "auth_error", "reason": body}
    return {"type": command.lower(), **h}


class BenchClient:
    def __init__(self, host: str, port: int, name: str, proto: str):
        self.host, self.port, self.name, self.proto = host, port, name, proto
        self.arrivals: dict[str, float] = {}   # message id -> perf_counter() when received
        self.events: dict[str, asyncio.Event] = {}
        self.inbox: asyncio.Queue = asyncio.Queue()

    async def open(self):
        self.ws = await connect(self.host, self.port, f"/ws/{self.name}?proto={self.proto}")
        await self.ws.send(encode(self.proto, {"type": "auth", "mode": "register", "password": PASSWORD}))
        reply = decode(self.proto, await self.ws.recv())
        if reply["type"] != "auth_ok":
            raise RuntimeError(f"{self.name}: {reply}")
        self.task = asyncio.create_task(self._reader())
        return self

    async def _reader(self):
        try:
            while True:
                frame = decode(self.proto, await self.ws.recv())
                if frame["type"] in ("chat", "group_chat"):
                    mid = frame["message"]["id"]
                    self.arrivals[mid] = time.perf_counter()
                    self.event(mid).set()
                elif frame["type"] == "room_joined":
                    self.inbox.put_nowait(frame)
        except ConnectionClosed:
            pass

    def event(self, mid: str) -> asyncio.Event:
        return self.events.setdefault(mid, asyncio.Event())

    async def send(self, frame: dict):
        await self.ws.send(encode(self.proto, frame))

    async def join(self, room: str):
        await self.send({"type": "join_room", "room": room})
        await asyncio.wait_for(self.inbox.get(), 5)

    async def close(self):
        await self.ws.close()


def summary(samples_ms: list[float]) -> dict:
    s = sorted(samples_ms)
    return {"avg_ms": round(statistics.mean(s), 2), "p50_ms": round(s[len(s) // 2], 2),
            "p95_ms": round(s[int(len(s) * 0.95) - 1], 2), "max_ms": round(s[-1], 2), "n": len(s)}


# ---------------------------------------------------------------- tests
async def latency_test(host, port, run, proto, count):
    a = await BenchClient(host, port, f"a{run}{proto}", proto).open()
    b = await BenchClient(host, port, f"b{run}{proto}", proto).open()
    await asyncio.sleep(0.3)                       # let the "users" broadcasts pass
    out0, in0 = a.ws.bytes_out, b.ws.bytes_in
    samples = []
    for i in range(count):
        mid = f"{proto}-{i}-{uuid.uuid4().hex[:6]}"
        start = time.perf_counter()
        await a.send({"type": "chat", "id": mid, "to": b.name, "text": f"benchmark message {i}"})
        await asyncio.wait_for(b.event(mid).wait(), 5)
        samples.append((b.arrivals[mid] - start) * 1000)
    result = summary(samples)
    result["bytes_sent_per_msg"] = round((a.ws.bytes_out - out0) / count, 1)
    result["bytes_received_per_msg"] = round((b.ws.bytes_in - in0) / count, 1)
    await a.close(); await b.close()
    return result


async def group_test(host, port, run, members, count):
    clients = await asyncio.gather(*(BenchClient(host, port, f"g{run}n{members}u{i}", "json").open()
                                     for i in range(members)))
    room = f"bench{run}n{members}"
    for c in clients:
        await c.join(room)
    await asyncio.sleep(0.3)
    sender = clients[0]
    samples, started = [], time.perf_counter()
    for i in range(count):
        mid = f"grp-{members}-{i}-{uuid.uuid4().hex[:6]}"
        t0 = time.perf_counter()
        await sender.send({"type": "group_chat", "id": mid, "room": room, "text": f"fan-out {i}"})
        await asyncio.wait_for(asyncio.gather(*(c.event(mid).wait() for c in clients)), 10)
        samples.append((max(c.arrivals[mid] for c in clients) - t0) * 1000)
    elapsed = time.perf_counter() - started
    result = summary(samples)
    result["members"] = members
    result["deliveries_per_sec"] = round(members * count / elapsed, 1)
    await asyncio.gather(*(c.close() for c in clients))
    return result


def fetch_stats(host, port):
    try:
        with urllib.request.urlopen(f"http://{host}:{port}/stats", timeout=5) as r:
            return json.load(r)
    except Exception as error:
        return {"error": str(error)}


# ---------------------------------------------------------------- main
async def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=8000)
    ap.add_argument("--messages", type=int, default=200, help="messages per latency test")
    ap.add_argument("--sizes", default="2,5,10,25,50", help="group sizes for scalability")
    ap.add_argument("--out", default="benchmark_results.json")
    args = ap.parse_args()
    run = uuid.uuid4().hex[:6]   # fresh usernames every run
    results = {"host": args.host, "time": time.strftime("%Y-%m-%d %H:%M:%S")}

    print(f"Benchmarking ws://{args.host}:{args.port}  (run {run})\n")
    results["latency"] = {}
    for proto in ("json", "csp"):
        results["latency"][proto] = await latency_test(args.host, args.port, run, proto, args.messages)

    print("## 1-2. Latency and protocol comparison (direct message A -> B)\n")
    print("| Protocol | avg ms | p50 ms | p95 ms | max ms | bytes sent/msg | bytes received/msg |")
    print("|---|---|---|---|---|---|---|")
    for proto, r in results["latency"].items():
        print(f"| {proto.upper()} | {r['avg_ms']} | {r['p50_ms']} | {r['p95_ms']} | {r['max_ms']} "
              f"| {r['bytes_sent_per_msg']} | {r['bytes_received_per_msg']} |")

    sizes = [int(x) for x in args.sizes.split(",")]
    results["scalability"] = [await group_test(args.host, args.port, run, n, 30) for n in sizes]
    print("\n## 3. Scalability (group message, time until the LAST member has it)\n")
    print("| Members | avg ms | p95 ms | max ms | deliveries/s |")
    print("|---|---|---|---|---|")
    for r in results["scalability"]:
        print(f"| {r['members']} | {r['avg_ms']} | {r['p95_ms']} | {r['max_ms']} | {r['deliveries_per_sec']} |")

    stats = fetch_stats(args.host, args.port)
    results["server_stats"] = stats
    direct = results["latency"]["json"]["avg_ms"]
    group2 = results["scalability"][0]["avg_ms"] if sizes and sizes[0] == 2 else None
    print("\n## 4. Additional features\n")
    print(f"- Direct message avg latency (JSON): {direct} ms")
    if group2 is not None:
        print(f"- Group message to a 2-member room avg latency: {group2} ms")
    print(f"- Average SQLite write per message (server side): {stats.get('average_db_write_ms')} ms")
    print(f"- Storage: {stats.get('storage')}")

    Path(args.out).write_text(json.dumps(results, indent=2))
    print(f"\nSaved {args.out}")


if __name__ == "__main__":
    asyncio.run(main())
