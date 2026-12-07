import socket
import threading
import time

import httpx
import uvicorn
from fastapi.testclient import TestClient

from sse import create_app, parse_sse

app = create_app()
client = TestClient(app)


def stream(url):
    with client.stream("GET", url) as r:
        return r.status_code, r.headers["content-type"], [line for line in r.iter_lines()]


status, ctype, lines = stream("/stream?n=3")
print(f"GET /stream?n=3 -> {status} {ctype}")
print("raw lines on the wire (repr, so blank lines show):")
for line in lines:
    print(f"  {line!r}")

events = parse_sse(lines)
print("\nparsed events:")
print(f"  {'event':<7} {'id':<4} data")
for e in events:
    print(f"  {e.event:<7} {str(e.id):<4} {e.data}")

print("\nheartbeat: GET /stream?n=5&heartbeat_every=2")
_, _, hb_lines = stream("/stream?n=5&heartbeat_every=2")
comments = [l for l in hb_lines if l.startswith(":")]
hb_events = parse_sse(hb_lines)
print(f"  {len(comments)} comment lines, {len(hb_events)} events: {[e.event for e in hb_events]}")

print("\nerror stream: GET /stream/error?n=5&fail_at=2")
_, _, err_lines = stream("/stream/error?n=5&fail_at=2")
err_events = parse_sse(err_lines)
print(f"  {[e.event for e in err_events]}")
print(f"  last data: {err_events[-1].data}")

print("\nvalidation: /stream?n=0 ->", client.get("/stream?n=0").status_code,
      " /stream?n=1001 ->", client.get("/stream?n=1001").status_code)


# TestClient collects the whole body before iter_lines yields, so timing needs a
# real server on a socket. uvicorn runs in a thread here; nothing is mocked.
def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


port = free_port()
server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port, log_level="warning"))
thread = threading.Thread(target=server.run, daemon=True)
thread.start()
for _ in range(100):
    if server.started:
        break
    time.sleep(0.05)

base = f"http://127.0.0.1:{port}"
print(f"\nreal server on 127.0.0.1:{port}: time to first event vs total")
print(f"  {'endpoint':<34} {'first event':>12} {'total':>8} {'events':>7}")
with httpx.stream("GET", f"{base}/stream?n=5&delay_ms=40", timeout=10) as r:
    t0 = time.perf_counter()
    first = None
    got = []
    for line in r.iter_lines():
        if line and first is None:
            first = time.perf_counter() - t0
        got.append(line)
    total = time.perf_counter() - t0
print(f"  {'/stream?n=5&delay_ms=40':<34} {first * 1000:>10.0f}ms {total * 1000:>6.0f}ms "
      f"{len(parse_sse(got)):>7}")

t0 = time.perf_counter()
r = httpx.get(f"{base}/stream/count?n=5", timeout=10)
total_json = time.perf_counter() - t0
print(f"  {'/stream/count?n=5 (plain JSON)':<34} {'n/a':>12} {total_json * 1000:>6.0f}ms "
      f"{'1':>7}")
print("  the JSON endpoint cannot deliver anything before the whole body exists")

server.should_exit = True
thread.join(timeout=10)
