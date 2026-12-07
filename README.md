# fastapi-sse-streaming

Server-sent events in FastAPI: a token stream, a heartbeat, a stream that fails part-way through, and a small SSE parser so the wire format is tested rather than assumed.

## What is here

- `sse/parser.py` - `parse_sse`, which handles `event:`, `data:` (including multi-line), `id:`, `retry:`, comment lines and CRLF, and dispatches on blank lines.
- `sse/app.py` - `create_app()` with `GET /stream` (token events then a `done` event), `GET /stream/error` (an `error` event then the stream ends), `GET /stream/count` (the same data as plain JSON) and `format_event`.
- `tests/test_sse.py` - parser cases, content type and anti-buffering headers, event order and ids, heartbeats skipped by the parser, error stream truncation, 422 validation, JSON/SSE parity.
- `demo.py` - the raw wire bytes, the parsed events, then a real uvicorn server on a socket to measure time-to-first-event against the total.

## Run it

```
pip install fastapi httpx uvicorn pytest
python3 -m pytest -q
python3 demo.py
```

## Real output (`python3 demo.py`, this machine)

```
/home/sandbox/.local/lib/python3.10/site-packages/fastapi/testclient.py:1: StarletteDeprecationWarning: Using `httpx` with `starlette.testclient` is deprecated; install `httpx2` instead.
  from starlette.testclient import TestClient as TestClient  # noqa
GET /stream?n=3 -> 200 text/event-stream; charset=utf-8
raw lines on the wire (repr, so blank lines show):
  'id: 0'
  'event: token'
  'data: {"index":0,"text":"token-0"}'
  ''
  'id: 1'
  'event: token'
  'data: {"index":1,"text":"token-1"}'
  ''
  'id: 2'
  'event: token'
  'data: {"index":2,"text":"token-2"}'
  ''
  'event: done'
  'data: {"n":3}'
  ''

parsed events:
  event   id   data
  token   0    {"index":0,"text":"token-0"}
  token   1    {"index":1,"text":"token-1"}
  token   2    {"index":2,"text":"token-2"}
  done    None {"n":3}

heartbeat: GET /stream?n=5&heartbeat_every=2
  2 comment lines, 6 events: ['token', 'token', 'token', 'token', 'token', 'done']

error stream: GET /stream/error?n=5&fail_at=2
  ['token', 'token', 'error']
  last data: {"index":2,"reason":"upstream failed"}

validation: /stream?n=0 -> 422  /stream?n=1001 -> 422

real server on 127.0.0.1:52875: time to first event vs total
  endpoint                            first event    total  events
  /stream?n=5&delay_ms=40                    41ms    203ms       6
  /stream/count?n=5 (plain JSON)              n/a      4ms       1
  the JSON endpoint cannot deliver anything before the whole body exists
```

Tests: `10 passed, 1 warning in 0.29s` (the suite prints one Starlette deprecation warning about `httpx` in this environment; it does not affect results)

## What the numbers say

- The wire dump shows the framing exactly: `id`, `event` and `data` lines per event, then a blank line. The parser reassembles them in order and the `done` event has no id.
- Streaming is real, not simulated: against a uvicorn server the first event arrives 41 ms into a response that completes at 203 ms, for five tokens spaced 40 ms apart. The plain JSON endpoint returns the same data in one 4 ms body, because it cannot send anything before the whole response exists.
- Heartbeats arrive as `: keep-alive` comment lines (2 of them for 5 tokens with `heartbeat_every=2`) and the parser drops them, so a client never sees them as events.
- The error stream stops after the `error` event instead of emitting the remaining tokens: `[token, token, error]`.
- `TestClient` collects the whole body before `iter_lines` yields, so it can show the bytes but not the timing. That is why the timing section starts a real server; a demo that timed the test client would have reported first-byte equal to total and been wrong.

## Limits

- No reconnection support: no `Last-Event-ID` replay, no `retry:` hint sent to the client, no resume after a drop. That is the part of SSE that matters most in production and it is not here.
- No authentication, no per-connection limits, no backpressure handling if a client reads slowly.
- `X-Accel-Buffering: no` is set for nginx, but this was never run behind a proxy, so that header is untested here.
- Single process: a real deployment needs to think about which worker holds the event source.
