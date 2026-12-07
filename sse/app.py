"""A FastAPI app that streams server-sent events.

Three endpoints:
  GET /stream       token events, then a done event
  GET /stream/error an error event part-way through, then the stream ends
  GET /stream/count the same thing as plain JSON, for comparison in the demo
"""
from __future__ import annotations

import asyncio
import json

from fastapi import FastAPI, Query
from fastapi.responses import StreamingResponse

SSE_HEADERS = {
    "Cache-Control": "no-cache",
    "Connection": "keep-alive",
    "X-Accel-Buffering": "no",  # stop nginx from buffering the stream
}


def format_event(data: dict | str, event: str | None = None, event_id: int | str | None = None) -> str:
    body = data if isinstance(data, str) else json.dumps(data, separators=(",", ":"))
    out = ""
    if event_id is not None:
        out += f"id: {event_id}\n"
    if event is not None:
        out += f"event: {event}\n"
    for line in body.split("\n"):
        out += f"data: {line}\n"
    return out + "\n"


def create_app() -> FastAPI:
    app = FastAPI(title="SSE streaming demo", version="1.0.0")

    @app.get("/stream")
    async def stream(
        n: int = Query(5, ge=1, le=1000),
        delay_ms: int = Query(0, ge=0, le=5000),
        heartbeat_every: int = Query(0, ge=0, le=100),
    ):
        async def gen():
            for i in range(n):
                if delay_ms:
                    await asyncio.sleep(delay_ms / 1000)
                if heartbeat_every and i and i % heartbeat_every == 0:
                    yield ": keep-alive\n\n"
                yield format_event({"index": i, "text": f"token-{i}"}, event="token", event_id=i)
            yield format_event({"n": n}, event="done")

        return StreamingResponse(gen(), media_type="text/event-stream", headers=SSE_HEADERS)

    @app.get("/stream/error")
    async def stream_error(n: int = Query(5, ge=1, le=100), fail_at: int = Query(2, ge=0)):
        async def gen():
            for i in range(n):
                if i == fail_at:
                    yield format_event({"index": i, "reason": "upstream failed"}, event="error")
                    return
                yield format_event({"index": i, "text": f"token-{i}"}, event="token", event_id=i)

        return StreamingResponse(gen(), media_type="text/event-stream", headers=SSE_HEADERS)

    @app.get("/stream/count")
    def count(n: int = Query(5, ge=1, le=1000)):
        return {"n": n, "tokens": [f"token-{i}" for i in range(n)]}

    return app


app = create_app()
