"""A small server-sent-events parser, so the wire format is testable on its own."""
from __future__ import annotations

from dataclasses import dataclass, field


@dataclass
class SSEEvent:
    event: str = "message"
    data: str = ""
    id: str | None = None
    retry: int | None = None


def parse_sse(lines) -> list[SSEEvent]:
    """Parse SSE text lines into events. Blank line dispatches, ':' is a comment."""
    events: list[SSEEvent] = []
    cur = SSEEvent()
    data_parts: list[str] = []
    seen_any = False

    def dispatch():
        nonlocal cur, data_parts, seen_any
        if not seen_any:
            return
        cur.data = "\n".join(data_parts)
        events.append(cur)
        cur = SSEEvent()
        data_parts = []
        seen_any = False

    for raw in lines:
        line = raw.rstrip("\r")
        if line == "":
            dispatch()
            continue
        if line.startswith(":"):
            continue
        name, _, value = line.partition(":")
        if value.startswith(" "):
            value = value[1:]
        seen_any = True
        if name == "event":
            cur.event = value
        elif name == "data":
            data_parts.append(value)
        elif name == "id":
            cur.id = value
        elif name == "retry":
            cur.retry = int(value)
    dispatch()
    return events
