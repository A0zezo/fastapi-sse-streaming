import json

import pytest
from fastapi.testclient import TestClient

from sse import create_app, format_event, parse_sse


@pytest.fixture()
def client():
    return TestClient(create_app())


def read_events(client, url):
    with client.stream("GET", url) as r:
        assert r.status_code == 200
        lines = [line for line in r.iter_lines()]
    return lines


def test_parser_handles_comments_and_multiline_data():
    lines = [": comment", "event: token", "id: 7", "data: one", "data: two", "", ""]
    events = parse_sse(lines)
    assert len(events) == 1
    assert events[0].event == "token"
    assert events[0].id == "7"
    assert events[0].data == "one\ntwo"


def test_parser_handles_crlf_and_missing_space():
    events = parse_sse(["event:ping\r", "data:{\"a\":1}\r", "\r"])
    assert events[0].event == "ping"
    assert json.loads(events[0].data) == {"a": 1}


def test_parser_returns_empty_for_comments_only():
    assert parse_sse([": a", ": b", ""]) == []


def test_format_event_shape():
    assert format_event({"x": 1}, event="token", event_id=3) == 'id: 3\nevent: token\ndata: {"x":1}\n\n'
    assert format_event("plain", event="done") == "event: done\ndata: plain\n\n"


def test_stream_returns_sse_content_type(client):
    with client.stream("GET", "/stream?n=3") as r:
        assert r.headers["content-type"].startswith("text/event-stream")
        assert r.headers["cache-control"] == "no-cache"
        assert r.headers["x-accel-buffering"] == "no"


def test_stream_emits_tokens_in_order_then_done(client):
    events = parse_sse(read_events(client, "/stream?n=4"))
    assert [e.event for e in events] == ["token"] * 4 + ["done"]
    assert [e.id for e in events[:4]] == ["0", "1", "2", "3"]
    assert [json.loads(e.data)["index"] for e in events[:4]] == [0, 1, 2, 3]
    assert json.loads(events[-1].data) == {"n": 4}


def test_heartbeat_comments_are_skipped_by_the_parser(client):
    lines = read_events(client, "/stream?n=5&heartbeat_every=2")
    assert any(line.startswith(": keep-alive") for line in lines)
    events = parse_sse(lines)
    assert [e.event for e in events] == ["token"] * 5 + ["done"]


def test_error_stream_stops_after_the_error_event(client):
    events = parse_sse(read_events(client, "/stream/error?n=5&fail_at=2"))
    assert [e.event for e in events] == ["token", "token", "error"]
    assert json.loads(events[-1].data)["reason"] == "upstream failed"


def test_validation_rejects_bad_query(client):
    assert client.get("/stream?n=0").status_code == 422
    assert client.get("/stream?n=1001").status_code == 422
    assert client.get("/stream?delay_ms=-5").status_code == 422


def test_json_endpoint_matches_the_stream_length(client):
    body = client.get("/stream/count?n=6").json()
    events = parse_sse(read_events(client, "/stream?n=6"))
    tokens = [json.loads(e.data)["text"] for e in events if e.event == "token"]
    assert tokens == body["tokens"]
