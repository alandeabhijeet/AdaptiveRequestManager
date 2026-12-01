import asyncio
import json

import httpx
import pytest

from adaptive import Adaptive
from adaptive.admission.outcomes import CircuitOutcome
from adaptive.monitoring.config import MonitoringConfig
from adaptive.monitoring.http_server import RequestSlots, create_http_app
from adaptive.monitoring.snapshot import SnapshotProvider

TOKEN = "http-monitoring-test-token-0123456789abcdef"
AUTH = {"Authorization": f"Bearer {TOKEN}"}


def make_app(**settings):
    adaptive = Adaptive()
    adaptive.state.get_or_create_route_tracker("GET /a").record_completion(10.0, CircuitOutcome.SUCCESS)
    config = MonitoringConfig(TOKEN, **settings)
    return create_http_app(config, SnapshotProvider(adaptive, 0.0))


async def get(app, path, headers=None):
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://monitor") as client:
        return await client.get(path, headers=headers)


def run(coro):
    return asyncio.run(coro)


@pytest.mark.parametrize(
    "headers",
    [
        None,
        {"Authorization": TOKEN},
        {"Authorization": "Bearer wrong-token-but-long-enough-to-look-real"},
        {"Authorization": f"Basic {TOKEN}"},
        {"X-Api-Key": TOKEN},
    ],
)
def test_every_auth_failure_gets_the_same_401(headers):
    response = run(get(make_app(), "/v1/snapshot", headers))
    assert response.status_code == 401
    assert response.json() == {"error": "unauthorized"}
    assert response.headers["www-authenticate"] == "Bearer"
    assert TOKEN not in response.text and TOKEN not in str(response.headers)


def test_token_in_query_string_is_not_accepted():
    assert run(get(make_app(), f"/v1/snapshot?token={TOKEN}")).status_code == 401


def test_authorized_request_returns_the_full_snapshot():
    response = run(get(make_app(), "/v1/snapshot", AUTH))
    assert response.status_code == 200
    assert response.headers["content-type"] == "application/json"
    assert response.headers["cache-control"] == "no-store"
    body = response.json()
    assert set(body) == {"schema_version", "generated_at_unix", "process", "system", "routes"}
    assert body["routes"][0]["route"] == "GET /a"
    assert TOKEN not in response.text


def test_healthz_needs_no_token_and_returns_no_data():
    response = run(get(make_app(), "/healthz"))
    assert response.status_code == 200 and response.json() == {"status": "ok"}


def test_unknown_paths_are_hidden_behind_auth():
    assert run(get(make_app(), "/nope")).status_code == 401
    assert run(get(make_app(), "/nope", AUTH)).status_code == 404


def test_request_slots_limit_and_release():
    slots = RequestSlots(2)
    assert slots.try_acquire() and slots.try_acquire()
    assert not slots.try_acquire()
    slots.release()
    assert slots.in_use == 1 and slots.try_acquire()


def test_busy_server_returns_503():
    app = make_app(max_concurrent_requests=1)
    slots = app.app.state.slots
    assert slots.try_acquire()  # hold the only slot
    response = run(get(app, "/v1/snapshot", AUTH))
    assert response.status_code == 503 and response.json() == {"error": "busy"}
    slots.release()
    assert run(get(app, "/v1/snapshot", AUTH)).status_code == 200


async def stream_events(app, path, events_wanted):
    """Drive the SSE endpoint directly over ASGI and disconnect after N events."""

    chunks = []
    start = {}
    done = asyncio.Event()

    async def receive():
        if not start.get("sent"):
            start["sent"] = True
            return {"type": "http.request", "body": b"", "more_body": False}
        await done.wait()
        return {"type": "http.disconnect"}

    async def send(message):
        if message["type"] == "http.response.start":
            start["status"] = message["status"]
            start["headers"] = dict(message["headers"])
        elif message.get("body"):
            chunks.append(message["body"])
            if len(chunks) >= events_wanted:
                done.set()

    scope = {
        "type": "http",
        "method": "GET",
        "path": path.split("?")[0],
        "raw_path": path.split("?")[0].encode(),
        "query_string": path.split("?")[1].encode() if "?" in path else b"",
        "headers": [(b"authorization", f"Bearer {TOKEN}".encode())],
    }
    await asyncio.wait_for(app(scope, receive, send), timeout=5)
    return start, chunks


def test_watch_streams_snapshots_until_the_client_disconnects():
    app = make_app(min_watch_interval_seconds=0.01, watch_interval_seconds=0.01)
    start, chunks = run(stream_events(app, "/v1/watch?interval=0.01", 2))
    assert start["status"] == 200
    assert start["headers"][b"content-type"].startswith(b"text/event-stream")
    for chunk in chunks[:2]:
        event, data = chunk.decode().strip().split("\n")
        assert event == "event: snapshot"
        assert json.loads(data.removeprefix("data: "))["routes"][0]["route"] == "GET /a"
    assert app.app.state.slots.in_use == 0  # stream released its slot


def test_watch_interval_is_clamped_to_the_server_minimum(monkeypatch):
    sleeps = []
    original_sleep = asyncio.sleep

    async def recording_sleep(seconds):
        sleeps.append(seconds)
        await original_sleep(0)

    monkeypatch.setattr("adaptive.monitoring.http_server.asyncio.sleep", recording_sleep)
    app = make_app(min_watch_interval_seconds=0.5, watch_interval_seconds=1.0)
    run(stream_events(app, "/v1/watch?interval=0.001", 2))
    assert sleeps and set(sleeps) == {0.5}
