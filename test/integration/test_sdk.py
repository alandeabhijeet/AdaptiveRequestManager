import asyncio
from contextlib import asynccontextmanager

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from adaptive import Adaptive, AdaptiveConfig
from adaptive.middleware.adaptive import AdaptiveMiddleware
from adaptive.runtime.state import ApplicationState
from adaptive.system.sampler import BackgroundSampler

pytestmark = pytest.mark.integration


def test_instrument_adds_only_the_middleware_and_preserves_user_lifespan():
    events = []

    @asynccontextmanager
    async def lifespan(app):
        events.append("user-start")
        yield
        events.append("user-stop")

    app = FastAPI(lifespan=lifespan)

    @app.get("/ping")
    async def ping():
        return {"ok": True}

    routes_before = {getattr(route, "path", None) for route in app.routes}
    adaptive = Adaptive(AdaptiveConfig(sampling_interval_seconds=0.01))
    original_start, original_stop = adaptive.sampler.start, adaptive.sampler.stop

    async def start():
        events.append("sampler-start")
        await original_start()

    async def stop():
        events.append("sampler-stop")
        await original_stop()

    adaptive.sampler.start, adaptive.sampler.stop = start, stop
    adaptive.instrument(app)

    assert any(m.cls is AdaptiveMiddleware for m in app.user_middleware)
    assert {getattr(route, "path", None) for route in app.routes} == routes_before  # no endpoints added
    with TestClient(app) as client:
        assert client.get("/ping").json() == {"ok": True}
        assert client.get("/monitor").status_code == 404
    assert events == ["sampler-start", "user-start", "user-stop", "sampler-stop"]
    assert adaptive.state.get_route_tracker_if_exists("GET /ping") is not None


def test_sampler_start_stop_are_idempotent_and_publish_load():
    async def scenario():
        state = ApplicationState()
        sampler = BackgroundSampler(state, AdaptiveConfig(sampling_interval_seconds=0.01))
        await sampler.start()
        first = sampler._task
        await sampler.start()
        assert sampler._task is first and first.get_name() == "adaptive-sampler"
        await asyncio.sleep(0.05)
        system = state.get_system_snapshot()
        assert 0.0 <= system.cpu_percent <= 100.0
        assert 0.0 <= system.thread_pool_usage <= 1.0
        await sampler.stop()
        await sampler.stop()
        assert not sampler._running and first.done()

    asyncio.run(scenario())
