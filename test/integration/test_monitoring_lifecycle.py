"""Real servers on real ports, running on the test's event loop."""

import asyncio
import signal
import socket
import subprocess
import sys
from contextlib import asynccontextmanager

import httpx
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from adaptive import Adaptive
from adaptive.admission.outcomes import CircuitOutcome
from adaptive.monitoring import Monitoring, MonitoringConfig

pytestmark = pytest.mark.integration

TOKEN = "lifecycle-monitoring-token-0123456789abcdef"
AUTH = {"Authorization": f"Bearer {TOKEN}"}


def http_only(**settings):
    return MonitoringConfig(TOKEN, http_port=0, grpc_port=None, **settings)


def port_is_free(port):
    with socket.socket() as probe:
        try:
            probe.bind(("127.0.0.1", port))
        except OSError:
            return False
        return True


def test_http_server_serves_with_token_and_releases_its_port():
    async def scenario():
        adaptive = Adaptive()
        adaptive.state.get_or_create_route_tracker("GET /a").record_completion(5.0, CircuitOutcome.SUCCESS)
        monitoring = Monitoring(adaptive, http_only())
        sigint_before = signal.getsignal(signal.SIGINT)
        await monitoring.start()
        port = monitoring.http_port
        assert monitoring.running and port and monitoring.grpc_port is None
        async with httpx.AsyncClient(base_url=f"http://127.0.0.1:{port}") as client:
            ok = await client.get("/v1/snapshot", headers=AUTH)
            denied = await client.get("/v1/snapshot")
            health = await client.get("/healthz")
        sigint_while_running = signal.getsignal(signal.SIGINT)
        await monitoring.start()  # idempotent
        await monitoring.stop()
        await monitoring.stop()  # idempotent
        return ok, denied, health, port, (sigint_before, sigint_while_running, signal.getsignal(signal.SIGINT))

    ok, denied, health, port, sigint = asyncio.run(scenario())
    assert ok.status_code == 200 and ok.json()["routes"][0]["route"] == "GET /a"
    assert denied.status_code == 401
    assert health.json() == {"status": "ok"}
    assert sigint[0] == sigint[1] == sigint[2]  # the embedded server never touches the host's signals
    assert port_is_free(port)


def test_port_in_use_fails_fast_and_leaves_nothing_running():
    async def scenario():
        with socket.create_server(("127.0.0.1", 0)) as taken:
            port = taken.getsockname()[1]
            monitoring = Monitoring(Adaptive(), MonitoringConfig(TOKEN, http_port=port, grpc_port=None))
            with pytest.raises(OSError):
                await monitoring.start()
            return monitoring

    monitoring = asyncio.run(scenario())
    assert not monitoring.running and monitoring.http_port is None


def test_attach_runs_monitoring_inside_the_app_lifespan_alongside_the_core():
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

    adaptive = Adaptive()
    monitoring = Monitoring(adaptive, http_only())
    monitoring.attach(app)  # before instrument: order must not matter
    adaptive.instrument(app)

    with TestClient(app) as client:
        assert client.get("/ping").json() == {"ok": True}
        port = monitoring.http_port
        assert monitoring.running and events == ["user-start"]
        snapshot = httpx.get(f"http://127.0.0.1:{port}/v1/snapshot", headers=AUTH).json()
        assert [route["route"] for route in snapshot["routes"]] == ["GET /ping"]
        assert client.get("/v1/snapshot").status_code == 404  # never mounted on the app's port
    assert not monitoring.running and events == ["user-start", "user-stop"]
    assert port_is_free(port)


def test_live_stream_over_a_real_socket():
    async def scenario():
        monitoring = Monitoring(Adaptive(), http_only(min_watch_interval_seconds=0.05))
        await monitoring.start()
        events = []
        try:
            url = f"http://127.0.0.1:{monitoring.http_port}/v1/watch?interval=0.05"
            async with httpx.AsyncClient() as client:
                async with client.stream("GET", url, headers=AUTH) as response:
                    async for line in response.aiter_lines():
                        if line.startswith("data: "):
                            events.append(line)
                        if len(events) == 3:
                            break
        finally:
            await monitoring.stop()
        return events

    assert len(asyncio.run(scenario())) == 3


def test_http_only_monitoring_runs_without_grpc_installed():
    code = (
        "import asyncio, builtins, sys\n"
        "real_import = builtins.__import__\n"
        "def blocked(name, *args, **kwargs):\n"
        "    if name == 'grpc' or name.startswith('grpc.') or name.startswith('google.protobuf'):\n"
        "        raise ImportError('blocked for test')\n"
        "    return real_import(name, *args, **kwargs)\n"
        "builtins.__import__ = blocked\n"
        "from adaptive import Adaptive\n"
        "from adaptive.monitoring import Monitoring, MonitoringConfig\n"
        "async def main():\n"
        f"    m = Monitoring(Adaptive(), MonitoringConfig('{TOKEN}', http_port=0, grpc_port=None))\n"
        "    await m.start(); assert m.http_port; await m.stop()\n"
        f"    g = Monitoring(Adaptive(), MonitoringConfig('{TOKEN}', http_port=None, grpc_port=0))\n"
        "    try:\n"
        "        await g.start()\n"
        "    except ImportError as error:\n"
        "        print('IMPORT-ERROR:', error)\n"
        "asyncio.run(main())\n"
    )
    result = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, timeout=60)
    assert result.returncode == 0, result.stderr
    assert "pip install 'adaptive[monitoring]'" in result.stdout
