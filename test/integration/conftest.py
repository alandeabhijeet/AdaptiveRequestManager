import importlib
import socket
import sys
import threading
import time
from pathlib import Path
from dataclasses import dataclass

import pytest
import uvicorn

def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@dataclass
class LiveServer:
    def __init__(self, base_url: str, app) -> None:
        self.base_url = base_url
        self.app = app

    @staticmethod
    def _scope_for(app, method: str, path: str) -> dict:
        # Starlette route.matches() expects the ASGI router key used internally.
        # Build the scope from a real HTTP request shape rather than a partial mock.
        return {
            "type": "http",
            "http_version": "1.1",
            "method": method,
            "scheme": "http",
            "path": path,
            "raw_path": path.encode("ascii"),
            "root_path": "",
            "query_string": b"",
            "headers": [],
            "client": ("127.0.0.1", 1),
            "server": ("127.0.0.1", 80),
            "app": app,
            "router": app.router,
        }

    def assert_route_resolution(self) -> None:
        """Fail early if the installed Starlette version cannot resolve app routes."""
        from adaptive.middleware.routes import RouteResolver

        actual = RouteResolver(self.app).resolve(self._scope_for(self.app, "GET", "/users/1"))
        if actual == "GET [UNMATCHED]":
            raise RuntimeError(
                "Adaptive route normalization is incompatible with the installed "
                "FastAPI/Starlette versions. The test app is valid, but the library's "
                "pre-dispatch route matcher returned UNMATCHED."
            )

    # The server runs in this process, so tests read the library's state directly.

    @property
    def adaptive(self):
        return self.app.state.adaptive

    def route_keys(self) -> set:
        return set(self.adaptive.state._route_trackers)

    def route(self, route_key: str):
        """(RouteControlSnapshot, CircuitEvidence) for a tracked route."""
        tracker = self.adaptive.state.get_route_tracker_if_exists(route_key)
        assert tracker is not None, f"route {route_key!r} was never tracked"
        return tracker.control_view()

    def circuit_state(self, route_key: str) -> str:
        return self.adaptive.admission_engine.get_or_create_circuit(route_key).state.value

    def system(self):
        return self.adaptive.state.get_system_snapshot()


@pytest.fixture()
def server():
    """Start a fresh real FastAPI app on a free local port."""
    integration_root = Path(__file__).resolve().parent
    if str(integration_root) not in sys.path:
        sys.path.insert(0, str(integration_root))

    for module_name in ("app.main", "app.services"):
        sys.modules.pop(module_name, None)

    main = importlib.import_module("app.main")

    port = _free_port()
    config = uvicorn.Config(
        main.app,
        host="127.0.0.1",
        port=port,
        log_level="error",
        limit_concurrency=1000,
    )
    uv = uvicorn.Server(config)
    thread = threading.Thread(target=uv.run, daemon=True)
    thread.start()

    deadline = time.time() + 10
    while not uv.started:
        if time.time() > deadline:
            raise RuntimeError("uvicorn did not start")
        time.sleep(0.05)

    live = LiveServer(base_url=f"http://127.0.0.1:{port}", app=main.app)
    live.assert_route_resolution()
    try:
        yield live
    finally:
        uv.should_exit = True
        thread.join(timeout=5)
