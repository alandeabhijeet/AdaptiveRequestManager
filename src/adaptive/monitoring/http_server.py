"""HTTP monitoring endpoints and an embedded uvicorn server.

Endpoints (all JSON except the stream):

* ``GET /healthz``: liveness, no authentication, no data.
* ``GET /v1/snapshot``: the full snapshot.
* ``GET /v1/watch?interval=<seconds>``: Server-Sent Events, one ``snapshot``
  event per interval until the client disconnects.
"""

import asyncio
import contextlib
import logging
import socket
from typing import AsyncIterator, Optional

from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse, Response, StreamingResponse
from starlette.routing import Route
from starlette.types import ASGIApp, Receive, Scope, Send

from adaptive.monitoring.auth import TokenVerifier
from adaptive.monitoring.config import MonitoringConfig
from adaptive.monitoring.encoding import snapshot_to_json_bytes
from adaptive.monitoring.snapshot import SnapshotProvider

logger = logging.getLogger("adaptive.monitoring")

PUBLIC_PATHS = frozenset({"/healthz"})
_UNAUTHORIZED_BODY = b'{"error":"unauthorized"}'
_UNAUTHORIZED_HEADERS = [
    (b"content-type", b"application/json"),
    (b"www-authenticate", b"Bearer"),
    (b"cache-control", b"no-store"),
]


class BearerAuthMiddleware:
    """Pure ASGI middleware: every path except ``PUBLIC_PATHS`` needs the token.

    Only the ``Authorization`` header is read, never the query string, so the
    token does not end up in access logs or browser history. Missing,
    malformed, and wrong tokens get the same response.
    """

    def __init__(self, app: ASGIApp, verifier: TokenVerifier) -> None:
        self.app = app
        self._verifier = verifier

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http" or scope.get("path") in PUBLIC_PATHS:
            await self.app(scope, receive, send)
            return
        authorization = None
        for name, value in scope.get("headers", ()):
            if name == b"authorization":
                authorization = value.decode("latin-1")
                break
        if self._verifier.verify_authorization(authorization):
            await self.app(scope, receive, send)
            return
        await send({"type": "http.response.start", "status": 401, "headers": _UNAUTHORIZED_HEADERS})
        await send({"type": "http.response.body", "body": _UNAUTHORIZED_BODY})


class RequestSlots:
    """Non-blocking concurrency limit: callers that can't get a slot get 503."""

    __slots__ = ("_limit", "_in_use")

    def __init__(self, limit: int) -> None:
        self._limit = limit
        self._in_use = 0

    def try_acquire(self) -> bool:
        if self._in_use >= self._limit:
            return False
        self._in_use += 1
        return True

    def release(self) -> None:
        self._in_use = max(0, self._in_use - 1)

    @property
    def in_use(self) -> int:
        return self._in_use


def _busy() -> Response:
    return JSONResponse({"error": "busy"}, status_code=503, headers={"retry-after": "1"})


def create_http_app(config: MonitoringConfig, provider: SnapshotProvider) -> ASGIApp:
    """Build the monitoring ASGI app. Starlette is already a core dependency."""

    slots = RequestSlots(config.max_concurrent_requests)

    async def healthz(request: Request) -> Response:
        return JSONResponse({"status": "ok"})

    async def snapshot(request: Request) -> Response:
        if not slots.try_acquire():
            return _busy()
        try:
            body = snapshot_to_json_bytes(provider.get())
        finally:
            slots.release()
        return Response(body, media_type="application/json", headers={"cache-control": "no-store"})

    async def watch(request: Request) -> Response:
        interval = config.clamp_watch_interval(_parse_float(request.query_params.get("interval")))
        if not slots.try_acquire():
            return _busy()

        async def events() -> AsyncIterator[bytes]:
            try:
                while True:
                    payload = snapshot_to_json_bytes(provider.get())
                    yield b"event: snapshot\ndata: " + payload + b"\n\n"
                    await asyncio.sleep(interval)
            finally:
                slots.release()

        return StreamingResponse(
            events(),
            media_type="text/event-stream",
            headers={"cache-control": "no-store", "x-accel-buffering": "no"},
        )

    app = Starlette(
        routes=[
            Route("/healthz", healthz, methods=["GET"]),
            Route("/v1/snapshot", snapshot, methods=["GET"]),
            Route("/v1/watch", watch, methods=["GET"]),
        ]
    )
    app.state.slots = slots
    return BearerAuthMiddleware(app, config.verifier)


def _parse_float(value: Optional[str]) -> Optional[float]:
    if value is None:
        return None
    try:
        return float(value)
    except ValueError:
        return None


def bind_listening_socket(host: str, port: int) -> socket.socket:
    """Bind the listening socket ourselves so bind errors raise ``OSError``.

    uvicorn calls ``sys.exit(1)`` when it fails to bind, which would stop the
    host application; binding here turns that into a normal exception.
    ``create_server`` sets SO_REUSEADDR only on POSIX, so on Windows another
    process cannot share the port.
    """

    family = socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)[0][0]
    sock = socket.create_server((host, port), family=family)
    sock.setblocking(False)
    return sock


class EmbeddedHttpServer:
    """Runs the monitoring app on the current event loop with uvicorn.

    Signal handling is disabled: the host application owns Ctrl-C and
    shutdown, and the monitor stops with the host's lifespan.
    """

    def __init__(self, app: ASGIApp, host: str, port: int) -> None:
        import uvicorn

        class _Server(uvicorn.Server):
            def install_signal_handlers(self) -> None:  # uvicorn < 0.29
                pass

            def capture_signals(self) -> contextlib.AbstractContextManager:  # uvicorn >= 0.29
                return contextlib.nullcontext()

        self._server = _Server(
            uvicorn.Config(app, host=host, port=port, lifespan="off", log_level="warning", access_log=False)
        )
        self._host = host
        self._port = port
        self._task: Optional[asyncio.Task] = None
        self.bound_port: Optional[int] = None

    async def start(self) -> None:
        sock = bind_listening_socket(self._host, self._port)
        self.bound_port = sock.getsockname()[1]
        self._task = asyncio.create_task(self._server.serve(sockets=[sock]), name="adaptive-monitoring-http")
        while not self._server.started:
            if self._task.done():
                error = self._task.exception()
                sock.close()
                self._task = None
                self.bound_port = None
                raise error if error else OSError("monitoring HTTP server failed to start")
            await asyncio.sleep(0.005)
        logger.info("monitoring HTTP listening on %s:%s", self._host, self.bound_port)

    async def stop(self, timeout: float = 5.0) -> None:
        if self._task is None:
            return
        self._server.should_exit = True
        try:
            await asyncio.wait_for(asyncio.shield(self._task), timeout)
        except asyncio.TimeoutError:
            self._server.force_exit = True
            await self._task
        finally:
            self._task = None
            self.bound_port = None
