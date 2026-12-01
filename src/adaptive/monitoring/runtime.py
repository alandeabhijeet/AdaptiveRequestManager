"""Lifecycle of the optional monitoring servers."""

import asyncio
import logging
from contextlib import asynccontextmanager
from typing import AsyncGenerator, List, Optional, Protocol

from fastapi import FastAPI

from adaptive.monitoring.config import MonitoringConfig
from adaptive.monitoring.http_server import EmbeddedHttpServer, create_http_app
from adaptive.monitoring.snapshot import SnapshotProvider
from adaptive.sdk import Adaptive

logger = logging.getLogger("adaptive.monitoring")

_LOOPBACK = frozenset({"127.0.0.1", "::1", "localhost"})


class _Server(Protocol):
    bound_port: Optional[int]

    async def start(self) -> None: ...

    async def stop(self) -> None: ...


class Monitoring:
    """Serves a read-only snapshot of an ``Adaptive`` instance.

    Independent of the core: the core never imports this module, and nothing
    here runs on the request path. Servers run on the application's event loop
    and are started and stopped with its lifespan (``attach``), or manually
    (``start`` / ``stop``).

    Example:
        adaptive = Adaptive()
        adaptive.instrument(app)
        Monitoring(adaptive, MonitoringConfig.from_env()).attach(app)
    """

    def __init__(self, adaptive: Adaptive, config: MonitoringConfig) -> None:
        self.adaptive = adaptive
        self.config = config
        self.provider = SnapshotProvider(adaptive, config.snapshot_cache_seconds)
        self._http: Optional[EmbeddedHttpServer] = None
        self._grpc: Optional[_Server] = None
        self._lock = asyncio.Lock()
        self._running = False

    @property
    def running(self) -> bool:
        return self._running

    @property
    def http_port(self) -> Optional[int]:
        """Bound HTTP port while running, else None."""

        return self._http.bound_port if self._http else None

    @property
    def grpc_port(self) -> Optional[int]:
        """Bound gRPC port while running, else None."""

        return self._grpc.bound_port if self._grpc else None

    async def start(self) -> None:
        """Start the enabled servers. Idempotent; on any failure nothing stays running."""

        async with self._lock:
            if self._running:
                return
            started: List[_Server] = []
            try:
                if self.config.http_port is not None:
                    http = EmbeddedHttpServer(
                        create_http_app(self.config, self.provider), self.config.host, self.config.http_port
                    )
                    await http.start()
                    started.append(http)
                    self._http = http
                if self.config.grpc_port is not None:
                    from adaptive.monitoring.grpc_server import EmbeddedGrpcServer

                    grpc_server = EmbeddedGrpcServer(self.config, self.provider)
                    await grpc_server.start()
                    started.append(grpc_server)
                    self._grpc = grpc_server
            except BaseException:
                for server in reversed(started):
                    await server.stop()
                self._http = self._grpc = None
                raise
            self._running = True
            if self.config.host not in _LOOPBACK:
                logger.warning(
                    "monitoring is bound to %s without TLS; the API token travels in plain text",
                    self.config.host,
                )

    async def stop(self) -> None:
        """Stop all servers. Idempotent."""

        async with self._lock:
            if not self._running:
                return
            try:
                for server in (self._grpc, self._http):
                    if server is not None:
                        await server.stop()
            finally:
                self._http = self._grpc = None
                self._running = False

    def attach(self, app: FastAPI) -> "Monitoring":
        """Start after the app's startup and stop before its shutdown.

        Works in either order relative to ``adaptive.instrument(app)``.
        """

        original_lifespan = app.router.lifespan_context

        @asynccontextmanager
        async def lifespan_with_monitoring(application: FastAPI) -> AsyncGenerator[None, None]:
            async with original_lifespan(application) as state:
                await self.start()
                try:
                    yield state
                finally:
                    await self.stop()

        app.router.lifespan_context = lifespan_with_monitoring
        return self
