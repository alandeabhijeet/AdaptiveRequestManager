from contextlib import asynccontextmanager
from typing import AsyncGenerator,Optional
from fastapi import FastAPI

from adaptive.config import AdaptiveConfig
from adaptive.core.state import ApplicationState
from adaptive.monitoring.sampler import BackgroundSampler
from adaptive.middleware.request_tracker import RequestTrackingMiddleware
from adaptive.api.monitor import create_monitor_router

class Adaptive:
    """
    Adaptive is a high-performance, non-blocking, and asynchronous request management system for FastAPI applications.
    It provides real-time monitoring of system and process metrics, allowing developers to track the performance of their applications.
    """

    def __init__(self, config: Optional[AdaptiveConfig] = None) -> None:
        self.config = config or AdaptiveConfig()
        self.state = ApplicationState(self.config)
        self.sampler = BackgroundSampler(self.state, self.config)

    def instrument(self, app: FastAPI) -> None:
        """
        Instruments a FastAPI application by:
        1. Registering the pure ASGI request tracking middleware.
        2. Hooking into the application Lifespan context to manage the background sampler.
        3. Exposing the /monitor route.
        """
        # 1. Mount ASGI Middleware
        app.add_middleware(RequestTrackingMiddleware, state=self.state)

        # 2. Mount /monitor Router
        app.include_router(create_monitor_router(self.state))

        # 3. Chain Lifespan
        self._setup_lifespan(app)

    def _setup_lifespan(self, app: FastAPI) -> None:
        """
        Preserves existing user-defined lifespans while attaching our background sampler.
        """
        original_lifespan = app.router.lifespan_context

        #wrapper around the application's lifetime.
        @asynccontextmanager
        async def combined_lifespan(application: FastAPI) -> AsyncGenerator[None, None]:
            await self.sampler.start()
            
            try:
                if original_lifespan is not None:
                    async with original_lifespan(application):
                        yield
                else:
                    yield
            finally:
                # Shutdown
                await self.sampler.stop()

        app.router.lifespan_context = combined_lifespan