from contextlib import asynccontextmanager
from typing import AsyncGenerator,Optional,Callable ,Optional, Union
from fastapi import FastAPI
from adaptive.config import AdaptiveConfig
from adaptive.core.state import ApplicationState
from adaptive.monitoring.sampler import BackgroundSampler
from adaptive.middleware.request_tracker import AdaptiveMiddleware
from adaptive.api.monitor import create_monitor_router
from adaptive.profiling.enums import ResourceType
from adaptive.profiling.decorator import track as _track
from adaptive.admission.config import AdmissionConfig
from adaptive.admission.engine import AdmissionEngine

class Adaptive:
    """
    Adaptive is a high-performance, non-blocking, and asynchronous request management system for FastAPI applications.
    It provides real-time monitoring of system and process metrics, allowing developers to track the performance of their applications.
    """

    def __init__(self, config: Optional[AdaptiveConfig] = None , admission_config: Optional[AdmissionConfig] = None) -> None:
        self.config = config or AdaptiveConfig()
        self.admission_config = admission_config or AdmissionConfig()
        self.state = ApplicationState()
        self.admission_engine = AdmissionEngine(self.state, self.admission_config)
        self.sampler = BackgroundSampler(self.state, self.config)

    @staticmethod
    def track(resource: Union[ResourceType, str], name: Optional[str] = None) -> Callable:
        """
        Instruments a function for resource tracking.
        Usage:
            @adaptive.track("database")
            async def get_user(): ...
        """
        return _track(resource, name=name)

    def instrument(self, app: FastAPI) -> None:
        """
        Instruments a FastAPI application by:
        1. Registering the pure ASGI request tracking middleware.
        2. Hooking into the application Lifespan context to manage the background sampler.
        3. Exposing the /monitor route.
        """
        # 1. Mount ASGI Middleware
        app.add_middleware(AdaptiveMiddleware, state=self.state,fastapi_app=app , admission_engine=self.admission_engine)

        # 2. Mount /monitor Router
        app.include_router(create_monitor_router(self.state, self.admission_engine))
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