from contextlib import asynccontextmanager
from typing import Any, AsyncGenerator, Callable, Optional, Union

from fastapi import FastAPI

from adaptive.admission.engine import AdmissionEngine
from adaptive.configuration.admission import AdmissionConfig
from adaptive.configuration.models import AdaptiveConfig
from adaptive.instrumentation.decorator import track as _track
from adaptive.instrumentation.optional import optional as _optional
from adaptive.instrumentation.types import ResourceType
from adaptive.middleware.adaptive import AdaptiveMiddleware
from adaptive.runtime.context import is_degraded
from adaptive.runtime.state import ApplicationState
from adaptive.system.sampler import BackgroundSampler


class Adaptive:
    """Deadline-aware admission and graceful degradation for a FastAPI app.

    Example:
        adaptive = Adaptive()
        adaptive.instrument(app)

        @adaptive.optional(fallback_factory=list)
        async def recommendations(user_id): ...
    """

    def __init__(
        self,
        config: Optional[AdaptiveConfig] = None,
        admission_config: Optional[AdmissionConfig] = None,
    ) -> None:
        self.config = config or AdaptiveConfig()
        self.admission_config = admission_config or AdmissionConfig()
        self.state = ApplicationState(self.config)
        self.admission_engine = AdmissionEngine(self.state, self.admission_config)
        self.sampler = BackgroundSampler(self.state, self.config)

    @staticmethod
    def track(resource: Union[ResourceType, str]) -> Callable:
        """Count calls and errors of a function as ``cpu``, ``database``, or ``external`` work."""

        return _track(resource)

    @staticmethod
    def optional(
        fallback: Any = None,
        *,
        fallback_factory: Optional[Callable[[], Any]] = None,
    ) -> Callable:
        """Mark a function as optional work, skipped when a request is degraded."""

        return _optional(fallback, fallback_factory=fallback_factory)

    @staticmethod
    def is_degraded() -> bool:
        """True when the current request runs in DEGRADED mode (skip optional work)."""

        return is_degraded()

    def instrument(self, app: FastAPI) -> None:
        """Install the middleware and start the background sampler with the app."""

        app.add_middleware(
            AdaptiveMiddleware,
            state=self.state,
            fastapi_app=app,
            admission_engine=self.admission_engine,
        )
        self._setup_lifespan(app)

    def _setup_lifespan(self, app: FastAPI) -> None:
        original_lifespan = app.router.lifespan_context

        @asynccontextmanager
        async def combined_lifespan(application: FastAPI) -> AsyncGenerator[None, None]:
            await self.sampler.start()
            try:
                async with original_lifespan(application):
                    yield
            finally:
                await self.sampler.stop()

        app.router.lifespan_context = combined_lifespan
