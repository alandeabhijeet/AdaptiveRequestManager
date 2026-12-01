import threading
from contextvars import ContextVar, Token
from dataclasses import dataclass, field
from typing import Dict, Optional

from adaptive.instrumentation.types import ResourceType, ResourceUsage


@dataclass
class RequestContext:
    """Request-local state: degradation mode and bounded resource totals.

    ``degraded`` is decided once at admission and never changes during the
    request. Instrumented calls may run in worker threads that share this
    context, so updates and reads are serialized by a short per-request lock.
    """

    degraded: bool = False
    _optional_ms: float = field(default=0.0, init=False, repr=False)
    _usage: Dict[ResourceType, ResourceUsage] = field(default_factory=dict, init=False, repr=False)
    _lock: threading.Lock = field(default_factory=threading.Lock, init=False, repr=False)

    def record_optional(self, duration_ms: float) -> None:
        """Add the time spent in one executed @adaptive.optional call."""

        with self._lock:
            self._optional_ms += duration_ms

    def optional_ms(self) -> float:
        """Total time spent in optional work during this request."""

        with self._lock:
            return self._optional_ms

    def record_resource(self, resource_type: ResourceType, success: bool) -> None:
        """Add one instrumented call to this request's totals."""

        with self._lock:
            usage = self._usage.get(resource_type)
            if usage is None:
                usage = self._usage[resource_type] = ResourceUsage()
            usage.record(success)

    def resource_usage(self) -> Dict[ResourceType, ResourceUsage]:
        """Return a detached copy of the totals for final aggregation."""

        with self._lock:
            return {resource: usage.copy() for resource, usage in self._usage.items()}


_request_context_var: ContextVar[Optional[RequestContext]] = ContextVar(
    "adaptive_request_context",
    default=None,
)


def get_current_request_context() -> Optional[RequestContext]:
    return _request_context_var.get()


def is_degraded() -> bool:
    """True when the current request was admitted in DEGRADED mode.

    False outside an adaptive request, so code behaves normally in tests,
    background jobs, and scripts.
    """

    context = _request_context_var.get()
    return context is not None and context.degraded


def set_current_request_context(ctx: Optional[RequestContext]) -> Token[Optional[RequestContext]]:
    return _request_context_var.set(ctx)


def reset_current_request_context(token: Token[Optional[RequestContext]]) -> None:
    _request_context_var.reset(token)
