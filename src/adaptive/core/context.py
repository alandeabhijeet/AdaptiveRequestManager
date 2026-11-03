import time
from contextvars import ContextVar
from dataclasses import dataclass, field
from typing import List, Optional
from adaptive.profiling.enums import ResourceType
from adaptive.profiling.models import ResourceExecutionRecord


@dataclass
class RequestContext:
    """
    Holds ephemeral execution data for a single in-flight HTTP request.
    Created when the request enters the middleware, discarded after completion.
    """
    route_key: str#Normalised route key
    start_perf: float = field(default_factory=time.perf_counter)
    executions: List[ResourceExecutionRecord] = field(default_factory=list)#Through decorators

    #indivisual Not combined
    def record_execution(
        self,
        resource_type: ResourceType,
        operation_name: str,
        duration_ms: float,
        success: bool
    ) -> None:
        self.executions.append(
            ResourceExecutionRecord(
                resource_type=resource_type,
                operation_name=operation_name,
                duration_ms=duration_ms,
                success=success,
                monotonic_ts=time.monotonic()
            )
        )


# Global context variable isolated per asyncio Task
_request_context_var: ContextVar[Optional[RequestContext]] = ContextVar(
    "adaptive_request_context", default=None
)


def get_current_request_context() -> Optional[RequestContext]:
    return _request_context_var.get()


def set_current_request_context(ctx: Optional[RequestContext]):
    return _request_context_var.set(ctx)