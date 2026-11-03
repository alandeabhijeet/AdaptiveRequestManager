from dataclasses import dataclass
from pydantic import BaseModel, Field
from adaptive.profiling.enums import ResourceType


@dataclass(slots=True, frozen=True)
class ResourceExecutionRecord:
    """
    Lightweight, immutable record of an individual function execution.
    C-level slots minimize memory footprint when attached to requests.
    """
    resource_type: ResourceType
    operation_name: str
    duration_ms: float
    success: bool
    monotonic_ts: float


class ResourceProfileSnapshot(BaseModel):
    """
    Statistical profile of a resource derived strictly from the active request window.
    """
    total_calls: int = Field(..., description="Total executions of this resource in the request window")
    avg_calls_per_request: float = Field(..., description="Average calls made per single HTTP request")
    avg_duration_ms: float = Field(..., description="Average latency per call (ms)")
    p95_duration_ms: float = Field(..., description="95th percentile latency per call (ms)")
    avg_total_time_per_request_ms: float = Field(..., description="Average total time consumed by this resource per HTTP request (ms)")
    error_count: int = Field(..., description="Failed operations (exceptions raised) in the request window")