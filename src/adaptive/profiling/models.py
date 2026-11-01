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
