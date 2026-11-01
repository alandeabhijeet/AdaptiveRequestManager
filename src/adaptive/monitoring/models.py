from pydantic import BaseModel, Field
from typing import Dict
from adaptive.monitoring.route_metrics import RouteSnapshot

class MetricsSnapshot(BaseModel):
    """
    Representation of system metrics at a given point in time
    """
    cpu_percent: float = Field(..., description="CPU usage percentage") # required
    memory_rss_mb: float = Field(..., description="Memory usage in MB") 
    threads_count: int = Field(..., description="Active OS threads owned by this process")
    open_file_descriptors: int = Field(..., description="Open file descriptors (Linux/Unix)")
    event_loop_lag_ms: float = Field(..., description="Delay experienced by async tasks in the event loop (milliseconds)")

    # Global Real-Time Concurrency
    in_flight_requests: int = Field(..., description="System-wide requests executing right now")
    timestamp: float = Field(..., description="Epoch timestamp of snapshot generation")

    # Route-Level Window Breakdowns
    routes: Dict[str, RouteSnapshot] = Field(
        default_factory=dict,
        description="Active performance metrics by normalized route pattern"
    )
