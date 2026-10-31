from pydantic import BaseModel, Field

class MetricsSnapshot(BaseModel):
    """
    Representation of system metrics at a given point in time
    """
    cpu_percent: float = Field(..., description="CPU usage percentage") # required
    memory_rss_mb: float = Field(..., description="Memory usage in MB") 
    threads_count: int = Field(..., description="Active OS threads owned by this process")
    open_file_descriptors: int = Field(..., description="Open file descriptors (Linux/Unix)")
    in_flight_requests: int = Field(..., description="Requests currently being executed")
    total_requests_served: int = Field(..., description="Total requests completed since server start")
    event_loop_lag_ms: float = Field(..., description="Delay experienced by async tasks in the event loop (milliseconds)")
    timestamp: float = Field(..., description="Epoch timestamp of this sample")
