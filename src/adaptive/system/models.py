from dataclasses import dataclass
from typing import Optional


@dataclass(slots=True, frozen=True)
class SystemMetricsSnapshot:
    """Process load published by the background sampler and read by admission."""

    # Share of time the event-loop thread was busy, 0-100.
    cpu_percent: float
    # Busy share of the default worker thread pool, 0.0-1.0.
    thread_pool_usage: float
    # Open file descriptors as a percentage of the soft limit; None where unsupported.
    fd_usage_percent: Optional[float]


EMPTY_SYSTEM_SNAPSHOT = SystemMetricsSnapshot(
    cpu_percent=0.0,
    thread_pool_usage=0.0,
    fd_usage_percent=None,
)
