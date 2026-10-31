import time
from adaptive.monitoring.models import MetricsSnapshot

class ApplicationState:
    """
    /monitor - O(1) endpoint to get the current state of the application
    """

    def __init__(self) -> None:
        self.in_flight_requests: int = 0
        self.total_requests_served: int = 0
        self._latest_snapshot: MetricsSnapshot = MetricsSnapshot(
            cpu_percent=0.0,
            memory_rss_mb=0.0,
            threads_count=0,
            open_file_descriptors=0,
            in_flight_requests=0,
            total_requests_served=0,
            event_loop_lag_ms=0.0,
            timestamp=time.time()
        )

        def update_snapshot(self, snapshot: MetricsSnapshot) -> None:
            """
            Update the latest snapshot of system metrics.
            """
            self._latest_snapshot = snapshot

        def get_snapshot(self) -> MetricsSnapshot:
            """
            Retrieve the latest snapshot of system metrics.
            """
            return self._latest_snapshot

        def increment_in_flight(self) -> None:
            self.in_flight_requests += 1

        def decrement_in_flight(self) -> None:
            self.in_flight_requests = max(0, self.in_flight_requests - 1)
            self.total_requests_served += 1