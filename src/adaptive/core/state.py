import threading
import time
from typing import Dict , Optional , TYPE_CHECKING
from adaptive.monitoring.models import MetricsSnapshot
from adaptive.monitoring.route_metrics import RouteTracker, RouteSnapshot

if TYPE_CHECKING:
    from adaptive.admission.engine import AdmissionEngine

class ApplicationState:
    """
    Maintains the state of the application
    """

    def __init__(self, window_size: int = 1000) -> None:
        self.window_size = window_size
        self._lock = threading.Lock()
        self.in_flight_requests: int = 0
        self._route_trackers: Dict[str, RouteTracker] = {}

        # background sampler 
        self._base_system_snapshot: MetricsSnapshot = MetricsSnapshot(
            cpu_percent=0.0,
            memory_rss_mb=0.0,
            threads_count=0,
            open_file_descriptors=0,
            event_loop_lag_ms=0.0,
            in_flight_requests=0,
            timestamp=time.time(),
            routes={}
        )

    def get_or_create_route_tracker(self, route_key: str) -> RouteTracker:
        with self._lock:
            if route_key not in self._route_trackers:
                self._route_trackers[route_key] = RouteTracker(window_size=self.window_size)
            return self._route_trackers[route_key]

    def get_route_tracker_if_exists(self, route_key: str) -> Optional[RouteTracker]:
        with self._lock:
            return self._route_trackers.get(route_key)
        
    def build_route_snapshots(self) -> Dict[str, RouteSnapshot]:
        with self._lock:
            trackers = list(self._route_trackers.items())
        return {key: tracker.to_snapshot() for key, tracker in trackers}

    def update_base_system_snapshot(self, snapshot: MetricsSnapshot) -> None:
        """
        Update the latest snapshot of system metrics.
        """
        self._base_system_snapshot  = snapshot

    def get_snapshot(self, admission_engine: Optional["AdmissionEngine"] = None) -> MetricsSnapshot:
        """
        Returns latest background CPU/memory combined with real-time in-memory route metrics.
        Zero lag. Zero empty-route races.
        """
        with self._lock:
            trackers = list(self._route_trackers.items())
            current_in_flight = self.in_flight_requests

        # Real-time route snapshots
        live_routes: Dict[str, RouteSnapshot] = {}
        for route_key, tracker in trackers:
            snap = tracker.to_snapshot()
            if admission_engine:
                admission_stats = admission_engine.get_admission_snapshot(route_key)
                snap.admission = admission_stats.model_dump()
            live_routes[route_key] = snap

        # Combine background OS metrics with real-time route metrics
        return MetricsSnapshot(
            cpu_percent=self._base_system_snapshot.cpu_percent,
            memory_rss_mb=self._base_system_snapshot.memory_rss_mb,
            threads_count=self._base_system_snapshot.threads_count,
            open_file_descriptors=self._base_system_snapshot.open_file_descriptors,
            event_loop_lag_ms=self._base_system_snapshot.event_loop_lag_ms,
            in_flight_requests=current_in_flight,
            timestamp=time.time(),
            routes=live_routes
        )

    def increment_in_flight(self) -> None:
        with self._lock:
            self.in_flight_requests += 1

    def decrement_in_flight(self) -> None:
        with self._lock:
            self.in_flight_requests = max(0, self.in_flight_requests - 1)