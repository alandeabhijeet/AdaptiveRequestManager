import threading
from typing import Dict, Optional, Tuple

from adaptive.configuration.models import AdaptiveConfig
from adaptive.metrics.tracker import RouteTracker
from adaptive.system.models import EMPTY_SYSTEM_SNAPSHOT, SystemMetricsSnapshot


class ApplicationState:
    """Process-wide route trackers and the latest system sample.

    Request-path reads are lock-free: dictionary lookups and reference reads
    are atomic, and the system sample is immutable. The lock is taken only to
    create a tracker for a route seen for the first time.
    """

    def __init__(self, config: Optional[AdaptiveConfig] = None) -> None:
        self.config = config or AdaptiveConfig()
        self._lock = threading.Lock()
        self._route_trackers: Dict[str, RouteTracker] = {}
        self._system_snapshot = EMPTY_SYSTEM_SNAPSHOT

    def get_or_create_route_tracker(self, route_key: str) -> RouteTracker:
        """Return the route tracker; the lock is taken only on first creation."""

        tracker = self._route_trackers.get(route_key)
        if tracker is not None:
            return tracker
        with self._lock:
            tracker = self._route_trackers.get(route_key)
            if tracker is None:
                tracker = self._route_trackers[route_key] = RouteTracker(
                    latency_bounds_ms=self.config.latency_histogram_bounds_ms,
                    stable_decay_seconds=self.config.stable_decay_seconds,
                    fast_decay_seconds=self.config.fast_decay_seconds,
                )
            return tracker

    def route_trackers(self) -> Tuple[Tuple[str, RouteTracker], ...]:
        """Return a point-in-time copy of all route trackers, for monitoring.

        Not called on the request path.
        """

        with self._lock:
            return tuple(self._route_trackers.items())

    def get_route_tracker_if_exists(self, route_key: str) -> Optional[RouteTracker]:
        return self._route_trackers.get(route_key)

    def update_system_snapshot(self, snapshot: SystemMetricsSnapshot) -> None:
        """Publish a new immutable system sample (called by the background sampler)."""

        self._system_snapshot = snapshot

    def get_system_snapshot(self) -> SystemMetricsSnapshot:
        """Return the latest immutable system sample."""

        return self._system_snapshot
