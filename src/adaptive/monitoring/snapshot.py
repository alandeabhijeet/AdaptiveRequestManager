"""Immutable, transport-neutral snapshot of everything the library knows.

Built off the request path by reading the core's public read-only views. The
HTTP and gRPC encoders both start from this one model, so the two protocols
always expose identical content.
"""

import functools
import os
import time
from dataclasses import dataclass
from importlib import metadata
from typing import Callable, Dict, Optional, Tuple

from adaptive.admission.models import CircuitDescription
from adaptive.sdk import Adaptive

SNAPSHOT_SCHEMA_VERSION = 1


@functools.lru_cache(maxsize=1)
def _library_version() -> str:
    """Read once: package metadata lookup costs milliseconds."""

    try:
        return metadata.version("adaptive")
    except metadata.PackageNotFoundError:
        return "unknown"


@dataclass(frozen=True, slots=True)
class ProcessInfo:
    """Identifies which worker produced the snapshot."""

    pid: int
    library_version: str
    monitor_started_at_unix: float
    monitor_uptime_seconds: float


@dataclass(frozen=True, slots=True)
class SystemInfo:
    """Latest background sample. ``fd_usage_percent`` is None where unsupported."""

    cpu_percent: float
    thread_pool_usage: float
    fd_usage_percent: Optional[float]


@dataclass(frozen=True, slots=True)
class RouteLearning:
    """What the route has learned from recent traffic (estimator inputs)."""

    sample_size: float
    p95_latency_ms: float
    optional_ms_per_request: float
    has_optional_work: bool
    cpu_heavy: bool
    uses_database: bool
    database_error_rate: float
    external_error_rate: float


@dataclass(frozen=True, slots=True)
class RouteEvidence:
    """Failure evidence read by the route circuit."""

    stable_eligible_count: float
    stable_failure_rate_percent: float
    fast_eligible_count: float
    fast_failure_rate_percent: float
    stage_eligible_count: int
    stage_failure_rate_percent: float


@dataclass(frozen=True, slots=True)
class CircuitInfo:
    """Circuit state; see ``CircuitDescription`` for field meanings."""

    state: str
    active_permits: int
    backoff_attempt: int
    half_open_successes: int
    recovery_stage_index: Optional[int]
    recovery_percentage: Optional[int]
    seconds_until_probe: Optional[float]


@dataclass(frozen=True, slots=True)
class RouteInfo:
    """One normalized route.

    ``learning`` and ``evidence`` are None for a route that has a circuit but
    has never completed a request (for example, every request was rejected).
    ``circuit`` is None for a route that was tracked but never evaluated.
    """

    route: str
    learning: Optional[RouteLearning]
    evidence: Optional[RouteEvidence]
    circuit: Optional[CircuitInfo]


@dataclass(frozen=True, slots=True)
class MonitoringSnapshot:
    schema_version: int
    generated_at_unix: float
    process: ProcessInfo
    system: SystemInfo
    routes: Tuple[RouteInfo, ...]


def _circuit_info(description: CircuitDescription) -> CircuitInfo:
    return CircuitInfo(
        state=description.state.value,
        active_permits=description.active_permits,
        backoff_attempt=description.backoff_attempt,
        half_open_successes=description.half_open_successes,
        recovery_stage_index=description.recovery_stage_index,
        recovery_percentage=description.recovery_percentage,
        seconds_until_probe=description.seconds_until_probe,
    )


def build_snapshot(adaptive: Adaptive, *, started_at_unix: Optional[float] = None) -> MonitoringSnapshot:
    """Read the whole library state once. O(R) for R known routes."""

    now = time.time()
    started = now if started_at_unix is None else started_at_unix
    system = adaptive.state.get_system_snapshot()

    learning: Dict[str, Tuple[RouteLearning, RouteEvidence]] = {}
    for route_key, tracker in adaptive.state.route_trackers():
        control, evidence = tracker.control_view()
        learning[route_key] = (
            RouteLearning(
                sample_size=control.sample_size,
                p95_latency_ms=control.p95_latency_ms,
                optional_ms_per_request=control.optional_ms_per_request,
                has_optional_work=control.has_optional_work,
                cpu_heavy=control.cpu_heavy,
                uses_database=control.uses_database,
                database_error_rate=control.database_error_rate,
                external_error_rate=control.external_error_rate,
            ),
            RouteEvidence(
                stable_eligible_count=evidence.stable_eligible_count,
                stable_failure_rate_percent=evidence.stable_failure_rate_percent,
                fast_eligible_count=evidence.fast_eligible_count,
                fast_failure_rate_percent=evidence.fast_failure_rate_percent,
                stage_eligible_count=evidence.stage_eligible_count,
                stage_failure_rate_percent=evidence.stage_failure_rate_percent,
            ),
        )
    circuits = {key: _circuit_info(circuit.describe()) for key, circuit in adaptive.admission_engine.circuits()}

    routes = []
    for route_key in sorted(learning.keys() | circuits.keys()):
        route_learning, route_evidence = learning.get(route_key, (None, None))
        routes.append(RouteInfo(route_key, route_learning, route_evidence, circuits.get(route_key)))

    return MonitoringSnapshot(
        schema_version=SNAPSHOT_SCHEMA_VERSION,
        generated_at_unix=now,
        process=ProcessInfo(
            pid=os.getpid(),
            library_version=_library_version(),
            monitor_started_at_unix=started,
            monitor_uptime_seconds=max(0.0, now - started),
        ),
        system=SystemInfo(
            cpu_percent=system.cpu_percent,
            thread_pool_usage=system.thread_pool_usage,
            fd_usage_percent=system.fd_usage_percent,
        ),
        routes=tuple(routes),
    )


class SnapshotProvider:
    """Caches the snapshot for a short TTL.

    Many concurrent clients or streams within one window cost a single build,
    which bounds monitoring's share of the event loop. Not thread-safe; it is
    used only from the event-loop thread.
    """

    def __init__(
        self,
        adaptive: Adaptive,
        cache_seconds: float,
        *,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._adaptive = adaptive
        self._cache_seconds = cache_seconds
        self._clock = clock
        self._started_at_unix = time.time()
        self._cached: Optional[MonitoringSnapshot] = None
        self._built_at = 0.0

    def get(self) -> MonitoringSnapshot:
        now = self._clock()
        if self._cached is None or now - self._built_at >= self._cache_seconds:
            self._cached = build_snapshot(self._adaptive, started_at_unix=self._started_at_unix)
            self._built_at = now
        return self._cached
