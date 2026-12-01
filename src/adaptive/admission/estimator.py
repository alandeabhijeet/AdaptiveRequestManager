"""Deadline estimator operating on compact internal control state."""

from dataclasses import dataclass
from typing import Optional

from adaptive.configuration.admission import AdmissionConfig
from adaptive.metrics.control import RouteControlSnapshot
from adaptive.system.models import SystemMetricsSnapshot

# Estimate used before a route has enough recent samples.
COLD_START_ESTIMATE_MS = 10.0
_MIN_ESTIMATE_MS = 0.1
_MAX_ESTIMATE_MS = 60_000.0

# CPU: penalty grows from 0 at 70% to +1 at 100% event-loop busy, CPU-heavy routes only.
_CPU_PRESSURE_START_PERCENT = 70.0
# Dependency error ratio: +3 per 100% errors, capped at +2.
_ERROR_PENALTY_FACTOR = 3.0
_ERROR_PENALTY_CAP = 2.0
# Thread pool: penalty grows from 0 at 80% busy to +1 at 100% busy, database routes only.
_POOL_PRESSURE_START = 0.8
_POOL_PENALTY_FACTOR = 5.0


@dataclass(frozen=True, slots=True)
class Estimate:
    """Expected duration with and without optional work."""

    full_ms: float
    degraded_ms: float


def estimate_execution_time(
    route: Optional[RouteControlSnapshot],
    system: SystemMetricsSnapshot,
    config: AdmissionConfig,
) -> Estimate:
    """Estimate completion time as recent P95 times a pressure multiplier.

    ``multiplier = 1 + cpu + database + pool + external``

    * ``cpu``: only for CPU-heavy routes, when the event loop is over 70% busy.
    * ``database``: database routes, from the recent error ratio.
    * ``pool``: database routes, when the worker thread pool is over 80% busy.
    * ``external``: external routes, from the recent error ratio.

    The degraded estimate removes the route's average optional time from P95
    before applying the same multiplier. It is an approximation: P95 is a tail
    value and optional time is an average.

    No queue-wait term is added: async requests run concurrently, and any real
    slowdown from crowding already shows up in the measured P95.
    """

    if route is None or route.sample_size < config.min_samples_for_prediction:
        return Estimate(COLD_START_ESTIMATE_MS, COLD_START_ESTIMATE_MS)

    multiplier = 1.0
    if route.cpu_heavy and system.cpu_percent > _CPU_PRESSURE_START_PERCENT:
        multiplier += (system.cpu_percent - _CPU_PRESSURE_START_PERCENT) / (
            100.0 - _CPU_PRESSURE_START_PERCENT
        )
    if route.uses_database:
        multiplier += _error_penalty(route.database_error_rate)
        if system.thread_pool_usage > _POOL_PRESSURE_START:
            multiplier += (system.thread_pool_usage - _POOL_PRESSURE_START) * _POOL_PENALTY_FACTOR
    multiplier += _error_penalty(route.external_error_rate)

    full_base = route.p95_latency_ms
    degraded_base = max(0.0, full_base - route.optional_ms_per_request)
    return Estimate(_clamp(full_base * multiplier), _clamp(degraded_base * multiplier))


def _error_penalty(error_rate: float) -> float:
    return min(_ERROR_PENALTY_CAP, error_rate * _ERROR_PENALTY_FACTOR)


def _clamp(estimate_ms: float) -> float:
    return round(max(_MIN_ESTIMATE_MS, min(estimate_ms, _MAX_ESTIMATE_MS)), 2)
