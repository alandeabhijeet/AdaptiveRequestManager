"""Constant-size recent route state read by admission decisions."""

from __future__ import annotations

import math
import threading
import time
from types import MappingProxyType
from typing import Mapping, Sequence

from adaptive.admission.models import CircuitEvidence
from adaptive.admission.outcomes import CircuitOutcome
from adaptive.configuration.defaults import (
    DEFAULT_FAST_DECAY_SECONDS,
    DEFAULT_LATENCY_BOUNDS_MS,
    DEFAULT_STABLE_DECAY_SECONDS,
)
from adaptive.configuration.validation import (
    require_finite_positive,
    require_strictly_increasing_positive,
)
from adaptive.instrumentation.types import ResourceType, ResourceUsage
from adaptive.metrics.control import RouteControlSnapshot
from adaptive.metrics.decay import DecayedHistogram

# A fading call count below this means "the route has not used this resource recently".
_PRESENT = 0.01
_NO_USAGE: Mapping[ResourceType, ResourceUsage] = MappingProxyType({})


def normalize_duration_ms(value_ms: float) -> float:
    """Reject invalid measurements and clamp clock noise below zero."""

    value = float(value_ms)
    if not math.isfinite(value):
        raise ValueError("duration must be finite")
    return max(0.0, value)


class RouteTracker:
    """Thread-safe, constant-size recent history of one route.

    Every counter fades exponentially, so recent requests matter most and old
    ones stop mattering without any list or scan. All counters share one
    timestamp: bringing them up to date costs two ``exp`` calls and a few
    multiplications, whatever the traffic history.

    Only FULL requests feed P95 and optional time. Degraded requests are
    faster only because work was skipped; counting them would make the route
    look fast, switch it back to FULL, and make it flip between modes.
    """

    def __init__(
        self,
        *,
        latency_bounds_ms: Sequence[float] = DEFAULT_LATENCY_BOUNDS_MS,
        stable_decay_seconds: float = DEFAULT_STABLE_DECAY_SECONDS,
        fast_decay_seconds: float = DEFAULT_FAST_DECAY_SECONDS,
    ) -> None:
        require_strictly_increasing_positive("latency bounds", latency_bounds_ms)
        require_finite_positive("stable_decay_seconds", stable_decay_seconds)
        require_finite_positive("fast_decay_seconds", fast_decay_seconds)
        now = time.monotonic()
        self._lock = threading.Lock()
        self._stable_tau = stable_decay_seconds
        self._fast_tau = fast_decay_seconds
        self._updated_at = now
        # Stable time constant.
        self._full_requests = 0.0
        self._optional_ms = 0.0
        self._stable_eligible = 0.0
        self._stable_failures = 0.0
        self._cpu_calls = 0.0
        self._database_calls = 0.0
        self._database_errors = 0.0
        self._external_calls = 0.0
        self._external_errors = 0.0
        # Fast time constant.
        self._fast_eligible = 0.0
        self._fast_failures = 0.0
        # Exact counts since the current recovery stage started.
        self._stage_eligible = 0
        self._stage_failures = 0
        self._latencies = DecayedHistogram(latency_bounds_ms, stable_decay_seconds, now)

    def record_completion(
        self,
        duration_ms: float,
        outcome: CircuitOutcome,
        resource_usage: Mapping[ResourceType, ResourceUsage] = _NO_USAGE,
        *,
        degraded: bool = False,
        optional_ms: float = 0.0,
    ) -> None:
        """Record one finished request.

        ``outcome`` comes from ``classify_http_outcome``: FAILURE counts as an
        error, NEUTRAL (4xx, cancellation) is excluded from error rates. A
        degraded success is a success: degrading must never open the circuit.
        CPU call errors are not stored; they indicate application bugs, which
        the circuit already sees when they turn into 5xx responses.
        """

        duration = normalize_duration_ms(duration_ms)
        now = time.monotonic()
        with self._lock:
            self._decay_locked(now)
            if not degraded:
                self._full_requests += 1.0
                self._optional_ms += max(0.0, optional_ms)
                self._latencies.record(duration, now)
            if outcome != CircuitOutcome.NEUTRAL:
                self._stable_eligible += 1.0
                self._fast_eligible += 1.0
                self._stage_eligible += 1
                if outcome == CircuitOutcome.FAILURE:
                    self._stable_failures += 1.0
                    self._fast_failures += 1.0
                    self._stage_failures += 1
            for resource_type, usage in resource_usage.items():
                if resource_type is ResourceType.DATABASE:
                    self._database_calls += usage.total_calls
                    self._database_errors += usage.error_count
                elif resource_type is ResourceType.EXTERNAL:
                    self._external_calls += usage.total_calls
                    self._external_errors += usage.error_count
                else:
                    self._cpu_calls += usage.total_calls

    def control_view(self) -> tuple[RouteControlSnapshot, CircuitEvidence]:
        """Return the estimator inputs and circuit evidence at one instant."""

        now = time.monotonic()
        with self._lock:
            self._decay_locked(now)
            full = self._full_requests
            control = RouteControlSnapshot(
                sample_size=full,
                p95_latency_ms=self._latencies.p95,
                optional_ms_per_request=self._optional_ms / full if full >= _PRESENT else 0.0,
                cpu_heavy=self._cpu_calls >= _PRESENT,
                uses_database=self._database_calls >= _PRESENT,
                database_error_rate=_recent_ratio(self._database_errors, self._database_calls),
                external_error_rate=_recent_ratio(self._external_errors, self._external_calls),
            )
            return control, self._evidence_locked()

    def circuit_evidence(self) -> CircuitEvidence:
        """Return current circuit evidence only."""

        now = time.monotonic()
        with self._lock:
            self._decay_locked(now)
            return self._evidence_locked()

    def reset_stage_evidence(self) -> None:
        """Start fresh exact counters for a new recovery stage."""

        with self._lock:
            self._stage_eligible = 0
            self._stage_failures = 0

    def _decay_locked(self, now: float) -> None:
        elapsed = now - self._updated_at
        if elapsed <= 0.0:
            return
        self._updated_at = now
        stable = math.exp(-elapsed / self._stable_tau)
        fast = math.exp(-elapsed / self._fast_tau)
        self._full_requests *= stable
        self._optional_ms *= stable
        self._stable_eligible *= stable
        self._stable_failures *= stable
        self._cpu_calls *= stable
        self._database_calls *= stable
        self._database_errors *= stable
        self._external_calls *= stable
        self._external_errors *= stable
        self._fast_eligible *= fast
        self._fast_failures *= fast

    def _evidence_locked(self) -> CircuitEvidence:
        return CircuitEvidence(
            stable_eligible_count=self._stable_eligible,
            stable_failure_rate_percent=_ratio(self._stable_failures, self._stable_eligible) * 100.0,
            fast_eligible_count=self._fast_eligible,
            fast_failure_rate_percent=_ratio(self._fast_failures, self._fast_eligible) * 100.0,
            stage_eligible_count=self._stage_eligible,
            stage_failure_rate_percent=_ratio(self._stage_failures, self._stage_eligible) * 100.0,
        )


def _ratio(part: float, whole: float) -> float:
    return part / whole if whole > 0.0 else 0.0


def _recent_ratio(errors: float, calls: float) -> float:
    """Error ratio, or 0 once the route has stopped making these calls.

    Errors and calls fade at the same speed, so their ratio alone would never
    fade. Gating on recent calls lets an old failure stop mattering.
    """

    return errors / calls if calls >= _PRESENT else 0.0
