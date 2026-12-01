import math
from dataclasses import dataclass, field
from typing import Optional, Tuple


@dataclass(frozen=True)
class CircuitConfig:
    """Opening, probing, and staged-recovery policy for one route circuit.

    Counts used for opening are recent-weighted (fading) counts, so idle
    routes cannot open on stale failures.
    """

    stable_min_eligible_requests: int = 20
    stable_open_error_percent: float = 50.0
    fast_min_eligible_requests: int = 10
    fast_open_error_percent: float = 70.0
    initial_probe_backoff_seconds: float = 1.0
    maximum_probe_backoff_seconds: float = 30.0
    backoff_multiplier: float = 2.0
    max_half_open_probes: int = 1
    half_open_successes_required: int = 3
    recovery_stage_percentages: Tuple[int, ...] = (10, 35, 70)
    recovery_stage_min_requests: int = 20
    recovery_stage_min_seconds: float = 2.0
    recovery_stage_max_error_percent: float = 10.0

    def __post_init__(self) -> None:
        positive_ints = (
            self.stable_min_eligible_requests,
            self.fast_min_eligible_requests,
            self.max_half_open_probes,
            self.half_open_successes_required,
            self.recovery_stage_min_requests,
        )
        if any(value <= 0 for value in positive_ints):
            raise ValueError("circuit counts must be positive")
        percentages = (
            self.stable_open_error_percent,
            self.fast_open_error_percent,
            self.recovery_stage_max_error_percent,
        )
        if any(not math.isfinite(value) or not 0 <= value <= 100 for value in percentages):
            raise ValueError("circuit percentages must be between 0 and 100")
        positive_scalars = (
            self.initial_probe_backoff_seconds,
            self.maximum_probe_backoff_seconds,
            self.recovery_stage_min_seconds,
        )
        if any(not math.isfinite(value) or value <= 0 for value in positive_scalars):
            raise ValueError("circuit durations must be finite and positive")
        if self.initial_probe_backoff_seconds > self.maximum_probe_backoff_seconds:
            raise ValueError("initial probe backoff cannot exceed maximum probe backoff")
        if not math.isfinite(self.backoff_multiplier) or self.backoff_multiplier < 1:
            raise ValueError("backoff_multiplier must be finite and at least 1")
        stages = self.recovery_stage_percentages
        if not stages or any(not 0 < stage < 100 for stage in stages):
            raise ValueError("recovery stages must be between 0 and 100")
        if any(left >= right for left, right in zip(stages, stages[1:])):
            raise ValueError("recovery stages must be strictly increasing")


@dataclass(frozen=True)
class AdmissionConfig:
    """System protection, degradation, prediction, and route circuit configuration.

    CPU means the share of time the event-loop thread is busy (0-100).

    Each accepted request runs in one of two modes:

    * FULL: everything runs.
    * DEGRADED: functions marked ``@adaptive.optional`` are skipped.

    A request is degraded when the full estimate misses its deadline but the
    estimate without optional work fits, or when load passes a soft limit
    (``degrade_cpu_percent`` or ``degrade_thread_pool_usage``). It is rejected
    when even the degraded estimate misses the deadline, or when load passes a
    hard limit (``emergency_*``).
    """

    emergency_cpu_percent: float = 90.0
    # Open file descriptors as a percentage of the soft limit (Unix only).
    emergency_fd_percent: float = 90.0
    degrade_cpu_percent: float = 70.0
    degrade_thread_pool_usage: float = 0.8
    # Used when a request sends no deadline header. None means "no deadline":
    # such requests are never rejected for time, only degraded or shed by load.
    # A single global default would wrongly reject routes that are normally slow.
    default_deadline_ms: Optional[float] = None
    min_samples_for_prediction: int = 5
    circuit: CircuitConfig = field(default_factory=CircuitConfig)

    def __post_init__(self) -> None:
        for name in ("emergency_cpu_percent", "emergency_fd_percent", "degrade_cpu_percent"):
            value = getattr(self, name)
            if math.isnan(value) or value <= 0:
                raise ValueError(f"{name} must be positive")
        if self.degrade_cpu_percent > self.emergency_cpu_percent:
            raise ValueError("degrade_cpu_percent cannot exceed emergency_cpu_percent")
        if math.isnan(self.degrade_thread_pool_usage) or self.degrade_thread_pool_usage <= 0:
            raise ValueError("degrade_thread_pool_usage must be positive")
        if self.default_deadline_ms is not None and (
            not math.isfinite(self.default_deadline_ms) or self.default_deadline_ms <= 0
        ):
            raise ValueError("default_deadline_ms must be None or finite and positive")
        if self.min_samples_for_prediction <= 0:
            raise ValueError("min_samples_for_prediction must be positive")
