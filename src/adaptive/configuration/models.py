from dataclasses import dataclass
from typing import Tuple

from adaptive.configuration.defaults import (
    DEFAULT_FAST_DECAY_SECONDS,
    DEFAULT_LATENCY_BOUNDS_MS,
    DEFAULT_STABLE_DECAY_SECONDS,
)
from adaptive.configuration.validation import (
    require_finite_positive,
    require_strictly_increasing_positive,
)


@dataclass(frozen=True)
class AdaptiveConfig:
    """Measurement settings.

    * ``sampling_interval_seconds``: how often the background sampler reads
      event-loop CPU, thread-pool usage, and open files.
    * ``latency_histogram_bounds_ms``: latency ranges used to compute P95.
    * ``stable_decay_seconds``: how fast route history fades for P95, optional
      time, dependency error rates, and stable circuit evidence.
    * ``fast_decay_seconds``: how fast the short-memory circuit evidence fades.
    """

    sampling_interval_seconds: float = 1.0
    latency_histogram_bounds_ms: Tuple[float, ...] = DEFAULT_LATENCY_BOUNDS_MS
    stable_decay_seconds: float = DEFAULT_STABLE_DECAY_SECONDS
    fast_decay_seconds: float = DEFAULT_FAST_DECAY_SECONDS

    def __post_init__(self) -> None:
        require_finite_positive("sampling_interval_seconds", self.sampling_interval_seconds)
        require_strictly_increasing_positive(
            "latency_histogram_bounds_ms",
            self.latency_histogram_bounds_ms,
        )
        require_finite_positive("stable_decay_seconds", self.stable_decay_seconds)
        require_finite_positive("fast_decay_seconds", self.fast_decay_seconds)
