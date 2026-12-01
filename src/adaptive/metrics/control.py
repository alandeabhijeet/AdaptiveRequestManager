"""Internal immutable route state consumed by admission decisions."""

from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class RouteControlSnapshot:
    """Only the route values the deadline estimator reads."""

    # Recent FULL-mode completions; P95 is built from these only.
    sample_size: float
    p95_latency_ms: float
    # Average time a FULL request spent in @adaptive.optional work; 0 if the route has none.
    optional_ms_per_request: float
    # Route made recent @track("cpu") calls, so CPU pressure applies to it.
    cpu_heavy: bool
    # Route made recent @track("database") calls, so DB pressure applies to it.
    uses_database: bool
    # Recent error ratios; 0 when the route made no recent calls of that type.
    database_error_rate: float
    external_error_rate: float

    @property
    def has_optional_work(self) -> bool:
        return self.optional_ms_per_request > 0.0
