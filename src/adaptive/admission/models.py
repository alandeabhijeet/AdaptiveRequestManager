from dataclasses import dataclass
from enum import Enum
from typing import Optional


class CircuitState(str, Enum):
    CLOSED = "CLOSED"
    OPEN = "OPEN"
    HALF_OPEN = "HALF_OPEN"
    RECOVERY = "RECOVERY"


class CircuitAdmission(str, Enum):
    NORMAL = "NORMAL"
    PROBE = "PROBE"
    RECOVERY = "RECOVERY"
    REJECTED = "REJECTED"


class AdmissionReason(str, Enum):
    ACCEPTED = "ACCEPTED"
    PROBE_ACCEPTED = "PROBE_ACCEPTED"
    RECOVERY_ACCEPTED = "RECOVERY_ACCEPTED"
    SYSTEM_OVERLOADED = "SYSTEM_OVERLOADED"
    DEADLINE_EXCEEDED = "DEADLINE_EXCEEDED"
    CIRCUIT_OPEN = "CIRCUIT_OPEN"


@dataclass(frozen=True, slots=True)
class CircuitPermit:
    """Identity carried by an admitted probe or recovery request."""

    token: int
    admission: CircuitAdmission
    recovery_stage_index: Optional[int] = None


@dataclass(frozen=True, slots=True)
class AdmissionDecision:
    """Result of admission evaluation before request dispatch.

    ``remaining_deadline_ms`` is None when the request has no deadline.
    ``degraded`` is true when the request is accepted but functions marked
    ``@adaptive.optional`` must be skipped.
    """

    accepted: bool
    reason: AdmissionReason
    estimated_duration_ms: float
    remaining_deadline_ms: Optional[float]
    circuit_state: CircuitState
    circuit_permit: Optional[CircuitPermit] = None
    degraded: bool = False


@dataclass(frozen=True, slots=True)
class CircuitEvidence:
    """Route evidence read by the circuit.

    Stable and fast values are recent-weighted (fading). Stage values are exact
    counts since the current recovery stage started.
    """

    stable_eligible_count: float = 0.0
    stable_failure_rate_percent: float = 0.0
    fast_eligible_count: float = 0.0
    fast_failure_rate_percent: float = 0.0
    stage_eligible_count: int = 0
    stage_failure_rate_percent: float = 0.0


EMPTY_EVIDENCE = CircuitEvidence()


@dataclass(frozen=True, slots=True)
class CircuitDescription:
    """Read-only view of one route circuit, for monitoring and diagnostics.

    Never used by admission decisions. ``seconds_until_probe`` is set only while
    the circuit is OPEN; recovery fields are set only while it is RECOVERING.
    """

    state: CircuitState
    active_permits: int
    backoff_attempt: int
    half_open_successes: int
    recovery_stage_index: Optional[int]
    recovery_percentage: Optional[int]
    seconds_until_probe: Optional[float]
