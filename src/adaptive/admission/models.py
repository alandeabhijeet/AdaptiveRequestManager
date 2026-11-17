from enum import Enum
from pydantic import BaseModel, Field

class CircuitState(str, Enum):
    HEALTHY = "HEALTHY"        # Standard operations: 100% traffic evaluated normally
    DEGRADED = "DEGRADED"      # Moderate failures: stricter deadlines enforced
    SHEDDING = "SHEDDING"      # Severe failure: 95%+ traffic dropped, trickle probes allowed

class AdmissionReason(str, Enum):
    ACCEPTED = "ACCEPTED"
    PROBE_ACCEPTED = "PROBE_ACCEPTED"
    SYSTEM_OVERLOADED = "SYSTEM_OVERLOADED"
    DEADLINE_EXCEEDED = "DEADLINE_EXCEEDED"
    CIRCUIT_SHEDDING = "CIRCUIT_SHEDDING"
    COLD_START_ACCEPTED = "COLD_START_ACCEPTED"

class AdmissionDecision(BaseModel):
    """
    The output of the Admission Engine evaluated before request dispatch.
    """
    accepted: bool = Field(..., description="Whether the request is admitted to execute")
    reason: AdmissionReason = Field(..., description="Actionable rationale for decision")
    estimated_duration_ms: float = Field(..., description="Predicted execution time (T_est)")
    remaining_deadline_ms: float = Field(..., description="Time client is willing to wait")
    circuit_state: CircuitState = Field(..., description="State of the route circuit at evaluation")
    is_probe: bool = Field(default=False, description="Whether this request is an active probe")