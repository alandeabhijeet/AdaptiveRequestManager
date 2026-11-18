import threading
from collections import defaultdict
from typing import Dict
from pydantic import BaseModel, Field
from adaptive.admission.models import AdmissionReason, CircuitState


class AdmissionStatsSnapshot(BaseModel):
    """
    Real-time snapshot of admission decisions for a route.
    """
    accepted_requests: int = Field(..., description="Requests admitted into handler")
    rejected_requests: int = Field(..., description="Requests rejected with 503")
    rejections_by_reason: Dict[str, int] = Field(..., description="Count of rejections by specific rule")
    circuit_state: CircuitState = Field(..., description="Current circuit health state")


class RouteAdmissionTracker:
    """
    Thread-safe tracker for admission decisions per route.
    """

    def __init__(self) ->None:
        self._lock = threading.Lock()
        self.accepted_requests: int = 0
        self.rejected_requests: int = 0
        self.rejections_by_reason: Dict[str, int] = defaultdict(int)


    def record_decision(self , reason: AdmissionReason , accepted: bool)->None:
        """
        Records an admission decision for a request.
        """
        with self._lock:
            if accepted:
                self.accepted_requests += 1
            else:
                self.rejected_requests += 1
                self.rejections_by_reason[reason.value] += 1

    def to_snapshot(self , circuit_state: CircuitState) -> AdmissionStatsSnapshot:
        """
        Returns a snapshot of the current admission statistics.
        """
        with self._lock:
            return AdmissionStatsSnapshot(
                accepted_requests=self.accepted_requests,
                rejected_requests=self.rejected_requests,
                rejections_by_reason=dict(self.rejections_by_reason),
                circuit_state=circuit_state
            )