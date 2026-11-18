import threading
from typing import Optional , Dict , Tuple
from starlette.types import Scope

from adaptive.admission.config import AdmissionConfig # Thresholds and settings for admission control
from adaptive.admission.models import AdmissionDecision, AdmissionReason, CircuitState
from adaptive.admission.circuit import RouteCircuitBreaker # Probabilistic half-open circuit breaker for route health
from adaptive.admission.estimator import estimate_execution_time
from adaptive.admission.tracker import RouteAdmissionTracker, AdmissionStatsSnapshot # admission decisions per route.
from adaptive.core.state import ApplicationState # system 


class AdmissionEngine:
    """
    Evaluates requests against system thresholds, route circuit states, and deadlines.
    """

    def __init__(self , state : ApplicationState , config : Optional[AdmissionConfig] = None) -> None:
        self._lock = threading.Lock()
        self.state = state
        self.config = config or AdmissionConfig()

        self._circuits : Dict[str, RouteCircuitBreaker] = {}
        self._trackers : Dict[str, RouteAdmissionTracker] = {}

    def get_or_create_circuit(self , route_key : str)-> RouteCircuitBreaker:
        """
        Retrieves or initializes a circuit breaker for the given route.
        """
        with self._lock:
            if route_key not in self._circuits:
                self._circuits[route_key] = RouteCircuitBreaker(route_key, self.config)
            return self._circuits[route_key]

    def get_or_create_tracker(self , route_key : str)-> RouteAdmissionTracker:
        """
        Retrieves or initializes an admission tracker for the given route.
        """
        with self._lock:
            if route_key not in self._trackers:
                self._trackers[route_key] = RouteAdmissionTracker()
            return self._trackers[route_key]

    def extract_deadline_ms(self , scope : Scope) -> float:
        """
        Extracts client deadline from standard timeout headers.
        Falls back to configured default deadline.
        """

        headers = dict(scope.get("headers", [])) # Array of tuples to dict for easier access
        for key in (b"x-request-deadline-ms", b"x-timeout-ms", b"x-request-timeout"):
            if key in headers:
                try:
                    return float(headers[key].decode("latin-1"))
                except ValueError:
                    pass
        return self.config.default_deadline_ms

    def evaluate(self, scope: Scope, route_key: str) -> AdmissionDecision:
        """
        4-Tier Admission Waterfall.
        """
        circuit = self.get_or_create_circuit(route_key)
        tracker = self.get_or_create_tracker(route_key)

        system_snapshot = self.state.get_snapshot()
        route_tracker = self.state.get_route_tracker_if_exists(route_key)
        route_snapshot = route_tracker.to_snapshot() if route_tracker else None

        # Synchronize circuit breaker state with latest window error rates
        circuit_state = circuit.evaluate_state(route_snapshot) if route_snapshot else CircuitState.HEALTHY
        deadline_ms = self.extract_deadline_ms(scope)

        # Tier 1: Emergency System Shedding
        
        if (system_snapshot.cpu_percent >= self.config.emergency_cpu_percent or 
            system_snapshot.event_loop_lag_ms >= self.config.emergency_loop_lag_ms):
            decision = AdmissionDecision(
                accepted=False,
                reason=AdmissionReason.SYSTEM_OVERLOADED,
                estimated_duration_ms=0.0,
                remaining_deadline_ms=deadline_ms,
                circuit_state=circuit_state,
                is_probe=False
            )
            tracker.record_decision(decision.reason, accepted=False)
            return decision

        # Tier 2: Route Circuit State & Probabilistic Probing
        
        if circuit_state == CircuitState.SHEDDING:
            current_in_flight = route_snapshot.in_flight if route_snapshot else 0
            if circuit.should_allow_probe(in_flight=current_in_flight):
                # Allowed through as an active trial probe
                decision = AdmissionDecision(
                    accepted=True,
                    reason=AdmissionReason.PROBE_ACCEPTED,
                    estimated_duration_ms=10.0,
                    remaining_deadline_ms=deadline_ms,
                    circuit_state=circuit_state,
                    is_probe=True
                )
                tracker.record_decision(decision.reason, accepted=True)
                return decision
            else:
                # Shed excess traffic during failure state
                decision = AdmissionDecision(
                    accepted=False,
                    reason=AdmissionReason.CIRCUIT_SHEDDING,
                    estimated_duration_ms=0.0,
                    remaining_deadline_ms=deadline_ms,
                    circuit_state=circuit_state,
                    is_probe=False
                )
                tracker.record_decision(decision.reason, accepted=False)
                return decision

        # Tier 3: Deadline Feasibility Check (T_est vs. Deadline)
        
        t_est = estimate_execution_time(route_snapshot, system_snapshot, self.config)
        
        if t_est > deadline_ms:
            decision = AdmissionDecision(
                accepted=False,
                reason=AdmissionReason.DEADLINE_EXCEEDED,
                estimated_duration_ms=t_est,
                remaining_deadline_ms=deadline_ms,
                circuit_state=circuit_state,
                is_probe=False
            )
            tracker.record_decision(decision.reason, accepted=False)
            return decision

        # Tier 4: Request Admitted
        
        decision = AdmissionDecision(
            accepted=True,
            reason=AdmissionReason.ACCEPTED,
            estimated_duration_ms=t_est,
            remaining_deadline_ms=deadline_ms,
            circuit_state=circuit_state,
            is_probe=False
        )
        tracker.record_decision(decision.reason, accepted=True)
        return decision

    def get_admission_snapshot(self, route_key: str) -> AdmissionStatsSnapshot:
        circuit = self.get_or_create_circuit(route_key)
        tracker = self.get_or_create_tracker(route_key)
        return tracker.to_snapshot(circuit.state)