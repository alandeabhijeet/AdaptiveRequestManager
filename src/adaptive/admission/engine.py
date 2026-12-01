import math
import threading
from typing import Dict, Optional, Tuple

from starlette.types import Scope

from adaptive.admission.circuit import RouteCircuitBreaker
from adaptive.admission.estimator import COLD_START_ESTIMATE_MS, Estimate, estimate_execution_time
from adaptive.admission.models import (
    EMPTY_EVIDENCE,
    AdmissionDecision,
    AdmissionReason,
    CircuitAdmission,
    CircuitPermit,
    CircuitState,
)
from adaptive.admission.outcomes import CircuitOutcome
from adaptive.configuration.admission import AdmissionConfig
from adaptive.metrics.control import RouteControlSnapshot
from adaptive.runtime.state import ApplicationState
from adaptive.system.models import SystemMetricsSnapshot

# Deadline headers in precedence order. Values are the remaining time budget in milliseconds.
_DEADLINE_HEADERS = (b"x-request-deadline-ms", b"x-timeout-ms", b"x-request-timeout")
_DEADLINE_HEADER_SET = frozenset(_DEADLINE_HEADERS)


class AdmissionEngine:
    """Decide, before the handler runs: reject, accept FULL, or accept DEGRADED.

    Checks run in this order:

    1. Hard system limits (event-loop CPU, open files): reject.
    2. Route circuit: reject while the route is failing; admit probes and
       recovery traffic in controlled amounts.
    3. Deadline and load: FULL, DEGRADED (skip ``@adaptive.optional`` work),
       or reject when even the degraded estimate misses the deadline.
    """

    def __init__(self, state: ApplicationState, config: Optional[AdmissionConfig] = None) -> None:
        self._lock = threading.Lock()
        self.state = state
        self.config = config or AdmissionConfig()
        self._circuits: Dict[str, RouteCircuitBreaker] = {}

    def get_or_create_circuit(self, route_key: str) -> RouteCircuitBreaker:
        """Return the route circuit; the lock is taken only on first creation."""

        circuit = self._circuits.get(route_key)
        if circuit is not None:
            return circuit
        with self._lock:
            circuit = self._circuits.get(route_key)
            if circuit is None:
                circuit = self._circuits[route_key] = RouteCircuitBreaker(self.config.circuit)
            return circuit

    def circuits(self) -> Tuple[Tuple[str, RouteCircuitBreaker], ...]:
        """Return a point-in-time copy of all route circuits, for monitoring.

        Not called on the request path.
        """

        with self._lock:
            return tuple(self._circuits.items())

    def extract_deadline_ms(self, scope: Scope) -> Optional[float]:
        """Read the first valid positive finite deadline header.

        Falls back to ``default_deadline_ms``, which is None (no deadline) by default.
        """

        found: Optional[Dict[bytes, bytes]] = None
        for key, value in scope.get("headers", ()):
            if key in _DEADLINE_HEADER_SET:
                if found is None:
                    found = {}
                found.setdefault(key, value)
        if found:
            for key in _DEADLINE_HEADERS:
                raw = found.get(key)
                if raw is None:
                    continue
                try:
                    value = float(raw.decode("latin-1"))
                except ValueError:
                    continue
                if math.isfinite(value) and value > 0:
                    return value
        return self.config.default_deadline_ms

    def evaluate(self, scope: Scope, route_key: str) -> AdmissionDecision:
        """Return the admission decision for one request."""

        deadline_ms = self.extract_deadline_ms(scope)
        system = self.state.get_system_snapshot()
        circuit = self.get_or_create_circuit(route_key)

        fd_usage = system.fd_usage_percent
        if system.cpu_percent >= self.config.emergency_cpu_percent or (
            fd_usage is not None and fd_usage >= self.config.emergency_fd_percent
        ):
            return self._rejection(AdmissionReason.SYSTEM_OVERLOADED, circuit, deadline_ms, 0.0)

        route_tracker = self.state.get_route_tracker_if_exists(route_key)
        if route_tracker is None:
            route_control, evidence = None, EMPTY_EVIDENCE
        else:
            route_control, evidence = route_tracker.control_view()
        allowed, circuit_admission, permit = circuit.admit(evidence)
        if not allowed:
            return self._rejection(AdmissionReason.CIRCUIT_OPEN, circuit, deadline_ms, 0.0)

        if circuit_admission == CircuitAdmission.PROBE:
            # A probe tests whether the route works again, so it always runs in full.
            return AdmissionDecision(
                True,
                AdmissionReason.PROBE_ACCEPTED,
                COLD_START_ESTIMATE_MS,
                deadline_ms,
                circuit.state,
                permit,
            )

        estimate = estimate_execution_time(route_control, system, self.config)
        degraded = self._choose_mode(estimate, route_control, system, deadline_ms)
        if degraded is None:
            if permit is not None:
                circuit.complete(permit, CircuitOutcome.NEUTRAL, evidence)
            return self._rejection(
                AdmissionReason.DEADLINE_EXCEEDED, circuit, deadline_ms, estimate.degraded_ms
            )

        reason = (
            AdmissionReason.RECOVERY_ACCEPTED
            if circuit_admission == CircuitAdmission.RECOVERY
            else AdmissionReason.ACCEPTED
        )
        estimated_ms = estimate.degraded_ms if degraded else estimate.full_ms
        return AdmissionDecision(
            True, reason, estimated_ms, deadline_ms, circuit.state, permit, degraded
        )

    def complete_circuit_request(
        self,
        route_key: str,
        permit: CircuitPermit,
        outcome: CircuitOutcome,
    ) -> CircuitState:
        """Release a probe or recovery permit after the route completion is recorded.

        Normal requests carry no permit and must not call this method.
        """

        circuit = self.get_or_create_circuit(route_key)
        route_tracker = self.state.get_route_tracker_if_exists(route_key)
        evidence = route_tracker.circuit_evidence() if route_tracker is not None else EMPTY_EVIDENCE
        state, stage_started = circuit.complete(permit, outcome, evidence)
        if stage_started and route_tracker is not None:
            route_tracker.reset_stage_evidence()
        return state

    def _choose_mode(
        self,
        estimate: Estimate,
        route: Optional[RouteControlSnapshot],
        system: SystemMetricsSnapshot,
        deadline_ms: Optional[float],
    ) -> Optional[bool]:
        """Return False for FULL, True for DEGRADED, or None to reject.

        1. Full fits the deadline and load is normal            -> FULL
        2. Route has optional work and degraded estimate fits   -> DEGRADED
        3. Full fits (load is high, but nothing can be skipped) -> FULL
        4. Otherwise                                            -> reject

        Without a deadline every estimate "fits", so only load can degrade.
        """

        full_fits = deadline_ms is None or estimate.full_ms <= deadline_ms
        can_degrade = route is not None and route.has_optional_work
        under_pressure = (
            system.cpu_percent >= self.config.degrade_cpu_percent
            or system.thread_pool_usage >= self.config.degrade_thread_pool_usage
        )
        if full_fits and not (under_pressure and can_degrade):
            return False
        if can_degrade and (deadline_ms is None or estimate.degraded_ms <= deadline_ms):
            return True
        if full_fits:
            return False
        return None

    @staticmethod
    def _rejection(
        reason: AdmissionReason,
        circuit: RouteCircuitBreaker,
        deadline_ms: Optional[float],
        estimated_ms: float,
    ) -> AdmissionDecision:
        """Build a rejected decision; the request never reaches the handler."""

        return AdmissionDecision(False, reason, estimated_ms, deadline_ms, circuit.state)
