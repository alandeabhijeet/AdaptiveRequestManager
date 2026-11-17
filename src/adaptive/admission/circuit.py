import threading
import random
from typing import Tuple
from adaptive.admission.config import AdmissionConfig
from adaptive.admission.models import CircuitState
from adaptive.monitoring.route_metrics import RouteSnapshot

class RouteCircuitBreaker:
    """
    Thread-safe circuit breaker with probabilistic half-open recovery.
    """

    def __init__(self , route_key : str , config : AdmissionConfig)->None:
        self.route_key = route_key
        self.config = config
        self._lock = threading.Lock()

        self.state : CircuitState = CircuitState.HEALTHY
        self._consecutive_probe_successes : int = 0

    def evaluate_state(self , snapshot : RouteSnapshot) -> CircuitState:
        """
        Transitions the circuit breaker based on window error rates.
        """

        with self._lock:
            if snapshot.sample_size < self.config.min_samples_for_prediction:
                # Not enough data to make a decision, remain in current state
                return self.state

            error_rate = snapshot.error_rate_percent

            if error_rate >= self.config.circuit_shedding_error_rate:
                self.state = CircuitState.SHEDDING
            elif error_rate >= self.config.circuit_degraded_error_rate:
                self.state = CircuitState.DEGRADED
            else:
                self.state = CircuitState.HEALTHY
                self._consecutive_probe_successes = 0

            return self.state

    def should_allow_probe(self, in_flight: int) -> bool:
        """
        Determines whether a request is granted entry as a probe.
        """

        with self._lock:
            if self.state != CircuitState.SHEDDING:
                return True

            probe_chance = max(0.01, min(self.config.probe_percentage, 1.0 / (in_flight + 1)))
            return random.random() < probe_chance

    def record_probe_result(self, success: bool) -> CircuitState:
        """
        Evaluates the outcome of a trial probe request.
        Consecutive successes restore the circuit to HEALTHY without manual intervention.
        """
        with self._lock:
            if not success:
                self._consecutive_probe_successes = 0
                self.state = CircuitState.SHEDDING
                return self.state

            self._consecutive_probe_successes += 1
            if self._consecutive_probe_successes >= self.config.consecutive_probes_to_heal:
                self.state = CircuitState.HEALTHY
                self._consecutive_probe_successes = 0

            return self.state