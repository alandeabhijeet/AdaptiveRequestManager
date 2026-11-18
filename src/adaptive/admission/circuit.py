import random
import threading
import time
from typing import Optional
from adaptive.admission.config import AdmissionConfig
from adaptive.admission.models import CircuitState
from adaptive.monitoring.route_metrics import RouteSnapshot

class RouteCircuitBreaker:
    """
    Thread-safe circuit breaker with:
    - Probabilistic half-open recovery.
    - Exponential probe ramp-up.
    - Anti-flapping healing grace period.
    """

    def __init__(self, route_key: str, config: AdmissionConfig) -> None:
        self.route_key = route_key
        self.config = config
        self._lock = threading.Lock()
        
        self.state: CircuitState = CircuitState.HEALTHY
        self._consecutive_probe_successes: int = 0
        self._healing_grace_until_mono: float = 0.0

    def evaluate_state(self, snapshot: Optional[RouteSnapshot]) -> CircuitState:
        """
        Evaluates state transitions based on window error rates.
        Prevents flapping by respecting healing grace periods.
        """
        now = time.monotonic()
        with self._lock:
            # 1. Grace Period: Do not trip back to shedding while healthy traffic is flushing old errors
            if now < self._healing_grace_until_mono:
                return self.state

            # 2. Shedding Lock: If shedding, ONLY trial probes can restore health
            if self.state == CircuitState.SHEDDING:
                return self.state

            if not snapshot or snapshot.sample_size < self.config.min_samples_for_prediction:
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
        Probabilistic roll with exponential ramp-up:
        As consecutive probes succeed, probe chance increases (10% -> 35% -> 70%)
        to accelerate recovery without causing thundering herds.
        """
        with self._lock:
            if self.state != CircuitState.SHEDDING:
                return True

            # Exponential ramp-up based on consecutive probe successes
            ramp_factor = 1.0 + (self._consecutive_probe_successes * 2.5)
            base_chance = self.config.probe_percentage * ramp_factor
            
            # Bound probe probability between 5% and 80%
            probe_chance = max(0.05, min(0.80, base_chance / (in_flight + 1)))
            return random.random() < probe_chance

    def record_probe_result(self, success: bool) -> CircuitState:
        """
        Evaluates probe execution. On recovery, initiates the anti-flapping grace period.
        """
        with self._lock:
            if not success:
                # Probe failed: reset recovery streak
                self._consecutive_probe_successes = 0
                self.state = CircuitState.SHEDDING
                return self.state

            self._consecutive_probe_successes += 1

            if self._consecutive_probe_successes >= self.config.consecutive_probes_to_heal:
                # Fully healed!
                self.state = CircuitState.HEALTHY
                self._consecutive_probe_successes = 0
                # Grant 5-second immunity so healthy traffic can flush out stale window errors
                self._healing_grace_until_mono = time.monotonic() + 5.0

            return self.state