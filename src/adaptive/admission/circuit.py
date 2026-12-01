import threading
import time
from typing import Optional

from adaptive.admission.models import (
    CircuitAdmission,
    CircuitDescription,
    CircuitEvidence,
    CircuitPermit,
    CircuitState,
)
from adaptive.admission.outcomes import CircuitOutcome
from adaptive.configuration.admission import CircuitConfig


class RouteCircuitBreaker:
    """Thread-safe evidence-based circuit with controlled staged recovery."""

    def __init__(self, config: CircuitConfig) -> None:
        self.config = config
        self._lock = threading.Lock()
        self.state = CircuitState.CLOSED
        self._next_token = 1
        self._active_permits: dict[int, CircuitPermit] = {}
        self._next_probe_at = 0.0
        self._backoff_attempt = 0
        self._half_open_successes = 0
        self._recovery_stage_index: Optional[int] = None
        self._recovery_stage_started_at = 0.0
        self._recovery_sequence = 0

    def admit(self, evidence: CircuitEvidence) -> tuple[bool, CircuitAdmission, Optional[CircuitPermit]]:
        """Evaluate evidence and atomically reserve circuit admission capacity."""

        # Lock-free fast path for the common case: a healthy closed circuit.
        # A concurrent open can let at most a few extra requests through.
        if self.state == CircuitState.CLOSED and not self._should_open(evidence):
            return True, CircuitAdmission.NORMAL, None

        now = time.monotonic()
        with self._lock:
            if self.state == CircuitState.CLOSED and self._should_open(evidence):
                # First opening waits the initial backoff; repeated failures grow it.
                self._open(now, grow_backoff=False)

            if self.state == CircuitState.CLOSED:
                return True, CircuitAdmission.NORMAL, None
            if self.state == CircuitState.OPEN:
                if now < self._next_probe_at or len(self._active_permits) >= self.config.max_half_open_probes:
                    return False, CircuitAdmission.REJECTED, None
                self.state = CircuitState.HALF_OPEN
                return True, CircuitAdmission.PROBE, self._new_permit(CircuitAdmission.PROBE)
            if self.state == CircuitState.HALF_OPEN:
                if len(self._active_permits) >= self.config.max_half_open_probes:
                    return False, CircuitAdmission.REJECTED, None
                return True, CircuitAdmission.PROBE, self._new_permit(CircuitAdmission.PROBE)

            percentage = self.config.recovery_stage_percentages[self._recovery_stage_index or 0]
            self._recovery_sequence = (self._recovery_sequence + 1) % 100
            if self._recovery_sequence >= percentage:
                return False, CircuitAdmission.REJECTED, None
            permit = self._new_permit(CircuitAdmission.RECOVERY, self._recovery_stage_index)
            return True, CircuitAdmission.RECOVERY, permit

    def complete(
        self,
        permit: CircuitPermit,
        outcome: CircuitOutcome,
        evidence: CircuitEvidence,
    ) -> tuple[CircuitState, bool]:
        """Release a permit exactly once and apply probe or stage evidence.

        Returns the new state and whether a new recovery stage just started,
        so the caller can reset the route's stage counters.
        """

        now = time.monotonic()
        with self._lock:
            active = self._active_permits.pop(permit.token, None)
            if active is None:
                return self.state, False
            if active.admission == CircuitAdmission.PROBE:
                stage_started = self._complete_probe(outcome, now)
            else:
                stage_started = self._complete_recovery(active, outcome, evidence, now)
            return self.state, stage_started

    def describe(self) -> CircuitDescription:
        """Return a consistent read-only view of the circuit, for monitoring.

        Takes the circuit lock briefly and never changes state. Not called on
        the request path.
        """

        now = time.monotonic()
        with self._lock:
            stage = self._recovery_stage_index
            in_recovery = self.state == CircuitState.RECOVERY and stage is not None
            return CircuitDescription(
                state=self.state,
                active_permits=len(self._active_permits),
                backoff_attempt=self._backoff_attempt,
                half_open_successes=self._half_open_successes,
                recovery_stage_index=stage if in_recovery else None,
                recovery_percentage=(
                    self.config.recovery_stage_percentages[stage] if in_recovery else None
                ),
                seconds_until_probe=(
                    max(0.0, self._next_probe_at - now) if self.state == CircuitState.OPEN else None
                ),
            )

    def _should_open(self, evidence: CircuitEvidence) -> bool:
        config = self.config
        return (
            evidence.stable_eligible_count >= config.stable_min_eligible_requests
            and evidence.stable_failure_rate_percent >= config.stable_open_error_percent
        ) or (
            evidence.fast_eligible_count >= config.fast_min_eligible_requests
            and evidence.fast_failure_rate_percent >= config.fast_open_error_percent
        )

    def _complete_probe(self, outcome: CircuitOutcome, now: float) -> bool:
        if outcome == CircuitOutcome.FAILURE:
            self._open(now, grow_backoff=True)
            return False
        if outcome == CircuitOutcome.NEUTRAL:
            self._schedule_probe(now, grow_backoff=False)
            self.state = CircuitState.OPEN
            return False
        self._half_open_successes += 1
        if self._half_open_successes < self.config.half_open_successes_required:
            self._schedule_probe(now, grow_backoff=False)
            self.state = CircuitState.OPEN
            return False
        self._start_stage(0, now)
        self.state = CircuitState.RECOVERY
        return True

    def _complete_recovery(
        self,
        permit: CircuitPermit,
        outcome: CircuitOutcome,
        evidence: CircuitEvidence,
        now: float,
    ) -> bool:
        if permit.recovery_stage_index != self._recovery_stage_index:
            return False
        if outcome == CircuitOutcome.FAILURE:
            self._open(now, grow_backoff=True)
            return False
        config = self.config
        stage_ready = (
            now - self._recovery_stage_started_at >= config.recovery_stage_min_seconds
            and evidence.stage_eligible_count >= config.recovery_stage_min_requests
            and evidence.stage_failure_rate_percent <= config.recovery_stage_max_error_percent
        )
        if not stage_ready:
            return False
        if self._recovery_stage_index == len(config.recovery_stage_percentages) - 1:
            self._backoff_attempt = 0
            self._half_open_successes = 0
            self._recovery_stage_index = None
            self.state = CircuitState.CLOSED
            return False
        self._start_stage((self._recovery_stage_index or 0) + 1, now)
        return True

    def _start_stage(self, index: int, now: float) -> None:
        self._recovery_stage_index = index
        self._recovery_stage_started_at = now
        self._recovery_sequence = 0

    def _new_permit(
        self,
        admission: CircuitAdmission,
        stage_index: Optional[int] = None,
    ) -> CircuitPermit:
        permit = CircuitPermit(self._next_token, admission, stage_index)
        self._next_token += 1
        self._active_permits[permit.token] = permit
        return permit

    def _open(self, now: float, *, grow_backoff: bool) -> None:
        self._active_permits.clear()
        self._half_open_successes = 0
        self._recovery_stage_index = None
        self._schedule_probe(now, grow_backoff=grow_backoff)
        self.state = CircuitState.OPEN

    def _schedule_probe(self, now: float, *, grow_backoff: bool) -> None:
        delay = min(
            self.config.maximum_probe_backoff_seconds,
            self.config.initial_probe_backoff_seconds
            * (self.config.backoff_multiplier ** self._backoff_attempt),
        )
        if grow_backoff:
            self._backoff_attempt += 1
        self._next_probe_at = now + delay
