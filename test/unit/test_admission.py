from adaptive.admission.circuit import RouteCircuitBreaker
from adaptive.admission.engine import AdmissionEngine
from adaptive.admission.estimator import Estimate, estimate_execution_time
from adaptive.admission.models import (
    AdmissionReason,
    CircuitAdmission,
    CircuitEvidence,
    CircuitPermit,
    CircuitState,
)
from adaptive.admission.outcomes import CircuitOutcome, classify_http_outcome
from adaptive.configuration.admission import AdmissionConfig, CircuitConfig
from adaptive.metrics.control import RouteControlSnapshot
from adaptive.runtime.state import ApplicationState
from adaptive.system.models import SystemMetricsSnapshot


def system(cpu=10, pool=0.0, fd=None):
    return SystemMetricsSnapshot(cpu_percent=cpu, thread_pool_usage=pool, fd_usage_percent=fd)


def route(samples=5, p95=20, db_error_rate=0.0, external_error_rate=0.0, cpu=False, db=False, optional_ms=0.0):
    return RouteControlSnapshot(
        sample_size=samples,
        p95_latency_ms=p95,
        optional_ms_per_request=optional_ms,
        cpu_heavy=cpu,
        uses_database=db or db_error_rate > 0,
        database_error_rate=db_error_rate,
        external_error_rate=external_error_rate,
    )


def evidence(eligible=0, failures=0, fast_eligible=0, fast_failures=0, stage_eligible=0, stage_failures=0):
    return CircuitEvidence(
        stable_eligible_count=eligible,
        stable_failure_rate_percent=(failures / eligible * 100 if eligible else 0),
        fast_eligible_count=fast_eligible,
        fast_failure_rate_percent=(fast_failures / fast_eligible * 100 if fast_eligible else 0),
        stage_eligible_count=stage_eligible,
        stage_failure_rate_percent=(stage_failures / stage_eligible * 100 if stage_eligible else 0),
    )


def admit_until_allowed(circuit, ev):
    for _ in range(200):
        allowed, admission, permit = circuit.admit(ev)
        if allowed:
            return admission, permit
    raise AssertionError("circuit never admitted a request")


# ---------------------------------------------------------------- estimator


CFG = AdmissionConfig(min_samples_for_prediction=5)


def full(route_snapshot, system_snapshot):
    return estimate_execution_time(route_snapshot, system_snapshot, CFG).full_ms


def test_estimator_cold_start_baseline_and_clamp():
    assert full(None, system()) == 10
    assert full(route(samples=4), system(cpu=100)) == 10
    assert full(route(p95=20), system()) == 20
    assert full(route(p95=50000, cpu=True), system(cpu=100)) == 60000


def test_cpu_pressure_applies_only_to_cpu_heavy_routes():
    assert full(route(p95=20, cpu=True), system(cpu=85)) == 30
    assert full(route(p95=20), system(cpu=85)) == 20
    assert full(route(p95=20, cpu=True), system(cpu=70)) == 20


def test_database_penalties_use_error_ratio_and_thread_pool_saturation():
    assert full(route(p95=20, db_error_rate=0.5), system()) == 50
    assert full(route(p95=20, db_error_rate=1.0), system()) == 60  # capped at +2
    assert full(route(p95=20, db=True), system(pool=0.9)) == 30
    assert full(route(p95=20, db=True), system(pool=0.8)) == 20
    assert full(route(p95=20), system(pool=1.0)) == 20  # no DB, no pool penalty


def test_external_penalty_is_proportional_and_capped():
    assert full(route(p95=20, external_error_rate=0.1), system()) == 26
    assert full(route(p95=20, external_error_rate=1.0), system()) == 60


def test_degraded_estimate_removes_optional_time_before_penalties():
    assert estimate_execution_time(route(p95=100, optional_ms=60), system(), CFG) == Estimate(100, 40)
    assert estimate_execution_time(route(p95=100, optional_ms=60, db_error_rate=0.5), system(), CFG) == Estimate(250, 100)
    assert estimate_execution_time(route(p95=100, optional_ms=500), system(), CFG).degraded_ms == 0.1
    assert estimate_execution_time(route(samples=1, optional_ms=60), system(), CFG) == Estimate(10, 10)


# ------------------------------------------------------------- degradation


def engine_with_optional_route(optional_ms=60.0, **config):
    """Route whose FULL requests take 100 ms, of which ``optional_ms`` is optional work."""

    state = ApplicationState()
    engine = AdmissionEngine(state, AdmissionConfig(min_samples_for_prediction=5, **config))
    tracker = state.get_or_create_route_tracker("GET /a")
    for _ in range(10):
        tracker.record_completion(100, CircuitOutcome.SUCCESS, optional_ms=optional_ms)
    return state, engine


def with_deadline(ms):
    return {"headers": [(b"x-request-deadline-ms", str(ms).encode())]}


def test_full_when_the_full_estimate_fits():
    _, engine = engine_with_optional_route()
    decision = engine.evaluate(with_deadline(150), "GET /a")
    assert decision.accepted and not decision.degraded and decision.estimated_duration_ms == 100


def test_degraded_when_only_the_estimate_without_optional_work_fits():
    _, engine = engine_with_optional_route()
    decision = engine.evaluate(with_deadline(60), "GET /a")
    assert decision.accepted and decision.degraded
    assert decision.reason == AdmissionReason.ACCEPTED and decision.estimated_duration_ms == 40


def test_rejected_when_even_the_degraded_estimate_misses_the_deadline():
    _, engine = engine_with_optional_route()
    decision = engine.evaluate(with_deadline(30), "GET /a")
    assert not decision.accepted and decision.reason == AdmissionReason.DEADLINE_EXCEEDED
    assert decision.estimated_duration_ms == 40


def test_route_without_optional_work_is_never_degraded():
    _, engine = engine_with_optional_route(optional_ms=0.0)
    assert engine.evaluate(with_deadline(60), "GET /a").reason == AdmissionReason.DEADLINE_EXCEEDED
    state, engine = engine_with_optional_route(optional_ms=0.0)
    state.update_system_snapshot(system(cpu=80))
    decision = engine.evaluate(with_deadline(1000), "GET /a")
    assert decision.accepted and not decision.degraded


def test_soft_load_limits_degrade_before_any_deadline_risk():
    state, engine = engine_with_optional_route()
    state.update_system_snapshot(system(cpu=75))
    assert engine.evaluate(with_deadline(1000), "GET /a").degraded
    state.update_system_snapshot(system(pool=0.85))
    assert engine.evaluate(with_deadline(1000), "GET /a").degraded
    state.update_system_snapshot(system(cpu=69, pool=0.79))
    assert not engine.evaluate(with_deadline(1000), "GET /a").degraded


def test_hard_load_limit_still_rejects_even_with_optional_work():
    state, engine = engine_with_optional_route()
    state.update_system_snapshot(system(cpu=95))
    assert engine.evaluate(with_deadline(1000), "GET /a").reason == AdmissionReason.SYSTEM_OVERLOADED


def test_admission_config_validates_degradation_limits():
    import pytest

    for kwargs in (
        {"degrade_cpu_percent": 95, "emergency_cpu_percent": 90},
        {"degrade_cpu_percent": 0},
        {"degrade_thread_pool_usage": 0},
        {"default_deadline_ms": 0},
        {"min_samples_for_prediction": 0},
    ):
        with pytest.raises(ValueError):
            AdmissionConfig(**kwargs)


def test_outcome_classifier_is_consistent():
    assert classify_http_outcome(200) == CircuitOutcome.SUCCESS
    assert classify_http_outcome(404) == CircuitOutcome.NEUTRAL
    assert classify_http_outcome(500) == CircuitOutcome.FAILURE
    assert classify_http_outcome(200, raised_exception=True) == CircuitOutcome.FAILURE
    assert classify_http_outcome(None, cancelled=True) == CircuitOutcome.NEUTRAL


# ------------------------------------------------------------------ circuit


def test_circuit_opens_on_stable_evidence_only_when_qualified(monkeypatch):
    clock = [100.0]
    monkeypatch.setattr("adaptive.admission.circuit.time.monotonic", lambda: clock[0])
    circuit = RouteCircuitBreaker(CircuitConfig(stable_min_eligible_requests=20, fast_min_eligible_requests=10))

    assert circuit.admit(evidence(eligible=5, failures=5))[0]
    allowed, _, _ = circuit.admit(evidence(eligible=20, failures=10))
    assert not allowed and circuit.state == CircuitState.OPEN

    clock[0] = 101.0
    allowed, admission, permit = circuit.admit(evidence())
    assert allowed and admission == CircuitAdmission.PROBE and permit is not None


def test_circuit_opens_on_fast_evidence():
    circuit = RouteCircuitBreaker(CircuitConfig(fast_min_eligible_requests=10, fast_open_error_percent=70))
    assert circuit.admit(evidence(fast_eligible=10, fast_failures=6))[0]
    assert not circuit.admit(evidence(fast_eligible=10, fast_failures=7))[0]
    assert circuit.state == CircuitState.OPEN


def test_probe_success_enters_recovery_and_failure_reopens(monkeypatch):
    clock = [100.0]
    monkeypatch.setattr("adaptive.admission.circuit.time.monotonic", lambda: clock[0])
    circuit = RouteCircuitBreaker(CircuitConfig(half_open_successes_required=2, initial_probe_backoff_seconds=1))
    circuit.admit(evidence(eligible=20, failures=20))

    for success_number in range(2):
        clock[0] += 1
        allowed, _, permit = circuit.admit(evidence())
        assert allowed and permit is not None
        state, stage_started = circuit.complete(permit, CircuitOutcome.SUCCESS, evidence())
        assert stage_started == (success_number == 1)
        if success_number == 0:
            assert state == CircuitState.OPEN
    assert circuit.state == CircuitState.RECOVERY

    _, permit = admit_until_allowed(circuit, evidence())
    circuit.complete(permit, CircuitOutcome.FAILURE, evidence())
    assert circuit.state == CircuitState.OPEN


def test_unknown_or_repeated_permit_is_ignored():
    circuit = RouteCircuitBreaker(CircuitConfig())
    stray = CircuitPermit(token=99, admission=CircuitAdmission.PROBE)
    assert circuit.complete(stray, CircuitOutcome.FAILURE, evidence()) == (CircuitState.CLOSED, False)


def test_recovery_stage_advances_only_with_enough_stage_evidence(monkeypatch):
    clock = [100.0]
    monkeypatch.setattr("adaptive.admission.circuit.time.monotonic", lambda: clock[0])
    config = CircuitConfig(
        half_open_successes_required=1,
        recovery_stage_percentages=(50, 80),
        recovery_stage_min_requests=3,
        recovery_stage_min_seconds=1.0,
    )
    circuit = RouteCircuitBreaker(config)
    circuit.admit(evidence(eligible=20, failures=20))
    clock[0] += 1
    _, _, probe = circuit.admit(evidence())
    circuit.complete(probe, CircuitOutcome.SUCCESS, evidence())
    assert circuit._recovery_stage_index == 0

    clock[0] += 2
    _, permit = admit_until_allowed(circuit, evidence())
    assert circuit.complete(permit, CircuitOutcome.SUCCESS, evidence(stage_eligible=2)) == (CircuitState.RECOVERY, False)
    assert circuit._recovery_stage_index == 0

    _, permit = admit_until_allowed(circuit, evidence())
    assert circuit.complete(permit, CircuitOutcome.SUCCESS, evidence(stage_eligible=3)) == (CircuitState.RECOVERY, True)
    assert circuit._recovery_stage_index == 1

    clock[0] += 2
    _, permit = admit_until_allowed(circuit, evidence())
    assert circuit.complete(permit, CircuitOutcome.SUCCESS, evidence(stage_eligible=3)) == (CircuitState.CLOSED, False)


# ------------------------------------------------------------------- engine


def test_without_header_or_default_there_is_no_deadline():
    engine = AdmissionEngine(ApplicationState(), AdmissionConfig())
    assert engine.extract_deadline_ms({"headers": []}) is None
    assert engine.extract_deadline_ms({"headers": [(b"x-timeout-ms", b"nan")]}) is None


def test_requests_without_a_deadline_are_never_rejected_for_time():
    state, engine = engine_with_optional_route()
    engine = AdmissionEngine(state, AdmissionConfig(min_samples_for_prediction=5))
    decision = engine.evaluate({"headers": []}, "GET /a")
    assert decision.accepted and not decision.degraded and decision.remaining_deadline_ms is None
    state.update_system_snapshot(system(cpu=75))  # load can still degrade them
    assert engine.evaluate({"headers": []}, "GET /a").degraded


def test_deadline_header_validation_and_precedence():
    engine = AdmissionEngine(ApplicationState(), AdmissionConfig(default_deadline_ms=999))
    assert engine.extract_deadline_ms({"headers": []}) == 999
    assert engine.extract_deadline_ms({"headers": [(b"x-timeout-ms", b"22")]}) == 22
    assert engine.extract_deadline_ms({"headers": [(b"x-request-deadline-ms", b"nan")]}) == 999
    assert engine.extract_deadline_ms({"headers": [(b"x-request-deadline-ms", b"-1")]}) == 999
    assert engine.extract_deadline_ms({"headers": [(b"x-request-deadline-ms", b"abc"), (b"x-timeout-ms", b"7")]}) == 7
    assert engine.extract_deadline_ms({"headers": [(b"x-timeout-ms", b"7"), (b"x-request-deadline-ms", b"5")]}) == 5
    assert engine.extract_deadline_ms({"headers": [(b"x-timeout-ms", b"7"), (b"x-timeout-ms", b"9")]}) == 7


def test_admission_engine_preserves_system_and_deadline_priority(monkeypatch):
    state = ApplicationState()
    engine = AdmissionEngine(state, AdmissionConfig(emergency_cpu_percent=90, default_deadline_ms=100))
    state.update_system_snapshot(system(cpu=90))
    assert engine.evaluate({"headers": []}, "GET /a").reason == AdmissionReason.SYSTEM_OVERLOADED
    state.update_system_snapshot(system(fd=90))
    assert engine.evaluate({"headers": []}, "GET /a").reason == AdmissionReason.SYSTEM_OVERLOADED
    state.update_system_snapshot(system(fd=89.9))
    assert engine.evaluate({"headers": []}, "GET /a").reason == AdmissionReason.ACCEPTED

    state.update_system_snapshot(system())
    monkeypatch.setattr("adaptive.admission.engine.estimate_execution_time", lambda *args: Estimate(101, 101))
    assert engine.evaluate({"headers": []}, "GET /a").reason == AdmissionReason.DEADLINE_EXCEEDED
    monkeypatch.setattr("adaptive.admission.engine.estimate_execution_time", lambda *args: Estimate(100, 100))
    assert engine.evaluate({"headers": []}, "GET /a").reason == AdmissionReason.ACCEPTED


def test_admission_reads_route_state_once_per_request(monkeypatch):
    state = ApplicationState()
    tracker = state.get_or_create_route_tracker("GET /a")
    tracker.record_completion(10, CircuitOutcome.SUCCESS)
    state.get_or_create_route_tracker("GET /b").record_completion(10, CircuitOutcome.SUCCESS)
    reads = []
    original = type(tracker).control_view

    def counting(self):
        reads.append(self)
        return original(self)

    monkeypatch.setattr(type(tracker), "control_view", counting)
    assert AdmissionEngine(state, AdmissionConfig()).evaluate({"headers": []}, "GET /a").accepted
    assert reads == [tracker]  # one read, only of the requested route

def test_closed_circuit_admission_takes_no_lock():
    class NoLock:
        def __enter__(self):
            raise AssertionError("closed fast path must not lock")

        def __exit__(self, *args):
            return False

    circuit = RouteCircuitBreaker(CircuitConfig())
    circuit._lock = NoLock()
    assert circuit.admit(evidence(eligible=100, failures=1)) == (True, CircuitAdmission.NORMAL, None)


def test_engine_resets_stage_evidence_when_recovery_stage_starts(monkeypatch):
    clock = [100.0]
    monkeypatch.setattr("adaptive.admission.circuit.time.monotonic", lambda: clock[0])
    state = ApplicationState()
    engine = AdmissionEngine(state, AdmissionConfig(circuit=CircuitConfig(half_open_successes_required=1)))
    tracker = state.get_or_create_route_tracker("GET /a")
    for _ in range(5):
        tracker.record_completion(10, CircuitOutcome.FAILURE)
    assert tracker.circuit_evidence().stage_eligible_count == 5

    circuit = engine.get_or_create_circuit("GET /a")
    circuit.admit(evidence(eligible=20, failures=20))
    clock[0] += 1
    decision = engine.evaluate({"headers": []}, "GET /a")
    assert decision.circuit_permit is not None

    assert engine.complete_circuit_request("GET /a", decision.circuit_permit, CircuitOutcome.SUCCESS) == CircuitState.RECOVERY
    assert tracker.circuit_evidence().stage_eligible_count == 0
