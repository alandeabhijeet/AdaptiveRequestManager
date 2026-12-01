"""Read-only introspection used by the optional monitoring module."""

import pytest

from adaptive.admission.circuit import RouteCircuitBreaker
from adaptive.admission.engine import AdmissionEngine
from adaptive.admission.models import CircuitEvidence, CircuitState
from adaptive.admission.outcomes import CircuitOutcome
from adaptive.configuration.admission import AdmissionConfig, CircuitConfig
from adaptive.runtime.state import ApplicationState

FAILING = CircuitEvidence(stable_eligible_count=50, stable_failure_rate_percent=100.0)
HEALTHY = CircuitEvidence()


@pytest.fixture()
def clock(monkeypatch):
    now = [100.0]
    monkeypatch.setattr("adaptive.admission.circuit.time.monotonic", lambda: now[0])
    return now


def test_route_trackers_returns_a_point_in_time_copy():
    state = ApplicationState()
    first = state.get_or_create_route_tracker("GET /a")
    copy = state.route_trackers()
    state.get_or_create_route_tracker("GET /b")
    assert copy == (("GET /a", first),)
    assert [key for key, _ in state.route_trackers()] == ["GET /a", "GET /b"]


def test_circuits_returns_a_point_in_time_copy():
    engine = AdmissionEngine(ApplicationState(), AdmissionConfig())
    circuit = engine.get_or_create_circuit("GET /a")
    copy = engine.circuits()
    engine.get_or_create_circuit("GET /b")
    assert copy == (("GET /a", circuit),)
    assert len(engine.circuits()) == 2


def test_describe_closed_circuit():
    description = RouteCircuitBreaker(CircuitConfig()).describe()
    assert description.state == CircuitState.CLOSED
    assert description.active_permits == 0
    assert description.backoff_attempt == 0
    assert description.recovery_stage_index is None
    assert description.recovery_percentage is None
    assert description.seconds_until_probe is None


def test_describe_open_circuit_reports_time_until_probe(clock):
    circuit = RouteCircuitBreaker(CircuitConfig(initial_probe_backoff_seconds=2.0))
    assert not circuit.admit(FAILING)[0]
    clock[0] += 0.5
    description = circuit.describe()
    assert description.state == CircuitState.OPEN
    assert description.seconds_until_probe == pytest.approx(1.5)
    clock[0] += 10
    assert circuit.describe().seconds_until_probe == 0.0


def test_describe_half_open_and_recovery(clock):
    circuit = RouteCircuitBreaker(
        CircuitConfig(half_open_successes_required=1, recovery_stage_percentages=(20, 60))
    )
    circuit.admit(FAILING)
    clock[0] += 5
    allowed, _, permit = circuit.admit(HEALTHY)
    assert allowed
    half_open = circuit.describe()
    assert half_open.state == CircuitState.HALF_OPEN and half_open.active_permits == 1
    assert half_open.seconds_until_probe is None

    circuit.complete(permit, CircuitOutcome.SUCCESS, HEALTHY)
    recovering = circuit.describe()
    assert recovering.state == CircuitState.RECOVERY
    assert recovering.recovery_stage_index == 0 and recovering.recovery_percentage == 20
    assert recovering.half_open_successes == 1


def test_describe_never_changes_the_circuit(clock):
    circuit = RouteCircuitBreaker(CircuitConfig())
    circuit.admit(FAILING)
    before = circuit.describe()
    for _ in range(5):
        circuit.describe()
    assert circuit.describe() == before
    assert circuit.state == CircuitState.OPEN
