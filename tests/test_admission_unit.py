import pytest
from adaptive.admission.config import AdmissionConfig
from adaptive.admission.models import CircuitState
from adaptive.admission.estimator import estimate_execution_time
from adaptive.admission.circuit import RouteCircuitBreaker
from adaptive.monitoring.models import MetricsSnapshot
from adaptive.monitoring.route_metrics import RouteSnapshot, RouteTracker


def make_dummy_system(cpu=10.0, lag=0.0) -> MetricsSnapshot:
    return MetricsSnapshot(
        cpu_percent=cpu,
        memory_rss_mb=50.0,
        threads_count=2,
        open_file_descriptors=10,
        event_loop_lag_ms=lag,
        in_flight_requests=0,
        timestamp=1000.0,
        routes={}
    )


def test_estimator_cold_start():
    config = AdmissionConfig(min_samples_for_prediction=5)
    system = make_dummy_system()
    # No snapshot exists yet
    est = estimate_execution_time(None, system, config)
    assert est == 10.0  # Cold start default


def test_estimator_queuing_delay():
    config = AdmissionConfig(min_samples_for_prediction=5)
    system = make_dummy_system()

    # Create a route with 10 requests completed at 20ms baseline
    tracker = RouteTracker()
    for _ in range(10):
        tracker.record_completion(duration_ms=20.0, status_code=200, executions=[])
    
    # Artificially set 5 requests in flight
    tracker.in_flight = 5
    snapshot = tracker.to_snapshot()

    # Baseline P95 is 20ms.
    # With 5 in-flight requests and RPS >= 1.0, Little's Law queues extra delay
    est = estimate_execution_time(snapshot, system, config)
    assert est > 20.0  # Queuing delay must inflate prediction


def test_estimator_cpu_pressure_penalty():
    config = AdmissionConfig(min_samples_for_prediction=5)
    normal_system = make_dummy_system(cpu=15.0)
    overloaded_system = make_dummy_system(cpu=95.0, lag=30.0)

    tracker = RouteTracker()
    for _ in range(10):
        tracker.record_completion(duration_ms=50.0, status_code=200, executions=[])
    snapshot = tracker.to_snapshot()

    est_normal = estimate_execution_time(snapshot, normal_system, config)
    est_overloaded = estimate_execution_time(snapshot, overloaded_system, config)

    # Overloaded CPU and lag must increase the estimated duration
    assert est_overloaded > est_normal * 1.5


def test_circuit_breaker_transitions_and_healing():
    config = AdmissionConfig(
        circuit_shedding_error_rate=50.0,
        consecutive_probes_to_heal=3,
        probe_percentage=0.5  # 50% for test determinism
    )
    cb = RouteCircuitBreaker(route_key="GET /test", config=config)

    # 1. Healthy route
    tracker = RouteTracker()
    for _ in range(10):
        tracker.record_completion(10.0, 200, [])
    assert cb.evaluate_state(tracker.to_snapshot()) == CircuitState.HEALTHY

    # 2. Outage: 8 out of 10 requests fail (80% error rate)
    for _ in range(12):
        tracker.record_completion(10.0, 500, [])
    assert cb.evaluate_state(tracker.to_snapshot()) == CircuitState.SHEDDING

    # 3. Simulate recovery through successful probes
    cb.record_probe_result(success=True)
    cb.record_probe_result(success=True)
    assert cb.state == CircuitState.SHEDDING  # Needs 3 consecutive probes

    cb.record_probe_result(success=True)
    assert cb.state == CircuitState.HEALTHY   # Healed automatically!