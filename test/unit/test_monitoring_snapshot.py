import json
import os

import pytest

from adaptive import Adaptive
from adaptive.admission.models import CircuitEvidence
from adaptive.admission.outcomes import CircuitOutcome
from adaptive.instrumentation.types import ResourceType, ResourceUsage
from adaptive.monitoring.encoding import snapshot_to_json_bytes, snapshot_to_json_dict
from adaptive.monitoring.snapshot import SNAPSHOT_SCHEMA_VERSION, SnapshotProvider, build_snapshot
from adaptive.system.models import SystemMetricsSnapshot


def populated_adaptive():
    adaptive = Adaptive()
    adaptive.state.update_system_snapshot(
        SystemMetricsSnapshot(cpu_percent=42.5, thread_pool_usage=0.25, fd_usage_percent=None)
    )
    tracker = adaptive.state.get_or_create_route_tracker("GET /users/{user_id}")
    usage = {ResourceType.DATABASE: ResourceUsage(2, 1), ResourceType.CPU: ResourceUsage(1, 0)}
    for _ in range(10):
        tracker.record_completion(20.0, CircuitOutcome.SUCCESS, usage, optional_ms=5.0)
    tracker.record_completion(30.0, CircuitOutcome.FAILURE)
    adaptive.admission_engine.get_or_create_circuit("GET /users/{user_id}")
    # Known only to the circuit: evaluated but every request rejected.
    adaptive.admission_engine.get_or_create_circuit("POST /orders").admit(
        CircuitEvidence(stable_eligible_count=50, stable_failure_rate_percent=100)
    )
    # Known only to the tracker: never evaluated by admission.
    adaptive.state.get_or_create_route_tracker("GET /health").record_completion(1.0, CircuitOutcome.SUCCESS)
    return adaptive


def test_snapshot_contains_every_part_of_the_library_state(monkeypatch):
    monkeypatch.setattr("adaptive.metrics.tracker.time.monotonic", lambda: 1000.0)  # no decay between reads
    adaptive = populated_adaptive()
    snapshot = build_snapshot(adaptive)

    assert snapshot.schema_version == SNAPSHOT_SCHEMA_VERSION
    assert snapshot.process.pid == os.getpid()
    assert snapshot.system.cpu_percent == 42.5 and snapshot.system.fd_usage_percent is None
    assert [route.route for route in snapshot.routes] == ["GET /health", "GET /users/{user_id}", "POST /orders"]

    users = snapshot.routes[1]
    control, evidence = adaptive.state.get_route_tracker_if_exists("GET /users/{user_id}").control_view()
    assert users.learning.sample_size == pytest.approx(control.sample_size, rel=1e-3)
    assert users.learning.p95_latency_ms == control.p95_latency_ms
    assert users.learning.optional_ms_per_request == pytest.approx(control.optional_ms_per_request)
    assert users.learning.has_optional_work and users.learning.cpu_heavy and users.learning.uses_database
    assert users.learning.database_error_rate == pytest.approx(0.5)
    assert users.evidence.stage_eligible_count == evidence.stage_eligible_count == 11
    assert users.evidence.stable_failure_rate_percent == pytest.approx(evidence.stable_failure_rate_percent, rel=1e-3)
    assert users.circuit.state == "CLOSED"

    orders = snapshot.routes[2]
    assert orders.learning is None and orders.evidence is None
    assert orders.circuit.state == "OPEN" and orders.circuit.seconds_until_probe > 0

    health = snapshot.routes[0]
    assert health.circuit is None and health.learning.sample_size == pytest.approx(1, rel=1e-3)


def test_empty_library_produces_an_empty_route_list():
    snapshot = build_snapshot(Adaptive())
    assert snapshot.routes == ()
    assert snapshot.system.cpu_percent == 0.0


def test_json_contains_every_field_and_omits_absent_values():
    data = snapshot_to_json_dict(build_snapshot(populated_adaptive()))
    assert json.loads(json.dumps(data)) == data
    assert set(data) == {"schema_version", "generated_at_unix", "process", "system", "routes"}
    assert "fd_usage_percent" not in data["system"]
    assert set(data["routes"][1]) == {"route", "learning", "evidence", "circuit"}
    assert set(data["routes"][1]["learning"]) == {
        "sample_size", "p95_latency_ms", "optional_ms_per_request", "has_optional_work",
        "cpu_heavy", "uses_database", "database_error_rate", "external_error_rate",
    }
    assert set(data["routes"][1]["circuit"]) == {"state", "active_permits", "backoff_attempt", "half_open_successes"}
    assert "seconds_until_probe" in data["routes"][2]["circuit"]
    assert set(data["routes"][2]) == {"route", "circuit"}
    assert json.loads(snapshot_to_json_bytes(build_snapshot(Adaptive())))["routes"] == []


def test_provider_caches_within_the_ttl():
    now = [0.0]
    provider = SnapshotProvider(Adaptive(), 0.25, clock=lambda: now[0])
    first = provider.get()
    now[0] = 0.2
    assert provider.get() is first
    now[0] = 0.25
    second = provider.get()
    assert second is not first
    assert second.process.monitor_started_at_unix == first.process.monitor_started_at_unix


def test_provider_with_zero_ttl_always_rebuilds():
    provider = SnapshotProvider(Adaptive(), 0.0)
    assert provider.get() is not provider.get()
