"""The gRPC and HTTP representations must carry identical content."""

import pytest

pytest.importorskip("grpc")

from google.protobuf.json_format import MessageToDict  # noqa: E402

from adaptive import Adaptive  # noqa: E402
from adaptive.admission.models import CircuitEvidence  # noqa: E402
from adaptive.admission.outcomes import CircuitOutcome  # noqa: E402
from adaptive.instrumentation.types import ResourceType, ResourceUsage  # noqa: E402
from adaptive.monitoring.encoding import snapshot_to_json_dict  # noqa: E402
from adaptive.monitoring.grpc_server import snapshot_to_proto  # noqa: E402
from adaptive.monitoring.proto import monitoring_pb2  # noqa: E402
from adaptive.monitoring.snapshot import build_snapshot  # noqa: E402
from adaptive.system.models import SystemMetricsSnapshot  # noqa: E402


def proto_as_dict(message):
    return MessageToDict(
        message,
        preserving_proto_field_name=True,
        always_print_fields_with_no_presence=True,
    )


def snapshot_with(fd_usage_percent):
    adaptive = Adaptive()
    adaptive.state.update_system_snapshot(
        SystemMetricsSnapshot(cpu_percent=12.5, thread_pool_usage=0.5, fd_usage_percent=fd_usage_percent)
    )
    tracker = adaptive.state.get_or_create_route_tracker("GET /a")
    tracker.record_completion(15.0, CircuitOutcome.SUCCESS, {ResourceType.EXTERNAL: ResourceUsage(1, 1)}, optional_ms=3)
    adaptive.admission_engine.get_or_create_circuit("GET /a")
    adaptive.admission_engine.get_or_create_circuit("GET /b").admit(
        CircuitEvidence(stable_eligible_count=50, stable_failure_rate_percent=100)
    )
    adaptive.state.get_or_create_route_tracker("GET /c")  # tracked, never evaluated, all-zero learning
    return build_snapshot(adaptive)


@pytest.mark.parametrize("fd_usage_percent", [None, 37.5])
def test_proto_and_json_have_identical_content(fd_usage_percent):
    snapshot = snapshot_with(fd_usage_percent)
    assert proto_as_dict(snapshot_to_proto(snapshot)) == snapshot_to_json_dict(snapshot)


def test_absent_values_are_absent_in_protobuf():
    message = snapshot_to_proto(snapshot_with(None))
    assert not message.system.HasField("fd_usage_percent")
    route_a, route_b, route_c = message.routes
    assert route_a.HasField("circuit") and not route_a.circuit.HasField("seconds_until_probe")
    assert not route_b.HasField("learning") and not route_b.HasField("evidence")
    assert route_b.circuit.state == "OPEN" and route_b.circuit.HasField("seconds_until_probe")
    assert not route_c.HasField("circuit")
    assert route_c.HasField("learning") and route_c.HasField("evidence")  # present even when all zero


def test_protobuf_round_trips_through_bytes():
    message = snapshot_to_proto(snapshot_with(1.0))
    decoded = monitoring_pb2.Snapshot.FromString(message.SerializeToString())
    assert decoded == message
