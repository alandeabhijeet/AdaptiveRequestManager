"""HTTP/JSON vs gRPC/protobuf for the monitoring snapshot.

Both servers run in this process on loopback with the snapshot cached, so the
measurement is encoding plus transport, not snapshot building (measured
separately). Run with:

    pytest test/performance/test_monitoring_protocols.py -s
"""

import asyncio
import statistics
import time

import pytest

grpc = pytest.importorskip("grpc")
httpx = pytest.importorskip("httpx")

from adaptive import Adaptive  # noqa: E402
from adaptive.admission.outcomes import CircuitOutcome  # noqa: E402
from adaptive.instrumentation.types import ResourceType, ResourceUsage  # noqa: E402
from adaptive.monitoring import Monitoring, MonitoringConfig  # noqa: E402
from adaptive.monitoring.encoding import snapshot_to_json_bytes  # noqa: E402
from adaptive.monitoring.grpc_server import snapshot_to_proto  # noqa: E402
from adaptive.monitoring.proto import monitoring_pb2, monitoring_pb2_grpc  # noqa: E402
from adaptive.monitoring.snapshot import build_snapshot  # noqa: E402

pytestmark = [pytest.mark.benchmark, pytest.mark.slow]

TOKEN = "benchmark-monitoring-token-0123456789abcdef"
ROUNDS = 3
REQUESTS_PER_ROUND = 60
STREAM_UPDATES = 20
# Loose regression limits (ms); real values are printed.
MAX_REQUEST_MS = 50.0
MAX_BUILD_MS = 50.0


def populated(route_count):
    adaptive = Adaptive()
    usage = {ResourceType.DATABASE: ResourceUsage(2, 0), ResourceType.EXTERNAL: ResourceUsage(1, 0)}
    for index in range(route_count):
        key = f"GET /svc{index}/items/{{item_id}}"
        tracker = adaptive.state.get_or_create_route_tracker(key)
        for _ in range(20):
            tracker.record_completion(12.5, CircuitOutcome.SUCCESS, usage, optional_ms=2.0)
        adaptive.admission_engine.get_or_create_circuit(key)
    return adaptive


def median_ms(samples):
    return statistics.median(samples) * 1000.0


def timed(function, repeat=200):
    started = time.perf_counter()
    for _ in range(repeat):
        function()
    return (time.perf_counter() - started) / repeat


async def measure(route_count):
    adaptive = populated(route_count)
    snapshot = build_snapshot(adaptive)
    result = {
        "build_ms": timed(lambda: build_snapshot(adaptive), 20) * 1000.0,
        "json_encode_ms": timed(lambda: snapshot_to_json_bytes(snapshot), 50) * 1000.0,
        "proto_encode_ms": timed(lambda: snapshot_to_proto(snapshot).SerializeToString(), 50) * 1000.0,
        "json_bytes": len(snapshot_to_json_bytes(snapshot)),
        "proto_bytes": len(snapshot_to_proto(snapshot).SerializeToString()),
    }

    config = MonitoringConfig(
        TOKEN, http_port=0, grpc_port=0, snapshot_cache_seconds=3600.0,
        min_watch_interval_seconds=0.001, watch_interval_seconds=0.001, max_concurrent_requests=64,
    )
    monitoring = Monitoring(adaptive, config)
    await monitoring.start()
    headers = {"Authorization": f"Bearer {TOKEN}"}
    metadata = (("authorization", f"Bearer {TOKEN}"),)
    try:
        async with httpx.AsyncClient(base_url=f"http://127.0.0.1:{monitoring.http_port}", headers=headers) as client, \
                grpc.aio.insecure_channel(f"127.0.0.1:{monitoring.grpc_port}") as channel:
            stub = monitoring_pb2_grpc.MonitoringServiceStub(channel)
            request = monitoring_pb2.GetSnapshotRequest()

            async def http_once():
                response = await client.get("/v1/snapshot")
                response.json()

            async def grpc_once():
                await stub.GetSnapshot(request, metadata=metadata)

            for name, call in (("http", http_once), ("grpc", grpc_once)):
                for _ in range(20):
                    await call()  # warm up connections
                rounds = []
                for _ in range(ROUNDS):
                    started = time.perf_counter()
                    for _ in range(REQUESTS_PER_ROUND):
                        await call()
                    rounds.append((time.perf_counter() - started) / REQUESTS_PER_ROUND)
                result[f"{name}_request_ms"] = median_ms(rounds)

            started = time.perf_counter()
            received = 0
            async with client.stream("GET", "/v1/watch?interval=0.001") as response:
                async for line in response.aiter_lines():
                    if line.startswith("data: "):
                        received += 1
                        if received == STREAM_UPDATES:
                            break
            result["http_stream_update_ms"] = (time.perf_counter() - started) / STREAM_UPDATES * 1000.0

            started = time.perf_counter()
            call = stub.WatchSnapshot(monitoring_pb2.WatchSnapshotRequest(interval_seconds=0.001), metadata=metadata)
            received = 0
            async for _ in call:
                received += 1
                if received == STREAM_UPDATES:
                    call.cancel()
                    break
            result["grpc_stream_update_ms"] = (time.perf_counter() - started) / STREAM_UPDATES * 1000.0
    finally:
        await monitoring.stop()
    return result


@pytest.mark.parametrize("route_count", [50, 500])
def test_http_vs_grpc(route_count):
    result = asyncio.run(measure(route_count))
    print(f"\nMonitoring protocols, {route_count} routes (loopback, snapshot cached)")
    print(f"{'metric':<34}{'HTTP/JSON':>12}{'gRPC/proto':>12}")
    print("-" * 58)
    print(f"{'payload (bytes)':<34}{result['json_bytes']:>12,}{result['proto_bytes']:>12,}")
    print(f"{'encode (ms)':<34}{result['json_encode_ms']:>12.3f}{result['proto_encode_ms']:>12.3f}")
    print(f"{'request round trip, median (ms)':<34}{result['http_request_ms']:>12.3f}{result['grpc_request_ms']:>12.3f}")
    print(f"{'stream update incl. 1 ms wait (ms)':<34}{result['http_stream_update_ms']:>12.3f}{result['grpc_stream_update_ms']:>12.3f}")
    print(f"{'snapshot build, shared (ms)':<34}{result['build_ms']:>12.3f}")

    assert result["proto_bytes"] < result["json_bytes"]
    assert result["build_ms"] < MAX_BUILD_MS * route_count / 50
    for key in ("http_request_ms", "grpc_request_ms"):
        assert result[key] < MAX_REQUEST_MS * route_count / 50
