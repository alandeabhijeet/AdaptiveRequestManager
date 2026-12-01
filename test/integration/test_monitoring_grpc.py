"""Real gRPC server on a real port, with a real client."""

import asyncio
import socket

import pytest

grpc = pytest.importorskip("grpc")

from adaptive import Adaptive  # noqa: E402
from adaptive.admission.outcomes import CircuitOutcome  # noqa: E402
from adaptive.monitoring import Monitoring, MonitoringConfig  # noqa: E402
from adaptive.monitoring.proto import monitoring_pb2, monitoring_pb2_grpc  # noqa: E402

pytestmark = pytest.mark.integration

TOKEN = "grpc-monitoring-test-token-0123456789abcdef"
GOOD = (("authorization", f"Bearer {TOKEN}"),)


def populated():
    adaptive = Adaptive()
    adaptive.state.get_or_create_route_tracker("GET /a").record_completion(8.0, CircuitOutcome.SUCCESS)
    adaptive.admission_engine.get_or_create_circuit("GET /a")
    return adaptive


async def with_monitoring(body, adaptive=None, **settings):
    settings.setdefault("http_port", None)
    settings.setdefault("grpc_port", 0)
    monitoring = Monitoring(adaptive or populated(), MonitoringConfig(TOKEN, **settings))
    await monitoring.start()
    try:
        async with grpc.aio.insecure_channel(f"127.0.0.1:{monitoring.grpc_port}") as channel:
            return await body(monitoring_pb2_grpc.MonitoringServiceStub(channel), monitoring)
    finally:
        await monitoring.stop()


@pytest.mark.parametrize(
    "metadata",
    [None, (("authorization", TOKEN),), (("authorization", "Bearer wrong-token-long-enough-xxxxxx"),)],
)
def test_unary_call_without_valid_token_is_unauthenticated(metadata):
    async def body(stub, _):
        with pytest.raises(grpc.aio.AioRpcError) as error:
            await stub.GetSnapshot(monitoring_pb2.GetSnapshotRequest(), metadata=metadata)
        return error.value

    error = asyncio.run(with_monitoring(body))
    assert error.code() == grpc.StatusCode.UNAUTHENTICATED
    assert error.details() == "unauthorized"
    assert TOKEN not in str(error)


def test_stream_without_valid_token_is_unauthenticated():
    async def body(stub, _):
        call = stub.WatchSnapshot(monitoring_pb2.WatchSnapshotRequest())
        with pytest.raises(grpc.aio.AioRpcError) as error:
            async for _ in call:
                pass
        return error.value

    assert asyncio.run(with_monitoring(body)).code() == grpc.StatusCode.UNAUTHENTICATED


def test_get_snapshot_returns_the_full_state():
    async def body(stub, _):
        return await stub.GetSnapshot(monitoring_pb2.GetSnapshotRequest(), metadata=GOOD)

    snapshot = asyncio.run(with_monitoring(body))
    assert snapshot.schema_version == 1
    assert [route.route for route in snapshot.routes] == ["GET /a"]
    assert snapshot.routes[0].circuit.state == "CLOSED"
    assert snapshot.routes[0].learning.p95_latency_ms == 8.0


def test_watch_streams_until_the_client_cancels():
    async def body(stub, _):
        call = stub.WatchSnapshot(monitoring_pb2.WatchSnapshotRequest(interval_seconds=0.05), metadata=GOOD)
        received = []
        async for snapshot in call:
            received.append(snapshot)
            if len(received) == 3:
                call.cancel()
                break
        return received

    received = asyncio.run(with_monitoring(body, min_watch_interval_seconds=0.05))
    assert len(received) == 3 and all(s.routes[0].route == "GET /a" for s in received)


def test_concurrency_limit_rejects_extra_streams():
    async def body(stub, _):
        first = stub.WatchSnapshot(monitoring_pb2.WatchSnapshotRequest(interval_seconds=0.05), metadata=GOOD)
        await first.read()  # first stream is open and holding the only slot
        with pytest.raises(grpc.aio.AioRpcError) as error:
            await stub.GetSnapshot(monitoring_pb2.GetSnapshotRequest(), metadata=GOOD)
        first.cancel()
        return error.value

    error = asyncio.run(with_monitoring(body, max_concurrent_requests=1, min_watch_interval_seconds=0.05))
    assert error.code() == grpc.StatusCode.RESOURCE_EXHAUSTED


def test_both_protocols_together_and_ports_released():
    import httpx

    async def scenario():
        monitoring = Monitoring(populated(), MonitoringConfig(TOKEN, http_port=0, grpc_port=0))
        await monitoring.start()
        ports = (monitoring.http_port, monitoring.grpc_port)
        try:
            async with httpx.AsyncClient() as client:
                http = (await client.get(f"http://127.0.0.1:{ports[0]}/v1/snapshot",
                                         headers={"Authorization": f"Bearer {TOKEN}"})).json()
            async with grpc.aio.insecure_channel(f"127.0.0.1:{ports[1]}") as channel:
                stub = monitoring_pb2_grpc.MonitoringServiceStub(channel)
                proto = await stub.GetSnapshot(monitoring_pb2.GetSnapshotRequest(), metadata=GOOD)
        finally:
            await monitoring.stop()
        return ports, http, proto

    ports, http, proto = asyncio.run(scenario())
    assert ports[0] != ports[1]
    assert http["routes"][0]["route"] == proto.routes[0].route
    for port in ports:
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", port))


def test_grpc_failure_to_bind_stops_the_http_server_too():
    async def scenario():
        with socket.create_server(("127.0.0.1", 0)) as taken:
            busy_port = taken.getsockname()[1]
            monitoring = Monitoring(Adaptive(), MonitoringConfig(TOKEN, http_port=0, grpc_port=busy_port))
            with pytest.raises(OSError):
                await monitoring.start()
            return monitoring

    monitoring = asyncio.run(scenario())
    assert not monitoring.running and monitoring.http_port is None and monitoring.grpc_port is None
