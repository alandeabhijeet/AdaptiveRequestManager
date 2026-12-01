"""gRPC monitoring service with token authentication.

Requires the ``monitoring`` extra (``grpcio`` and ``protobuf``). Imported only
when gRPC is enabled, so HTTP-only monitoring works without these packages.
"""

import asyncio
import logging
from dataclasses import fields, is_dataclass
from typing import Any, AsyncIterator, Awaitable, Callable, Optional

try:
    import grpc
    from grpc import aio

    from adaptive.monitoring.proto import monitoring_pb2, monitoring_pb2_grpc
except ImportError as error:  # pragma: no cover - exercised via a simulated import failure
    raise ImportError(
        "gRPC monitoring needs grpcio and protobuf: pip install 'adaptive[monitoring]'"
    ) from error

from adaptive.monitoring.auth import TokenVerifier
from adaptive.monitoring.config import MonitoringConfig
from adaptive.monitoring.snapshot import MonitoringSnapshot, SnapshotProvider

logger = logging.getLogger("adaptive.monitoring")

_UNAUTHORIZED = "unauthorized"


def _fill(message: Any, value: Any) -> None:
    """Copy a snapshot dataclass into its protobuf message.

    Field names are identical by contract. None leaves optional fields and
    sub-messages absent; present sub-messages are marked even if all-default.
    """

    for item in fields(value):
        field_value = getattr(value, item.name)
        if field_value is None:
            continue
        if is_dataclass(field_value):
            child = getattr(message, item.name)
            child.SetInParent()
            _fill(child, field_value)
        elif isinstance(field_value, tuple):
            repeated = getattr(message, item.name)
            for element in field_value:
                _fill(repeated.add(), element)
        else:
            setattr(message, item.name, field_value)


def snapshot_to_proto(snapshot: MonitoringSnapshot) -> "monitoring_pb2.Snapshot":
    message = monitoring_pb2.Snapshot()
    _fill(message, snapshot)
    return message


class TokenAuthInterceptor(aio.ServerInterceptor):
    """Rejects calls without ``authorization: Bearer <token>`` metadata.

    Every failure gets ``UNAUTHENTICATED`` with the same fixed message. The
    replacement handler matches the method's call type, so streaming methods
    are rejected as cleanly as unary ones.
    """

    def __init__(self, verifier: TokenVerifier) -> None:
        self._verifier = verifier

    async def intercept_service(
        self,
        continuation: Callable[[grpc.HandlerCallDetails], Awaitable[grpc.RpcMethodHandler]],
        handler_call_details: grpc.HandlerCallDetails,
    ) -> Optional[grpc.RpcMethodHandler]:
        handler = await continuation(handler_call_details)
        if handler is None:
            return None
        authorization = None
        for key, value in handler_call_details.invocation_metadata or ():
            if key == "authorization":
                authorization = value
                break
        if self._verifier.verify_authorization(authorization):
            return handler
        return _rejecting_handler(handler)


def _rejecting_handler(handler: grpc.RpcMethodHandler) -> grpc.RpcMethodHandler:
    async def reject_unary(request: Any, context: aio.ServicerContext) -> None:
        await context.abort(grpc.StatusCode.UNAUTHENTICATED, _UNAUTHORIZED)

    async def reject_stream(request: Any, context: aio.ServicerContext) -> AsyncIterator[Any]:
        await context.abort(grpc.StatusCode.UNAUTHENTICATED, _UNAUTHORIZED)
        yield  # pragma: no cover - abort always raises

    serializers = {
        "request_deserializer": handler.request_deserializer,
        "response_serializer": handler.response_serializer,
    }
    if handler.unary_unary:
        return grpc.unary_unary_rpc_method_handler(reject_unary, **serializers)
    if handler.unary_stream:
        return grpc.unary_stream_rpc_method_handler(reject_stream, **serializers)
    if handler.stream_unary:
        return grpc.stream_unary_rpc_method_handler(reject_unary, **serializers)
    return grpc.stream_stream_rpc_method_handler(reject_stream, **serializers)


class MonitoringServicer(monitoring_pb2_grpc.MonitoringServiceServicer):
    def __init__(self, config: MonitoringConfig, provider: SnapshotProvider) -> None:
        self._config = config
        self._provider = provider

    async def GetSnapshot(self, request: Any, context: aio.ServicerContext) -> "monitoring_pb2.Snapshot":
        return snapshot_to_proto(self._provider.get())

    async def WatchSnapshot(
        self, request: Any, context: aio.ServicerContext
    ) -> AsyncIterator["monitoring_pb2.Snapshot"]:
        interval = self._config.clamp_watch_interval(request.interval_seconds)
        # Ends with CancelledError when the client cancels or disconnects.
        while True:
            yield snapshot_to_proto(self._provider.get())
            await asyncio.sleep(interval)


class EmbeddedGrpcServer:
    """Runs the gRPC service on the current event loop."""

    def __init__(self, config: MonitoringConfig, provider: SnapshotProvider) -> None:
        self._config = config
        self._provider = provider
        self._server: Optional[aio.Server] = None
        self.bound_port: Optional[int] = None

    async def start(self) -> None:
        # Created here so the server binds to the running event loop.
        server = aio.server(
            interceptors=[TokenAuthInterceptor(self._config.verifier)],
            maximum_concurrent_rpcs=self._config.max_concurrent_requests,
            options=[("grpc.so_reuseport", 0)],
        )
        monitoring_pb2_grpc.add_MonitoringServiceServicer_to_server(
            MonitoringServicer(self._config, self._provider), server
        )
        address = f"{_grpc_host(self._config.host)}:{self._config.grpc_port}"
        try:
            port = server.add_insecure_port(address)
        except RuntimeError as error:
            raise OSError(f"could not bind gRPC monitoring to {address}") from error
        if port == 0:
            raise OSError(f"could not bind gRPC monitoring to {address}")
        await server.start()
        self._server = server
        self.bound_port = port
        logger.info("monitoring gRPC listening on %s:%s", self._config.host, port)

    async def stop(self, grace: float = 1.0) -> None:
        if self._server is None:
            return
        try:
            await self._server.stop(grace)
        finally:
            self._server = None
            self.bound_port = None


def _grpc_host(host: str) -> str:
    """gRPC needs IPv6 literals in brackets."""

    return f"[{host}]" if ":" in host and not host.startswith("[") else host
