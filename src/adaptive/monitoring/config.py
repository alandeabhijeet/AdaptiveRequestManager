"""Validated, secret-safe configuration for the optional monitoring servers."""

import hashlib
import math
import os
from dataclasses import InitVar, dataclass, field
from typing import Any, Optional

from adaptive.monitoring.auth import TokenVerifier

DEFAULT_TOKEN_VARIABLE = "ADAPTIVE_MONITOR_TOKEN"
MIN_TOKEN_LENGTH = 32
_LOOPBACK_HOSTS = frozenset({"127.0.0.1", "::1", "localhost"})


@dataclass(frozen=True)
class MonitoringConfig:
    """Settings for the monitoring HTTP and gRPC servers.

    The API token is taken at construction and kept only as its SHA-256
    digest; the raw value is never stored, logged, or shown in ``repr``.

    * ``http_port`` / ``grpc_port``: ``None`` disables that protocol; ``0``
      picks a free port (useful in tests). At least one must be enabled.
    * ``host``: loopback by default. There is no TLS, so the token would cross
      the network in plain text; binding any other address requires
      ``allow_insecure_remote=True``.
    * ``snapshot_cache_seconds``: concurrent clients within this window share
      one snapshot build.
    * ``max_concurrent_requests``: open requests and streams per protocol.
    * ``watch_interval_seconds`` / ``min_watch_interval_seconds``: default and
      lowest streaming update interval.
    """

    api_token: InitVar[str]
    host: str = "127.0.0.1"
    http_port: Optional[int] = 9180
    grpc_port: Optional[int] = 9181
    allow_insecure_remote: bool = False
    snapshot_cache_seconds: float = 0.25
    max_concurrent_requests: int = 8
    watch_interval_seconds: float = 1.0
    min_watch_interval_seconds: float = 0.25
    _token_digest: bytes = field(init=False, repr=False, compare=False)

    def __post_init__(self, api_token: str) -> None:
        if not isinstance(api_token, str) or not api_token.strip():
            raise ValueError("api_token must be a non-empty string")
        if api_token != api_token.strip():
            raise ValueError("api_token must not have leading or trailing whitespace")
        if len(api_token) < MIN_TOKEN_LENGTH:
            raise ValueError(f"api_token must be at least {MIN_TOKEN_LENGTH} characters")
        object.__setattr__(self, "_token_digest", hashlib.sha256(api_token.encode("utf-8")).digest())

        if not self.host:
            raise ValueError("host must not be empty")
        if self.host not in _LOOPBACK_HOSTS and not self.allow_insecure_remote:
            raise ValueError(
                "binding a non-loopback host sends the token without TLS; "
                "set allow_insecure_remote=True to accept that risk"
            )
        if self.http_port is None and self.grpc_port is None:
            raise ValueError("enable at least one of http_port or grpc_port")
        for name in ("http_port", "grpc_port"):
            port = getattr(self, name)
            if port is not None and (isinstance(port, bool) or not isinstance(port, int) or not 0 <= port <= 65535):
                raise ValueError(f"{name} must be None or an integer between 0 and 65535")
        if self.http_port and self.http_port == self.grpc_port:
            raise ValueError("http_port and grpc_port must differ")
        if self.max_concurrent_requests <= 0:
            raise ValueError("max_concurrent_requests must be positive")
        for name in ("min_watch_interval_seconds", "watch_interval_seconds"):
            value = getattr(self, name)
            if not math.isfinite(value) or value <= 0:
                raise ValueError(f"{name} must be finite and positive")
        if self.watch_interval_seconds < self.min_watch_interval_seconds:
            raise ValueError("watch_interval_seconds cannot be below min_watch_interval_seconds")
        if not math.isfinite(self.snapshot_cache_seconds) or self.snapshot_cache_seconds < 0:
            raise ValueError("snapshot_cache_seconds must be finite and not negative")

    @classmethod
    def from_env(cls, variable: str = DEFAULT_TOKEN_VARIABLE, **settings: Any) -> "MonitoringConfig":
        """Build a config whose token is read from an environment variable."""

        token = os.environ.get(variable)
        if token is None:
            raise ValueError(f"environment variable {variable} is not set")
        return cls(token, **settings)

    @property
    def verifier(self) -> TokenVerifier:
        """Token checker shared by the HTTP and gRPC servers."""

        return TokenVerifier(self._token_digest)

    def clamp_watch_interval(self, requested: Optional[float]) -> float:
        """Return a safe streaming interval for a client-requested value."""

        if requested is None or not math.isfinite(requested) or requested <= 0:
            return self.watch_interval_seconds
        return max(self.min_watch_interval_seconds, requested)
