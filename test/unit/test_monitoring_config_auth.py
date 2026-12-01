import hashlib
import subprocess
import sys

import pytest

from adaptive.monitoring import auth as auth_module
from adaptive.monitoring.auth import TokenVerifier, parse_bearer
from adaptive.monitoring.config import MonitoringConfig

TOKEN = "s3cr3t-token-for-monitoring-tests-0123456789"


# ------------------------------------------------------------------- config


def test_token_is_kept_only_as_a_digest():
    config = MonitoringConfig(TOKEN)
    assert TOKEN not in repr(config)
    assert TOKEN not in str(vars(config))
    assert config._token_digest == hashlib.sha256(TOKEN.encode()).digest()
    assert config._token_digest.hex() not in repr(config)
    assert all(value != TOKEN for value in vars(config).values())


@pytest.mark.parametrize("token", ["", "   ", "short", " " + TOKEN, TOKEN + "\n", None, 123])
def test_weak_or_malformed_tokens_are_rejected(token):
    with pytest.raises(ValueError) as error:
        MonitoringConfig(token)
    assert TOKEN not in str(error.value)


def test_non_loopback_host_needs_an_explicit_opt_in():
    with pytest.raises(ValueError, match="allow_insecure_remote"):
        MonitoringConfig(TOKEN, host="0.0.0.0")
    assert MonitoringConfig(TOKEN, host="0.0.0.0", allow_insecure_remote=True).host == "0.0.0.0"
    for host in ("127.0.0.1", "::1", "localhost"):
        assert MonitoringConfig(TOKEN, host=host).host == host


@pytest.mark.parametrize(
    "settings",
    [
        {"http_port": None, "grpc_port": None},
        {"http_port": -1},
        {"grpc_port": 70000},
        {"http_port": True},
        {"http_port": 9000, "grpc_port": 9000},
        {"max_concurrent_requests": 0},
        {"watch_interval_seconds": 0},
        {"watch_interval_seconds": 0.1, "min_watch_interval_seconds": 0.25},
        {"snapshot_cache_seconds": -1},
        {"min_watch_interval_seconds": float("nan")},
    ],
)
def test_invalid_settings_are_rejected(settings):
    with pytest.raises(ValueError):
        MonitoringConfig(TOKEN, **settings)


def test_single_protocol_and_ephemeral_ports_are_allowed():
    assert MonitoringConfig(TOKEN, grpc_port=None).http_port == 9180
    assert MonitoringConfig(TOKEN, http_port=None).grpc_port == 9181
    assert MonitoringConfig(TOKEN, http_port=0, grpc_port=0).http_port == 0


def test_from_env_reads_the_variable(monkeypatch):
    monkeypatch.setenv("ADAPTIVE_MONITOR_TOKEN", TOKEN)
    config = MonitoringConfig.from_env(http_port=0)
    assert config.verifier.verify(TOKEN) and config.http_port == 0
    monkeypatch.setenv("CUSTOM_TOKEN", TOKEN)
    assert MonitoringConfig.from_env("CUSTOM_TOKEN").verifier.verify(TOKEN)


def test_from_env_fails_clearly_without_the_variable(monkeypatch):
    monkeypatch.delenv("ADAPTIVE_MONITOR_TOKEN", raising=False)
    with pytest.raises(ValueError, match="ADAPTIVE_MONITOR_TOKEN is not set"):
        MonitoringConfig.from_env()


def test_watch_interval_is_clamped():
    config = MonitoringConfig(TOKEN, watch_interval_seconds=2.0, min_watch_interval_seconds=0.5)
    assert config.clamp_watch_interval(None) == 2.0
    assert config.clamp_watch_interval(0) == 2.0
    assert config.clamp_watch_interval(float("inf")) == 2.0
    assert config.clamp_watch_interval(0.01) == 0.5
    assert config.clamp_watch_interval(3.0) == 3.0


# --------------------------------------------------------------------- auth


def test_verifier_accepts_only_the_exact_token():
    verifier = MonitoringConfig(TOKEN).verifier
    assert verifier.verify(TOKEN)
    assert not verifier.verify(TOKEN[:-1])
    assert not verifier.verify(TOKEN + "x")
    assert not verifier.verify("")
    assert not verifier.verify(None)
    assert TOKEN not in repr(verifier)


def test_verifier_uses_a_constant_time_comparison(monkeypatch):
    calls = []
    original = auth_module.hmac.compare_digest

    def spy(left, right):
        calls.append((len(left), len(right)))
        return original(left, right)

    monkeypatch.setattr(auth_module.hmac, "compare_digest", spy)
    verifier = MonitoringConfig(TOKEN).verifier
    verifier.verify("x")
    verifier.verify(TOKEN)
    assert calls == [(32, 32), (32, 32)]  # equal-length digests: no length leak


def test_verifier_requires_a_sha256_digest():
    with pytest.raises(ValueError):
        TokenVerifier(b"too-short")


@pytest.mark.parametrize(
    ("header", "expected"),
    [
        (f"Bearer {TOKEN}", TOKEN),
        (f"bearer {TOKEN}", TOKEN),
        (f"BEARER   {TOKEN}  ", TOKEN),
        (TOKEN, None),
        (f"Basic {TOKEN}", None),
        ("Bearer", None),
        ("Bearer ", None),
        (f"Bearer {TOKEN} extra", None),
        ("", None),
        (None, None),
    ],
)
def test_parse_bearer(header, expected):
    assert parse_bearer(header) == expected


def test_verify_authorization_combines_parsing_and_checking():
    verifier = MonitoringConfig(TOKEN).verifier
    assert verifier.verify_authorization(f"Bearer {TOKEN}")
    assert not verifier.verify_authorization(TOKEN)
    assert not verifier.verify_authorization(None)


# ------------------------------------------------------------- independence


def test_core_import_does_not_load_monitoring():
    code = (
        "import sys, adaptive\n"
        "from adaptive import Adaptive\n"
        "Adaptive()\n"
        "loaded = [m for m in ('adaptive.monitoring', 'grpc', 'google.protobuf', 'uvicorn') if m in sys.modules]\n"
        "print(','.join(loaded))\n"
    )
    result = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True)
    assert result.stdout.strip() == ""


def test_http_only_monitoring_does_not_load_grpc():
    code = (
        "import sys\n"
        "from adaptive.monitoring import Monitoring, MonitoringConfig\n"
        "print(','.join(m for m in ('grpc', 'google.protobuf') if m in sys.modules))\n"
    )
    result = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True)
    assert result.stdout.strip() == ""
