import asyncio
import json

import pytest

from adaptive.admission.models import (
    AdmissionDecision,
    AdmissionReason,
    CircuitAdmission,
    CircuitPermit,
    CircuitState,
)
from adaptive.admission.outcomes import CircuitOutcome
from adaptive.middleware.adaptive import AdaptiveMiddleware
from adaptive.runtime.context import get_current_request_context
from adaptive.runtime.state import ApplicationState
from adaptive.system.models import EMPTY_SYSTEM_SNAPSHOT, SystemMetricsSnapshot

ROUTE = "GET [UNMATCHED]"


def run(coro):
    return asyncio.run(coro)


def scope(path="/x", kind="http"):
    return {"type": kind, "method": "GET", "path": path, "headers": []}


class Engine:
    """Fake admission engine recording what the middleware asks of it."""

    def __init__(self, decision):
        self.decision = decision
        self.calls = []
        self.completed = None

    def evaluate(self, request_scope, route):
        self.calls.append(route)
        return self.decision

    def complete_circuit_request(self, route, permit, outcome):
        self.completed = (permit, outcome)


def decision(accepted=True, probe=False):
    if probe:
        return AdmissionDecision(True, AdmissionReason.PROBE_ACCEPTED, 10, 100, CircuitState.HALF_OPEN, CircuitPermit(1, CircuitAdmission.PROBE))
    if accepted:
        return AdmissionDecision(True, AdmissionReason.ACCEPTED, 10, 100, CircuitState.CLOSED)
    return AdmissionDecision(False, AdmissionReason.DEADLINE_EXCEEDED, 10, None, CircuitState.CLOSED)


async def invoke(middleware, request_scope):
    messages = []

    async def receive():
        return {"type": "http.request", "body": b""}

    async def send(message):
        messages.append(message)

    await middleware(request_scope, receive, send)
    return messages


async def ok_app(s, r, send):
    await send({"type": "http.response.start", "status": 201, "headers": []})
    await send({"type": "http.response.body", "body": b"ok"})


# -------------------------------------------------------------------- state


def test_state_creates_one_tracker_per_route_and_publishes_system_samples():
    state = ApplicationState()
    assert state.get_route_tracker_if_exists("x") is None
    tracker = state.get_or_create_route_tracker("x")
    assert tracker is state.get_or_create_route_tracker("x")
    assert state.get_route_tracker_if_exists("x") is tracker

    assert state.get_system_snapshot() is EMPTY_SYSTEM_SNAPSHOT
    sample = SystemMetricsSnapshot(cpu_percent=7, thread_pool_usage=0.25, fd_usage_percent=None)
    state.update_system_snapshot(sample)
    assert state.get_system_snapshot() is sample


# --------------------------------------------------------------- middleware


def test_only_http_is_handled_and_every_http_path_is_admitted():
    called = []

    async def app(s, r, send):
        called.append(s["type"])

    engine = Engine(decision())
    middleware = AdaptiveMiddleware(app, ApplicationState(), admission_engine=engine)
    run(invoke(middleware, scope(kind="websocket")))
    run(invoke(middleware, scope(kind="lifespan")))
    run(invoke(middleware, scope("/docs")))
    assert called == ["websocket", "lifespan", "http"]
    assert engine.calls == [ROUTE]  # /docs is an ordinary route, no special case


def test_rejected_request_exact_contract_and_no_execution():
    called = False

    async def app(s, r, send):
        nonlocal called
        called = True

    state = ApplicationState()
    messages = run(invoke(AdaptiveMiddleware(app, state, admission_engine=Engine(decision(False))), scope()))
    assert not called and messages[0]["status"] == 503
    headers = dict(messages[0]["headers"])
    assert headers[b"retry-after"] == b"1" and headers[b"x-adaptive-action"] == b"shed"
    assert headers[b"x-adaptive-reason"] == b"DEADLINE_EXCEEDED"
    body = json.loads(messages[1]["body"])
    assert body["reason"] == "DEADLINE_EXCEEDED" and body["remaining_deadline_ms"] is None
    assert state.get_route_tracker_if_exists(ROUTE) is None


def test_probe_request_records_success_cleans_context_and_completes_circuit():
    seen = []

    async def app(s, r, send):
        seen.append(get_current_request_context() is not None)
        await ok_app(s, r, send)

    state = ApplicationState()
    engine = Engine(decision(probe=True))
    run(invoke(AdaptiveMiddleware(app, state, admission_engine=engine), scope()))
    control, evidence = state.get_route_tracker_if_exists(ROUTE).control_view()
    assert seen == [True]
    assert control.sample_size == pytest.approx(1, rel=1e-3)
    assert evidence.stable_eligible_count == pytest.approx(1, rel=1e-3) and evidence.stable_failure_rate_percent == 0
    assert get_current_request_context() is None
    assert engine.completed == (engine.decision.circuit_permit, CircuitOutcome.SUCCESS)


def test_permitless_request_never_calls_circuit_completion():
    engine = Engine(decision())
    run(invoke(AdaptiveMiddleware(ok_app, ApplicationState(), admission_engine=engine), scope()))
    assert engine.completed is None


def test_downstream_exception_records_failure_and_cleans_up():
    async def app(s, r, send):
        raise RuntimeError("boom")

    state = ApplicationState()
    middleware = AdaptiveMiddleware(app, state, admission_engine=Engine(decision()))
    with pytest.raises(RuntimeError, match="boom"):
        run(invoke(middleware, scope()))
    _, evidence = state.get_route_tracker_if_exists(ROUTE).control_view()
    assert evidence.stable_failure_rate_percent == 100
    assert get_current_request_context() is None


def test_circuit_permit_is_released_even_if_recording_fails(monkeypatch):
    """A lost probe permit would leave the circuit waiting forever."""

    state = ApplicationState()
    engine = Engine(decision(probe=True))
    tracker = state.get_or_create_route_tracker(ROUTE)

    def broken(*args, **kwargs):
        raise RuntimeError("recording failed")

    monkeypatch.setattr(tracker, "record_completion", broken)
    with pytest.raises(RuntimeError, match="recording failed"):
        run(invoke(AdaptiveMiddleware(ok_app, state, admission_engine=engine), scope()))
    assert engine.completed == (engine.decision.circuit_permit, CircuitOutcome.SUCCESS)
    assert get_current_request_context() is None
