import asyncio

import pytest

from adaptive import Adaptive
from adaptive.admission.models import AdmissionDecision, AdmissionReason, CircuitState
from adaptive.instrumentation.optional import optional
from adaptive.middleware.adaptive import AdaptiveMiddleware
from adaptive.runtime.context import (
    RequestContext,
    is_degraded,
    reset_current_request_context,
    set_current_request_context,
)
from adaptive.runtime.state import ApplicationState


def in_request(degraded: bool):
    """Run a block as if inside an admitted request."""

    class Scope:
        def __enter__(self):
            self.context = RequestContext(degraded=degraded)
            self.token = set_current_request_context(self.context)
            return self.context

        def __exit__(self, *exc):
            reset_current_request_context(self.token)
            return False

    return Scope()


# ---------------------------------------------------------------- decorator


def test_sync_optional_runs_in_full_mode_and_records_its_time():
    calls = []

    @optional(fallback="skipped")
    def extra(value):
        calls.append(value)
        return value * 2

    with in_request(degraded=False) as context:
        assert extra(3) == 6
    assert calls == [3]
    assert context.optional_ms() >= 0.0


def test_sync_optional_is_skipped_in_degraded_mode():
    calls = []

    @optional(fallback="skipped")
    def extra(value):
        calls.append(value)
        return value

    with in_request(degraded=True) as context:
        assert extra(3) == "skipped"
    assert calls == []
    assert context.optional_ms() == 0.0


def test_async_optional_skips_and_runs():
    calls = []

    @optional(fallback_factory=list)
    async def recommendations(user_id):
        calls.append(user_id)
        await asyncio.sleep(0.01)
        return [user_id]

    async def scenario():
        with in_request(degraded=True):
            skipped_a, skipped_b = await recommendations(1), await recommendations(2)
        with in_request(degraded=False) as context:
            ran = await recommendations(3)
        return skipped_a, skipped_b, ran, context.optional_ms()

    skipped_a, skipped_b, ran, optional_ms = asyncio.run(scenario())
    assert skipped_a == [] and skipped_b == [] and skipped_a is not skipped_b  # fresh fallback each time
    assert ran == [3] and calls == [3]
    assert optional_ms >= 5.0


def test_optional_runs_normally_outside_a_request_and_records_nothing():
    @optional(fallback=None)
    def extra():
        return "ran"

    assert extra() == "ran"
    assert not is_degraded()


def test_optional_time_is_recorded_even_when_the_function_raises():
    @optional()
    def broken():
        raise ValueError("boom")

    with in_request(degraded=False) as context:
        with pytest.raises(ValueError):
            broken()
    assert context.optional_ms() >= 0.0


def test_optional_rejects_ambiguous_fallbacks():
    with pytest.raises(TypeError):
        optional(fallback=1, fallback_factory=list)
    with pytest.raises(TypeError):
        optional(fallback_factory="not callable")


def test_sdk_exposes_optional_and_is_degraded():
    @Adaptive.optional(fallback=0)
    def extra():
        return 1

    with in_request(degraded=True):
        assert Adaptive.is_degraded() and extra() == 0
    with in_request(degraded=False):
        assert not Adaptive.is_degraded() and extra() == 1
    assert not Adaptive.is_degraded()


# --------------------------------------------------------------- middleware


class FixedEngine:
    def __init__(self, decision):
        self.decision = decision

    def evaluate(self, scope, route):
        return self.decision

    def complete_circuit_request(self, *args):
        raise AssertionError("normal requests carry no permit")


def accepted(degraded):
    return AdmissionDecision(True, AdmissionReason.ACCEPTED, 10, 100, CircuitState.CLOSED, None, degraded)


def run_request(degraded, app):
    messages = []

    async def receive():
        return {"type": "http.request", "body": b""}

    async def send(message):
        messages.append(message)

    state = ApplicationState()
    middleware = AdaptiveMiddleware(app, state, admission_engine=FixedEngine(accepted(degraded)))
    scope = {"type": "http", "method": "GET", "path": "/x", "headers": []}
    asyncio.run(middleware(scope, receive, send))
    return state.get_route_tracker_if_exists("GET [UNMATCHED]").control_view(), messages


def test_degraded_request_skips_optional_work_and_marks_the_response():
    seen = []

    @optional(fallback="none")
    async def extra():
        return "full"

    async def app(scope, receive, send):
        seen.append((is_degraded(), await extra()))
        await send({"type": "http.response.start", "status": 200, "headers": [(b"content-type", b"text/plain")]})
        await send({"type": "http.response.body", "body": b"ok"})

    (control, evidence), messages = run_request(True, app)
    assert seen == [(True, "none")]
    assert (b"x-adaptive-degraded", b"1") in messages[0]["headers"]
    assert (b"content-type", b"text/plain") in messages[0]["headers"]
    assert control.sample_size == 0.0 and control.p95_latency_ms == 0.0  # degraded requests do not feed P95
    assert evidence.stable_eligible_count == pytest.approx(1, rel=1e-3)  # but count as a success for the circuit
    assert evidence.stable_failure_rate_percent == 0.0


def test_full_request_has_no_degraded_header_and_feeds_p95():
    async def app(scope, receive, send):
        await send({"type": "http.response.start", "status": 200, "headers": []})
        await send({"type": "http.response.body", "body": b"ok"})

    (control, _), messages = run_request(False, app)
    assert all(name != b"x-adaptive-degraded" for name, _ in messages[0]["headers"])
    assert control.sample_size == pytest.approx(1, rel=1e-3)
    assert control.p95_latency_ms > 0.0
