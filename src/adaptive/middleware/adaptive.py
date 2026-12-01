import asyncio
import json
import time
from typing import Optional

from fastapi import FastAPI
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from adaptive.admission.engine import AdmissionEngine
from adaptive.admission.models import AdmissionDecision
from adaptive.admission.outcomes import classify_http_outcome
from adaptive.middleware.routes import RouteResolver
from adaptive.runtime.context import RequestContext, reset_current_request_context, set_current_request_context
from adaptive.runtime.state import ApplicationState

_DEGRADED_HEADER = (b"x-adaptive-degraded", b"1")


class AdaptiveMiddleware:
    """ASGI middleware: decide before the handler runs, learn after it finishes.

    Before: resolve the route template and ask the admission engine to reject,
    accept FULL, or accept DEGRADED. After: record duration, outcome, and
    dependency usage on the route, and release any circuit permit.
    Only HTTP requests are handled; websocket and lifespan pass straight through.
    """

    def __init__(
        self,
        app: ASGIApp,
        state: ApplicationState,
        fastapi_app: Optional[FastAPI] = None,
        admission_engine: Optional[AdmissionEngine] = None,
    ) -> None:
        self.app = app
        self.state = state
        self.admission_engine = admission_engine or AdmissionEngine(state)
        self._routes = RouteResolver(fastapi_app)

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        route_key = self._routes.resolve(scope)
        decision = self.admission_engine.evaluate(scope, route_key)
        if not decision.accepted:
            await _send_rejection(send, decision)
            return

        tracker = self.state.get_or_create_route_tracker(route_key)
        degraded = decision.degraded
        request_context = RequestContext(degraded=degraded)
        context_token = set_current_request_context(request_context)
        status_code: Optional[int] = None
        raised_exception = False
        cancelled = False
        started_at = time.perf_counter()

        async def capture_status(message: Message) -> None:
            nonlocal status_code
            if message["type"] == "http.response.start":
                status_code = message["status"]
                if degraded:
                    # Tell the client the response is partial; copy, never mutate the app's message.
                    message = {**message, "headers": [*message.get("headers", ()), _DEGRADED_HEADER]}
            await send(message)

        try:
            await self.app(scope, receive, capture_status)
        except asyncio.CancelledError:
            cancelled = True
            raise
        except BaseException:
            raised_exception = True
            raise
        finally:
            outcome = classify_http_outcome(
                status_code,
                raised_exception=raised_exception,
                cancelled=cancelled,
            )
            elapsed_ms = (time.perf_counter() - started_at) * 1000.0
            try:
                tracker.record_completion(
                    elapsed_ms,
                    outcome,
                    request_context.resource_usage(),
                    degraded=degraded,
                    optional_ms=request_context.optional_ms(),
                )
            finally:
                try:
                    # Probe and recovery permits must always be released, or the
                    # circuit would wait for them forever. Normal requests have none.
                    if decision.circuit_permit is not None:
                        self.admission_engine.complete_circuit_request(
                            route_key,
                            decision.circuit_permit,
                            outcome,
                        )
                finally:
                    reset_current_request_context(context_token)


async def _send_rejection(send: Send, decision: AdmissionDecision) -> None:
    """Send the fixed 503 load-shedding response; the handler never runs."""

    body = json.dumps(
        {
            "error": "Service Overloaded (Load Shedding)",
            "reason": decision.reason.value,
            "estimated_duration_ms": decision.estimated_duration_ms,
            "remaining_deadline_ms": decision.remaining_deadline_ms,
            "circuit_state": decision.circuit_state.value,
        }
    ).encode("utf-8")
    await send(
        {
            "type": "http.response.start",
            "status": 503,
            "headers": [
                (b"content-type", b"application/json"),
                (b"retry-after", b"1"),
                (b"x-adaptive-action", b"shed"),
                (b"x-adaptive-reason", decision.reason.value.encode("utf-8")),
            ],
        }
    )
    await send({"type": "http.response.body", "body": body})
