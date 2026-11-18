import time
import json
from typing import Optional
from starlette.types import ASGIApp, Receive, Scope, Send, Message
from starlette.routing import Match
from fastapi import FastAPI
from adaptive.core.state import ApplicationState
from adaptive.core.context import RequestContext, set_current_request_context
from adaptive.admission.engine import AdmissionEngine
from adaptive.core.state import ApplicationState

class AdaptiveMiddleware:
    """
    More control through ASGI Middleware.
    - Normalizes dynamic URL
    - Enforces Adaptive Admission Control
    """

    def __init__(self, app: ASGIApp, state: ApplicationState ,fastapi_app: Optional[FastAPI] = None , admission_engine: Optional[AdmissionEngine] = None) -> None:
        self.app = app
        self.state = state
        self.fastapi_app = fastapi_app
        self.admission_engine = admission_engine or AdmissionEngine(self.state)

    def _find_route_path(self, routes, scope: Scope) -> Optional[str]:
        for route in routes:
            try:
                match, _ = route.matches(scope)
                if match == Match.FULL:
                    # Case 1: Normal route (file) -> take path
                    if hasattr(route, "path"):
                        return route.path

                    # Case 2: _IncludedRouter (folder) -> RECURSE inside its routes
                    if hasattr(route, "router") and hasattr(route.router, "routes"):
                        child_path = self._find_route_path(route.router.routes, scope)
                        if child_path:
                            return child_path

                    # Case 3: Mount (folder) -> RECURSE inside its routes
                    if hasattr(route, "routes"):
                        child_path = self._find_route_path(route.routes, scope)
                        if child_path:
                            return child_path
            except Exception:
                continue
        return None

    def _resolve_route_template(self, scope: Scope) -> str:
        method = scope.get("method", "GET")
        app = self.fastapi_app or scope.get("app")

        if app and hasattr(app, "router"):
            path = self._find_route_path(app.router.routes, scope)
            if path:
                return f"{method} {path}"

        return f"{method} [UNMATCHED]"

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        #ignore WebSockets
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        raw_path = scope.get("path", "")
        # Internal observability routes always bypass admission control
        if raw_path in ("/monitor", "/docs", "/openapi.json", "/redoc", "/favicon.ico"):
            await self.app(scope, receive, send)
            return
        # Upfront route normalization
        route_key = self._resolve_route_template(scope)

        decision = self.admission_engine.evaluate(scope, route_key)
        if not decision.accepted:
            # Shed request immediately: zero downstream computation
            response_payload = {
                "error": "Service Overloaded (Load Shedding)",
                "reason": decision.reason.value,
                "estimated_duration_ms": decision.estimated_duration_ms,
                "remaining_deadline_ms": decision.remaining_deadline_ms,
                "circuit_state": decision.circuit_state.value
            }
            body = json.dumps(response_payload).encode("utf-8")

            await send({
                "type": "http.response.start",
                "status": 503,
                "headers": [
                    (b"content-type", b"application/json"),
                    (b"retry-after", b"1"),
                    (b"x-adaptive-action", b"shed"),
                    (b"x-adaptive-reason", decision.reason.value.encode("utf-8")),
                ],
            })
            await send({
                "type": "http.response.body",
                "body": body,
            })
            return

        tracker = self.state.get_or_create_route_tracker(route_key)
        ctx = RequestContext(route_key=route_key)# For resource 
        set_current_request_context(ctx)
        # Default fallback if request aborts prematurely
        status_code = 500
        start_time = time.perf_counter()
        self.state.increment_in_flight()
        tracker.record_start()

        async def send_wrapper(message: Message) -> None:
            nonlocal status_code
            if message["type"] == "http.response.start":
                status_code = message["status"]
            await send(message)

        try:
            await self.app(scope, receive, send_wrapper)#handed over to FastAPI
        finally:
            elapsed_ms = round((time.perf_counter() - start_time) * 1000.0, 3)
            # Decrement global concurrency gauge
            self.state.decrement_in_flight()

            # Record sample into route's bounded sliding window
            tracker.record_completion(
                duration_ms=elapsed_ms,
                status_code=status_code,
                executions=ctx.executions
            )

            # If request executed as an active probe, report back to circuit breaker
            if decision.is_probe:
                circuit = self.admission_engine.get_or_create_circuit(route_key)
                success = 200 <= status_code < 400
                circuit.record_probe_result(success=success)
            set_current_request_context(None)