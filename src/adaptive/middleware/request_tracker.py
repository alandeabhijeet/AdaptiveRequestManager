import time
from typing import Optional
from starlette.types import ASGIApp, Receive, Scope, Send, Message
from starlette.routing import Match
from fastapi import FastAPI
from adaptive.core.state import ApplicationState
from adaptive.core.context import RequestContext, set_current_request_context

class RequestTrackingMiddleware:
    """
    More control through ASGI Middleware.
    - Normalizes dynamic URL
    """

    def __init__(self, app: ASGIApp, state: ApplicationState , fastapi_app: Optional[FastAPI] = None) -> None:
        self.app = app
        self.state = state
        self.fastapi_app = fastapi_app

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

        # Upfront route normalization
        route_key = self._resolve_route_template(scope)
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
            set_current_request_context(None)