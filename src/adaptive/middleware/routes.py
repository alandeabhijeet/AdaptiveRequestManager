from typing import Iterable, Optional

from fastapi import FastAPI
from starlette.routing import Match
from starlette.types import Scope


class RouteResolver:
    """Resolve bounded method-and-template keys before request dispatch."""

    def __init__(self, app: Optional[FastAPI]) -> None:
        self._app = app

    def resolve(self, scope: Scope) -> str:
        method = scope.get("method", "GET")
        app = self._app or scope.get("app")
        if app is not None and hasattr(app, "router"):
            path = self._find_path(app.router.routes, scope)
            if path:
                return f"{method} {path}"
        return f"{method} [UNMATCHED]"

    def _find_path(self, routes: Iterable, scope: Scope) -> Optional[str]:
        for route in routes:
            try:
                match, _ = route.matches(scope)
                if match != Match.FULL:
                    continue
                path = getattr(route, "path", None)
                if path:
                    return path
                effective_candidates = getattr(route, "effective_candidates", None)
                if effective_candidates is not None:
                    for candidate in effective_candidates():
                        original = getattr(candidate, "original_route", None)
                        if original is not None and original.matches(scope)[0] == Match.FULL:
                            return getattr(candidate, "path", original.path)
                nested_router = getattr(route, "router", None)
                nested = getattr(nested_router, "routes", None) or getattr(route, "routes", None)
                if nested:
                    child_path = self._find_path(nested, scope)
                    if child_path:
                        return child_path
            except Exception:
                continue
        return None
