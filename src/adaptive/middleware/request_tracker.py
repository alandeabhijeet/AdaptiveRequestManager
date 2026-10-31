from starlette.types import ASGIApp, Receive, Scope, Send
from adaptive.core.state import ApplicationState

class RequestTrackingMiddleware:
    """
    More control through ASGI Middleware.
    """

    def __init__(self, app: ASGIApp, state: ApplicationState) -> None:
        self.app = app
        self.state = state

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        #ignore WebSockets
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        self.state.increment_in_flight()
        try:
            await self.app(scope, receive, send)
        finally:
            self.state.decrement_in_flight()