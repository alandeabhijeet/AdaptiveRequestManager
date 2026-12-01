"""Graceful degradation: functions that are skipped when a request is DEGRADED."""

import functools
import inspect
import time
from typing import Any, Callable, Optional

from adaptive.runtime.context import RequestContext, get_current_request_context

_MISSING = object()


def optional(
    fallback: Any = None,
    *,
    fallback_factory: Optional[Callable[[], Any]] = None,
) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
    """Mark a sync or async function as optional work.

    In a DEGRADED request the function is not called and the fallback is
    returned instead. In a FULL request it runs normally and its duration is
    recorded, so the library learns how much time skipping it saves.

    Use ``fallback_factory`` for mutable fallbacks (lists, dicts), so every
    skipped call gets a fresh object.

    Example:
        @adaptive.optional(fallback_factory=list)
        async def recommendations(user_id): ...

    Put ``@adaptive.optional`` above ``@adaptive.track`` so a skipped call is
    not counted as a resource call. Outside an adaptive request the function
    always runs and nothing is recorded.
    """

    if fallback_factory is not None and fallback is not None:
        raise TypeError("pass either fallback or fallback_factory, not both")
    if fallback_factory is not None and not callable(fallback_factory):
        raise TypeError("fallback_factory must be callable")

    def skipped_result() -> Any:
        return fallback_factory() if fallback_factory is not None else fallback

    def decorator(func: Callable[..., Any]) -> Callable[..., Any]:
        if inspect.iscoroutinefunction(func):

            @functools.wraps(func)
            async def async_wrapper(*args: Any, **kwargs: Any) -> Any:
                context = get_current_request_context()
                if context is None:
                    return await func(*args, **kwargs)
                if context.degraded:
                    return skipped_result()
                started_at = time.perf_counter()
                try:
                    return await func(*args, **kwargs)
                finally:
                    _record(context, started_at)

            return async_wrapper

        @functools.wraps(func)
        def sync_wrapper(*args: Any, **kwargs: Any) -> Any:
            context = get_current_request_context()
            if context is None:
                return func(*args, **kwargs)
            if context.degraded:
                return skipped_result()
            started_at = time.perf_counter()
            try:
                return func(*args, **kwargs)
            finally:
                _record(context, started_at)

        return sync_wrapper

    return decorator


def _record(context: RequestContext, started_at: float) -> None:
    context.record_optional((time.perf_counter() - started_at) * 1000.0)
