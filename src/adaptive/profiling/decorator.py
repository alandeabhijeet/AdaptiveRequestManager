import asyncio
import functools
import time
from typing import Any, Callable, Optional, Union
from adaptive.core.context import get_current_request_context
from adaptive.profiling.enums import ResourceType


def track(resource: Union[ResourceType, str], name: Optional[str] = None):
    """
    Decorator to instrument functions for resource profiling.
    Supports both async def and sync def functions.
    
    Example:
        @adaptive.track("database")
        async def fetch_user(): ...

        @adaptive.track(ResourceType.CPU, name="generate_pdf")
        def render(): ...
    """
    resource_type = ResourceType(resource) if isinstance(resource, str) else resource

    def decorator(func: Callable[..., Any]) -> Callable[..., Any]:
        op_name = name or func.__name__

        if asyncio.iscoroutinefunction(func):
            @functools.wraps(func)
            async def async_wrapper(*args: Any, **kwargs: Any) -> Any:
                start_clock = time.perf_counter()
                success = True
                try:
                    return await func(*args, **kwargs)
                except Exception:
                    success = False
                    raise
                finally:
                    duration_ms = round((time.perf_counter() - start_clock) * 1000.0, 3)
                    ctx = get_current_request_context()
                    if ctx is not None:
                        ctx.record_execution(
                            resource_type=resource_type,
                            operation_name=op_name,
                            duration_ms=duration_ms,
                            success=success
                        )
            return async_wrapper

        else:
            @functools.wraps(func)
            def sync_wrapper(*args: Any, **kwargs: Any) -> Any:
                start_clock = time.perf_counter()
                success = True
                try:
                    return func(*args, **kwargs)
                except Exception:
                    success = False
                    raise
                finally:
                    duration_ms = round((time.perf_counter() - start_clock) * 1000.0, 3)
                    ctx = get_current_request_context()
                    if ctx is not None:
                        ctx.record_execution(
                            resource_type=resource_type,
                            operation_name=op_name,
                            duration_ms=duration_ms,
                            success=success
                        )
            return sync_wrapper

    return decorator