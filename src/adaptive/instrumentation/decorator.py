import functools
import inspect
from typing import Any, Callable, Union

from adaptive.instrumentation.types import ResourceType
from adaptive.runtime.context import get_current_request_context


def _resolve_resource_type(resource: Union[ResourceType, str]) -> ResourceType:
    """Validate the resource category once, at decoration time."""

    if isinstance(resource, ResourceType):
        return resource
    if isinstance(resource, str):
        return ResourceType(resource)
    raise TypeError("resource must be a ResourceType or supported resource name")


def _record_call(resource_type: ResourceType, success: bool) -> None:
    """Add one finished call to the current request, if there is one."""

    context = get_current_request_context()
    if context is not None:
        context.record_resource(resource_type, success)


def track(resource: Union[ResourceType, str]) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
    """Count calls and failures of a sync or async function as one resource category.

    Example:
        @adaptive.track("database")
        async def fetch_user(): ...

    Calls made outside an adaptive request are not recorded.
    """

    resource_type = _resolve_resource_type(resource)

    def decorator(func: Callable[..., Any]) -> Callable[..., Any]:
        if inspect.iscoroutinefunction(func):
            @functools.wraps(func)
            async def async_wrapper(*args: Any, **kwargs: Any) -> Any:
                success = True
                try:
                    return await func(*args, **kwargs)
                except Exception:
                    success = False
                    raise
                finally:
                    _record_call(resource_type, success)

            return async_wrapper

        @functools.wraps(func)
        def sync_wrapper(*args: Any, **kwargs: Any) -> Any:
            success = True
            try:
                return func(*args, **kwargs)
            except Exception:
                success = False
                raise
            finally:
                _record_call(resource_type, success)

        return sync_wrapper

    return decorator
