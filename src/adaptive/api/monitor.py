from fastapi import APIRouter
from adaptive.core.state import ApplicationState
from adaptive.monitoring.models import MetricsSnapshot

def create_monitor_router(state: ApplicationState) -> APIRouter:
    router = APIRouter(tags=["Adaptive Monitoring"])

    ### authentication and authorization pending
    @router.get(
        "/monitor",
        response_model=MetricsSnapshot,
    )
    async def get_monitor_metrics() -> MetricsSnapshot:
        return state.get_snapshot()

    return router