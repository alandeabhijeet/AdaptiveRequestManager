from typing import Optional, TYPE_CHECKING
from fastapi import APIRouter
from adaptive.core.state import ApplicationState
from adaptive.monitoring.models import MetricsSnapshot
if TYPE_CHECKING:
    from adaptive.admission.engine import AdmissionEngine

def create_monitor_router(state: ApplicationState , admission_engine: Optional["AdmissionEngine"] ) -> APIRouter:
    router = APIRouter(tags=["Adaptive Monitoring"])

    ### authentication and authorization pending
    @router.get(
        "/monitor",
        response_model=MetricsSnapshot,
    )
    async def get_monitor_metrics() -> MetricsSnapshot:
        return state.get_snapshot(admission_engine=admission_engine)

    return router