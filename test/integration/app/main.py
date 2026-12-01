"""A normal FastAPI application that plugs in the `adaptive` library."""
from contextlib import asynccontextmanager

from fastapi import APIRouter, FastAPI, HTTPException
from pydantic import BaseModel

from adaptive import Adaptive, AdaptiveConfig
from adaptive.configuration.admission import AdmissionConfig, CircuitConfig

from . import services

adaptive = Adaptive(
    config=AdaptiveConfig(sampling_interval_seconds=0.5),
    admission_config=AdmissionConfig(
        # Keep host conditions from randomly shedding or degrading requests in
        # deterministic tests. Deadline and per-route circuit behavior remain enabled.
        emergency_cpu_percent=float("inf"),
        degrade_cpu_percent=float("inf"),
        degrade_thread_pool_usage=float("inf"),
        default_deadline_ms=2000.0,
        min_samples_for_prediction=5,
        circuit=CircuitConfig(
            stable_min_eligible_requests=5,
            fast_min_eligible_requests=5,
            initial_probe_backoff_seconds=0.05,
            maximum_probe_backoff_seconds=0.1,
            half_open_successes_required=1,
            recovery_stage_percentages=(50,),
            recovery_stage_min_requests=1,
            recovery_stage_min_seconds=0.01,
            recovery_stage_max_error_percent=100,
        ),
    ),
)


@asynccontextmanager
async def lifespan(app: FastAPI):
    # user's own startup/shutdown still works alongside the library's sampler
    yield


app = FastAPI(title="Shop API", lifespan=lifespan)

users = APIRouter(prefix="/users", tags=["users"])
orders = APIRouter(prefix="/orders", tags=["orders"])
admin = APIRouter(prefix="/admin", tags=["admin"])


class PaymentRequest(BaseModel):
    amount: float


class SignupRequest(BaseModel):
    email: str
    password: str


@users.post("/signup")
def signup(body: SignupRequest):  # sync endpoint -> runs in the thread pool
    return {"email": body.email, "hash": services.hash_password(body.password)[:16]}


# Register static paths before parameterized paths. Starlette resolves routes in order.
@users.get("/{user_id}")
async def get_user(user_id: int):
    await services.cache_get(f"user:{user_id}")
    user = await services.select_user(user_id)
    if user is None:
        raise HTTPException(status_code=404, detail="user not found")
    return user


@users.get("/{user_id}/feed")
async def get_user_feed(user_id: int):
    user = await services.select_user(user_id)
    if user is None:
        raise HTTPException(status_code=404, detail="user not found")
    # Optional: returns [] instead of running when the request is degraded.
    return {"user": user, "recommendations": await services.recommend_products(user_id)}


@users.get("/{user_id}/orders")
async def get_user_orders(user_id: int):
    return await services.select_orders(user_id)


@orders.post("/{order_id}/pay")
async def pay(order_id: int, body: PaymentRequest):
    try:
        result = await services.charge_payment(body.amount)
    except services.ExternalServiceDown:
        raise HTTPException(status_code=502, detail="payment gateway error")
    return {"order_id": order_id, **result}


@orders.get("/{order_id}/pay-unhandled")
async def pay_unhandled(order_id: int):
    # Explicit 500 keeps this intentional failure stable over a real HTTP transport.
    try:
        return await services.charge_payment(1.0)
    except services.ExternalServiceDown:
        raise HTTPException(status_code=500, detail="payment gateway unavailable")


@admin.post("/external/{state}")
async def set_external(state: str):
    services.ExternalState.down = state == "down"
    return {"external_down": services.ExternalState.down}


@app.get("/health")
async def health():
    return {"status": "ok"}


app.include_router(users)
app.include_router(orders)
app.include_router(admin)

adaptive.instrument(app)  # adds the middleware and starts the sampler with the app
app.state.adaptive = adaptive  # expose this instance to integration tests
