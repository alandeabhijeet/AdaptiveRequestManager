import asyncio
from fastapi import FastAPI, HTTPException
from adaptive import Adaptive, AdaptiveConfig

app = FastAPI(title="Adaptive Target Application")

adaptive = Adaptive(config=AdaptiveConfig(sampling_interval_seconds=0.5))
adaptive.instrument(app)


@app.get("/users/{user_id}")
async def get_user(user_id: int):
    """Fast endpoint with dynamic path parameter."""
    await asyncio.sleep(0.02)  # 20ms
    return {"user_id": user_id, "status": "active"}


@app.get("/reports")
async def generate_report():
    """Heavy endpoint with higher tail latency."""
    await asyncio.sleep(0.25)  # 250ms
    return {"report_id": "REP-2025-Q1", "status": "generated"}


@app.post("/orders")
async def process_order(fail: bool = False):
    """Unstable endpoint for simulating error spikes."""
    if fail:
        raise HTTPException(status_code=500, detail="Database deadlock")
    return {"order_id": "ORD-5511", "status": "created"}
