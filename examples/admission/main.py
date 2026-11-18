import asyncio
from fastapi import FastAPI, HTTPException
from adaptive import Adaptive, AdaptiveConfig
from adaptive.admission import AdmissionConfig

app = FastAPI(title="Adaptive Target Application")

adaptive = Adaptive(
    config=AdaptiveConfig(sampling_interval_seconds=0.5),
    admission_config=AdmissionConfig(
        default_deadline_ms=1000.0,
        circuit_shedding_error_rate=50.0,
        consecutive_probes_to_heal=3,
        probe_percentage=0.10
    )
)
adaptive.instrument(app)


@adaptive.track("database")
async def fake_db_query(fail: bool):
    await asyncio.sleep(0.04)  # 40ms query
    if fail:
        raise HTTPException(status_code=500, detail="Database lock contention")
    return {"status": "success"}


@app.get("/fast")
async def fast_endpoint():
    """Takes 10ms."""
    await asyncio.sleep(0.01)
    return {"status": "fast_ok"}


@app.get("/slow-report")
async def slow_report():
    """Takes 250ms."""
    await asyncio.sleep(0.25)
    return {"report": "generated"}


@app.post("/db-operation")
async def db_operation(fail: bool = False):
    """Can be forced to fail to trip the circuit breaker."""
    res = await fake_db_query(fail=fail)
    return res