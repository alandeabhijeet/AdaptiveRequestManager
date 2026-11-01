import asyncio
import time
from fastapi import FastAPI, HTTPException
from adaptive import Adaptive, AdaptiveConfig

app = FastAPI(title="Adaptive Request Manager - Feature 3 Demo")

adaptive = Adaptive(config=AdaptiveConfig(sampling_interval_seconds=0.5))
adaptive.instrument(app)


# --- 1. Instrumented Resource Functions ---

@adaptive.track("redis", name="redis_cache_lookup")
async def cache_get(key: str) -> bool:
    await asyncio.sleep(0.005)
    return False


@adaptive.track("database", name="sql_select_order")
async def db_fetch_order(order_id: int):
    await asyncio.sleep(0.025)
    return {"order_id": order_id, "amount": 250.0}


@adaptive.track("database", name="sql_faulty_insert")
async def db_failing_query():
    await asyncio.sleep(0.010)
    raise RuntimeError("Deadlock detected in transaction pool")


@adaptive.track("external", name="payment_gateway_charge")
async def external_payment_charge():
    await asyncio.sleep(0.080)
    return {"transaction_id": "TXN-9988", "status": "authorized"}


@adaptive.track("cpu", name="generate_invoice_hash")
def cpu_heavy_hash():
    start = time.perf_counter()
    while time.perf_counter() - start < 0.015:
        _ = [x * x for x in range(500)]
    return "HASH-ABC-123"


# --- 2. Endpoints ---

@app.get("/orders/{order_id}")
async def get_order_endpoint(order_id: int):
    await cache_get(f"order:{order_id}")
    order = await db_fetch_order(order_id)
    return {"order": order}


@app.post("/checkout")
async def checkout_endpoint():
    await db_fetch_order(999)
    await external_payment_charge()
    # FIX: Offload synchronous CPU task to worker threadpool so it doesn't block the loop!
    pdf_hash = await asyncio.to_thread(cpu_heavy_hash)
    return {"status": "success", "invoice_hash": pdf_hash}


@app.get("/faulty-db")
async def faulty_db_endpoint():
    try:
        await db_failing_query()
    except RuntimeError:
        raise HTTPException(status_code=500, detail="Database operation failed")