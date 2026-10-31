import asyncio
import time
from contextlib import asynccontextmanager
from fastapi import FastAPI
from adaptive import Adaptive, AdaptiveConfig

#Simulate a developer's existing lifespan
@asynccontextmanager
async def app_lifespan(app: FastAPI):
    print("User application startup initialized...")
    yield
    print("User application cleanup completed...")

app = FastAPI(title="Target Service", lifespan=app_lifespan)

# Attach Adaptive SDK
adaptive = Adaptive(
    config=AdaptiveConfig(
        sampling_interval_seconds=0.5, # Sample every 500ms
        monitor_endpoint_path="/monitor"
    )
)
adaptive.instrument(app)

# Simulate production workloads
@app.get("/")
async def root():
    return {"status": "ok"}

@app.get("/io-bound")
async def io_bound():
    await asyncio.sleep(0.2)
    return {"result": "io_completed"}

@app.get("/cpu-bound")
async def cpu_bound():
    start = time.perf_counter()
    # Busy-wait loop for 100ms
    while time.perf_counter() - start < 0.1:
        _ = [x**2 for x in range(1000)]
    return {"result": "cpu_completed"}