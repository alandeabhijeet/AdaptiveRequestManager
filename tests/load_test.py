import asyncio
import httpx
import time

BASE_URL = "http://127.0.0.1:8000"

async def send_io_request(client: httpx.AsyncClient):
    resp = await client.get(f"{BASE_URL}/io-bound")
    return resp.status_code

async def poll_monitor(client: httpx.AsyncClient):
    resp = await client.get(f"{BASE_URL}/monitor")
    if resp.status_code == 200:
        data = resp.json()
        print(
            f"[Monitor Live] In-Flight: {data['in_flight_requests']:2d} | "
            f"Total Served: {data['total_requests_served']:3d} | "
            f"CPU: {data['cpu_percent']:5.1f}% | "
            f"Loop Lag: {data['event_loop_lag_ms']:5.2f}ms | "
            f"RSS: {data['memory_rss_mb']:5.1f}MB"
        )

async def main():
    async with httpx.AsyncClient(timeout=10.0) as client:
        resp = await client.get(f"{BASE_URL}/monitor")
        print(f"Initial: {resp.json()}\n")

        # Launch 50 concurrent requests
        workload = [send_io_request(client) for _ in range(50)]
        
        monitors = [poll_monitor(client) for _ in range(5)]
        
        await asyncio.gather(*monitors, *workload)
        
        await asyncio.sleep(1.0)
        
        print("\nFinal metric state after traffic drained:")
        resp = await client.get(f"{BASE_URL}/monitor")
        print(resp.json())

if __name__ == "__main__":
    asyncio.run(main())