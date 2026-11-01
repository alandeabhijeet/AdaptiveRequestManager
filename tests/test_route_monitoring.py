import asyncio
import httpx
import random

BASE_URL = "http://127.0.0.1:8000"


async def main():
    async with httpx.AsyncClient(timeout=10.0) as client:
        print("[1/3] Generating traffic across routes...")
        tasks = []

        # 1. Fire 80 requests to /users/{user_id}
        for uid in range(80):
            tasks.append(client.get(f"{BASE_URL}/users/{uid}"))

        # 2. Fire 20 slow requests to /reports
        for _ in range(20):
            tasks.append(client.get(f"{BASE_URL}/reports"))

        # 3. Fire 20 failing requests to /orders
        for _ in range(20):
            tasks.append(client.post(f"{BASE_URL}/orders?fail=true"))

        await asyncio.gather(*tasks)
        await asyncio.sleep(0.6)  # Wait for background sampler

        resp = await client.get(f"{BASE_URL}/monitor")
        data = resp.json()

        print("\n=== LIVE WINDOWED ROUTE METRICS ===")
        for route_name, stats in data["routes"].items():
            print(f"\nRoute: {route_name}")
            print(f"  In-Flight           : {stats['in_flight']}")
            print(f"  Window Sample Size  : {stats['sample_size']}")
            print(f"  Avg Latency         : {stats['avg_latency_ms']} ms")
            print(f"  P50 Latency         : {stats['p50_latency_ms']} ms")
            print(f"  P95 Latency         : {stats['p95_latency_ms']} ms")
            print(f"  P99 Latency         : {stats['p99_latency_ms']} ms")
            print(f"  Error Rate          : {stats['error_rate_percent']}%")
            print(f"  Rolling Throughput  : {stats['requests_per_second']} req/s")

        print("\n[2/3] Simulating recovery: sending 30 successful requests to /orders...")
        recovery_tasks = [client.post(f"{BASE_URL}/orders?fail=false") for _ in range(30)]
        await asyncio.gather(*recovery_tasks)
        await asyncio.sleep(0.6)

        resp = await client.get(f"{BASE_URL}/monitor")
        order_stats = resp.json()["routes"]["POST /orders"]

        print("\n=== POST-RECOVERY WINDOW STATE (POST /orders) ===")
        print(f"  Window Sample Size  : {order_stats['sample_size']}")
        print(f"  Error Rate          : {order_stats['error_rate_percent']}%  (Recovering toward 0%)")
        print(f"  P95 Latency         : {order_stats['p95_latency_ms']} ms")


if __name__ == "__main__":
    asyncio.run(main())
