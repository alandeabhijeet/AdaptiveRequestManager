import asyncio
import httpx

BASE_URL = "http://127.0.0.1:8000"


def print_detailed_operational_report(monitor_data: dict, live_in_flight_samples: list):
    """
    Renders a comprehensive, production-grade CLI report of the /monitor payload.
    """
    print("\n" + "=" * 90)
    print("                ADAPTIVE REQUEST MANAGER — OPERATIONAL HEALTH REPORT                   ")
    print("=" * 90)

    # 1. System & Process Metrics
    print("\n[1. SYSTEM & PROCESS METRICS]")
    print("-" * 90)
    print(f"  • Process CPU Usage    : {monitor_data['cpu_percent']:>6.2f} %")
    print(f"  • Resident Memory (RSS): {monitor_data['memory_rss_mb']:>6.2f} MB")
    print(f"  • Active OS Threads    : {monitor_data['threads_count']:>6d}")
    print(f"  • Open File Descriptors: {monitor_data['open_file_descriptors']:>6d}")
    print(f"  • Event Loop Lag       : {monitor_data['event_loop_lag_ms']:>6.2f} ms")
    print(f"  • Current In-Flight    : {monitor_data['in_flight_requests']:>6d} reqs")

    # 2. Live In-Flight Sampling During High Traffic
    if live_in_flight_samples:
        print("\n[2. MID-FLIGHT CONCURRENCY SAMPLES (Captured during active load)]")
        print("-" * 90)
        for idx, sample in enumerate(live_in_flight_samples, 1):
            route_in_flights = [f"{r}: {s['in_flight']}" for r, s in sample.get('routes', {}).items() if s['in_flight'] > 0]
            in_flight_str = ", ".join(route_in_flights) if route_in_flights else "Draining"
            print(f"  • Sample #{idx:<2d} | Global In-Flight: {sample['in_flight_requests']:>2d} | By Route -> [{in_flight_str}]")

    # 3. Route & Resource Granular Profiles
    print("\n[3. ROUTE EXECUTION & RESOURCE PROFILING BREAKDOWN]")
    print("-" * 90)

    for route_name, stats in monitor_data.get("routes", {}).items():
        print(f"\n▶ ROUTE: {route_name}")
        print(f"  ├─ Live Concurrency   : in_flight = {stats['in_flight']}")
        print(f"  ├─ Request Window     : sample_size = {stats['sample_size']} completed reqs")
        print(f"  ├─ Rolling Throughput : {stats['requests_per_second']:.2f} req/s")
        print(f"  ├─ Route Error Rate   : {stats['error_rate_percent']:.2f} % (5xx server errors)")
        print(f"  ├─ Route Latency (All): Avg: {stats['avg_latency_ms']:.2f}ms | P50: {stats['p50_latency_ms']:.2f}ms | P95: {stats['p95_latency_ms']:.2f}ms | P99: {stats['p99_latency_ms']:.2f}ms")
        
        resources = stats.get("resources", {})
        if not resources:
            print("  └─ Resource Breakdown : None (No decorated operations)")
            continue

        print("  └─ Resource Breakdown :")
        for res_type, rstats in resources.items():
            print(f"      • [{res_type.upper()}]")
            print(f"          Calls / Request  : {rstats['avg_calls_per_request']:.2f}  (Total in window: {rstats['total_calls']})")
            print(f"          Call Latency     : Avg: {rstats['avg_duration_ms']:>6.2f} ms | P95: {rstats['p95_duration_ms']:>6.2f} ms")
            print(f"          Total Time / Req : {rstats['avg_total_time_per_request_ms']:>6.2f} ms")
            print(f"          Failed Ops       : {rstats['error_count']} errors")

    print("\n" + "=" * 90 + "\n")


async def run_feature3_validation():
    async with httpx.AsyncClient(timeout=15.0) as client:
        print("Launching concurrent traffic test across endpoints...")

        live_samples = []

        # Function to poll /monitor while requests are still in-flight
        async def poll_monitor_mid_flight():
            await asyncio.sleep(0.04)  # Wait for requests to hit server
            for _ in range(3):
                try:
                    r = await client.get(f"{BASE_URL}/monitor")
                    if r.status_code == 200:
                        live_samples.append(r.json())
                except Exception:
                    pass
                await asyncio.sleep(0.03)

        # 1. Fire traffic
        order_tasks = [client.get(f"{BASE_URL}/orders/{i}") for i in range(40)]
        checkout_tasks = [client.post(f"{BASE_URL}/checkout") for _ in range(20)]
        faulty_tasks = [client.get(f"{BASE_URL}/faulty-db") for _ in range(15)]

        all_requests = asyncio.gather(
            *order_tasks,
            *checkout_tasks,
            *faulty_tasks,
            poll_monitor_mid_flight()
        )

        await all_requests
        await asyncio.sleep(0.8)  # Allow background sampler to build final state

        # 2. Fetch final snapshot from /monitor
        resp = await client.get(f"{BASE_URL}/monitor")
        assert resp.status_code == 200, "Failed to reach /monitor"
        data = resp.json()
        routes = data["routes"]

        # 3. Assertions
        order_stats = routes.get("GET /orders/{order_id}")
        checkout_stats = routes.get("POST /checkout")
        faulty_stats = routes.get("GET /faulty-db")

        assert order_stats is not None, "GET /orders/{order_id} missing"
        assert checkout_stats is not None, "POST /checkout missing"
        assert faulty_stats is not None, "GET /faulty-db missing"

        # Isolation checks
        assert "redis" in order_stats["resources"]
        assert "database" in order_stats["resources"]
        assert "external" not in order_stats["resources"]
        assert "cpu" not in order_stats["resources"]

        # Synchronized ratio checks
        assert order_stats["resources"]["redis"]["avg_calls_per_request"] == 1.0
        assert checkout_stats["resources"]["database"]["avg_calls_per_request"] == 1.0
        assert checkout_stats["resources"]["external"]["avg_calls_per_request"] == 1.0

        # Fault tracking check
        assert faulty_stats["resources"]["database"]["error_count"] == faulty_stats["sample_size"]

        # 4. Print the detailed report
        print_detailed_operational_report(monitor_data=data, live_in_flight_samples=live_samples)


if __name__ == "__main__":
    asyncio.run(run_feature3_validation())