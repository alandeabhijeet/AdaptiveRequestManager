import asyncio
import httpx

BASE_URL = "http://127.0.0.1:8000"


async def run_feature3_validation():
    async with httpx.AsyncClient(timeout=15.0) as client:
        print("==================================================================")
        print("     STARTING COMPREHENSIVE FEATURE 3 VALIDATION SUITE            ")
        print("==================================================================")

        # -------------------------------------------------------------
        # STEP 1: Concurrency & Context Isolation Test
        # -------------------------------------------------------------
        print("\n[TEST 1] Firing concurrent heterogeneous traffic...")
        order_tasks = [client.get(f"{BASE_URL}/orders/{i}") for i in range(40)]
        checkout_tasks = [client.post(f"{BASE_URL}/checkout") for _ in range(20)]

        await asyncio.gather(*order_tasks, *checkout_tasks)
        await asyncio.sleep(0.7)

        resp = await client.get(f"{BASE_URL}/monitor")
        assert resp.status_code == 200, "Failed to reach /monitor"
        data = resp.json()
        routes = data["routes"]

        order_stats = routes.get("GET /orders/{order_id}")
        checkout_stats = routes.get("POST /checkout")

        assert order_stats is not None, "GET /orders/{order_id} missing from /monitor"
        assert checkout_stats is not None, "POST /checkout missing from /monitor"

        # Verify Context Isolation (No Cross-Contamination)
        print("  -> Verifying Context Isolation across concurrent tasks...")
        assert "redis" in order_stats["resources"], "Redis missing from /orders"
        assert "database" in order_stats["resources"], "Database missing from /orders"
        assert "external" not in order_stats["resources"], "CRITICAL: External leaked into /orders!"
        assert "cpu" not in order_stats["resources"], "CRITICAL: CPU leaked into /orders!"

        assert "external" in checkout_stats["resources"], "External missing from /checkout"
        assert "cpu" in checkout_stats["resources"], "CPU missing from /checkout"
        assert "redis" not in checkout_stats["resources"], "CRITICAL: Redis leaked into /checkout!"
        print("  ✓ PASSED: Zero context leakage between concurrent routes.")

        # -------------------------------------------------------------
        # STEP 2: Synchronized 1-to-1 Eviction & Call Count Ratios
        # -------------------------------------------------------------
        print("\n[TEST 2] Verifying Synchronized Call-to-Request Ratios...")
        assert order_stats["sample_size"] == 40
        assert order_stats["resources"]["redis"]["total_calls"] == 40
        assert order_stats["resources"]["database"]["total_calls"] == 40
        assert order_stats["resources"]["redis"]["avg_calls_per_request"] == 1.0
        assert order_stats["resources"]["database"]["avg_calls_per_request"] == 1.0

        assert checkout_stats["sample_size"] == 20
        assert checkout_stats["resources"]["database"]["total_calls"] == 20
        assert checkout_stats["resources"]["external"]["total_calls"] == 20
        assert checkout_stats["resources"]["cpu"]["total_calls"] == 20
        print("  ✓ PASSED: Resource execution count exactly matches completed requests (1:1 sync).")

        # -------------------------------------------------------------
        # STEP 3: Duration Profiling (Print Real-World Numbers)
        # -------------------------------------------------------------
        print("\n[TEST 3] Real-World Resource Duration Measurements:")
        db_p95 = checkout_stats["resources"]["database"]["p95_duration_ms"]
        ext_p95 = checkout_stats["resources"]["external"]["p95_duration_ms"]
        cpu_p95 = checkout_stats["resources"]["cpu"]["p95_duration_ms"]

        print(f"  • /checkout -> Database P95 : {db_p95:.2f} ms")
        print(f"  • /checkout -> External P95 : {ext_p95:.2f} ms")
        print(f"  • /checkout -> CPU P95      : {cpu_p95:.2f} ms")

        # Verify that all resources were actively profiled
        assert db_p95 > 0.0, "Database duration not recorded"
        assert ext_p95 > 0.0, "External duration not recorded"
        assert cpu_p95 > 0.0, "CPU duration not recorded"
        print("  ✓ PASSED: Monotonic durations recorded accurately for all resources.")

        # -------------------------------------------------------------
        # STEP 4: Exception & Resource Failure Tracking Test
        # -------------------------------------------------------------
        print("\n[TEST 4] Testing Resource Exception/Failure Tracking...")
        faulty_tasks = [client.get(f"{BASE_URL}/faulty-db") for _ in range(15)]
        await asyncio.gather(*faulty_tasks)
        await asyncio.sleep(0.7)

        resp = await client.get(f"{BASE_URL}/monitor")
        faulty_stats = resp.json()["routes"]["GET /faulty-db"]

        assert faulty_stats["sample_size"] == 15
        assert faulty_stats["error_rate_percent"] == 100.0
        assert "database" in faulty_stats["resources"]
        db_resource_errors = faulty_stats["resources"]["database"]["error_count"]

        print(f"  • Captured Database Errors: {db_resource_errors} / 15")
        assert db_resource_errors == 15, "Failed to capture database exception in resource error_count"
        print("  ✓ PASSED: Function-level exceptions recorded accurately.")

        print("\n==================================================================")
        print("     ALL FEATURE 3 VALIDATION TESTS PASSED (100% OPERATIONAL)    ")
        print("==================================================================")


if __name__ == "__main__":
    asyncio.run(run_feature3_validation())