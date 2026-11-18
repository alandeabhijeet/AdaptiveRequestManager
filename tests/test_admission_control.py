import asyncio
import httpx

BASE_URL = "http://127.0.0.1:8000"


async def main():
    async with httpx.AsyncClient(timeout=10.0) as client:
        print("=================================================================")
        print("TEST 1: Deadline Feasibility Enforcement (T_est vs. Timeout)")
        print("=================================================================")

        # 1. Warm up /slow-report with 6 requests
        print("Warming up /slow-report with 6 requests...")
        for i in range(6):
            resp = await client.get(f"{BASE_URL}/slow-report")
            assert resp.status_code == 200, f"Warmup request {i} failed: {resp.status_code} - {resp.text}"

        # 2. Send request with strict client deadline of 50ms
        headers = {"X-Request-Deadline-Ms": "50"}
        print("Sending request to /slow-report with deadline of 50ms (Historical P95 is ~250ms)...")
        resp = await client.get(f"{BASE_URL}/slow-report", headers=headers)
        
        print(f"Response Code: {resp.status_code}")
        print(f"Response Body: {resp.json()}")
        assert resp.status_code == 503
        assert resp.json()["reason"] == "DEADLINE_EXCEEDED"
        print("SUCCESS: Request rejected before execution without wasting CPU/IO.\n")

        print("=================================================================")
        print("TEST 2: Circuit Breaker Shedding & Self-Healing Probes")
        print("=================================================================")

        # 1. Dynamically inject failures until error rate crosses 50% into SHEDDING
        print("Injecting database failures into /db-operation until circuit trips to SHEDDING...")
        tripped = False
        for attempt in range(80):
            await client.post(f"{BASE_URL}/db-operation?fail=true")
            
            # Check state periodically
            if (attempt + 1) % 4 == 0:
                resp = await client.get(f"{BASE_URL}/monitor")
                route_stats = resp.json()["routes"].get("POST /db-operation")
                if route_stats:
                    state = route_stats["admission"]["circuit_state"]
                    error_rate = route_stats["error_rate_percent"]
                    if state == "SHEDDING":
                        tripped = True
                        print(f"Circuit tripped to SHEDDING after {attempt + 1} failures! (Error Rate: {error_rate}%)")
                        break

        assert tripped is True, "Failed to trip circuit to SHEDDING state"

        # 2. Fire 20 requests while circuit is open (expecting heavy 503 load shedding)
        print("\nFiring 20 requests to degraded route (expecting heavy 503 load shedding)...")
        results = [await client.post(f"{BASE_URL}/db-operation?fail=false") for _ in range(20)]
        shed_count = sum(1 for r in results if r.status_code == 503)
        admitted_probes = sum(1 for r in results if r.status_code == 200)

        print(f"  Total Requests   : 20")
        print(f"  Shedded (503)    : {shed_count}")
        print(f"  Admitted Probes  : {admitted_probes}")
        assert shed_count > 0

        # 3. Heal the circuit: Send healthy traffic until probes trigger automatic circuit recovery
        print("\nSending healthy traffic until probes trigger automatic circuit recovery...")
        healed = False
        for attempt in range(60):
            await client.post(f"{BASE_URL}/db-operation?fail=false")
            await asyncio.sleep(0.02)

            resp = await client.get(f"{BASE_URL}/monitor")
            current_state = resp.json()["routes"]["POST /db-operation"]["admission"]["circuit_state"]
            if current_state == "HEALTHY":
                healed = True
                print(f"Circuit healed successfully on attempt #{attempt + 1}!")
                break

        resp = await client.get(f"{BASE_URL}/monitor")
        db_stats = resp.json()["routes"]["POST /db-operation"]
        print(f"Post-Recovery Circuit State: {db_stats['admission']['circuit_state']}")
        print(f"Total Admitted Requests    : {db_stats['admission']['accepted_requests']}")
        print(f"Total Shedded Requests     : {db_stats['admission']['rejected_requests']}")
        assert healed is True
        assert db_stats["admission"]["circuit_state"] == "HEALTHY"
        print("SUCCESS: Circuit transitioned automatically back to HEALTHY via probes!\n")

        print("=================================================================")
        print("TEST 3: High Concurrency Load Shedding")
        print("=================================================================")
        print("Firing 80 concurrent requests to /slow-report with tight 300ms deadlines...")
        tasks = [
            client.get(f"{BASE_URL}/slow-report", headers={"X-Request-Deadline-Ms": "300"})
            for _ in range(80)
        ]
        responses = await asyncio.gather(*tasks)
        status_codes = [r.status_code for r in responses]
        
        ok_count = status_codes.count(200)
        shed_503 = status_codes.count(503)
        print(f"Concurrency Results: {ok_count} Admitted (200), {shed_503} Shed (503)")
        assert shed_503 > 0
        print("SUCCESS: Little's Law Queuing delay kicked in and prevented server lockup.")


if __name__ == "__main__":
    asyncio.run(main())