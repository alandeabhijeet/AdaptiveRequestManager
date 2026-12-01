"""
End-to-end tests against a real FastAPI app served by uvicorn.

Each test sends real HTTP traffic, then reads the library's in-process state
(the server runs in the same process). Run with -s to see the route summaries.
"""
import asyncio
import random
import time

import httpx
import pytest

pytestmark = [pytest.mark.integration, pytest.mark.slow]


# ------------------------------------------------------------------ helpers

async def _fire(base_url: str, requests: list[tuple[str, str, dict]], concurrency: int = 50) -> list[httpx.Response]:
    """requests: (method, path, kwargs). Returns responses in order, at most `concurrency` in flight."""
    sem = asyncio.Semaphore(concurrency)
    async with httpx.AsyncClient(base_url=base_url, timeout=30) as client:
        async def one(method, path, kw):
            async with sem:
                return await client.request(method, path, **kw)
        return await asyncio.gather(*(one(*r) for r in requests))


def run_load(server, requests, concurrency: int = 50) -> list[httpx.Response]:
    return asyncio.run(_fire(server.base_url, requests, concurrency))


def assert_statuses(responses, expected: int) -> None:
    """Fail with the shed reasons so a rejected request is diagnosable."""

    unexpected = [(r.status_code, r.headers.get("x-adaptive-reason")) for r in responses if r.status_code != expected]
    assert not unexpected, f"{len(unexpected)} unexpected responses, first: {unexpected[:5]}"


def print_routes(server, title: str) -> None:
    print(f"\n{title}")
    header = f"{'route':<40}{'full n':>8}{'p95 ms':>9}{'opt ms':>8}{'fail%':>7}  circuit"
    print(header + "\n" + "-" * len(header))
    for key in sorted(server.route_keys()):
        control, evidence = server.route(key)
        print(
            f"{key:<40}{control.sample_size:>8.1f}{control.p95_latency_ms:>9.1f}"
            f"{control.optional_ms_per_request:>8.1f}{evidence.stable_failure_rate_percent:>7.1f}  "
            f"{server.circuit_state(key)}"
        )


# -------------------------------------------------------------------- tests

def test_sampler_publishes_process_load_in_the_background(server):
    run_load(server, [("GET", "/health", {})] * 20)
    time.sleep(1.2)  # the test app samples every 0.5 s
    system = server.system()
    assert 0.0 <= system.cpu_percent <= 100.0
    assert 0.0 <= system.thread_pool_usage <= 1.0
    assert system.fd_usage_percent is None or 0.0 <= system.fd_usage_percent <= 100.0


def test_mixed_load_normalizes_routes_and_learns_each_one(server):
    rng = random.Random(7)
    sent = {
        "GET /users/{user_id}": [("GET", f"/users/{rng.randint(1, 100)}", {}) for _ in range(300)],
        "GET /users/{user_id}/orders": [("GET", f"/users/{rng.randint(1, 100)}/orders", {}) for _ in range(100)],
        "POST /orders/{order_id}/pay": [
            ("POST", f"/orders/{rng.randint(1, 999)}/pay", {"json": {"amount": 19.99}}) for _ in range(40)
        ],
        "POST /users/signup": [
            ("POST", "/users/signup", {"json": {"email": "a@b.c", "password": "secret"}}) for _ in range(20)
        ],
    }
    requests = [request for batch in sent.values() for request in batch]
    rng.shuffle(requests)

    assert_statuses(run_load(server, requests), 200)
    print_routes(server, "Mixed load: 460 requests, 50 concurrent")

    # Dynamic ids collapse into templates: one state per route, not per URL.
    assert server.route_keys() == set(sent)
    for route_key, batch in sent.items():
        control, evidence = server.route(route_key)
        assert 0 < control.sample_size <= len(batch)  # recent-weighted, never above the real count
        assert control.p95_latency_ms > 0
        assert evidence.stable_failure_rate_percent == 0.0

    # @Adaptive.track attributes dependency use to the right routes.
    users, _ = server.route("GET /users/{user_id}")
    signup, _ = server.route("POST /users/signup")
    pay, _ = server.route("POST /orders/{order_id}/pay")
    assert users.uses_database and not users.cpu_heavy
    assert signup.cpu_heavy and not signup.uses_database
    assert not pay.uses_database and pay.external_error_rate == 0.0


def test_404_for_unknown_ids_counts_as_client_error_not_server_error(server):
    assert_statuses(run_load(server, [("GET", f"/users/{1000 + i}", {}) for i in range(30)]), 404)
    _, evidence = server.route("GET /users/{user_id}")
    assert evidence.stable_failure_rate_percent == 0.0
    assert evidence.stable_eligible_count == 0.0  # 4xx is neutral: neither success nor failure


def test_deadline_shedding_uses_baseline_and_skips_handler(server):
    # Build a baseline for the route (>= 5 samples, ~40-60 ms each).
    run_load(server, [("POST", "/orders/1/pay", {"json": {"amount": 5}})] * 20, concurrency=1)
    before, _ = server.route("POST /orders/{order_id}/pay")

    tight = run_load(
        server,
        [("POST", "/orders/1/pay", {"json": {"amount": 5}, "headers": {"X-Request-Deadline-Ms": "1"}})] * 25,
    )
    assert all(r.status_code == 503 for r in tight)
    assert {r.headers["x-adaptive-reason"] for r in tight} == {"DEADLINE_EXCEEDED"}
    assert tight[0].headers["x-adaptive-action"] == "shed"
    body = tight[0].json()
    assert body["estimated_duration_ms"] > body["remaining_deadline_ms"] == 1

    after, _ = server.route("POST /orders/{order_id}/pay")
    assert after.sample_size <= before.sample_size  # shed requests never reached the handler
    assert server.circuit_state("POST /orders/{order_id}/pay") == "CLOSED"  # deadline rejections never open it


def test_circuit_trips_isolates_route_and_self_heals(server):
    base = server.base_url
    route = "GET /orders/{order_id}/pay-unhandled"
    httpx.post(f"{base}/admin/external/down")

    # Failures open only this normalized route.
    first = run_load(server, [("GET", "/orders/1/pay-unhandled", {})] * 10, concurrency=1)
    assert any(r.status_code == 500 for r in first)

    during = run_load(server, [("GET", "/orders/1/pay-unhandled", {})] * 20, concurrency=1)
    rejected = [response for response in during if response.status_code == 503]
    print_routes(server, "Circuit open: external service down")
    assert rejected
    assert {response.headers["x-adaptive-reason"] for response in rejected} == {"CIRCUIT_OPEN"}
    assert server.circuit_state(route) == "OPEN"

    # Unrelated routes remain available.
    others = run_load(server, [("GET", "/users/1", {})] * 20 + [("GET", "/health", {})] * 20)
    assert_statuses(others, 200)

    # A controlled probe enters staged recovery, then recovery evidence closes it.
    httpx.post(f"{base}/admin/external/up")
    healed = False
    for _ in range(300):
        response = httpx.get(f"{base}/orders/1/pay-unhandled")
        if server.circuit_state(route) == "CLOSED":
            healed = True
            break
        if response.status_code == 503:
            time.sleep(0.02)
    assert healed, "circuit did not complete controlled staged recovery"


def test_tight_deadline_degrades_optional_work_instead_of_rejecting(server):
    route = "GET /users/{user_id}/feed"
    # Learn the route: ~10 ms user lookup + ~80 ms optional recommendations.
    baseline = run_load(server, [("GET", "/users/1/feed", {})] * 20, concurrency=1)
    assert_statuses(baseline, 200)
    assert all(len(r.json()["recommendations"]) == 3 for r in baseline)
    assert all("x-adaptive-degraded" not in r.headers for r in baseline)
    learned, _ = server.route(route)
    assert learned.optional_ms_per_request > 50

    # 60 ms is too short for the full request but enough without recommendations.
    tight = run_load(server, [("GET", "/users/1/feed", {"headers": {"X-Request-Deadline-Ms": "60"}})] * 10, concurrency=1)
    assert_statuses(tight, 200)
    assert all(r.headers["x-adaptive-degraded"] == "1" for r in tight)
    assert all(r.json()["recommendations"] == [] for r in tight)
    assert all(r.json()["user"]["id"] == 1 for r in tight)

    # 1 ms is too short even without optional work: rejected.
    hopeless = run_load(server, [("GET", "/users/1/feed", {"headers": {"X-Request-Deadline-Ms": "1"}})] * 5, concurrency=1)
    assert {r.headers["x-adaptive-reason"] for r in hopeless} == {"DEADLINE_EXCEEDED"}

    print_routes(server, "Degradation: optional recommendations skipped under a tight deadline")
    after, evidence = server.route(route)
    # Degraded requests never feed P95 or optional time, so the route still looks as slow as it really is.
    assert after.p95_latency_ms == learned.p95_latency_ms
    assert after.sample_size <= learned.sample_size
    assert evidence.stable_failure_rate_percent == 0.0  # a degraded success is a success
    assert server.circuit_state(route) == "CLOSED"  # degrading never opens the circuit


def test_framework_pages_are_ordinary_routes(server):
    assert httpx.get(f"{server.base_url}/docs").status_code == 200
    assert "GET /docs" in server.route_keys()
