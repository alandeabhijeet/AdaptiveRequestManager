"""Library overhead benchmark: the same FastAPI app with and without ``adaptive``.

Requests are sent straight into the ASGI app (no network, no server), so the
only difference between "without" and "with" is the library itself.

Run and see the table:

    pytest test/performance -s

Numbers depend on the machine. The assertions use generous limits that only
catch large regressions (for example, work that grows with route count or
traffic history on the request path).
"""

import asyncio
import statistics
import time
from dataclasses import dataclass
from typing import Callable, List

import pytest
from fastapi import FastAPI

from adaptive import Adaptive
from adaptive.admission.outcomes import CircuitOutcome
from adaptive.instrumentation.types import ResourceType, ResourceUsage
from adaptive.middleware.routes import RouteResolver

pytestmark = [pytest.mark.benchmark, pytest.mark.slow]

ROUTE_COUNT = 50
WARMUP = 300
ITERATIONS = 1_000
ROUNDS = 5
CONCURRENCY = 50

# Generous upper bounds in microseconds; real values are reported in the table.
MAX_OVERHEAD_US = 300.0
MAX_ADMISSION_US = 100.0
MAX_COMPLETION_US = 100.0


# ----------------------------------------------------------------- test app


def build_app(route_count: int, *, with_library: bool) -> FastAPI:
    """App with ``route_count`` routes; each request makes 2 CPU calls and 1 database call."""

    app = FastAPI()
    if with_library:
        cpu, database = Adaptive.track("cpu"), Adaptive.track("database")
    else:
        cpu = database = lambda function: function

    @cpu
    def parse(value: int) -> int:
        return value + 1

    @database
    async def load(value: int) -> dict:
        return {"id": value}

    for index in range(route_count):

        async def handler(item_id: int) -> dict:
            parse(item_id)
            parse(item_id)
            return await load(item_id)

        app.add_api_route(f"/svc{index}/items/{{item_id}}", handler, methods=["GET"])

    if with_library:
        Adaptive().instrument(app)
    return app


def http_scope(path: str) -> dict:
    """ASGI scope shaped like one sent by a real server."""

    return {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": "GET",
        "scheme": "http",
        "path": path,
        "raw_path": path.encode(),
        "root_path": "",
        "query_string": b"",
        "headers": [(b"host", b"bench"), (b"accept", b"*/*")],
        "client": ("127.0.0.1", 1),
        "server": ("127.0.0.1", 80),
    }


async def _receive() -> dict:
    return {"type": "http.request", "body": b"", "more_body": False}


async def call(app, path: str) -> int:
    status: List[int] = []

    async def send(message: dict) -> None:
        if message["type"] == "http.response.start":
            status.append(message["status"])

    await app(http_scope(path), _receive, send)
    return status[0]


# ---------------------------------------------------------------- measuring


async def per_request_us(run_once: Callable, requests_per_run: int = 1) -> float:
    """Median over rounds of the mean time per request, in microseconds."""

    for _ in range(WARMUP):
        await run_once()
    means = []
    for _ in range(ROUNDS):
        started = time.perf_counter()
        for _ in range(ITERATIONS // requests_per_run):
            await run_once()
        elapsed = time.perf_counter() - started
        means.append(elapsed / (ITERATIONS // requests_per_run * requests_per_run) * 1e6)
    return statistics.median(means)


def sequential(app, paths: List[str]) -> Callable:
    position = [0]

    async def run_once() -> None:
        path = paths[position[0] % len(paths)]
        position[0] += 1
        assert await call(app, path) == 200

    return run_once


def concurrent(app, paths: List[str]) -> Callable:
    async def run_once() -> None:
        statuses = await asyncio.gather(*(call(app, path) for path in paths))
        assert all(status == 200 for status in statuses)

    return run_once


@dataclass
class Result:
    scenario: str
    without_us: float
    with_us: float

    @property
    def overhead_us(self) -> float:
        return self.with_us - self.without_us

    @property
    def overhead_percent(self) -> float:
        return self.overhead_us / self.without_us * 100.0


def print_table(title: str, header: str, rows: List[str]) -> None:
    print(f"\n{title}\n{header}\n{'-' * len(header)}")
    for row in rows:
        print(row)


# -------------------------------------------------------------------- tests


def test_request_overhead_with_and_without_library():
    one_route = (build_app(1, with_library=False), build_app(1, with_library=True))
    fifty = (build_app(ROUTE_COUNT, with_library=False), build_app(ROUTE_COUNT, with_library=True))
    every_route = [f"/svc{index}/items/7" for index in range(ROUTE_COUNT)]

    scenarios = [
        ("1 route", one_route, ["/svc0/items/7"], sequential, 1),
        ("50 routes, first route", fifty, ["/svc0/items/7"], sequential, 1),
        ("50 routes, last route", fifty, [f"/svc{ROUTE_COUNT - 1}/items/7"], sequential, 1),
        ("50 routes, all routes in turn", fifty, every_route, sequential, 1),
        (f"50 routes, {CONCURRENCY} concurrent", fifty, every_route, concurrent, CONCURRENCY),
    ]

    async def measure() -> List[Result]:
        results = []
        for name, (plain, instrumented), paths, mode, batch in scenarios:
            without = await per_request_us(mode(plain, paths), batch)
            with_library = await per_request_us(mode(instrumented, paths), batch)
            results.append(Result(name, without, with_library))
        return results

    results = asyncio.run(measure())

    print_table(
        "Request time per request (microseconds), 2 CPU + 1 database tracked call each",
        f"{'scenario':<34}{'without':>10}{'with':>10}{'overhead':>10}{'%':>8}",
        [
            f"{r.scenario:<34}{r.without_us:>10.1f}{r.with_us:>10.1f}{r.overhead_us:>10.1f}{r.overhead_percent:>7.0f}%"
            for r in results
        ],
    )
    for result in results:
        assert result.overhead_us < MAX_OVERHEAD_US, result


def test_library_phase_costs_with_50_routes():
    """Time each library step on its own, against a warmed 50-route app."""

    app = FastAPI()
    for index in range(ROUTE_COUNT):

        async def handler(item_id: int) -> dict:
            return {}

        app.add_api_route(f"/svc{index}/items/{{item_id}}", handler, methods=["GET"])
    adaptive = Adaptive()
    resolver = RouteResolver(app)
    usage = {ResourceType.CPU: ResourceUsage(2, 0), ResourceType.DATABASE: ResourceUsage(1, 0)}
    for index in range(ROUTE_COUNT):
        tracker = adaptive.state.get_or_create_route_tracker(f"GET /svc{index}/items/{{item_id}}")
        for _ in range(50):
            tracker.record_completion(5.0, CircuitOutcome.SUCCESS, usage)

    first_scope = http_scope("/svc0/items/7")
    last_scope = http_scope(f"/svc{ROUTE_COUNT - 1}/items/7")
    route_key = f"GET /svc{ROUTE_COUNT - 1}/items/{{item_id}}"
    tracker = adaptive.state.get_route_tracker_if_exists(route_key)
    engine = adaptive.admission_engine

    def timed(step: Callable[[], object]) -> float:
        for _ in range(WARMUP):
            step()
        means = []
        for _ in range(ROUNDS):
            started = time.perf_counter()
            for _ in range(ITERATIONS * 5):
                step()
            means.append((time.perf_counter() - started) / (ITERATIONS * 5) * 1e6)
        return statistics.median(means)

    def completion() -> None:
        tracker.record_completion(5.0, CircuitOutcome.SUCCESS, usage)

    phases = [
        ("find route (first of 50)", timed(lambda: resolver.resolve(first_scope))),
        ("find route (last of 50)", timed(lambda: resolver.resolve(last_scope))),
        ("admission checks", timed(lambda: engine.evaluate(last_scope, route_key))),
        ("record completion", timed(completion)),
    ]

    print_table(
        f"Library steps, {ROUTE_COUNT} routes (microseconds per call)",
        f"{'step':<34}{'time':>10}",
        [f"{name:<34}{value:>10.2f}" for name, value in phases],
    )
    assert engine.evaluate(last_scope, route_key).accepted
    assert phases[2][1] < MAX_ADMISSION_US
    assert phases[3][1] < MAX_COMPLETION_US
