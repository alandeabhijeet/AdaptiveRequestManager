import asyncio
from dataclasses import FrozenInstanceError

import pytest

from adaptive import AdaptiveConfig, ResourceType
from adaptive.configuration.admission import AdmissionConfig
import threading

from adaptive.runtime.context import (
    RequestContext,
    get_current_request_context,
    reset_current_request_context,
    set_current_request_context,
)
from adaptive.instrumentation.decorator import track
from adaptive.instrumentation.types import ResourceUsage


def test_config_defaults_overrides_and_immutability():
    config = AdaptiveConfig()
    assert (
        config.sampling_interval_seconds,
        config.stable_decay_seconds,
        config.fast_decay_seconds,
    ) == (1.0, 20.0, 3.0)
    admission = AdmissionConfig()
    assert (
        admission.emergency_cpu_percent,
        admission.emergency_fd_percent,
        admission.degrade_cpu_percent,
        admission.degrade_thread_pool_usage,
        admission.default_deadline_ms,
    ) == (90.0, 90.0, 70.0, 0.8, None)
    with pytest.raises(FrozenInstanceError):
        config.sampling_interval_seconds = 2.0
    with pytest.raises(FrozenInstanceError):
        admission.default_deadline_ms = 1.0


def test_resource_types_and_unknown_name_rejected():
    assert {r.value for r in ResourceType} == {"database", "cpu", "external"}
    for dropped in ("redis", "queue", "thread_pool"):
        with pytest.raises(ValueError):
            track(dropped)
    with pytest.raises(ValueError):
        track("unknown")
    with pytest.raises(TypeError):
        track(object())


def test_resource_usage_keeps_call_and_error_totals():
    usage = ResourceUsage()
    for success in (True, False, True, True):
        usage.record(success)
    assert (usage.total_calls, usage.error_count) == (4, 1)
    copy = usage.copy()
    usage.record(True)
    assert copy.total_calls == 4


@pytest.mark.parametrize(
    "kwargs",
    [
        {"stable_decay_seconds": 0},
        {"fast_decay_seconds": float("nan")},
        {"sampling_interval_seconds": 0},
        {"latency_histogram_bounds_ms": (5, 1)},
    ],
)
def test_invalid_adaptive_config_is_rejected(kwargs):
    with pytest.raises(ValueError):
        AdaptiveConfig(**kwargs)


def test_sync_decorator_success_failure_and_no_context():
    ctx = RequestContext()
    token = set_current_request_context(ctx)
    try:
        @track("database")
        def add(a, b=0): return a + b
        @track(ResourceType.CPU)
        def fail(): raise LookupError("boom")
        assert add(2, b=3) == 5 and add.__name__ == "add"
        with pytest.raises(LookupError, match="boom"): fail()
        totals = ctx.resource_usage()
        assert (totals[ResourceType.DATABASE].total_calls, totals[ResourceType.DATABASE].error_count) == (1, 0)
        assert (totals[ResourceType.CPU].total_calls, totals[ResourceType.CPU].error_count) == (1, 1)
    finally:
        reset_current_request_context(token)
    assert add(1, 2) == 3
    assert get_current_request_context() is None


def test_context_memory_is_fixed_regardless_of_call_count():
    ctx = RequestContext()
    for _ in range(5_000):
        ctx.record_resource(ResourceType.DATABASE, True)
    totals = ctx.resource_usage()
    assert list(totals) == [ResourceType.DATABASE]
    assert totals[ResourceType.DATABASE].total_calls == 5_000


def test_context_totals_are_correct_under_concurrent_threads():
    ctx = RequestContext()
    barrier = threading.Barrier(8)

    def worker():
        barrier.wait()
        for _ in range(500):
            ctx.record_resource(ResourceType.CPU, True)

    threads = [threading.Thread(target=worker) for _ in range(8)]
    for thread in threads: thread.start()
    for thread in threads: thread.join(timeout=5)
    assert ctx.resource_usage()[ResourceType.CPU].total_calls == 4_000


def test_async_decorator_context_isolation_and_to_thread():
    @track("external")
    async def operation(value): await asyncio.sleep(0); return value
    @track("cpu")
    def threaded(): return "ok"
    async def worker(route, value):
        ctx = RequestContext(); token = set_current_request_context(ctx)
        assert await operation(value) == value
        assert await asyncio.to_thread(threaded) == "ok"
        reset_current_request_context(token); return ctx
    async def scenario(): return await asyncio.gather(worker("A", 1), worker("B", 2))
    contexts = asyncio.run(scenario())
    for ctx in contexts:
        totals = ctx.resource_usage()
        assert set(totals) == {ResourceType.EXTERNAL, ResourceType.CPU}
        assert all(usage.total_calls == 1 for usage in totals.values())
    assert get_current_request_context() is None


def test_async_decorator_records_and_reraises_exception():
    ctx = RequestContext(); token = set_current_request_context(ctx)
    try:
        @track("database")
        async def fail(): raise RuntimeError("deadlock")
        with pytest.raises(RuntimeError, match="deadlock"): asyncio.run(fail())
        usage = ctx.resource_usage()[ResourceType.DATABASE]
        assert (usage.total_calls, usage.error_count) == (1, 1)
    finally: reset_current_request_context(token)
