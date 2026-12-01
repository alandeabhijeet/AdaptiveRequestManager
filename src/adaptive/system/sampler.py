import asyncio
import os
import time
from typing import Optional

import anyio.to_thread

from adaptive.configuration.models import AdaptiveConfig
from adaptive.runtime.state import ApplicationState
from adaptive.system.models import SystemMetricsSnapshot

# Lists this process's open file descriptors on Linux and macOS.
_FD_DIRECTORY = "/dev/fd"


def thread_pool_usage() -> float:
    """Busy share of the default anyio worker pool used by sync endpoints and run_in_threadpool.

    Must be called from the event loop thread. Work sent through
    ``asyncio.to_thread`` uses a different executor and is not counted.
    """

    limiter = anyio.to_thread.current_default_thread_limiter()
    total = limiter.total_tokens
    if not total or total == float("inf"):
        return 0.0
    return min(1.0, limiter.borrowed_tokens / total)


class LoopCpuMeter:
    """Share of wall time the event-loop thread spent running code (0-100%).

    All async request handling in one process runs on this one thread, so
    100% means the process cannot take more async work, whatever the machine's
    core count or container limit. Must be read from the event-loop thread.
    """

    __slots__ = ("_cpu_seconds", "_wall_seconds")

    def __init__(self) -> None:
        self._cpu_seconds = time.thread_time()
        self._wall_seconds = time.perf_counter()

    def read(self) -> float:
        """Busy percentage since the previous read."""

        cpu_seconds = time.thread_time()
        wall_seconds = time.perf_counter()
        busy = cpu_seconds - self._cpu_seconds
        elapsed = wall_seconds - self._wall_seconds
        self._cpu_seconds = cpu_seconds
        self._wall_seconds = wall_seconds
        if elapsed <= 0.0:
            return 0.0
        return max(0.0, min(100.0, busy / elapsed * 100.0))


class FdUsageMeter:
    """Open file descriptors as a percentage of the soft limit (Linux and macOS).

    Every socket uses a descriptor; near the limit, new connections fail. On
    Windows there is no comparable per-process limit, so it is unavailable.
    """

    __slots__ = ("_limit",)

    def __init__(self, limit: Optional[int]) -> None:
        self._limit = limit

    @classmethod
    def for_this_process(cls) -> "FdUsageMeter":
        if not os.path.isdir(_FD_DIRECTORY):
            return cls(None)
        try:
            import resource
        except ImportError:
            return cls(None)
        soft, _ = resource.getrlimit(resource.RLIMIT_NOFILE)
        if soft <= 0 or soft == resource.RLIM_INFINITY:
            return cls(None)
        return cls(soft)

    def read(self) -> Optional[float]:
        if self._limit is None:
            return None
        # Listing the directory opens one descriptor of its own; do not count it.
        open_fds = max(0, len(os.listdir(_FD_DIRECTORY)) - 1)
        return round(open_fds / self._limit * 100.0, 2)


class BackgroundSampler:
    """Publish process load every ``sampling_interval_seconds``, off the request path."""

    def __init__(self, state: ApplicationState, config: AdaptiveConfig) -> None:
        self.state = state
        self.config = config
        self._task: Optional[asyncio.Task] = None
        self._running = False
        self._fds = FdUsageMeter.for_this_process()
        self._loop_cpu: Optional[LoopCpuMeter] = None

    async def start(self) -> None:
        if self._running:
            return
        self._running = True
        self._task = asyncio.create_task(self._sample_loop(), name="adaptive-sampler")

    async def stop(self) -> None:
        if not self._running:
            return
        self._running = False
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass

    async def _sample_loop(self) -> None:
        # Created here so thread CPU time is read on the event-loop thread.
        self._loop_cpu = LoopCpuMeter()
        interval = self.config.sampling_interval_seconds
        while self._running:
            try:
                await asyncio.sleep(interval)
                self.state.update_system_snapshot(self._sample())
            except asyncio.CancelledError:
                break
            except Exception:
                # Keep the last good sample; try again next interval.
                await asyncio.sleep(interval)
        self._task = None

    def _sample(self) -> SystemMetricsSnapshot:
        """Read process load once. Runs on the event loop, never on the request path."""

        if self._loop_cpu is None:
            self._loop_cpu = LoopCpuMeter()
        return SystemMetricsSnapshot(
            cpu_percent=round(self._loop_cpu.read(), 2),
            thread_pool_usage=round(thread_pool_usage(), 3),
            fd_usage_percent=self._fds.read(),
        )
