import asyncio
import os
import time
import psutil
from typing import Optional
from adaptive.config import AdaptiveConfig
from adaptive.core.state import ApplicationState
from adaptive.monitoring.models import MetricsSnapshot


class BackgroundSampler:
    """
    Asynchronous daemon for sampling system metrics.
    """
    def __init__(self, state: ApplicationState, config: AdaptiveConfig) -> None:
        self.state = state
        self.config = config
        self._task: Optional[asyncio.Task] = None# through event loop
        self._running: bool = False
        self._process = psutil.Process(os.getpid())
        self._process.cpu_percent(interval=None) # average calculated over a time interval between two CPU measurements.

    async def start(self) -> None:
        if self._running:#Prevent duplicate tasks
            return
        self._running = True
        self._task = asyncio.create_task(self._sample_loop(), name="adaptive-sampler")

    async def stop(self) -> None:
        """Gracefully shuts down the background worker"""
        if not self._running:
            return
        self._running = False
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass

    async def _sample_loop(self) -> None:
        loop = asyncio.get_running_loop()# Of process Not backgroud
        interval = self.config.sampling_interval_seconds

        while self._running:
            try:
                start_clock = loop.time()
                await asyncio.sleep(interval)
                actual_elapsed = loop.time() - start_clock
                lag_ms = max(0.0, (actual_elapsed - interval) * 1000.0)

                # Process Metrics
                cpu = self._process.cpu_percent(interval=None)
                memory_info = self._process.memory_info()
                rss_mb = memory_info.rss / (1024 * 1024)
                threads = self._process.num_threads()
                # num_fds is POSIX/Linux only
                fds = self._process.num_fds() if hasattr(self._process, "num_fds") else 0

                route_snaps = self.state.build_route_snapshots()

                snapshot = MetricsSnapshot(
                    cpu_percent=round(cpu, 2),
                    memory_rss_mb=round(rss_mb, 2),
                    threads_count=threads,
                    open_file_descriptors=fds,
                    event_loop_lag_ms=round(lag_ms, 2),
                    in_flight_requests=self.state.in_flight_requests,
                    timestamp=time.time(),
                    routes=route_snaps
                )

                self.state.update_snapshot(snapshot)

            except asyncio.CancelledError:
                break
            except Exception:
                pass## Don't want to stop fastapi
