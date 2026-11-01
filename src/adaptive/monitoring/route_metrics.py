import threading
import time
from collections import deque
from dataclasses import dataclass
from typing import List
from pydantic import BaseModel, Field

@dataclass(slots=True , frozen=True)
class RequestRecord:
    """
    Lightweight record for completed requests.
    """
    duration_ms: float
    status_code: int
    timestamp: float

class RouteSnapshot(BaseModel):
    """
    Snapshot of metrics for a specific route.
    """
    in_flight: int = Field(..., description="Requests currently executing right now")
    sample_size: int = Field(..., description="Number of completed requests in current sliding window")
    avg_latency_ms: float = Field(..., description="Mean latency across the window (ms)")
    p50_latency_ms: float = Field(..., description="50th percentile (median) latency (ms)")
    p95_latency_ms: float = Field(..., description="95th percentile tail latency (ms)")
    p99_latency_ms: float = Field(..., description="99th percentile tail latency (ms)")
    error_rate_percent: float = Field(..., description="Percentage of 5xx responses in the window")
    requests_per_second: float = Field(..., description="Rolling throughput over the last 10 seconds")

class RouteTracker:
    """
    Tracks metrics for a specific route using a sliding window of completed requests.
    """
    def __init__(self, window_size: int = 1000) -> None:
        self._lock = threading.Lock()
        self.in_flight: int = 0
        self._records: deque[RequestRecord] = deque(maxlen=window_size)

    def record_start(self) -> None:
        with self._lock:
            self.in_flight += 1

    def record_completion(self, duration_ms: float, status_code: int) -> None:
        now_mono = time.monotonic()
        with self._lock:
            self.in_flight = max(0, self.in_flight - 1)
            self._records.append(
                RequestRecord(
                    duration_ms=duration_ms,
                    status_code=status_code,
                    timestamp=now_mono
                )
            )

    def _calculate_percentile(self, sorted_durations: List[float], percentile: float) -> float:
        if not sorted_durations:
            return 0.0
        idx = int(len(sorted_durations) * percentile)
        idx = min(idx, len(sorted_durations) - 1)
        return round(sorted_durations[idx], 2)

    def to_snapshot(self) -> RouteSnapshot:
        """
        Derives all statistical metrics from the exact same window slice.
        """
        with self._lock:
            current_in_flight = self.in_flight
            records = list(self._records)
        sample_size = len(records)

        if sample_size == 0:
            return RouteSnapshot(
                in_flight=current_in_flight,
                sample_size=0,
                avg_latency_ms=0.0,
                p50_latency_ms=0.0,
                p95_latency_ms=0.0,
                p99_latency_ms=0.0,
                error_rate_percent=0.0,
                requests_per_second=0.0
            )

        #Latencies (P50, P95, P99, Avg)
        durations = [r.duration_ms for r in records]
        sorted_durations = sorted(durations)
        avg_lat = round(sum(durations) / sample_size, 2)

        # Error Rate
        server_errors = sum(1 for r in records if r.status_code >= 500)
        error_rate = round((server_errors / sample_size) * 100.0, 2)

        ### RPS Calculation
        now = time.monotonic()
        max_window_seconds = 10.0
        cutoff = now - max_window_seconds

        recent_records = [r for r in records if r.timestamp >= cutoff]

        if not recent_records:
            # Cold start
            rps = 0.0
        elif len(recent_records) == 1:
            time_since = max(now - recent_records[0].timestamp, 0.1)
            rps = round(1.0 / min(time_since, max_window_seconds), 2)
        else:
            # Multiple requests
            oldest_recent_ts = recent_records[0].timestamp
            effective_time = max(now - oldest_recent_ts, 0.1)
            effective_time = min(effective_time, max_window_seconds) # Non zero

            rps = round(len(recent_records) / effective_time, 2)

        return RouteSnapshot(
            in_flight=current_in_flight,
            sample_size=sample_size,
            avg_latency_ms=avg_lat,
            p50_latency_ms=self._calculate_percentile(sorted_durations, 0.50),
            p95_latency_ms=self._calculate_percentile(sorted_durations, 0.95),
            p99_latency_ms=self._calculate_percentile(sorted_durations, 0.99),
            error_rate_percent=error_rate,
            requests_per_second=rps
        )