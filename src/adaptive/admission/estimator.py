from typing import Optional
from adaptive.admission.config import AdmissionConfig
from adaptive.monitoring.models import MetricsSnapshot
from adaptive.monitoring.route_metrics import RouteSnapshot

def estimate_execution_time(
    route_snapshot: Optional[RouteSnapshot],
    system_snapshot: MetricsSnapshot,
    config: AdmissionConfig
) -> float:
    if not route_snapshot or route_snapshot.sample_size < config.min_samples_for_prediction:
        # Not enough data to make a prediction, fallback to default deadline
        return 10.0  # Cold start default

    baseline_ms = route_snapshot.p95_latency_ms

    # Dynamic Pressure Multiplier (Phi_pressure)
    pressure_multiplier = 1.0

    # CPU & Event Loop Lag Penalty
    if "cpu" in route_snapshot.resources or system_snapshot.cpu_percent > 70.0:
        if system_snapshot.cpu_percent > 70.0:
            cpu_factor = (system_snapshot.cpu_percent - 70.0) / 30.0  # Scales 0.0 -> 1.0
            pressure_multiplier += cpu_factor

        if system_snapshot.event_loop_lag_ms > 10.0:
            lag_factor = system_snapshot.event_loop_lag_ms / 50.0     # 50ms lag = +1.0x penalty
            pressure_multiplier += lag_factor

    # Database Degradation Penalty
    if "database" in route_snapshot.resources:
        db_stats = route_snapshot.resources["database"]
        if db_stats.error_count > 0:
            # Errors in window indicate lock contention or pool exhaustion
            pressure_multiplier += min(2.0, (db_stats.error_count / db_stats.total_calls) * 3.0)

    # External Service Latency Degradation Penalty
    if "external" in route_snapshot.resources:
        ext_stats = route_snapshot.resources["external"]
        if ext_stats.error_count > 0:
            pressure_multiplier += 1.5

    # Queuing Delay (T_queue) via Little's Law
    # If requests are backed up, new requests must wait for in-flight tasks to drain
    queue_delay_ms = 0.0
    if route_snapshot.in_flight > 0:
        effective_rps = max(route_snapshot.requests_per_second, 1.0)
        # Queuing time = Current Queue Depth / Processing Rate
        queue_delay_ms = (route_snapshot.in_flight / effective_rps) * 1000.0

    # Final Combined Estimate
    estimated_ms = (baseline_ms * pressure_multiplier) + queue_delay_ms
    
    # Clamp to reasonable bounds (0.1ms to 60,000ms)
    return round(max(0.1, min(estimated_ms, 60000.0)), 2)