from collections import defaultdict
from typing import Dict, List, Sequence
from adaptive.profiling.models import ResourceProfileSnapshot, ResourceExecutionRecord


def aggregate_resource_profiles(records: Sequence, total_requests: int) -> Dict[str, ResourceProfileSnapshot]:
    """
    Derives all resource statistics directly from the unified RequestRecord window.
    """
    if total_requests == 0:
        return {}

    # Group all execution records by resource type
    grouped: Dict[str, List[ResourceExecutionRecord]] = defaultdict(list)
    for req in records:
        for exec_record in req.resource_executions:
            grouped[exec_record.resource_type.value].append(exec_record)

    snapshots: Dict[str, ResourceProfileSnapshot] = {}

    for resource_name, exec_list in grouped.items():
        total_calls = len(exec_list)
        if total_calls == 0:
            continue

        durations = [e.duration_ms for e in exec_list]
        sorted_durations = sorted(durations)
        total_duration = sum(durations)
        errors = sum(1 for e in exec_list if not e.success)

        # 95th percentile latency calculation
        p95_idx = min(int(total_calls * 0.95), total_calls - 1)
        p95_latency = round(sorted_durations[p95_idx], 2)

        snapshots[resource_name] = ResourceProfileSnapshot(
            total_calls=total_calls,
            avg_calls_per_request=round(total_calls / total_requests, 2),
            avg_duration_ms=round(total_duration / total_calls, 2),
            p95_duration_ms=p95_latency,
            avg_total_time_per_request_ms=round(total_duration / total_requests, 2),
            error_count=errors
        )

    return snapshots