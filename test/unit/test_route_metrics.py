import math
import random
import threading

import pytest

import adaptive.metrics.tracker as route_metrics
from adaptive.admission.outcomes import CircuitOutcome
from adaptive.instrumentation.types import ResourceType, ResourceUsage
from adaptive.metrics.decay import DecayedHistogram
from adaptive.metrics.tracker import RouteTracker

OK = CircuitOutcome.SUCCESS
FAIL = CircuitOutcome.FAILURE
NEUTRAL = CircuitOutcome.NEUTRAL


class Clock:
    def __init__(self, value: float = 100.0) -> None:
        self.value = value

    def __call__(self) -> float:
        return self.value


def usage(*calls):
    """Build one request's resource totals from (type, success) calls."""

    totals = {}
    for resource_type, success in calls:
        totals.setdefault(resource_type, ResourceUsage()).record(success)
    return totals


@pytest.fixture()
def clock(monkeypatch) -> Clock:
    value = Clock()
    monkeypatch.setattr(route_metrics.time, "monotonic", value)
    return value


# ------------------------------------------------------------ decayed P95


def weighted_p95(events, bounds, now, tau):
    """Brute-force reference: find the range holding the weighted P95, return its largest value.

    Each test duration maps to its own range, so "largest value" is just that duration.
    """

    weights = [0.0] * (len(bounds) + 1)
    maximums = [0.0] * (len(bounds) + 1)
    for moment, duration in events:
        index = next((i for i, bound in enumerate(bounds) if duration <= bound), len(bounds))
        weights[index] += math.exp(-(now - moment) / tau)
        maximums[index] = max(maximums[index], duration)
    target = sum(weights) * 0.95
    cumulative = 0.0
    for index, weight in enumerate(weights):
        cumulative += weight
        if cumulative >= target:
            return maximums[index]
    return maximums[-1]


def test_histogram_p95_matches_brute_force_weighted_quantile_through_rescaling():
    rng = random.Random(11)
    bounds = (10, 20, 50, 100)
    tau = 7.0
    histogram = DecayedHistogram(bounds, tau, now=0.0)
    events = []
    moment = 0.0
    seen = set()
    for _ in range(400):
        moment += rng.random()
        # Mostly fast with a rare slow tail, so P95 moves between normal ranges and overflow.
        duration = rng.choices([5, 15, 40, 80, 300], weights=[40, 30, 20, 8, 2])[0]
        events.append((moment, duration))
        histogram.record(duration, moment)
        expected = weighted_p95(events, bounds, moment, tau)
        assert histogram.p95 == expected
        seen.add(expected)
    assert len(seen & {15, 40, 80}) >= 2  # normal ranges were exercised, not only overflow
    # Forward-decay weights exceed the rescale threshold within this run.
    assert math.exp(moment / tau) > 1e12


def test_p95_is_the_largest_value_in_its_range_not_the_range_limit():
    histogram = DecayedHistogram((100, 250), time_constant_seconds=10.0, now=0.0)
    for duration in (101, 105, 108, 112):
        histogram.record(duration, 0.0)
    assert histogram.p95 == 112  # range limit would report 250, 2.2x too high


def test_histogram_forgets_old_latency():
    histogram = DecayedHistogram((10, 20), time_constant_seconds=2.0, now=0.0)
    for _ in range(50):
        histogram.record(15.0, 0.0)
    assert histogram.p95 == 15.0
    for _ in range(50):
        histogram.record(5.0, 60.0)
    assert histogram.p95 == 5.0


def test_histogram_overflow_reports_recent_maximum_not_ancient_one():
    histogram = DecayedHistogram((10,), time_constant_seconds=1.0, now=0.0)
    histogram.record(900.0, 0.0)
    assert histogram.p95 == 900.0
    histogram.record(100.0, 30.0)
    assert histogram.p95 == 100.0


def test_empty_histogram_reports_zero():
    assert DecayedHistogram((10,), 1.0, 0.0).p95 == 0.0


def test_histogram_survives_a_very_long_idle_period():
    """exp() of a large exponent overflows; the rescale must be decided before calling it."""

    histogram = DecayedHistogram((10, 20), time_constant_seconds=20.0, now=0.0)
    histogram.record(15.0, 0.0)
    histogram.record(5.0, 20.0 * 800)  # ~4.4 hours idle: exp(800) would overflow
    assert histogram.p95 == 5.0
    histogram.record(15.0, 20.0 * 800 + 1.0)
    assert histogram.p95 == 15.0


# ------------------------------------------------------------ route tracker


def sample_size(tracker):
    return tracker.control_view()[0].sample_size


def test_counts_fade_with_the_stable_time_constant(clock):
    tracker = RouteTracker(stable_decay_seconds=10.0)
    tracker.record_completion(10, OK)
    clock.value += 10.0 * math.log(2)
    assert sample_size(tracker) == pytest.approx(0.5)


def test_repeated_reads_do_not_change_values(clock):
    tracker = RouteTracker(stable_decay_seconds=10.0)
    tracker.record_completion(10, OK)
    clock.value += 10.0
    first = sample_size(tracker)
    assert sample_size(tracker) == pytest.approx(first)
    assert first == pytest.approx(math.exp(-1.0))


def test_clock_going_backwards_does_not_inflate_counts(clock):
    tracker = RouteTracker()
    tracker.record_completion(10, OK)
    clock.value -= 5.0
    assert sample_size(tracker) == pytest.approx(1.0)


def test_incremental_fading_equals_direct_weighted_sum(clock):
    tracker = RouteTracker(stable_decay_seconds=5.0)
    moments = [100.0, 101.0, 103.5, 103.5, 109.0]
    for moment in moments:
        clock.value = moment
        tracker.record_completion(10, OK)
    clock.value = 110.0
    expected = sum(math.exp(-(110.0 - moment) / 5.0) for moment in moments)
    assert sample_size(tracker) == pytest.approx(expected)


def test_request_volume_does_not_change_state_size(clock):
    tracker = RouteTracker(latency_bounds_ms=(10, 20))
    for _ in range(5_000):
        tracker.record_completion(10, OK)
    control, _ = tracker.control_view()
    assert control.sample_size == pytest.approx(5_000)
    assert control.p95_latency_ms == 10.0


def test_route_tracker_keeps_no_monitoring_only_state():
    tracker = RouteTracker()
    for name in ("to_snapshot", "record_start", "in_flight", "_requests", "_degraded"):
        assert not hasattr(tracker, name)


def test_control_view_carries_the_estimator_inputs(clock):
    tracker = RouteTracker(latency_bounds_ms=(10, 20))
    tracker.record_completion(
        10,
        OK,
        usage(
            (ResourceType.DATABASE, False),
            (ResourceType.DATABASE, True),
            (ResourceType.EXTERNAL, False),
            (ResourceType.CPU, True),
        ),
    )
    control, _ = tracker.control_view()
    assert control.p95_latency_ms == 10.0
    assert control.cpu_heavy
    assert control.uses_database
    assert control.database_error_rate == pytest.approx(0.5)
    assert control.external_error_rate == pytest.approx(1.0)


def test_route_without_resources_has_no_resource_pressure(clock):
    tracker = RouteTracker()
    tracker.record_completion(10, OK)
    control, _ = tracker.control_view()
    assert not control.cpu_heavy and not control.uses_database
    assert control.database_error_rate == 0.0 and control.external_error_rate == 0.0


def test_dependency_markers_fade_when_the_route_stops_using_them(clock):
    tracker = RouteTracker(stable_decay_seconds=10.0)
    tracker.record_completion(10, OK, usage((ResourceType.CPU, True), (ResourceType.DATABASE, True)))
    clock.value += 100.0
    control, _ = tracker.control_view()
    assert not control.cpu_heavy and not control.uses_database


def test_old_dependency_errors_stop_counting_once_calls_fade(clock):
    tracker = RouteTracker(stable_decay_seconds=10.0)
    tracker.record_completion(10, OK, usage((ResourceType.EXTERNAL, False)))
    assert tracker.control_view()[0].external_error_rate == pytest.approx(1.0)

    # Route keeps serving traffic but no longer calls the external service.
    for _ in range(60):
        clock.value += 1.0
        tracker.record_completion(10, OK)
    control, _ = tracker.control_view()
    assert control.sample_size > 5
    assert control.external_error_rate == 0.0


def test_cpu_call_errors_only_mark_the_route_cpu_heavy(clock):
    tracker = RouteTracker()
    tracker.record_completion(10, OK, usage((ResourceType.CPU, False), (ResourceType.CPU, False)))
    control, evidence = tracker.control_view()
    assert control.cpu_heavy
    assert control.database_error_rate == 0.0 and control.external_error_rate == 0.0
    assert evidence.stable_failure_rate_percent == 0.0


def test_only_full_requests_feed_p95_and_sample_size(clock):
    tracker = RouteTracker(latency_bounds_ms=(10, 100, 1000))
    for _ in range(10):
        tracker.record_completion(500, OK)
    for _ in range(100):
        tracker.record_completion(5, OK, degraded=True)
    control, evidence = tracker.control_view()
    assert control.p95_latency_ms == 500.0  # fast degraded requests do not pull P95 down
    assert control.sample_size == pytest.approx(10)
    assert evidence.stable_eligible_count == pytest.approx(110)  # but all of them count for the circuit


def test_optional_time_is_averaged_over_full_requests(clock):
    tracker = RouteTracker()
    tracker.record_completion(100, OK, optional_ms=60)
    tracker.record_completion(100, OK, optional_ms=20)
    tracker.record_completion(10, OK, degraded=True)
    control, _ = tracker.control_view()
    assert control.optional_ms_per_request == pytest.approx(40)
    assert control.has_optional_work


def test_optional_time_survives_a_long_degraded_period_until_full_requests_fade(clock):
    tracker = RouteTracker(stable_decay_seconds=10.0)
    tracker.record_completion(100, OK, optional_ms=60)
    for _ in range(30):
        clock.value += 1.0
        tracker.record_completion(10, OK, degraded=True)
    assert tracker.control_view()[0].optional_ms_per_request == pytest.approx(60)
    clock.value += 100.0
    assert not tracker.control_view()[0].has_optional_work  # full history faded: relearn in FULL mode


def test_degraded_success_is_a_success_for_the_circuit(clock):
    tracker = RouteTracker()
    tracker.record_completion(10, OK)
    tracker.record_completion(10, OK, degraded=True)
    tracker.record_completion(10, OK, degraded=True)
    tracker.record_completion(10, FAIL)
    assert tracker.circuit_evidence().stable_failure_rate_percent == pytest.approx(25.0)


def test_circuit_evidence_counts_only_eligible_outcomes(clock):
    tracker = RouteTracker()
    for outcome in (OK, FAIL, NEUTRAL, NEUTRAL):
        tracker.record_completion(10, outcome)
    evidence = tracker.circuit_evidence()
    assert evidence.stable_eligible_count == pytest.approx(2.0)
    assert evidence.stable_failure_rate_percent == pytest.approx(50.0)
    assert evidence.fast_failure_rate_percent == pytest.approx(50.0)
    assert evidence.stage_eligible_count == 2


def test_fast_evidence_fades_faster_than_stable_evidence(clock):
    tracker = RouteTracker(stable_decay_seconds=20.0, fast_decay_seconds=3.0)
    for _ in range(20):
        tracker.record_completion(10, FAIL)
    clock.value += 5.0
    evidence = tracker.circuit_evidence()
    assert evidence.fast_eligible_count == pytest.approx(20 * math.exp(-5 / 3))
    assert evidence.stable_eligible_count == pytest.approx(20 * math.exp(-5 / 20))


def test_stage_evidence_resets_and_is_exact(clock):
    tracker = RouteTracker()
    for _ in range(5):
        tracker.record_completion(10, FAIL)
    tracker.reset_stage_evidence()
    clock.value += 600.0
    tracker.record_completion(10, OK)
    tracker.record_completion(10, FAIL)
    evidence = tracker.circuit_evidence()
    assert evidence.stage_eligible_count == 2
    assert evidence.stage_failure_rate_percent == 50.0


def test_empty_tracker_reports_no_data(clock):
    control, evidence = RouteTracker().control_view()
    assert control.sample_size == 0.0 and control.p95_latency_ms == 0.0
    assert not control.has_optional_work
    assert evidence.stable_eligible_count == 0.0 and evidence.stage_eligible_count == 0


@pytest.mark.parametrize(
    "kwargs",
    [
        {"latency_bounds_ms": ()},
        {"latency_bounds_ms": (0, 1)},
        {"latency_bounds_ms": (1, 1)},
        {"latency_bounds_ms": (2, 1)},
        {"latency_bounds_ms": (1, math.nan)},
        {"latency_bounds_ms": (1, math.inf)},
        {"stable_decay_seconds": 0},
        {"stable_decay_seconds": math.nan},
        {"fast_decay_seconds": -1},
        {"fast_decay_seconds": math.inf},
    ],
)
def test_invalid_configuration_is_rejected(kwargs):
    with pytest.raises(ValueError):
        RouteTracker(**kwargs)


@pytest.mark.parametrize("duration", [math.nan, math.inf, -math.inf])
def test_non_finite_route_duration_does_not_mutate_state(clock, duration):
    tracker = RouteTracker()
    with pytest.raises(ValueError, match="duration must be finite"):
        tracker.record_completion(duration, OK)
    assert sample_size(tracker) == 0


def test_negative_durations_are_clamped_to_zero(clock):
    tracker = RouteTracker(latency_bounds_ms=(1, 10))
    tracker.record_completion(-5, OK)
    assert tracker.control_view()[0].p95_latency_ms == 0.0


def test_concurrent_updates_and_reads_are_consistent(clock):
    tracker = RouteTracker(latency_bounds_ms=(10, 20))
    worker_count = 8
    requests_per_worker = 100
    barrier = threading.Barrier(worker_count + 1)
    failures = []

    def worker(worker_id: int) -> None:
        try:
            barrier.wait()
            for index in range(requests_per_worker):
                tracker.record_completion(
                    10,
                    FAIL if (worker_id + index) % 10 == 0 else OK,
                    usage((ResourceType.DATABASE, True)),
                )
        except BaseException as error:  # Captures worker assertion/runtime failures.
            failures.append(error)

    threads = [threading.Thread(target=worker, args=(worker_id,)) for worker_id in range(worker_count)]
    for thread in threads:
        thread.start()
    barrier.wait()
    while any(thread.is_alive() for thread in threads):
        tracker.control_view()
        tracker.circuit_evidence()
    for thread in threads:
        thread.join(timeout=2)

    assert failures == []
    control, evidence = tracker.control_view()
    assert control.sample_size == pytest.approx(worker_count * requests_per_worker)
    assert control.uses_database and control.database_error_rate == 0.0
    assert evidence.stable_failure_rate_percent == pytest.approx(10.0)
