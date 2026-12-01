from typing import Tuple


# Millisecond upper bounds of the recent-latency histogram used for P95.
DEFAULT_LATENCY_BOUNDS_MS: Tuple[float, ...] = (
    1.0,
    2.0,
    5.0,
    10.0,
    20.0,
    50.0,
    100.0,
    250.0,
    500.0,
    1_000.0,
    2_500.0,
    5_000.0,
    10_000.0,
    30_000.0,
    60_000.0,
)

# Time constants of the fading route counters. About 95% of an average's weight
# comes from the last 3 x tau seconds, so 20 s behaves like a 60 s window and
# 3 s like a 10 s window.
DEFAULT_STABLE_DECAY_SECONDS = 20.0
DEFAULT_FAST_DECAY_SECONDS = 3.0
