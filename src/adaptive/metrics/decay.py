"""Recent-latency histogram with a cached P95."""

from __future__ import annotations

import bisect
import math
from collections.abc import Sequence

# Forward-decay weights grow over time; rescale once a new weight would exceed
# exp(_RESCALE_EXPONENT) (about 1e12), long before floats lose precision.
_RESCALE_EXPONENT = math.log(1e12)
_P95 = 0.95


class DecayedHistogram:
    """Fixed-bound histogram where older latencies count exponentially less.

    Uses forward decay: a new event gets weight ``exp((now - origin) / tau)``
    instead of shrinking every stored count. Only relative weights matter for a
    quantile, so recording costs one ``exp`` and reads cost nothing.
    """

    __slots__ = ("_bounds", "_counts", "_maximums", "_tau", "_origin", "_total", "_p95")

    def __init__(self, bounds_ms: Sequence[float], time_constant_seconds: float, now: float) -> None:
        self._bounds = tuple(bounds_ms)
        self._counts = [0.0] * (len(self._bounds) + 1)
        self._maximums = [0.0] * (len(self._bounds) + 1)
        self._tau = time_constant_seconds
        self._origin = now
        self._total = 0.0
        self._p95 = 0.0

    @property
    def p95(self) -> float:
        """Cached P95: the recent maximum of the range that contains P95.

        The true P95 lies in that range and cannot exceed the largest value
        recorded there, so this is a safe upper bound that is much tighter
        than the range's upper limit (ranges are up to 2.5x wide).
        """

        return self._p95

    def record(self, duration_ms: float, now: float) -> None:
        """Add one latency and refresh the cached P95."""

        exponent = (now - self._origin) / self._tau
        if exponent > _RESCALE_EXPONENT:
            # Check the exponent, not exp(): after a long idle period exp()
            # would overflow. Old counts shrink to (almost) zero, as they should.
            self._rescale(math.exp(-exponent), now)
            weight = 1.0
        else:
            weight = math.exp(exponent)
        index = bisect.bisect_left(self._bounds, duration_ms)
        # Forget an old maximum once its slot weight is negligible.
        if self._counts[index] < weight * 0.01:
            self._maximums[index] = duration_ms
        elif duration_ms > self._maximums[index]:
            self._maximums[index] = duration_ms
        self._counts[index] += weight
        self._total += weight
        self._p95 = self._find_p95()

    def _rescale(self, factor: float, now: float) -> None:
        self._counts = [count * factor for count in self._counts]
        self._total *= factor
        self._origin = now

    def _find_p95(self) -> float:
        target = self._total * _P95
        cumulative = 0.0
        for index, count in enumerate(self._counts):
            cumulative += count
            if cumulative >= target:
                return self._maximums[index]
        return self._maximums[-1]
