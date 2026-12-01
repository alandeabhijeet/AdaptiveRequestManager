import math
from typing import Sequence


def require_finite_positive(name: str, value: float) -> None:
    """Validate a finite scalar greater than zero."""

    if not math.isfinite(value) or value <= 0:
        raise ValueError(f"{name} must be finite and positive")


def require_strictly_increasing_positive(name: str, values: Sequence[float]) -> None:
    """Validate fixed histogram bounds once at composition time."""

    if not values or any(not math.isfinite(value) or value <= 0 for value in values):
        raise ValueError(f"{name} must contain finite positive values")
    if any(left >= right for left, right in zip(values, values[1:])):
        raise ValueError(f"{name} must be strictly increasing")
