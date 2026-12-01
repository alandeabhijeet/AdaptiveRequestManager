from enum import Enum
from typing import Optional


class CircuitOutcome(str, Enum):
    """Circuit-relevant result of one executed request."""

    SUCCESS = "SUCCESS"
    NEUTRAL = "NEUTRAL"
    FAILURE = "FAILURE"


def classify_http_outcome(
    status_code: Optional[int],
    *,
    raised_exception: bool = False,
    cancelled: bool = False,
) -> CircuitOutcome:
    """Classify completion once for route evidence and recovery decisions."""

    if cancelled:
        return CircuitOutcome.NEUTRAL
    if raised_exception or status_code is None or status_code >= 500:
        return CircuitOutcome.FAILURE
    if 200 <= status_code < 400:
        return CircuitOutcome.SUCCESS
    return CircuitOutcome.NEUTRAL
