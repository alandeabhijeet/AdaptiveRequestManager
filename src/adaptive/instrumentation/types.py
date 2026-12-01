from dataclasses import dataclass
from enum import Enum


class ResourceType(Enum):
    """Dependency categories that affect the time estimate.

    * ``CPU``: marks a route as CPU-heavy, so event-loop CPU pressure applies to it.
    * ``DATABASE``: error rate and thread-pool saturation raise the estimate.
    * ``EXTERNAL``: error rate raises the estimate.
    """

    DATABASE = "database"
    CPU = "cpu"
    EXTERNAL = "external"


@dataclass(slots=True)
class ResourceUsage:
    """Running call and error totals for one resource category in one request."""

    total_calls: int = 0
    error_count: int = 0

    def record(self, success: bool) -> None:
        """Add one call."""

        self.total_calls += 1
        self.error_count += not success

    def copy(self) -> "ResourceUsage":
        """Return a detached copy safe to read while the source keeps changing."""

        return ResourceUsage(self.total_calls, self.error_count)
