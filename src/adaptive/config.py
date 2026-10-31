from dataclasses import dataclass

@dataclass(frozen=True)
class AdaptiveConfig:
    """
    Immutable
    """
    sampling_interval_seconds: float = 1.0 #collect data 
    monitor_endpoint_path: str = "/monitor"
    track_event_loop_lag: bool = False # To not effect performance
