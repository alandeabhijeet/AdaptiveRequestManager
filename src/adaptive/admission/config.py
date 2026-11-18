from dataclasses import dataclass

@dataclass(frozen=True)
class AdmissionConfig:
    """
    Configuration for the admission control system.
    """
    # System Overload
    emergency_cpu_percent: float = 90.0
    emergency_loop_lag_ms: float = 50.0

    default_deadline_ms: float = 1000.0
    min_samples_for_prediction: int = 5 # Minimum requests before trusting historical stats

    # Degradation
    circuit_degraded_error_rate: float = 15.0
    circuit_shedding_error_rate: float = 50.0

    # Probabilistic Half-Open Prober
    probe_percentage: float = 0.05
    consecutive_probes_to_heal: int = 3