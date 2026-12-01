"""Optional, independently enabled monitoring for ``adaptive``.

Serves a read-only snapshot of the library's state over HTTP and/or gRPC, on
separate ports, protected by an API token. The core library never imports this
package. Install with ``pip install adaptive[monitoring]``.

Example:
    from adaptive.monitoring import Monitoring, MonitoringConfig

    Monitoring(adaptive, MonitoringConfig.from_env()).attach(app)
"""

from adaptive.monitoring.config import MonitoringConfig
from adaptive.monitoring.runtime import Monitoring

__all__ = ["Monitoring", "MonitoringConfig"]
