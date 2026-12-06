"""Data Drift Monitoring: estabilidade de features em PySpark.

Uso::

    from drift_monitor import monitor_snapshots, monitor_safras, add_observation
"""

__version__ = "0.2.0"

from drift_monitor.api import MonitorResult, add_observation, monitor_safras, monitor_snapshots  # noqa: E402

__all__ = ["MonitorResult", "add_observation", "monitor_safras", "monitor_snapshots", "__version__"]
