"""NexusFlow – real-time distributed data and ML platform (shared Python package)."""

__version__ = "0.1.0"

import os

# The tools below report usage to their makers unless told not to. An operator's own setting wins.
for _name, _value in {
    "PREFECT_SERVER_ANALYTICS_ENABLED": "false",
    "DO_NOT_TRACK": "1",
    "MLFLOW_DISABLE_TELEMETRY": "true",
    "FEAST_USAGE": "False",
    "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
}.items():
    os.environ.setdefault(_name, _value)
