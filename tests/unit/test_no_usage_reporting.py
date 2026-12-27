"""Prefect, MLflow and dbt must not send usage statistics from a local platform."""

import subprocess
import sys


def test_usage_reporting_is_off_for_commands_run_directly():
    code = (
        "import orchestration, prefect.settings as p, mlflow.telemetry.utils as m, os;"
        "assert p.get_current_settings().server.analytics_enabled is False;"
        "assert m.is_telemetry_disabled();"
        "assert os.environ['DBT_SEND_ANONYMOUS_USAGE_STATS'] == 'false'"
    )
    out = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, timeout=120)
    assert out.returncode == 0, out.stderr[-800:]
