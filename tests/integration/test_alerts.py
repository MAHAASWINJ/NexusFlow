"""A lasting problem is one open alert, not a new one at every scheduled check."""

from __future__ import annotations

import psycopg
import pytest

from nexusflow.config import get_settings
from nexusflow.quality import DDL, raise_alert

pytestmark = pytest.mark.integration


def test_an_open_alert_is_refreshed_and_an_acknowledged_one_is_raised_again():
    try:
        conn = psycopg.connect(get_settings().warehouse_dsn, connect_timeout=3)
    except psycopg.OperationalError as exc:
        pytest.skip(f"PostgreSQL not reachable: {exc}")
    title = "integration test: never committed"
    rows = "SELECT details->>'n' FROM monitoring.alerts WHERE title = %s ORDER BY id"
    try:
        conn.execute(DDL)  # a new installation has no monitoring tables before the first quality check
        raise_alert(conn, "test", "warning", title, '{"n": 1}')
        raise_alert(conn, "test", "warning", title, '{"n": 2}')
        assert conn.execute(rows, (title,)).fetchall() == [("2",)]
        conn.execute("UPDATE monitoring.alerts SET acknowledged_at = now() WHERE title = %s", (title,))
        raise_alert(conn, "test", "warning", title, '{"n": 3}')
        assert conn.execute(rows, (title,)).fetchall() == [("2",), ("3",)]
    finally:
        conn.rollback()
        conn.close()
