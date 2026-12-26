from datetime import UTC, datetime

from nexusflow.api.routes.monitoring import _as_datetime


def test_timestamps_from_postgres_and_prefect_sort_together():
    pg = datetime(2026, 12, 26, 14, 0, tzinfo=UTC)
    prefect = "2026-12-26T13:30:00.123456Z"
    naive = datetime(2026, 12, 26, 14, 30)
    ordered = sorted([_as_datetime(pg), _as_datetime(prefect), _as_datetime(naive)])
    assert [d.hour * 60 + d.minute for d in ordered] == [13 * 60 + 30, 14 * 60, 14 * 60 + 30]
    assert all(d.tzinfo is not None for d in ordered)
