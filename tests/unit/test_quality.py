"""The surge check looks at the worst 10 minutes per origin."""

from __future__ import annotations

from nexusflow.quality import worst_group


def test_a_backfill_does_not_hide_bad_live_records():
    groups = [("batch", 1, 175_000, 1_000), ("live", 1, 1_200, 800), ("live", 2, 1_900, 10)]
    worst = worst_group(groups)
    assert worst is not None and worst[:2] == ("live", 1)
    assert sum(g[3] for g in groups) / sum(g[2] + g[3] for g in groups) < 0.05  # the plain hourly rate would pass


def test_a_few_records_are_not_a_surge():
    assert worst_group([("live", 1, 3, 2)]) is None
