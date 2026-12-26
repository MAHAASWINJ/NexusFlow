"""PostgreSQL access for the API: a small connection pool and dict-returning helpers."""

from __future__ import annotations

from decimal import Decimal
from functools import lru_cache
from typing import Any

from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool

from nexusflow.config import get_settings


@lru_cache
def pool() -> ConnectionPool:
    return ConnectionPool(
        get_settings().warehouse_dsn,
        min_size=1,
        max_size=6,
        open=True,
        kwargs={"autocommit": True, "row_factory": dict_row},
        timeout=10,
    )


def _clean(row: dict[str, Any]) -> dict[str, Any]:
    return {k: float(v) if isinstance(v, Decimal) else v for k, v in row.items()}


def rows(sql: str, params: tuple | dict = ()) -> list[dict[str, Any]]:
    with pool().connection() as conn:
        return [_clean(r) for r in conn.execute(sql, params).fetchall()]


def one(sql: str, params: tuple | dict = ()) -> dict[str, Any] | None:
    found = rows(sql, params)
    return found[0] if found else None


def execute(sql: str, params: tuple | dict = ()) -> int:
    with pool().connection() as conn:
        return conn.execute(sql, params).rowcount


def table_exists(qualified: str) -> bool:
    r = one("SELECT to_regclass(%s) IS NOT NULL AS ok", (qualified,))
    return bool(r and r["ok"])
