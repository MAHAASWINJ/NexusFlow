"""Feast feature store: PostgreSQL offline store (dbt feature tables), online store and SQL registry.

The repository configuration is built in code from the shared settings, so credentials never live in
a feature_store.yaml file.

    python -m nexusflow.features.store apply          # register entities and feature views
    python -m nexusflow.features.store materialize    # load the latest feature values into the online store
"""

from __future__ import annotations

import logging
import sys
from datetime import UTC, datetime, timedelta
from functools import lru_cache

from feast import FeatureStore, RepoConfig

from nexusflow.config import ROOT, Settings, get_settings

log = logging.getLogger("nexusflow.features")
REPO_PATH = ROOT / "features"


def repo_config(s: Settings) -> RepoConfig:
    pg = {
        "host": s.postgres_host,
        "port": s.postgres_port,
        "database": s.postgres_db,
        "user": s.postgres_user,
        "password": s.postgres_password.get_secret_value(),
        "sslmode": "disable",
    }  # the cluster listens on 127.0.0.1 only
    registry_uri = s.dsn().replace("postgresql://", "postgresql+psycopg://", 1)
    return RepoConfig(
        project="nexusflow",
        provider="local",
        registry={
            "registry_type": "sql",
            "path": registry_uri,
            "cache_ttl_seconds": 60,
            "sqlalchemy_config_kwargs": {"pool_pre_ping": True},
        },
        offline_store={"type": "postgres", **pg, "db_schema": "features"},
        online_store={"type": "postgres", **pg, "db_schema": "feast_online"},
        entity_key_serialization_version=3,
        repo_path=str(REPO_PATH),
    )


@lru_cache
def get_store() -> FeatureStore:
    REPO_PATH.mkdir(exist_ok=True)
    return FeatureStore(config=repo_config(get_settings()))


def apply() -> list[str]:
    import psycopg

    from nexusflow.features.definitions import OBJECTS

    s = get_settings()
    with psycopg.connect(s.warehouse_dsn, autocommit=True) as conn:
        conn.execute("CREATE SCHEMA IF NOT EXISTS feast_online")
    store = get_store()
    store.apply(OBJECTS)
    names = [o.name for o in OBJECTS]
    log.info("applied %s", names)
    return names


def materialize(end: datetime | None = None, lookback_days: int = 3) -> datetime:
    """Load the newest feature values (as of ``end``) into the online store."""
    end = end or datetime.now(UTC)
    store = get_store()
    store.materialize(start_date=end - timedelta(days=lookback_days), end_date=end)
    log.info("materialized feature views up to %s", end.isoformat())
    return end


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    cmd = sys.argv[1] if len(sys.argv) > 1 else "apply"
    if cmd == "materialize":
        materialize()
    else:
        apply()
