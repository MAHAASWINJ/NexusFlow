"""The services' database logins can do their work and nothing else (nexusflow/warehouse/roles.py)."""

from __future__ import annotations

import psycopg
import pytest

from nexusflow.config import get_settings
from nexusflow.warehouse import roles

pytestmark = pytest.mark.integration


@pytest.fixture(scope="module")
def login():
    s = get_settings()
    configured = roles.names(s)
    if len(configured) < 3:
        pytest.skip("the role passwords are not configured")
    try:
        psycopg.connect(s.warehouse_dsn, connect_timeout=3).close()
    except psycopg.OperationalError as exc:
        pytest.skip(f"PostgreSQL not reachable: {exc}")
    roles.apply(s)

    def connect(role: str) -> psycopg.Connection:
        return psycopg.connect(host=s.postgres_host, port=s.postgres_port, dbname=s.postgres_db, user=role,
                               password=configured[role])  # fmt: skip

    return connect


def denied(conn: psycopg.Connection, statement: str) -> bool:
    try:
        conn.execute(statement)
    except psycopg.errors.InsufficientPrivilege:
        return True
    finally:
        conn.rollback()
    return False


def test_the_public_receiver_cannot_read_business_data_or_accounts(login):
    with login("nexusflow_receiver") as conn:
        for table in ("raw.events", "auth.users", "monitoring.predictions", "monitoring.audit_log"):
            assert denied(conn, f"SELECT 1 FROM {table} LIMIT 1"), table
        conn.execute("SELECT count(*) FROM monitoring.webhook_deliveries")
        conn.execute("INSERT INTO monitoring.audit_log (action) VALUES ('role_test')")
        conn.rollback()


def test_the_api_cannot_change_records_history_or_the_schema(login):
    with login("nexusflow_api") as conn:
        for statement in ("DELETE FROM raw.events", "UPDATE monitoring.audit_log SET action = 'x'",
                          "DELETE FROM monitoring.audit_log", "DROP TABLE raw.events",
                          "CREATE TABLE raw.mine (x int)", "CREATE ROLE intruder"):  # fmt: skip
            assert denied(conn, statement), statement
        conn.execute("SELECT count(*) FROM raw.quarantine")
        conn.execute("INSERT INTO monitoring.audit_log (action) VALUES ('role_test')")
        conn.rollback()


def test_read_only_login_writes_nothing_and_sees_new_tables(login):
    with psycopg.connect(get_settings().warehouse_dsn) as owner, login("nexusflow_readonly") as conn:
        owner.execute("CREATE TABLE marts.role_test AS SELECT 1 AS x")  # as dbt does on every run
        owner.commit()
        try:
            assert conn.execute("SELECT x FROM marts.role_test").fetchone() == (1,)
            conn.rollback()
            assert denied(conn, "INSERT INTO marts.role_test VALUES (2)")
            assert denied(conn, "SELECT 1 FROM raw.events LIMIT 1")
        finally:
            conn.rollback()
            owner.execute("DROP TABLE marts.role_test")
            owner.commit()
