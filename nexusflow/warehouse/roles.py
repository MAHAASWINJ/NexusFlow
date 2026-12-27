"""Least-privilege PostgreSQL logins, so that a flaw in a service exposes only what that service needs.

    nexusflow_api        reads the warehouse; writes predictions, outcomes, alerts, sessions and the audit log
    nexusflow_receiver   the public webhook receiver: its delivery ledger and source state, nothing it could leak
    nexusflow_readonly   for BI tools: marts and features only

The owner (``POSTGRES_USER``) keeps running loads, dbt, Feast, training and every schema change. A role exists
once its password is set (``POSTGRES_API_PASSWORD``, ...); the stack then starts the service with it.

    python -m nexusflow.warehouse.roles      # create or update; also runs whenever the stack starts PostgreSQL
"""

from __future__ import annotations

import logging
from typing import Any

import psycopg
from psycopg import sql

from nexusflow.config import Settings, get_settings

log = logging.getLogger("nexusflow.roles")

READ_API = ("raw", "marts", "features", "monitoring", "feast_online", "public")
WRITE_API = {
    "monitoring": ("predictions", "audit_log", "alerts", "dq_results", "drift_reports", "source_state",
                   "webhook_deliveries"),
    "raw": ("outcomes",),
    "auth": ("users", "revoked_sessions", "ws_tickets", "rate_counters"),
}  # fmt: skip
WRITE_RECEIVER = {"monitoring": ("webhook_deliveries", "source_state")}


def owns_database(conn: Any) -> bool:
    row = conn.execute(
        "SELECT pg_get_userbyid(datdba) = current_user AS own FROM pg_database WHERE datname = current_database()"
    ).fetchone()
    return bool(row["own"] if isinstance(row, dict) else row[0])


def run_ddl(conn: Any, ddl: str) -> None:
    """Creates missing tables as the owner. Under a restricted role they exist already: ``apply`` made them."""
    if owns_database(conn):
        conn.execute(ddl)


def names(s: Settings) -> dict[str, str]:
    """Role -> password, for the roles that are switched on."""
    configured = {
        "nexusflow_api": s.postgres_api_password,
        "nexusflow_receiver": s.postgres_receiver_password,
        "nexusflow_readonly": s.postgres_readonly_password,
    }
    return {r: p.get_secret_value() for r, p in configured.items() if p and p.get_secret_value()}


def service_env(s: Settings, role: str) -> dict[str, str]:
    password = names(s).get(role)
    return {"POSTGRES_USER": role, "POSTGRES_PASSWORD": password} if password else {}


def _tables(conn: psycopg.Connection) -> None:
    from nexusflow.api import sessions
    from nexusflow.api.security import DDL as AUTH
    from nexusflow.connectors.base import DDL as SOURCES
    from nexusflow.connectors.shopify.deliveries import DDL as DELIVERIES
    from nexusflow.monitoring.drift import DDL as DRIFT
    from nexusflow.quality import DDL as QUALITY
    from nexusflow.warehouse.load import DDL as RAW

    for ddl in (RAW, AUTH, sessions.DDL, SOURCES, DELIVERIES, QUALITY, DRIFT):
        conn.execute(ddl)
    for schema in ("marts", "features", "feast_online"):  # filled later by dbt and Feast
        conn.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(sql.Identifier(schema)))


def _grant(conn: psycopg.Connection, privileges: str, table: str, role: str) -> None:
    schema, name = table.split(".")
    conn.execute(sql.SQL("GRANT {} ON {} TO {}").format(
        sql.SQL(privileges), sql.Identifier(schema, name), sql.Identifier(role)))  # fmt: skip


def _read_schemas(conn: psycopg.Connection, schemas: tuple[str, ...], role: str) -> None:
    r = sql.Identifier(role)
    for schema in schemas:
        n = sql.Identifier(schema)
        conn.execute(sql.SQL("GRANT USAGE ON SCHEMA {} TO {}").format(n, r))
        conn.execute(sql.SQL("GRANT SELECT ON ALL TABLES IN SCHEMA {} TO {}").format(n, r))
        # dbt replaces its tables on every run; the new ones must be readable too
        conn.execute(sql.SQL("ALTER DEFAULT PRIVILEGES IN SCHEMA {} GRANT SELECT ON TABLES TO {}").format(n, r))


def apply(s: Settings) -> list[str]:
    roles = names(s)
    if not roles:
        return []
    with psycopg.connect(s.dsn(), autocommit=True) as conn:
        if not owns_database(conn):
            raise SystemExit("run this as the database owner (POSTGRES_USER)")
        _tables(conn)
        for role, password in roles.items():
            r = sql.Identifier(role)
            if not conn.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (role,)).fetchone():
                conn.execute(sql.SQL("CREATE ROLE {}").format(r))
            conn.execute(sql.SQL(
                "ALTER ROLE {} LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS PASSWORD {}"
            ).format(r, sql.Literal(password)))  # fmt: skip
            conn.execute(sql.SQL("GRANT CONNECT ON DATABASE {} TO {}").format(sql.Identifier(s.postgres_db), r))
        if "nexusflow_api" in roles:
            _read_schemas(conn, READ_API, "nexusflow_api")
            conn.execute("GRANT USAGE ON SCHEMA auth TO nexusflow_api")
            conn.execute("GRANT USAGE ON ALL SEQUENCES IN SCHEMA monitoring TO nexusflow_api")
            for schema, tables in WRITE_API.items():
                for t in tables:
                    # The audit log can be added to, never changed or erased, by the service it watches.
                    rights = "SELECT, INSERT" if t == "audit_log" else "SELECT, INSERT, UPDATE, DELETE"
                    _grant(conn, rights, f"{schema}.{t}", "nexusflow_api")
        if "nexusflow_receiver" in roles:
            conn.execute("GRANT USAGE ON SCHEMA monitoring TO nexusflow_receiver")
            conn.execute("GRANT USAGE ON SEQUENCE monitoring.audit_log_id_seq TO nexusflow_receiver")
            _grant(conn, "INSERT", "monitoring.audit_log", "nexusflow_receiver")
            for schema, tables in WRITE_RECEIVER.items():
                for t in tables:
                    _grant(conn, "SELECT, INSERT, UPDATE", f"{schema}.{t}", "nexusflow_receiver")
        if "nexusflow_readonly" in roles:
            _read_schemas(conn, ("marts", "features"), "nexusflow_readonly")
    if "nexusflow_api" in roles:  # the model registry: read models, move the champion alias
        with psycopg.connect(s.dsn(s.mlflow_db), autocommit=True) as conn:
            conn.execute(sql.SQL("GRANT CONNECT ON DATABASE {} TO nexusflow_api").format(sql.Identifier(s.mlflow_db)))
            conn.execute("GRANT USAGE ON SCHEMA public TO nexusflow_api")
            conn.execute("GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO nexusflow_api")
            conn.execute("GRANT USAGE ON ALL SEQUENCES IN SCHEMA public TO nexusflow_api")
            conn.execute("ALTER DEFAULT PRIVILEGES IN SCHEMA public "
                         "GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO nexusflow_api")  # fmt: skip
            conn.execute("ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT USAGE ON SEQUENCES TO nexusflow_api")
    return list(roles)


if __name__ == "__main__":
    print(f"roles ready: {', '.join(apply(get_settings())) or 'none (no role password is set)'}")
