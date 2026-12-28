"""Credentials from OpenBao, against a small stand-in for its HTTP API. With a real server: verify_infrastructure.py."""

from __future__ import annotations

import json
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest

from nexusflow import secret_store
from nexusflow.config import Settings

TOKEN = "read-only-token"


@pytest.fixture
def server(monkeypatch, tmp_path):
    stored = {"POSTGRES_PASSWORD": "from-openbao", "JWT_SECRET": "jwt-from-openbao", "SHOPIFY_CLIENT_SECRET": "shpss"}

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            ok = self.headers.get("X-Vault-Token") == TOKEN and self.path == "/v1/secret/data/nexusflow"
            body = {"data": {"data": stored}} if ok else {"errors": ["permission denied"]}
            self.send_response(200 if ok else 403)
            self.end_headers()
            self.wfile.write(json.dumps(body).encode())

        def log_message(self, *_args):
            pass

    httpd = HTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=httpd.serve_forever, daemon=True).start()
    for name in secret_store.secret_names():
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("SECRETS_BACKEND", "openbao")
    monkeypatch.setenv("OPENBAO_ADDR", f"http://127.0.0.1:{httpd.server_port}")
    monkeypatch.setenv("OPENBAO_TOKEN", TOKEN)
    yield httpd
    httpd.shutdown()
    httpd.server_close()


def test_settings_come_from_openbao(server):
    s = Settings(_env_file=None)
    assert s.postgres_password.get_secret_value() == "from-openbao"
    assert s.shopify_client_secret.get_secret_value() == "shpss"
    assert "from-openbao" not in repr(s)


def test_the_process_environment_wins_and_dotenv_loses(server, monkeypatch, tmp_path):
    env = tmp_path / ".env"
    env.write_text("POSTGRES_PASSWORD=from-dotenv\nJWT_SECRET=from-dotenv\n")
    monkeypatch.setenv("JWT_SECRET", "from-environment")
    s = Settings(_env_file=env)
    assert s.jwt_secret.get_secret_value() == "from-environment"
    assert s.postgres_password.get_secret_value() == "from-openbao"


def test_a_refused_token_stops_the_start_without_leaking_it(server, monkeypatch):
    monkeypatch.setenv("OPENBAO_TOKEN", "wrong-token-value")
    monkeypatch.setenv("POSTGRES_PASSWORD", "x")
    with pytest.raises(secret_store.SecretStoreError, match=r"403.*permission denied") as e:
        Settings(_env_file=None)
    assert "wrong-token-value" not in str(e.value)


def test_an_unreachable_server_is_an_error_not_a_fallback(server, monkeypatch, tmp_path):
    env = tmp_path / ".env"
    env.write_text("POSTGRES_PASSWORD=from-dotenv\nJWT_SECRET=from-dotenv\n")
    monkeypatch.setenv("OPENBAO_ADDR", "http://127.0.0.1:9")
    with pytest.raises(secret_store.SecretStoreError, match="cannot be reached"):
        Settings(_env_file=env)


def test_openbao_is_not_contacted_by_default(monkeypatch):
    monkeypatch.setenv("SECRETS_BACKEND", "env")
    monkeypatch.setattr(secret_store, "read", lambda env: pytest.fail("contacted OpenBao"))
    Settings(postgres_password="x", jwt_secret="y", _env_file=None)


def test_every_credential_is_known_by_its_environment_name():
    names = secret_store.secret_names()
    assert {"POSTGRES_PASSWORD", "JWT_SECRET", "SHOPIFY_CLIENT_SECRET", "S3_SECRET_KEY"} <= set(names)
