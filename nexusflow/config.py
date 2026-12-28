"""Validated configuration shared by every NexusFlow Python component.

Values come from environment variables (and `.env` for local runs). Missing or placeholder secrets
fail fast at startup instead of surfacing later as confusing connection errors.

Everything runs natively on the host (no containers): PostgreSQL and Kafka listen on 127.0.0.1, and
the lakehouse, checkpoints, MLflow artifacts and service state live under ``data_dir``.
"""

from __future__ import annotations

from functools import lru_cache
from pathlib import Path
from typing import Literal

from pydantic import Field, SecretStr, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

ROOT = Path(__file__).resolve().parent.parent


# 127.0.0.1 rather than localhost: on Windows "localhost" resolves to ::1 first, and the services
# listen on IPv4 only, so every new connection would first wait for the IPv6 attempt to fail.
class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=ROOT / ".env", env_file_encoding="utf-8", extra="ignore")

    log_format: Literal["text", "json"] = "text"
    data_dir: Path = Field(default=ROOT / "data", validation_alias="NEXUSFLOW_DATA_DIR")

    # Data source (docs/DATA_PIPELINES.md). Live mode fails visibly when its source is unavailable; it never
    # switches to generated data. "synthetic" must be chosen explicitly.
    data_mode: Literal["live", "batch", "synthetic"] = "live"
    data_source: str = "wikimedia"
    wikimedia_stream_url: str = "https://stream.wikimedia.org/v2/stream"
    wikimedia_wikis: list[str] = ["enwiki", "dewiki", "frwiki", "eswiki", "itwiki", "jawiki"]
    wikimedia_contact: str | None = None  # e-mail or URL for the User-Agent, as Wikimedia's policy asks
    wikimedia_history_interval_s: float = Field(default=5, ge=0)  # pause between Action API requests
    wikimedia_idle_timeout_s: float = Field(default=30, gt=0)  # the stream is never silent this long
    # Webhook secrets; an endpoint without its secret is disabled.
    shopify_webhook_secret: SecretStr | None = None
    woocommerce_webhook_secret: SecretStr | None = None
    stripe_webhook_secret: SecretStr | None = None
    generic_webhook_secret: SecretStr | None = None
    # REST API of a WooCommerce shop (docs/woocommerce.md): catches up on webhooks that did not arrive.
    woocommerce_url: str | None = Field(default=None, pattern=r"^https?://\S+$")
    woocommerce_consumer_key: SecretStr | None = None
    woocommerce_consumer_secret: SecretStr | None = None

    # PostgreSQL
    postgres_host: str = "127.0.0.1"
    postgres_port: int = 15432
    postgres_user: str = "nexusflow"
    postgres_password: SecretStr
    postgres_db: str = "nexusflow"
    mlflow_db: str = "mlflow"
    # Least-privilege logins for the API and the public webhook receiver (nexusflow/warehouse/roles.py). When a
    # password is set, the service uses its own role; otherwise it uses the owner's login above.
    postgres_api_password: SecretStr | None = None
    postgres_receiver_password: SecretStr | None = None
    postgres_readonly_password: SecretStr | None = None  # for BI tools; no service uses it

    # Kafka
    kafka_bootstrap: str = Field(default="127.0.0.1:19092", validation_alias="KAFKA_BOOTSTRAP_SERVERS")
    kafka_topic_partitions: int = Field(default=6, ge=1, le=64)
    # Replication of the platform's topics when they are created. 1 for the single local broker; the
    # distributed profile (3 brokers) uses 3 and 2, so a write acknowledged with acks=all is on two
    # brokers and one broker can fail without losing data or availability.
    kafka_replication_factor: int = Field(default=1, ge=1, le=5)
    kafka_min_insync_replicas: int = Field(default=1, ge=1, le=5)

    # Where the lake lives (docs/OBJECT_STORAGE.md): "local" is data/lake; "s3" is a bucket on any S3-compatible
    # server, by default the SeaweedFS that `stack up storage` runs on this machine. No cloud account is involved.
    # With "local", the same server can still hold copies (python -m nexusflow.objectstore push).
    storage_backend: Literal["local", "s3"] = "local"
    s3_endpoint_url: str = Field(default="http://127.0.0.1:18333", pattern=r"^https?://[^/\s]+$")
    s3_bucket: str = Field(default="nexusflow", pattern=r"^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$")
    s3_region: str = "us-east-1"  # part of the S3 signature; self-hosted servers accept any value
    s3_access_key: SecretStr | None = None
    s3_secret_key: SecretStr | None = None
    s3_retention_days: int = Field(default=0, ge=0)  # `objectstore cleanup`: 0 keeps every copy

    # Log files in data/run (nexusflow/housekeeping.py)
    log_max_mb: int = Field(default=20, ge=1)  # a larger file is rotated
    log_keep_files: int = Field(default=3, ge=0)  # rotated files kept per service
    log_retention_days: int = Field(default=7, ge=1)
    loki_url: str = "http://127.0.0.1:13100"

    # Where credentials come from: "env" (environment variables and .env) or "openbao" (docs/SECRETS.md).
    secrets_backend: Literal["env", "openbao"] = "env"

    # Spark streaming (streaming/jobs/stream_events.py)
    stream_trigger: str = "30 seconds"
    max_offsets_per_trigger: int = Field(default=20_000, ge=1)
    # Partitions the Kafka input is coalesced to before Python validation. Each partition is one Python task,
    # and on Windows every task starts a new Python worker (about 3 s), so more partitions than cores only
    # adds start-up cost. 0 means Spark's default parallelism (the number of cores Spark was given).
    validation_partitions: int = Field(default=0, ge=0, le=1024)

    # API security
    jwt_secret: SecretStr
    jwt_ttl_minutes: int = Field(default=30, ge=1, le=24 * 60)
    cors_origins: list[str] = ["http://127.0.0.1:15173", "http://localhost:15173"]
    rate_limit_per_minute: int = Field(default=300, ge=1)
    rate_limit_login_per_minute: int = Field(default=10, ge=1)
    rate_limit_service_per_minute: int = Field(default=6000, ge=1)
    rate_limit_store: Literal["memory", "postgres"] = "memory"  # postgres: shared by several API processes
    session_max_hours: float = Field(default=12, gt=0, le=24 * 7)  # tokens are renewed in use, up to this age
    grafana_admin_password: SecretStr | None = None
    live_feed_enabled: bool = True  # the API's own Kafka consumer (off in tests without Kafka)
    # Clients allowed to read /metrics without a token (Prometheus scrapes from the same machine locally;
    # in container deployments add the scraper's address).
    metrics_allowed_clients: list[str] = ["127.0.0.1", "::1", "testclient"]

    # Services
    api_port: int = 18000
    prefect_port: int = 14200
    spark_ui_port: int = 14040
    prometheus_url: str = "http://127.0.0.1:19090"  # history charts (Kafka throughput, Spark lag)

    # Monitoring thresholds
    drift_psi_warn: float = Field(default=0.1, gt=0)
    drift_psi_alert: float = Field(default=0.25, gt=0)
    dq_invalid_rate_alert: float = Field(default=0.05, ge=0, le=1)

    # Shopify (docs/shopify.md). Off until the store address and the app's credentials are set.
    shopify_store_domain: str | None = None
    shopify_client_id: str | None = None
    shopify_client_secret: SecretStr | None = None  # also signs the app's webhooks
    shopify_access_token: SecretStr | None = None  # only for older custom apps with a static Admin API token
    shopify_api_version: str = Field(default="2026-10", pattern=r"^\d{4}-(01|04|07|10)$")
    shopify_webhook_url: str | None = None  # public https address that forwards to the webhook receiver
    receiver_port: int = 18010  # the only port a tunnel should expose

    @field_validator("postgres_password", "jwt_secret")
    @classmethod
    def _not_placeholder(cls, v: SecretStr) -> SecretStr:
        if v.get_secret_value() in {"", "CHANGE_ME"}:
            raise ValueError("secret is unset or still the CHANGE_ME placeholder; run scripts/init_env.py")
        return v

    @model_validator(mode="after")
    def _s3_needs_credentials(self) -> Settings:
        if self.storage_backend == "s3" and not (self.s3_access_key and self.s3_secret_key):
            raise ValueError("STORAGE_BACKEND=s3 needs S3_ACCESS_KEY and S3_SECRET_KEY (docs/OBJECT_STORAGE.md)")
        return self

    @classmethod
    def settings_customise_sources(
        cls, settings_cls, init_settings, env_settings, dotenv_settings, file_secret_settings
    ):  # fmt: skip
        from nexusflow.secret_store import OpenBaoSource

        # The process environment wins, then OpenBao (only when chosen), then .env.
        return init_settings, env_settings, OpenBaoSource(settings_cls, env_settings, dotenv_settings), dotenv_settings

    def pseudonym_salt(self) -> str:
        """Stable, installation-specific key for hashing public user names (derived from an existing secret)."""
        import hashlib

        return hashlib.sha256(b"nexusflow-pseudonym|" + self.jwt_secret.get_secret_value().encode()).hexdigest()

    @property
    def lake_uri(self) -> str | None:
        """s3://bucket/lake when the lake lives in object storage, else None."""
        return f"s3://{self.s3_bucket}/lake" if self.storage_backend == "s3" else None

    @property
    def lake_root(self) -> Path:
        return self.data_dir / "lake"

    @property
    def checkpoint_root(self) -> Path:
        return self.data_dir / "checkpoints"

    @property
    def mlflow_artifact_root(self) -> Path:
        return self.data_dir / "mlartifacts"

    def dsn(self, db: str | None = None) -> str:
        return (
            f"postgresql://{self.postgres_user}:{self.postgres_password.get_secret_value()}"
            f"@{self.postgres_host}:{self.postgres_port}/{db or self.postgres_db}"
        )

    @property
    def warehouse_dsn(self) -> str:
        return self.dsn()

    @property
    def mlflow_tracking_uri(self) -> str:
        # MLflow talks to PostgreSQL directly; no tracking server process is needed.
        return self.dsn(self.mlflow_db).replace("postgresql://", "postgresql+psycopg://", 1)


@lru_cache
def get_settings() -> Settings:
    return Settings()  # required fields come from the environment
