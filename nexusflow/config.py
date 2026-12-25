"""Validated configuration shared by every NexusFlow Python component.

Values come from environment variables (and `.env` for local runs). Missing or placeholder secrets
fail fast at startup instead of surfacing later as confusing connection errors.
"""
from __future__ import annotations

from functools import lru_cache
from pathlib import Path

from pydantic import Field, SecretStr, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

ROOT = Path(__file__).resolve().parent.parent


# Host-side defaults use 127.0.0.1 rather than localhost: on Windows "localhost" resolves to ::1 first,
# Docker publishes ports on IPv4 only, and every connection would first wait for the IPv6 attempt to fail.
class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=ROOT / ".env", env_file_encoding="utf-8", extra="ignore")

    # PostgreSQL
    postgres_host: str = "127.0.0.1"
    postgres_port: int = 15432
    postgres_user: str = "nexusflow"
    postgres_password: SecretStr
    postgres_db: str = "nexusflow"

    # Kafka
    kafka_bootstrap: str = Field(default="127.0.0.1:19092", validation_alias="KAFKA_BOOTSTRAP_SERVERS")
    kafka_topic_partitions: int = Field(default=6, ge=1, le=64)

    # MinIO / S3
    s3_endpoint: str = Field(default="http://127.0.0.1:19000", validation_alias="S3_ENDPOINT_URL")
    minio_root_user: str
    minio_root_password: SecretStr
    lake_bucket: str = "nexusflow-lake"
    mlflow_bucket: str = "nexusflow-mlflow"

    # MLflow
    mlflow_tracking_uri: str = "http://127.0.0.1:15000"

    # Monitoring thresholds
    drift_psi_warn: float = Field(default=0.1, gt=0)
    drift_psi_alert: float = Field(default=0.25, gt=0)
    dq_invalid_rate_alert: float = Field(default=0.05, ge=0, le=1)

    @field_validator("postgres_password", "minio_root_password")
    @classmethod
    def _not_placeholder(cls, v: SecretStr) -> SecretStr:
        if v.get_secret_value() in {"", "CHANGE_ME"}:
            raise ValueError("secret is unset or still the CHANGE_ME placeholder; run scripts/init_env.py")
        return v

    @property
    def warehouse_dsn(self) -> str:
        return (f"postgresql://{self.postgres_user}:{self.postgres_password.get_secret_value()}"
                f"@{self.postgres_host}:{self.postgres_port}/{self.postgres_db}")


@lru_cache
def get_settings() -> Settings:
    return Settings()  # type: ignore[call-arg]  # required fields come from the environment
