"""SparkSession construction and lakehouse paths, configured from environment variables."""
from __future__ import annotations

import os

from pyspark.sql import SparkSession


def env(name: str, default: str | None = None) -> str:
    value = os.environ.get(name, default)
    if value is None:
        raise RuntimeError(f"environment variable {name} is required")
    return value


def lake_path(*parts: str) -> str:
    return "s3a://" + "/".join([env("LAKE_BUCKET", "nexusflow-lake"), *parts])


def checkpoint_path(query: str) -> str:
    # Checkpoints live on a local volume: offset/commit logs rely on atomic renames, which S3 lacks.
    return os.path.join(env("CHECKPOINT_DIR", "/checkpoints"), query)


def build_spark(app_name: str) -> SparkSession:
    endpoint = env("S3_ENDPOINT_URL", "http://minio:9000")
    return (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", env("SPARK_SHUFFLE_PARTITIONS", "4"))
        .config("spark.sql.streaming.stateStore.providerClass",
                "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider")
        .config("spark.sql.execution.arrow.maxRecordsPerBatch", "5000")
        .config("spark.hadoop.fs.s3a.endpoint", endpoint)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", str(endpoint.startswith("https")).lower())
        .config("spark.hadoop.fs.s3a.access.key", env("MINIO_ROOT_USER"))
        .config("spark.hadoop.fs.s3a.secret.key", env("MINIO_ROOT_PASSWORD"))
        .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
        .config("spark.hadoop.fs.s3a.endpoint.region", "us-east-1")
        .getOrCreate()
    )
