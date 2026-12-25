"""Idempotent platform bootstrap: storage buckets and Kafka topics.

Usage: python -m nexusflow.bootstrap
"""
from __future__ import annotations

import logging

import boto3
from botocore.exceptions import ClientError

from nexusflow.config import Settings, get_settings
from nexusflow.kafka.topics import ensure_topics

log = logging.getLogger("nexusflow.bootstrap")


def s3_client(settings: Settings):
    return boto3.client(
        "s3", endpoint_url=settings.s3_endpoint, aws_access_key_id=settings.minio_root_user,
        aws_secret_access_key=settings.minio_root_password.get_secret_value(), region_name="us-east-1",
    )


def ensure_buckets(settings: Settings) -> list[str]:
    s3 = s3_client(settings)
    created = []
    for bucket in (settings.lake_bucket, settings.mlflow_bucket):
        try:
            s3.head_bucket(Bucket=bucket)
        except ClientError as exc:
            if exc.response["Error"]["Code"] not in {"404", "NoSuchBucket"}:
                raise
            s3.create_bucket(Bucket=bucket)
            created.append(bucket)
    return created


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    settings = get_settings()
    created = ensure_buckets(settings)
    log.info("buckets ready (created: %s)", ", ".join(created) or "none")
    topics = ensure_topics(settings.kafka_bootstrap, settings.kafka_topic_partitions)
    log.info("topics ready (created: %s)", ", ".join(topics) or "none")


if __name__ == "__main__":
    main()
