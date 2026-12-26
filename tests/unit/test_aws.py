"""AWS integrations without an AWS account: MSK IAM token signing, Kafka client configuration, S3 lake sync."""

from __future__ import annotations

import base64
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import parse_qs, urlparse

import pytest
from botocore.credentials import Credentials
from pydantic import ValidationError

from nexusflow.aws import AwsError, msk, s3
from nexusflow.config import Settings

BASE = {"postgres_password": "x", "jwt_secret": "test-secret-value"}
FIXED = datetime(2026, 12, 26, 12, 0, 0, tzinfo=UTC)


def decode(token: str) -> tuple[str, dict[str, list[str]]]:
    url = base64.urlsafe_b64decode(token + "=" * (-len(token) % 4)).decode()
    parsed = urlparse(url)
    return f"{parsed.scheme}://{parsed.netloc}{parsed.path}", parse_qs(parsed.query)


# --- MSK IAM ---------------------------------------------------------------------------------------


@pytest.fixture
def fixed_clock(monkeypatch):
    import botocore.auth

    monkeypatch.setattr(botocore.auth, "get_current_datetime", lambda: FIXED.replace(tzinfo=None))


def test_msk_token_is_a_presigned_kafka_connect_request(fixed_clock):
    creds = Credentials("AKIDEXAMPLE", "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY")
    token, expiry = msk.auth_token("eu-west-1", creds)
    assert "=" not in token  # unpadded base64url, as MSK expects
    endpoint, q = decode(token)
    assert endpoint == "https://kafka.eu-west-1.amazonaws.com/"
    assert q["Action"] == ["kafka-cluster:Connect"]
    assert q["X-Amz-Algorithm"] == ["AWS4-HMAC-SHA256"]
    assert q["X-Amz-Credential"] == ["AKIDEXAMPLE/20261226/eu-west-1/kafka-cluster/aws4_request"]
    assert q["X-Amz-Expires"] == ["900"]
    assert len(q["X-Amz-Signature"][0]) == 64
    assert q["User-Agent"] == [msk.USER_AGENT]
    assert expiry == FIXED.timestamp() + 900
    assert msk.auth_token("eu-west-1", creds)[0] == token  # deterministic for the same inputs and time
    other, _ = msk.auth_token("eu-west-1", Credentials("AKIDEXAMPLE", "a-different-secret"))
    assert other != token  # the secret enters the signature


def test_session_token_is_signed_into_the_request(fixed_clock):
    _, q = decode(msk.auth_token("us-east-1", Credentials("ASIAEXAMPLE", "secret", "session-token"))[0])
    assert q["X-Amz-Security-Token"] == ["session-token"]


def test_kafka_client_config_follows_settings():
    assert msk.client_config(Settings(**BASE)) == {}
    assert msk.spark_options(Settings(**BASE)) == {}
    s = Settings(**BASE, kafka_auth="aws-msk-iam", AWS_REGION="eu-west-1")
    cfg = msk.client_config(s)
    assert cfg["security.protocol"] == "SASL_SSL" and cfg["sasl.mechanisms"] == "OAUTHBEARER"
    assert callable(cfg["oauth_cb"])
    assert msk.spark_options(s)["kafka.sasl.mechanism"] == "AWS_MSK_IAM"


def test_msk_iam_requires_a_region():
    with pytest.raises(ValidationError, match="AWS_REGION"):
        Settings(**BASE, kafka_auth="aws-msk-iam")


def test_missing_credentials_fail_loudly(monkeypatch):
    class NoCreds:
        def get_credentials(self):
            return None

    monkeypatch.setattr(msk, "session", lambda region=None: NoCreds())
    with pytest.raises(AwsError, match="no AWS credentials"):
        msk.auth_token("eu-west-1")


def test_kafka_clients_get_the_configured_authentication(monkeypatch):
    from nexusflow.kafka import clients

    monkeypatch.setattr(msk, "client_config", lambda settings=None: {"security.protocol": "SASL_SSL"})
    assert clients._with_auth({"bootstrap.servers": "b:9098"}) == {
        "bootstrap.servers": "b:9098",
        "security.protocol": "SASL_SSL",
    }


# --- S3 lake sync ------------------------------------------------------------------------------------


def test_s3_uri_validation():
    assert Settings(**BASE, NEXUSFLOW_LAKE_S3_URI="s3://bucket/lake/").lake_s3_uri == "s3://bucket/lake"
    for bad in ("bucket/lake", "s3://", "s3:///lake", "https://bucket.s3.amazonaws.com"):
        with pytest.raises(ValidationError):
            Settings(**BASE, NEXUSFLOW_LAKE_S3_URI=bad)
    assert s3.parse_uri("s3://b/p/q") == ("b", "p/q") and s3.parse_uri("s3://b") == ("b", "")


class FakeS3:
    """The subset of the boto3 S3 client the sync uses, recording every call."""

    def __init__(self, objects: dict[str, int], bucket_exists: bool = True):
        self.objects, self.bucket_exists, self.calls = objects, bucket_exists, []

    def head_bucket(self, Bucket):
        from botocore.exceptions import ClientError

        self.calls.append(("head_bucket", Bucket))
        if not self.bucket_exists:
            raise ClientError({"Error": {"Code": "404", "Message": "Not Found"}}, "HeadBucket")

    def get_paginator(self, name):
        objects = self.objects

        class Pages:
            def paginate(self, Bucket, Prefix):
                yield {"Contents": [{"Key": k, "Size": v} for k, v in objects.items() if k.startswith(Prefix)]}

        return Pages()

    def upload_file(self, local, bucket, key):
        self.calls.append(("upload", key))

    def download_file(self, bucket, key, local):
        self.calls.append(("download", key))
        Path(local).write_bytes(b"x" * self.objects[key])


@pytest.fixture
def lake(tmp_path):
    gold = tmp_path / "gold" / "metrics_1min"
    gold.mkdir(parents=True)
    (gold / "part-0.parquet").write_bytes(b"a" * 10)  # unchanged remotely
    (gold / "part-1.parquet").write_bytes(b"b" * 20)  # size differs remotely
    (gold / "part-2.parquet").write_bytes(b"c" * 30)  # missing remotely
    (gold / ".part-0.parquet.crc").write_bytes(b"crc")  # Hadoop checksum files are skipped
    return tmp_path


def test_push_transfers_only_new_or_changed_files(lake):
    remote = {"lake/gold/metrics_1min/part-0.parquet": 10, "lake/gold/metrics_1min/part-1.parquet": 99}
    p = s3.plan("push", ["gold"], lake, "s3://bucket/lake", FakeS3(remote))
    assert sorted(k for _, k, _ in p.transfers) == [
        "lake/gold/metrics_1min/part-1.parquet",
        "lake/gold/metrics_1min/part-2.parquet",
    ]
    assert p.unchanged == 1 and p.bytes == 50


def test_pull_downloads_missing_files(lake):
    remote = {"lake/gold/metrics_1min/part-0.parquet": 10, "lake/gold/metrics_1min/part-9.parquet": 7}
    p = s3.plan("pull", ["gold"], lake, "s3://bucket/lake", FakeS3(remote))
    assert [k for _, k, _ in p.transfers] == ["lake/gold/metrics_1min/part-9.parquet"]
    assert p.transfers[0][0].endswith(str(Path("gold/metrics_1min/part-9.parquet")))


def test_a_missing_bucket_is_an_error_not_a_fallback(lake):
    with pytest.raises(AwsError, match="never creates buckets"):
        s3.plan("push", ["gold"], lake, "s3://absent/lake", FakeS3({}, bucket_exists=False))
    with pytest.raises(AwsError, match="unknown layer"):
        s3.plan("push", ["platinum"], lake, "s3://bucket", FakeS3({}))


def test_run_needs_a_configured_uri_and_dry_run_transfers_nothing(lake, monkeypatch):
    import nexusflow.config as config

    monkeypatch.setattr(config, "get_settings", lambda: Settings(**BASE))
    with pytest.raises(AwsError, match="NEXUSFLOW_LAKE_S3_URI"):
        s3.run("push", ["gold"])

    class LakeSettings(Settings):
        @property
        def lake_root(self) -> Path:
            return lake

    monkeypatch.setattr(config, "get_settings", lambda: LakeSettings(**BASE, NEXUSFLOW_LAKE_S3_URI="s3://bucket/lake"))
    fake = FakeS3({})
    s3.run("push", ["gold"], dry_run=True, client=fake)
    assert not [c for c in fake.calls if c[0] == "upload"]
    s3.run("push", ["gold"], client=fake)
    assert len([c for c in fake.calls if c[0] == "upload"]) == 3
