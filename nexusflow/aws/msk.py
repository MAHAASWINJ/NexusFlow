"""Amazon MSK IAM authentication for every Kafka client in the platform.

With ``KAFKA_AUTH=aws-msk-iam``, clients connect with SASL/OAUTHBEARER over TLS (MSK's IAM listener, port
9098). The bearer token is a SigV4-presigned ``kafka-cluster:Connect`` request, valid for 15 minutes,
signed with the standard AWS credential chain: the same scheme as AWS's aws-msk-iam-sasl-signer library,
implemented with botocore (already a dependency). The cluster's IAM policy decides what the identity may
do (see infra/aws/modules/compute for the per-service policies).

Spark uses AWS's Java login module instead (``aws-msk-iam-auth`` jar, fetched with
``python -m nexusflow.stack fetch --aws``).
"""

from __future__ import annotations

import base64
from datetime import UTC, datetime
from typing import Any
from urllib.parse import parse_qs, urlencode, urlparse

from nexusflow.aws import AwsError, describe_error, session

SIGNING_NAME = "kafka-cluster"
TOKEN_SECONDS = 900
USER_AGENT = "nexusflow-msk-iam"


def auth_token(region: str, credentials=None) -> tuple[str, float]:
    """(token, expiry as epoch seconds) for MSK IAM. ``credentials`` defaults to the AWS credential chain."""
    from botocore.auth import SigV4QueryAuth
    from botocore.awsrequest import AWSRequest

    if credentials is None:
        try:
            credentials = session(region).get_credentials()
        except Exception as exc:  # botocore raises several types for a broken profile
            raise AwsError(f"MSK IAM token: {describe_error(exc)}") from exc
        if credentials is None:
            raise AwsError("MSK IAM token: no AWS credentials found (AWS_PROFILE, environment, SSO or task role)")
        credentials = credentials.get_frozen_credentials()
    url = f"https://kafka.{region}.amazonaws.com/?" + urlencode({"Action": "kafka-cluster:Connect"})
    request = AWSRequest(method="GET", url=url)
    signer = SigV4QueryAuth(credentials, SIGNING_NAME, region, expires=TOKEN_SECONDS)
    signer.add_auth(request)
    parsed = urlparse(request.url)
    query = parse_qs(parsed.query)
    query["User-Agent"] = [USER_AGENT]
    signed = parsed._replace(query=urlencode(query, doseq=True)).geturl()
    token = base64.urlsafe_b64encode(signed.encode()).decode().rstrip("=")
    issued = datetime.strptime(query["X-Amz-Date"][0], "%Y%m%dT%H%M%SZ").replace(tzinfo=UTC).timestamp()
    return token, issued + int(query["X-Amz-Expires"][0])


def client_config(settings=None) -> dict[str, Any]:
    """Extra confluent-kafka settings for the configured authentication ({} for local Kafka)."""
    from nexusflow.config import get_settings

    s = settings or get_settings()
    if s.kafka_auth == "none":
        return {}
    region: str = s.aws_region or ""  # required by Settings validation when kafka_auth is set

    def oauth_cb(_config: str) -> tuple[str, float]:
        return auth_token(region)

    return {"security.protocol": "SASL_SSL", "sasl.mechanisms": "OAUTHBEARER", "oauth_cb": oauth_cb}


def spark_options(settings=None) -> dict[str, str]:
    """Spark Kafka source/sink options for the configured authentication ({} for local Kafka)."""
    from nexusflow.config import get_settings

    s = settings or get_settings()
    if s.kafka_auth == "none":
        return {}
    return {
        "kafka.security.protocol": "SASL_SSL",
        "kafka.sasl.mechanism": "AWS_MSK_IAM",
        "kafka.sasl.jaas.config": "software.amazon.msk.auth.iam.IAMLoginModule required;",
        "kafka.sasl.client.callback.handler.class": "software.amazon.msk.auth.iam.IAMClientCallbackHandler",
    }


def with_auth(config: dict[str, Any]) -> dict[str, Any]:
    """A confluent-kafka configuration with the configured authentication added."""
    return {**config, **client_config()}
