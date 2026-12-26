"""Optional, genuine AWS integrations (boto3): Amazon S3 for the lake, Amazon MSK with IAM authentication.

Nothing here runs unless it is configured (docs/AWS_SETUP.md), and nothing here creates, modifies or
deletes AWS infrastructure: buckets and clusters must already exist. Failures raise ``AwsError`` with
what to fix; there is no silent fallback to local data.
"""

from __future__ import annotations


class AwsError(RuntimeError):
    """An AWS call failed or AWS is not configured; the message says what to fix."""


def session(region: str | None = None):
    """A boto3 session using the standard credential chain (env vars, ~/.aws, SSO, instance or task role)."""
    import boto3

    from nexusflow.config import get_settings

    return boto3.Session(region_name=region or get_settings().aws_region)


def describe_error(exc: Exception) -> str:
    """One line for an AWS exception, without echoing credentials."""
    from botocore.exceptions import ClientError, NoCredentialsError, NoRegionError, PartialCredentialsError

    if isinstance(exc, (NoCredentialsError, PartialCredentialsError)):
        return (
            "no AWS credentials found (set AWS_PROFILE, or AWS_ACCESS_KEY_ID/AWS_SECRET_ACCESS_KEY, "
            "or run aws sso login)"
        )
    if isinstance(exc, NoRegionError):
        return "no AWS region configured (set AWS_REGION)"
    if isinstance(exc, ClientError):
        err = exc.response.get("Error", {})
        return f"{err.get('Code', 'error')}: {err.get('Message', str(exc))}"
    return f"{type(exc).__name__}: {exc}"
