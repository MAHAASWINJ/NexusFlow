"""AWS integration commands. Every AWS call is read-only except an explicit ``s3-sync`` without --dry-run.

python -m nexusflow.aws check                       # who am I, can I reach the configured bucket and cluster
python -m nexusflow.aws s3-sync push|pull --layers gold [--dry-run]
python -m nexusflow.aws msk-token                   # sign a test MSK IAM token (no network call)
"""

from __future__ import annotations

import argparse
import sys

from nexusflow.aws import AwsError, describe_error, session


def check() -> int:
    """Read-only diagnostics. Prints what is configured and what AWS answered; never modifies anything."""
    from nexusflow.config import get_settings

    s = get_settings()
    unset = "(not set)"
    print(
        f"[local] kafka_auth={s.kafka_auth} lake_s3_uri={s.lake_s3_uri or unset} "
        f"msk_cluster_arn={'set' if s.msk_cluster_arn else unset} region={s.aws_region or unset}"
    )
    failed = False
    try:
        ident = session().client("sts").get_caller_identity()
        account = ident["Account"]
        print(f"[AWS STS] credentials OK: account ****{account[-4:]}, principal {ident['Arn'].split(':', 5)[-1]}")
    except Exception as exc:
        print(f"[AWS STS] FAILED: {describe_error(exc)}")
        return 2  # nothing else can work without credentials
    if s.lake_s3_uri:
        from nexusflow.aws.s3 import parse_uri

        bucket, prefix = parse_uri(s.lake_s3_uri)
        try:
            client = session().client("s3")
            client.head_bucket(Bucket=bucket)
            n = client.list_objects_v2(Bucket=bucket, Prefix=prefix, MaxKeys=5).get("KeyCount", 0)
            print(f"[AWS S3] bucket {bucket} reachable; listing {prefix or '/'} OK ({n} keys seen, max 5)")
            print("[AWS S3] write permission not tested (that would modify the bucket)")
        except Exception as exc:
            failed = True
            print(f"[AWS S3] FAILED for {bucket}: {describe_error(exc)}")
    else:
        print("[local] S3 lake sync not configured (NEXUSFLOW_LAKE_S3_URI)")
    if s.msk_cluster_arn:
        try:
            kafka = session().client("kafka")
            info = kafka.describe_cluster_v2(ClusterArn=s.msk_cluster_arn)["ClusterInfo"]
            brokers = kafka.get_bootstrap_brokers(ClusterArn=s.msk_cluster_arn).get("BootstrapBrokerStringSaslIam")
            iam = brokers or "(none: is IAM authentication enabled on the cluster?)"
            print(f"[AWS MSK] cluster {info['ClusterName']} state {info['State']}; IAM bootstrap: {iam}")
        except Exception as exc:
            failed = True
            print(f"[AWS MSK] FAILED: {describe_error(exc)}")
    else:
        print("[local] MSK not configured (NEXUSFLOW_MSK_CLUSTER_ARN)")
    if s.kafka_auth == "aws-msk-iam":
        from nexusflow.aws.msk import auth_token

        try:
            token, expiry = auth_token(s.aws_region or "")
            print(f"[AWS MSK] IAM token signed ({len(token)} chars), valid until epoch {expiry:.0f}")
        except AwsError as exc:
            failed = True
            print(f"[AWS MSK] FAILED: {exc}")
    return 1 if failed else 0


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="python -m nexusflow.aws")
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("check")
    sy = sub.add_parser("s3-sync")
    sy.add_argument("direction", choices=["push", "pull"])
    sy.add_argument("--layers", nargs="+", default=["gold"])
    sy.add_argument("--dry-run", action="store_true")
    sub.add_parser("msk-token")
    args = ap.parse_args(argv)
    try:
        if args.cmd == "check":
            return check()
        if args.cmd == "s3-sync":
            from nexusflow.aws.s3 import run

            run(args.direction, args.layers, args.dry_run)
            return 0
        from nexusflow.aws.msk import auth_token
        from nexusflow.config import get_settings

        region = get_settings().aws_region
        if not region:
            raise AwsError("set AWS_REGION")
        token, expiry = auth_token(region)
        print(f"[AWS MSK] token for {region}: {len(token)} chars, expires at epoch {expiry:.0f}")
        return 0
    except AwsError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    except Exception as exc:  # never hide an AWS failure behind a traceback-free success
        print(f"error: {describe_error(exc)}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
