"""Command line for the Shopify connector (setup: docs/shopify.md).

python -m nexusflow.connectors.shopify check                 # credentials, store and subscriptions
python -m nexusflow.connectors.shopify backfill --days 60    # history; resumes where it stopped
python -m nexusflow.connectors.shopify subscribe             # webhooks to SHOPIFY_WEBHOOK_URL
python -m nexusflow.connectors.shopify reconcile --hours 48  # publish what the warehouse lacks
python -m nexusflow.connectors.shopify replay [--since 2026-12-27T00:00:00Z --all | --id WEBHOOK_ID]
python -m nexusflow.connectors.shopify unsubscribe
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import UTC, datetime, timedelta

from nexusflow import logs
from nexusflow.config import get_settings
from nexusflow.connectors.base import ConfigurationError, SourceError, State, run
from nexusflow.connectors.shopify import deliveries, sync
from nexusflow.connectors.shopify.client import Client
from nexusflow.events.validation import parse_timestamp
from nexusflow.kafka.producer import EventProducer
from nexusflow.kafka.topics import ensure_topics


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)
    sub.add_parser("check")
    b = sub.add_parser("backfill")
    b.add_argument("--days", type=float, default=60, help="orders older than 60 days need the read_all_orders scope")
    b.add_argument("--resume", action="store_true", help="continue the last interrupted window")
    w = sub.add_parser("subscribe")
    w.add_argument("--url", help="public https address (default: SHOPIFY_WEBHOOK_URL)")
    sub.add_parser("unsubscribe")
    r = sub.add_parser("reconcile")
    r.add_argument("--hours", type=float, default=48)
    y = sub.add_parser("replay")
    y.add_argument("--since")
    y.add_argument("--id")
    y.add_argument("--all", action="store_true", help="also deliveries that were already published")
    args = p.parse_args()
    logs.setup()
    try:
        print(json.dumps(execute(args), indent=2, default=str))
    except (ConfigurationError, SourceError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2
    return 0


def execute(args: argparse.Namespace) -> object:
    import psycopg

    s = get_settings()
    if args.cmd == "check":
        return sync.status(Client(s))
    if args.cmd == "subscribe":
        url = args.url or s.shopify_webhook_url
        if not url:
            raise ConfigurationError("set SHOPIFY_WEBHOOK_URL or pass --url")
        return sync.subscribe(Client(s), url)
    if args.cmd == "unsubscribe":
        return {"removed": sync.unsubscribe(Client(s))}
    ensure_topics(s.kafka_bootstrap, s.kafka_topic_partitions)
    producer = EventProducer(s.kafka_bootstrap, client_id="nexusflow-shopify")
    now = datetime.now(UTC).replace(microsecond=0)
    if args.cmd == "backfill":
        client = Client(s)
        state = State(s.warehouse_dsn, sync.Backfill.name, "batch")
        since, until = now - timedelta(days=args.days), now
        if args.resume:
            saved = json.loads(state.cursor() or "{}")
            if not saved or saved.get("phase") == "done":
                raise ConfigurationError("there is no interrupted backfill to resume")
            since, until = (datetime.fromisoformat(t) for t in saved["window"])
        try:
            source = sync.Backfill(client, since, until, s.pseudonym_salt(), sync.is_test_store(client))
            return dict(run(source, producer, state, max_failures=8))
        except ConfigurationError as exc:
            state.failed(str(exc))
            raise
    with psycopg.connect(s.warehouse_dsn, autocommit=True) as conn:
        conn.execute(deliveries.DDL)
        if args.cmd == "reconcile":
            window = now - timedelta(hours=args.hours), now
            client = Client(s)
            return sync.reconcile(client, conn, producer, *window, s.pseudonym_salt(), sync.is_test_store(client))
        since_ts = parse_timestamp(args.since) if args.since else None
        if args.since and since_ts is None:
            raise ConfigurationError(f"--since {args.since!r} is not an ISO-8601 time")
        return deliveries.replay(conn, producer, s.pseudonym_salt(), since=since_ts, webhook_id=args.id,
                                 unpublished_only=not args.all, test_store=sync.is_test_store(Client(s)))  # fmt: skip


if __name__ == "__main__":
    raise SystemExit(main())
