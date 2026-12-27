"""Run the configured source.

    python -m nexusflow.connectors.run check                          # can the configured source be reached?
    python -m nexusflow.connectors.run live                           # what the `ingest` service runs
    python -m nexusflow.connectors.run history --days 4               # real history for model training (batch)
    python -m nexusflow.connectors.run import orders.csv --map total=amount --set event_type=order_created

``DATA_MODE`` selects the kind of source (live, batch, synthetic) and ``DATA_SOURCE`` the source. Live mode
never switches to another source: if it cannot connect, it says so and keeps retrying.
"""

from __future__ import annotations

import argparse
import json
import logging
import subprocess
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path

from nexusflow.config import get_settings
from nexusflow.connectors.base import ConfigurationError, Connector, SourceError, State, run
from nexusflow.kafka.producer import EventProducer
from nexusflow.kafka.topics import ensure_topics

log = logging.getLogger("nexusflow.connectors")


def live_connector() -> Connector:
    s = get_settings()
    if s.data_source == "wikimedia":
        from nexusflow.connectors.wikimedia import Live

        if not s.wikimedia_contact:
            log.warning("WIKIMEDIA_CONTACT is not set: Wikimedia's User-Agent policy asks for contact information")
        return Live(s)
    if s.data_source == "shopify":
        raise ConfigurationError("Shopify pushes its changes: start `webhook-receiver` instead (docs/shopify.md)")
    raise ConfigurationError(f"DATA_SOURCE={s.data_source!r} is not a live source; available: wikimedia")


def execute(connector: Connector, max_failures: int | None = None) -> dict[str, int]:
    s = get_settings()
    ensure_topics(s.kafka_bootstrap, s.kafka_topic_partitions)
    producer = EventProducer(s.kafka_bootstrap, client_id=f"nexusflow-source-{connector.mode}")
    state = State(s.warehouse_dsn, connector.name, connector.mode)
    totals = run(connector, producer, state, max_failures=max_failures)
    log.info("%s finished: %s", connector.name, dict(totals))
    return dict(totals)


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)
    sub.add_parser("check")
    sub.add_parser("live")
    h = sub.add_parser("history")
    h.add_argument("--days", type=float, default=4, help="length of the window")
    h.add_argument("--min-age-days", type=float, default=3, help="newest edit age: younger ones may yet be reverted")
    h.add_argument("--wiki", default="enwiki")
    h.add_argument("--resume", action="store_true", help="continue the last interrupted window")
    f = sub.add_parser("import")
    f.add_argument("file", type=Path)
    f.add_argument("--map", action="append", default=[], metavar="COLUMN=FIELD")
    f.add_argument("--set", action="append", default=[], metavar="FIELD=VALUE")
    args = p.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    s = get_settings()
    try:
        if args.cmd == "check":
            print(json.dumps({"mode": s.data_mode, "source": s.data_source, **live_connector().check()}, indent=2))
        elif args.cmd == "live":
            if s.data_mode == "synthetic":  # explicitly chosen by the operator, and labelled as such
                cmd = [sys.executable, "-m", "nexusflow.events.publish", "--source", "generator", "--mode", "realtime"]
                return subprocess.call(cmd)
            if s.data_mode == "batch":
                raise ConfigurationError(
                    "DATA_MODE=batch has no continuous source; use `history`, `import` or the replay"
                )
            execute(live_connector())
        elif args.cmd == "history":
            from nexusflow.connectors.wikimedia import History

            # whole hours, so rerunning the command within the hour continues the same crawl
            end = datetime.now(UTC).replace(minute=0, second=0, microsecond=0) - timedelta(days=args.min_age_days)
            start = end - timedelta(days=args.days)
            if args.resume:
                saved = json.loads(State(s.warehouse_dsn, History.name, History.mode).cursor() or "{}")
                if not saved.get("continue"):
                    raise ConfigurationError("there is no interrupted history crawl to resume")
                args.wiki, start, end = saved["window"][0], *map(datetime.fromisoformat, saved["window"][1:])
            execute(History(start, end, args.wiki, s), max_failures=10)
        else:
            from nexusflow.connectors.files import FileImport

            mapping, defaults = (dict(kv.split("=", 1) for kv in x) for x in (args.map, args.set))
            execute(FileImport(args.file, mapping, defaults), max_failures=3)
    except (ConfigurationError, SourceError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
