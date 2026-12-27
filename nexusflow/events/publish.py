"""Publish events to Kafka: real datasets replayed (default), or generated load for tests and benchmarks.

Examples:
  python -m nexusflow.events.publish --mode backfill                 # all real history up to now
  python -m nexusflow.events.publish --mode backfill --months 6      # the most recent six months of it
  python -m nexusflow.events.publish --mode realtime                 # go on in step with the clock
  python -m nexusflow.events.publish --mode tail --events 2000       # the newest records again (idempotency)
  python -m nexusflow.events.publish --source generator --mode burst --events 100000 --no-faults

Sources:
  replay     public retail and card-transaction datasets (nexusflow.events.sources, docs/DATA_PIPELINES.md)
  generator  the synthetic load generator, with fault injection (nexusflow.events.generator)

Modes:
  realtime  records are delivered when their time comes on the wall clock
  backfill  history until now, delivered as fast as possible
  tail      replay only: the last N records before now, once more; their ids make them duplicates
  burst     generator only: N events in the recent past, as fast as possible (benchmarks)
"""

from __future__ import annotations

import argparse
import logging
import os
import time
from collections import Counter
from datetime import UTC, datetime, timedelta

from nexusflow.config import get_settings
from nexusflow.events.generator import HOURLY_INTENSITY, EventGenerator, FaultConfig, GeneratorConfig
from nexusflow.kafka.producer import EventProducer
from nexusflow.kafka.topics import ensure_topics

log = logging.getLogger("nexusflow.publish")


def faults_from_env() -> FaultConfig:
    def rate(name: str, default: float) -> float:
        return float(os.environ.get(f"FAULT_{name}", default))

    d = FaultConfig()
    return FaultConfig(
        duplicate_rate=rate("DUPLICATE_RATE", d.duplicate_rate),
        missing_field_rate=rate("MISSING_FIELD_RATE", d.missing_field_rate),
        invalid_amount_rate=rate("INVALID_AMOUNT_RATE", d.invalid_amount_rate),
        late_event_rate=rate("LATE_EVENT_RATE", d.late_event_rate),
        out_of_order_rate=rate("OUT_OF_ORDER_RATE", d.out_of_order_rate),
        invalid_timestamp_rate=rate("INVALID_TIMESTAMP_RATE", d.invalid_timestamp_rate),
        schema_v2_rate=rate("SCHEMA_V2_RATE", d.schema_v2_rate),
    )


def publish(
    gen: EventGenerator, producer: EventProducer, *, mode: str, events: int | None, until: datetime | None, pace: bool
) -> Counter[str]:
    counts: Counter[str] = Counter()
    wall0, sim0 = time.monotonic(), gen.clock
    last_log = time.monotonic()
    for em in gen.generate(n=events, until=until):
        if pace:  # deliver when the simulated delivery time arrives on the wall clock
            delay = (em.emit_at - sim0).total_seconds() - (time.monotonic() - wall0)
            if delay > 0:
                time.sleep(delay)
        producer.send(em.topic, em.key, {**em.value, "data_mode": "synthetic"})
        counts[em.topic] += 1
        if time.monotonic() - last_log > 10:
            log.info("published %s (sim time %s)", dict(counts), gen.clock.isoformat(timespec="seconds"))
            last_log = time.monotonic()
    if mode == "burst":  # deliver follow-ups whose time has come; future ones are simply not sent yet
        for em in gen.drain():
            if em.emit_at > datetime.now(UTC):
                break
            producer.send(em.topic, em.key, {**em.value, "data_mode": "synthetic"})
            counts[em.topic] += 1
    return counts


def publish_replay(producer: EventProducer, args: argparse.Namespace, now: datetime) -> Counter[str]:
    """Replay the real datasets. A long history is sent in time order, so event time only moves forward."""
    from itertools import chain

    from nexusflow.events import sources

    if not sources.available():
        raise SystemExit("datasets missing; run: python -m nexusflow.events.sources fetch")
    shift = sources.load_shift(now=now)
    first = sources.RETAIL_START + shift.retail
    if args.mode == "realtime":
        end = now + timedelta(seconds=args.duration) if args.duration else sources.RETAIL_END + shift.retail
        items = sources.replay(now, end, shift)
    elif args.mode == "tail":
        # Widen the window until it holds enough records (nights and weekends are quiet).
        days = 2
        found: list[sources.Emission] = []
        while len(found) < (args.events or 1000) and days < 60:
            found = [e for e in sources.replay(now - timedelta(days=days), now, shift) if e.emit_at <= now]
            days *= 2
        items = iter(found[-(args.events or 1000) :])
    else:
        start = max(first, now - timedelta(days=args.months * 30.4375)) if args.months else first
        items = sources.replay(start, now, shift)
    counts: Counter[str] = Counter()
    last_log = time.monotonic()
    head = next(items, None)
    if head is None:
        log.warning("no records in this window: the replayed history ends %s", sources.RETAIL_END + shift.retail)
        return counts
    for em in chain([head], items):
        if args.mode == "realtime":
            while (delay := (em.emit_at - datetime.now(UTC)).total_seconds()) > 0:
                producer.poll()
                time.sleep(min(delay, 1.0))
        elif em.emit_at > datetime.now(UTC):
            continue  # e.g. a label that is not due yet; realtime mode delivers it
        producer.send(em.topic, em.key, {**em.value, "data_mode": "batch"})
        counts[em.topic] += 1
        if time.monotonic() - last_log > 10:
            log.info("published %s (replay time %s)", dict(counts), em.emit_at.isoformat(timespec="seconds"))
            last_log = time.monotonic()
    return counts


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--mode", choices=("realtime", "backfill", "tail", "burst"), default="realtime")
    p.add_argument("--source", choices=("replay", "generator"), default="replay")
    p.add_argument("--months", type=float, default=None, help="replay backfill: only the most recent N months")
    p.add_argument("--rate", type=float, default=float(os.environ.get("GENERATOR_EVENTS_PER_SECOND", 50)))
    p.add_argument("--duration", type=float, default=None, help="realtime: seconds to run (default: forever)")
    p.add_argument("--days", type=float, default=1.0, help="generator backfill: days of history")
    p.add_argument("--events", type=int, default=None, help="burst, tail: number of records")
    p.add_argument("--seed", type=int, default=int(os.environ.get("GENERATOR_SEED", 42)))
    p.add_argument("--customers", type=int, default=int(os.environ.get("GENERATOR_CUSTOMERS", 2000)))
    p.add_argument("--products", type=int, default=int(os.environ.get("GENERATOR_PRODUCTS", 400)))
    p.add_argument("--no-faults", action="store_true", help="disable all data-quality fault injection")
    args = p.parse_args()
    if (args.source, args.mode) in {("replay", "burst"), ("generator", "tail")}:
        p.error(f"--mode {args.mode} is not available for --source {args.source}")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

    settings = get_settings()
    ensure_topics(settings.kafka_bootstrap, settings.kafka_topic_partitions)
    now = datetime.now(UTC)
    if args.source == "replay":
        producer = EventProducer(settings.kafka_bootstrap, client_id=f"nexusflow-replay-{args.mode}")
        t0 = time.monotonic()
        try:
            counts = publish_replay(producer, args, now)
        finally:
            undelivered = producer.flush(120)
        elapsed, total = time.monotonic() - t0, sum(counts.values())
        log.info("done: %d records in %.1fs (%.0f/s); per topic %s; producer %s; undelivered %d",
                 total, elapsed, total / max(elapsed, 1e-9), dict(counts), dict(producer.stats),
                 undelivered)  # fmt: skip
        return
    if args.mode == "burst" and args.events is None:
        args.events = 10_000
    start = now
    if args.mode == "backfill":
        start = now - timedelta(days=args.days)
    elif args.mode == "burst":
        # Simulated time advances with the daily traffic curve; starting this far back keeps even the
        # quietest hours from pushing events past "now" (validation rejects future-dated events).
        start = now - timedelta(seconds=args.events / (args.rate * min(HOURLY_INTENSITY)))
    cfg = GeneratorConfig(
        seed=args.seed,
        n_customers=args.customers,
        n_products=args.products,
        events_per_second=args.rate,
        start=start,
        faults=FaultConfig.none() if args.no_faults else faults_from_env(),
    )
    gen = EventGenerator(cfg)
    producer = EventProducer(settings.kafka_bootstrap, client_id=f"nexusflow-generator-{args.mode}")
    until = (
        now
        if args.mode == "backfill"
        else (now + timedelta(seconds=args.duration) if args.mode == "realtime" and args.duration else None)
    )
    t0 = time.monotonic()
    try:
        counts = publish(
            gen,
            producer,
            mode=args.mode,
            events=args.events if args.mode == "burst" else None,
            until=until,
            pace=args.mode == "realtime",
        )
    finally:
        undelivered = producer.flush(120)
    elapsed = time.monotonic() - t0
    total = sum(counts.values())
    log.info(
        "done: %d records in %.1fs (%.0f/s); per topic %s; producer %s; undelivered %d; injected %s",
        total,
        elapsed,
        total / max(elapsed, 1e-9),
        dict(counts),
        dict(producer.stats),
        undelivered,
        {k: v for k, v in gen.stats.items() if k.startswith("fault:")},
    )


if __name__ == "__main__":
    main()
