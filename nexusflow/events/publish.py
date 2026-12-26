"""Publish generated events to Kafka.

Examples:
  python -m nexusflow.events.publish --mode realtime --rate 50 --duration 300
  python -m nexusflow.events.publish --mode backfill --days 3 --rate 20
  python -m nexusflow.events.publish --mode burst --events 100000 --no-faults

Modes:
  realtime  event time follows the wall clock; records are delivered when their simulated time comes
  backfill  simulated history from N days ago until now, delivered as fast as possible
  burst     N events in the recent past (never future-dated), delivered as fast as possible (benchmarks)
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
        producer.send(em.topic, em.key, em.value)
        counts[em.topic] += 1
        if time.monotonic() - last_log > 10:
            log.info("published %s (sim time %s)", dict(counts), gen.clock.isoformat(timespec="seconds"))
            last_log = time.monotonic()
    if mode == "burst":  # deliver follow-ups whose time has come; future ones are simply not sent yet
        for em in gen.drain():
            if em.emit_at > datetime.now(UTC):
                break
            producer.send(em.topic, em.key, em.value)
            counts[em.topic] += 1
    return counts


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--mode", choices=("realtime", "backfill", "burst"), default="realtime")
    p.add_argument("--rate", type=float, default=float(os.environ.get("GENERATOR_EVENTS_PER_SECOND", 50)))
    p.add_argument("--duration", type=float, default=None, help="realtime: seconds to run (default: forever)")
    p.add_argument("--days", type=float, default=1.0, help="backfill: days of history")
    p.add_argument("--events", type=int, default=None, help="burst: number of business events")
    p.add_argument("--seed", type=int, default=int(os.environ.get("GENERATOR_SEED", 42)))
    p.add_argument("--customers", type=int, default=int(os.environ.get("GENERATOR_CUSTOMERS", 2000)))
    p.add_argument("--products", type=int, default=int(os.environ.get("GENERATOR_PRODUCTS", 400)))
    p.add_argument("--no-faults", action="store_true", help="disable all data-quality fault injection")
    args = p.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

    settings = get_settings()
    ensure_topics(settings.kafka_bootstrap, settings.kafka_topic_partitions)
    now = datetime.now(UTC)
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
