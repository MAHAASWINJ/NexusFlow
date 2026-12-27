"""Prove that no record was lost between Kafka and Silver, and recover any that was.

Bronze stores every Kafka record unchanged. Each one must be in Silver (by ``event_id``; repeats of an event
count once) or in quarantine (by topic, partition and offset). Anything else was lost in processing.

    python -m nexusflow.kafka.reconcile            # report; exit code 1 if records are unaccounted for
    python -m nexusflow.kafka.reconcile --repair   # republish them unchanged; Silver keeps one row per event

Records that arrived after Silver's newest one are still in progress and are not judged.
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
from dataclasses import dataclass, field
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc

from nexusflow import lake
from nexusflow.config import get_settings
from nexusflow.events.schema import Topics

log = logging.getLogger("nexusflow.reconcile")

_EVENT_ID = r'"event_id"\s*:\s*"(?P<id>[^"\\]+)"'


@dataclass
class Report:
    bronze: int = 0
    in_silver: int = 0  # including repeats of an event that Silver holds once
    in_quarantine: int = 0
    in_progress: int = 0
    missing: dict[str, int] = field(default_factory=dict)  # by topic, distinct events
    republished: int = 0

    @property
    def lost(self) -> int:
        return sum(self.missing.values())

    def as_dict(self) -> dict[str, Any]:
        return {**self.__dict__, "lost": self.lost}


def _position(t: pa.Table, prefix: str = "") -> pa.Array:
    parts = [pc.cast(t[f"{prefix}{c}"], pa.string()) for c in ("topic", "partition", "offset")]
    return pc.binary_join_element_wise(*parts, "/")


def find_missing() -> tuple[Report, pa.Table]:
    report = Report()
    silver = lake.read_table("silver", "events", columns=["event_id", "kafka_ts"])
    bronze = lake.read_table("bronze", "events", columns=["value", "key", "topic", "partition", "offset", "kafka_ts"])
    if not bronze.num_rows:
        return report, bronze
    bronze = bronze.filter(pc.is_in(bronze["topic"], pa.array(Topics.INGEST)))
    report.bronze = bronze.num_rows
    if not silver.num_rows:
        report.in_progress = bronze.num_rows
        return report, bronze.slice(0, 0)
    quarantine = lake.read_directory(
        "quarantine", "events", columns=["source_topic", "source_partition", "source_offset"]
    )
    known = pc.is_in(
        pc.struct_field(pc.extract_regex(bronze["value"], _EVENT_ID), "id"), value_set=silver["event_id"]
    ).combine_chunks()
    rejected = (
        pc.is_in(_position(bronze), value_set=_position(quarantine, "source_")).combine_chunks()
        if quarantine.num_rows
        else pa.array([False] * bronze.num_rows)
    )
    # Both queries read partitions in order, so per partition everything before Silver's newest record was read.
    pending = pc.greater(bronze["kafka_ts"], pc.max(silver["kafka_ts"])).combine_chunks()
    lost = pc.and_(pc.invert(pc.or_(known, rejected)), pc.invert(pending))
    report.in_silver = pc.sum(known).as_py() or 0
    report.in_quarantine = pc.sum(pc.and_(rejected, pc.invert(known))).as_py() or 0
    report.in_progress = pc.sum(pc.and_(pending, pc.invert(pc.or_(known, rejected)))).as_py() or 0
    missing = bronze.filter(lost)
    if missing.num_rows:  # an event lost twice is one event
        first: dict[str, int] = {}
        for i, value in enumerate(missing["value"].to_pylist()):
            first.setdefault(value, i)
        missing = missing.take(pa.array(sorted(first.values())))
        counts = pc.value_counts(missing["topic"]).to_pylist()
        report.missing = {c["values"]: c["counts"] for c in counts}
    return report, missing


def reconcile(repair: bool = False) -> Report:
    from nexusflow.kafka.producer import EventProducer

    report, missing = find_missing()
    if repair and missing.num_rows:
        producer = EventProducer(get_settings().kafka_bootstrap, client_id="nexusflow-reconcile")
        for row in missing.select(["topic", "key", "value"]).to_pylist():
            producer.send_raw(row["topic"], (row["key"] or "").encode(), (row["value"] or "").encode())
        if left := producer.flush() + producer.stats["delivery_failed"]:
            raise RuntimeError(f"{left} record(s) were not acknowledged by Kafka; run the repair again")
        report.republished = missing.num_rows
    return report


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--repair", action="store_true")
    args = p.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    report = reconcile(args.repair)
    print(json.dumps(report.as_dict(), indent=2))
    return 1 if report.lost and not report.republished else 0


if __name__ == "__main__":
    sys.exit(main())
