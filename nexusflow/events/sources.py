"""Real public datasets, replayed as v3 events (docs/DATA_PIPELINES.md).

* **Online Retail II** (UCI, CC BY 4.0): every invoice line of a UK online retailer, Dec 2009 to Dec 2011.
* **Credit Card Fraud** (Worldline / ULB, via OpenML 1597): two days of European card transactions with
  confirmed fraud labels; the 28 components are published PCA scores, the raw fields are confidential.

    python -m nexusflow.events.sources fetch      # download, verify checksums, convert to Parquet

Nothing is invented: a field the source does not record stays null, and bad records are published as they
are, so the platform's validation has to deal with them. Three mappings are choices, not data:

* **Time.** Records are 15 years old, so the replay shifts them by a fixed number of whole weeks (retail,
  which keeps weekday and time of day) or days (cards). The shift is chosen once and stored in
  ``data/sources/replay.json``. The original time is kept in ``attributes.original_ts`` of each order.
* **Payment.** The retailer's data has invoices, not payments. An invoiced sale counts as paid when invoiced,
  with payment method ``invoice``.
* **Label delay.** The card data does not say when a fraud was confirmed; labels follow ``LABEL_DELAY`` later.

Event ids are derived from the source record, so publishing a record twice (a rerun, or an invoice that is in
both of the retailer's sheets) yields the same id and is de-duplicated downstream.
"""

from __future__ import annotations

import argparse
import hashlib
import heapq
import json
import logging
import re
import subprocess
import sys
import urllib.request
import uuid
import zipfile
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from nexusflow.config import Settings, get_settings
from nexusflow.events.generator import Emission
from nexusflow.events.schema import EventType, Topics
from nexusflow.events.validation import format_timestamp
from nexusflow.tls import client_context

log = logging.getLogger("nexusflow.sources")

RETAIL_URL = "https://archive.ics.uci.edu/static/public/502/online+retail+ii.zip"
RETAIL_SHA256 = "572e36277c2390fbfde10664750731e0a86f55e33470d91919085f0408e67bfb"
CARDS_URL = "https://data.openml.org/datasets/0000/1597/dataset_1597.pq"
CARDS_SHA256 = "b7efcb35a428bbe22347a05d2437d9177bab07ce61e51214a17bec584ad9496d"

RETAIL_START = datetime(2009, 12, 1, tzinfo=UTC)
RETAIL_END = datetime(2011, 12, 10, tzinfo=UTC)
LIVE_TAIL_DAYS = 28  # the last four weeks are kept for realtime replay after a backfill
LABEL_DELAY = timedelta(hours=1)
NAMESPACE = uuid.UUID("6f0f3f0e-6d8b-5a52-9d0e-3f6a2f1c7b11")  # event ids: uuid5(NAMESPACE, source record)
COMPONENTS = [f"v{i}" for i in range(1, 29)]

# ISO codes for the retailer's country names; regions that are not one country keep their name.
ISO = {
    "Australia": "AU", "Austria": "AT", "Bahrain": "BH", "Belgium": "BE", "Bermuda": "BM", "Brazil": "BR",
    "Canada": "CA", "Cyprus": "CY", "Czech Republic": "CZ", "Denmark": "DK", "EIRE": "IE", "Finland": "FI",
    "France": "FR", "Germany": "DE", "Greece": "GR", "Hong Kong": "HK", "Iceland": "IS", "Israel": "IL",
    "Italy": "IT", "Japan": "JP", "Korea": "KR", "Lebanon": "LB", "Lithuania": "LT", "Malta": "MT",
    "Netherlands": "NL", "Nigeria": "NG", "Norway": "NO", "Poland": "PL", "Portugal": "PT", "RSA": "ZA",
    "Saudi Arabia": "SA", "Singapore": "SG", "Spain": "ES", "Sweden": "SE", "Switzerland": "CH",
    "Thailand": "TH", "USA": "US", "United Arab Emirates": "AE", "United Kingdom": "GB", "Unspecified": None,
}  # fmt: skip


def source_dir(s: Settings | None = None) -> Path:
    return (s or get_settings()).data_dir / "sources"


# --------------------------------------------------------------------------- fetch


def _sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def _download(url: str, target: Path, expected: str) -> None:
    if target.exists() and _sha256(target) == expected:
        print(f"{target.name}: already downloaded")
        return
    target.parent.mkdir(parents=True, exist_ok=True)
    print(f"downloading {url}", flush=True)
    part = target.with_suffix(target.suffix + ".part")
    req = urllib.request.Request(url, headers={"User-Agent": "nexusflow-dataset-fetch"})
    with urllib.request.urlopen(req, timeout=120, context=client_context()) as r, part.open("wb") as f:
        while chunk := r.read(1 << 20):
            f.write(chunk)
    got = _sha256(part)
    if got != expected:
        part.unlink()
        raise SystemExit(f"{target.name}: sha256 {got} does not match the pinned {expected}; the publisher changed it")
    part.replace(target)
    print(f"{target.name}: sha256 verified")


def _convert_sheet(archive: Path, sheet: int, out: Path) -> None:
    """One worksheet to Parquet with the standard library's XML parser (no spreadsheet dependency)."""
    from xml.etree.ElementTree import iterparse

    import pandas as pd

    ns = "{http://schemas.openxmlformats.org/spreadsheetml/2006/main}"
    with zipfile.ZipFile(archive) as outer, outer.open("online_retail_II.xlsx") as inner, zipfile.ZipFile(inner) as x:
        strings: list[str] = []
        with x.open("xl/sharedStrings.xml") as f:
            for _, el in iterparse(f):
                if el.tag == ns + "si":
                    strings.append("".join(t.text or "" for t in el.iter(ns + "t")))
                    el.clear()
        rows: list[list[str | None]] = []
        with x.open(f"xl/worksheets/sheet{sheet}.xml") as f:
            for _, el in iterparse(f):
                if el.tag != ns + "row":
                    continue
                row: list[str | None] = [None] * 8
                for c in el:
                    m = re.match(r"[A-Z]+", c.get("r") or "")
                    v = c.find(ns + "v")
                    if v is None or v.text is None or m is None or len(m.group()) > 1 or m.group() > "H":
                        continue
                    row[ord(m.group()) - 65] = strings[int(v.text)] if c.get("t") == "s" else v.text
                rows.append(row)
                el.clear()
    expected = ["Invoice", "StockCode", "Description", "Quantity", "InvoiceDate", "Price", "Customer ID", "Country"]
    if rows[0] != expected:
        raise SystemExit(f"unexpected columns in sheet {sheet}: {rows[0]}")
    df = pd.DataFrame(rows[1:], columns=["invoice", "code", "description", "quantity", "ts", "price", "customer", "country"])  # noqa: E501  # fmt: skip
    # Excel day numbers, rounded to the minute the retailer recorded
    minutes = (df["ts"].astype(float) * 1440).round()
    df["ts"] = pd.Timestamp("1899-12-30", tz="UTC") + pd.to_timedelta(minutes, unit="min")
    df["quantity"] = df["quantity"].astype(float).astype(int)
    df["price"] = df["price"].astype(float).round(4)
    df.to_parquet(out, index=False)


def fetch(s: Settings | None = None) -> None:
    base = source_dir(s)
    archive = base / "retail" / "online_retail_ii.zip"
    _download(RETAIL_URL, archive, RETAIL_SHA256)
    _download(CARDS_URL, base / "cards" / "creditcard.pq", CARDS_SHA256)
    # One process per sheet: parsing is CPU-bound and takes about 45 s each.
    jobs = []
    for n in (1, 2):
        out = base / "retail" / f"sheet{n}.parquet"
        if not out.exists():
            part = out.with_suffix(".part")
            cmd = [sys.executable, "-m", "nexusflow.events.sources", "convert", str(archive), str(n), str(part)]
            jobs.append((subprocess.Popen(cmd), part, out))
    failed = [str(out) for proc, _, out in jobs if proc.wait() != 0]
    if failed:
        raise SystemExit(f"conversion failed: {failed}")
    for _, part, out in jobs:
        part.replace(out)
    print(f"datasets ready in {base}")


def available(s: Settings | None = None) -> bool:
    b = source_dir(s)
    return all((b / p).exists() for p in ("retail/sheet1.parquet", "retail/sheet2.parquet", "cards/creditcard.pq"))


# --------------------------------------------------------------------------- replay


@dataclass(frozen=True)
class Shift:
    """How far each dataset is moved in time."""

    retail: timedelta
    cards_start: datetime  # replay time of the first card transaction

    @classmethod
    def anchored(cls, now: datetime) -> Shift:
        """Retail ends about four weeks after ``now``; the card data's second day is today (UTC)."""
        weeks = (now + timedelta(days=LIVE_TAIL_DAYS) - RETAIL_END) // timedelta(weeks=1)
        midnight = now.replace(hour=0, minute=0, second=0, microsecond=0)
        return cls(timedelta(weeks=weeks), midnight - timedelta(days=1))


def load_shift(s: Settings | None = None, now: datetime | None = None) -> Shift:
    """The stored shift; chosen on first use, so every later run places records at the same times."""
    path = source_dir(s) / "replay.json"
    if path.exists():
        d = json.loads(path.read_text(encoding="utf-8"))
        return Shift(timedelta(weeks=d["retail_shift_weeks"]), datetime.fromisoformat(d["cards_start"]))
    shift = Shift.anchored(now or datetime.now(UTC))
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(
            {"retail_shift_weeks": shift.retail // timedelta(weeks=1), "cards_start": shift.cards_start.isoformat()}
        ),
        encoding="utf-8",
    )
    return shift


def _id(*parts: object) -> str:
    return str(uuid.uuid5(NAMESPACE, "|".join(map(str, parts))))


def _event(event_type: EventType, ident: str, at: datetime, source: str, **fields: Any) -> dict[str, Any]:
    return {
        "event_id": ident,
        "event_type": event_type.value,
        "event_timestamp": format_timestamp(at),
        "source": source,
        "schema_version": 3,
        **{k: v for k, v in fields.items() if v is not None},
    }


def invoice_events(invoice: str, lines: list[dict[str, Any]], shift: timedelta) -> Iterator[Emission]:
    """One invoice's events: the order, its lines and its payment; a credit note (C...) is a refund."""
    original: datetime = min(ln["ts"] for ln in lines)
    at = original + shift
    first = lines[0]
    customer = f"C{int(first['customer']):06d}" if first["customer"] else None
    country = ISO.get(first["country"], first["country"])
    common = {"order_id": invoice, "currency": "GBP", "customer_id": customer, "country": country}
    key = customer or invoice

    def emit(ev: dict[str, Any], delay_s: int = 0) -> Emission:
        return Emission(Topics.TRANSACTIONS, key, ev, at + timedelta(seconds=delay_s))

    if invoice.startswith("C"):
        total = round(sum(-ln["quantity"] * ln["price"] for ln in lines), 2)
        attrs = {"original_ts": format_timestamp(original), "lines": len(lines)}
        yield emit(_event(EventType.REFUND_ISSUED, _id("refund", invoice), at, "retail-invoicing",
                          amount=total, attributes=attrs, **common))  # fmt: skip
        return
    # The order total covers its sellable lines; the others are rejected one by one by validation.
    good = [ln for ln in lines if ln["quantity"] > 0 and ln["price"] > 0]
    total = round(sum(round(ln["quantity"] * ln["price"], 2) for ln in good), 2)
    if good:
        attrs = {"original_ts": format_timestamp(original), "lines": len(lines)}
        yield emit(_event(EventType.ORDER_CREATED, _id("order", invoice), at, "retail-invoicing",
                          amount=total, attributes=attrs, **common))  # fmt: skip
    seen: dict[tuple, int] = {}
    for ln in lines:
        # A line may legitimately repeat within an invoice: number the repeats so each keeps its own id.
        ident = (ln["code"], ln["quantity"], ln["price"])
        seen[ident] = seen.get(ident, 0) + 1
        attrs = {"unit_price": ln["price"], **({"description": ln["description"]} if ln["description"] else {})}
        ev = _event(EventType.ORDER_ITEM, _id("line", invoice, *ident, seen[ident]), at, "retail-invoicing",
                    product_id=ln["code"], quantity=ln["quantity"], amount=round(ln["quantity"] * ln["price"], 2),
                    attributes=attrs, **common)  # fmt: skip
        yield emit(ev)
    if good:
        yield emit(_event(EventType.PAYMENT_COMPLETED, _id("payment", invoice), at, "retail-invoicing",
                          amount=total, payment_method="invoice", **common))  # fmt: skip


def retail(shift: timedelta, start: datetime, end: datetime, s: Settings | None = None) -> Iterator[Emission]:
    """Invoices whose replay time is in [start, end), in time order. Both sheets are replayed as published:
    the nine days they share arrive twice, with identical event ids."""
    import pandas as pd

    frames = []
    for n in (1, 2):
        df = pd.read_parquet(source_dir(s) / "retail" / f"sheet{n}.parquet")
        first = df.groupby("invoice")["ts"].transform("min")
        df = df[(first >= start - shift) & (first < end - shift)]
        frames.append(df.assign(first=first, sheet=n))
    data = pd.concat(frames).sort_values(["first", "invoice", "sheet"], kind="stable")
    for col in ("customer", "description"):
        data[col] = data[col].astype(object).where(data[col].notna(), None)
    group: list[dict[str, Any]] = []
    current: tuple | None = None
    cols = ["invoice", "sheet", "code", "description", "quantity", "price", "customer", "country", "ts"]
    for row in data[cols].itertuples(index=False, name=None):
        ident = row[:2]
        if ident != current and group:
            yield from invoice_events(group[0]["invoice"], group, shift)
            group = []
        current = ident
        d = dict(zip(cols, row, strict=True))
        d["ts"] = d["ts"].to_pydatetime()
        group.append(d)
    if group:
        yield from invoice_events(group[0]["invoice"], group, shift)


def cards(first: datetime, start: datetime, end: datetime, s: Settings | None = None) -> Iterator[Emission]:
    """Card transactions whose replay time is in [start, end), each followed by its label."""
    import pyarrow.parquet as pq

    table = pq.read_table(source_dir(s) / "cards" / "creditcard.pq")
    index = 0
    for batch in table.to_batches(max_chunksize=20_000):
        for r in batch.to_pylist():
            index += 1
            at = first + timedelta(seconds=r["Time"])
            if not start <= at < end:
                continue
            tx = f"T{index:06d}"
            attrs = {k: round(r[k.upper()], 6) for k in COMPONENTS}
            ev = _event(EventType.CARD_TRANSACTION, _id("card", tx), at, "card-processor",
                        order_id=tx, amount=round(r["Amount"], 2), currency="EUR", attributes=attrs)  # fmt: skip
            yield Emission(Topics.TRANSACTIONS, tx, ev, at)
            label_at = at + LABEL_DELAY
            label = {
                "label_type": "fraud",
                "order_id": tx,
                "is_fraud": str(r["Class"]) == "1",
                "transaction_timestamp": format_timestamp(at),
                "label_timestamp": format_timestamp(label_at),
            }
            yield Emission(Topics.LABELS, tx, label, label_at)


def _by_delivery(items: Iterator[Emission]) -> Iterator[Emission]:
    """Order one source by delivery time (labels are produced next to their transaction but due later)."""
    pending: list[tuple[datetime, int, Emission]] = []
    for seq, em in enumerate(items):
        if em.topic == Topics.LABELS:
            heapq.heappush(pending, (em.emit_at, seq, em))
            continue
        while pending and pending[0][0] <= em.emit_at:
            yield heapq.heappop(pending)[2]
        yield em
    while pending:
        yield heapq.heappop(pending)[2]


def replay(start: datetime, end: datetime, shift: Shift, s: Settings | None = None) -> Iterator[Emission]:
    """Both datasets merged by delivery time, for replay times in [start, end)."""
    streams = (retail(shift.retail, start, end, s), _by_delivery(cards(shift.cards_start, start, end, s)))
    yield from heapq.merge(*streams, key=lambda e: e.emit_at)


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)
    sub.add_parser("fetch")
    c = sub.add_parser("convert")  # internal: one sheet, run as a child process by fetch
    c.add_argument("archive", type=Path)
    c.add_argument("sheet", type=int)
    c.add_argument("out", type=Path)
    args = p.parse_args()
    if args.cmd == "convert":
        _convert_sheet(args.archive, args.sheet, args.out)
    else:
        fetch()


if __name__ == "__main__":
    main()
