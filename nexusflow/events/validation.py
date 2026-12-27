"""Record validation and normalization, shared by Kafka consumers and the Spark job.

``validate(record)`` returns a canonical record (all ``CANONICAL_FIELDS``, v1 and v2 schemas normalized,
``amount_usd`` derived; v3 fields a source does not record stay null) or the list of reasons it was rejected.
It is a plain function over dicts, so Spark can apply it with ``mapInPandas`` and every component uses
identical rules.

Late events are *valid*: whether an event is too late for a window is decided by the streaming
watermark, not here. Timestamps that are unparseable, implausibly old or in the future are invalid.
"""

from __future__ import annotations

import json
import math
import re
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any

from nexusflow.events.schema import (
    CANONICAL_FIELDS,
    CURRENCIES,
    DATA_MODES,
    FX_TO_USD,
    MAX_AMOUNT,
    MAX_QUANTITY,
    MAYBE_FREE_TYPES,
    MONETARY_TYPES,
    REQUIRED_ATTRIBUTES,
    SUPPORTED_SCHEMA_VERSIONS,
    TYPE_REQUIRED,
    V3_TYPES,
    ZERO_AMOUNT_SOURCES,
    ZERO_AMOUNT_TYPES,
    required_fields,
)

FUTURE_TOLERANCE = timedelta(minutes=5)  # allowed producer clock skew
EARLIEST_VALID = datetime(2020, 1, 1, tzinfo=UTC)
_CUSTOMER_ID = re.compile(r"^C\d{6}$")
_CUSTOMER_KEY = re.compile(r"^(C\d{6}|S[0-9a-f]{12})$")  # v3: also a hashed customer of a connected shop
_CURRENCY = re.compile(r"^[A-Z]{3}$")
_PRODUCT_ID = re.compile(r"^P\d{5}$")
_STOCK_CODE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9 _.-]{0,19}$")  # v3: the source system's own product codes
_FRACTION = re.compile(r"\.(\d+)(?=[+-]\d{2}:\d{2}$|$)")
_EVENT_ID = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")


@dataclass
class ValidationResult:
    record: dict[str, Any] | None
    errors: list[str] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return not self.errors

    @property
    def valid_record(self) -> dict[str, Any]:
        """The canonical record of a valid result (raises for an invalid one)."""
        if self.errors or self.record is None:
            raise ValueError(f"record is invalid: {self.errors}")
        return self.record


def _blank(v: Any) -> bool:
    return v is None or (isinstance(v, str) and not v.strip()) or (isinstance(v, float) and math.isnan(v))


def parse_timestamp(value: Any) -> datetime | None:
    """ISO-8601 to an aware UTC datetime; naive values are taken as UTC. ``None`` if unparseable."""
    if not isinstance(value, str) or not value.strip():
        return None
    # Normalize a trailing "Z" and fractions of any length (e.g. nanoseconds) before fromisoformat.
    text = value.strip()
    if text[-1] in "Zz":
        text = text[:-1] + "+00:00"
    text = _FRACTION.sub(lambda m: "." + m.group(1)[:6].ljust(6, "0"), text)
    try:
        ts = datetime.fromisoformat(text)
    except ValueError:
        return None
    return ts.replace(tzinfo=UTC) if ts.tzinfo is None else ts.astimezone(UTC)


def format_timestamp(ts: datetime) -> str:
    return ts.astimezone(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _normalize_v2(rec: dict[str, Any]) -> dict[str, Any]:
    out = dict(rec)
    device = out.pop("device", None)
    if isinstance(device, dict):
        out.setdefault("device_type", device.get("type"))
        out.setdefault("device_os", device.get("os"))
    return out


def validate(record: Any, now: datetime | None = None) -> ValidationResult:
    if not isinstance(record, dict):
        return ValidationResult(None, ["record is not a JSON object"])
    now = now or datetime.now(UTC)
    errors: list[str] = []

    version = record.get("schema_version")
    if version not in SUPPORTED_SCHEMA_VERSIONS:
        return ValidationResult(None, [f"unsupported schema_version {version!r}"])
    rec = _normalize_v2(record) if version == 2 else dict(record)

    event_type = rec.get("event_type")
    if event_type not in TYPE_REQUIRED:
        return ValidationResult(None, [f"unknown event_type {event_type!r}"])
    if event_type in V3_TYPES and version < 3:
        return ValidationResult(None, [f"event_type {event_type!r} needs schema_version 3"])

    missing = [f for f in (*required_fields(version), *TYPE_REQUIRED[event_type]) if _blank(rec.get(f))]
    if missing:
        errors.append("missing required field(s): " + ", ".join(missing))

    if not _blank(rec.get("event_id")) and not _EVENT_ID.match(str(rec["event_id"])):
        errors.append("event_id is not a UUID")
    if not _blank(rec.get("customer_id")) and not (_CUSTOMER_KEY if version >= 3 else _CUSTOMER_ID).match(
        str(rec["customer_id"])
    ):
        errors.append(f"malformed customer_id {rec['customer_id']!r}")
    product_pattern = _STOCK_CODE if version >= 3 else _PRODUCT_ID
    if not _blank(rec.get("product_id")) and not product_pattern.match(str(rec["product_id"])):
        errors.append(f"malformed product_id {rec['product_id']!r}")

    ts = parse_timestamp(rec.get("event_timestamp"))
    if not _blank(rec.get("event_timestamp")):
        if ts is None:
            errors.append(f"unparseable event_timestamp {rec['event_timestamp']!r}")
        elif ts > now + FUTURE_TOLERANCE:
            errors.append("event_timestamp is in the future")
        elif ts < EARLIEST_VALID:
            errors.append("event_timestamp is implausibly old")

    zero_ok = event_type in ZERO_AMOUNT_TYPES or (
        event_type in MAYBE_FREE_TYPES and str(rec.get("source")) in ZERO_AMOUNT_SOURCES
    )
    amount = None
    if event_type in MONETARY_TYPES and not _blank(rec.get("amount")):
        try:
            amount = float(rec["amount"])
        except (TypeError, ValueError):
            errors.append(f"amount is not numeric: {rec['amount']!r}")
        else:
            if not math.isfinite(amount) or amount < 0 or (amount == 0 and not zero_ok):
                errors.append(f"amount must be positive, got {rec['amount']!r}")
                amount = None
    currency = rec.get("currency")
    known = _CURRENCY.match(str(currency)) if version >= 3 else currency in CURRENCIES
    if not _blank(currency) and not known:
        errors.append(f"unsupported currency {currency!r}")
    if amount is not None and currency in FX_TO_USD and amount * FX_TO_USD[currency] > MAX_AMOUNT:
        errors.append(f"amount exceeds the {MAX_AMOUNT:,.0f} USD-equivalent limit")

    quantity = rec.get("quantity")
    if not _blank(quantity) and (
        isinstance(quantity, bool)
        or not isinstance(quantity, int | float)
        or quantity != int(quantity)
        or not 1 <= int(quantity) <= MAX_QUANTITY[version]
    ):
        errors.append(f"quantity must be an integer from 1 to {MAX_QUANTITY[version]}, got {quantity!r}")

    attributes = rec.get("attributes") if version >= 3 else None
    if attributes is not None and not isinstance(attributes, dict):
        errors.append("attributes must be an object")
    elif attributes is not None:
        absent = [a for a in REQUIRED_ATTRIBUTES.get(event_type, ()) if _blank(attributes.get(a))]
        if absent:
            errors.append("missing required field(s): " + ", ".join(f"attributes.{a}" for a in absent))
    data_mode = rec.get("data_mode")
    if not _blank(data_mode) and data_mode not in DATA_MODES:
        errors.append(f"unknown data_mode {data_mode!r}")

    if errors:
        return ValidationResult(None, errors)

    canonical = {f: rec.get(f) for f in CANONICAL_FIELDS}
    canonical["event_timestamp"] = format_timestamp(ts)  # type: ignore[arg-type]  # validated above
    ingest_ts = parse_timestamp(rec.get("ingestion_timestamp"))
    canonical["ingestion_timestamp"] = format_timestamp(ingest_ts) if ingest_ts else None
    canonical["amount"] = amount
    assert currency is not None or amount is None  # required for monetary events, checked above
    canonical["amount_usd"] = (
        round(amount * FX_TO_USD[str(currency)], 2) if amount is not None and currency in FX_TO_USD else None
    )
    canonical["quantity"] = int(quantity) if quantity is not None and not _blank(quantity) else None
    canonical["attributes"] = json.dumps(attributes, separators=(",", ":")) if attributes else None
    canonical["schema_version"] = int(str(version))  # validated as 1 or 2 above
    return ValidationResult(canonical)
