"""Live view of the Kafka stream for the dashboard, with real-time fraud scoring.

A background thread consumes the ingest topics from their latest offsets (it does not commit and never
affects other consumers) and keeps:

* the most recent events, per-second throughput and per-minute business counters (processing time);
* per-session context (views, cart additions, start time, failed payment attempts per order), so every
  ``payment_completed`` event can be scored by the fraud champion exactly like the /predict endpoint, and
  logged to ``monitoring.predictions`` for drift and performance monitoring once labels arrive.
"""

from __future__ import annotations

import json
import logging
import threading
import time
import uuid
from collections import Counter, OrderedDict, defaultdict, deque
from datetime import UTC, datetime
from typing import Any

from confluent_kafka import KafkaException

from nexusflow.config import get_settings
from nexusflow.events.schema import Topics
from nexusflow.events.validation import parse_timestamp, validate
from nexusflow.kafka.clients import Consumer

log = logging.getLogger("nexusflow.api.live")


def is_scored(attrs: dict[str, Any]) -> bool:
    """The revert model covers articles of the English Wikipedia, which is what it was trained on."""
    return attrs.get("wiki") == "enwiki" and attrs.get("namespace") == 0 and bool(attrs.get("title"))


def edit_in(ev: dict[str, Any]) -> dict[str, Any]:
    """A page_edit event as model request, with the same meaning per field as dbt's stg_page_edits."""
    a = ev["attributes"]
    return {
        "edit_id": ev["order_id"],
        "user_id": f"{a['wiki']}:{a['user_key']}" if a.get("user_key") else None,
        "page_id": f"{a['wiki']}:{a['title']}",
        "user_kind": a.get("user_kind") or "hidden",
        "is_minor": bool(a.get("minor")),
        "is_new_page": bool(a.get("is_new")),
        "old_len": a.get("old_len") or 0,
        "new_len": a.get("new_len") or 0,
        "comment_len": a.get("comment_len") or 0,
        "is_section_edit": bool(a.get("section_edit")),
    }


def quantile(ordered: list[float], q: float) -> float | None:
    return round(ordered[min(int(q * len(ordered)), len(ordered) - 1)], 2) if ordered else None


class SessionContext:
    __slots__ = ("cart_additions", "failed", "started", "views")

    def __init__(self, started: datetime) -> None:
        self.started, self.views, self.cart_additions = started, 0, 0
        self.failed: Counter[str] = Counter()


class LiveFeed:
    def __init__(self, max_events: int = 200, max_sessions: int = 20000, score_payments: bool = True) -> None:
        self.events: deque[dict[str, Any]] = deque(maxlen=max_events)
        self.live_events: deque[dict[str, Any]] = deque(maxlen=max_events)  # the live ones among them
        self.alerts: deque[dict[str, Any]] = deque(maxlen=100)
        self.risky_edits: deque[dict[str, Any]] = deque(maxlen=100)
        self.per_second: deque[tuple[int, int, int]] = deque(maxlen=600)  # (epoch second, records, of them live)
        self.delays: deque[float] = deque(maxlen=1000)  # seconds from a live event's own time to its arrival here
        self.edits: list[dict[str, Any]] = []  # collected per poll, scored together
        self.scoring_error: str | None = None
        self.per_minute: OrderedDict[int, defaultdict[str, float]] = OrderedDict()  # counts and revenue
        self.totals: Counter[str] = Counter()
        self.sessions: OrderedDict[str, SessionContext] = OrderedDict()
        self.max_sessions = max_sessions
        self.score_payments = score_payments
        self.connected = False
        self.last_error: str | None = None
        self.started_at = time.time()
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    # ------------------------------------------------------------------ lifecycle
    def start(self) -> None:
        if self._thread is None:
            self._thread = threading.Thread(target=self._run, name="live-feed", daemon=True)
            self._thread.start()

    @property
    def healthy(self) -> bool:
        return self.connected and self._thread is not None and self._thread.is_alive()

    def stop(self) -> None:
        self._stop.set()
        if self._thread:
            self._thread.join(timeout=5)

    def _run(self) -> None:
        while not self._stop.is_set():
            consumer = None
            try:
                consumer = Consumer(
                    {
                        "bootstrap.servers": get_settings().kafka_bootstrap,
                        "group.id": f"nexusflow-api-live-{uuid.uuid4().hex[:8]}",
                        "enable.auto.commit": False,
                        "auto.offset.reset": "latest",
                        "socket.timeout.ms": 5000,
                        "session.timeout.ms": 10000,
                        "error_cb": self._on_kafka_error,
                    }
                )
                consumer.subscribe(list(Topics.INGEST))
                last_probe = 0.0
                while not self._stop.is_set():
                    msgs = consumer.consume(500, timeout=1.0)
                    # The client does not raise when the broker disappears (it retries and logs), so
                    # reachability is confirmed with a cheap metadata request every 10 seconds.
                    if msgs or time.monotonic() - last_probe > 10:
                        if not msgs:
                            consumer.list_topics(timeout=3)
                        self.connected, self.last_error, last_probe = True, None, time.monotonic()
                    for m in msgs:
                        if m.error():
                            continue
                        try:
                            self._handle(m.topic(), m.value())
                        except Exception:  # one record must never end the feed; Spark judges it independently
                            self.totals["feed_errors"] += 1
                            log.exception("live feed could not handle a record of %s", m.topic())
                    self._score_edits()
            except (KafkaException, OSError) as exc:
                self.connected, self.last_error = False, str(exc)
                log.warning("live feed disconnected: %s; retrying in 5 s", exc)
                time.sleep(5)
            finally:
                if consumer is not None:
                    consumer.close()

    def _on_kafka_error(self, err) -> None:
        from confluent_kafka import KafkaError

        if err.code() in (KafkaError._ALL_BROKERS_DOWN, KafkaError._TRANSPORT):
            self.connected, self.last_error = False, err.str()

    # ------------------------------------------------------------------ processing
    def _handle(self, topic: str, raw: bytes | None) -> None:
        now = int(time.time())
        try:
            record = json.loads(raw) if raw else None
        except ValueError:
            record = None
        result = validate(record) if isinstance(record, dict) else None
        with self._lock:
            live = int(isinstance(record, dict) and record.get("data_mode") == "live")
            if self.per_second and self.per_second[-1][0] == now:
                self.per_second[-1] = (now, self.per_second[-1][1] + 1, self.per_second[-1][2] + live)
            else:
                self.per_second.append((now, 1, live))
            minute = now // 60 * 60
            bucket = self.per_minute.setdefault(minute, defaultdict(float))
            while len(self.per_minute) > 120:
                self.per_minute.popitem(last=False)
            if result is None or not result.ok:
                bucket["invalid"] += 1
                self.totals["invalid"] += 1
                return
            ev = result.valid_record
            bucket[ev["event_type"]] += 1
            bucket["events"] += 1
            self.totals[ev["event_type"]] += 1
            self.totals["events"] += 1
            self.totals[f"mode_{ev.get('data_mode') or 'unknown'}"] += 1
            attrs = ev["attributes"] = json.loads(ev.get("attributes") or "{}")  # JSON text in the canonical form
            if live and (at := parse_timestamp(ev["event_timestamp"])):
                self.delays.append(max((datetime.now(UTC) - at).total_seconds(), 0.0))
            if live and ev["event_type"] == "page_edit" and is_scored(attrs):
                self.edits.append(ev)
            if ev["event_type"] == "payment_completed":
                bucket["revenue_usd"] += float(ev.get("amount_usd") or 0)
            shown = (
                {
                    k: ev.get(k)
                    for k in (
                        "event_id",
                        "event_type",
                        "event_timestamp",
                        "customer_id",
                        "product_id",
                        "order_id",
                        "amount_usd",
                        "country",
                        "device_type",
                        "payment_method",
                        "data_mode",
                    )
                }
                | {k: attrs.get(k) for k in ("wiki", "title", "user_kind", "old_len", "new_len")}
                | {"topic": topic}
            )
            self.events.append(shown)
            if live:
                self.live_events.append(shown)
            if ev.get("data_mode") in ("live", "batch"):
                return  # the scenario-trained payment model does not apply to real payments
            ctx = self._session(ev)
        if ev["event_type"] == "payment_completed" and self.score_payments:
            self._score_payment(ev, ctx)

    def _score_edits(self) -> None:
        from nexusflow.api.scoring import EditIn, score_edits

        with self._lock:
            batch, self.edits = self.edits, []
        if not batch:
            return
        edits = [edit_in(ev) for ev in batch]
        times = [parse_timestamp(ev["event_timestamp"]) or datetime.now(UTC) for ev in batch]
        try:
            results = score_edits([EditIn(**e) for e in edits], times, source="live")
        except LookupError as exc:  # no champion yet
            self.scoring_error = str(exc)
            return
        except Exception as exc:  # scoring must never stop the feed
            self.scoring_error = f"{type(exc).__name__}: {exc}"
            log.warning("live scoring failed: %s", exc)
            return
        self.scoring_error = None
        with self._lock:
            self.totals["edits_scored"] += len(results)
            for ev, r in zip(batch, results, strict=True):
                if r["flagged"]:
                    self.totals["edits_flagged"] += 1
                    self.risky_edits.append(
                        {
                            "edit_id": r["edit_id"], "title": ev["attributes"].get("title"),
                            "user_kind": ev["attributes"].get("user_kind"), "score": r["probability_reverted"],
                            "delta": (ev["attributes"].get("new_len") or 0) - (ev["attributes"].get("old_len") or 0),
                            "at": ev["event_timestamp"], "model_version": r["model_version"],
                        }
                    )  # fmt: skip

    def _session(self, ev: dict[str, Any]) -> SessionContext:
        sid = ev.get("session_id") or ""
        ctx = self.sessions.get(sid)
        if ctx is None:
            ctx = SessionContext(parse_timestamp(ev["event_timestamp"]) or datetime.now(UTC))
            self.sessions[sid] = ctx
            while len(self.sessions) > self.max_sessions:
                self.sessions.popitem(last=False)
        self.sessions.move_to_end(sid)
        t = ev["event_type"]
        if t == "product_view":
            ctx.views += 1
        elif t == "add_to_cart":
            ctx.cart_additions += 1
        elif t == "payment_failed" and ev.get("order_id"):
            ctx.failed[ev["order_id"]] += 1
        return ctx

    def _score_payment(self, ev: dict[str, Any], ctx: SessionContext) -> None:
        from nexusflow.api.scoring import TransactionIn, score_transaction

        ts = parse_timestamp(ev["event_timestamp"]) or datetime.now(UTC)
        try:
            tx = TransactionIn(
                customer_id=ev["customer_id"],
                order_id=ev.get("order_id"),
                amount_usd=float(ev.get("amount_usd") or 0),
                payment_method=ev.get("payment_method"),
                device_type=ev.get("device_type"),
                country=ev.get("country"),
                event_hour=ts.hour,
                failed_attempts_this_order=ctx.failed.get(ev.get("order_id") or "", 0),
                session_views=ctx.views,
                session_cart_additions=ctx.cart_additions,
                session_seconds_to_payment=max((ts - ctx.started).total_seconds(), 0),
            )
            result = score_transaction(tx, source="live")
        except LookupError:  # no fraud champion registered yet
            return
        except Exception as exc:  # scoring must never stop the feed
            log.warning("live scoring failed: %s", exc)
            return
        with self._lock:
            self.totals["payments_scored"] += 1
            if result["decision"] == "review":
                self.totals["payments_flagged"] += 1
                self.alerts.append(
                    {
                        "order_id": ev.get("order_id"),
                        "customer_id": ev["customer_id"],
                        "amount_usd": ev.get("amount_usd"),
                        "score": result["score"],
                        "reasons": result["reasons"],
                        "at": ev["event_timestamp"],
                    }
                )

    # ------------------------------------------------------------------ views
    def _recent(self, n: int = 50) -> list[dict[str, Any]]:
        """The newest events first. A backfill arrives by the thousand, so live events keep half the places."""
        newest = list(self.events)[-n:][::-1]
        live = list(self.live_events)[-(n // 2) :][::-1]
        if sum(e["data_mode"] == "live" for e in newest) >= len(live):
            return newest
        return live + [e for e in newest if e["data_mode"] != "live"][: n - len(live)]

    def snapshot(self) -> dict[str, Any]:
        now = int(time.time())
        with self._lock:
            last60 = [(c, n_live) for s, c, n_live in self.per_second if s > now - 60]
            series = [{"t": s, "records": c, "live": n_live} for s, c, n_live in self.per_second if s > now - 300]
            delays = sorted(self.delays)
            minutes = [
                {"minute": datetime.fromtimestamp(m, UTC).isoformat(), **{k: round(v, 2) for k, v in c.items()}}
                for m, c in list(self.per_minute.items())[-30:]
            ]
            return {
                "connected": self.connected,
                "last_error": self.last_error,
                "records_per_second_1m": round(sum(c for c, _ in last60) / 60, 2),
                "live_records_per_second_1m": round(sum(n for _, n in last60) / 60, 2),
                "live_delay_s": {"p50": quantile(delays, 0.5), "p95": quantile(delays, 0.95), "events": len(delays)},
                "recent_risky_edits": list(self.risky_edits)[-20:][::-1],
                "scoring_error": self.scoring_error,
                "throughput": series,
                "minutes": minutes,
                "recent_events": self._recent(),
                "recent_fraud_flags": list(self.alerts)[-20:][::-1],
                "totals": dict(self.totals),
                "since": datetime.fromtimestamp(self.started_at, UTC).isoformat(),
                "time_basis": "processing time (arrival at the API)",
            }


feed = LiveFeed()
