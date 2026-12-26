"""Deterministic synthetic e-commerce event generator with configurable data faults.

The generator simulates customer sessions as a state machine over a simulated clock and yields
``Emission`` objects (topic, key, payload). It never talks to Kafka itself; see
``nexusflow.kafka.producer``. Given the same configuration and seed it produces the same stream,
which makes tests and benchmarks reproducible.

Fraud ground truth is never placed inside an event (that would leak the label into features).
It is emitted separately on the labels topic after a simulated investigation delay.
"""

from __future__ import annotations

import heapq
import itertools
import math
import random
import uuid
from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any

from nexusflow.events.schema import (
    COUNTRIES,
    COUNTRY_CURRENCY,
    DEVICE_TYPES,
    FX_TO_USD,
    MONETARY_TYPES,
    PAYMENT_METHODS,
    TYPE_REQUIRED,
    EventType,
    Topics,
    topic_for,
)
from nexusflow.events.validation import format_timestamp

CATEGORIES = ("electronics", "fashion", "home", "beauty", "sports", "books", "toys", "grocery")
CATEGORY_PRICE = {
    "electronics": (5.3, 0.8),
    "fashion": (3.8, 0.6),
    "home": (4.2, 0.7),
    "beauty": (3.2, 0.5),
    "sports": (4.0, 0.7),
    "books": (2.8, 0.4),
    "toys": (3.4, 0.6),
    "grocery": (2.5, 0.5),
}
SEARCH_TERMS = (
    "laptop",
    "running shoes",
    "headphones",
    "coffee maker",
    "yoga mat",
    "novel",
    "lego",
    "face cream",
    "desk lamp",
    "backpack",
    "phone case",
    "jacket",
    "blender",
    "board game",
)
PERSONAS = {"browser": 0.45, "regular": 0.40, "loyal": 0.15}
CART_PROB = {"browser": 0.05, "regular": 0.16, "loyal": 0.30}
CHECKOUT_PROB = {"browser": 0.15, "regular": 0.35, "loyal": 0.55}
# Relative traffic by UTC hour: quiet overnight, peaks around midday and evening.
HOURLY_INTENSITY = [
    0.25,
    0.18,
    0.12,
    0.10,
    0.10,
    0.14,
    0.25,
    0.45,
    0.65,
    0.80,
    0.90,
    0.95,
    1.00,
    0.95,
    0.90,
    0.88,
    0.90,
    0.98,
    1.00,
    0.98,
    0.90,
    0.75,
    0.55,
    0.38,
]
FAILURE_REASONS = ("insufficient_funds", "card_declined", "gateway_timeout", "suspected_fraud_block")


@dataclass(frozen=True)
class FaultConfig:
    duplicate_rate: float = 0.02
    missing_field_rate: float = 0.01
    invalid_amount_rate: float = 0.005
    late_event_rate: float = 0.02
    out_of_order_rate: float = 0.03
    invalid_timestamp_rate: float = 0.003
    schema_v2_rate: float = 0.05

    @classmethod
    def none(cls) -> FaultConfig:
        return cls(0, 0, 0, 0, 0, 0, 0)


@dataclass(frozen=True)
class GeneratorConfig:
    seed: int = 42
    n_customers: int = 2000
    n_products: int = 400
    events_per_second: float = 50.0  # mean rate at peak intensity (simulated time)
    concurrent_sessions: int = 200
    fraud_rate: float = 0.02  # share of checkouts that are account-takeover fraud
    start: datetime | None = None  # simulated start time; defaults to now (UTC)
    faults: FaultConfig = field(default_factory=FaultConfig)


@dataclass(frozen=True)
class Emission:
    topic: str
    key: str
    value: dict[str, Any]
    emit_at: datetime  # simulated time at which the record is delivered (>= event time for late events)
    fault: str | None = None  # injected fault(s), "+"-joined, for test assertions and generator statistics

    @property
    def faults(self) -> set[str]:
        return set(self.fault.split("+")) if self.fault else set()


@dataclass
class Customer:
    customer_id: str
    country: str
    currency: str
    device: str
    persona: str
    signup: datetime


@dataclass
class Product:
    product_id: str
    category: str
    price_usd: float
    weight: float


@dataclass
class Session:
    session_id: str
    customer: Customer
    device: str
    country: str
    state: str = "start"
    cart: dict[str, int] = field(default_factory=dict)
    viewed: list[str] = field(default_factory=list)
    fraud: bool = False
    prefers_expensive: bool = False  # fraud sessions only: targets the priciest products
    order_id: str | None = None
    amount: float = 0.0
    payment_attempts: int = 0


class EventGenerator:
    def __init__(self, config: GeneratorConfig | None = None) -> None:
        self.cfg = config or GeneratorConfig()
        self.rng = random.Random(self.cfg.seed)
        self.clock = (self.cfg.start or datetime.now(UTC)).astimezone(UTC)
        self.products = self._make_products()
        self.customers = self._make_customers()
        self._product_ids = [p.product_id for p in self.products]
        self._product_weights = list(itertools.accumulate(p.weight for p in self.products))
        self._by_id = {p.product_id: p for p in self.products}
        self._sessions: list[Session] = []
        # Delayed deliveries: late and out-of-order events, follow-ups (cancellations, refunds) and labels.
        self._pending: list[tuple[datetime, int, Emission]] = []
        self._seq = itertools.count()
        self.stats: dict[str, int] = {}

    # --- reference data -------------------------------------------------------
    def _uuid(self) -> str:
        return str(uuid.UUID(int=self.rng.getrandbits(128), version=4))

    def _make_products(self) -> list[Product]:
        out = []
        for i in range(1, self.cfg.n_products + 1):
            cat = self.rng.choice(CATEGORIES)
            mu, sigma = CATEGORY_PRICE[cat]
            out.append(
                Product(f"P{i:05d}", cat, round(min(self.rng.lognormvariate(mu, sigma), 4000.0), 2), 1.0 / i**0.9)
            )  # Zipf-like popularity
        return out

    def _make_customers(self) -> list[Customer]:
        out = []
        personas, weights = zip(*PERSONAS.items(), strict=True)
        for i in range(1, self.cfg.n_customers + 1):
            country = self.rng.choices(COUNTRIES, weights=(40, 15, 12, 10, 15, 8))[0]
            out.append(
                Customer(
                    f"C{i:06d}",
                    country,
                    COUNTRY_CURRENCY[country],
                    self.rng.choices(DEVICE_TYPES, weights=(45, 45, 10))[0],
                    self.rng.choices(personas, weights=weights)[0],
                    self.clock - timedelta(days=self.rng.randint(1, 900)),
                )
            )
        return out

    def product_catalog(self) -> list[dict[str, Any]]:
        return [{"product_id": p.product_id, "category": p.category, "price_usd": p.price_usd} for p in self.products]

    def customer_directory(self) -> list[dict[str, Any]]:
        return [
            {
                "customer_id": c.customer_id,
                "home_country": c.country,
                "currency": c.currency,
                "preferred_device": c.device,
                "segment": c.persona,
                "signup_date": c.signup.date().isoformat(),
            }
            for c in self.customers
        ]

    # --- simulation -----------------------------------------------------------
    def _pick_product(self) -> str:
        return self.rng.choices(self._product_ids, cum_weights=self._product_weights)[0]

    def _new_session(self) -> Session:
        c = self.rng.choice(self.customers)
        fraud, prefers_expensive = False, False
        device, country = c.device, c.country
        if self.rng.random() < self.cfg.fraud_rate * 0.5:
            # Account takeover: usually from another country (30 % hide behind a proxy in the victim's
            # country) and often from another device.
            fraud = True
            if self.rng.random() >= 0.3:
                country = self.rng.choice([x for x in COUNTRIES if x != c.country])
            device = self.rng.choice(DEVICE_TYPES)
            prefers_expensive = self.rng.random() < 0.6
        else:
            # Legitimate customers travel and switch devices too, so neither signal alone proves fraud.
            if self.rng.random() < 0.06:
                country = self.rng.choice([x for x in COUNTRIES if x != c.country])
            if self.rng.random() < 0.12:
                device = self.rng.choice([d for d in DEVICE_TYPES if d != c.device])
        return Session(self._uuid(), c, device, country, fraud=fraud, prefers_expensive=prefers_expensive)

    def _advance_clock(self) -> None:
        intensity = HOURLY_INTENSITY[self.clock.hour]
        rate = max(self.cfg.events_per_second * intensity, 1e-3)
        self.clock += timedelta(seconds=self.rng.expovariate(rate))

    def _base(self, s: Session, event_type: EventType, source: str) -> dict[str, Any]:
        return {
            "event_id": self._uuid(),
            "event_type": event_type.value,
            "event_timestamp": format_timestamp(self.clock),
            "customer_id": s.customer.customer_id,
            "session_id": s.session_id,
            "device_type": s.device,
            "device_os": {"desktop": "windows", "mobile": self.rng.choice(("ios", "android")), "tablet": "ipados"}[
                s.device
            ],
            "country": s.country,
            "source": source,
            "schema_version": 1,
        }

    def _step(self, s: Session) -> list[tuple[dict[str, Any], datetime | None]]:
        """Advance one session by one action. Returns (event, deliver_at or None for now) pairs."""
        web = "mobile-app" if s.device != "desktop" else "web-frontend"
        out: list[tuple[dict[str, Any], datetime | None]] = []
        r = self.rng.random()
        persona = "loyal" if s.fraud else s.customer.persona  # fraudsters push towards checkout

        if s.state == "start":
            if r < 0.4:
                ev = self._base(s, EventType.PRODUCT_SEARCH, web)
                ev["search_query"] = self.rng.choice(SEARCH_TERMS)
                out.append((ev, None))
            s.state = "browsing"
            if not out:
                return self._step(s)
        elif s.state == "browsing":
            if r < 0.55 or not s.viewed:
                # Most fraudsters go for expensive items; some blend in with ordinary purchases.
                pid = self.rng.choice(self._expensive()) if s.prefers_expensive else self._pick_product()
                s.viewed.append(pid)
                ev = self._base(s, EventType.PRODUCT_VIEW, web)
                ev["product_id"] = pid
                out.append((ev, None))
            elif r < 0.55 + CART_PROB[persona] * 2:
                pid = s.viewed[-1]
                qty = self.rng.choices((1, 2, 3), weights=(80, 15, 5))[0] if not s.fraud else self.rng.randint(1, 4)
                s.cart[pid] = s.cart.get(pid, 0) + qty
                ev = self._base(s, EventType.ADD_TO_CART, web)
                ev.update(product_id=pid, quantity=qty)
                out.append((ev, None))
                s.state = "cart"
            elif r < 0.70 + CART_PROB[persona]:
                ev = self._base(s, EventType.PRODUCT_SEARCH, web)
                ev["search_query"] = self.rng.choice(SEARCH_TERMS)
                out.append((ev, None))
            else:
                s.state = "done"
        elif s.state == "cart":
            if r < 0.35:
                s.state = "browsing"
                return self._step(s)
            if r < 0.45 and len(s.cart) > 1:
                pid = self.rng.choice(sorted(s.cart))
                del s.cart[pid]
                ev = self._base(s, EventType.REMOVE_FROM_CART, web)
                ev["product_id"] = pid
                out.append((ev, None))
            elif r < 0.45 + CHECKOUT_PROB[persona]:
                out.append((self._base(s, EventType.CHECKOUT_STARTED, web), None))
                s.state = "checkout"
            else:
                s.state = "done"  # abandoned cart
        elif s.state == "checkout":
            if r < 0.85 or s.fraud:
                s.order_id = f"O{self.rng.getrandbits(40):012d}"
                local = sum(self._by_id[p].price_usd * q for p, q in s.cart.items()) / FX_TO_USD[s.customer.currency]
                s.amount = round(local, 2)
                ev = self._base(s, EventType.ORDER_CREATED, "order-service")
                ev.update(order_id=s.order_id, amount=s.amount, currency=s.customer.currency)
                out.append((ev, None))
                s.state = "paying"
            else:
                s.state = "done"
        elif s.state == "paying":
            s.payment_attempts += 1
            fail_p = 0.06 if not s.fraud else (0.55 if s.payment_attempts <= 2 else 0.1)
            method = (
                self.rng.choice(PAYMENT_METHODS)
                if s.fraud
                else ("upi" if s.customer.country == "IN" else self.rng.choice(PAYMENT_METHODS[:2]))
            )
            if self.rng.random() < fail_p and s.payment_attempts < 4:
                ev = self._base(s, EventType.PAYMENT_FAILED, "payment-service")
                ev.update(
                    order_id=s.order_id,
                    amount=s.amount,
                    currency=s.customer.currency,
                    payment_method=method,
                    failure_reason=self.rng.choice(FAILURE_REASONS),
                )
                out.append((ev, None))
                if self.rng.random() < 0.25 and not s.fraud:
                    s.state = "done"  # customer gives up
            else:
                ev = self._base(s, EventType.PAYMENT_COMPLETED, "payment-service")
                ev.update(order_id=s.order_id, amount=s.amount, currency=s.customer.currency, payment_method=method)
                out.append((ev, None))
                out.extend(self._after_payment(s))
                s.state = "done"
        return out

    def _expensive(self) -> list[str]:
        if not hasattr(self, "_expensive_cache"):
            ranked = sorted(self.products, key=lambda p: -p.price_usd)
            self._expensive_cache = [p.product_id for p in ranked[: max(10, len(ranked) // 10)]]
        return self._expensive_cache

    def _after_payment(self, s: Session) -> list[tuple[dict[str, Any], datetime | None]]:
        """Follow-up events delivered later: cancellations, refunds and the delayed fraud label."""
        out: list[tuple[dict[str, Any], datetime | None]] = []
        r = self.rng.random()
        if r < 0.02:
            at = self.clock + timedelta(minutes=self.rng.uniform(5, 120))
            ev = self._base(s, EventType.ORDER_CANCELLED, "order-service")
            ev.update(order_id=s.order_id, event_timestamp=format_timestamp(at))
            out.append((ev, at))
        elif r < 0.05 or (s.fraud and r < 0.5):
            at = self.clock + timedelta(hours=self.rng.uniform(1, 48))
            ev = self._base(s, EventType.REFUND_ISSUED, "payment-service")
            ev.update(
                order_id=s.order_id, amount=s.amount, currency=s.customer.currency, event_timestamp=format_timestamp(at)
            )
            out.append((ev, at))
        label_at = self.clock + timedelta(minutes=self.rng.uniform(30, 360))
        out.append(
            (
                {
                    "label_type": "fraud",
                    "order_id": s.order_id,
                    "customer_id": s.customer.customer_id,
                    "is_fraud": s.fraud,
                    "transaction_timestamp": format_timestamp(self.clock),
                    "label_timestamp": format_timestamp(label_at),
                },
                label_at,
            )
        )
        return out

    # --- faults ---------------------------------------------------------------
    def _count(self, key: str) -> None:
        self.stats[key] = self.stats.get(key, 0) + 1

    def _to_v2(self, ev: dict[str, Any]) -> dict[str, Any]:
        out = dict(ev)
        out["schema_version"] = 2
        out["device"] = {"type": out.pop("device_type"), "os": out.pop("device_os", None)}
        if out.get("amount") is not None:
            out["amount"] = f"{out['amount']:.2f}"
        return out

    def _apply_faults(self, ev: dict[str, Any]) -> tuple[dict[str, Any], str | None, timedelta | None]:
        f = self.cfg.faults
        r = self.rng.random
        delay = None
        faults: list[str] = []
        if r() < f.schema_v2_rate:
            ev = self._to_v2(ev)
            faults.append("schema_v2")
        if r() < f.missing_field_rate:
            required = [
                k for k in ("customer_id", "session_id", "country", *TYPE_REQUIRED[ev["event_type"]]) if k in ev
            ]
            ev = dict(ev)
            ev.pop(self.rng.choice(required), None)
            faults.append("missing_field")
        elif ev["event_type"] in MONETARY_TYPES and r() < f.invalid_amount_rate:
            ev = dict(ev)
            ev["amount"] = self.rng.choice((-abs(float(ev.get("amount") or 10)), 0, "N/A", 1e9))
            faults.append("invalid_amount")
        elif r() < f.invalid_timestamp_rate:
            ev = dict(ev)
            ev["event_timestamp"] = self.rng.choice(
                ("not-a-timestamp", "1970-01-01T00:00:00Z", "2999-01-01T00:00:00Z", "31/12/2026 10:00")
            )
            faults.append("invalid_timestamp")
        if r() < f.late_event_rate:
            delay = timedelta(minutes=self.rng.uniform(2, 90))
            faults.append("late")
        elif r() < f.out_of_order_rate:
            delay = timedelta(seconds=self.rng.uniform(1, 45))
            faults.append("out_of_order")
        return ev, "+".join(faults) or None, delay

    # --- public API -----------------------------------------------------------
    def _schedule(self, em: Emission) -> None:
        heapq.heappush(self._pending, (em.emit_at, next(self._seq), em))

    def _due(self) -> Iterator[Emission]:
        while self._pending and self._pending[0][0] <= self.clock:
            yield heapq.heappop(self._pending)[2]

    def generate(self, n: int | None = None, until: datetime | None = None) -> Iterator[Emission]:
        """Yield emissions in delivery order until ``n`` business events were simulated or ``until`` is reached."""
        produced = 0
        while (n is None or produced < n) and (until is None or self.clock < until):
            self._advance_clock()
            yield from self._due()
            while len(self._sessions) < self.cfg.concurrent_sessions:
                self._sessions.append(self._new_session())
            idx = self.rng.randrange(len(self._sessions))
            s = self._sessions[idx]
            for ev, deliver_at in self._step(s):
                if "label_type" in ev:  # delayed ground truth, not a business event
                    self._schedule(Emission(Topics.LABELS, ev["order_id"], ev, deliver_at or self.clock))
                    continue
                produced += 1
                self._count(ev["event_type"])
                clean = ev
                ev, fault, delay = self._apply_faults(ev)
                at = (deliver_at or self.clock) + (delay or timedelta(0))
                em = Emission(topic_for(clean["event_type"]), clean["customer_id"], ev, at, fault)
                for name in em.faults:
                    self._count(f"fault:{name}")
                if at > self.clock:
                    self._schedule(em)
                else:
                    yield em
                if self.rng.random() < self.cfg.faults.duplicate_rate:
                    self._count("fault:duplicate")
                    dup_at = at + timedelta(seconds=self.rng.uniform(0, 30))
                    dup_faults = "+".join(filter(None, (fault, "duplicate")))
                    self._schedule(Emission(em.topic, em.key, dict(ev), dup_at, dup_faults))
            if s.state == "done":
                self._sessions[idx] = self._new_session()

    def drain(self) -> Iterator[Emission]:
        """Deliver everything still scheduled (late events, follow-ups, labels), advancing the clock."""
        while self._pending:
            at, _, em = heapq.heappop(self._pending)
            self.clock = max(self.clock, at)
            yield em


def intensity_profile() -> list[float]:
    """Hourly traffic multipliers (exposed for documentation and tests)."""
    return list(HOURLY_INTENSITY)


def expected_daily_events(events_per_second: float) -> int:
    return int(math.fsum(events_per_second * i * 3600 for i in HOURLY_INTENSITY))
