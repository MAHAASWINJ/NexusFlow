"""E-commerce event contract: event types, required fields, topics and schema versions.

Schema version 1 is the original contract. Version 2 (introduced mid-stream to exercise schema
evolution) nests device information (``device: {type, os}``) instead of ``device_type`` and sends
``amount`` as a decimal string. ``nexusflow.events.validation`` normalizes both to the canonical form.
"""
from __future__ import annotations

from enum import Enum

# This module and nexusflow.events.validation also run inside the Spark image (Python 3.10), so they
# avoid 3.11+ features such as enum.StrEnum and datetime.UTC.


class EventType(str, Enum):
    PRODUCT_VIEW = "product_view"
    PRODUCT_SEARCH = "product_search"
    ADD_TO_CART = "add_to_cart"
    REMOVE_FROM_CART = "remove_from_cart"
    CHECKOUT_STARTED = "checkout_started"
    ORDER_CREATED = "order_created"
    PAYMENT_COMPLETED = "payment_completed"
    PAYMENT_FAILED = "payment_failed"
    ORDER_CANCELLED = "order_cancelled"
    REFUND_ISSUED = "refund_issued"


ACTIVITY_TYPES = frozenset({EventType.PRODUCT_VIEW, EventType.PRODUCT_SEARCH, EventType.ADD_TO_CART,
                            EventType.REMOVE_FROM_CART, EventType.CHECKOUT_STARTED})
TRANSACTION_TYPES = frozenset({EventType.ORDER_CREATED, EventType.PAYMENT_COMPLETED, EventType.PAYMENT_FAILED,
                               EventType.ORDER_CANCELLED, EventType.REFUND_ISSUED})
# Event types that carry money and must have a valid positive amount.
MONETARY_TYPES = frozenset({EventType.ORDER_CREATED, EventType.PAYMENT_COMPLETED, EventType.PAYMENT_FAILED,
                            EventType.REFUND_ISSUED})


class Topics:
    ACTIVITY = "ecommerce.activity"
    TRANSACTIONS = "ecommerce.transactions"
    DLQ = "ecommerce.dlq"
    LABELS = "ecommerce.labels"  # delayed ground-truth labels (fraud outcomes), for model monitoring

    INGEST = (ACTIVITY, TRANSACTIONS)


def topic_for(event_type: str) -> str:
    return Topics.TRANSACTIONS if event_type in TRANSACTION_TYPES else Topics.ACTIVITY


# Fields every event must carry, whatever its type.
COMMON_REQUIRED = ("event_id", "event_type", "event_timestamp", "customer_id", "session_id",
                   "device_type", "country", "source", "schema_version")

# Additional fields required per event type (canonical names, after v2 normalization).
TYPE_REQUIRED: dict[str, tuple[str, ...]] = {
    EventType.PRODUCT_VIEW: ("product_id",),
    EventType.PRODUCT_SEARCH: ("search_query",),
    EventType.ADD_TO_CART: ("product_id", "quantity"),
    EventType.REMOVE_FROM_CART: ("product_id",),
    EventType.CHECKOUT_STARTED: (),
    EventType.ORDER_CREATED: ("order_id", "amount", "currency"),
    EventType.PAYMENT_COMPLETED: ("order_id", "amount", "currency", "payment_method"),
    EventType.PAYMENT_FAILED: ("order_id", "amount", "currency", "payment_method", "failure_reason"),
    EventType.ORDER_CANCELLED: ("order_id",),
    EventType.REFUND_ISSUED: ("order_id", "amount", "currency"),
}

# Canonical column order used by Spark, the lakehouse and the warehouse.
CANONICAL_FIELDS = (
    "event_id", "event_type", "event_timestamp", "ingestion_timestamp", "customer_id", "product_id",
    "session_id", "order_id", "amount", "currency", "amount_usd", "quantity", "search_query",
    "payment_method", "failure_reason", "device_type", "device_os", "country", "source", "schema_version",
)

SUPPORTED_SCHEMA_VERSIONS = (1, 2)
CURRENCIES = ("USD", "EUR", "GBP", "INR")
# Fixed demonstration exchange rates (to USD); real systems would use a dated rates table.
FX_TO_USD = {"USD": 1.0, "EUR": 1.08, "GBP": 1.27, "INR": 0.012}
DEVICE_TYPES = ("desktop", "mobile", "tablet")
COUNTRIES = ("US", "GB", "DE", "FR", "IN", "CA")
COUNTRY_CURRENCY = {"US": "USD", "CA": "USD", "GB": "GBP", "DE": "EUR", "FR": "EUR", "IN": "INR"}
PAYMENT_METHODS = ("card", "paypal", "upi", "bank_transfer")
SOURCES = ("web-frontend", "mobile-app", "order-service", "payment-service")
MAX_AMOUNT = 50_000.0  # amounts above this (in the event's currency, USD-equivalent) are rejected as invalid
