"""E-commerce event contract: event types, required fields, topics and schema versions.

Schema version 1 is the original contract. Version 2 (introduced mid-stream to exercise schema
evolution) nests device information (``device: {type, os}``) instead of ``device_type`` and sends
``amount`` as a decimal string. Version 3 is for sources that are not a web shop front end (invoicing
systems, card processors): what such a source does not record (device, session, country, sometimes the
customer) may be absent instead of being filled with invented values, and ``attributes`` carries
source-specific facts. ``nexusflow.events.validation`` normalizes all versions to the canonical form.
"""

from __future__ import annotations

from enum import StrEnum


class EventType(StrEnum):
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
    ORDER_ITEM = "order_item"  # v3: one invoice line
    CARD_TRANSACTION = "card_transaction"  # v3: a card payment seen by the processor, not linked to an order
    ORDER_UPDATED = "order_updated"  # v3: an order's status at a point in time
    PRODUCT_UPDATED = "product_updated"  # v3: a catalogue entry at a point in time
    INVENTORY_UPDATED = "inventory_updated"  # v3: stock of one item at one location
    PAGE_EDIT = "page_edit"  # v3: one edit of a wiki page (live source)


ACTIVITY_TYPES = frozenset(
    {
        EventType.PRODUCT_VIEW,
        EventType.PRODUCT_SEARCH,
        EventType.ADD_TO_CART,
        EventType.REMOVE_FROM_CART,
        EventType.CHECKOUT_STARTED,
    }
)
TRANSACTION_TYPES = frozenset(
    {
        EventType.ORDER_CREATED,
        EventType.PAYMENT_COMPLETED,
        EventType.PAYMENT_FAILED,
        EventType.ORDER_CANCELLED,
        EventType.REFUND_ISSUED,
        EventType.ORDER_ITEM,
        EventType.CARD_TRANSACTION,
        EventType.ORDER_UPDATED,
    }
)
# Event types that carry money and must have a valid positive amount.
MONETARY_TYPES = frozenset(
    {
        EventType.ORDER_CREATED,
        EventType.PAYMENT_COMPLETED,
        EventType.PAYMENT_FAILED,
        EventType.REFUND_ISSUED,
        EventType.ORDER_ITEM,
        EventType.CARD_TRANSACTION,
    }
)
# Card processors report zero-amount transactions (card verifications); everything else must be positive.
ZERO_AMOUNT_TYPES = frozenset({EventType.CARD_TRANSACTION})
# A shop's own orders and lines can be free (full discount, gift); in the retail dataset a zero price is a defect.
ZERO_AMOUNT_SOURCES = ("shopify", "woocommerce")
MAYBE_FREE_TYPES = frozenset({EventType.ORDER_CREATED, EventType.ORDER_ITEM})
# Event types introduced with v3; older versions never carried them.
V3_TYPES = frozenset(
    {
        EventType.ORDER_ITEM,
        EventType.CARD_TRANSACTION,
        EventType.PAGE_EDIT,
        EventType.ORDER_UPDATED,
        EventType.PRODUCT_UPDATED,
        EventType.INVENTORY_UPDATED,
    }
)
# Attributes an event type cannot do without.
REQUIRED_ATTRIBUTES: dict[str, tuple[str, ...]] = {
    EventType.PAGE_EDIT: ("wiki", "rev_id", "title", "namespace", "user_key", "user_kind", "new_len"),
    EventType.ORDER_UPDATED: ("financial_status",),
    EventType.PRODUCT_UPDATED: ("status",),
    EventType.INVENTORY_UPDATED: ("inventory_item_id", "location_id"),
}
DATA_MODES = ("live", "batch", "synthetic")  # provenance: how the record entered the platform


class Topics:
    ACTIVITY = "ecommerce.activity"
    TRANSACTIONS = "ecommerce.transactions"
    DLQ = "ecommerce.dlq"
    EDITS = "wiki.edits"  # live public edits (nexusflow.connectors.wikimedia)
    LABELS = "ecommerce.labels"  # delayed ground-truth labels (fraud outcomes), for model monitoring

    SHOPIFY_RAW = "shopify.raw"  # original payloads without personal data; stored in Bronze only

    INGEST = (ACTIVITY, TRANSACTIONS, EDITS)


def topic_for(event_type: str) -> str:
    if event_type == EventType.PAGE_EDIT:
        return Topics.EDITS
    return Topics.TRANSACTIONS if event_type in TRANSACTION_TYPES else Topics.ACTIVITY


# Fields every event must carry, whatever its type.
COMMON_REQUIRED = (
    "event_id",
    "event_type",
    "event_timestamp",
    "customer_id",
    "session_id",
    "device_type",
    "country",
    "source",
    "schema_version",
)

# What every v3 event must carry; the other common fields are validated only when present.
V3_REQUIRED = ("event_id", "event_type", "event_timestamp", "source", "schema_version")


def required_fields(version: int) -> tuple[str, ...]:
    return V3_REQUIRED if version >= 3 else COMMON_REQUIRED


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
    EventType.ORDER_ITEM: ("order_id", "product_id", "quantity", "amount", "currency"),
    EventType.CARD_TRANSACTION: ("order_id", "amount", "currency", "attributes"),
    EventType.PAGE_EDIT: ("order_id", "attributes"),
    EventType.ORDER_UPDATED: ("order_id", "attributes"),
    EventType.PRODUCT_UPDATED: ("product_id", "attributes"),
    EventType.INVENTORY_UPDATED: ("attributes",),
}

# Canonical column order used by Spark, the lakehouse and the warehouse.
CANONICAL_FIELDS = (
    "event_id",
    "event_type",
    "event_timestamp",
    "ingestion_timestamp",
    "customer_id",
    "product_id",
    "session_id",
    "order_id",
    "amount",
    "currency",
    "amount_usd",
    "quantity",
    "search_query",
    "payment_method",
    "failure_reason",
    "device_type",
    "device_os",
    "country",
    "source",
    "schema_version",
    "attributes",  # JSON object as text (v3), e.g. a line's description or a card transaction's components
    "data_mode",
)

SUPPORTED_SCHEMA_VERSIONS = (1, 2, 3)
# Versions 1 and 2 know four currencies; v3 accepts any ISO 4217 code, and leaves amount_usd empty without a rate.
CURRENCIES = ("USD", "EUR", "GBP", "INR")
# Fixed demonstration exchange rates (to USD); real systems would use a dated rates table.
FX_TO_USD = {"USD": 1.0, "EUR": 1.08, "GBP": 1.27, "INR": 0.012}
DEVICE_TYPES = ("desktop", "mobile", "tablet")
COUNTRIES = ("US", "GB", "DE", "FR", "IN", "CA")
COUNTRY_CURRENCY = {"US": "USD", "CA": "USD", "GB": "GBP", "DE": "EUR", "FR": "EUR", "IN": "INR"}
PAYMENT_METHODS = ("card", "paypal", "upi", "bank_transfer")
SOURCES = ("web-frontend", "mobile-app", "order-service", "payment-service", "retail-invoicing", "card-processor")
MAX_QUANTITY = {1: 100, 2: 100, 3: 100_000}  # v3 includes wholesale order lines
# Wholesale invoices reach 215,000 USD (docs/DATA_PIPELINES.md), so the limit only stops corrupt values.
MAX_AMOUNT = 500_000.0  # amounts above this (in the event's currency, USD-equivalent) are rejected as invalid
