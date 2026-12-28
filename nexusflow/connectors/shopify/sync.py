"""Historical backfill, reconciliation and webhook subscriptions through the GraphQL Admin API."""

from __future__ import annotations

import json
import logging
from collections.abc import Iterator
from datetime import UTC, datetime
from typing import Any

from nexusflow.connectors.base import Batch, ConfigurationError, Record, SourceError
from nexusflow.connectors.shopify import HISTORY_SOURCE, deliveries, mapping
from nexusflow.connectors.shopify.client import Client, QueryTooExpensive
from nexusflow.events.schema import Topics, topic_for
from nexusflow.events.validation import format_timestamp, parse_timestamp

log = logging.getLogger("nexusflow.connectors.shopify")

_MONEY = "{ shopMoney { amount currencyCode } }"
_LINES = f"""pageInfo {{ hasNextPage endCursor }}
  nodes {{ id name sku quantity originalUnitPriceSet {_MONEY} product {{ id }} variant {{ id }} }}"""
ORDERS = f"""query Orders($first: Int!, $after: String, $filter: String!) {{
  orders(first: $first, after: $after, sortKey: UPDATED_AT, query: $filter) {{
    pageInfo {{ hasNextPage endCursor }}
    nodes {{
      id name createdAt updatedAt cancelledAt test displayFinancialStatus displayFulfillmentStatus
      totalPriceSet {_MONEY} currentTotalPriceSet {_MONEY}
      customer {{ id }} shippingAddress {{ countryCodeV2 }}
      lineItems(first: 25) {{ {_LINES} }}
      transactions(first: 20) {{ id kind status gateway errorCode test createdAt processedAt amountSet {_MONEY} }}
      refunds(first: 20) {{ id createdAt processedAt totalRefundedSet {_MONEY} }}
    }}
  }}
}}"""
MORE_LINES = f"""query Lines($id: ID!, $after: String) {{
  order(id: $id) {{ lineItems(first: 100, after: $after) {{ {_LINES} }} }}
}}"""
PRODUCTS = """query Products($first: Int!, $after: String, $filter: String!) {
  products(first: $first, after: $after, sortKey: UPDATED_AT, query: $filter) {
    pageInfo { hasNextPage endCursor }
    nodes {
      id title status vendor productType updatedAt
      variants(first: 50) { nodes { id sku title price inventoryItem { id } } }
    }
  }
}"""
INVENTORY = """query Inventory($first: Int!, $after: String) {
  inventoryItems(first: $first, after: $after) {
    pageInfo { hasNextPage endCursor }
    nodes {
      id
      inventoryLevels(first: 10) {
        nodes { updatedAt location { id } quantities(names: ["available"]) { name quantity } }
      }
    }
  }
}"""
SHOP = "query Shop { shop { name currencyCode ianaTimezone plan { publicDisplayName partnerDevelopment } } }"
SUBSCRIPTIONS = """query Subscriptions($after: String) {
  webhookSubscriptions(first: 100, after: $after) {
    pageInfo { hasNextPage endCursor }
    nodes { id topic uri }
  }
}"""
SUBSCRIBE = """mutation Subscribe($topic: WebhookSubscriptionTopic!, $sub: WebhookSubscriptionInput!) {
  webhookSubscriptionCreate(topic: $topic, webhookSubscription: $sub) {
    webhookSubscription { id } userErrors { field message }
  }
}"""
RESUBSCRIBE = """mutation Resubscribe($id: ID!, $sub: WebhookSubscriptionInput!) {
  webhookSubscriptionUpdate(id: $id, webhookSubscription: $sub) {
    webhookSubscription { id } userErrors { field message }
  }
}"""
UNSUBSCRIBE = """mutation Unsubscribe($id: ID!) {
  webhookSubscriptionDelete(id: $id) { deletedWebhookSubscriptionId userErrors { field message } }
}"""
DOCUMENTS = {k: v for k, v in list(globals().items()) if k.isupper() and isinstance(v, str) and v.startswith(("query", "mutation"))}  # noqa: E501  # fmt: skip
PHASES = ("orders", "products", "inventory")
WEBHOOK_PATH = "/api/v1/ingest/shopify"


def is_test_store(client: Client, attempts: int = 6) -> bool:
    """A development store cannot take real payments, so none of its orders is revenue."""
    return _is_development(client.query(SHOP, attempts=attempts)["shop"])


def _is_development(shop: dict[str, Any]) -> bool:
    return bool((shop.get("plan") or {}).get("partnerDevelopment"))


def _window(since: datetime, until: datetime) -> str:
    return f"updated_at:>='{since:%Y-%m-%dT%H:%M:%SZ}' updated_at:<'{until:%Y-%m-%dT%H:%M:%SZ}'"


def orders_query(client: Client) -> str:
    """Shopify refuses the whole query over the customer's id unless the app has ``read_customers``. It is optional:
    without it an order read from the API has no customer key, and one that came by webhook keeps its own."""
    client.token()  # the granted scopes come with it; unknown for a static token
    if client.scopes is None or "read_customers" in client.scopes.split(","):
        return ORDERS
    return ORDERS.replace("customer { id } ", "")


def pages(client: Client, document: str, root: str, filter_: str | None, after: str | None,
          size: int = 20) -> Iterator[tuple[list[dict[str, Any]], str | None]]:  # fmt: skip
    """(nodes, cursor to continue after them or None). Shrinks the page when a query would cost too much."""
    while True:
        variables = {"first": size, "after": after, **({"filter": filter_} if filter_ is not None else {})}
        try:
            conn = client.query(document, variables)[root]
        except QueryTooExpensive:
            if size == 1:
                raise
            size = max(size // 2, 1)
            log.info("%s: page size reduced to %d", root, size)
            continue
        after = conn["pageInfo"]["endCursor"] if conn["pageInfo"]["hasNextPage"] else None
        yield conn["nodes"], after
        if after is None:
            return


def full_order(client: Client, node: dict[str, Any]) -> dict[str, Any]:
    """The order in webhook shape with all its lines, however many there are."""
    lines = node["lineItems"]
    nodes, info = list(lines["nodes"]), lines.get("pageInfo") or {}
    while info.get("hasNextPage"):
        order = client.query(MORE_LINES, {"id": node["id"], "after": info["endCursor"]}).get("order")
        if not order:
            raise SourceError("an order disappeared while its lines were read")
        nodes += order["lineItems"]["nodes"]
        info = order["lineItems"]["pageInfo"]
    return mapping.order_node({**node, "lineItems": {"nodes": nodes}})


class Backfill:
    """Orders and products updated in [since, until), then current stock levels.

    The checkpoint names the window, the phase and the page. It is stored only after Kafka acknowledged the page
    (``connectors.base.run``), so an interrupted backfill resumes there and at worst repeats one page, whose
    events keep their ids. What changes in the shop during the backfill arrives by webhook.
    """

    name, mode = HISTORY_SOURCE, "batch"

    def __init__(self, client: Client, since: datetime, until: datetime | None = None, salt: str = "",
                 test_store: bool = False) -> None:  # fmt: skip
        self.client, self.salt, self.test_store = client, salt, test_store
        self.since, self.until = since, until or datetime.now(UTC).replace(microsecond=0)
        if self.since >= self.until:
            raise ConfigurationError("the backfill window is empty")

    def check(self) -> dict[str, Any]:
        return dict(self.client.query(SHOP)["shop"])

    def _convert(self, phase: str, node: dict[str, Any]) -> tuple[dict[str, Any], list[dict[str, Any]]]:
        if phase == "orders":
            order = full_order(self.client, node)
            return order, mapping.order_events(order, self.salt, self.test_store)
        if phase == "products":
            product = mapping.product_node(node)
            return product, [mapping.product(product)]
        return node, [mapping.inventory(lv) for lv in mapping.inventory_node(node)]

    def read(self, cursor: str | None) -> Iterator[Batch]:
        window = [format_timestamp(self.since), format_timestamp(self.until)]
        saved = json.loads(cursor) if cursor else {}
        if saved.get("window") != window:
            saved = {"phase": PHASES[0], "after": None}
        if saved["phase"] == "done":
            return
        document = {"orders": orders_query(self.client), "products": PRODUCTS, "inventory": INVENTORY}
        for i, phase in enumerate(PHASES):
            if i < PHASES.index(saved["phase"]):
                continue
            after = saved["after"] if phase == saved["phase"] else None
            filter_ = None if phase == "inventory" else _window(self.since, self.until)
            root = "inventoryItems" if phase == "inventory" else phase
            for nodes, following in pages(self.client, document[phase], root, filter_, after):
                records = []
                for node in nodes:
                    raw, events = self._convert(phase, node)
                    ident = f"admin-api:{node['id']}:{node.get('updatedAt') or window[1]}"
                    original = deliveries.raw_record(ident, f"admin-api/{phase}", raw, "batch")
                    records.append(Record(Topics.SHOPIFY_RAW, ident, original))
                    records += [
                        Record(
                            topic_for(ev["event_type"]), str(ev.get("order_id") or ev.get("product_id") or ident), ev
                        )
                        for ev in events
                    ]
                last = max((t for n in nodes if (t := parse_timestamp(n.get("updatedAt")))), default=None)
                state = {"phase": phase, "after": following}
                if following is None:
                    state = {"phase": [*PHASES, "done"][i + 1], "after": None}
                yield Batch(records, json.dumps({"window": window, **state}), len(nodes), last_event_at=last)


def reconcile(client: Client, conn: Any, producer: Any, since: datetime, until: datetime, salt: str,
              test_store: bool = False) -> dict[str, int]:  # fmt: skip
    """Compares orders changed in the window with the warehouse and publishes the events it lacks.

    Status snapshots are compared by the newest one only: intermediate states missed during an outage cannot be
    read back from Shopify. Run it after a warehouse load; events still in transit are sent again harmlessly.
    """
    checked = expected = missing = 0
    for nodes, _ in pages(client, orders_query(client), "orders", _window(since, until), None):
        for node in nodes:
            order = full_order(client, node)
            events = mapping.order_events(order, salt, test_store)
            ids = [ev["event_id"] for ev in events]
            known = {str(r[0]) for r in conn.execute("SELECT event_id FROM raw.events WHERE event_id = ANY(%s::uuid[])", (ids,))}  # noqa: E501  # fmt: skip
            lost = [ev for ev in events if ev["event_id"] not in known]
            checked, expected, missing = checked + 1, expected + len(events), missing + len(lost)
            if lost:
                ident = f"reconcile:{node['id']}:{node['updatedAt']}"
                deliveries.publish(producer, ident, "admin-api/orders", order, lost, mode="batch", timeout=30)
    conn.execute(
        "INSERT INTO monitoring.reconciliations (source, window_from, window_to, orders_checked, events_expected, "
        "events_missing) VALUES ('shopify', %s, %s, %s, %s, %s)", (since, until, checked, expected, missing),
    )  # fmt: skip
    return {"orders_checked": checked, "events_expected": expected, "events_missing_and_published": missing}


# ------------------------------------------------------------------ webhook subscriptions
def subscriptions(client: Client) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for nodes, _ in _subscription_pages(client):
        out += nodes
    return out


def _subscription_pages(client: Client) -> Iterator[tuple[list[dict[str, Any]], str | None]]:
    after = None
    while True:
        conn = client.query(SUBSCRIPTIONS, {"after": after})["webhookSubscriptions"]
        after = conn["pageInfo"]["endCursor"] if conn["pageInfo"]["hasNextPage"] else None
        yield conn["nodes"], after
        if after is None:
            return


def _ok(result: dict[str, Any], topic: str) -> str:
    errors = result.get("userErrors") or []
    return "ok" if not errors else f"{topic}: {errors[0].get('message', 'refused')}"


def subscribe(client: Client, public_url: str) -> dict[str, str]:
    """One subscription per topic at ``public_url``. Existing ones are moved there, not duplicated. A topic the
    app may not subscribe to (missing scope or protected-data approval) is reported and the others continue."""
    if not public_url.startswith("https://"):
        raise ConfigurationError("Shopify delivers webhooks only to a public https:// address")
    uri = public_url.rstrip("/") + WEBHOOK_PATH
    ours: dict[str, dict[str, Any]] = {}
    for sub in subscriptions(client):
        if str(sub["uri"]).endswith(WEBHOOK_PATH):
            ours.setdefault(sub["topic"], sub)
    out = {}
    for topic, enum in mapping.TOPICS.items():
        have = ours.get(enum)
        if have and have["uri"] == uri:
            out[topic] = "ok"
        elif have:
            r = client.query(RESUBSCRIBE, {"id": have["id"], "sub": {"uri": uri}})
            out[topic] = _ok(r["webhookSubscriptionUpdate"], topic)
        else:
            r = client.query(SUBSCRIBE, {"topic": enum, "sub": {"uri": uri, "format": "JSON"}})
            out[topic] = _ok(r["webhookSubscriptionCreate"], topic)
    return out


def unsubscribe(client: Client) -> int:
    """Removes the subscriptions that point at NexusFlow; others are left alone."""
    mine = [x for x in subscriptions(client) if str(x["uri"]).endswith(WEBHOOK_PATH)]
    for sub in mine:
        client.query(UNSUBSCRIBE, {"id": sub["id"]})
    return len(mine)


def status(client: Client) -> dict[str, Any]:
    shop = client.query(SHOP)["shop"]
    mine = {x["topic"]: x["uri"] for x in subscriptions(client) if str(x["uri"]).endswith(WEBHOOK_PATH)}
    return {
        "shop": shop["name"], "currency": shop["currencyCode"],
        "development_store": _is_development(shop),
        "subscribed": sorted(t for t, e in mapping.TOPICS.items() if e in mine),
        "not_subscribed": sorted(t for t, e in mapping.TOPICS.items() if e not in mine),
    }  # fmt: skip
