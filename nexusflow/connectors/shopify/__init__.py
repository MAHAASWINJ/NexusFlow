"""Shopify: orders, payments, refunds, products and inventory of the user's own store.

client      app authentication and the GraphQL Admin API (paging, cost-based throttling, retries)
mapping     webhook payloads and API nodes -> v3 events, through one mapping
sync        historical backfill, reconciliation and webhook subscriptions
deliveries  the webhook ledger: duplicate detection, tracking and replay

python -m nexusflow.connectors.shopify check
"""

SOURCE = "shopify"  # webhooks, live
HISTORY_SOURCE = "shopify-admin-api"  # backfill and reconciliation, batch
