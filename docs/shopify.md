# Connect a Shopify store

NexusFlow reads your own store through Shopify's GraphQL Admin API and webhooks. A free development store
is enough. It is optional: without credentials the dashboard's *Online shop* page says NOT CONFIGURED and
shows nothing in its place.

**Verification status:** verified on 28 December 2026 with a real development store: login, products, stock, webhooks,
and one order with its payment and full refund, up to the dashboard. **Not verified:** a store that takes real payments,
and the recovery cases, which ran only against a local stand-in; see [What is verified](#what-is-verified).

## 1. Create the app

1. In the [Shopify Dev Dashboard](https://dev.shopify.com/dashboard), create an app in the **same
   organization** as your development store. The client credentials grant used here works only within one
   organization.
2. Give the app version these Admin API scopes: `read_orders`, `read_products`, `read_inventory`,
   `read_locations`. With `read_customers` as well, orders loaded through the API carry the customer's hash; without it
   only those that arrive by webhook can. Orders older than 60 days also need `read_all_orders`, which Shopify grants on request.
3. Request access to **protected customer data** for the app: *Settings → Access requests*. It is needed for order data,
   also on a development store; without it Shopify refuses the order, payment and refund webhooks. NexusFlow needs no names,
   addresses, e-mails or phone numbers, so leave those fields out.
4. Release the version and install the app on the store.
5. Copy the client id and client secret into `.env`:

```ini
SHOPIFY_STORE_DOMAIN=your-store.myshopify.com
SHOPIFY_CLIENT_ID=...
SHOPIFY_CLIENT_SECRET=...
```

`.env` is git-ignored. The secret is exchanged for a 24-hour token, which stays in memory and is renewed
automatically. Neither is written to a log.

```bash
python -m nexusflow.connectors.shopify check      # connection, scopes, webhook subscriptions
```

## 2. Load the history

```bash
python -m nexusflow.connectors.shopify backfill --days 60
python -m nexusflow.connectors.shopify backfill --resume      # after an interruption
```

Products, stock and orders are read page by page. The page cursor is saved only after Kafka has acknowledged
the page, so an interruption repeats at most one page, and repeated events have the same ids and count once.
These records are labelled BATCH.

## 3. Receive webhooks

Shopify delivers only to a public HTTPS address. Start the receiver and point a tunnel at **port 18010**:

```bash
python -m nexusflow.stack up webhook-receiver
cloudflared tunnel --url http://127.0.0.1:18010       # free, no account; prints an https address
```

The receiver is a separate process that offers only the signed webhook endpoint and a health check. Never
expose port 18000, the dashboard and API. Then set the address and subscribe:

```bash
# .env: SHOPIFY_WEBHOOK_URL=https://<printed address>
python -m nexusflow.connectors.shopify subscribe
```

A quick tunnel gets a new address each time it starts: run `subscribe --url <new address>` again, which moves
the existing subscriptions. `check` lists any topic Shopify refused, for example for a missing scope.

| Webhook topic | Becomes |
|---|---|
| `orders/create` | `order_created` and one `order_item` per line |
| `orders/updated`, `orders/paid`, `orders/cancelled` | `order_updated` / `order_cancelled` |
| `order_transactions/create` | `payment_completed` or `payment_failed`, for a sale or capture only |
| `refunds/create` | `refund_issued`, only if money was returned |
| `products/create`, `products/update`, `products/delete` | `product_updated` |
| `inventory_levels/update` | `inventory_updated` |
| `app/uninstalled` | the source is shown as DISCONNECTED |

## Features for machine learning

`features.feat_shopify_customer_daily` holds one row per customer and day: orders and payments of the last 30 days and to
date, refunds, failed payments, days since the last order, and whether another order followed within 30 days. A row
uses only what had happened by the end of its day. Test orders and guest orders are left out. Feast serves it as
`shopify_customer_activity`.

**No model is trained on it.** That takes real order history, and a model on invented orders would say nothing about
your shop.

## What happens to a delivery

1. The HMAC-SHA256 signature is checked over the raw body, and the shop's domain against yours. A failure is
   answered with 401 or 403, audited, and stored nowhere.
2. The delivery is recorded in `monitoring.webhook_deliveries` by its `X-Shopify-Webhook-Id`. A repeat is
   counted and not published again.
3. Personal data is removed (names, e-mail, phone, addresses, IP, notes). The customer becomes a keyed hash.
   **The payload stored in Bronze is therefore the original without personal data, not a byte-for-byte copy.**
4. The payload goes to `shopify.raw` (Bronze) and its events to the existing topics, which the existing Spark
   job validates into Silver and Gold.
5. Shopify gets its 200 only after Kafka acknowledged everything. Otherwise it gets a 503 and repeats the
   delivery: 8 times over 4 hours, after which it deletes the subscription.

## Recover from an outage

| Situation | Command |
|---|---|
| Deliveries were recorded but not published | `replay` (add `--since <time>`, `--id <webhook id>` or `--all`) |
| The receiver or tunnel was down and Shopify gave up | `reconcile --hours 48`: compares the store with the warehouse and publishes what is missing |
| Subscriptions were deleted | `check`, then `subscribe` |

The hourly warehouse pipeline runs a reconciliation when a store is configured. Its result is on the dashboard.

## Reading the numbers

- **Test orders are never revenue.** They are marked `is_test` and shown apart from revenue. Every order, payment and
  refund of a development store counts as a test, also one marked as paid by hand, which Shopify itself does not flag.
- Revenue is money that moved: sales and captures minus refunds, in the shop's currency. No exchange rate is
  invented, so `amount_usd` is empty for other currencies.
- Shopify records are kept out of the historical retail pages and models.

## What is verified

| Operation | Local stand-in, automated | Shopify's published schema | Real store |
|---|---|---|---|
| Client credentials token | yes | n/a | **yes** |
| Token renewal, wrong credentials | yes | n/a | **untested** |
| Products and inventory queries | yes | queries are valid | **yes**: 17 of 17 products, 28 stock levels |
| Orders query | yes | query is valid | **yes**, one order. It found that Shopify refuses the customer's id without `read_customers`; now left out then |
| Pagination, resume | yes | n/a | **untested** |
| Creating webhook subscriptions | yes | mutations and topics are valid | **yes**, all 11 topics. The six about orders only after customer data access was approved |
| Moving and removing them | yes | mutations are valid | **untested** |
| Order, payment, stock and refund webhooks | yes | n/a | **yes**, 21 deliveries, all accepted |
| Orders cancelled | yes | n/a | **untested** |
| Signature check | yes, signed locally | n/a | **yes**, signed by Shopify |
| Duplicates, retry after a Kafka outage, forged requests | yes | n/a | **untested** |
| Reconciliation | yes, with a real PostgreSQL | n/a | **yes**: every event of the order was there. Recovering a lost one is untested |
| Replay | yes, with a real PostgreSQL | n/a | **untested** |
| Rate limits (`THROTTLED`, 429, query cost) | yes | n/a | **untested** |
| Protected customer data approval | no | no | **yes** |
| `read_all_orders` | no | no | **untested** |

### End-to-end run

`scripts/verify_shopify.py` on 27 December 2026: 19 of 19 checks passed. Real Kafka, Spark, PostgreSQL
and dbt; the store was a local stand-in, and the webhooks were signed locally and sent through a real Cloudflare
tunnel. The records were kept apart from the platform's own data.

| Check | Detail |
|---|---|
| an outage interrupts the backfill | Shopify answered HTTP 503 |
| it resumes at the failed page | pages of orders read again: p2 only |
| signed webhooks are accepted through the public tunnel | 200, 200, 200, 200 |
| repeated deliveries are answered 200 | median 114 ms, slowest 164 ms; Shopify allows 5000 |
| a forged signature is refused |  |
| another shop is refused |  |
| nothing else is reachable at the public address | /docs: 404, /openapi.json: 404, /api/v1/sources: 404, /metrics: 404, /: 404 |
| Kafka down: refused in time, accepted on retry | 503 after 3.1 s, then 200 |
| Spark wrote every order to Silver | 17 events |
| each event is in Silver once | 17 events, 17 ids |
| Bronze holds the payloads, without personal data | 24 |
| reconciliation finds the order whose webhook was lost | orders_checked: 3, events_expected: 13, events_missing_and_published: 4 |
| a stored delivery can be replayed | selected: 1, published: 1, ignored: 0, events: 3 |
| dbt has every order once | 5 orders |
| payment and refund of the webhook order | shopify:1798361248, 1, 300.00, 100.00, True |
| orders of the test gateway are marked as tests |  |
| repeats were counted, not stored twice | 40 |
| stock is the newest level | 4 |
| the retail marts contain no Shopify order |  |
